// Documented examples whose mistakes lose data or access, run as the pages print them.
import { randomBytes, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { expect, it, onTestFinished } from 'vitest';
import { WebSocket } from 'ws';
import { createIdempotencyStore } from '../../../src/redis/idempotency.js';
import { createLeader } from '../../../src/redis/leader.js';
import { createDistributedLock } from '../../../src/redis/lock.js';
import { createConnectionRegistry } from '../../../src/redis/registry.js';
import { createReplay } from '../../../src/redis/replay.js';
import { createRevocation } from '../../../src/redis/revocation.js';
import { createDistributedSession } from '../../../src/redis/session.js';
import { loadDocExample } from '../../helpers/doc-example.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { nativeTestServer } from '../helpers/capabilities.js';
import { resumeExampleCase } from '../helpers/resume-example.js';

const WAIT = { timeout: 10_000 };
const pause = ms => new Promise(resolve => setTimeout(resolve, ms));

function backend() {
	const redis = createBackendClient({ keyPrefix: 'inttest-docs:' + randomUUID() + ':' });
	onTestFinished(async () => {
		try { await resetBackendKeys(redis); } finally { await redis.quit(); }
	});
	return redis;
}

async function serve(handler) {
	const server = await createTestServer({ handler });
	onTestFinished(() => server.close());
	return server;
}

async function connect(server, headers) {
	const socket = new WebSocket(server.wsUrl, { headers });
	const client = { socket, frames: [], send: frame => socket.send(JSON.stringify(frame)) };
	socket.on('message', (raw, binary) => { if (!binary) client.frames.push(JSON.parse(raw.toString())); });
	socket.on('close', code => { client.closed = code; });
	onTestFinished(() => socket.terminate());
	await once(socket, 'open');
	return client;
}

it.runIf(nativeTestServer)('session: a login cookie carries one session and its changes to another server', async () => {
	const redis = backend();
	let cookie;
	const start = async theme => {
		const { sessions, upgrade, close } = await loadDocExample('docs/extensions/session.md', 'sessions.create(', { globals: {
			redis, createDistributedSession, ws: { getUserData: () => ({}) },
			cookies: { set(name, value) { cookie ??= name + '=' + value; } }
		} });
		return serve({ upgrade, close, message(ws) {
			const session = sessions.of(ws);
			ws.send(JSON.stringify({ session }));
			if (session && theme) session.theme = theme;
		} });
	};
	const visit = async (server, headers) => {
		const client = await connect(server, headers);
		client.send({});
		const reply = () => client.frames.find(frame => 'session' in frame);
		await expect.poll(reply, WAIT).toBeTruthy();
		client.socket.close();
		return reply().session;
	};
	const [first, second] = [await start('dark'), await start()];

	expect(await visit(first, { cookie })).toEqual({ userId: 42, role: 'admin' });
	await expect.poll(() => visit(second, { cookie }), WAIT).toEqual({ userId: 42, role: 'admin', theme: 'dark' });
	expect(await visit(second, { cookie: cookie.slice(0, -1) })).toBeNull();
	expect(await visit(second)).toBeNull();
});

it('idempotency: an order is placed once per user, whatever fails around it', async () => {
	const idempotency = createIdempotencyStore(backend());
	const orders = [];
	let work;
	const { placeOrder } = await loadDocExample('docs/extensions/idempotency.md', 'function placeOrder', { globals: {
		idempotency,
		db: { async createOrder(input) {
			const extra = await work?.();
			orders.push(input.clientOrderId);
			return { id: orders.length, ...extra };
		} }
	} });
	const place = (clientOrderId, id = 'alice') => placeOrder({ clientOrderId }, { user: { id } });

	work = async () => { throw new Error('declined'); };
	await expect(place('one')).rejects.toThrow('declined');

	const started = Promise.withResolvers(), finish = Promise.withResolvers();
	work = () => { started.resolve(); return finish.promise; };
	const first = place('one');
	await Promise.race([started.promise, first]);
	await expect(place('one')).rejects.toThrow('duplicate request in flight');
	finish.resolve();
	expect(await first).toEqual({ id: 1 });
	expect(await place('one')).toEqual({ id: 1 });
	expect(await place('one', 'bob')).toEqual({ id: 2 });

	// A reply above maxResultBytes cannot be cached. The order exists all the same.
	work = async () => ({ note: 'x'.repeat(300_000) });
	expect(await place('large')).toMatchObject({ id: 3 });
	await expect(place('large')).rejects.toThrow('duplicate request in flight');
	expect(orders).toEqual(['one', 'one', 'large']);
});

it('lock: orders are processed one at a time and saved with a rising fence', async () => {
	const redis = backend();
	const page = 'docs/extensions/lock.md';
	const { lock } = await loadDocExample(page, 'export const lock', { modules: {
		'./redis.js': { redis }, 'svelte-adapter-uws-extensions/redis/lock': { createDistributedLock }
	} });
	const log = [];
	const process = () => loadDocExample(page, "from '#lib/server/lock.js'", {
		modules: { '#lib/server/lock.js': { lock } },
		globals: { async processOrder(id) {
			log.push('start ' + id);
			await pause(100);
			log.push('end ' + id);
		} }
	});
	await Promise.all([process(), process()]);
	expect(log).toEqual(['start 42', 'end 42', 'start 42', 'end 42']);

	const fences = [];
	for (let i = 0; i < 2; i++) await loadDocExample(page, '{ fence: true }', { globals: {
		redis, createDistributedLock, saveOrderWithFence: async (id, fence) => { await pause(50); fences.push(fence); }
	} });
	expect(fences).toEqual([1, 2]);
});

it('leader: cron runs on one worker and moves on when that worker shuts down', async () => {
	const redis = backend();
	const page = 'docs/extensions/leader.md';
	const start = async () => {
		const { leader } = await loadDocExample(page, 'export const leader', { modules: {
			'./redis.js': { redis },
			'svelte-adapter-uws-extensions/redis/leader': { createLeader: client => createLeader(client, { renewMs: 100 }) }
		} });
		onTestFinished(() => leader.stop());
		let leads, released = false;
		const stop = async () => { await leader.stop(); released = true; };
		const { init, shutdown } = await loadDocExample(page, 'configureCron({', { modules: {
			'#lib/server/leader.js': { leader: { ...leader, stop } },
			'svelte-realtime/server': { configureCron: cron => { leads = cron.leader; } }
		} });
		init();
		return { shutdown, leads: () => leads(), released: () => released };
	};
	const first = await start();
	await expect.poll(first.leads, WAIT).toBe(true);
	const second = await start();
	await pause(300);
	expect([first.leads(), second.leads()]).toEqual([true, false]);
	await first.shutdown();
	expect([first.leads(), first.released()]).toEqual([false, true]);
	await expect.poll(second.leads, WAIT).toBe(true);
});

it.runIf(nativeTestServer)('registry: a user on another server confirms or stops the deletion', async () => {
	const redis = backend();
	const page = 'docs/extensions/registry.md';
	const start = async () => {
		const { registry } = await loadDocExample(page, '// src/lib/server/registry.js', { modules: {
			'./redis.js': { redis }, 'svelte-adapter-uws-extensions/redis/registry': { createConnectionRegistry }
		} });
		onTestFinished(() => registry.destroy());
		const hooks = await loadDocExample(page, 'export const open = registry.hooks.open', { modules: { '#lib/server/registry.js': { registry } } });
		return { registry, server: await serve({ upgrade: () => ({ userId: 'user-123' }), ...hooks }) };
	};
	const [here, there] = [await start(), await start()];
	const user = await connect(there.server);
	await expect.poll(() => here.registry.lookup('user-123'), WAIT).toBeTruthy();
	let deleted = 0;
	const ask = async confirmed => {
		user.socket.once('message', raw => {
			const { ref, event, data } = JSON.parse(raw.toString());
			user.send({ type: 'reply', ref, data: { confirmed: confirmed && event === 'confirm-action' && data.op === 'delete' } });
		});
		await loadDocExample(page, "registry.request('user-123'", { globals: { registry: here.registry, actuallyDelete: async () => { deleted++; } } });
	};
	await ask(false);
	expect(deleted).toBe(0);
	await ask(true);
	expect(deleted).toBe(1);
	user.socket.close();
	await expect.poll(() => here.registry.lookup('user-123'), WAIT).toBeNull();
});

resumeExampleCase('docs/extensions/redis-replay.md', () => createReplay(backend()));

it.runIf(nativeTestServer)('replay: the custom resume hook fills the gap of a recovering subscribe', async () => {
	const replay = createReplay(backend());
	const { resume } = await loadDocExample('docs/extensions/redis-replay.md', 'function resume(', { globals: { replay } });
	let covered;
	const server = await serve({
		subscribe: (_ws, topic) => topic === 'room',
		async resume(...args) { return covered = await resume(...args); }
	});
	for (let n = 1; n <= 3; n++) await replay.publish(server.platform, 'room', 'tick', n);
	const client = await connect(server);
	client.send({ type: 'subscribe', topic: 'room', ref: 1, recover: { offset: 1, epoch: await replay.currentEpoch('room') } });
	await expect.poll(() => client.frames.some(frame => frame.type === 'subscribed'), WAIT).toBe(true);
	expect(client.frames.filter(frame => frame.event === 'msg').map(frame => frame.data.data)).toEqual([2, 3]);
	expect(covered).toEqual({ room: 3 });
});

it.runIf(nativeTestServer)('revocation: every socket of the identity closes on every server except the caller', async () => {
	const redis = backend();
	const secret = randomBytes(32).toString('base64');
	const steps = [];
	const start = async id => {
		const { hooks, revokeAccess } = await loadDocExample('docs/redis-revocation.md', 'function revokeAccess', {
			modules: { 'svelte-adapter-uws-extensions/redis/revocation': { createRevocation(...args) {
				const revocations = createRevocation(...args);
				onTestFinished(() => revocations.destroy());
				return revocations;
			} } },
			globals: {
				redis, deleteSession: async identity => { steps.push('delete ' + identity); },
				process: { env: { REVOCATION_WORKER_ID: id, REVOCATION_KEY: secret } }
			}
		});
		const sockets = [];
		const server = await serve({
			upgrade: ({ headers }) => ({ userId: headers['x-user'] }),
			open(ws) { sockets.push(ws); hooks.open(ws); },
			close(ws, ctx) { steps.push('close ' + ws.getUserData().userId); hooks.close(ws, ctx); }
		});
		return { server, sockets, revokeAccess, join: user => connect(server, { 'x-user': user }) };
	};
	const [here, there] = [await start('one'), await start('two')];
	const caller = await here.join('alice'), others = [await here.join('alice'), await there.join('alice')], bob = await there.join('bob');

	expect(await here.revokeAccess('alice', here.sockets[0])).toBe(1);
	expect(steps.slice(0, 2)).toEqual(['delete alice', 'close alice']);
	others.push(await there.join('alice'));
	await expect.poll(() => others.map(client => client.closed), WAIT).toEqual([4403, 4403, 4403]);
	expect([caller.socket.readyState, bob.socket.readyState]).toEqual([WebSocket.OPEN, WebSocket.OPEN]);
});
