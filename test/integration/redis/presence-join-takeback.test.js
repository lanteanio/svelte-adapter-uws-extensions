// A subscribe that the client takes back while the join waits for Redis.
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { beforeAll, describe, expect, it, onTestFinished, vi } from 'vitest';
import { WebSocket } from 'ws';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl, nativeTestServer } from '../helpers/capabilities.js';

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
const poll = read => expect.poll(read, { timeout: 5000, interval: 10 });

describe.runIf(nativeTestServer && hashFieldTtl)('Redis presence join taken back by the client', () => {
	let createTestServer, createPresence;
	beforeAll(async () => {
		({ createTestServer } = await import('svelte-adapter-uws/testing'));
		({ createPresence } = await import('../../../src/redis/presence.js'));
	});

	async function start(options, wrap = join => join) {
		const client = createBackendClient({ keyPrefix: 'join-takeback:' + randomUUID() + ':' });
		onTestFinished(async () => { try { await resetBackendKeys(client); } finally { await client.quit(); } });
		const presence = createPresence(client, { binary: false, key: 'id', ...options });
		onTestFinished(() => presence.destroy());
		const { subscribe, unsubscribe, close } = presence.hooks;
		function message(ws, ctx) {
			if (presence.hooks.message(ws, ctx)) return;
			// Server code that lets the visitor in and says something about them.
			const { type, topic, fields } = ctx.msg ?? JSON.parse(Buffer.from(ctx.data).toString());
			if (type === 'let-in') ctx.platform.subscribe(ws, topic).then(() => presence.update(ws, topic, fields, ctx.platform));
		}
		const server = await createTestServer({ authorizeWireSubscribe: false, handler: {
			upgrade: ({ headers }) => ({ id: headers['x-id'] }), subscribe: wrap(subscribe), unsubscribe, message, close
		} });
		onTestFinished(() => server.close());
		const logged = [];
		for (const method of ['error', 'warn']) {
			const spy = vi.spyOn(console, method).mockImplementation((...args) => { logged.push(args.map(String).join(' ')); });
			onTestFinished(() => spy.mockRestore());
		}
		async function connect(id) {
			const socket = server.track(new WebSocket(server.wsUrl, { headers: { 'x-id': id } })), frames = [];
			const receive = frame => frame.type === 'batch' ? frame.events.forEach(receive) : frames.push(frame);
			socket.on('message', data => receive(JSON.parse(data.toString())));
			await once(socket, 'open');
			const ws = [...server.wsConnections].find(ws => ws.getUserData().id === id);
			const send = (type, topic, more) => socket.send(JSON.stringify({ type, topic, ref: randomUUID(), ...more }));
			return { ws, socket, frames, send };
		}
		return { presence, server, connect, failures: () => logged.filter(line => line.includes('subscribe.hook-failed')) };
	}

	it('is not reported as a failed subscribe hook', async () => {
		const { presence, connect, failures } = await start();
		const member = await connect('member');
		member.send('subscribe', 'room');
		await poll(() => presence.count('room')).toBe(1);
		const viewer = await connect('viewer');
		for (let i = 0; i < 50; i++) {
			viewer.send('subscribe', 'room');
			viewer.send('unsubscribe', 'room');
		}
		viewer.send('subscribe', 'marker');
		await poll(() => viewer.ws.isSubscribed('marker')).toBe(true);
		await sleep(200);
		expect(failures()).toEqual([]);
		expect(viewer.frames.filter(f => f.type === 'subscribe-denied' && f.reason === 'INTERNAL_ERROR')).toEqual([]);
		expect(viewer.ws.isSubscribed('room')).toBe(false);
		expect(await presence.count('room')).toBe(1);
		expect(viewer.socket.readyState).toBe(WebSocket.OPEN);
	});

	it('never leaves a connection subscribed without a place in the roster', async () => {
		const { presence, connect } = await start({ snapshotRateLimit: { cooldownMs: 1000 } });
		const viewer = await connect('viewer');
		const answers = () => viewer.frames.filter(f => f.type === 'subscribed' || f.type === 'subscribe-denied').map(f => f.reason ?? f.type);
		viewer.send('subscribe', 'room');
		await poll(() => presence.count('room')).toBe(1);
		viewer.send('unsubscribe', 'room');
		await poll(() => presence.count('room')).toBe(0);
		await poll(() => viewer.ws.isSubscribed('room')).toBe(false);
		viewer.send('subscribe', 'room');
		viewer.send('subscribe', 'room');
		await sleep(100);
		expect([viewer.ws.isSubscribed('room'), await presence.count('room')]).toEqual([false, 0]);
		await poll(() => answers()).toEqual(['subscribed', 'subscribed', 'subscribed']);
		expect([viewer.ws.isSubscribed('room'), await presence.count('room')]).toEqual([true, 1]);
	});

	it('refuses a subscribe whose join ended with an older one', async () => {
		const { presence, connect } = await start();
		const viewers = await Promise.all(Array.from({ length: 30 }, (_, i) => connect('viewer-' + i)));
		for (const { send } of viewers) {
			for (const type of ['subscribe', 'presence-snapshot', 'unsubscribe', 'presence-snapshot', 'subscribe', 'unsubscribe', 'subscribe']) send(type, 'room');
		}
		const answers = viewer => viewer.frames.filter(f => f.type === 'subscribed' || f.type === 'subscribe-denied').length;
		await poll(() => viewers.every(viewer => answers(viewer) === 3)).toBe(true);
		await sleep(300);
		const listed = (await presence.list('room')).map(member => member.id);
		expect(viewers.map(({ ws }) => ws.isSubscribed('room'))).toEqual(viewers.map(({ ws }) => listed.includes(ws.getUserData().id)));
	});

	it('lets a client back in while the check of an older subscribe still runs', async () => {
		let slow = 0;
		const { presence, connect } = await start(undefined, join => async (ws, topic, ctx) => {
			if (slow) await sleep(slow);
			return join(ws, topic, ctx);
		});
		const viewer = await connect('viewer');
		viewer.send('subscribe', 'room');
		await poll(() => presence.count('room')).toBe(1);
		slow = 100;
		viewer.send('subscribe', 'room');
		await sleep(20);
		slow = 0;
		viewer.send('unsubscribe', 'room');
		viewer.send('subscribe', 'room');
		await sleep(500);
		expect([viewer.ws.isSubscribed('room'), await presence.count('room')]).toEqual([true, 1]);
		expect(viewer.frames.filter(f => f.type === 'subscribed' || f.type === 'subscribe-denied').at(-1).type).toBe('subscribed');
	});

	it.each([['after', 0], ['during', 50]])('keeps the presence channel of a member let back in %s its join', async (_, slow) => {
		let release;
		const held = new Promise(resolve => { release = resolve; });
		let first = true;
		const { presence, server, connect } = await start(undefined, join => async (ws, topic, ctx) => {
			const answer = join(ws, topic, ctx);
			if (ws.getUserData().id !== 'viewer' || !first) return answer;
			first = false;
			await answer;
			await held;
			return answer;
		});
		const viewer = await connect('viewer');
		viewer.send('subscribe', 'room');
		await poll(() => viewer.frames.some(f => f.topic === '__presence:room' && f.event === 'state')).toBe(true);
		await sleep(slow);
		server.platform.unsubscribe(viewer.ws, 'room');
		expect(viewer.ws.isSubscribed('__presence:room')).toBe(false);
		viewer.send('subscribe', 'room');
		await poll(() => viewer.ws.isSubscribed('room')).toBe(true);
		release();
		await poll(() => viewer.ws.isSubscribed('__presence:room')).toBe(true);
		expect(await presence.count('room')).toBe(1);
		const member = await connect('member');
		member.send('subscribe', 'room');
		await poll(() => viewer.frames.some(f => f.topic === '__presence:room' && f.event !== 'state' && JSON.stringify(f.data).includes('member'))).toBe(true);
	});

	it.each(['the client', 'server code'])('shows what %s said about a visitor whose join was still waiting', async (who) => {
		const { presence, connect } = await start({ select: ({ id }) => ({ id }), clientUpdateFields: ['status'] });
		const peer = await connect('peer');
		peer.send('subscribe', 'room');
		await poll(() => presence.count('room')).toBe(1);
		const visitor = await connect('visitor');
		const enter = (status) => {
			visitor.send(who === 'server code' ? 'let-in' : 'subscribe', 'room', { fields: { status } });
			if (who === 'the client') visitor.send('presence-update', 'room', { fields: { status } });
		};
		const listed = async () => (await presence.list('room')).find(({ id }) => id === 'visitor');
		const told = () => peer.frames.filter(f => f.topic === '__presence:room' && f.event === 'diff').flatMap(f => [f.data.joins.visitor, f.data.updates?.visitor]).filter(entry => entry?.status).at(-1)?.status;
		enter('first');
		await poll(listed).toEqual({ id: 'visitor', status: 'first' });
		await poll(told).toBe('first');
		visitor.send('unsubscribe', 'room');
		enter('second');
		await poll(listed).toEqual({ id: 'visitor', status: 'second' });
		await poll(told).toBe('second');
	});

	it('still reports a join that fails for a reason of its own', async () => {
		const { connect, failures } = await start({ key: undefined, select: () => null });
		const viewer = await connect('viewer');
		viewer.send('subscribe', 'room');
		await poll(() => viewer.frames.filter(f => f.type === 'subscribe-denied' && f.reason === 'INTERNAL_ERROR').length).toBe(1);
		expect(failures()).toHaveLength(1);
	});
});
