// Snapshot requests of the client stores against real sockets and a real backend.
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { beforeAll, describe, expect, it, onTestFinished, vi } from 'vitest';
import { WebSocket } from 'ws';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl, nativeTestServer } from '../helpers/capabilities.js';

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
const poll = read => expect.poll(read, { timeout: 5000, interval: 10 });
const trackers = [['cursor', 'time'], ...hashFieldTtl ? [['presence', 'state']] : []];

describe.runIf(nativeTestServer)('client snapshot requests', () => {
	let create, createTestServer;
	beforeAll(async () => {
		({ createTestServer } = await import('svelte-adapter-uws/testing'));
		const { createCursor } = await import('../../../src/redis/cursor.js');
		const { createPresence } = await import('../../../src/redis/presence.js');
		create = {
			cursor: (client, options) => createCursor(client, { binary: false, ...options }),
			presence: (client, options) => createPresence(client, { binary: false, key: 'id', ...options })
		};
	});

	// The app only authorizes: its clients watch and never join.
	async function start(kind, options) {
		const client = createBackendClient({ keyPrefix: 'snapshot-limit:' + randomUUID() + ':' });
		onTestFinished(async () => { try { await resetBackendKeys(client); } finally { await client.quit(); } });
		const tracker = create[kind](client, options);
		onTestFinished(() => tracker.destroy());
		const { message, close, unsubscribe } = tracker.hooks;
		const server = await createTestServer({ handler: {
			upgrade: ({ headers }) => ({ id: headers['x-id'] ?? 'viewer' }), subscribe: () => undefined, message, close, unsubscribe
		} });
		onTestFinished(() => server.close());
		const reads = vi.spyOn(client.redis, 'hgetall');
		return { client, tracker, server, reads: () => reads.mock.calls.length };
	}

	async function connect(server, id) {
		const socket = server.track(new WebSocket(server.wsUrl, { headers: { 'x-id': id } })), frames = [];
		const receive = frame => frame.type === 'batch' ? frame.events.forEach(receive) : frames.push(frame);
		socket.on('message', data => receive(JSON.parse(data.toString())));
		await once(socket, 'open');
		const ws = [...server.wsConnections].find(ws => ws.getUserData().id === id);
		const send = (type, topic) => socket.send(JSON.stringify({ type, topic, ref: randomUUID() }));
		return {
			ws, socket, frames, send,
			async subscribe(topic) {
				send('subscribe', topic);
				await poll(() => ws.isSubscribed(topic)).toBe(true);
			}
		};
	}

	it.runIf(hashFieldTtl).each([0, 20])('gives a spectator the roster on every mount of the presence store (%d ms hook)', async delay => {
		const { tracker, server } = await start('presence', { binary: true });
		const other = await connect(server, 'member');
		await tracker.join(other.ws, 'room', server.platform);
		const { checkSubscribe } = server.platform;
		server.platform.checkSubscribe = async function (...args) { await sleep(delay); return checkSubscribe.apply(this, args); };
		vi.stubGlobal('window', globalThis);
		onTestFinished(() => vi.unstubAllGlobals());
		vi.resetModules();
		const { connect: open, on } = await import('svelte-adapter-uws/client');
		const { presence } = await import('svelte-adapter-uws/plugins/presence/client');
		const connection = open({ url: server.wsUrl });
		onTestFinished(() => connection.close());
		for (const away of [0, 20, 300]) {
			await sleep(away);
			let roster = [];
			const leave = [on('room').subscribe(() => {}), presence('room').subscribe(users => { roster = users; })];
			await poll(() => roster.map(user => user.id)).toEqual(['member']);
			for (const stop of leave) stop();
		}
	});

	it.runIf(hashFieldTtl)('paces the joins of a client that leaves and joins a room in turn', async () => {
		const client = createBackendClient({ keyPrefix: 'join-limit:' + randomUUID() + ':' });
		onTestFinished(async () => { try { await resetBackendKeys(client); } finally { await client.quit(); } });
		const tracker = create.presence(client);
		onTestFinished(() => tracker.destroy());
		const { subscribe, unsubscribe, message, close } = tracker.hooks;
		const server = await createTestServer({ authorizeWireSubscribe: false, handler: { upgrade: ({ headers }) => ({ id: headers['x-id'] }), subscribe, unsubscribe, message, close } });
		onTestFinished(() => server.close());
		const publish = vi.spyOn(client.redis, 'publish');
		const turner = await connect(server, 'turner');
		const rosters = () => turner.frames.filter(f => f.event === 'state').length;
		const begun = performance.now();
		for (let round = 1; round <= 5; round++) {
			turner.send('subscribe', 'room');
			await poll(rosters).toBe(round);
			turner.send('unsubscribe', 'room');
		}
		expect(performance.now() - begun).toBeGreaterThan(900);
		await poll(() => tracker.count('room')).toBe(0);

		// Gone before its turn: the other instances hear nothing.
		const published = publish.mock.calls.length;
		for (let i = 0; i < 50; i++) {
			turner.send('subscribe', 'room');
			turner.send('unsubscribe', 'room');
		}
		await turner.subscribe('marker');
		await sleep(400);
		expect(await tracker.count('room')).toBe(0);
		expect(publish.mock.calls.filter(([channel]) => channel.includes('room')).length).toBe(published);
	});

	it.each(trackers)('serves the %s subscription that replaced one with a pending request', async (kind, first) => {
		// Longer than a slow machine needs between two messages.
		const { server } = await start(kind, { snapshotRateLimit: { cooldownMs: 1500 } });
		const viewer = await connect(server, 'viewer');
		const tap = '__' + kind + ':room';
		const count = () => viewer.frames.filter(f => f.topic === tap && f.event === first).length;
		await viewer.subscribe('room');
		viewer.send(kind + '-snapshot', 'room');
		await poll(count).toBe(1);
		viewer.send(kind + '-snapshot', 'room');
		viewer.send('unsubscribe', 'room');
		viewer.send('subscribe', 'room');
		viewer.send(kind + '-snapshot', 'room');
		await poll(count).toBe(2);
		await sleep(300);
		expect(count()).toBe(2);
	});

	it.each(trackers)('answers a flood of %s requests with one read now and one after each cooldown', async (kind, first) => {
		const { server, reads } = await start(kind);
		const viewer = await connect(server, 'viewer');
		const answers = () => viewer.frames.filter(f => f.event === first).length;
		await viewer.subscribe('room');
		const begun = performance.now();
		for (let i = 0; i < 2000; i++) viewer.send(kind + '-snapshot', 'room');
		await viewer.subscribe('marker');
		// A slow machine still reads the flood when the first cooldown is over.
		const most = 2 + Math.floor((performance.now() - begun) / 250);
		await poll(answers).toBeGreaterThanOrEqual(2);
		await sleep(300);
		expect(answers()).toBeLessThanOrEqual(most);
		expect(reads()).toBeLessThanOrEqual(most);
	});

	it.each(trackers)('keeps %s requests for many rooms within the budget of the socket', async kind => {
		const { server } = await start(kind, { snapshotRateLimit: { burst: 10, refillPerSec: 20 } });
		const viewer = await connect(server, 'viewer');
		const check = vi.spyOn(server.platform, 'checkSubscribe'), checks = () => check.mock.calls.length;
		const begun = performance.now();
		for (let i = 0; i < 2000; i++) viewer.send(kind + '-snapshot', 'room-' + i);
		await poll(checks).toBeGreaterThanOrEqual(15);
		expect(checks()).toBeLessThanOrEqual(11 + (performance.now() - begun) / 50);
		viewer.socket.close();
		await poll(() => server.wsConnections.size).toBe(0);
		const served = checks();
		await sleep(200);
		expect(checks()).toBe(served);
	});

	const endings = {
		unsubscribe: (_, viewer) => viewer.send('unsubscribe', 'room'),
		'leaving the tap': (_, viewer, __, tap) => viewer.send('unsubscribe', tap),
		revocation: (_, viewer, platform) => platform.unsubscribe(viewer.ws, 'room'),
		close: (_, viewer) => viewer.socket.close(),
		clear: tracker => tracker.clear(),
		destroy: tracker => tracker.destroy()
	};
	it.each(trackers.flatMap(row => Object.keys(endings).map(ending => [...row, ending])))('drops a waiting %s request (%s) on %s', async (kind, first, ending) => {
		for (let round = 1; ; round++) {
			const { tracker, server, reads } = await start(kind, { snapshotRateLimit: { cooldownMs: 600 } });
			const viewer = await connect(server, 'viewer');
			await viewer.subscribe('room');
			const begun = performance.now();
			viewer.send(kind + '-snapshot', 'room');
			await poll(() => viewer.frames.filter(f => f.event === first).length).toBe(1);
			// The time goes out before the cursors are read.
			await poll(reads).toBe(1);
			viewer.send(kind + '-snapshot', 'room');
			viewer.send('subscribe', 'marker');
			await poll(() => viewer.ws.isSubscribed('marker')).toBe(true);
			await endings[ending](tracker, viewer, server.platform, '__' + kind + ':room');
			// On a slow machine the wait can be over before the ending arrives.
			const late = performance.now() - begun > 500;
			await sleep(700);
			if (late && round < 5) continue;
			expect(reads()).toBe(1);
			expect(viewer.frames.filter(f => f.event === first)).toHaveLength(1);
			return;
		}
	});
});
