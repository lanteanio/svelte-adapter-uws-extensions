import { expect, it, onTestFinished, vi } from 'vitest';
import { randomUUID } from 'node:crypto';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { createCursor } from '../../../src/redis/cursor.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { nativeTestServer } from '../helpers/capabilities.js';

const WAIT = { timeout: 10_000, interval: 10 };
const ROOM = 'board', TAP = '__cursor:' + ROOM;

/** One instance whose app exports the cursor hooks and lets a client join with `attach`. */
async function serve(prefix, { armed = false, ...options } = {}) {
	const client = createBackendClient({ keyPrefix: prefix });
	const cursors = createCursor(client, { throttle: 0, select: ({ id }) => ({ id }), ...options });
	const relayed = [];
	let fences = 0;
	const server = await createTestServer({
		authorizeWireSubscribe: armed,
		handler: {
			upgrade: ({ headers }) => ({ id: headers['x-id'] ?? 'viewer' }),
			subscribe: cursors.hooks.subscribe,
			close: cursors.hooks.close,
			message(ws, ctx) {
				if (ctx.msg?.type === 'attach') return cursors.attach(ws, ROOM, ctx.platform);
				if (ctx.msg?.type === 'fence') { ctx.platform.send(ws, 'control', 'fence', ++fences); return; }
				return cursors.hooks.message(ws, ctx);
			}
		}
	});
	// Everything the plugin hands to this instance's platform for the room.
	const { platform } = server;
	for (const method of ['publish', 'publishBatched']) {
		const original = platform[method].bind(platform);
		platform[method] = (first, ...rest) => {
			if (first === TAP || (Array.isArray(first) && first.some(({ topic }) => topic === TAP))) relayed.push(first);
			return original(first, ...rest);
		};
	}
	onTestFinished(async () => {
		await server.close();
		cursors.destroy();
		await resetBackendKeys(client);
		await client.quit();
	});
	return { client, cursors, server, platform, relayed };
}

async function open({ server }, id) {
	const socket = server.track(new WebSocket(server.wsUrl, { headers: { 'x-id': id } })), frames = [];
	const append = frame => { if (frame.type === 'batch') frame.events.forEach(append); else frames.push(frame); };
	socket.on('message', (raw, binary) => { if (!binary) append(JSON.parse(raw.toString())); });
	await new Promise((resolve, reject) => { socket.once('open', resolve); socket.once('error', reject); });
	const ws = [...server.wsConnections].find(entry => entry.getUserData().id === id);
	const send = message => socket.send(JSON.stringify(message));
	return {
		socket, ws, send,
		tap: (tap = TAP) => frames.filter(({ topic, event }) => topic === tap && event),
		async handled() {
			const before = frames.filter(({ event }) => event === 'fence').length;
			send({ type: 'fence' });
			await expect.poll(() => frames.filter(({ event }) => event === 'fence').length, WAIT).toBe(before + 1);
		}
	};
}

async function join(instance, id, x) {
	const mover = await open(instance, id);
	mover.send({ type: 'attach' });
	await expect.poll(() => mover.ws.getTopics(), WAIT).toContain(TAP);
	mover.move = value => mover.send({ type: 'cursor', topic: ROOM, data: { x: value } });
	mover.move(x);
	return mover;
}

/** The app's page: the shipped client with a cursor store, and a store of the room if `withRoom` is set. */
async function page({ server }, withRoom) {
	vi.resetModules();
	vi.stubGlobal('window', globalThis);
	const { connect, on, ready } = await import('svelte-adapter-uws/client');
	const { cursor } = await import('svelte-adapter-uws/plugins/cursor/store');
	const connection = connect({ url: server.wsUrl, reconnectDelay: 20 });
	let shown = new Map();
	const stops = [cursor(ROOM).subscribe(value => { shown = value; })];
	if (withRoom) stops.push(on(ROOM).subscribe(() => {}));
	const leave = () => { for (const stop of stops.splice(0)) stop(); };
	onTestFinished(() => { leave(); connection.close(); vi.unstubAllGlobals(); });
	await ready();
	return { connection, leave, drawn: () => Object.fromEntries([...shown.values()].map(({ user, data }) => [user.id, data.x])) };
}

it.runIf(nativeTestServer).each([
	['drops its stores', true, true],
	['drops its stores', true, false],
	['closes the connection', false, true],
	['closes the connection', false, false]
])('shows a page that never joins the room every move from another instance until it %s, with a room store %s, binary %s', async (_end, withRoom, binary) => {
	const prefix = 'inttest-cursor-viewers:' + randomUUID() + ':';
	const watching = await serve(prefix, { binary }), moving = await serve(prefix, { binary });
	const first = await join(moving, 'first', 1);
	await expect.poll(async () => (await moving.cursors.list(ROOM)).length, WAIT).toBe(1);

	const viewer = await page(watching, withRoom);
	await expect.poll(viewer.drawn, WAIT).toEqual({ first: 1 });
	const later = await join(moving, 'later', 2);
	await expect.poll(viewer.drawn, WAIT).toEqual({ first: 1, later: 2 });
	first.move(3);
	await expect.poll(viewer.drawn, WAIT).toEqual({ first: 3, later: 2 });
	later.socket.close();
	await expect.poll(viewer.drawn, WAIT).toEqual({ first: 3 });
	// Nobody sees the viewer, on either instance.
	expect((await watching.cursors.list(ROOM)).map(({ user }) => user.id)).toEqual(['first']);
	expect(watching.server.platform.subscribers(TAP)).toBe(1);

	const [ws] = watching.server.wsConnections;
	viewer.leave();
	// Only the room store tells the server that the page has gone.
	if (!withRoom) viewer.connection.close();
	await expect.poll(() => watching.server.platform.subscribers(TAP), WAIT).toBe(0);
	if (withRoom) expect(ws.getTopics()).toEqual([]);
	// A viewer of another room shows when the relay has passed the move.
	const elsewhere = await open(watching, 'elsewhere');
	await watching.cursors.attach(elsewhere.ws, 'other', watching.platform);
	const before = watching.relayed.length;
	const mover = [...moving.server.wsConnections].find(entry => entry.getUserData().id === 'first');
	first.move(4);
	await first.handled();
	await moving.cursors.attach(mover, 'other', moving.platform);
	moving.cursors.update(mover, 'other', { x: 5 }, moving.platform);
	await expect.poll(() => elsewhere.tap('__cursor:other').map(({ event }) => event), WAIT).toContain('join');
	expect(watching.relayed).toHaveLength(before);
});

it.runIf(nativeTestServer).each([true, false])('shows a page that comes back the cursor of somebody who sits still on another instance, binary %s', async binary => {
	const prefix = 'inttest-cursor-viewers:' + randomUUID() + ':', options = { binary, ttlSeconds: 1 };
	const watching = await serve(prefix, options), moving = await serve(prefix, options);
	const before = await page(watching, true);
	const mover = await join(moving, 'still', 7);
	await expect.poll(before.drawn, WAIT).toEqual({ still: 7 });
	before.leave();
	before.connection.close();
	await expect.poll(async () => (await moving.cursors.list(ROOM)).length, WAIT).toBe(0);
	await new Promise(resolve => setTimeout(resolve, 1000));

	const after = await page(watching, true);
	await expect.poll(after.drawn, WAIT).toEqual({ still: 7 });
	mover.move(8);
	await expect.poll(after.drawn, WAIT).toEqual({ still: 8 });
});

it.runIf(nativeTestServer)('sends nothing to a viewer without a grant, also when it is withdrawn while Redis is read', async () => {
	const prefix = 'inttest-cursor-viewers:' + randomUUID() + ':', options = { armed: true, binary: false };
	const watching = await serve(prefix, options), moving = await serve(prefix, options);
	const mover = await join(moving, 'mover', 1);
	await expect.poll(async () => (await moving.cursors.list(ROOM)).length, WAIT).toBe(1);

	const [stranger, revoked, granted] = [await open(watching, 'stranger'), await open(watching, 'revoked'), await open(watching, 'granted')];
	stranger.send({ type: 'cursor-snapshot', topic: ROOM });
	await stranger.handled();

	const { redis } = watching.client, read = redis.hgetall.bind(redis);
	const entered = Promise.withResolvers(), release = Promise.withResolvers();
	onTestFinished(() => release.resolve());
	redis.hgetall = async (...args) => { entered.resolve(); await release.promise; return read(...args); };
	for (const { ws } of [revoked, granted]) expect(await watching.platform.subscribe(ws, ROOM)).toBeNull();
	revoked.send({ type: 'cursor-snapshot', topic: ROOM });
	await entered.promise;
	granted.send({ type: 'cursor-snapshot', topic: ROOM });
	await granted.handled();
	watching.platform.unsubscribe(revoked.ws, ROOM);
	const sent = revoked.tap().length;
	release.resolve();

	const x = ({ tap }) => tap().flatMap(({ event, data }) => event === 'bulk' ? data : event === 'update' ? [data] : []).at(-1)?.data.x;
	await expect.poll(() => x(granted), WAIT).toBe(1);
	mover.move(2);
	await expect.poll(() => x(granted), WAIT).toBe(2);
	await Promise.all([stranger.handled(), revoked.handled()]);
	expect(stranger.tap()).toEqual([]);
	// The clock and its own key went out before the withdrawal, nobody's data after it.
	expect(revoked.tap()).toHaveLength(sent);
	expect(revoked.tap().map(({ event }) => event).filter(event => event !== 'time' && event !== 'you')).toEqual([]);
	expect([stranger, revoked, granted].map(({ ws }) => ws.getTopics().toSorted())).toEqual([[], [], [TAP, ROOM].toSorted()]);
});

it.runIf(nativeTestServer)('keeps both subscriptions of a client that asks for the room and its cursors at once', async () => {
	const instance = await serve('inttest-cursor-viewers:' + randomUUID() + ':', { binary: false });
	const viewer = await open(instance, 'viewer');
	viewer.send({ type: 'subscribe', topic: ROOM, ref: 1 });
	viewer.send({ type: 'cursor-snapshot', topic: ROOM });
	await expect.poll(() => viewer.tap().map(({ event }) => event), WAIT).toEqual(['time', 'you', 'catalog', 'bulk']);
	expect(viewer.ws.getTopics().toSorted()).toEqual([TAP, ROOM].toSorted());
	viewer.send({ type: 'unsubscribe', topic: ROOM });
	await expect.poll(() => viewer.ws.getTopics(), WAIT).toEqual([]);
});
