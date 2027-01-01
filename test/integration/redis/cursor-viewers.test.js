import { expect, it, onTestFinished, vi } from 'vitest';
import { randomUUID } from 'node:crypto';
import { existsSync } from 'node:fs';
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
	// Nobody sees the viewer, on either instance. On a Cluster the removal can be
	// announced before the node that stores the room has taken it.
	await expect.poll(async () => (await watching.cursors.list(ROOM)).map(({ user }) => user.id), WAIT).toEqual(['first']);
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
	await revoked.handled();
	const sent = revoked.tap().length;
	release.resolve();

	const x = ({ tap }) => tap().flatMap(({ event, data }) => event === 'bulk' ? data : event === 'update' ? [data] : []).at(-1)?.data.x;
	const events = ({ tap }) => tap().map(({ event }) => event);
	// Both reads go on in the order of their requests, so the other one has ended too.
	await expect.poll(() => events(granted), WAIT).toContain('bulk');
	await expect.poll(() => x(granted), WAIT).toBe(1);
	mover.move(2);
	await expect.poll(() => x(granted), WAIT).toBe(2);
	await Promise.all([stranger.handled(), revoked.handled()]);
	expect(stranger.tap()).toEqual([]);
	// The clock, its own key and a move that was late on a Cluster can come before
	// the withdrawal. Nothing comes after it, and never what Redis was read for.
	expect(revoked.tap()).toHaveLength(sent);
	expect(events(revoked)).not.toContain('bulk');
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

/** The adapter's client gives the subscription of a page back since it has this module. */
const clientLeaves = existsSync(new URL('./plugins/_shared/tap.js', import.meta.resolve('svelte-adapter-uws/client')));

it.runIf(nativeTestServer).each([
	['detach', ({ cursors, platform }, { ws }) => cursors.detach(ws, ROOM, platform)],
	['an unsubscribe of the cursor topic', (_instance, { send }) => send({ type: 'unsubscribe', topic: TAP })],
	['an unsubscribe of the room', (_instance, { send }) => send({ type: 'unsubscribe', topic: ROOM })],
	['a revocation of the room', ({ platform }, { ws }) => platform.unsubscribe(ws, ROOM)]
])('takes the cursor of a connection off that room only with %s, on both instances', async (_how, leave) => {
	const prefix = 'inttest-cursor-leave:' + randomUUID() + ':', options = { binary: false };
	const local = await serve(prefix, options), peer = await serve(prefix, options), other = '__cursor:other';
	const mover = await join(local, 'mover', 1), viewers = [await open(local, 'near'), await open(peer, 'far')];
	for (const [i, { ws }] of viewers.entries()) for (const topic of [ROOM, 'other']) await [local, peer][i].cursors.attach(ws, topic, [local, peer][i].platform);
	await local.cursors.attach(mover.ws, 'other', local.platform);
	mover.send({ type: 'cursor', topic: 'other', data: { x: 1 } });
	const named = (viewer, tap) => viewer.tap(tap).flatMap(({ event, data }) => event === 'catalog' ? data : event === 'join' ? [data] : []).map(({ user }) => user.id);
	for (const viewer of viewers) for (const tap of [TAP, other]) await expect.poll(() => named(viewer, tap), WAIT).toContain('mover');
	// A join is announced before it is stored, and a Cluster does both on two nodes.
	await expect.poll(async () => (await peer.cursors.list(ROOM)).length, WAIT).toBe(1);
	const [{ key }] = await peer.cursors.list(ROOM);

	leave(local, mover);
	const removed = (viewer, tap) => viewer.tap(tap).filter(({ event }) => event === 'remove').map(({ data }) => data.key);
	for (const viewer of viewers) await expect.poll(() => removed(viewer, TAP), WAIT).toEqual([key]);
	// A move that comes too late changes nothing, and one in the other room arrives.
	mover.move(2);
	mover.send({ type: 'cursor', topic: 'other', data: { x: 2 } });
	await expect.poll(async () => (await peer.cursors.list('other')).map(({ data }) => data.x), WAIT).toEqual([2]);
	await expect.poll(() => peer.cursors.list(ROOM), WAIT).toEqual([]);
	for (const instance of [local, peer]) {
		const late = await open(instance, 'late');
		await instance.cursors.attach(late.ws, ROOM, instance.platform);
		await late.handled();
		expect(named(late, TAP)).toEqual([]);
	}
	for (const viewer of viewers) expect([removed(viewer, TAP), removed(viewer, other)]).toEqual([[key], []]);
});

it.runIf(nativeTestServer)('keeps the cursor of somebody who leaves and comes back at once', async () => {
	const prefix = 'inttest-cursor-leave:' + randomUUID() + ':', options = { binary: false };
	const local = await serve(prefix, options), peer = await serve(prefix, options);
	const mover = await join(local, 'mover', 1), viewer = await open(peer, 'viewer');
	await peer.cursors.attach(viewer.ws, ROOM, peer.platform);
	await expect.poll(async () => (await peer.cursors.list(ROOM)).length, WAIT).toBe(1);
	for (let x = 2; x < 30; x++) {
		mover.send({ type: 'unsubscribe', topic: TAP });
		mover.send({ type: 'cursor-snapshot', topic: ROOM });
		await mover.handled();
		await expect.poll(() => mover.ws.isSubscribed(TAP), WAIT).toBe(true);
		mover.move(x);
	}
	await expect.poll(async () => (await peer.cursors.list(ROOM)).map(({ data }) => data.x), WAIT).toEqual([29]);
	// The viewer ends with the cursor shown: nothing removes it after its last join.
	const last = () => viewer.tap().filter(({ event }) => event === 'join' || event === 'remove').at(-1).event;
	await expect.poll(() => viewer.tap().flatMap(({ event, data }) => event === 'bulk' ? data : event === 'update' ? [data] : []).at(-1)?.data.x, WAIT).toBe(29);
	mover.move(30);
	await expect.poll(async () => (await peer.cursors.list(ROOM)).map(({ data }) => data.x), WAIT).toEqual([30]);
	expect(last()).toBe('join');
});

it.runIf(nativeTestServer && clientLeaves)('takes the cursor along when a page is left with its connection open', async () => {
	const prefix = 'inttest-cursor-leave:' + randomUUID() + ':';
	const local = await serve(prefix), peer = await serve(prefix, { binary: false });
	const viewer = await open(peer, 'far');
	await peer.cursors.attach(viewer.ws, ROOM, peer.platform);
	const left = await page(local, false);
	const { move } = await import('svelte-adapter-uws/plugins/cursor/store');
	await expect.poll(() => local.platform.subscribers(TAP), WAIT).toBe(1);
	move(ROOM, { x: 1, y: 1 });
	await expect.poll(async () => (await peer.cursors.list(ROOM)).length, WAIT).toBe(1);
	left.leave();
	await expect.poll(() => viewer.tap().filter(({ event }) => event === 'remove').length, WAIT).toBe(1);
	expect(await peer.cursors.list(ROOM)).toEqual([]);
	expect([local.server.wsConnections.size, local.platform.subscribers(TAP)]).toEqual([1, 0]);
});
