import { afterEach, describe, expect, it, vi } from 'vitest';
import { WebSocket } from 'ws';
import { createCursor as createLocalCursor } from 'svelte-adapter-uws/plugins/cursor';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { createCursor } from '../../src/redis/cursor.js';
import { mockRedisClient } from '../helpers/mock-redis.js';

const trackers = vi.hoisted(() => []);
vi.mock('../../src/redis/cursor/scheduler.js', async (importOriginal) => {
	const original = await importOriginal();
	return { ...original, createScheduler(deps) { trackers.push(deps); return original.createScheduler(deps); } };
});

let uWS;
try { uWS = (await import('svelte-adapter-uws/internal/native')).default; } catch { uWS = null; }
if (!uWS && process.env.REQUIRE_UWS === '1') throw new Error('uWebSockets.js is required');

const options = { select: ({ id }) => ({ id }), binary: false, throttle: 0 };
const TAP = '__cursor:room';
const cleanups = [];
afterEach(async () => { for (const cleanup of cleanups.splice(0).reverse()) await cleanup(); trackers.length = 0; });

/** One server whose handler exports the plugin hooks, and its sockets by id. */
async function serve(make, { armed = false, message = (ws, ctx, cursors) => cursors.hooks.message(ws, ctx), ...extra } = {}) {
	const redis = mockRedisClient('viewers:'), cursor = make(redis, { ...options, ...extra });
	let park = null;
	const server = await createTestServer({
		authorizeWireSubscribe: armed,
		handler: {
			subscribe: cursor.hooks.subscribe, close: cursor.hooks.close,
			upgrade: ({ headers }) => ({ id: headers['x-id'] }),
			message(ws, ctx) {
				if (ctx.msg?.type === 'ping') { ctx.platform.send(ws, 'control', 'pong', null); return; }
				let platform = ctx.platform;
				if (park && ctx.msg?.type === 'cursor-snapshot') {
					const { entered, release, check } = park;
					park = null;
					platform = Object.create(ctx.platform, { checkSubscribe: { value: async (...args) => {
						entered.resolve();
						const verdict = await ctx.platform.checkSubscribe(...args);
						await release.promise;
						check?.();
						return verdict;
					} } });
				}
				return message(ws, { ...ctx, platform }, cursor);
			}
		}
	});
	cleanups.push(() => cursor.destroy?.(), () => server.close());
	async function open(id) {
		const socket = server.track(new WebSocket(server.wsUrl, { headers: { 'x-id': id } })), frames = [];
		const append = (frame) => { if (frame.type === 'batch') frame.events.forEach(append); else frames.push(frame); };
		socket.on('message', (raw, binary) => { if (!binary) append(JSON.parse(raw.toString())); });
		await new Promise((resolve, reject) => { socket.once('open', resolve); socket.once('error', reject); });
		const ws = [...server.wsConnections].find((entry) => entry.getUserData().id === id);
		let pings = 0;
		return {
			socket, ws, send: (frame) => socket.send(JSON.stringify(frame)),
			ask() { socket.send(JSON.stringify({ type: 'cursor-snapshot', topic: 'room' })); },
			tap: () => frames.filter((frame) => frame.topic === TAP && frame.event),
			/** The server has handled every frame sent so far, and its answers have arrived. */
			async handled(delay = 0) {
				if (delay) await new Promise((resolve) => setTimeout(resolve, delay));
				pings++;
				socket.send(JSON.stringify({ type: 'ping' }));
				await expect.poll(() => frames.filter((frame) => frame.event === 'pong').length).toBe(pings);
			}
		};
	}
	const members = [];
	return {
		cursor, redis, server, open,
		async move(id, x) {
			let member = members.find((entry) => entry.id === id);
			if (!member) members.push(member = { id, ...await open(id) }), await cursor.attach(member.ws, 'room', server.platform);
			cursor.update(member.ws, 'room', { x }, server.platform);
			return member;
		},
		/** Hold the next check of a client's request; `then` runs in the turn it answers. */
		parkCheck(then) {
			const entered = Promise.withResolvers(), release = Promise.withResolvers();
			park = { entered, release, check: then };
			return { entered: entered.promise, release: release.resolve };
		}
	};
}
const drawn = (viewer) => {
	const users = new Map(), positions = new Map();
	for (const { event, data } of viewer.tap()) {
		if (event === 'catalog') { users.clear(); for (const { key, user } of data) users.set(key, user.id); }
		if (event === 'join') users.set(data.key, data.user.id);
		if (event === 'update') positions.set(data.key, data.data.x);
		if (event === 'bulk') for (const { key, data: position } of data) positions.set(key, position.x);
		if (event === 'remove') { users.delete(data.key); positions.delete(data.key); }
	}
	return Object.fromEntries([...positions].filter(([key]) => users.has(key)).map(([key, x]) => [users.get(key), x]));
};

const redisCursor = (redis, extra) => createCursor(redis, extra);

describe.runIf(uWS).each([
	['in-memory', (_redis, extra) => createLocalCursor(extra)],
	['Redis', redisCursor]
])('a viewer who does not join the room (%s cursors)', (kind, make) => {
	it('receives the positions and every later join, move and leave', async () => {
		const app = await serve(make);
		await app.move('first', 1);
		const viewer = await app.open('viewer');
		viewer.ask();
		await expect.poll(() => drawn(viewer)).toEqual({ first: 1 });
		const later = await app.move('later', 2);
		await expect.poll(() => drawn(viewer)).toEqual({ first: 1, later: 2 });
		await app.move('later', 3);
		await expect.poll(() => drawn(viewer)).toEqual({ first: 1, later: 3 });
		later.socket.close();
		await expect.poll(() => drawn(viewer)).toEqual({ first: 1 });
		expect(viewer.ws.getTopics()).toEqual([TAP]);
		expect((await app.cursor.list('room')).map((entry) => entry.user.id)).toEqual(['first']);
	});

	it('receives nothing without a grant when the gate is armed', async () => {
		const app = await serve(make, { armed: true });
		await app.move('member', 1);
		const viewer = await app.open('viewer');
		viewer.ask();
		await app.cursor.snapshot(viewer.ws, 'room', app.server.platform);
		await app.move('member', 2);
		await viewer.handled(40);
		expect(viewer.tap()).toEqual([]);
		expect(viewer.ws.getTopics()).toEqual([]);

		expect(await app.server.platform.subscribe(viewer.ws, 'room')).toBeNull();
		viewer.ask();
		await expect.poll(() => drawn(viewer)).toEqual({ member: 2 });
		await app.move('member', 3);
		await expect.poll(() => drawn(viewer)).toEqual({ member: 3 });
		app.server.platform.unsubscribe(viewer.ws, 'room');
		await viewer.handled(40);
		const before = viewer.tap().length;
		await app.move('member', 4);
		await viewer.handled(40);
		expect(viewer.tap()).toHaveLength(before);
		expect(viewer.ws.getTopics()).toEqual([]);
	});

	it.each([
		['unsubscribes from the cursors', (viewer) => viewer.send({ type: 'unsubscribe', topic: TAP })],
		['unsubscribes from the room', (viewer) => viewer.send({ type: 'unsubscribe', topic: 'room' })],
		['closes', (viewer) => viewer.socket.close()]
	])('leaves nothing behind when it %s', async (_name, leave) => {
		const app = await serve(make);
		const viewer = await app.open('viewer');
		viewer.ask();
		await expect.poll(() => viewer.tap().map((frame) => frame.event)).toEqual(['time', 'you', 'catalog', 'bulk']);
		if (kind === 'Redis') expect(trackers.at(-1).hasLocalInterest('room')).toBe(true);
		leave(viewer);
		await expect.poll(() => app.server.platform.subscribers(TAP)).toBe(0);
		if (kind !== 'Redis') return;
		// The relay's moves of this room are nobody's business here any more.
		await expect.poll(() => trackers.at(-1).hasLocalInterest('room')).toBe(false);
		await expect.poll(() => trackers.at(-1).wsState.get(viewer.ws)).toBeUndefined();
		expect(trackers.at(-1).topicFlush.size).toBe(0);
	});
});

it.runIf(uWS)('sends a viewer nothing when its grant is revoked while the request waits for its turn', async () => {
	const app = await serve(redisCursor, { armed: true, snapshotRateLimit: { cooldownMs: 1000 } });
	await app.move('member', 1);
	const viewer = await app.open('viewer');
	await app.server.platform.subscribe(viewer.ws, 'room');
	// Served, which starts the cooldown the second request waits for.
	viewer.ask();
	await viewer.handled();
	const served = viewer.tap().length;
	expect(served).toBeGreaterThan(0);
	viewer.ask();
	await viewer.handled();
	app.server.platform.unsubscribe(viewer.ws, 'room');
	await app.server.platform.subscribe(viewer.ws, 'room');
	await viewer.handled(1100);
	await app.move('member', 2);
	await viewer.handled(40);
	expect(viewer.tap().slice(served)).toEqual([]);
	expect(viewer.ws.getTopics()).toEqual(['room']);
});

it.runIf(uWS)('sends a viewer nothing after its grant is revoked in any turn after the check', async () => {
	// The request passes many promise turns between the check's answer and the
	// last frame. Whichever one the revocation hits, it ends everything.
	const app = await serve(redisCursor, { armed: true, snapshotRateLimit: false });
	await app.move('member', 1);
	const state = trackers.at(-1);
	let nothing = 0, everything = 0;
	for (let turns = 0; turns < 60; turns++) {
		const viewer = await app.open('viewer-' + turns);
		await app.server.platform.subscribe(viewer.ws, 'room');
		let late = null;
		const { send } = viewer.ws;
		viewer.ws.send = function (...args) { if (late !== null && String(args[0]).includes(TAP)) late++; return send.apply(this, args); };
		const parked = app.parkCheck(async () => {
			for (let i = 0; i < turns; i++) await null;
			app.server.platform.unsubscribe(viewer.ws, 'room');
			late = 0;
		});
		viewer.ask();
		await parked.entered;
		parked.release();
		await viewer.handled(5);
		await app.move('member', turns);
		await viewer.handled(20);
		expect(late).toBe(0);
		expect(viewer.ws.getTopics()).toEqual([]);
		expect(state.wsState.get(viewer.ws)?.member.size ?? 0).toBe(0);
		if (viewer.tap().length === 0) nothing++;
		if (viewer.tap().length === 4) everything++;
		viewer.socket.close();
	}
	// The turns reach from before the subscription to after the last frame.
	expect([nothing > 0, everything > 0]).toEqual([true, true]);
}, 30_000);

it.runIf(uWS)('lets a reader watch but not move when the message hook drops its moves', async () => {
	const app = await serve(redisCursor, {
		message(ws, { msg, platform }, cursors) {
			if (!msg || (msg.type === 'cursor' && ws.getUserData().id === 'reader')) return;
			return cursors.hooks.message(ws, { msg, platform });
		}
	});
	const [reader, editor] = [await app.open('reader'), await app.open('editor')];
	for (const viewer of [reader, editor]) {
		viewer.ask();
		await expect.poll(() => viewer.tap()).toHaveLength(4);
	}
	reader.send({ type: 'cursor', topic: 'room', data: { x: 1 } });
	// The adapter parses only frames that start with their type.
	reader.send({ topic: 'room', type: 'cursor', data: { x: 2 } });
	await reader.handled();
	editor.send({ type: 'cursor', topic: 'room', data: { x: 3 } });
	await expect.poll(() => drawn(reader)).toEqual({ editor: 3 });
	expect((await app.cursor.list('room')).map(({ user }) => user.id)).toEqual(['editor']);
});

it.runIf(uWS)('keeps no record of a viewer whose socket closes in any turn after the check', async () => {
	const app = await serve(redisCursor, { snapshotRateLimit: false });
	await app.cursor.list('room');
	const state = trackers.at(-1);
	for (let turns = 0; turns < 60; turns++) {
		const viewer = await app.open('viewer-' + turns);
		const closed = new Promise((resolve) => viewer.socket.once('close', resolve));
		const parked = app.parkCheck(async () => {
			for (let i = 0; i < turns; i++) await null;
			viewer.ws.close();
		});
		viewer.ask();
		await parked.entered;
		parked.release();
		await closed;
		// The in-memory hash answers within a few turns of the event loop.
		await new Promise((resolve) => setTimeout(resolve, 5));
		expect(state.wsState.get(viewer.ws)).toBeUndefined();
		expect(state.hasLocalInterest('room')).toBe(false);
	}
}, 30_000);

it.runIf(uWS)('keeps the subscription of an attached socket whose own request is refused', async () => {
	const app = await serve(redisCursor, { armed: true, message(ws, ctx, cursors) {
		const refuses = ctx.msg?.type === 'cursor-snapshot' && ws.getUserData().id === 'viewer';
		const platform = refuses ? Object.create(ctx.platform, { checkSubscribe: { value: async () => 'FORBIDDEN' } }) : ctx.platform;
		return cursors.hooks.message(ws, { ...ctx, platform });
	} });
	const viewer = await app.open('viewer');
	await app.cursor.attach(viewer.ws, 'room', app.server.platform);
	await expect.poll(() => viewer.tap()).toHaveLength(4);
	viewer.ask();
	await viewer.handled(40);
	expect(viewer.tap()).toHaveLength(4);
	await app.move('member', 1);
	await expect.poll(() => drawn(viewer)).toEqual({ member: 1 });
	expect(viewer.ws.getTopics()).toEqual([TAP]);
});
