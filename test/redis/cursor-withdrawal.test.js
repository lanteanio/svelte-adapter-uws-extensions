import { afterEach, describe, expect, it, vi } from 'vitest';
import { createTestServer } from 'svelte-adapter-uws/testing';
import * as subscriptions from 'svelte-adapter-uws/subscriptions';
import { createCursor as createMemoryCursor, WsClosedError as AdapterWsClosedError } from 'svelte-adapter-uws/plugins/cursor';
import { createCursor } from '../../src/redis/cursor.js';
import { mockRedisClient } from '../../src/testing/mock-redis.js';
import { mockPlatform } from '../../src/testing/mock-platform.js';
import { mockWs } from '../../src/testing/mock-ws.js';
import { WS_SUBSCRIPTIONS, addWsSubscription } from '../../src/shared/ws-subscriptions.js';
import { walkPlatform } from '../helpers/walk-platform.js';

let uWS;
try { uWS = (await import('svelte-adapter-uws/internal/native')).default; } catch { uWS = null; }
if (!uWS && process.env.REQUIRE_UWS === '1') throw new Error('uWebSockets.js is required');
const describeUWS = uWS ? describe : describe.skip;

const options = { binary: false, throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 };
const rect = { x: 0, y: 0, w: 10, h: 10 };
const trackers = [];
afterEach(() => { for (const cursor of trackers.splice(0)) cursor.destroy(); });

function setup(extra = {}) {
	const client = mockRedisClient('withdrawal:');
	const cursor = createCursor(client, { ...options, ...extra });
	trackers.push(cursor);
	return { client, cursor, platform: mockPlatform(), ws: mockWs({ id: 'viewer' }) };
}
const move = (cursor, ws, platform, x = 1, topic = 'board') =>
	cursor.hooks.message(ws, { data: { type: 'cursor', topic, data: { x, y: 0 } }, platform });
const report = (cursor, ws, platform, topic = 'board') =>
	cursor.hooks.message(ws, { data: { type: 'cursor-viewport', topic, rect }, platform });
const positions = (platform) => [...platform.published, ...platform.sent].filter((frame) => frame.event === 'update' || (frame.event === 'bulk' && frame.data.length > 0));
const roster = (platform) => platform.sent.filter((frame) => frame.event === 'catalog' || frame.event === 'bulk');
const relayed = (spy) => spy.mock.calls.map(([, value]) => JSON.parse(value).event);

function deferred() {
	let resolve;
	const promise = new Promise((done) => { resolve = done; });
	return { promise, resolve };
}
async function seed(client) {
	await client.redis.hset(client.key('cursor:{board}'), 'peer:1', JSON.stringify({ user: { id: 'peer' }, data: { x: 7, y: 8 }, ts: Date.now() }));
}
/** Park the next read of the board's hash until `release()`. */
function pauseRead(client) {
	const entered = deferred(), release = deferred(), read = client.redis.hgetall.bind(client.redis);
	let armed = true;
	client.redis.hgetall = async (key) => {
		if (armed && key === client.key('cursor:{board}')) { armed = false; entered.resolve(); await release.promise; }
		return read(key);
	};
	return { entered: entered.promise, release: release.resolve };
}

describe('cursor frames are judged on the live tap', () => {
	it.each([
		['the tap is released natively', (platform, ws) => ws.unsubscribe('__cursor:board')],
		['the platform unsubscribes the tap', (platform, ws) => platform.unsubscribe(ws, '__cursor:board')]
	])('refuses cursor and viewport frames once %s, without a call into the tracker', async (_label, withdraw) => {
		const { cursor, client, ws } = setup({ viewport: true });
		const platform = walkPlatform();
		await cursor.attach(ws, 'board', platform);
		move(cursor, ws, platform, 1);
		await new Promise((resolve) => setImmediate(resolve));
		const row = await client.redis.hgetall(client.key('cursor:{board}'));
		expect(positions(platform)).toHaveLength(1);

		withdraw(platform, ws);
		platform.reset();
		const bus = vi.spyOn(client.redis, 'publish');
		move(cursor, ws, platform, 2);
		report(cursor, ws, platform);
		await new Promise((resolve) => setImmediate(resolve));

		// Nothing delivered, nothing written to the room's hash, nothing
		// relayed to the other instances, no viewport recorded.
		expect(positions(platform)).toEqual([]);
		expect(await client.redis.hgetall(client.key('cursor:{board}'))).toEqual(row);
		expect(relayed(bus)).toEqual([]);
		expect(cursor.viewportFor(ws, 'board')).toBeNull();
		expect(ws.getUserData()[WS_SUBSCRIPTIONS].has('__cursor:board')).toBe(false);
	});

	it('does not announce a revoked socket that never moved', async () => {
		const { cursor, client, platform, ws } = setup();
		await cursor.attach(ws, 'board', platform);
		ws.unsubscribe('__cursor:board');
		platform.reset();
		const bus = vi.spyOn(client.redis, 'publish');
		move(cursor, ws, platform, 3);
		await new Promise((resolve) => setImmediate(resolve));
		expect(platform.published.map((frame) => frame.event)).toEqual([]);
		expect(relayed(bus)).toEqual([]);
		expect(await client.redis.hgetall(client.key('cursor:{board}'))).toEqual({});
		expect(cursor.stats().activeTopicsTotal).toBe(0);
	});

	it('keeps another room writable when one tap is withdrawn', async () => {
		const { cursor, platform, ws } = setup();
		await cursor.attach(ws, 'board', platform);
		await cursor.attach(ws, 'other', platform);
		ws.unsubscribe('__cursor:board');
		platform.reset();
		move(cursor, ws, platform, 2, 'board');
		move(cursor, ws, platform, 9, 'other');
		expect(positions(platform).map((frame) => frame.topic)).toEqual(['__cursor:other']);
	});

	it('accepts writes again only after a fresh authorized attach', async () => {
		const { cursor, platform, ws } = setup();
		await cursor.attach(ws, 'board', platform);
		ws.unsubscribe('__cursor:board');
		move(cursor, ws, platform, 2);
		expect(positions(platform)).toEqual([]);
		await cursor.attach(ws, 'board', platform);
		move(cursor, ws, platform, 3);
		expect(positions(platform)).toHaveLength(1);
	});

	it('does not trust a subscription-registry entry no native membership backs', () => {
		const { cursor, platform, ws } = setup();
		ws.getUserData()[WS_SUBSCRIPTIONS].add('__cursor:board');
		move(cursor, ws, platform);
		expect(positions(platform)).toEqual([]);
		expect(ws.getUserData()[WS_SUBSCRIPTIONS].has('__cursor:board')).toBe(false);
	});

	it('accepts a tap a trusted server path installed without attach', () => {
		const { cursor, platform, ws } = setup();
		platform.subscribe(ws, '__cursor:board');
		move(cursor, ws, platform);
		expect(positions(platform)).toHaveLength(1);
	});

	it('fails closed when the native membership query throws', async () => {
		const { cursor, platform, ws } = setup();
		await cursor.attach(ws, 'board', platform);
		ws.isSubscribed = () => { throw new Error('closed'); };
		move(cursor, ws, platform);
		expect(positions(platform)).toEqual([]);
	});

	it.each([
		['throws', (platform) => { platform.unsubscribe = () => { throw new Error('unavailable'); }; return platform; }],
		['is absent', () => undefined]
	])('releases the tap on detach when the platform %s', async (_label, prepare) => {
		const { cursor, platform, ws } = setup();
		await cursor.attach(ws, 'board', platform);
		cursor.detach(ws, 'board', prepare(platform));
		expect(ws.isSubscribed('__cursor:board')).toBe(false);
		expect(ws.getUserData()[WS_SUBSCRIPTIONS].has('__cursor:board')).toBe(false);
		platform.reset();
		move(cursor, ws, platform);
		expect(positions(platform)).toEqual([]);
	});
});

describe('roster reads stop with the room', () => {
	it.each([
		['the tap is released natively', (cursor, ws, platform) => ws.unsubscribe('__cursor:board')],
		['the platform unsubscribes the tap', (cursor, ws, platform) => platform.unsubscribe(ws, '__cursor:board')],
		['the socket is detached', (cursor, ws, platform) => cursor.detach(ws, 'board', platform)],
		['the socket closes', (cursor, ws, platform) => cursor.hooks.close(ws, { platform })]
	])('sends no roster from a read in flight when %s', async (_label, withdraw) => {
		const { cursor, client, platform, ws } = setup();
		await seed(client);
		await cursor.attach(ws, 'board', platform);
		platform.reset();
		const read = pauseRead(client);
		const pending = cursor.snapshot(ws, 'board', platform);
		await read.entered;
		await withdraw(cursor, ws, platform);
		read.release();
		await pending;
		expect(roster(platform)).toEqual([]);
	});

	it('sends no roster from the attach read when the tap goes away during it', async () => {
		const { cursor, client, platform, ws } = setup();
		await seed(client);
		const read = pauseRead(client);
		const pending = cursor.attach(ws, 'board', platform);
		await read.entered;
		ws.unsubscribe('__cursor:board');
		read.release();
		await pending;
		expect(roster(platform)).toEqual([]);
	});

	it('sends no roster to a socket that lost its tap while the observer check ran', async () => {
		const { cursor, client, platform, ws } = setup();
		await seed(client);
		await cursor.attach(ws, 'board', platform);
		platform.reset();
		const entered = deferred(), release = deferred();
		platform.checkSubscribe = async () => { entered.resolve(); await release.promise; return null; };
		const pending = cursor.snapshot(ws, 'board', platform);
		await entered.promise;
		ws.unsubscribe('__cursor:board');
		release.resolve();
		await pending;
		expect(platform.sent).toEqual([]);
	});

	it('stops a snapshot when sending its catalog withdraws the tap', async () => {
		const { cursor, client, platform, ws } = setup();
		await cursor.attach(ws, 'board', platform);
		await seed(client);
		platform.reset();
		const send = platform.send.bind(platform);
		platform.send = (...args) => {
			const result = send(...args);
			if (args[2] === 'catalog') platform.unsubscribe(ws, '__cursor:board');
			return result;
		};
		await cursor.snapshot(ws, 'board', platform);
		expect(roster(platform).map(frame => frame.event)).toEqual(['catalog']);
		expect(ws.isSubscribed('__cursor:board')).toBe(false);
	});

	it('keeps an authorized one-shot read for a socket that never held the tap', async () => {
		const { cursor, client, platform, ws } = setup();
		await seed(client);
		await cursor.snapshot(ws, 'board', platform);
		expect(platform.sent.map((frame) => frame.event)).toEqual(['time', 'you', 'catalog', 'bulk']);
		expect(ws.isSubscribed('__cursor:board')).toBe(false);
		platform.reset();
		move(cursor, ws, platform);
		expect(positions(platform)).toEqual([]);
	});

	it('sends no roster to a socket without the tap when its room is revoked during the read', async () => {
		const { cursor, client, platform, ws } = setup();
		await seed(client);
		addWsSubscription(ws, 'board');
		const read = pauseRead(client);
		const pending = cursor.snapshot(ws, 'board', platform);
		await read.entered;
		platform.unsubscribe(ws, 'board');
		read.release();
		await pending;
		expect(roster(platform)).toEqual([]);
		addWsSubscription(ws, 'board');
		await cursor.snapshot(ws, 'board', platform);
		expect(roster(platform).map(frame => frame.event)).toEqual(['catalog', 'bulk']);
	});

	it('does not allocate an identity for a socket the time frame closed', async () => {
		let projections = 0;
		const { cursor, platform, ws } = setup({ select() { projections++; return { id: 'viewer' }; } });
		const send = platform.send.bind(platform);
		platform.send = (...args) => {
			const result = send(...args);
			if (args[2] === 'time') { ws.close(); cursor.hooks.close(ws, { platform }); }
			return result;
		};
		await cursor.snapshot(ws, 'board', platform);
		expect(projections).toBe(0);
		expect(platform.sent.map((frame) => frame.event)).toEqual(['time']);
	});

	it('installs the tap in the subscribe hook, so a frame during its roster read keeps one identity', async () => {
		const { cursor, client, platform, ws } = setup();
		await seed(client);
		await cursor.attach(mockWs({ id: 'other' }), 'board', platform);
		platform.reset();
		const read = pauseRead(client);
		const pending = cursor.hooks.subscribe(ws, '__cursor:board', { platform });
		await read.entered;
		expect(ws.isSubscribed('__cursor:board')).toBe(true);
		const key = platform.sent.find((frame) => frame.ws === ws && frame.event === 'you').data.key;
		move(cursor, ws, platform, 1);
		read.release();
		expect(await pending).toBeUndefined();
		const own = platform.sent.filter((frame) => frame.ws === ws);
		// The first move sends its own `you`, under the key the snapshot gave.
		expect(own.map((frame) => frame.event)).toEqual(['time', 'you', 'you', 'catalog', 'bulk']);
		expect(own.filter((frame) => frame.event === 'you').every((frame) => frame.data.key === key)).toBe(true);
		expect(platform.published.find((frame) => frame.event === 'join').data.key).toBe(key);
	});

	it('sends no roster from a subscribe-hook read whose tap is revoked during it', async () => {
		const { cursor, client, platform, ws } = setup();
		await seed(client);
		await cursor.attach(mockWs({ id: 'other' }), 'board', platform);
		platform.reset();
		const read = pauseRead(client);
		const pending = cursor.hooks.subscribe(ws, '__cursor:board', { platform });
		await read.entered;
		platform.unsubscribe(ws, '__cursor:board');
		read.release();
		await pending;
		expect(platform.sent.filter((frame) => frame.ws === ws).map((frame) => frame.event)).toEqual(['time', 'you']);
	});

	it('answers RATE_LIMITED from the subscribe hook at the subscription cap', async () => {
		const { cursor, platform } = setup();
		const ws = mockWs({ id: 'viewer' });
		// A registry already at the adapter's per-connection cap (65,536
		// topics) refuses a new topic.
		const subs = ws.getUserData()[WS_SUBSCRIPTIONS];
		for (let i = 0; subs.size < 65536; i++) subs.add('t' + i);
		const verdict = await cursor.hooks.subscribe(ws, '__cursor:board', { platform });
		subs.clear();
		expect(verdict).toBe('RATE_LIMITED');
		expect(ws.isSubscribed('__cursor:board')).toBe(false);
		expect(platform.sent).toHaveLength(0);
	});

	it('rejects explicit attach at capacity and admits the socket after a slot opens', async () => {
		const { cursor, ws, platform } = setup();
		const subs = ws.getUserData()[WS_SUBSCRIPTIONS];
		for (let i = 0; subs.size < 65536; i++) subs.add('t' + i);
		await expect(cursor.attach(ws, 'board', platform)).rejects.toMatchObject({ name: 'SubscribeDeniedError', reason: 'RATE_LIMITED' });
		expect(ws.isSubscribed('__cursor:board')).toBe(false);
		expect(platform.sent).toEqual([]);
		subs.delete('t0');
		await cursor.attach(ws, 'board', platform);
		expect(ws.isSubscribed('__cursor:board')).toBe(true);
	});

	it('sends nothing more from a subscribe-hook read the socket was detached from', async () => {
		const { cursor, client, platform, ws } = setup();
		await seed(client);
		// Open the relay first, so its own first catch-up cannot answer the read.
		await cursor.attach(mockWs({ id: 'other' }), 'board', platform);
		platform.reset();
		const read = pauseRead(client);
		const pending = cursor.hooks.subscribe(ws, '__cursor:board', { platform });
		await read.entered;
		cursor.detach(ws, 'board', platform);
		read.release();
		await pending;
		expect(platform.sent.map((frame) => frame.event)).toEqual(['time', 'you']);
		move(cursor, ws, platform);
		expect(positions(platform)).toEqual([]);
	});
});

/** Park the next `platform.checkSubscribe` until `release()`. */
function parkAuthorization(platform) {
	const entered = deferred(), release = deferred(), check = platform.checkSubscribe.bind(platform);
	let armed = true;
	platform.checkSubscribe = async (...args) => {
		if (armed) { armed = false; entered.resolve(); await release.promise; }
		return check(...args);
	};
	return { entered: entered.promise, release: release.resolve };
}
const settle = (promise) => promise.then((value) => ({ value }), (error) => ({ error }));
const authorizationPaths = [
	['the subscribe hook', (cursor, ws, platform) => cursor.hooks.subscribe(ws, '__cursor:board', { platform }), { value: 'FORBIDDEN' }],
	['attach', (cursor, ws, platform) => cursor.attach(ws, 'board', platform), { error: expect.objectContaining({ name: 'SubscribeDeniedError', reason: 'FORBIDDEN' }) }]
];

describe('cursor and peer pending-lane parity', () => {
	function pair() {
		const redis = setup(), memory = createMemoryCursor({ binary: false });
		return { cursors: [redis.cursor, memory], ws: redis.ws, platform: redis.platform, memory };
	}

	it('preserves independent base membership after a cancelled tap and a completed rejoin', async () => {
		const { cursors, ws, platform, memory } = pair();
		try {
			for (const cursor of cursors) {
				const parked = parkAuthorization(platform);
				const first = settle(cursor.attach(ws, 'board', platform));
				await parked.entered;
				subscriptions.trackedUnsubscribe(ws, 'board');
				cursor.detach(ws, 'board', platform);
				expect(await subscriptions.pendingSubscribe(ws, 'board', lane => lane.install())).toEqual({ allowed: true, live: true });
				await cursor.attach(ws, 'board', platform);
				parked.release();
				expect(await first).toEqual({ error: expect.objectContaining({ reason: 'FORBIDDEN' }) });
				expect(ws.isSubscribed('board')).toBe(true);
				expect(ws.isSubscribed('__cursor:board')).toBe(true);
				cursor.detach(ws, 'board', platform);
				subscriptions.trackedUnsubscribe(ws, 'board');
			}
		} finally { memory.clear(); }
	});

	it('settles a denied base check and does not create base membership on an allowed attach', async () => {
		const { cursors, ws, platform, memory } = pair();
		try {
			for (const cursor of cursors) {
				platform.checkSubscribe = async () => {
					subscriptions.trackedSubscribe(ws, 'board');
					return 'FORBIDDEN';
				};
				await expect(cursor.attach(ws, 'board', platform)).rejects.toMatchObject({ reason: 'FORBIDDEN' });
				expect(ws.isSubscribed('board')).toBe(false);
				platform.checkSubscribe = async () => null;
				await cursor.attach(ws, 'board', platform);
				expect(ws.isSubscribed('board')).toBe(false);
				expect(ws.isSubscribed('__cursor:board')).toBe(true);
				cursor.detach(ws, 'board', platform);
			}
		} finally { memory.clear(); }
	});

	it('distinguishes a declined pending lane from a refused tracked install', async () => {
		const { cursors, ws, platform, memory } = pair();
		const parked = deferred(), waits = [];
		try {
			// Use one in-memory socket and the public adapter accounting.
			for (let i = 0; i < 4096; i++) {
				let entered = false;
				waits.push(subscriptions.pendingSubscribe(ws, 'pending', async () => { entered = true; await parked.promise; return false; }));
				if (!entered) break;
			}
			const auth = vi.spyOn(platform, 'checkSubscribe');
			for (const cursor of cursors) {
				await expect(cursor.attach(ws, 'board', platform)).rejects.toMatchObject({ reason: 'FORBIDDEN' });
				expect(await cursor.hooks.subscribe(ws, '__cursor:board', { platform })).toBe('FORBIDDEN');
			}
			expect(auth).not.toHaveBeenCalled();
		} finally {
			parked.resolve();
			await Promise.all(waits);
			memory.clear();
		}
	});
});

describe('a room withdrawn while its authorization is parked', () => {
	it('keeps the later attach when a platform-free detach cancels its predecessor', async () => {
		const { cursor, ws, platform } = setup();
		const auth = parkAuthorization(platform);
		const first = settle(cursor.attach(ws, 'board', platform));
		await auth.entered;
		cursor.detach(ws, 'board');
		await cursor.attach(ws, 'board', platform);
		const frames = platform.sent.length;
		auth.release();
		expect(await first).toEqual({ error: expect.objectContaining({ name: 'SubscribeDeniedError', reason: 'FORBIDDEN' }) });
		expect(ws.isSubscribed('__cursor:board')).toBe(true);
		expect(platform.sent).toHaveLength(frames);
	});

	it('reports the adapter close error when the socket closes during authorization', async () => {
		const { cursor, ws, platform } = setup();
		const auth = parkAuthorization(platform);
		const pending = settle(cursor.attach(ws, 'board', platform));
		await auth.entered;
		ws.close();
		cursor.hooks.close(ws, { platform });
		auth.release();
		expect(await pending).toEqual({ error: expect.objectContaining({
			name: 'WsClosedError',
			code: 'WS_CLOSED',
			message: new AdapterWsClosedError('cursor.attach', 'board').message,
			topic: 'board'
		}) });
		expect(platform.sent).toEqual([]);
	});

	it.each(authorizationPaths)('%s installs nothing for a socket that held the room when it began', async (_label, start, refused) => {
		const { cursor, client, platform, ws } = setup();
		await seed(client);
		platform.subscribe(ws, 'board');
		const auth = parkAuthorization(platform);
		const outcome = settle(start(cursor, ws, platform));
		await auth.entered;
		platform.unsubscribe(ws, 'board');
		auth.release();
		expect(await outcome).toEqual(refused);
		expect(ws.isSubscribed('__cursor:board')).toBe(false);
		expect(platform.sent.filter((frame) => frame.ws === ws)).toEqual([]);
		move(cursor, ws, platform);
		expect(positions(platform)).toEqual([]);
	});

	it.each(authorizationPaths)('%s follows the installed peer when an authorization overlaps a raw base rejoin', async (_label, start, refused) => {
		for (const regrant of [false, true]) {
			async function check(cursor) {
				const ws = mockWs({ id: 'viewer' }), platform = mockPlatform();
				platform.subscribe(ws, 'board');
				const auth = parkAuthorization(platform);
				const outcome = settle(start(cursor, ws, platform));
				await auth.entered;
				// These mock platform operations perform direct tracked membership
				// changes. A separately authorized public-lane rejoin is tested above.
				if (regrant) { platform.unsubscribe(ws, 'board'); platform.subscribe(ws, 'board'); }
				auth.release();
				const answer = await outcome;
				// null and undefined both allow a subscribe hook in the adapter contract.
				const result = answer.value === null ? { value: undefined } : answer;
				return { result, tap: ws.isSubscribed('__cursor:board') };
			}
			const expected = regrant
				? { result: refused, tap: false }
				: { result: { value: undefined }, tap: true };
			const memory = createMemoryCursor({ binary: false });
			try { expect(await check(memory)).toEqual(expected); } finally { memory.clear(); }
			expect(await check(setup().cursor)).toEqual(expected);
		}
	});
});

describe('refusal order matches the adapter cursor', () => {
	/** Run `body` against this package's cursor and the adapter's in-memory one. */
	async function bothCursors(body) {
		const memory = createMemoryCursor({ binary: false });
		try {
			for (const cursor of [setup().cursor, memory]) await body(cursor);
		} finally { memory.clear(); }
	}

	it.each(authorizationPaths)('%s answers the check denial when the socket closes while the check runs', async (_label, start) => {
		await bothCursors(async (cursor) => {
			const ws = mockWs({ id: 'viewer' }), platform = mockPlatform();
			platform.checkSubscribe = async () => { ws.close(); return 'BANNED'; };
			const outcome = await settle(start(cursor, ws, platform));
			if ('error' in outcome) expect(outcome.error).toMatchObject({ name: 'SubscribeDeniedError', reason: 'BANNED' });
			else expect(outcome.value).toBe('BANNED');
			expect(platform.sent).toEqual([]);
		});
	});

	it('answers the check denial for a socket closed while its attach was parked', async () => {
		await bothCursors(async (cursor) => {
			const ws = mockWs({ id: 'viewer' }), platform = mockPlatform();
			const auth = parkAuthorization(platform);
			const pending = settle(cursor.attach(ws, 'board', platform));
			await auth.entered;
			ws.close();
			cursor.hooks.close(ws, { platform });
			platform.checkSubscribeDenial = 'BANNED';
			auth.release();
			expect(await pending).toEqual({ error: expect.objectContaining({ name: 'SubscribeDeniedError', reason: 'BANNED' }) });
			expect(platform.sent).toEqual([]);
		});
	});

	it.each([
		['throws', async () => { throw new Error('check failed'); }],
		['answers false', async () => false],
		['answers a reason that is not a string', async () => ({ reason: 'BANNED' })]
	])('refuses a check that %s with FORBIDDEN, or WS_CLOSED once the socket closed', async (_label, verdict) => {
		for (const close of [false, true]) {
			const { cursor, ws, platform } = setup();
			platform.checkSubscribe = async () => { if (close) ws.close(); return verdict(); };
			const outcome = await settle(cursor.attach(ws, 'board', platform));
			expect(outcome.error).toMatchObject(close
				? { name: 'WsClosedError', code: 'WS_CLOSED' }
				: { name: 'SubscribeDeniedError', reason: 'FORBIDDEN' });
			expect(await cursor.hooks.subscribe(mockWs({ id: 'viewer' }), '__cursor:board', { platform: { checkSubscribe: verdict } })).toBe('FORBIDDEN');
		}
	});

	it.each([
		['no platform', () => undefined],
		['a platform without checkSubscribe', () => ({})]
	])('refuses %s with FORBIDDEN before touching the socket', async (_label, platformOf) => {
		await bothCursors(async (cursor) => {
			const ws = mockWs({ id: 'viewer' });
			ws.close();
			const touched = ['getUserData', 'getBufferedAmount', 'isSubscribed'].map((name) => vi.spyOn(ws, name));
			await expect(cursor.attach(ws, 'board', platformOf())).rejects.toMatchObject({
				name: 'SubscribeDeniedError',
				code: 'SUBSCRIBE_DENIED',
				reason: 'FORBIDDEN'
			});
			for (const spy of touched) expect(spy).not.toHaveBeenCalled();
		});
	});
});

describeUWS('cursor subscriptions on the adapter test server', () => {
	const cleanups = [];
	afterEach(async () => { for (const cleanup of cleanups.splice(0).reverse()) await cleanup(); });

	/**
	 * One server and one client. The app's subscribe hook allows the room
	 * and hands `__cursor:` to the tracker's hook; `parkRoom()` parks the
	 * next authorization of the room, which the tracker's own check reaches
	 * through `platform.checkSubscribe`.
	 */
	async function serve() {
		const { WebSocket } = await import('ws');
		const cursor = createCursor(mockRedisClient('withdrawal-server:'), options);
		let park = null;
		const sockets = [];
		const server = await createTestServer({
			allowSystemTopicSubscribe: true,
			handler: {
				upgrade: () => ({ id: 'viewer' }),
				async subscribe(ws, topic, context) {
					if (topic.startsWith('__cursor:')) return cursor.hooks.subscribe(ws, topic, context);
					if (topic !== 'board') return 'FORBIDDEN';
					if (park) { const parked = park; park = null; parked.entered.resolve(); await parked.release.promise; }
					return null;
				},
				open(ws) { sockets.push(ws); },
				close: (ws, context) => cursor.hooks.close(ws, context)
			}
		});
		cleanups.push(() => server.close(), () => cursor.destroy());
		const socket = new WebSocket(server.wsUrl);
		cleanups.push(() => socket.terminate());
		const frames = [];
		socket.on('message', (raw, binary) => {
			if (binary) return;
			const frame = JSON.parse(raw.toString());
			if (frame.type === 'batch') frames.push(...frame.events); else frames.push(frame);
		});
		await new Promise((resolve, reject) => { socket.once('open', resolve); socket.once('error', reject); });
		await expect.poll(() => sockets.length, { timeout: 3000 }).toBe(1);
		let refs = 0;
		return {
			cursor, server, frames, ws: sockets[0],
			parkRoom() { park = { entered: deferred(), release: deferred() }; return { entered: park.entered.promise, release: park.release.resolve }; },
			subscribe(topic) {
				const ref = ++refs;
				socket.send(JSON.stringify({ type: 'subscribe', topic, ref }));
				return expect.poll(() => frames.find((frame) => frame.ref === ref), { timeout: 3000 }).toBeDefined()
					.then(() => frames.find((frame) => frame.ref === ref));
			},
			unsubscribe(topic) { socket.send(JSON.stringify({ type: 'unsubscribe', topic })); },
			tapFrames: () => frames.filter((frame) => frame.topic === '__cursor:board' && frame.event)
		};
	}

	it('refuses a wire subscribe to the tap when the room is withdrawn while it authorizes', async () => {
		const c = await serve();
		expect(await c.subscribe('board')).toMatchObject({ type: 'subscribed' });
		const auth = c.parkRoom();
		const answer = c.subscribe('__cursor:board');
		await auth.entered;
		c.server.platform.unsubscribe(c.ws, 'board');
		auth.release();
		expect(await answer).toMatchObject({ type: 'subscribe-denied', topic: '__cursor:board' });
		expect(c.tapFrames()).toEqual([]);
		expect(c.ws.isSubscribed('__cursor:board')).toBe(false);
	});

	it('refuses attach when the room is withdrawn while it authorizes', async () => {
		const c = await serve();
		expect(await c.subscribe('board')).toMatchObject({ type: 'subscribed' });
		const auth = c.parkRoom();
		const outcome = settle(c.cursor.attach(c.ws, 'board', c.server.platform));
		await auth.entered;
		c.server.platform.unsubscribe(c.ws, 'board');
		auth.release();
		expect(await outcome).toEqual({ error: expect.objectContaining({ name: 'SubscribeDeniedError', reason: 'FORBIDDEN' }) });
		expect(c.ws.isSubscribed('__cursor:board')).toBe(false);
		// Answered after anything the attach could have sent.
		expect(await c.subscribe('board')).toMatchObject({ type: 'subscribed' });
		expect(c.tapFrames()).toEqual([]);
	});

	it('cancels a pending attach through the public platform unsubscribe', async () => {
		const c = await serve();
		const auth = c.parkRoom();
		const pending = settle(c.cursor.attach(c.ws, 'board', c.server.platform));
		await auth.entered;
		c.server.platform.unsubscribe(c.ws, '__cursor:board');
		auth.release();
		expect(await pending).toEqual({ error: expect.objectContaining({ name: 'SubscribeDeniedError', reason: 'FORBIDDEN' }) });
		expect(c.ws.isSubscribed('__cursor:board')).toBe(false);
		expect(c.tapFrames()).toEqual([]);
	});

	it('cancels a pending attach when the wire withdraws a room the socket never held', async () => {
		const c = await serve();
		const auth = c.parkRoom();
		const pending = settle(c.cursor.attach(c.ws, 'board', c.server.platform));
		await auth.entered;
		c.unsubscribe('board');
		// A subsequent answer confirms the server dispatched the unsubscribe.
		expect(await c.subscribe('barrier')).toMatchObject({ type: 'subscribe-denied' });
		auth.release();
		expect(await pending).toEqual({ error: expect.objectContaining({ name: 'SubscribeDeniedError', reason: 'FORBIDDEN' }) });
		expect(c.ws.isSubscribed('__cursor:board')).toBe(false);
		expect(c.tapFrames()).toEqual([]);
	});

	it('does not let a stray frame on a stale registry entry cancel a wire subscribe to the same tap', async () => {
		const c = await serve();
		expect(await c.subscribe('board')).toMatchObject({ type: 'subscribed' });
		const auth = c.parkRoom();
		const answer = c.subscribe('__cursor:board');
		await auth.entered;
		// An accounted registry entry whose native membership went away.
		addWsSubscription(c.ws, '__cursor:board');
		c.ws.unsubscribe('__cursor:board');
		c.cursor.hooks.message(c.ws, { data: { type: 'cursor', topic: 'board', data: { x: 1, y: 0 } }, platform: c.server.platform });
		expect(c.ws.getUserData()[WS_SUBSCRIPTIONS].has('__cursor:board')).toBe(false);
		auth.release();
		expect(await answer).toMatchObject({ type: 'subscribed', topic: '__cursor:board' });
		expect(c.ws.isSubscribed('__cursor:board')).toBe(true);
	});
});
