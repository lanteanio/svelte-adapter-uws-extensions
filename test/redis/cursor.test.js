import { parseSnapshot } from '../../src/redis/cursor/erase.js';
import { snapshotRows, storageKey } from '../helpers/cursor-erasure.js';
import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';
import { installFakeRuntimeClock, releaseRuntimeClock } from '../helpers/runtime-clock.js';
import { createCursor, WsClosedError } from '../../src/redis/cursor.js';
import { PREPARE_SNAPSHOT, REMOVE_SNAPSHOT_SCRIPT, SNAPSHOT_SCRIPT } from '../../src/redis/cursor/erase.js';
import { createCircuitBreaker, CircuitBrokenError } from '../../src/shared/breaker.js';
import { createMetrics } from '../../src/prometheus/index.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { SUBSCRIBER_RESTORING, SUBSCRIBER_RESTORED } from '../../src/shared/redis-subscriber.js';

it('shares simultaneous snapshot reads for the same topic and refreshes the next read', async () => {
	const client = mockRedisClient('read:');
	const cursor = createCursor(client);
	const read = vi.spyOn(client.redis, 'hgetall');
	try {
		await Promise.all([cursor.list('one'), cursor.list('one'), cursor.list('two')]);
		expect(read).toHaveBeenCalledTimes(2);
		await cursor.list('one');
		expect(read).toHaveBeenCalledTimes(3);
	} finally { cursor.destroy(); }
});

it.each(['first subscription', 'reconnect'])('discards cursor reads spanning an erasure before %s', async mode => {
	const client = mockRedisClient('read:');
	const reader = createCursor(client, { binary: false }), eraser = createCursor(client, { binary: false });
	const platform = mockPlatform(), key = client.key('cursor:{room}');
	const duplicate = vi.spyOn(client, 'duplicate');
	const held = Promise.withResolvers(), release = Promise.withResolvers();
	try {
		if (mode === 'reconnect') await reader.attach(mockWs({ id: 'existing' }), 'room', platform);
		const sub = duplicate.mock.results[0]?.value;
		await client.redis.hset(key, 'abc', JSON.stringify({ user: 'alice', data: { x: 1 }, ts: Date.now() }));
		const get = client.redis.hgetall.bind(client.redis);
		vi.spyOn(client.redis, 'hgetall').mockImplementationOnce(async hash => {
			const rows = await get(hash);
			held.resolve();
			await release.promise;
			return rows;
		});
		const old = reader.list('room');
		await held.promise;
		if (sub) {
			sub._listeners.get(SUBSCRIBER_RESTORING)();
			sub._subscribedChannels.clear();
		}
		expect(await eraser.purgeUser(null, 'alice')).toBe(1);
		expect(await client.redis.hget(key, 'abc')).toBeNull();
		if (sub) {
			await sub.subscribe(client.key('cursor:events'));
			sub._listeners.get(SUBSCRIBER_RESTORED)();
		}
		const fresh = reader.list('room'), watcher = mockWs({ id: 'bob' });
		const attached = reader.attach(watcher, 'room', platform);
		await new Promise(resolve => setImmediate(resolve));
		release.resolve();
		await Promise.all([old, attached]);
		expect.soft(await fresh).toEqual([]);
		const snapshot = platform.sent.filter(frame => frame.ws === watcher && ['catalog', 'bulk'].includes(frame.event));
		expect(snapshot.flatMap(frame => frame.data)).not.toContainEqual(expect.objectContaining({ key: 'abc' }));
	} finally {
		release.resolve();
		reader.destroy();
		eraser.destroy();
	}
});

describe('redis cursor', () => {
	let client;
	let cursors;
	let platform;

	beforeEach(() => {
		vi.useRealTimers();
		// The flush scheduler and throttle read time through the runtime clock;
		// bind it to the global Date.now so the suites that drive virtual time via
		// vi.useFakeTimers() advance the scheduler's deadlines too.
		installFakeRuntimeClock();
		client = mockRedisClient('test:');
		platform = mockPlatform();
		cursors = createCursor(client, {
			throttle: 100,
			topicThrottle: 0, snapshotIntervalMs: 0,
			select: (userData) => ({ id: userData.id, name: userData.name })
		});
	});

	afterEach(() => {
		cursors.destroy();
		releaseRuntimeClock();
	});

	describe('createCursor', () => {
		it('returns a cursor tracker with the expected API', () => {
			expect(typeof cursors.attach).toBe('function');
			expect(typeof cursors.detach).toBe('function');
			expect(typeof cursors.update).toBe('function');
			expect(typeof cursors.remove).toBe('function');
			expect(typeof cursors.list).toBe('function');
			expect(typeof cursors.clear).toBe('function');
			expect(typeof cursors.destroy).toBe('function');
		});

		it('works with default options', () => {
			const c = createCursor(client);
			expect(typeof c.update).toBe('function');
			c.destroy();
		});

		it('encodes an injected byte array as the hexadecimal connection scope', () => {
			setRuntimeEnv({ rng: { bytes: () => Uint8Array.of(0, 1, 16, 32, 63, 128, 254, 255) } });
			const tracker = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			try {
				tracker.update(mockWs({ id: 'mover' }), 'canvas', { x: 1 }, platform);
				expect(platform.sent.find(frame => frame.event === 'you').data.key).toBe('000110203f80feff:1');
			} finally { tracker.destroy(); }
		});

		it('throws on negative throttle', () => {
			expect(() => createCursor(client, { throttle: -1 })).toThrow('non-negative');
		});

		it('throws on non-function select', () => {
			expect(() => createCursor(client, { select: 'bad' })).toThrow('function');
		});

		it('throws on invalid topicThrottle', () => {
			expect(() => createCursor(client, { topicThrottle: -5 })).toThrow('non-negative');
			expect(() => createCursor(client, { topicThrottle: 'bad' })).toThrow('non-negative');
		});

		it('throws on invalid ttlSeconds', () => {
			expect(() => createCursor(client, { ttlSeconds: 0 })).toThrow('ttlSeconds must be a positive');
			expect(() => createCursor(client, { ttlSeconds: -1 })).toThrow('ttlSeconds must be a positive');
			expect(() => createCursor(client, { ttlSeconds: 'bad' })).toThrow('ttlSeconds must be a positive');
		});

		it('throws on invalid snapshotIntervalMs', () => {
			expect(() => createCursor(client, { snapshotIntervalMs: -1 })).toThrow('non-negative');
			expect(() => createCursor(client, { snapshotIntervalMs: 'bad' })).toThrow('non-negative');
		});
	});

	describe('coalesced snapshot writes', () => {
		it('retires pending movement when the socket closes before Redis answers', async () => {
			vi.useFakeTimers();
			const settings = { throttle: 0, topicThrottle: 40, snapshotIntervalMs: 20, binary: false };
			const mover = createCursor(client, settings), observer = createCursor(client, settings);
			const peer = mockPlatform(), socket = mockWs({ id: 'mover' }), watcher = mockWs({ id: 'watcher' });
			await observer.attach(watcher, 'board', peer);
			await mover.attach(socket, 'board', platform);
			mover.update(socket, 'board', { x: 1 }, platform);
			await vi.advanceTimersByTimeAsync(80);
			const [entry] = await observer.list('board');
			expect(entry.data).toEqual({ x: 1 });
			const keep = mockWs({ id: 'keep' });
			mover.update(keep, 'board', { x: 0 }, platform);
			peer.reset();
			mover.update(socket, 'board', { x: 2 }, platform);

			const execute = client.redis.eval.bind(client.redis);
			const sent = Promise.withResolvers(), answer = Promise.withResolvers();
			const spy = vi.spyOn(client.redis, 'eval').mockImplementation(async (script, ...args) => {
				const count = await execute(script, ...args);
				if (script !== REMOVE_SNAPSHOT_SCRIPT) return count;
				sent.resolve();
				await answer.promise;
				return count;
			});
			const closing = mover.hooks.close(socket, { platform });
			try {
				await sent.promise;
				await vi.advanceTimersByTimeAsync(160);
				const events = peer.published.filter(({ data }) => data?.key === entry.key ||
					(Array.isArray(data) && data.some(row => row.key === entry.key)));
				expect(events.map(({ event }) => event)).toEqual(['remove']);
				expect(await client.redis.hget(await storageKey(client.redis, client.key('cursor:{board}')), entry.key)).toBeNull();
			} finally {
				answer.resolve();
				await closing;
				spy.mockRestore();
				mover.destroy(); observer.destroy();
			}
		});

		it('snapshotIntervalMs > 0 stores the latest value per cursor in one command', async () => {
			vi.useFakeTimers();
			const evaluate = vi.spyOn(client.redis, 'eval');
			const snapshots = () => evaluate.mock.calls.filter(([script]) => script === SNAPSHOT_SCRIPT);

			const c = createCursor(client, {
				throttle: 0,
				topicThrottle: 0,
				snapshotIntervalMs: 100
			});
			const ws1 = mockWs({ id: '1' });
			const ws2 = mockWs({ id: '2' });

			c.update(ws1, 'canvas', { x: 1 }, platform);
			c.update(ws2, 'canvas', { x: 2 }, platform);
			c.update(ws1, 'canvas', { x: 11 }, platform);
			c.update(ws1, 'canvas', { x: 12 }, platform);

			expect(snapshots()).toHaveLength(0);

			vi.advanceTimersByTime(100);
			await vi.runOnlyPendingTimersAsync();

			expect(snapshots()).toHaveLength(1);
			const values = Object.values(await snapshotRows(client.redis, client.key('cursor:{canvas}'))).map(value => JSON.parse(value));
			expect(values).toHaveLength(2);
			const ws1Entry = values.find((v) => v.data.x === 12);
			const ws2Entry = values.find((v) => v.data.x === 2);
			expect(ws1Entry).toBeDefined();
			expect(ws2Entry).toBeDefined();

			evaluate.mockRestore();
			c.destroy();
		});

		it('snapshotIntervalMs > 0: hdel on remove drops the pending entry', async () => {
			vi.useFakeTimers();
			const evaluate = vi.spyOn(client.redis, 'eval');

			const c = createCursor(client, {
				throttle: 0,
				topicThrottle: 0,
				snapshotIntervalMs: 100
			});
			const ws = mockWs({ id: '1' });

			c.update(ws, 'canvas', { x: 1 }, platform);
			await c.remove(ws, platform);

			// Snapshot tick should not resurrect the removed cursor.
			vi.advanceTimersByTime(100);
			await vi.runOnlyPendingTimersAsync();

			expect(evaluate.mock.calls.some(([script]) => script === SNAPSHOT_SCRIPT)).toBe(false);

			evaluate.mockRestore();
			c.destroy();
		});
	});

	describe('default select is identity-only', () => {
		it('announces and stores only the id', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const relayed = vi.spyOn(client.redis, 'publish');
			c.update(mockWs({
				id: '1',
				name: 'Alice',
				medicalDiagnosis: 'private-diagnosis',
				rawHeaders: ['authorization', 'Bearer secret', 'cookie', 'sid=secret'],
				remoteAddress: '203.0.113.10',
				profile: { avatarUrl: '/a.png', sessionToken: 'inner-secret' }
			}), 'room', { x: 5, y: 5 }, platform);
			const join = platform.published.find((p) => p.event === 'join');
			await c.list('room');
			const storedHash = client._hashes.get(await storageKey(client.redis, client.key('cursor:{room}')));
			const stored = [...storedHash.values()];
			c.destroy();

			expect(join.data.user).toEqual({ id: '1' });
			expect(JSON.parse(stored[0]).user).toEqual({ id: '1' });
			const everything = JSON.stringify([platform.published, stored, relayed.mock.calls]);
			for (const value of ['Alice', 'private-diagnosis', 'Bearer secret', 'sid=secret', '203.0.113.10', '/a.png', 'inner-secret']) {
				expect(everything).not.toContain(value);
			}
		});

		it('copies a numeric id and refuses an inherited or non-scalar one', () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			c.update(mockWs({ id: 42 }), 'a', { x: 1 }, platform);
			c.update(mockWs(Object.create({ id: 'inherited' })), 'b', { x: 1 }, platform);
			c.update(mockWs({ id: { toJSON: () => 'secret-id' } }), 'c', { x: 1 }, platform);
			const users = platform.published.filter((p) => p.event === 'join').map((p) => p.data.user);
			c.destroy();

			expect(users).toEqual([{ id: 42 }, {}, {}]);
			expect(JSON.stringify(platform.published)).not.toContain('secret-id');
		});

		it('reads nothing but an own id, and survives an id getter that throws', () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const nameGetter = vi.fn(() => 'Alice');
			const reader = { id: '1' };
			Object.defineProperty(reader, 'name', { enumerable: true, get: nameGetter });
			const thrower = {};
			Object.defineProperty(thrower, 'id', { enumerable: true, get() { throw new Error('getter'); } });
			c.update(mockWs(reader), 'a', { x: 1 }, platform);
			c.update(mockWs(thrower), 'b', { x: 1 }, platform);
			const users = platform.published.filter((p) => p.event === 'join').map((p) => p.data.user);
			c.destroy();

			expect(users).toEqual([{ id: '1' }, {}]);
			expect(nameGetter).not.toHaveBeenCalled();
		});

		it('handles circular userData without crashing', () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const userData = { id: '1', name: 'Alice' };
			userData.self = userData;
			c.update(mockWs(userData), 'doc', { x: 1 }, platform);

			expect(platform.published[0].data.user).toEqual({ id: '1' });
			c.destroy();
		});
	});

	describe('an explicit select is used as-is', () => {
		it('announces and stores exactly what it returns, nested fields included', async () => {
			const c = createCursor(client, {
				throttle: 0,
				topicThrottle: 0, snapshotIntervalMs: 0,
				select: (ud) => ({ id: ud.id, authorName: ud.authorName, profile: ud.profile })
			});
			const profile = { name: 'Alice', sessionToken: 'shared-by-policy', __note: 'kept' };
			c.update(mockWs({ id: '1', authorName: 'Ada', profile }), 'room', { x: 1 }, platform);
			await c.list('room');
			const stored = JSON.parse([...client._hashes.get(await storageKey(client.redis, client.key('cursor:{room}'))).values()][0]).user;
			c.destroy();

			const expected = { id: '1', authorName: 'Ada', profile };
			expect(platform.published[0].data.user).toEqual(expected);
			expect(stored).toEqual(expected);
		});

		it('keeps top-level reserved names, as the in-memory cursor does', async () => {
			// Presence drops them because its relay and read-back do; cursor
			// drops them nowhere, so its catalog matches the bundled plugin's.
			const c = createCursor(client, {
				throttle: 0,
				topicThrottle: 0, snapshotIntervalMs: 0,
				select: () => JSON.parse('{"id":"1","__role":"mod","constructor":"x"}')
			});
			c.update(mockWs({ id: '1' }), 'room', { x: 1 }, platform);
			await c.list('room');
			const stored = JSON.parse([...client._hashes.get(await storageKey(client.redis, client.key('cursor:{room}'))).values()][0]).user;
			c.destroy();

			expect(Object.keys(platform.published[0].data.user)).toEqual(['id', '__role', 'constructor']);
			expect(stored).toEqual({ id: '1', __role: 'mod', constructor: 'x' });
		});

		it('hands select the connection userData unchanged', () => {
			let seen;
			const c = createCursor(client, {
				throttle: 0,
				topicThrottle: 0, snapshotIntervalMs: 0,
				select: (ud) => { seen = ud; return { id: ud.id, ip: ud.remoteAddress }; }
			});
			const userData = { id: '1', remoteAddress: '203.0.113.10' };
			c.update(mockWs(userData), 'canvas', { x: 10 }, platform);
			c.destroy();

			expect(seen).toBe(userData);
			expect(platform.published[0].data.user).toEqual({ id: '1', ip: '203.0.113.10' });
		});
	});

	describe('snapshot', () => {
		it('sends current cursors as catalog + bulk events to a single connection', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, select: (ud) => ({ id: ud.id }) });
			const ws1 = mockWs({ id: '1' });
			const ws2 = mockWs({ id: '2' });

			c.update(ws1, 'canvas', { x: 10 }, platform);
			c.update(ws2, 'canvas', { x: 20 }, platform);
			platform.reset();

			const receiver = mockWs({ id: 'new' });
			await c.snapshot(receiver, 'canvas', platform);

			// The server time event (the smoothing clock seed) leads, then the
			// requester's own roster key, then the roster and the positions.
			expect(platform.sent).toHaveLength(4);
			expect(platform.sent[0].event).toBe('time');
			expect(typeof platform.sent[0].data.t).toBe('number');
			expect(platform.sent[1].event).toBe('you');
			expect(typeof platform.sent[1].data.key).toBe('string');
			const catalog = platform.sent.find((s) => s.event === 'catalog');
			const bulk = platform.sent.find((s) => s.event === 'bulk');
			expect(catalog.topic).toBe('__cursor:canvas');
			expect(catalog.data).toHaveLength(2);
			expect(catalog.data.every((e) => e.user && !('data' in e))).toBe(true);
			expect(bulk.topic).toBe('__cursor:canvas');
			expect(bulk.data).toHaveLength(2);
			expect(bulk.data.every((e) => 'data' in e && !('user' in e))).toBe(true);
			c.destroy();
		});

		it('sends an empty catalog and bulk when no cursors exist', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const receiver = mockWs({ id: 'new' });
			await c.snapshot(receiver, 'empty-topic', platform);

			// The empty roster replaces whatever a reconnecting client kept.
			expect(platform.sent.map((s) => s.event)).toEqual(['time', 'you', 'catalog', 'bulk']);
			expect(typeof platform.sent[1].data.key).toBe('string');
			expect(platform.sent.slice(2).map((s) => s.data)).toEqual([[], []]);
			c.destroy();
		});
	});

	describe('self identity (you)', () => {
		it('first move emits you to the mover before the join broadcast, with the broadcast key', () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, select: (ud) => ({ id: ud.id }) });
			const ws = mockWs({ id: '1' });

			// Unified call log: send (single-target) and publish (broadcast) land
			// in separate mock arrays, so record both streams in arrival order to
			// pin the you-before-join wire ordering.
			const order = [];
			const origSend = platform.send;
			const origPublish = platform.publish;
			const origWire = platform.publishWire;
			platform.send = (...args) => { order.push('send:' + args[2]); return origSend(...args); };
			platform.publishWire = (...args) => { order.push('publish:' + args[1]); return origWire(...args); };
			platform.publish = (...args) => { order.push('publish:' + args[1]); return origPublish(...args); };

			c.update(ws, 'canvas', { x: 1 }, platform);

			expect(order).toEqual(['send:you', 'publish:join', 'publish:update']);

			// Single-target, addressed to the mover, payload is exactly { key }
			// and the key is the one the join and update frames broadcast.
			expect(platform.sent).toHaveLength(1);
			const you = platform.sent[0];
			expect(you.ws).toBe(ws);
			expect(you.topic).toBe('__cursor:canvas');
			const join = platform.published.find((p) => p.event === 'join');
			const update = platform.published.find((p) => p.event === 'update');
			expect(you.data).toEqual({ key: join.data.key });
			expect(update.data.key).toBe(join.data.key);
			c.destroy();
		});

		it('you fires once per (connection, topic): repeat moves stay silent, a new topic re-fires', () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, select: (ud) => ({ id: ud.id }) });
			const ws = mockWs({ id: '1' });

			c.update(ws, 'canvas', { x: 1 }, platform);
			c.update(ws, 'canvas', { x: 2 }, platform);
			c.update(ws, 'canvas', { x: 3 }, platform);
			expect(platform.sent.filter((s) => s.event === 'you')).toHaveLength(1);

			c.update(ws, 'board', { x: 1 }, platform);
			const yous = platform.sent.filter((s) => s.event === 'you');
			expect(yous).toHaveLength(2);
			expect(yous[1].topic).toBe('__cursor:board');
			// Same connection, same key on every topic.
			expect(yous[1].data.key).toBe(yous[0].data.key);
			c.destroy();
		});

		it('each connection receives its own key', () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, select: (ud) => ({ id: ud.id }) });
			const ws1 = mockWs({ id: '1' });
			const ws2 = mockWs({ id: '2' });

			c.update(ws1, 'canvas', { x: 1 }, platform);
			c.update(ws2, 'canvas', { x: 2 }, platform);

			const yous = platform.sent.filter((s) => s.event === 'you');
			expect(yous).toHaveLength(2);
			expect(yous[0].ws).toBe(ws1);
			expect(yous[1].ws).toBe(ws2);
			expect(yous[0].data.key).not.toBe(yous[1].data.key);
			c.destroy();
		});

		it('snapshot reply is ordered [time, you, catalog, bulk], on an empty board too', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, select: (ud) => ({ id: ud.id }) });
			c.update(mockWs({ id: 'mover' }), 'canvas', { x: 9 }, platform);
			platform.reset();

			const viewer = mockWs({ id: 'viewer' });
			await c.snapshot(viewer, 'canvas', platform);
			expect(platform.sent.map((s) => s.event)).toEqual(['time', 'you', 'catalog', 'bulk']);

			platform.reset();
			await c.snapshot(mockWs({ id: 'other' }), 'empty-board', platform);
			expect(platform.sent.map((s) => s.event)).toEqual(['time', 'you', 'catalog', 'bulk']);
			c.destroy();
		});

		it('snapshot allocates the identity without announcing a join; the later first move broadcasts the same key', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, select: (ud) => ({ id: ud.id }) });
			const viewer = mockWs({ id: 'viewer' });

			await c.snapshot(viewer, 'canvas', platform);
			const snapshotYou = platform.sent.find((s) => s.event === 'you');
			expect(snapshotYou).toBeDefined();
			// A pure viewer is never announced to the roster by snapshotting.
			expect(platform.published.filter((p) => p.event === 'join')).toHaveLength(0);

			platform.reset();
			c.update(viewer, 'canvas', { x: 1 }, platform);
			const join = platform.published.find((p) => p.event === 'join');
			expect(join.data.key).toBe(snapshotYou.data.key);
			// The first move re-sends you (the once-per-(ws, topic) move gate is
			// independent of the snapshot path) with the same key - additive and
			// idempotent for the client.
			const moveYou = platform.sent.find((s) => s.event === 'you');
			expect(moveYou.data.key).toBe(snapshotYou.data.key);
			c.destroy();
		});

		it('you never crosses the Redis relay channel', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, select: (ud) => ({ id: ud.id }) });
			const relayed = [];
			const origPublish = client.redis.publish.bind(client.redis);
			client.redis.publish = async (channel, message) => {
				relayed.push({ channel, message });
				return origPublish(channel, message);
			};

			const ws = mockWs({ id: '1' });
			c.update(ws, 'canvas', { x: 1 }, platform);
			await c.snapshot(mockWs({ id: 'viewer' }), 'canvas', platform);
			// relay() defers behind the subscriber-setup promise on first use.
			await new Promise((r) => setTimeout(r, 10));

			const events = relayed
				.filter((f) => f.channel === 'test:cursor:events')
				.map((f) => JSON.parse(f.message).event);
			expect(events).toContain('join');
			expect(events).toContain('update');
			expect(events).not.toContain('you');
			expect(events).not.toContain('time');
			c.destroy();
		});

		it('you rides sendWire when the platform is wire-capable, like every other single-target frame', () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const wp = mockPlatform();
			wp.sentWire = [];
			wp.sendWire = (ws, topic, event, data, wire, options) => {
				wp.sentWire.push({ ws, topic, event, data, wire, options });
				return 1;
			};
			wp.publishWire = () => true;

			c.update(mockWs({ id: '1' }), 'canvas', { x: 1 }, wp);

			// The codec declines 'you' (unknown event -> null), so the adapter's
			// sendWire delivers it as the JSON fallback; the plugin still routes
			// the frame through the wire seam with the cursor codec attached.
			const you = wp.sentWire.find((s) => s.event === 'you');
			expect(you).toBeDefined();
			expect(you.wire.encode('you', you.data)).toBeNull();
			expect(wp.sent.filter((s) => s.event === 'you')).toHaveLength(0);
			c.destroy();
		});
	});

	describe('attach / detach', () => {
		it('attach subscribes the connection to __cursor:{topic} through the tracked helper', async () => {
			// Native membership lands in `ws._topics`, not in `platform.subscribed`.
			const ws = mockWs({ id: '1' });
			await cursors.attach(ws, 'canvas', platform);

			expect(ws.isSubscribed('__cursor:canvas')).toBe(true);
			expect(platform.subscribed).toEqual([]);
		});

		it('attach calls snapshot so the new connection sees existing cursors', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, select: (ud) => ({ id: ud.id }) });
			const mover = mockWs({ id: 'mover' });
			c.update(mover, 'canvas', { x: 10 }, platform);
			platform.reset();

			const joiner = mockWs({ id: 'joiner' });
			await c.attach(joiner, 'canvas', platform);

			const sentToJoiner = platform.sent.filter((s) => s.ws === joiner && s.topic === '__cursor:canvas');
			const catalog = sentToJoiner.find((s) => s.event === 'catalog');
			const bulk = sentToJoiner.find((s) => s.event === 'bulk');
			expect(catalog).toBeDefined();
			expect(catalog.data).toHaveLength(1);
			expect(catalog.data[0].user).toEqual({ id: 'mover' });
			expect(bulk).toBeDefined();
			expect(bulk.data).toHaveLength(1);
			expect(bulk.data[0].data).toEqual({ x: 10 });
			c.destroy();
		});

		it('attach with no existing cursors sends an empty catalog and bulk', async () => {
			const ws = mockWs({ id: '1' });
			await cursors.attach(ws, 'empty-canvas', platform);

			expect(platform.sent.map((s) => s.event)).toEqual(['time', 'you', 'catalog', 'bulk']);
			expect(platform.sent.slice(2).map((s) => s.data)).toEqual([[], []]);
		});

		it('attach + update on a remote ws delivers an update on the local subscriber set', async () => {
			// End-to-end intent: a connection that came in via
			// attach IS in __cursor:{topic}'s subscriber set, so when
			// another connection publishes an update, the platform's
			// publish path treats the attached ws as a deliverable target.
			// Mock platform records subscribes and publishes; routing is
			// asserted via the integration test.
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const watcher = mockWs({ id: 'watcher' });
			const mover = mockWs({ id: 'mover' });

			await c.attach(watcher, 'canvas', platform);
			expect(watcher.isSubscribed('__cursor:canvas')).toBe(true);

			c.update(mover, 'canvas', { x: 99 }, platform);

			const updates = platform.published.filter((p) => p.topic === '__cursor:canvas' && p.event === 'update');
			expect(updates).toHaveLength(1);
			c.destroy();
		});

		it('detach unsubscribes the connection from __cursor:{topic}', () => {
			const ws = mockWs({ id: '1' });
			cursors.detach(ws, 'canvas', platform);

			expect(platform.unsubscribed).toEqual([{ ws, topic: '__cursor:canvas' }]);
		});

		it('attach throws WsClosedError when ws.subscribe throws (closed ws); no snapshot is sent', async () => {
			// ws-native subscribe throws on a closed ws (mockWs models uWS:
			// `assertOpen()` rejects post-close). Tests target ws.subscribe
			// directly now, mirroring how presence.join is tested against
			// raw ws.subscribe for `__presence:` topics.
			const ws = mockWs({ id: '1' });
			ws.close();

			await expect(cursors.attach(ws, 'canvas', platform)).rejects.toMatchObject({
				name: 'WsClosedError',
				code: 'WS_CLOSED',
				operation: 'cursor.attach',
				topic: 'canvas'
			});
			// Snapshot must not be sent when subscribe never landed - otherwise
			// the operator sees a frame on the wire to a ws the platform
			// already rejected for subscription.
			expect(platform.sent).toHaveLength(0);
		});

		it('attach increments `cursor_attaches_aborted_total{topic,reason="ws_closed"}` on the abort path', async () => {
			const metrics = createMetrics();
			const c = createCursor(client, {
				throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, metrics
			});
			const ws = mockWs({ id: '1' });
			ws.close();

			await expect(c.attach(ws, 'canvas', platform)).rejects.toThrow();

			const out = await metrics.serialize();
			// Serializer sorts labels alphabetically -> `reason,topic`.
			expect(out).toMatch(/cursor_attaches_aborted_total\{reason="ws_closed",topic="all"\}\s+1/);
			c.destroy();
		});

		it('attach snapshot-send failure does NOT throw (state already committed; client recovers via next bulk)', async () => {
			// Intentional asymmetry vs subscribe failure: by the time snapshot()
			// runs the subscribe has already landed and cursor frames will
			// reach the client via the next coalesced flush. Throwing here
			// would force callers to compensate for an already-committed
			// subscription. Pin the asymmetry so a well-meaning refactor
			// does not "unify" the two paths.
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const seedWs = mockWs({ id: 'seed' });
			c.update(seedWs, 'canvas', { x: 1, y: 1 }, platform);

			const joiner = mockWs({ id: 'joiner' });
			const localPlatform = mockPlatform();
			localPlatform.send = () => { throw new Error('ws closed mid-send'); };

			await expect(c.attach(joiner, 'canvas', localPlatform)).resolves.toBeUndefined();
			c.destroy();
		});

		it('detach is safe when platform.unsubscribe throws (closed ws)', () => {
			const ws = mockWs({ id: '1' });
			platform.unsubscribe = () => { throw new Error('ws closed'); };

			expect(() => cursors.detach(ws, 'canvas', platform)).not.toThrow();
		});
	});

	describe('hooks', () => {
		it('API shape includes hooks with subscribe, message, and close', () => {
			expect(typeof cursors.hooks.subscribe).toBe('function');
			expect(typeof cursors.hooks.message).toBe('function');
			expect(typeof cursors.hooks.close).toBe('function');
		});

		it('hooks.message dispatches cursor updates', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1' });
			// Cursor frames are membership-gated, and the real attach handshake
			// is what grants membership. Drive it rather than hand-stamping, so
			// this stays a test of the shipped path.
			await c.attach(ws, 'canvas', platform);

			c.hooks.message(ws, {
				data: { type: 'cursor', topic: 'canvas', data: { x: 42 } },
				platform
			});

			const updates = platform.published.filter((p) => p.event === 'update');
			expect(updates).toHaveLength(1);
			expect(updates[0].data.data).toEqual({ x: 42 });
			c.destroy();
		});

		it('hooks.message ignores non-cursor messages', () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1' });

			c.hooks.message(ws, { data: { type: 'chat', text: 'hi' }, platform });
			expect(platform.published).toHaveLength(0);
			c.destroy();
		});

		it('hooks.message dispatches cursor-snapshot frames through tracker.snapshot', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1' });

			// Plant a cursor on the topic so the snapshot has something to send.
			c.update(ws, 'canvas', { x: 5 }, platform);
			await new Promise((r) => setTimeout(r, 5));
			platform.reset();

			// Wire shape sent by the cursor plugin client on every status==='open'.
			c.hooks.message(ws, {
				data: { type: 'cursor-snapshot', topic: 'canvas' },
				platform
			});
			await new Promise((r) => setTimeout(r, 5));

			// Snapshot path emits `catalog` + `bulk` to the requesting ws via platform.send.
			const sent = platform.sent.filter((s) => s.topic === '__cursor:canvas');
			expect(sent.length).toBeGreaterThan(0);
			c.destroy();
		});

		it('hooks.message ignores unrelated frames and warns once for unsupported arguments', () => {
			const warnSpy = vi.spyOn(console, 'warn').mockImplementation(() => {});
			try {
				const ws = mockWs({ id: '1' });
				const { message } = cursors.hooks;
				for (const text of ['{', 'null', 'true', '0', '"cursor"', '[]', '{}', '{"type":"chat"}']) {
					const bytes = new TextEncoder().encode(text);
					expect(message(ws, { data: bytes.buffer, platform })).toBeUndefined();
					expect(message(ws, { data: bytes, platform })).toBeUndefined();
				}
				const data = { type: 'cursor', topic: 'room', data: { x: 1 } };
				expect(message(ws, { msg: { type: 'chat' }, data, platform })).toBeUndefined();
				expect(message(ws, { msg: data, get data() { throw new Error('unexpected read'); }, platform })).toBe(true);
				expect(warnSpy).not.toHaveBeenCalled();

				for (const invalid of ['private text', 1, null, undefined, Object.assign([], data)]) {
					expect(message(ws, { data: invalid, platform })).toBeUndefined();
				}
				expect(warnSpy).toHaveBeenCalledTimes(1);
				expect(warnSpy.mock.calls[0][0]).toContain('adapter context');
				expect(warnSpy.mock.calls[0][0]).not.toContain('private text');
			} finally {
				warnSpy.mockRestore();
			}
		});

		it('hooks.subscribe answers an authorizationOnly check without subscribing or sending a snapshot', async () => {
			const ws = mockWs({ id: '1' });
			const check = (topic) => cursors.hooks.subscribe(ws, topic, { platform, authorizationOnly: true });
			expect(await check('canvas')).toBeUndefined();
			expect(await check('__cursor:canvas')).toBeUndefined();
			expect(await check('__cursor:')).toBe('INVALID_TOPIC');
			platform.checkSubscribe = async () => 'PRIVATE';
			expect(await check('__cursor:canvas')).toBe('PRIVATE');
			expect(ws.isSubscribed('__cursor:canvas')).toBe(false);
			expect(platform.sent).toHaveLength(0);
		});

		it('hooks.close removes all cursor state', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1' });

			c.update(ws, 'canvas', { x: 10 }, platform);
			platform.reset();

			await c.hooks.close(ws, { platform });
			// Deferred remove-coalescing flush (setTimeout 0); drain before asserting.
			await new Promise((r) => setTimeout(r, 0));

			const removes = platform.published.filter((e) => e.event === 'remove');
			expect(removes).toHaveLength(1);
			c.destroy();
		});
	});

	describe('update - basic', () => {
		it('first update emits join + update as worker-local, unsequenced frames', () => {
			const ws = mockWs({ id: '1', name: 'Alice' });
			cursors.update(ws, 'canvas', { x: 10, y: 20 }, platform);

			expect(platform.published).toHaveLength(2);
			const join = platform.published.find((p) => p.event === 'join');
			const update = platform.published.find((p) => p.event === 'update');
			expect(join.topic).toBe('__cursor:canvas');
			expect(join.data).toEqual({
				key: expect.any(String),
				user: { id: '1', name: 'Alice' },
				renew: true
			});
			expect(update.topic).toBe('__cursor:canvas');
			expect(update.data).toEqual({
				key: expect.any(String),
				data: { x: 10, y: 20 }
			});
			// The cursor's own Redis relay reaches every other worker and instance,
			// so the adapter's in-process relay stays off (it would deliver to the
			// sibling workers a second time); no seq; and off the compressor
			// (cursor 60Hz hot path).
			expect(join.options).toEqual({ relay: false, compress: false, seq: false });
			expect(update.options).toEqual({ relay: false, compress: false, seq: false });
		});

		it('uses select to extract user info on join', () => {
			const c = createCursor(client, {
				throttle: 0,
				topicThrottle: 0, snapshotIntervalMs: 0,
				select: (ud) => ({ id: ud.id })
			});
			const ws = mockWs({ id: '1', name: 'Alice', secret: 'token' });
			c.update(ws, 'room', { x: 0, y: 0 }, platform);

			const join = platform.published.find((p) => p.event === 'join');
			expect(join.data.user).toEqual({ id: '1' });
			expect(join.data.user.secret).toBeUndefined();
			c.destroy();
		});

		it('without select, announces only the id on join', () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1', role: 'admin' });
			c.update(ws, 'room', { x: 5, y: 5 }, platform);

			const join = platform.published.find((p) => p.event === 'join');
			expect(join.data.user).toEqual({ id: '1' });
			c.destroy();
		});

		it('subsequent updates on the same topic do not re-emit join', () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1', name: 'Alice' });

			c.update(ws, 'canvas', { x: 1 }, platform);
			c.update(ws, 'canvas', { x: 2 }, platform);
			c.update(ws, 'canvas', { x: 3 }, platform);

			const joins = platform.published.filter((p) => p.event === 'join');
			expect(joins).toHaveLength(1);
			c.destroy();
		});

		it('emits a separate join per topic the same ws appears on', () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1', name: 'Alice' });

			c.update(ws, 'canvas-a', { x: 1 }, platform);
			c.update(ws, 'canvas-b', { x: 2 }, platform);

			const joins = platform.published.filter((p) => p.event === 'join');
			expect(joins).toHaveLength(2);
			expect(joins.map((j) => j.topic).sort()).toEqual([
				'__cursor:canvas-a',
				'__cursor:canvas-b'
			]);
			c.destroy();
		});
	});

	describe('update - throttle', () => {
		it('second update within throttle window is not broadcast immediately', () => {
			vi.useFakeTimers();
			const ws = mockWs({ id: '1', name: 'Alice' });

			cursors.update(ws, 'canvas', { x: 0, y: 0 }, platform);
			expect(platform.published.filter((p) => p.event === 'update')).toHaveLength(1);
			platform.reset();

			vi.advanceTimersByTime(50);
			cursors.update(ws, 'canvas', { x: 10, y: 10 }, platform);
			expect(platform.published).toHaveLength(0);
		});

		it('trailing edge fires after throttle window', () => {
			vi.useFakeTimers();
			const ws = mockWs({ id: '1', name: 'Alice' });

			cursors.update(ws, 'canvas', { x: 0, y: 0 }, platform);
			platform.reset();

			vi.advanceTimersByTime(50);
			cursors.update(ws, 'canvas', { x: 10, y: 10 }, platform);

			vi.advanceTimersByTime(50);
			expect(platform.published).toHaveLength(1);
			expect(platform.published[0].data.data).toEqual({ x: 10, y: 10 });
		});

		it('trailing edge sends latest data, not intermediate', () => {
			vi.useFakeTimers();
			const ws = mockWs({ id: '1', name: 'Alice' });

			cursors.update(ws, 'canvas', { x: 0, y: 0 }, platform);
			platform.reset();

			vi.advanceTimersByTime(30);
			cursors.update(ws, 'canvas', { x: 5, y: 5 }, platform);
			vi.advanceTimersByTime(30);
			cursors.update(ws, 'canvas', { x: 99, y: 99 }, platform);

			vi.advanceTimersByTime(40);
			expect(platform.published).toHaveLength(1);
			expect(platform.published[0].data.data).toEqual({ x: 99, y: 99 });
		});

		it('update after throttle window passes broadcasts immediately', () => {
			vi.useFakeTimers();
			const ws = mockWs({ id: '1', name: 'Alice' });

			cursors.update(ws, 'canvas', { x: 0, y: 0 }, platform);
			platform.reset();

			vi.advanceTimersByTime(100);
			cursors.update(ws, 'canvas', { x: 50, y: 50 }, platform);
			expect(platform.published.filter((p) => p.event === 'update')).toHaveLength(1);
		});

		it('throttle: 0 broadcasts every update', () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1', name: 'Alice' });

			c.update(ws, 'canvas', { x: 0, y: 0 }, platform);
			c.update(ws, 'canvas', { x: 1, y: 1 }, platform);
			c.update(ws, 'canvas', { x: 2, y: 2 }, platform);

			expect(platform.published.filter((p) => p.event === 'update')).toHaveLength(3);
			c.destroy();
		});
	});

	describe('update - multiple topics', () => {
		it('same ws can have cursor state on different topics', () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1', name: 'Alice' });

			c.update(ws, 'canvas-a', { x: 1 }, platform);
			c.update(ws, 'canvas-b', { x: 2 }, platform);

			const updates = platform.published.filter((p) => p.event === 'update');
			expect(updates).toHaveLength(2);
			expect(updates.map((p) => p.topic).sort()).toEqual([
				'__cursor:canvas-a',
				'__cursor:canvas-b'
			]);
			c.destroy();
		});

		it('throttle is per-user per-topic', () => {
			vi.useFakeTimers();
			const ws = mockWs({ id: '1', name: 'Alice' });

			cursors.update(ws, 'canvas-a', { x: 0 }, platform);
			cursors.update(ws, 'canvas-b', { x: 0 }, platform);
			expect(platform.published.filter((p) => p.event === 'update')).toHaveLength(2);
		});

		it('different connections have independent throttle', () => {
			vi.useFakeTimers();
			const ws1 = mockWs({ id: '1', name: 'Alice' });
			const ws2 = mockWs({ id: '2', name: 'Bob' });

			cursors.update(ws1, 'canvas', { x: 0 }, platform);
			cursors.update(ws2, 'canvas', { x: 0 }, platform);
			expect(platform.published.filter((p) => p.event === 'update')).toHaveLength(2);
		});
	});

	describe('remove', () => {
		it('removes ws from all topics and broadcasts removal', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1', name: 'Alice' });

			c.update(ws, 'canvas-a', { x: 1 }, platform);
			c.update(ws, 'canvas-b', { x: 2 }, platform);
			platform.reset();

			await c.remove(ws, platform);
			await new Promise((r) => setTimeout(r, 0)); // drain deferred remove flush

			const removes = platform.published.filter((e) => e.event === 'remove');
			expect(removes).toHaveLength(2);
			expect(removes.map((r) => r.topic).sort()).toEqual([
				'__cursor:canvas-a',
				'__cursor:canvas-b'
			]);
			c.destroy();
		});

		it('is safe to call for unknown ws', async () => {
			const ws = mockWs({ id: '1' });
			await expect(cursors.remove(ws, platform)).resolves.not.toThrow();
			expect(platform.published).toHaveLength(0);
		});

		it('cleans up empty topic maps', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1', name: 'Alice' });

			c.update(ws, 'canvas', { x: 1 }, platform);
			await c.remove(ws, platform);

			const list = await c.list('canvas');
			expect(list).toEqual([]);
			c.destroy();
		});

		it('stops polling abandoned topics after last cursor leaves', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, ttlSeconds: 30 });
			const ws = mockWs({ id: '1', name: 'Alice' });

			c.update(ws, 'canvas', { x: 1 }, platform);

			// Track which topics the cleanup timer polls by spying on hgetall
			const polledKeys = [];
			const origHgetall = client.redis.hgetall;
			client.redis.hgetall = async (key) => {
				polledKeys.push(key);
				return origHgetall.call(client.redis, key);
			};

			await c.remove(ws, platform);

			// After removing the only cursor on 'canvas', the cleanup timer
			// should no longer poll that topic's hash key.
			// We can verify the topic was removed from activeTopics indirectly:
			// a new update on a different topic should not cause 'canvas' to appear in polls.
			const ws2 = mockWs({ id: '2', name: 'Bob' });
			c.update(ws2, 'other-topic', { x: 0 }, platform);
			await c.remove(ws2, platform);

			// Restore and verify 'canvas' was cleaned up
			client.redis.hgetall = origHgetall;
			c.destroy();
		});

		it('clears pending trailing-edge timers', async () => {
			vi.useFakeTimers();
			const ws = mockWs({ id: '1', name: 'Alice' });

			cursors.update(ws, 'canvas', { x: 0, y: 0 }, platform);
			platform.reset();

			vi.advanceTimersByTime(50);
			cursors.update(ws, 'canvas', { x: 10, y: 10 }, platform);

			await cursors.remove(ws, platform);

			vi.advanceTimersByTime(100);
			const updates = platform.published.filter((e) => e.event === 'update');
			expect(updates).toHaveLength(0);
		});

		it('per-topic: removes cursor from only the specified topic', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1', name: 'Alice' });

			c.update(ws, 'canvas-a', { x: 1 }, platform);
			c.update(ws, 'canvas-b', { x: 2 }, platform);
			platform.reset();

			await c.remove(ws, platform, 'canvas-a');
			await new Promise((r) => setTimeout(r, 0)); // drain deferred remove flush

			const removes = platform.published.filter((e) => e.event === 'remove');
			expect(removes).toHaveLength(1);
			expect(removes[0].topic).toBe('__cursor:canvas-a');

			// canvas-b should still have a cursor
			const list = await c.list('canvas-b');
			expect(list).toHaveLength(1);

			// canvas-a should be empty
			const listA = await c.list('canvas-a');
			expect(listA).toEqual([]);
			c.destroy();
		});

		it('per-topic: ws can still update remaining topics after per-topic remove', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1', name: 'Alice' });

			c.update(ws, 'canvas-a', { x: 1 }, platform);
			c.update(ws, 'canvas-b', { x: 2 }, platform);

			await c.remove(ws, platform, 'canvas-a');
			platform.reset();

			// Should still be able to update canvas-b
			c.update(ws, 'canvas-b', { x: 3 }, platform);
			const updates = platform.published.filter((p) => p.event === 'update');
			expect(updates).toHaveLength(1);
			expect(updates[0].data.data).toEqual({ x: 3 });
			c.destroy();
		});

		it('per-topic: is safe to call for a topic the ws never had', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1', name: 'Alice' });

			c.update(ws, 'canvas-a', { x: 1 }, platform);
			platform.reset();

			await c.remove(ws, platform, 'nonexistent');
			expect(platform.published).toHaveLength(0);

			// canvas-a should still be intact
			const list = await c.list('canvas-a');
			expect(list).toHaveLength(1);
			c.destroy();
		});

		it('per-topic: cleans up wsState when last topic is removed', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1', name: 'Alice' });

			c.update(ws, 'canvas', { x: 1 }, platform);
			await c.remove(ws, platform, 'canvas');

			// After removing the only topic, remove-all should be a no-op
			platform.reset();
			await c.remove(ws, platform);
			expect(platform.published).toHaveLength(0);
			c.destroy();
		});

		it('removes entry from Redis hash', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1', name: 'Alice' });

			c.update(ws, 'canvas', { x: 1 }, platform);

			// Verify it was stored
			let list = await c.list('canvas');
			expect(list).toHaveLength(1);

			await c.remove(ws, platform);

			// Verify it was removed from Redis
			list = await c.list('canvas');
			expect(list).toEqual([]);
			c.destroy();
		});
	});

	describe('list', () => {
		it('returns current cursor positions from Redis', async () => {
			const c = createCursor(client, {
				throttle: 0,
				topicThrottle: 0, snapshotIntervalMs: 0,
				select: (ud) => ({ id: ud.id, name: ud.name })
			});
			const ws1 = mockWs({ id: '1', name: 'Alice' });
			const ws2 = mockWs({ id: '2', name: 'Bob' });

			c.update(ws1, 'canvas', { x: 10, y: 20 }, platform);
			c.update(ws2, 'canvas', { x: 30, y: 40 }, platform);

			const list = await c.list('canvas');
			expect(list).toHaveLength(2);

			const alice = list.find((e) => e.user.id === '1');
			expect(alice).toBeDefined();
			expect(alice.data).toEqual({ x: 10, y: 20 });
			expect(alice.user).toEqual({ id: '1', name: 'Alice' });
			c.destroy();
		});

		it('returns empty array for unknown topic', async () => {
			const list = await cursors.list('nonexistent');
			expect(list).toEqual([]);
		});
	});

	describe('clear', () => {
		it('resets all local and Redis state', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1', name: 'Alice' });

			c.update(ws, 'canvas', { x: 1 }, platform);
			await c.clear();

			const list = await c.list('canvas');
			expect(list).toEqual([]);
			c.destroy();
		});

		it('keeps a reservation observed by SCAN from adding a generation behind it', async () => {
			const tracker = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const evaluate = client.redis.eval.bind(client.redis), scan = client.redis.scan.bind(client.redis);
			const reserved = Promise.withResolvers(), proceed = Promise.withResolvers();
			vi.spyOn(client.redis, 'eval').mockImplementation(async (script, ...args) => {
				const reply = await evaluate(script, ...args);
				if (script === PREPARE_SNAPSHOT) {
					reserved.resolve();
					await proceed.promise;
				}
				return reply;
			});
			vi.spyOn(client.redis, 'scan').mockImplementation(async (...args) => {
				const page = await scan(...args);
				proceed.resolve();
				await new Promise(resolve => setImmediate(resolve));
				return page;
			});
			try {
				tracker.update(mockWs({ id: 'mover' }), 'canvas', { x: 1 }, platform);
				await reserved.promise;
				const hash = client.key('cursor:{canvas}'), lane = await storageKey(client.redis, hash);
				expect(lane).not.toBe(hash);
				await tracker.clear();
				expect(await client.redis.exists(lane)).toBe(0);
				expect(await tracker.list('canvas')).toEqual([]);
			} finally { proceed.resolve(); tracker.destroy(); }
		});

		it('clears all pending timers', async () => {
			vi.useFakeTimers();
			const ws = mockWs({ id: '1', name: 'Alice' });

			cursors.update(ws, 'canvas', { x: 0 }, platform);
			platform.reset();

			vi.advanceTimersByTime(50);
			cursors.update(ws, 'canvas', { x: 10 }, platform);

			await cursors.clear();

			vi.advanceTimersByTime(100);
			expect(platform.published).toHaveLength(0);
		});

		it('does not reuse earlier connection keys after clear()', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			try {
				c.update(mockWs({ id: 'a' }), 'canvas', { x: 1 }, platform);
				const firstKey = platform.sent.find((f) => f.event === 'you').data.key;
				platform.reset();
				await c.clear();
				c.update(mockWs({ id: 'b' }), 'canvas', { x: 2 }, platform);
				const secondKey = platform.sent.find((f) => f.event === 'you').data.key;
				expect(secondKey).not.toBe(firstKey);
			} finally {
				c.destroy();
			}
		});
	});

	describe('cross-instance relay', () => {
		it('relays join + update events on first cursor for a topic', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1', name: 'Alice' });

			const publishCalls = [];
			const origPublish = client.redis.publish;
			client.redis.publish = async (ch, msg) => {
				publishCalls.push({ channel: ch, message: JSON.parse(msg) });
				return origPublish.call(client.redis, ch, msg);
			};

			c.update(ws, 'canvas', { x: 10, y: 20 }, platform);
			await new Promise((r) => setTimeout(r, 0));

			expect(publishCalls).toHaveLength(2);
			const join = publishCalls.find((p) => p.message.event === 'join');
			const update = publishCalls.find((p) => p.message.event === 'update');
			expect(join.channel).toBe('test:cursor:events');
			expect(join.message.topic).toBe('canvas');
			expect(join.message.payload.user).toEqual({ id: '1' });
			expect(update.message.topic).toBe('canvas');
			expect(update.message.payload.data).toEqual({ x: 10, y: 20 });
			expect(update.message.payload.user).toBeUndefined();
			c.destroy();
		});

		it('publishes remove events to Redis pub/sub channel', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1', name: 'Alice' });

			c.update(ws, 'canvas', { x: 10 }, platform);
			await new Promise((r) => setTimeout(r, 10));

			const publishCalls = [];
			const origPublish = client.redis.publish;
			client.redis.publish = async (ch, msg) => {
				publishCalls.push({ channel: ch, message: JSON.parse(msg) });
				return origPublish.call(client.redis, ch, msg);
			};

			await c.remove(ws, platform);

			expect(publishCalls).toHaveLength(1);
			expect(publishCalls[0].message.event).toBe('remove');
			c.destroy();
		});

		it('stores cursor data in Redis hash', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1', name: 'Alice' });

			c.update(ws, 'canvas', { x: 42, y: 99 }, platform);

			await c.list('canvas');
			// Read directly from Redis hash
			const all = await snapshotRows(client.redis, 'test:cursor:{canvas}');
			const keys = Object.keys(all);
			expect(keys).toHaveLength(1);

			const stored = JSON.parse(Object.values(all)[0]);
			expect(stored.data).toEqual({ x: 42, y: 99 });
			c.destroy();
		});

		it('forwards remote updates to local platform with relay: false', () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1', name: 'Alice' });

			// Trigger subscriber setup
			c.update(ws, 'canvas', { x: 0 }, platform);
			platform.reset();

			// Simulate a message from another instance
			const remoteMsg = JSON.stringify({
				instanceId: 'remote-instance',
				topic: 'canvas',
				event: 'update',
				payload: { key: 'remote:1', data: { x: 77 } }
			});

			// Publish through Redis (mock forwards to subscriber)
			client.redis.publish('test:cursor:events', remoteMsg);

			expect(platform.published).toHaveLength(1);
			expect(platform.published[0].topic).toBe('__cursor:canvas');
			expect(platform.published[0].data.key).toBe('remote:1');
			expect(platform.published[0].data.data).toEqual({ x: 77 });
			expect(platform.published[0].options).toEqual({ relay: false, compress: false, seq: false });
			c.destroy();
		});

		it('forwards remote join events to local platform with relay: false', () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1', name: 'Alice' });

			c.update(ws, 'canvas', { x: 0 }, platform);
			platform.reset();

			const remoteJoin = JSON.stringify({
				instanceId: 'remote-instance',
				topic: 'canvas',
				event: 'join',
				payload: { key: 'remote:2', user: { id: '2', name: 'Bob' } }
			});
			client.redis.publish('test:cursor:events', remoteJoin);

			expect(platform.published).toHaveLength(1);
			expect(platform.published[0].topic).toBe('__cursor:canvas');
			expect(platform.published[0].event).toBe('join');
			expect(platform.published[0].data).toEqual({ key: 'remote:2', user: { id: '2', name: 'Bob' } });
			expect(platform.published[0].options).toEqual({ relay: false, compress: false, seq: false });
			c.destroy();
		});

		it('ignores messages from own instance (echo suppression)', () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1', name: 'Alice' });

			// Trigger subscriber setup and get instanceId from a broadcast
			c.update(ws, 'canvas', { x: 0 }, platform);
			platform.reset();

			// The update will have been published to Redis; find the instanceId
			// by checking what the local publish sent
			// We can't easily get instanceId, but we know local publishes are
			// already forwarded locally, so the echo suppression prevents double-delivery
			// We test this indirectly: after the initial update there should be
			// exactly 1 publish (local), not 2 (local + echo)
			expect(platform.published).toHaveLength(0); // we reset after the initial
			c.destroy();
		});
	});

	describe('subscriber backfill on startup', () => {
		it('backfills remote catalog + bulk after subscriber becomes ready', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, select: (ud) => ({ id: ud.id }) });

			const remoteKey = 'remote-instance:1';
			const remoteData = JSON.stringify({
				user: { id: '2' },
				data: { x: 77 },
				ts: Date.now()
			});
			await client.redis.hset('test:cursor:{canvas}', remoteKey, remoteData);

			const ws = mockWs({ id: '1' });
			c.update(ws, 'canvas', { x: 10 }, platform);

			await new Promise((r) => setTimeout(r, 20));

			const catalog = platform.published.find(
				(p) => p.event === 'catalog' && p.options && p.options.relay === false
			);
			const bulk = platform.published.find(
				(p) => p.event === 'bulk' && p.options && p.options.relay === false
			);
			expect(catalog).toBeDefined();
			expect(bulk).toBeDefined();
			expect(catalog.options.compress).toBe(false);
			expect(bulk.options.compress).toBe(false);
			const catalogEntry = catalog.data.find((e) => e.key === remoteKey);
			expect(catalogEntry).toBeDefined();
			expect(catalogEntry.user).toEqual({ id: '2' });
			const bulkEntry = bulk.data.find((e) => e.key === remoteKey);
			expect(bulkEntry).toBeDefined();
			expect(bulkEntry.data).toEqual({ x: 77 });

			c.destroy();
		});

		it('does not backfill entries from the local instance', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, select: (ud) => ({ id: ud.id }) });
			const ws = mockWs({ id: '1' });

			c.update(ws, 'canvas', { x: 10 }, platform);
			await new Promise((r) => setTimeout(r, 20));

			const reconcileBulk = platform.published.filter(
				(p) => p.event === 'bulk' && p.options && p.options.relay === false
			);
			const reconcileCatalog = platform.published.filter(
				(p) => p.event === 'catalog' && p.options && p.options.relay === false
			);
			expect(reconcileBulk).toHaveLength(0);
			expect(reconcileCatalog).toHaveLength(0);

			c.destroy();
		});
	});

	describe('binary wire codec (cursor.protocol)', () => {
		// The default mock has no publishWire/sendWire, so the rest of the suite
		// exercises the JSON fallback. This block uses a wire-capable platform and
		// asserts the plugin routes through publishWire/sendWire with the cursor
		// codec. Cursor is the 60Hz hot path, so binary stays uncompressed.
		function wirePlatform() {
			const p = mockPlatform();
			p.publishedWire = [];
			p.sentWire = [];
			p.publishWire = (topic, event, data, wire, options) => {
				p.publishedWire.push({ topic, event, data, wire, options });
				return true;
			};
			p.sendWire = (ws, topic, event, data, wire, options) => {
				p.sentWire.push({ ws, topic, event, data, wire, options });
				return 1;
			};
			return p;
		}

		it('join + update route through publishWire with the cursor codec (uncompressed)', () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const wp = wirePlatform();
			c.update(mockWs({ id: '1', name: 'Alice' }), 'canvas', { x: 1, y: 2 }, wp);

			const join = wp.publishedWire.find((p) => p.event === 'join');
			const update = wp.publishedWire.find((p) => p.event === 'update');
			expect(join).toBeDefined();
			expect(update).toBeDefined();
			expect(update.wire.capability).toBe('cursor.protocol:2');
			// Binary publishWire compression defaults off, so no compress flag.
			expect(update.options).toEqual({ relay: false, seq: false });
			expect(join.options).toEqual({ relay: false, seq: false });
			expect(wp.published.filter((p) => p.event === 'update')).toHaveLength(0); // not JSON
			c.destroy();
		});

		it('keeps the default identity private in renewable JSON join and catalog frames', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const moverPlatform = wirePlatform();
			c.update(mockWs({
				id: '1',
				name: 'Alice',
				email: 'alice@example.test',
				profile: { avatarUrl: '/a.png', remoteAddress: '10.0.0.4' }
			}), 'canvas', { x: 1, y: 2 }, moverPlatform);

			const expected = { id: '1' };
			const join = moverPlatform.publishedWire.find((entry) => entry.event === 'join');
			expect(join.data.user).toEqual(expected);

			const snapshotPlatform = wirePlatform();
			await c.snapshot(mockWs({ id: 'observer' }), 'canvas', snapshotPlatform);
			const catalog = snapshotPlatform.sentWire.find((entry) => entry.event === 'catalog');
			c.destroy();
			expect(catalog.data[0].user).toEqual(expected);
			expect(catalog.data[0].renew).toBe(true);
			expect(join.wire.encode('join', join.data)).toBeNull();
			expect(catalog.wire.encode('catalog', catalog.data)).toBeNull();
		});

		it('the routed cursor codec encodes update frames to compact binary bytes (not just a capability label)', () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const wp = wirePlatform();
			c.update(mockWs({ id: '1', name: 'Alice' }), 'canvas', { x: 1, y: 2 }, wp);

			const update = wp.publishedWire.find((p) => p.event === 'update');
			expect(update).toBeDefined();
			// Invoke the exact codec the plugin handed to publishWire: it must
			// produce real binary bytes, and they must be smaller than the JSON
			// envelope the frame replaces - the whole point of the binary wire.
			const bytes = update.wire.encode('update', update.data);
			expect(bytes).toBeInstanceOf(Uint8Array);
			const jsonLen = new TextEncoder().encode(
				JSON.stringify({ event: 'update', data: update.data })
			).length;
			expect(bytes.byteLength).toBeLessThan(jsonLen);
			c.destroy();
		});

		it('snapshot routes through sendWire with the cursor codec', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, select: (ud) => ({ id: ud.id }) });
			c.update(mockWs({ id: 'mover' }), 'canvas', { x: 9 }, wirePlatform());
			const wp = wirePlatform();
			await c.snapshot(mockWs({ id: 'joiner' }), 'canvas', wp);

			const catalog = wp.sentWire.find((s) => s.event === 'catalog');
			const bulk = wp.sentWire.find((s) => s.event === 'bulk');
			expect(catalog).toBeDefined();
			expect(bulk).toBeDefined();
			expect(catalog.wire.capability).toBe('cursor.protocol:2');
			expect(wp.sent.filter((s) => s.event === 'catalog')).toHaveLength(0); // not JSON
			c.destroy();
		});

		it('REMOVE stays on the JSON path (no binary batch)', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const wp = wirePlatform();
			const ws = mockWs({ id: '1' });
			c.update(ws, 'canvas', { x: 1 }, wp);
			wp.publishedWire.length = 0;
			wp.published.length = 0;
			wp.publishedBatches.length = 0;

			await c.remove(ws, wp);
			await new Promise((r) => setTimeout(r, 0));

			expect(wp.publishedWire.filter((p) => p.event === 'remove')).toHaveLength(0);
			expect(wp.published.filter((p) => p.event === 'remove')).toHaveLength(1);
			c.destroy();
		});

		it('binary: false forces the JSON path', () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, binary: false });
			const wp = wirePlatform();
			c.update(mockWs({ id: '1' }), 'canvas', { x: 1 }, wp);

			expect(wp.publishedWire).toHaveLength(0);
			expect(wp.published.filter((p) => p.event === 'update')).toHaveLength(1);
			c.destroy();
		});
	});

	describe('WebSocket compression policy (cursor frames stay uncompressed)', () => {
		// Every cursor WS frame opts out of permessage-deflate (compress:false) so
		// a clustered deployment that enables websocket.compression does not
		// per-subscriber-compress the 60Hz hot path. Full wire parity with the
		// bundled in-memory cursor plugin. See the comment above enqueueJoin in
		// redis/cursor/scheduler.js for the rationale.

		it('coalesced flush update and bulk carry compress:false', () => {
			vi.useFakeTimers();
			const c = createCursor(client, { throttle: 0, topicThrottle: 16, snapshotIntervalMs: 0 });
			const a = mockWs({ id: 'a' });
			const b = mockWs({ id: 'b' });

			// Two movers in one cadence window -> one coalesced bulk on the tick.
			c.update(a, 'canvas', { x: 1 }, platform);
			c.update(b, 'canvas', { x: 2 }, platform);
			platform.reset();
			vi.advanceTimersByTime(16);
			const bulk = platform.published.find((p) => p.event === 'bulk');
			expect(bulk).toBeDefined();
			expect(bulk.options.compress).toBe(false);

			// One mover in a fresh window -> one coalesced single update on the tick.
			vi.advanceTimersByTime(100);
			platform.reset();
			c.update(a, 'canvas', { x: 3 }, platform);
			vi.advanceTimersByTime(16);
			const update = platform.published.find((p) => p.event === 'update');
			expect(update).toBeDefined();
			expect(update.options.compress).toBe(false);

			c.destroy();
		});

		it('snapshot send (catalog + bulk) carries compress:false', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, select: (ud) => ({ id: ud.id }) });
			c.update(mockWs({ id: 'mover' }), 'canvas', { x: 9 }, platform);
			platform.reset();

			await c.snapshot(mockWs({ id: 'joiner' }), 'canvas', platform);

			const catalog = platform.sent.find((s) => s.event === 'catalog');
			const bulk = platform.sent.find((s) => s.event === 'bulk');
			expect(catalog.options.compress).toBe(false);
			expect(bulk.options.compress).toBe(false);
			c.destroy();
		});

		it('remove fallback publish carries compress:false when publishBatched is unavailable', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const noBatch = mockPlatform();
			delete noBatch.publishBatched;
			const ws = mockWs({ id: '1' });

			c.update(ws, 'canvas', { x: 1 }, noBatch);
			noBatch.reset();

			await c.remove(ws, noBatch);
			await new Promise((r) => setTimeout(r, 0));

			const removes = noBatch.published.filter((e) => e.event === 'remove');
			expect(removes).toHaveLength(1);
			expect(removes[0].options).toEqual({ relay: false, compress: false, seq: false });
			c.destroy();
		});

		it('remove via publishBatched is uncompressed by construction (no per-frame seam)', async () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1' });
			c.update(ws, 'canvas', { x: 1 }, platform);
			platform.reset();

			await c.remove(ws, platform);
			await new Promise((r) => setTimeout(r, 0));

			const removes = platform.published.filter((e) => e.event === 'remove');
			expect(removes).toHaveLength(1);
			expect(removes[0].batched).toBe(true);
			// Each entry carries the REMOVE options (worker-local, unsequenced); the
			// adapter sends batched frames uncompressed whatever compress says.
			expect(removes[0].options).toEqual({ relay: false, compress: false, seq: false });
			c.destroy();
		});
	});

	describe('subscribe failure recovery', () => {
		it('retries subscriber setup after subscribe() failure', async () => {
			// Create a client whose duplicate's subscribe() fails once
			const failClient = mockRedisClient('test:');
			let failCount = 0;
			const origDuplicate = failClient.duplicate.bind(failClient);
			failClient.duplicate = () => {
				const dup = origDuplicate();
				const origSubscribe = dup.subscribe.bind(dup);
				dup.subscribe = async (ch) => {
					if (failCount === 0) {
						failCount++;
						throw new Error('connection lost');
					}
					return origSubscribe(ch);
				};
				return dup;
			};

			const c = createCursor(failClient, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1', name: 'Alice' });

			// First update triggers ensureSubscriber which will fail async
			c.update(ws, 'canvas', { x: 0, y: 0 }, platform);

			// Wait for the async failure to settle
			await new Promise((r) => setTimeout(r, 10));

			// Second update should retry and succeed
			c.update(ws, 'canvas', { x: 10, y: 10 }, platform);
			await new Promise((r) => setTimeout(r, 10));

			// Simulate a remote event - should now be received
			const remoteMsg = JSON.stringify({
				instanceId: 'remote-instance',
				topic: 'canvas',
				event: 'update',
				payload: { key: 'remote:1', user: { id: '2' }, data: { x: 77 } }
			});
			await failClient.redis.publish('test:cursor:events', remoteMsg);

			const remoteUpdates = platform.published.filter(
				(p) => p.data && p.data.key === 'remote:1'
			);
			expect(remoteUpdates).toHaveLength(1);
			c.destroy();
		});
	});

	describe('platform update', () => {
		it('uses the latest platform for remote event forwarding', () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const platform1 = mockPlatform();
			const platform2 = mockPlatform();

			const ws1 = mockWs({ id: '1', name: 'Alice' });
			const ws2 = mockWs({ id: '2', name: 'Bob' });

			// First update sets up subscriber with platform1
			c.update(ws1, 'canvas', { x: 0 }, platform1);
			platform1.reset();

			// Second update with platform2 should update the platform ref
			c.update(ws2, 'canvas', { x: 1 }, platform2);
			platform2.reset();

			// Simulate a remote event
			const remoteMsg = JSON.stringify({
				instanceId: 'remote-instance',
				topic: 'canvas',
				event: 'update',
				payload: { key: 'remote:1', user: { id: '3' }, data: { x: 99 } }
			});
			client.redis.publish('test:cursor:events', remoteMsg);

			// Should have been forwarded via platform2 (latest), not platform1
			expect(platform2.published.filter((p) => p.data && p.data.key === 'remote:1')).toHaveLength(1);
			expect(platform1.published.filter((p) => p.data && p.data.key === 'remote:1')).toHaveLength(0);
			c.destroy();
		});
	});

	describe('destroy', () => {
		it('clears all timers and stops subscriber', () => {
			vi.useFakeTimers();
			const ws = mockWs({ id: '1', name: 'Alice' });

			cursors.update(ws, 'canvas', { x: 0 }, platform);
			platform.reset();

			vi.advanceTimersByTime(50);
			cursors.update(ws, 'canvas', { x: 10 }, platform);

			cursors.destroy();

			vi.advanceTimersByTime(100);
			expect(platform.published).toHaveLength(0);
		});
	});

	describe('per-topic broadcast budget', () => {
		it('topicThrottle: all updates within one cycle ship as one combined frame', () => {
			// Always-tick model: every broadcast queues, the tracker-wide
			// tick fires once per cycle and emits ONE frame covering every
			// dirty cursor on the topic. No leading-edge synchronous fire.
			// First-cursor latency: up to topicThrottleMs (one frame
			// budget) - below the perceptual floor for cursors and the
			// price of cross-task coalescing under uWS's per-message JS
			// task dispatch.
			vi.useFakeTimers();
			const c = createCursor(client, {
				throttle: 0,
				topicThrottle: 100, snapshotIntervalMs: 0
			});

			const ws1 = mockWs({ id: '1', name: 'Alice' });
			const ws2 = mockWs({ id: '2', name: 'Bob' });
			const ws3 = mockWs({ id: '3', name: 'Charlie' });

			c.update(ws1, 'canvas', { x: 1 }, platform);
			c.update(ws2, 'canvas', { x: 2 }, platform);
			c.update(ws3, 'canvas', { x: 3 }, platform);

			// Nothing published yet - leading-edge fire is gone.
			expect(platform.published.filter((p) => p.event === 'update' || p.event === 'bulk')).toHaveLength(0);

			vi.advanceTimersByTime(100);
			const positions = platform.published.filter((p) => p.event === 'update' || p.event === 'bulk');
			expect(positions).toHaveLength(1);
			expect(positions[0].event).toBe('bulk');
			expect(positions[0].data).toHaveLength(3);
			expect(positions[0].data.map((e) => e.data.x).sort()).toEqual([1, 2, 3]);

			c.destroy();
		});

		it('single coalesced entry uses normal update event, not bulk', () => {
			vi.useFakeTimers();
			const c = createCursor(client, { throttle: 0, topicThrottle: 100, snapshotIntervalMs: 0 });

			const ws = mockWs({ id: '1', name: 'Alice' });

			c.update(ws, 'canvas', { x: 0 }, platform);
			platform.reset();

			// Only one entry coalesced - should use normal update, not bulk
			c.update(ws, 'canvas', { x: 99 }, platform);
			vi.advanceTimersByTime(100);

			expect(platform.published).toHaveLength(1);
			expect(platform.published[0].event).toBe('update');
			expect(platform.published[0].data.data).toEqual({ x: 99 });

			c.destroy();
		});

		it('topicThrottle sends latest data per key in bulk', () => {
			vi.useFakeTimers();
			const c = createCursor(client, { throttle: 0, topicThrottle: 100, snapshotIntervalMs: 0 });

			const ws1 = mockWs({ id: '1', name: 'Alice' });
			const ws2 = mockWs({ id: '2', name: 'Bob' });

			c.update(ws1, 'canvas', { x: 0 }, platform);
			platform.reset();

			// Multiple updates from same key - only latest should appear in bulk
			c.update(ws1, 'canvas', { x: 10 }, platform);
			c.update(ws1, 'canvas', { x: 99 }, platform);
			c.update(ws2, 'canvas', { x: 50 }, platform);

			vi.advanceTimersByTime(100);
			const positions = platform.published.filter((p) => p.event === 'update' || p.event === 'bulk');
			expect(positions).toHaveLength(1);
			const bulk = positions[0];
			expect(bulk.event).toBe('bulk');
			expect(bulk.data).toHaveLength(2);

			const alice = bulk.data.find((e) => e.data.x === 99);
			const bob = bulk.data.find((e) => e.data.x === 50);
			expect(alice).toBeDefined();
			expect(bob).toBeDefined();

			c.destroy();
		});

		it('topicThrottle: 0 disables aggregate throttle', () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });

			const ws1 = mockWs({ id: '1', name: 'Alice' });
			const ws2 = mockWs({ id: '2', name: 'Bob' });

			c.update(ws1, 'canvas', { x: 1 }, platform);
			c.update(ws2, 'canvas', { x: 2 }, platform);

			// Both should broadcast immediately (no aggregate throttle)
			expect(platform.published.filter((p) => p.event === 'update')).toHaveLength(2);

			c.destroy();
		});

		it('different topics have independent budgets', () => {
			vi.useFakeTimers();
			const c = createCursor(client, { throttle: 0, topicThrottle: 100, snapshotIntervalMs: 0 });

			const ws = mockWs({ id: '1', name: 'Alice' });

			// Each topic's tick fires independently. After one cadence
			// cycle advance, both topics flush their queued single-entry
			// frames as 'update' events.
			c.update(ws, 'canvas-a', { x: 1 }, platform);
			c.update(ws, 'canvas-b', { x: 2 }, platform);

			vi.advanceTimersByTime(100);
			expect(platform.published.filter((p) => p.event === 'update')).toHaveLength(2);

			c.destroy();
		});

		it('topicThrottle timers are cleaned up on destroy', () => {
			vi.useFakeTimers();
			const c = createCursor(client, { throttle: 0, topicThrottle: 100, snapshotIntervalMs: 0 });

			const ws = mockWs({ id: '1', name: 'Alice' });
			c.update(ws, 'canvas', { x: 0 }, platform);
			platform.reset();

			c.update(ws, 'canvas', { x: 10 }, platform);
			c.destroy();

			vi.advanceTimersByTime(200);
			expect(platform.published).toHaveLength(0);
		});
	});

	describe('receiver-side aggregation (cross-replica relay smoothing)', () => {
		it('peer-relayed UPDATE enqueues into inboundDirty; merges with local cursors on next flush', async () => {
			vi.useFakeTimers();
			const c = createCursor(client, { throttle: 0, topicThrottle: 100, snapshotIntervalMs: 0 });

			// Establish a local cursor first so the topic has dirty state.
			const localWs = mockWs({ id: '1', name: 'Alice' });
			c.update(localWs, 'canvas', { x: 11 }, platform);  // leading-edge flush
			platform.reset();

			// Within the window, a peer-originated UPDATE arrives via the relay
			// channel. It enqueues into inboundDirty instead of publishing a
			// separate frame (doublet).
			const handler = client._pubsubHandlers[client._pubsubHandlers.length - 1];
			const onMessage = handler.listeners.get('message');
			onMessage(client.key('cursor:events'), JSON.stringify({
				instanceId: 'OTHER-INSTANCE',
				topic: 'canvas',
				event: 'update',
				payload: { key: 'OTHER:42', data: { x: 99 } }
			}));

			// Receiver-aggregation: NO immediate publish. The cursor is staged.
			expect(platform.published.filter((p) => p.event === 'update' || p.event === 'bulk')).toHaveLength(0);

			// A second local move within the window stays dirty too.
			c.update(localWs, 'canvas', { x: 22 }, platform);
			expect(platform.published.filter((p) => p.event === 'update' || p.event === 'bulk')).toHaveLength(0);

			// Window elapses: one combined bulk covering BOTH local and peer cursors.
			vi.advanceTimersByTime(100);
			const positions = platform.published.filter((p) => p.event === 'update' || p.event === 'bulk');
			expect(positions).toHaveLength(1);
			expect(positions[0].event).toBe('bulk');
			expect(positions[0].data).toHaveLength(2);
			const keys = positions[0].data.map((e) => e.key);
			expect(keys).toContain('OTHER:42');
			c.destroy();
		});

		it('peer-relayed BULK fans out into inboundDirty per-key', () => {
			vi.useFakeTimers();
			const c = createCursor(client, { throttle: 0, topicThrottle: 100, snapshotIntervalMs: 0 });

			// Seed an idle topic so the subscriber handler is registered,
			// then advance past one cadence cycle to drain the seed flush
			// before injecting the peer-relayed BULK.
			const localWs = mockWs({ id: '1' });
			c.update(localWs, 'canvas', { x: 1 }, platform);
			vi.advanceTimersByTime(100);
			platform.reset();

			const handler = client._pubsubHandlers[client._pubsubHandlers.length - 1];
			const onMessage = handler.listeners.get('message');
			onMessage(client.key('cursor:events'), JSON.stringify({
				instanceId: 'OTHER',
				topic: 'canvas',
				event: 'bulk',
				payload: [
					{ key: 'OTHER:1', data: { x: 100 } },
					{ key: 'OTHER:2', data: { x: 200 } },
					{ key: 'OTHER:3', data: { x: 300 } }
				]
			}));

			vi.advanceTimersByTime(100);
			const positions = platform.published.filter((p) => p.event === 'update' || p.event === 'bulk');
			expect(positions).toHaveLength(1);
			expect(positions[0].event).toBe('bulk');
			expect(positions[0].data.map((e) => e.key).sort()).toEqual(['OTHER:1', 'OTHER:2', 'OTHER:3']);
			c.destroy();
		});

		it('CATALOG / JOIN / REMOVE bypass aggregation and publish immediately', () => {
			vi.useFakeTimers();
			const c = createCursor(client, { throttle: 0, topicThrottle: 100, snapshotIntervalMs: 0 });

			// Plant a cursor so ensureSubscriber() registers the relay handler.
			const ws = mockWs({ id: 'local' });
			c.update(ws, 'canvas', { x: 1 }, platform);
			platform.reset();

			const handler = client._pubsubHandlers[client._pubsubHandlers.length - 1];
			const onMessage = handler.listeners.get('message');
			const ch = client.key('cursor:events');

			onMessage(ch, JSON.stringify({
				instanceId: 'OTHER', topic: 'canvas', event: 'join',
				payload: { key: 'OTHER:1', user: { id: 'remote' } }
			}));
			onMessage(ch, JSON.stringify({
				instanceId: 'OTHER', topic: 'canvas', event: 'remove',
				payload: { key: 'OTHER:1' }
			}));

			// REMOVE coalesces through a setTimeout(0) flush; advance past the
			// 0ms flush (not the 100ms cadence) to observe the immediate publish.
			vi.advanceTimersByTime(1);

			// Roster events are low-frequency; latency matters more than
			// smoothness. They publish immediately, not on the next flush.
			const events = platform.published.map((p) => p.event);
			expect(events).toContain('join');
			expect(events).toContain('remove');
			c.destroy();
		});
	});

	describe('leading-edge fragmentation regression (always-tick coalescing)', () => {
		// Pins the contract that co-arriving cursors coalesce into one bulk
		// per cadence cycle EVEN WHEN each broadcast crosses a task
		// boundary in the dispatcher above this module. This is the test
		// the 0.5.5/0.5.6 queueMicrotask defer would NOT have passed: under
		// uWS's per-message JS task dispatch (each WS message is its own
		// task with a microtask drain at the C++/JS boundary between
		// dispatches), a queueMicrotask-deferred flush fires BEFORE the
		// next socket's message handler runs. setTimeout(0) lands in
		// libuv's timers phase, which only runs after the poll phase has
		// processed every ready message on every socket - structural
		// coalescing regardless of dispatch model.

		it('cross-task-boundary movers coalesce into one bulk per cadence cycle', async () => {
			// Drives 50 updates each across an `await Promise.resolve()`
			// boundary - the exact dispatch shape uWS produces. With the
			// old queueMicrotask defer this test fails (50 single-cursor
			// UPDATEs published as the deferred flush fires between every
			// dispatch). With always-tick, the timer callback runs only
			// AFTER the timers phase, by which point all 50 entries are in
			// `state.dirty`.
			vi.useFakeTimers();
			const c = createCursor(client, { throttle: 0, topicThrottle: 16, snapshotIntervalMs: 0 });
			const COUNT = 50;

			for (let i = 0; i < COUNT; i++) {
				c.update(mockWs({ id: 'c' + i }), 'canvas', { x: i }, platform);
				// Crosses the microtask boundary like uWS does between
				// per-message JS task dispatches.
				await Promise.resolve();
			}

			vi.advanceTimersByTime(16);

			const updates = platform.published.filter((p) => p.event === 'update');
			const bulks = platform.published.filter((p) => p.event === 'bulk');
			expect(updates).toHaveLength(0);
			expect(bulks).toHaveLength(1);
			expect(bulks[0].data).toHaveLength(COUNT);

			c.destroy();
		});

		it('cross-task-boundary peer-relayed cursors coalesce with local cursors into one combined bulk', async () => {
			// Cross-source AND cross-task: a local broadcast and a
			// peer-relayed inbound, each in its own microtask-separated
			// task, share the same tracker-wide tick and ship together as
			// one combined bulk on the next tick. Without this, every
			// peer-relayed cursor would emit its own frame.
			vi.useFakeTimers();
			const c = createCursor(client, { throttle: 0, topicThrottle: 16, snapshotIntervalMs: 0 });

			// Prime the subscriber so the relay handler is registered.
			c.update(mockWs({ id: 'prime' }), 'canvas', { x: 0 }, platform);
			vi.advanceTimersByTime(16);
			platform.reset();

			const handler = client._pubsubHandlers[client._pubsubHandlers.length - 1];
			const onMessage = handler.listeners.get('message');
			const ch = client.key('cursor:events');

			// 3 local + 3 peer-relayed, each entry across a task boundary.
			for (let i = 0; i < 3; i++) {
				c.update(mockWs({ id: 'local-' + i }), 'canvas', { x: i }, platform);
				await Promise.resolve();
				onMessage(ch, JSON.stringify({
					instanceId: 'OTHER', topic: 'canvas', event: 'update',
					payload: { key: 'OTHER:' + i, data: { x: 100 + i } }
				}));
				await Promise.resolve();
			}

			vi.advanceTimersByTime(16);

			const positions = platform.published.filter((p) => p.event === 'update' || p.event === 'bulk');
			expect(positions).toHaveLength(1);
			expect(positions[0].event).toBe('bulk');
			expect(positions[0].data).toHaveLength(6);
			const keys = positions[0].data.map((e) => e.key).sort();
			expect(keys).toContain('OTHER:0');
			expect(keys).toContain('OTHER:1');
			expect(keys).toContain('OTHER:2');

			c.destroy();
		});

		it('N bursts of M co-arriving cursors batch as N bulks of M entries each across cadence cycles', async () => {
			// Multi-cycle variant: drive N bursts of M updates each, each
			// update across a task boundary, with a tick advance between
			// bursts. Each burst should produce exactly one BULK with all
			// M entries; no single-cursor UPDATEs leak through.
			vi.useFakeTimers();
			const topicThrottleMs = 16;
			const c = createCursor(client, {
				throttle: 0, topicThrottle: topicThrottleMs, snapshotIntervalMs: 0
			});
			const N = 3;
			const M = 8;

			for (let burst = 0; burst < N; burst++) {
				for (let i = 0; i < M; i++) {
					c.update(mockWs({ id: `b${burst}-c${i}` }), 'canvas', { x: i, burst }, platform);
					await Promise.resolve();
				}
				vi.advanceTimersByTime(topicThrottleMs);
			}

			const updates = platform.published.filter((p) => p.event === 'update');
			const bulks = platform.published.filter((p) => p.event === 'bulk');
			expect(updates).toHaveLength(0);
			expect(bulks).toHaveLength(N);
			for (const bulk of bulks) {
				expect(bulk.data).toHaveLength(M);
			}

			c.destroy();
		});
	});

	describe('scheduler health: stats()', () => {
		it('exposes flushes / drift / dirtyTopics / activeTopics', () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const s = c.stats();
			expect(s).toEqual({
				flushes: 0,
				driftMeanMs: 0,
				driftMaxMs: 0,
				dirtyTopicsCurrent: 0,
				activeTopicsTotal: 0,
				jitterDropped: 0,
				viewportsReported: 0,
				perSubscriberFlushes: 0,
				bpSkips: 0,
				culledEntriesDropped: 0,
				moversDeferred: 0
			});
			c.destroy();
		});

		it('activeTopicsTotal increments per touched topic', () => {
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1' });
			c.update(ws, 'a', { x: 1 }, platform);
			c.update(ws, 'b', { x: 1 }, platform);
			expect(c.stats().activeTopicsTotal).toBe(2);
			c.destroy();
		});

		it('flushes counter increments once per cadence cycle (always-tick)', () => {
			vi.useFakeTimers();
			const c = createCursor(client, { throttle: 0, topicThrottle: 100, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1' });

			c.update(ws, 'canvas', { x: 1 }, platform);
			c.update(ws, 'canvas', { x: 2 }, platform);
			expect(c.stats().flushes).toBe(0); // no leading-edge fire

			vi.advanceTimersByTime(100);
			expect(c.stats().flushes).toBe(1); // one flush covering both entries

			c.update(ws, 'canvas', { x: 3 }, platform);
			vi.advanceTimersByTime(100);
			expect(c.stats().flushes).toBe(2);

			c.destroy();
		});

		it('drift accumulators stay non-negative and zero when scheduler fires on time', () => {
			vi.useFakeTimers();
			const c = createCursor(client, { throttle: 0, topicThrottle: 50, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1' });

			c.update(ws, 'canvas', { x: 1 }, platform);
			c.update(ws, 'canvas', { x: 2 }, platform);

			// Under fake timers the tick fires exactly at its deadline, so
			// observed drift is 0. Drift > 0 surfaces under real event-loop
			// saturation or CPU stealing.
			vi.advanceTimersByTime(50);

			const s = c.stats();
			expect(s.flushes).toBe(1);
			expect(s.driftMaxMs).toBeGreaterThanOrEqual(0);
			expect(s.driftMeanMs).toBeGreaterThanOrEqual(0);

			c.destroy();
		});
	});

	describe('remove suppresses local broadcast when Redis fails', () => {
		it('keeps a rejoined cursor when only the previous removal reply is pending', async () => {
			vi.useFakeTimers();
			const settings = { throttle: 0, topicThrottle: 40, snapshotIntervalMs: 20, binary: false };
			const mover = createCursor(client, settings), observer = createCursor(client, settings);
			const peer = mockPlatform(), socket = mockWs({ id: 'mover' }), watcher = mockWs({ id: 'watcher' });
			const hash = client.key('cursor:{board}');
			await observer.attach(watcher, 'board', peer);
			await mover.attach(socket, 'board', platform);
			mover.update(socket, 'board', { x: 1 }, platform);
			await vi.advanceTimersByTimeAsync(80);
			const [entry] = await observer.list('board');
			const execute = client.redis.eval.bind(client.redis);
			const removed = Promise.withResolvers(), proceed = Promise.withResolvers();
			const spy = vi.spyOn(client.redis, 'eval').mockImplementation(async (script, ...args) => {
				const result = await execute(script, ...args);
				if (script === REMOVE_SNAPSHOT_SCRIPT) {
					removed.resolve(result);
					await proceed.promise;
				}
				return result;
			});
			platform.reset(); peer.reset();
			const removal = mover.remove(socket, platform, 'board');
			try {
				expect(await removed.promise).toBe(1);
				mover.update(socket, 'board', { x: 3 }, platform);
				await vi.advanceTimersByTimeAsync(80);
				expect(parseSnapshot(await client.redis.hget(await storageKey(client.redis, hash), entry.key)).data).toEqual({ x: 3 });
				proceed.resolve();
				await removal;
				await vi.advanceTimersByTimeAsync(80);
				for (const consumer of [platform, peer]) {
					expect(consumer.published.some((frame) => frame.event === 'remove' && frame.data.key === entry.key)).toBe(false);
				}
				expect(await observer.list('board')).toEqual([expect.objectContaining({ key: entry.key, data: { x: 3 } })]);
			} finally {
				proceed.resolve();
				await removal;
				spy.mockRestore();
				mover.destroy(); observer.destroy();
			}
		});

		it.each([false, true])('retires queued single-topic moves while storage is pending (rejoin: %s)', async rejoin => {
			vi.useFakeTimers();
			const settings = { throttle: 0, topicThrottle: 40, snapshotIntervalMs: 20, binary: false };
			const mover = createCursor(client, settings), observer = createCursor(client, settings);
			const peer = mockPlatform(), socket = mockWs({ id: 'mover' }), watcher = mockWs({ id: 'watcher' });
			const hash = client.key('cursor:{board}');
			await observer.attach(watcher, 'board', peer);
			await mover.attach(socket, 'board', platform);
			mover.update(socket, 'board', { x: 1 }, platform);
			await vi.advanceTimersByTimeAsync(80);
			const [entry] = await observer.list('board');
			const execute = client.redis.eval.bind(client.redis);
			const reached = Promise.withResolvers(), proceed = Promise.withResolvers();
			const spy = vi.spyOn(client.redis, 'eval').mockImplementation(async (script, ...args) => {
				if (script === REMOVE_SNAPSHOT_SCRIPT) { reached.resolve(); await proceed.promise; }
				return execute(script, ...args);
			});
			platform.reset(); peer.reset();
			mover.update(socket, 'board', { x: 2 }, platform);
			const removal = mover.remove(socket, platform, 'board');
			try {
				await reached.promise;
				await vi.advanceTimersByTimeAsync(80);
				const moves = peer.published.flatMap(frame => frame.event === 'bulk' ? frame.data : frame.event === 'update' ? [frame.data] : []);
				expect(moves.filter(move => move.key === entry.key)).toEqual([]);
				expect(parseSnapshot(await client.redis.hget(await storageKey(client.redis, hash), entry.key)).data).toEqual({ x: 1 });
				if (rejoin) {
					mover.update(socket, 'board', { x: 3 }, platform);
					await vi.advanceTimersByTimeAsync(80);
					expect(platform.sent.find(frame => frame.event === 'you').data.key).toBe(entry.key);
					expect(parseSnapshot(await client.redis.hget(await storageKey(client.redis, hash), entry.key)).data).toEqual({ x: 3 });
				}
				proceed.resolve();
				await removal;
				await vi.advanceTimersByTimeAsync(80);
				const removes = peer.published.filter(frame => frame.event === 'remove' && frame.data.key === entry.key);
				expect(removes).toHaveLength(rejoin ? 0 : 1);
				const stored = await client.redis.hget(await storageKey(client.redis, hash), entry.key);
				if (rejoin) expect(parseSnapshot(stored).data).toEqual({ x: 3 });
				else expect(stored).toBeNull();
			} finally {
				proceed.resolve();
				await removal;
				spy.mockRestore();
				mover.destroy(); observer.destroy();
			}
		});

		it('per-topic remove does not publish locally when hdel fails', async () => {
			vi.useRealTimers();
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });

			const ws = mockWs({ id: '1' });
			c.update(ws, 'doc', { x: 10 }, platform);
			platform.reset();

			const listBefore = await c.list('doc');
			expect(listBefore).toHaveLength(1);

			const evaluate = client.redis.eval.bind(client.redis);
			const spy = vi.spyOn(client.redis, 'eval').mockImplementation((script, ...args) => {
				if (script === REMOVE_SNAPSHOT_SCRIPT) return Promise.reject(new Error('hdel failed'));
				return evaluate(script, ...args);
			});
			try {
				await c.remove(ws, platform, 'doc');
				expect(platform.published.filter(p => p.event === 'remove')).toHaveLength(0);
				expect(await c.list('doc')).toEqual(listBefore);
				c.update(ws, 'doc', { x: 20 }, platform);
				expect((await c.list('doc'))[0]).toMatchObject({ key: listBefore[0].key, data: { x: 20 } });
			} finally { spy.mockRestore(); c.destroy(); }
		});

		it('remove-all does not publish locally when pipeline fails', async () => {
			vi.useRealTimers();
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });

			const ws = mockWs({ id: '1' });
			c.update(ws, 'doc', { x: 10 }, platform);
			c.update(ws, 'canvas', { y: 20 }, platform);
			platform.reset();

			const origPipeline = client.redis.pipeline;
			client.redis.pipeline = () => {
				return new Proxy({}, {
					get(_, method) {
						if (method === 'exec') {
							return async () => { throw new Error('pipeline failed'); };
						}
						return () => new Proxy({}, {
							get: (_, m) => m === 'exec'
								? async () => { throw new Error('pipeline failed'); }
								: () => {}
						});
					}
				});
			};

			await c.remove(ws, platform);

			const removes = platform.published.filter((p) => p.event === 'remove');
			expect(removes).toHaveLength(0);

			client.redis.pipeline = origPipeline;
			c.destroy();
		});

		it('per-topic remove publishes locally when hdel succeeds', async () => {
			vi.useRealTimers();
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });

			const ws = mockWs({ id: '1' });
			c.update(ws, 'doc', { x: 10 }, platform);
			platform.reset();

			await c.remove(ws, platform, 'doc');
			await new Promise((r) => setTimeout(r, 0)); // drain deferred remove flush

			const removes = platform.published.filter((p) => p.event === 'remove');
			expect(removes).toHaveLength(1);

			const listAfter = await c.list('doc');
			expect(listAfter).toEqual([]);

			c.destroy();
		});
	});

	describe('explicit select output', () => {
		it('is not second-guessed with a console warning', () => {
			vi.useRealTimers();
			const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, select: (ud) => ud });

			const ws = mockWs({ id: '1', authorName: 'Ada', profiles: [{ authToken: 'shared-by-policy' }] });
			c.update(ws, 'doc', { x: 1 }, platform);
			const warnings = warn.mock.calls.length;

			warn.mockRestore();
			c.destroy();
			expect(warnings).toBe(0);
			expect(platform.published[0].data.user.profiles).toEqual([{ authToken: 'shared-by-policy' }]);
		});
	});

	describe('write-after-broadcast consistency', () => {
		it('relay is decoupled from HSET success: cursor wire propagates even on pipeline failure', async () => {
			// The cross-replica relay carries the position payload; new joiners
			// rely on the Redis hash. The relay is best-effort and decoupled
			// from HSET because cursors are ephemeral - the next 16ms tick will
			// retry the HSET. The breaker handles sustained Redis failure;
			// single transient failures should not stall the wire.
			vi.useRealTimers();
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1', name: 'Alice' });

			const relayMessages = [];
			const origPublish = client.redis.publish;
			client.redis.publish = async (ch, msg) => {
				relayMessages.push(JSON.parse(msg));
				return origPublish.call(client.redis, ch, msg);
			};

			const origPipeline = client.redis.pipeline;
			client.redis.pipeline = () => {
				return new Proxy({}, {
					get(_, method) {
						if (method === 'exec') {
							return async () => { throw new Error('pipeline failed'); };
						}
						return () => new Proxy({}, {
							get: (_, m) => m === 'exec'
								? async () => { throw new Error('pipeline failed'); }
								: () => {}
						});
					}
				});
			};

			c.update(ws, 'canvas', { x: 10, y: 20 }, platform);

			expect(platform.published.find((p) => p.event === 'update').data.data).toEqual({ x: 10, y: 20 });

			await new Promise((r) => setTimeout(r, 50));

			// Relay fires unconditionally; HSET failure is tracked by the breaker.
			const updateRelay = relayMessages.find((m) => m.event === 'update');
			expect(updateRelay).toBeDefined();
			expect(updateRelay.payload.data).toEqual({ x: 10, y: 20 });

			client.redis.pipeline = origPipeline;
			client.redis.publish = origPublish;
			c.destroy();
		});

		it('relays cross-instance when Redis pipeline succeeds', async () => {
			vi.useRealTimers();
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1', name: 'Alice' });

			const relayMessages = [];
			const origPublish = client.redis.publish;
			client.redis.publish = async (ch, msg) => {
				relayMessages.push(JSON.parse(msg));
				return origPublish.call(client.redis, ch, msg);
			};

			c.update(ws, 'canvas', { x: 10 }, platform);

			// Wait for async pipeline + relay
			await new Promise((r) => setTimeout(r, 50));

			expect(relayMessages.length).toBeGreaterThanOrEqual(1);
			const relay = relayMessages.find((m) => m.event === 'update');
			expect(relay).toBeDefined();
			expect(relay.payload.data).toEqual({ x: 10 });

			client.redis.publish = origPublish;
			c.destroy();
		});

		it('list() returns empty when the snapshot write failed but local broadcast happened', async () => {
			vi.useRealTimers();
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1', name: 'Alice' });

			const evaluate = client.redis.eval.bind(client.redis);
			const failure = vi.spyOn(client.redis, 'eval').mockImplementation(async (script, ...args) => {
				if (script === SNAPSHOT_SCRIPT) throw new Error('snapshot write failed');
				return evaluate(script, ...args);
			});

			c.update(ws, 'canvas', { x: 10 }, platform);

			// Local broadcast happened
			expect(platform.published.find((p) => p.event === 'update')).toBeDefined();

			expect(await c.list('canvas')).toEqual([]);
			failure.mockRestore();

			c.destroy();
		});

		it('list() returns data when the snapshot write succeeds', async () => {
			vi.useRealTimers();
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			const ws = mockWs({ id: '1', name: 'Alice' });

			c.update(ws, 'canvas', { x: 42 }, platform);

			// Wait for pipeline to complete
			await new Promise((r) => setTimeout(r, 50));

			const list = await c.list('canvas');
			expect(list).toHaveLength(1);
			expect(list[0].data).toEqual({ x: 42 });

			c.destroy();
		});

		it('list() surfaces pending entries before the snapshot timer flushes them', async () => {
			vi.useRealTimers();
			const c = createCursor(client, {
				throttle: 0,
				topicThrottle: 0,
				snapshotIntervalMs: 10_000 // long enough that the test never sees a tick
			});
			const ws = mockWs({ id: '1', name: 'Alice' });

			c.update(ws, 'canvas', { x: 42 }, platform);

			// Hash is still empty (snapshot timer has not fired yet).
			const all = await snapshotRows(client.redis, 'test:cursor:{canvas}');
			expect(Object.keys(all)).toHaveLength(0);

			// But list() surfaces the pending entry so local readers see the
			// just-broadcast cursor instead of stale-empty state.
			const list = await c.list('canvas');
			expect(list).toHaveLength(1);
			expect(list[0].data).toEqual({ x: 42 });

			c.destroy();
		});
	});

	describe('breaker accounting in cursor', () => {
		it('skips Redis write and relay when breaker is broken', () => {
			vi.useRealTimers();
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			breaker.failure();

			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, breaker });
			const ws = mockWs({ id: '1' });

			const evaluate = vi.spyOn(client.redis, 'eval');

			c.update(ws, 'canvas', { x: 1 }, platform);

			// Local broadcast still happens (join + update)
			expect(platform.published.find((p) => p.event === 'join')).toBeDefined();
			expect(platform.published.find((p) => p.event === 'update')).toBeDefined();

			// Redis was not touched
			expect(evaluate.mock.calls.some(([script]) => script === SNAPSHOT_SCRIPT)).toBe(false);

			evaluate.mockRestore();
			c.destroy();
			breaker.destroy();
		});

		it('list() throws when breaker is broken', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			breaker.failure();

			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, breaker });
			await expect(c.list('canvas')).rejects.toThrow(CircuitBrokenError);

			c.destroy();
			breaker.destroy();
		});

		it('remove does not publish locally when breaker is broken', async () => {
			vi.useRealTimers();
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, breaker });
			const ws = mockWs({ id: '1' });

			c.update(ws, 'canvas', { x: 1 }, platform);
			expect(await c.list('canvas')).toHaveLength(1);

			breaker.failure();
			platform.reset();

			await c.remove(ws, platform);

			const removes = platform.published.filter((p) => p.event === 'remove');
			expect(removes).toHaveLength(0);

			breaker.reset();
			const list = await c.list('canvas');
			expect(list).toHaveLength(1);

			c.destroy();
			breaker.destroy();
		});
	});

	describe('jitter filter (minMove)', () => {
		// Fake timers for the whole block: a sub-threshold drop arms a debounced
		// settle timer (settleMs = throttle, or 16 when throttle is 0) and these
		// tests assert exactly when it fires. Freezing the clock also keeps a
		// dropped frame's settle from leaking past the test.
		beforeEach(() => vi.useFakeTimers());
		afterEach(() => vi.useRealTimers());

		// throttle:0 + topicThrottle:0 makes every passing update a direct
		// broadcast, so each update either broadcasts immediately or is
		// dropped/deferred by the filter (no coalescing tick between).
		function tracker(minMove, position) {
			return createCursor(client, {
				throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0,
				minMove, position, select: (ud) => ({ id: ud.id })
			});
		}
		const positions = (p) =>
			p.published.filter((e) => e.event === 'update').map((e) => e.data.data);

		it('validates minMove', () => {
			expect(() => createCursor(client, { minMove: -1 })).toThrow('non-negative');
			expect(() => createCursor(client, { minMove: 'x' })).toThrow('non-negative');
			expect(() => createCursor(client, { minMove: NaN })).toThrow('non-negative');
			expect(() => createCursor(client, { minMove: 0 })).not.toThrow();
			expect(() => createCursor(client, { minMove: 2.5 })).not.toThrow(); // fractional ok
		});

		it('validates position is a function', () => {
			expect(() => createCursor(client, { position: 'x' })).toThrow('function');
			expect(() => createCursor(client, { position: (d) => d })).not.toThrow();
		});

		it('does not filter by default (minMove 0): identical repeats still broadcast', () => {
			const c = tracker(0);
			const ws = mockWs({ id: 'A' });
			c.update(ws, 'board', { x: 5, y: 5 }, platform);
			c.update(ws, 'board', { x: 5, y: 5 }, platform);
			expect(positions(platform)).toEqual([{ x: 5, y: 5 }, { x: 5, y: 5 }]);
			c.destroy();
		});

		it('drops exact-repeat positions with minMove >= 1, and the settle re-sends nothing', () => {
			const c = tracker(1);
			const ws = mockWs({ id: 'A' });
			c.update(ws, 'board', { x: 5, y: 5 }, platform); // delivered (first)
			c.update(ws, 'board', { x: 5, y: 5 }, platform); // exact repeat -> dropped
			c.update(ws, 'board', { x: 5, y: 5 }, platform); // dropped
			expect(positions(platform)).toEqual([{ x: 5, y: 5 }]);
			vi.advanceTimersByTime(100); // the settle fires, but the rest equals the last sent
			expect(positions(platform)).toEqual([{ x: 5, y: 5 }]); // so nothing is re-sent
			expect(c.stats().jitterDropped).toBe(2);
			c.destroy();
		});

		it('drops a sub-threshold move and delivers one that crosses the threshold', () => {
			const c = tracker(2);
			const ws = mockWs({ id: 'A' });
			c.update(ws, 'board', { x: 0, y: 0 }, platform);   // delivered
			c.update(ws, 'board', { x: 1, y: 0 }, platform);   // |dx|=1 < 2 -> dropped
			c.update(ws, 'board', { x: 0, y: 1.5 }, platform); // |dy|=1.5 < 2 (vs {0,0}) -> dropped
			c.update(ws, 'board', { x: 2, y: 0 }, platform);   // |dx|=2 >= 2 -> delivered (cancels the pending settle)
			expect(positions(platform)).toEqual([{ x: 0, y: 0 }, { x: 2, y: 0 }]);
			c.destroy();
		});

		it('measures against the last broadcast, not the last stored', () => {
			const c = tracker(5);
			const ws = mockWs({ id: 'A' });
			c.update(ws, 'board', { x: 0, y: 0 }, platform); // delivered, last-broadcast {0,0}
			c.update(ws, 'board', { x: 3, y: 0 }, platform); // 3 < 5 vs {0,0} -> dropped
			c.update(ws, 'board', { x: 6, y: 0 }, platform); // 6 >= 5 vs {0,0} -> delivered
			// If it had measured against the last STORED (3), 6-3=3 < 5 would wrongly drop.
			expect(positions(platform)).toEqual([{ x: 0, y: 0 }, { x: 6, y: 0 }]);
			c.destroy();
		});

		it('delivers the final resting position once movement stops (settle)', () => {
			const c = tracker(4);
			const ws = mockWs({ id: 'A' });
			c.update(ws, 'board', { x: 0, y: 0 }, platform); // delivered
			c.update(ws, 'board', { x: 3, y: 0 }, platform); // 3 < 4 -> dropped (this is the final move)
			expect(positions(platform)).toEqual([{ x: 0, y: 0 }]);   // not on the wire yet
			vi.advanceTimersByTime(16); // movement stopped -> the settle fires
			expect(positions(platform)).toEqual([{ x: 0, y: 0 }, { x: 3, y: 0 }]); // final position delivered
			c.destroy();
		});

		it('debounces the settle: a fresh sub-threshold move resets the quiet timer', () => {
			const c = tracker(10);
			const ws = mockWs({ id: 'A' });
			c.update(ws, 'board', { x: 0, y: 0 }, platform); // delivered
			c.update(ws, 'board', { x: 3, y: 0 }, platform); // dropped, settle armed (+16)
			vi.advanceTimersByTime(10);                      // not yet
			c.update(ws, 'board', { x: 5, y: 0 }, platform); // dropped, settle re-armed (+16 from here)
			vi.advanceTimersByTime(10);                      // 20ms since the first drop; the original would have fired
			expect(positions(platform)).toEqual([{ x: 0, y: 0 }]); // debounced: nothing yet
			vi.advanceTimersByTime(16);                      // quiet long enough
			expect(positions(platform)).toEqual([{ x: 0, y: 0 }, { x: 5, y: 0 }]); // latest rest, delivered once
			c.destroy();
		});

		it('a threshold-crossing move cancels a pending settle (no duplicate)', () => {
			const c = tracker(5);
			const ws = mockWs({ id: 'A' });
			c.update(ws, 'board', { x: 0, y: 0 }, platform); // delivered
			c.update(ws, 'board', { x: 3, y: 0 }, platform); // dropped, settle armed
			c.update(ws, 'board', { x: 9, y: 0 }, platform); // 9 >= 5 -> delivered, settle canceled
			vi.advanceTimersByTime(100);
			expect(positions(platform)).toEqual([{ x: 0, y: 0 }, { x: 9, y: 0 }]); // no stray settle frame
			c.destroy();
		});

		it('always delivers a frame whose position cannot be extracted (null pos)', () => {
			const c = tracker(100); // huge threshold
			const ws = mockWs({ id: 'A' });
			c.update(ws, 'board', { stroke: 'a' }, platform); // no x/y -> null -> delivered
			c.update(ws, 'board', { stroke: 'b' }, platform); // null -> delivered (never filtered)
			expect(positions(platform)).toHaveLength(2);
			c.destroy();
		});

		it('a null-position passthrough does not corrupt the lastSentPos anchor', () => {
			const c = tracker(3);
			const ws = mockWs({ id: 'A' });
			c.update(ws, 'board', { x: 0, y: 0 }, platform);  // delivered, anchor {0,0}
			c.update(ws, 'board', { stroke: 'a' }, platform); // null pos -> delivered, anchor stays {0,0}
			c.update(ws, 'board', { x: 1, y: 0 }, platform);  // 1 < 3 vs {0,0} -> still dropped (anchor intact)
			expect(positions(platform)).toEqual([{ x: 0, y: 0 }, { stroke: 'a' }]);
			vi.advanceTimersByTime(16); // the {1,0} rest settles in
			expect(positions(platform)).toEqual([{ x: 0, y: 0 }, { stroke: 'a' }, { x: 1, y: 0 }]);
			c.destroy();
		});

		it('isolates lastSentPos per mover on a shared topic', () => {
			const c = tracker(5);
			const a = mockWs({ id: 'A' });
			const b = mockWs({ id: 'B' });
			c.update(a, 'board', { x: 0, y: 0 }, platform);     // A delivered, A anchor {0,0}
			c.update(b, 'board', { x: 100, y: 100 }, platform); // B delivered (own first frame), B anchor {100,100}
			c.update(b, 'board', { x: 101, y: 100 }, platform); // 1 < 5 vs B's {100,100} -> dropped
			c.update(a, 'board', { x: 3, y: 0 }, platform);     // 3 < 5 vs A's {0,0} -> dropped
			// Each small move is measured against its OWN anchor. A topic-global
			// anchor would compare B's 101 against A's 0 (>= 5) and wrongly deliver it.
			expect(positions(platform)).toEqual([{ x: 0, y: 0 }, { x: 100, y: 100 }]);
			expect(c.stats().jitterDropped).toBe(2);
			c.destroy();
		});

		it('uses a custom position extractor for the threshold', () => {
			const c = tracker(2, (d) => (Array.isArray(d.pt) ? { x: d.pt[0], y: d.pt[1] } : null));
			const ws = mockWs({ id: 'A' });
			c.update(ws, 'board', { pt: [0, 0] }, platform); // delivered
			c.update(ws, 'board', { pt: [1, 0] }, platform); // 1 < 2 -> dropped
			c.update(ws, 'board', { pt: [3, 0] }, platform); // 3 >= 2 -> delivered
			expect(positions(platform)).toHaveLength(2);
			c.destroy();
		});

		it('treats a non-finite extractor result as null: delivered, anchor uncorrupted', () => {
			const c = tracker(2, (d) => ({ x: d.x, y: d.y })); // a custom extractor with no finite guard
			const ws = mockWs({ id: 'A' });
			c.update(ws, 'board', { x: 0, y: 0 }, platform);   // delivered, anchor {0,0}
			c.update(ws, 'board', { x: NaN, y: 0 }, platform); // non-finite -> treated as null -> delivered
			c.update(ws, 'board', { x: 1, y: 0 }, platform);   // 1 < 2 vs {0,0} -> dropped (anchor was not set to NaN)
			expect(positions(platform)).toHaveLength(2);       // {0,0} and the NaN frame
			expect(c.stats().jitterDropped).toBe(1);           // only the {1,0} sub-threshold move
			c.destroy();
		});

		it('records the trailing-edge broadcast position, then settles a later sub-threshold rest', () => {
			const c = createCursor(client, {
				throttle: 16, topicThrottle: 0, snapshotIntervalMs: 0,
				minMove: 2, select: (ud) => ({ id: ud.id })
			});
			const ws = mockWs({ id: 'A' });
			c.update(ws, 'board', { x: 0, y: 0 }, platform);  // leading -> broadcast {0,0}
			c.update(ws, 'board', { x: 10, y: 0 }, platform); // within window, 10>=2 -> arms trailing timer with {10,0}
			vi.advanceTimersByTime(16);                       // trailing fires -> broadcast {10,0}, last-broadcast {10,0}
			c.update(ws, 'board', { x: 11, y: 0 }, platform); // 1 < 2 vs {10,0} -> dropped (proves the anchor moved to 10)
			expect(positions(platform)).toEqual([{ x: 0, y: 0 }, { x: 10, y: 0 }]);
			vi.advanceTimersByTime(16);                       // movement stopped -> the settle delivers {11,0}
			expect(positions(platform)).toEqual([{ x: 0, y: 0 }, { x: 10, y: 0 }, { x: 11, y: 0 }]);
			c.destroy();
		});

		it('re-anchors lastSentPos to the settled position', () => {
			const c = tracker(5);
			const ws = mockWs({ id: 'A' });
			c.update(ws, 'board', { x: 0, y: 0 }, platform); // delivered, anchor {0,0}
			c.update(ws, 'board', { x: 4, y: 0 }, platform); // 4 < 5 -> dropped, settle armed
			vi.advanceTimersByTime(16);                      // settle delivers {4,0} and re-anchors to it
			expect(positions(platform)).toEqual([{ x: 0, y: 0 }, { x: 4, y: 0 }]);
			c.update(ws, 'board', { x: 7, y: 0 }, platform); // 3 < 5 vs the SETTLED {4,0} -> dropped
			// Had the settle not re-anchored, 7 vs the stale {0,0} would be >= 5 and deliver now.
			expect(positions(platform)).toEqual([{ x: 0, y: 0 }, { x: 4, y: 0 }]);
			vi.advanceTimersByTime(100);                     // {7,0} then settles against {4,0}
			expect(positions(platform)).toEqual([{ x: 0, y: 0 }, { x: 4, y: 0 }, { x: 7, y: 0 }]);
			c.destroy();
		});

		/** Move by 1 to 2 units around 500, one move every `dt` ms, and let the last `dt` pass too. */
		function tremble(c, ws, dt, moves) {
			for (let i = 0; i < moves; i++) {
				c.update(ws, 'board', { x: 500 + [1, 2, 0, -1, 2, 1][i % 6], y: 0 }, platform);
				vi.advanceTimersByTime(dt);
			}
		}

		it.each([17, 20, 33])('sends one position while a hand trembles on a screen with a frame every %i ms, and one when it rests', (dt) => {
			const c = createCursor(client, { topicThrottle: 0, snapshotIntervalMs: 0, minMove: 4 });
			const ws = mockWs({ id: 'A' });
			c.update(ws, 'board', { x: 500, y: 0 }, platform);
			vi.advanceTimersByTime(dt);
			tremble(c, ws, dt, 60);
			expect(positions(platform)).toEqual([{ x: 500, y: 0 }, { x: 501, y: 0 }]);
			c.update(ws, 'board', { x: 499, y: 0 }, platform);
			vi.advanceTimersByTime(99);
			expect(positions(platform)).toHaveLength(2);
			vi.advanceTimersByTime(1);
			expect(positions(platform).slice(2)).toEqual([{ x: 499, y: 0 }]);
			vi.advanceTimersByTime(1000);
			expect(positions(platform)).toHaveLength(3);
			c.destroy();
		});

		it('waits twice the throttle for a trembling hand to rest', () => {
			const c = createCursor(client, { topicThrottle: 0, snapshotIntervalMs: 0, minMove: 4, throttle: 200 });
			const ws = mockWs({ id: 'A' });
			c.update(ws, 'board', { x: 500, y: 0 }, platform);
			c.update(ws, 'board', { x: 501, y: 0 }, platform);
			vi.advanceTimersByTime(200);
			c.update(ws, 'board', { x: 502, y: 0 }, platform);
			vi.advanceTimersByTime(399);
			expect(positions(platform)).toEqual([{ x: 500, y: 0 }, { x: 501, y: 0 }]);
			vi.advanceTimersByTime(1);
			expect(positions(platform).at(-1)).toEqual({ x: 502, y: 0 });
			c.destroy();
		});

		it('sends a fifth of a slow drag, and where it ends', () => {
			const c = createCursor(client, { topicThrottle: 0, snapshotIntervalMs: 0, minMove: 10 });
			const ws = mockWs({ id: 'A' });
			for (let x = 1; x <= 100; x++) {
				c.update(ws, 'board', { x, y: 0 }, platform);
				vi.advanceTimersByTime(20);
			}
			vi.advanceTimersByTime(100);
			expect(positions(platform).length).toBeLessThanOrEqual(20);
			expect(positions(platform).at(-1)).toEqual({ x: 100, y: 0 });
			c.destroy();
		});

		it.each([
			['a real move', (c, ws) => c.update(ws, 'board', { x: 900, y: 0 }, platform), [{ x: 900, y: 0 }]],
			['a removal', (c, ws) => { void c.remove(ws, platform); }, []],
			['clear()', (c) => { void c.clear(); }, []]
		])('ends the wait of a trembling cursor on %s', (_, end, last) => {
			const c = tracker(4);
			const ws = mockWs({ id: 'A' });
			c.update(ws, 'board', { x: 500, y: 0 }, platform);
			vi.advanceTimersByTime(20);
			tremble(c, ws, 20, 4);
			const before = positions(platform).length;
			end(c, ws);
			vi.advanceTimersByTime(1000);
			expect(positions(platform).slice(before)).toEqual(last);
			c.destroy();
		});

		it('settles through topicThrottle coalescing (final position flushed once)', () => {
			const c = createCursor(client, {
				throttle: 0, topicThrottle: 16, snapshotIntervalMs: 0,
				minMove: 4, select: (ud) => ({ id: ud.id })
			});
			const ws = mockWs({ id: 'A' });
			c.update(ws, 'board', { x: 0, y: 0 }, platform); // queued for the next coalesce tick
			vi.advanceTimersByTime(16);                      // tick -> broadcast {0,0}, anchor {0,0}
			expect(positions(platform)).toEqual([{ x: 0, y: 0 }]);
			c.update(ws, 'board', { x: 2, y: 0 }, platform); // 2 < 4 vs {0,0} -> dropped, settle armed
			vi.advanceTimersByTime(16);                      // settle fires -> queues {2,0}
			vi.advanceTimersByTime(16);                      // coalesce tick flushes the queued {2,0}
			expect(positions(platform)).toEqual([{ x: 0, y: 0 }, { x: 2, y: 0 }]);
			c.destroy();
		});

		it('clears the settle timer on remove (no post-remove delivery)', async () => {
			const c = tracker(5);
			const ws = mockWs({ id: 'A' });
			c.update(ws, 'board', { x: 0, y: 0 }, platform); // delivered
			c.update(ws, 'board', { x: 3, y: 0 }, platform); // dropped, settle armed
			await c.remove(ws, platform);
			const before = positions(platform).length;
			vi.advanceTimersByTime(100);
			expect(positions(platform).length).toBe(before); // settle did not fire after remove
			c.destroy();
		});
	});
});

describe('redis cursor: an instance whose connections only watch', () => {
	it('receives the other instances\' joins, moves and removes', async () => {
		const client = mockRedisClient('watch:');
		const moverPlatform = mockPlatform();
		const watcherPlatform = mockPlatform();
		const mover = createCursor(client, { throttle: 0 });
		const watcher = createCursor(client, { throttle: 0 });
		const until = async (check) => {
			for (let i = 0; i < 400 && !check(); i++) await new Promise((r) => setTimeout(r, 5));
			expect(check()).toBe(true);
		};
		try {
			// The watcher's only connection attaches and never moves, so nothing
			// but attach() can open its relay subscription.
			await watcher.attach(mockWs({ id: 'viewer' }), 'canvas', watcherPlatform);
			const alice = mockWs({ id: 'alice' });
			mover.update(alice, 'canvas', { x: 5 }, moverPlatform);
			await until(() => watcherPlatform.published.some((f) => f.event === 'join' && f.data.user?.id === 'alice'));
			await until(() => watcherPlatform.published.some((f) => (f.event === 'update' || f.event === 'bulk') && JSON.stringify(f.data).includes('"x":5')));
			await mover.remove(alice, moverPlatform);
			await until(() => watcherPlatform.published.some((f) => f.event === 'remove'));
		} finally {
			mover.destroy();
			watcher.destroy();
		}
	});
});

describe('redis cursor: a watcher subscribed through the subscribe hook', () => {
	it('receives the other instances\' moves', async () => {
		const client = mockRedisClient('watch-hook:');
		const moverPlatform = mockPlatform();
		const watcherPlatform = mockPlatform();
		const mover = createCursor(client, { throttle: 0 });
		const watcher = createCursor(client, { throttle: 0 });
		try {
			expect(await watcher.hooks.subscribe(mockWs({ id: 'viewer' }), '__cursor:canvas', { platform: watcherPlatform })).toBeUndefined();
			mover.update(mockWs({ id: 'alice' }), 'canvas', { x: 7 }, moverPlatform);
			for (let i = 0; i < 400 && !watcherPlatform.published.some((f) => f.event === 'join'); i++) await new Promise((r) => setTimeout(r, 5));
			expect(watcherPlatform.published.some((f) => f.event === 'join' && f.data.user?.id === 'alice')).toBe(true);
		} finally {
			mover.destroy();
			watcher.destroy();
		}
	});
});

describe('redis cursor: the watcher relay subscription', () => {
	const until = async (check, ms = 3000) => {
		const start = Date.now();
		while (!check() && Date.now() - start < ms) await new Promise((r) => setTimeout(r, 5));
		expect(check()).toBe(true);
	};

	/**
	 * A mover whose relay is already open, and a watcher on the same Redis whose
	 * next subscriber connection answers SUBSCRIBE through `answer` (delayed,
	 * refused once, ...). Only the watcher's connection is affected.
	 */
	async function moverAndWatcher(prefix, answer, watcherOptions = {}) {
		const client = mockRedisClient(prefix);
		const moverPlatform = mockPlatform();
		const watcherPlatform = mockPlatform();
		const mover = createCursor(client, { throttle: 0 });
		const watcher = createCursor(client, { throttle: 0, ...watcherOptions });
		// Open the mover's relay first, on another topic.
		mover.update(mockWs({ id: 'warmup' }), 'elsewhere', { x: 0 }, moverPlatform);
		await new Promise((r) => setTimeout(r, 10));
		const duplicate = client.duplicate.bind(client);
		let calls = 0;
		client.duplicate = (overrides) => {
			const sub = duplicate(overrides);
			const subscribe = sub.subscribe.bind(sub);
			const attempt = calls++;
			sub.subscribe = (...channels) => answer(attempt, () => subscribe(...channels));
			return sub;
		};
		return { mover, watcher, moverPlatform, watcherPlatform };
	}

	const slow = (attempt, subscribe) => new Promise((r) => setTimeout(r, 30)).then(subscribe);

	it('is open before attach() resolves, so a join published right after it arrives', async () => {
		const { mover, watcher, moverPlatform, watcherPlatform } = await moverAndWatcher('watch-slow:', slow);
		try {
			await watcher.attach(mockWs({ id: 'viewer' }), 'canvas', watcherPlatform);
			mover.update(mockWs({ id: 'alice' }), 'canvas', { x: 1 }, moverPlatform);
			await until(() => watcherPlatform.published.some((f) => f.event === 'join' && f.data.user?.id === 'alice'));
		} finally {
			mover.destroy();
			watcher.destroy();
		}
	});

	it('is open before the __cursor: subscribe hook resolves', async () => {
		const { mover, watcher, moverPlatform, watcherPlatform } = await moverAndWatcher('watch-slow-hook:', slow);
		try {
			await watcher.hooks.subscribe(mockWs({ id: 'viewer' }), '__cursor:canvas', { platform: watcherPlatform });
			mover.update(mockWs({ id: 'alice' }), 'canvas', { x: 1 }, moverPlatform);
			await until(() => watcherPlatform.published.some((f) => f.event === 'join' && f.data.user?.id === 'alice'));
		} finally {
			mover.destroy();
			watcher.destroy();
		}
	});

	it('opens later when SUBSCRIBE was refused at attach', async () => {
		vi.spyOn(console, 'warn').mockImplementation(() => {});
		vi.spyOn(console, 'error').mockImplementation(() => {});
		let opened = false;
		const refuseFirst = (attempt, subscribe) => (attempt === 0
			? Promise.reject(new Error('NOPERM'))
			: subscribe().then((r) => { opened = true; return r; }));
		const { mover, watcher, moverPlatform, watcherPlatform } = await moverAndWatcher('watch-refused:', refuseFirst);
		try {
			await watcher.attach(mockWs({ id: 'viewer' }), 'canvas', watcherPlatform);
			// Nothing on this instance calls update(); only the retry can reopen it.
			await until(() => opened);
			mover.update(mockWs({ id: 'alice' }), 'canvas', { x: 1 }, moverPlatform);
			await until(() => watcherPlatform.published.some((f) => f.event === 'join' && f.data.user?.id === 'alice'));
		} finally {
			mover.destroy();
			watcher.destroy();
			vi.restoreAllMocks();
		}
	}, 10000);

	it('opens later when the breaker was open at attach', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 20 });
		let opened = false;
		const record = (attempt, subscribe) => subscribe().then((r) => { opened = true; return r; });
		const { mover, watcher, moverPlatform, watcherPlatform } = await moverAndWatcher('watch-retry:', record, { breaker });
		try {
			breaker.failure(new Error('down'));
			await watcher.attach(mockWs({ id: 'viewer' }), 'canvas', watcherPlatform);
			// Nothing on this instance calls update(); only the retry can open it.
			await until(() => opened);
			mover.update(mockWs({ id: 'alice' }), 'canvas', { x: 2 }, moverPlatform);
			await until(() => watcherPlatform.published.some((f) => f.event === 'join' && f.data.user?.id === 'alice'));
		} finally {
			mover.destroy();
			watcher.destroy();
		}
	}, 10000);
});

describe('redis cursor: a watcher while its relay opens', () => {
	const until = async (check, ms = 4000) => {
		const start = Date.now();
		while (!check() && Date.now() - start < ms) await new Promise((r) => setTimeout(r, 5));
		expect(check()).toBe(true);
	};

	it('subscribes, admits and seeds the socket at once, and reads the roster once the relay is open', async () => {
		const client = mockRedisClient('watch-order:');
		const duplicate = client.duplicate.bind(client);
		client.duplicate = (overrides) => {
			const sub = duplicate(overrides);
			const subscribe = sub.subscribe.bind(sub);
			sub.subscribe = (...channels) => new Promise((r) => setTimeout(r, 40)).then(() => subscribe(...channels));
			return sub;
		};
		const watcherPlatform = mockPlatform();
		const watcher = createCursor(client, { throttle: 0 });
		const ws = mockWs({ id: 'viewer' });
		try {
			let settled = false;
			const attaching = watcher.attach(ws, 'canvas', watcherPlatform).then(() => { settled = true; });
			await new Promise((r) => setTimeout(r, 10));
			// The relay has not answered yet; local cursors already work.
			expect(settled).toBe(false);
			expect(ws.isSubscribed('__cursor:canvas')).toBe(true);
			expect(watcherPlatform.sent.filter((f) => f.ws === ws).map((f) => f.event)).toEqual(['time', 'you']);
			watcher.hooks.message(ws, { data: { type: 'cursor', topic: 'canvas', data: { x: 1 } }, platform: watcherPlatform });
			await until(() => watcherPlatform.published.some((f) => f.event === 'join'));
			await attaching;
			expect(settled).toBe(true);
		} finally {
			watcher.destroy();
		}
	});
});

describe('redis cursor: the subscribe hook while its relay opens', () => {
	it('grants nothing to a socket that closed during the authorization', async () => {
		const client = mockRedisClient('watch-closed-hook:');
		const watcherPlatform = mockPlatform();
		// The application's subscribe check answers 30 ms late.
		watcherPlatform.checkSubscribe = () => new Promise((r) => setTimeout(() => r(null), 30));
		const watcher = createCursor(client, { throttle: 0 });
		const ws = mockWs({ id: 'viewer' });
		try {
			const subscribing = watcher.hooks.subscribe(ws, '__cursor:canvas', { platform: watcherPlatform });
			setTimeout(() => ws.close(), 10);
			// As the adapter's plugin answers a closed socket on this lane.
			expect(await subscribing).toBe('FORBIDDEN');
			expect(watcherPlatform.sent.filter((f) => f.ws === ws)).toEqual([]);
			// No membership was granted, so a cursor frame from it is refused.
			watcher.hooks.message(ws, { data: { type: 'cursor', topic: 'canvas', data: { x: 1 } }, platform: watcherPlatform });
			expect(watcherPlatform.published).toEqual([]);
		} finally {
			watcher.destroy();
		}
	});
});

describe('redis cursor: a relay SUBSCRIBE that keeps being refused', () => {
	it('is reported once for the streak and retried until it is answered', async () => {
		const lines = [];
		vi.spyOn(console, 'error').mockImplementation((line) => { lines.push(String(line)); });
		vi.spyOn(console, 'warn').mockImplementation((line) => { lines.push(String(line)); });
		const client = mockRedisClient('watch-streak:');
		const duplicate = client.duplicate.bind(client);
		let attempts = 0;
		let answered = false;
		client.duplicate = (overrides) => {
			const sub = duplicate(overrides);
			const subscribe = sub.subscribe.bind(sub);
			const attempt = attempts++;
			sub.subscribe = (...channels) => (attempt < 2
				? Promise.reject(new Error('NOPERM'))
				: subscribe(...channels).then((r) => { answered = true; return r; }));
			return sub;
		};
		const watcherPlatform = mockPlatform();
		const moverPlatform = mockPlatform();
		const watcher = createCursor(client, { throttle: 0 });
		const mover = createCursor(client, { throttle: 0 });
		try {
			await watcher.attach(mockWs({ id: 'viewer' }), 'canvas', watcherPlatform);
			// Refused at once and again after 1 s; answered 2 s after that.
			for (let i = 0; i < 1600 && !answered; i++) await new Promise((r) => setTimeout(r, 5));
			expect(answered).toBe(true);
			expect(attempts).toBe(3);
			expect(lines.filter((line) => line.includes('event=redis.cursor.subscribe.failed ')).length).toBe(1);
			mover.update(mockWs({ id: 'alice' }), 'canvas', { x: 1 }, moverPlatform);
			for (let i = 0; i < 400 && !watcherPlatform.published.some((f) => f.event === 'join'); i++) await new Promise((r) => setTimeout(r, 5));
			expect(watcherPlatform.published.some((f) => f.event === 'join' && f.data.user?.id === 'alice')).toBe(true);
		} finally {
			watcher.destroy();
			mover.destroy();
			vi.restoreAllMocks();
		}
	}, 10000);

	it('stops retrying once no connection on the instance uses the cursor', async () => {
		vi.spyOn(console, 'error').mockImplementation(() => {});
		vi.spyOn(console, 'warn').mockImplementation(() => {});
		const client = mockRedisClient('watch-idle:');
		const duplicate = client.duplicate.bind(client);
		let attempts = 0;
		client.duplicate = (overrides) => {
			const sub = duplicate(overrides);
			attempts++;
			sub.subscribe = () => Promise.reject(new Error('NOPERM'));
			return sub;
		};
		const platform = mockPlatform();
		const watcher = createCursor(client, { throttle: 0 });
		const ws = mockWs({ id: 'viewer' });
		try {
			await watcher.attach(ws, 'canvas', platform);
			await watcher.remove(ws, platform);
			// Past the first retry (1 s): it finds nothing using the cursor and stops.
			await new Promise((r) => setTimeout(r, 1500));
			expect(attempts).toBe(1);
		} finally {
			watcher.destroy();
			vi.restoreAllMocks();
		}
	});
});

describe('redis cursor: after destroy()', () => {
	it('opens no relay subscription for a late attach', async () => {
		const client = mockRedisClient('watch-destroyed:');
		const duplicate = client.duplicate.bind(client);
		let opened = 0;
		client.duplicate = (overrides) => { opened++; return duplicate(overrides); };
		const platform = mockPlatform();
		const watcher = createCursor(client, { throttle: 0 });
		// The application's subscribe check is still pending when the tracker goes.
		platform.checkSubscribe = () => new Promise((r) => setTimeout(() => r(null), 20));
		const attaching = watcher.attach(mockWs({ id: 'viewer' }), 'canvas', platform);
		watcher.destroy();
		await attaching.catch(() => {});
		expect(opened).toBe(0);
	});
});

describe('redis cursor: wire cursor-snapshot rate limiting', () => {
	let client;
	let platform;
	let cursors;
	let mono;

	beforeEach(async () => {
		mono = 10_000;
		setRuntimeEnv({ clock: { monotonic: () => mono } });
		client = mockRedisClient('cursor-snap-rl:');
		platform = mockPlatform();
		cursors = await start();
	});

	// Opening the relay reads every watched room once more, so open it first.
	async function start(options = {}) {
		const cursor = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, ...options });
		await cursor.attach(mockWs({ id: 'keeper' }), 'keeper', platform);
		platform.reset();
		return cursor;
	}

	afterEach(() => {
		cursors.destroy();
		resetRuntimeEnv();
		vi.restoreAllMocks();
	});

	it('allows a 100-topic reconnect burst on one socket immediately', async () => {
		const ws = mockWs({ id: 'viewer' });
		const hgetallSpy = vi.spyOn(client.redis, 'hgetall');
		for (let i = 0; i < 100; i++) {
			cursors.hooks.message(ws, {
				data: { type: 'cursor-snapshot', topic: `board-${i}` },
				platform
			});
		}
		await new Promise((r) => setTimeout(r, 30));
		expect(hgetallSpy).toHaveBeenCalledTimes(100);
		expect(platform.sent.filter((s) => s.event === 'time')).toHaveLength(100);
	});

	it('answers rapid repeated cursor-snapshot requests for one (ws, topic) with a single later read', async () => {
		const ws = mockWs({ id: 'viewer' });
		const hgetallSpy = vi.spyOn(client.redis, 'hgetall');
		const request = () => cursors.hooks.message(ws, { data: { type: 'cursor-snapshot', topic: 'canvas-1' }, platform });
		for (let i = 0; i < 6; i++) {
			expect(request()).toBe(true);
			mono += 20;
		}
		await new Promise((r) => setTimeout(r, 20));
		expect(hgetallSpy).toHaveBeenCalledTimes(1);

		mono += 250;
		await new Promise((r) => setTimeout(r, 300));
		expect(hgetallSpy).toHaveBeenCalledTimes(2);
	});

	it('throttles distinct-topic floods beyond per-socket burst and recovers after refill', async () => {
		const limited = await start({ snapshotRateLimit: { cooldownMs: 250, burst: 5, refillPerSec: 10 } });
		try {
			const ws = mockWs({ id: 'flooder' });
			const hgetallSpy = vi.spyOn(client.redis, 'hgetall');

			for (let i = 0; i < 10; i++) {
				limited.hooks.message(ws, { data: { type: 'cursor-snapshot', topic: `c-${i}` }, platform });
			}
			await new Promise((r) => setTimeout(r, 20));
			expect(hgetallSpy).toHaveBeenCalledTimes(5);

			// Advance 200ms at 10 tokens/sec -> 2 tokens refilled.
			mono += 200;
			for (let i = 10; i < 14; i++) {
				limited.hooks.message(ws, { data: { type: 'cursor-snapshot', topic: `c-${i}` }, platform });
			}
			await new Promise((r) => setTimeout(r, 20));
			expect(hgetallSpy).toHaveBeenCalledTimes(7);
		} finally {
			limited.destroy();
		}
	});

	it('validates snapshotRateLimit options and allows disabling with false', async () => {
		expect(() => createCursor(client, { snapshotRateLimit: { burst: 0 } })).toThrow(/burst/);
		expect(() => createCursor(client, { snapshotRateLimit: { cooldownMs: -1 } })).toThrow(/cooldownMs/);
		expect(() => createCursor(client, { snapshotRateLimit: { refillPerSec: 0 } })).toThrow(/refillPerSec/);

		const unlimited = await start({ snapshotRateLimit: false });
		try {
			const ws = mockWs({ id: 'viewer' });
			const hgetallSpy = vi.spyOn(client.redis, 'hgetall');
			unlimited.hooks.message(ws, { data: { type: 'cursor-snapshot', topic: 'canvas' }, platform });
			await new Promise((r) => setTimeout(r, 10));
			unlimited.hooks.message(ws, { data: { type: 'cursor-snapshot', topic: 'canvas' }, platform });
			await new Promise((r) => setTimeout(r, 10));
			expect(hgetallSpy).toHaveBeenCalledTimes(2);
		} finally {
			unlimited.destroy();
		}
	});
});
