import { refuseEraseCommand, snapshotRows, storageKey } from '../helpers/cursor-erasure.js';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { ERASE_FIELD, ERASE_SCRIPT, PREPARE_SNAPSHOT, SNAPSHOT_SCRIPT, erasureStateKey } from '../../src/redis/cursor/erase.js';
import { createCursor } from '../../src/redis/cursor.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { CLEANUP_SCRIPT } from '../../src/shared/scripts.js';
import { execMultiSlot, keySlot } from '../../src/shared/cluster.js';
import { MAX_REDIS_INFLIGHT_BATCHES } from '../../src/shared/caps.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';
import { installFakeRuntimeClock, releaseRuntimeClock } from '../helpers/runtime-clock.js';

const trackers = [], clients = [];
beforeEach(() => { vi.useFakeTimers(); installFakeRuntimeClock(); });
afterEach(async () => {
	for (const tracker of trackers.splice(0)) tracker.destroy();
	for (const client of clients.splice(0)) await client.quit();
	releaseRuntimeClock(); vi.useRealTimers();
});

describe('cursor erasure state keys', () => {
	it('erases a matched projection with an unpaired surrogate and preserves a newer activation', async () => {
		const client = mockRedisClient(); clients.push(client);
		const tracker = createCursor(client); trackers.push(tracker);
		const hash = client.key('cursor:{room}');
		const user = { id: 'alice', name: 'A\ud83d' };
		const snapshot = activation => JSON.stringify({ user, activation, data: { x: 1 }, ts: Date.now() });
		await client.redis.hset(hash, 'a', snapshot(1));
		expect(await tracker.purgeUser(null, user.id)).toBe(1);
		expect(await client.redis.hget(hash, 'a')).toBeNull();
		const write = activation => client.redis.eval(SNAPSHOT_SCRIPT, 1, hash, ERASE_FIELD, 60, 'a', snapshot(activation));
		expect(await write(1)).toBe(0);
		expect(await write(2)).toBe(1);
		expect(await client.redis.eval(CLEANUP_SCRIPT, 1, hash, 60000)).toBe(0);
		expect(JSON.parse(await client.redis.hget(hash, 'a')).activation).toBe(2);
	});

	it.each(['broken', 'probing'])('keeps erasure independent of a %s shared breaker', async state => {
		const client = mockRedisClient(); clients.push(client);
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 100 });
		const tracker = createCursor(client, { breaker }); trackers.push(tracker);
		const hash = client.key('cursor:{board}');
		const record = JSON.stringify({ user: 'mover', ts: Date.now() });
		await client.redis.hset(hash, 'abc', record);
		breaker.failure();
		if (state === 'probing') {
			await vi.advanceTimersByTimeAsync(100);
			breaker.guard();
		}
		const success = vi.spyOn(breaker, 'success');
		const failure = vi.spyOn(breaker, 'failure');
		const refused = refuseEraseCommand(client, 'HDEL');
		try {
			await expect(tracker.purgeUser(null, 'mover')).rejects.toMatchObject({ code: 'ERASURE_INCOMPLETE', removed: 0 });
			expect(await client.redis.hget(hash, 'abc')).toEqual(record);
			refused.mockRestore();
			expect(await tracker.purgeUser(null, 'mover')).toBe(1);
			expect(await client.redis.hget(hash, 'abc')).toBeNull();
			expect(success).not.toHaveBeenCalled();
			expect(failure).not.toHaveBeenCalled();
			expect(breaker.state).toBe(state);
			expect(() => breaker.guard()).toThrow();
		} finally { breaker.destroy(); }
	});

	it.each([
		'cursor:{room}',
		'prefix{fixed}:cursor:{room}',
		'prefix{unmatched:cursor:{room}'
	])('keeps the companion in the cursor slot for %s', key => {
		const state = erasureStateKey(key);
		expect(state).toBe(key + ':erase');
		expect(keySlot(state)).toBe(keySlot(key));
	});

	it.each(['cursor:room', 'prefix{}:cursor:{room}', 'prefix{unmatched'])('retains the one-key fence for %s', key => {
		expect(erasureStateKey(key)).toBeNull();
	});

	it('keeps a room older than the cursor TTL quiet until an erasure marks it', async () => {
		const client = mockRedisClient(); clients.push(client);
		const tracker = createCursor(client, { binary: false, ttlSeconds: 2, throttle: 0, topicThrottle: 0, snapshotIntervalMs: 100 });
		trackers.push(tracker);
		const platform = mockPlatform();
		const mover = mockWs({ id: 'mover' }), erased = mockWs({ id: 'erased' });
		await tracker.attach(mover, 'room', platform);
		await tracker.attach(erased, 'room', platform);
		const hash = client.key('cursor:{room}'), state = erasureStateKey(hash);
		const seen = [];
		for (let i = 0; i < 40; i++) {
			tracker.update(mover, 'room', { x: i }, platform);
			tracker.update(erased, 'room', { x: -i }, platform);
			await vi.advanceTimersByTimeAsync(200);
			if (i % 5 === 4) seen.push([await client.redis.exists(hash), await client.redis.get(state)]);
		}
		// Eight seconds of movement spans four 2-second TTLs.
		expect(seen).toEqual(Array.from({ length: 8 }, () => [1, '0']));
		expect(await tracker.purgeUser(null, 'erased')).toBe(1);
		expect(await client.redis.get(state)).toBe('1');
		tracker.update(mover, 'room', { x: 40 }, platform);
		await vi.advanceTimersByTimeAsync(200);
		expect(await client.redis.get(state)).toBe('1');
	});

	it.each([
		['reservation', 0], ['write', 0], ['reservation', 20], ['write', 20]
	])('rejects a first %s held past peer erasure and receipt expiry at interval %d', async (step, snapshotIntervalMs) => {
		const client = mockRedisClient(); clients.push(client);
		const options = { binary: false, throttle: 0, topicThrottle: 0, ttlSeconds: 1, snapshotIntervalMs };
		const writer = createCursor(client, options), peer = createCursor(client, options);
		trackers.push(writer, peer);
		const platform = mockPlatform(), mover = mockWs({ id: 'mover' });
		await writer.attach(mover, 'room', platform);
		await peer.attach(mockWs({ id: 'observer' }), 'room', mockPlatform());
		const evaluate = client.redis.eval.bind(client.redis), gate = Promise.withResolvers();
		let held = false;
		vi.spyOn(client.redis, 'eval').mockImplementation(async (script, ...args) => {
			if (!held && script === (step === 'reservation' ? PREPARE_SNAPSHOT : SNAPSHOT_SCRIPT)) {
				held = true;
				await gate.promise;
			}
			return evaluate(script, ...args);
		});
		writer.update(mover, 'room', { x: 1 }, platform);
		await vi.advanceTimersByTimeAsync(snapshotIntervalMs);
		expect(held).toBe(true);
		expect(await peer.purgeUser(null, 'mover')).toBe(1);
		await vi.advanceTimersByTimeAsync(3000);
		expect(await client.redis.exists(client.key('cursor:{room}'))).toBe(0);
		gate.resolve();
		await vi.advanceTimersByTimeAsync(1);
		expect(await peer.list('room')).toEqual([]);
	});

	it('uses the receipt lifetime chosen by the eraser for both cleanup and delayed renewals', async () => {
		const client = mockRedisClient(); clients.push(client);
		const cursor = createCursor(client, { ttlSeconds: 10 }); trackers.push(cursor);
		const { redis } = client;
		const hash = client.key('cursor:{room}'), state = erasureStateKey(hash), key = hash + ':abcdefghijklmnopqrstuv';
		const victim = JSON.stringify({ user: 'mover', activation: 1, data: { x: 1 } });
		await redis.eval(PREPARE_SNAPSHOT, 3, hash, state, key, 60);
		const renewal = () => redis.eval(SNAPSHOT_SCRIPT, 3, hash, state, key, ERASE_FIELD, 60, 'victim', victim);
		await renewal();
		expect(await cursor.purgeUser(null, 'mover')).toBe(1);
		await vi.advanceTimersByTimeAsync(2000);
		await redis.eval(CLEANUP_SCRIPT, 1, hash, 1000);
		expect(await redis.hget(hash, ERASE_FIELD + 'victim')).toBeTruthy();
		expect(await renewal()).toBe(0);
		const survivor = JSON.stringify({ user: 'other', activation: 2, data: { x: 2 } });
		await redis.eval(SNAPSHOT_SCRIPT, 1, hash, ERASE_FIELD, 60, 'other', survivor);
		await vi.advanceTimersByTimeAsync(8100);
		await redis.eval(CLEANUP_SCRIPT, 1, hash, 10000);
		expect(await redis.hget(hash, ERASE_FIELD + 'victim')).toBeNull();
		expect(await redis.hget(hash, 'other')).toBeTruthy();
		expect(await renewal()).toBe(0);
		expect(await redis.hget(hash, 'victim')).toBeNull();
	});

	it('never reselects an expired generation through a concurrent reservation', async () => {
		const client = mockRedisClient(); clients.push(client);
		const options = { binary: false, throttle: 0, topicThrottle: 0, ttlSeconds: 1, snapshotIntervalMs: 0 };
		const writer = createCursor(client, options), peer = createCursor(client, options);
		trackers.push(writer, peer);
		const platform = mockPlatform(), hash = client.key('cursor:{room}');
		const evaluate = client.redis.eval.bind(client.redis), gate = Promise.withResolvers();
		let count = 0;
		vi.spyOn(client.redis, 'eval').mockImplementation(async (script, ...args) => {
			if (script === PREPARE_SNAPSHOT && ++count === 2) await gate.promise;
			return evaluate(script, ...args);
		});
		writer.update(mockWs({ id: 'mover' }), 'room', { x: 1 }, platform);
		writer.update(mockWs({ id: 'other' }), 'room', { x: 2 }, platform);
		await vi.advanceTimersByTimeAsync(0);
		expect(count).toBe(2);
		const retired = await storageKey(client.redis, hash);
		const [[field, row]] = Object.entries(await client.redis.hgetall(retired));
		expect(await peer.purgeUser(null, 'mover')).toBe(1);
		await vi.advanceTimersByTimeAsync(2100);
		await client.redis.hset(retired, field, row);
		gate.resolve();
		await vi.advanceTimersByTimeAsync(1);
		expect(await storageKey(client.redis, hash)).not.toBe(retired);
		expect(await peer.list('room')).toEqual([]);
	});

	it('rejects a renewal after a later, shorter erasure expires in the retained room', async () => {
		const client = mockRedisClient(); clients.push(client);
		const first = createCursor(client, { ttlSeconds: 30 }), second = createCursor(client, { ttlSeconds: 1 });
		trackers.push(first, second);
		const { redis } = client;
		const hash = client.key('cursor:{room}'), state = erasureStateKey(hash), key = hash + ':abcdefghijklmnopqrstuv';
		const row = user => JSON.stringify({ user, activation: 1, data: { x: 1 } });
		await redis.eval(PREPARE_SNAPSHOT, 3, hash, state, key, 30);
		await redis.eval(SNAPSHOT_SCRIPT, 3, hash, state, key, ERASE_FIELD, 30, 'x', row('first'), 'y', row('second'));
		const held = redis.pipeline().eval(SNAPSHOT_SCRIPT, 3, hash, state, key, ERASE_FIELD, 30, 'y', row('second'));
		expect(await first.purgeUser(null, 'first')).toBe(1);
		await vi.advanceTimersByTimeAsync(1000);
		expect(await second.purgeUser(null, 'second')).toBe(1);
		await vi.advanceTimersByTimeAsync(11000);
		await redis.eval(CLEANUP_SCRIPT, 1, hash, 1000);
		expect(await redis.hget(hash, ERASE_FIELD + 'x')).toBeTruthy();
		expect(await redis.hget(hash, ERASE_FIELD + 'y')).toBeNull();
		expect(await held.exec()).toEqual([[null, 0]]);
		expect(await first.list('room')).toEqual([]);
	});

	it('ignores a pre-clear reservation after a new mover starts on the same topic', async () => {
		const client = mockRedisClient(); clients.push(client);
		const tracker = createCursor(client, { binary: false, throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
		trackers.push(tracker);
		const platform = mockPlatform(), hash = client.key('cursor:{room}');
		const evaluate = client.redis.eval.bind(client.redis);
		const old = Promise.withResolvers(), next = Promise.withResolvers();
		let count = 0;
		vi.spyOn(client.redis, 'eval').mockImplementation(async (script, ...args) => {
			const result = await evaluate(script, ...args);
			if (script === PREPARE_SNAPSHOT) await (count++ === 0 ? old : next).promise;
			return result;
		});
		tracker.update(mockWs({ id: 'old' }), 'room', { x: 1 }, platform);
		await vi.advanceTimersByTimeAsync(0);
		const retired = await storageKey(client.redis, hash);
		await tracker.clear();
		const read = vi.fn();
		tracker.list('room').then(read);
		await vi.advanceTimersByTimeAsync(0);
		const mover = mockWs({ id: 'new' });
		tracker.update(mover, 'room', { x: 2 }, platform);
		await vi.advanceTimersByTimeAsync(0);
		expect(await storageKey(client.redis, hash)).not.toBe(retired);
		old.resolve();
		await vi.advanceTimersByTimeAsync(0);
		next.resolve();
		await vi.advanceTimersByTimeAsync(0);
		tracker.update(mover, 'room', { x: 3 }, platform);
		await vi.advanceTimersByTimeAsync(0);
		expect(await client.redis.exists(retired)).toBe(0);
		expect((await tracker.list('room')).map(entry => entry.data)).toEqual([{ x: 3 }]);
		expect(read).toHaveBeenCalledWith([]);
	});

	it.each(['test:', 'test{}:'])('rejects a held receipt-checked write across clear under prefix %s', async prefix => {
		const client = mockRedisClient(prefix); clients.push(client);
		const tracker = createCursor(client, { binary: false, throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
		trackers.push(tracker);
		const hash = client.key('cursor:{room}'), platform = mockPlatform();
		await client.redis.hset(hash, 'prior', JSON.stringify({ user: 'prior', data: {}, ts: Date.now() }));
		const evaluate = client.redis.eval.bind(client.redis), gate = Promise.withResolvers();
		let held = false;
		vi.spyOn(client.redis, 'eval').mockImplementation(async (script, ...args) => {
			if (!held && script === SNAPSHOT_SCRIPT) {
				held = true;
				await gate.promise;
			}
			return evaluate(script, ...args);
		});
		tracker.update(mockWs({ id: 'mover' }), 'room', { x: 1 }, platform);
		await vi.advanceTimersByTimeAsync(0);
		expect(held).toBe(true);
		await tracker.clear();
		tracker.update(mockWs({ id: 'other' }), 'room', { x: 2 }, platform);
		await vi.advanceTimersByTimeAsync(0);
		gate.resolve();
		await vi.advanceTimersByTimeAsync(0);
		expect((await tracker.list('room')).map(entry => entry.data)).toEqual([{ x: 2 }]);
	});

	it('never reuses a retired generation after the room and retirement marker expire', async () => {
		const client = mockRedisClient(); clients.push(client);
		const make = () => {
			const tracker = createCursor(client, { binary: false, ttlSeconds: 1, throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			trackers.push(tracker);
			return tracker;
		};
		const origin = make(), peer = make(), platform = mockPlatform();
		const hash = client.key('cursor:{room}');
		origin.update(mockWs({ id: 'mover' }), 'room', { x: 1 }, platform);
		await vi.advanceTimersByTimeAsync(0);
		const retired = await storageKey(client.redis, hash);
		const [[field, row]] = Object.entries(await client.redis.hgetall(retired));
		const delayed = client.redis.pipeline().hset(retired, field, row).expire(retired, 1);
		expect(await peer.purgeUser(null, 'mover')).toBe(1);
		await vi.advanceTimersByTimeAsync(2100);
		expect(await client.redis.exists(retired)).toBe(0);
		const next = make();
		next.update(mockWs({ id: 'other' }), 'room', { x: 2 }, platform);
		await vi.advanceTimersByTimeAsync(0);
		const current = await storageKey(client.redis, hash);
		expect(current).not.toBe(retired);
		expect(current).not.toBe(hash);
		// Once the marker expires Redis accepts the delayed HSET, but the
		// retired key is permanently outside the active room.
		expect((await delayed.exec())[0][1]).toBe(1);
		expect(await client.redis.hget(current, field)).toBeNull();
		expect((await peer.list('room')).map(entry => entry.data)).toEqual([{ x: 2 }]);
		expect(await peer.purgeUser(null, 'mover')).toBe(0);
		expect(await client.redis.pttl(retired)).toBeGreaterThan(0);
		await vi.advanceTimersByTimeAsync(1001);
		expect(await client.redis.exists(retired)).toBe(0);
	});
});

describe('cursor erasure notifications', () => {
	it.each(['local', 'peer', 'deferred', 'peer-deferred'])('notifies local and remote observers once when erasing a %s mover', async origin => {
		const client = mockRedisClient(); clients.push(client);
		const make = () => { const t = createCursor(client, { binary: false, throttle: 0, topicThrottle: 16, maxMovers: 1, snapshotIntervalMs: 0 }); trackers.push(t); return t; };
		const a = make(), b = make();
		const p = mockPlatform(), q = mockPlatform();
		await a.attach(mockWs({ id: 'observer-a' }), 'room', p);
		await b.attach(mockWs({ id: 'observer-b' }), 'room', q);
		const victim = mockWs({ id: 'erased' });
		const source = origin.startsWith('peer') ? b : a, output = origin.startsWith('peer') ? q : p;
		await source.attach(victim, 'room', output);
		if (origin.endsWith('deferred')) {
			const other = mockWs({ id: 'other' }); await source.attach(other, 'room', output);
			source.update(other, 'room', { x: 0 }, output);
		}
		source.update(victim, 'room', { x: 10 }, output);
		await vi.advanceTimersByTimeAsync(0);
		const key = output.sent.find(frame => frame.ws === victim && frame.event === 'you').data.key;
		p.reset(); q.reset();
		expect(await a.purgeUser(null, 'erased')).toBe(1);
		await vi.advanceTimersByTimeAsync(1);
		for (const platform of [p, q]) expect(platform.published.filter(frame => frame.event === 'remove' && frame.data.key === key)).toHaveLength(1);
		await vi.advanceTimersByTimeAsync(32);
		for (const platform of [p, q]) expect(platform.published.some(frame => frame.event === 'update' && frame.data.key === key)).toBe(false);
	});

	it('retries a refused removal publication from a new worker after the cursor row is gone', async () => {
		const client = mockRedisClient(); clients.push(client);
		const make = () => {
			const tracker = createCursor(client, { binary: false, throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
			trackers.push(tracker);
			return tracker;
		};
		const origin = make(), peer = make();
		const p = mockPlatform(), q = mockPlatform();
		await peer.attach(mockWs({ id: 'observer' }), 'room', q);
		const victim = mockWs({ id: 'erased' });
		await origin.attach(victim, 'room', p);
		origin.update(victim, 'room', { x: 10 }, p);
		await vi.advanceTimersByTimeAsync(0);
		const key = p.sent.find(frame => frame.ws === victim && frame.event === 'you').data.key;
		const bus = refuseEraseCommand(client, 'PUBLISH');
		p.reset(); q.reset();
		await expect(origin.purgeUser(null, 'erased')).rejects.toMatchObject({ code: 'ERASURE_INCOMPLETE', removed: 0 });
		expect(await client.redis.hget(client.key('cursor:{room}'), key)).toBeNull();
		expect(await origin.list('room')).toEqual([]);
		await vi.advanceTimersByTimeAsync(1);
		expect(q.published.filter(frame => frame.event === 'remove')).toEqual([]);
		bus.mockRestore();
		const retry = make();
		expect(await retry.purgeUser(null, 'other')).toBe(0);
		expect(await retry.purgeUser('other-tenant', 'erased')).toBe(0);
		const results = await Promise.all([retry.purgeUser(null, 'erased'), make().purgeUser(null, 'erased')]);
		expect(results.sort()).toEqual([0, 1]);
		await vi.advanceTimersByTimeAsync(1);
		for (const platform of [p, q]) {
			expect(platform.published.filter(frame => frame.event === 'remove' && frame.data.key === key)).toHaveLength(1);
		}
		expect(await retry.purgeUser(null, 'erased')).toBe(0);
	});

	it.each(['origin', 'peer'])('erases a fresh move before its snapshot from the %s worker', async who => {
		const client = mockRedisClient(); clients.push(client);
		const make = () => {
			const tracker = createCursor(client, { binary: false, throttle: 0, topicThrottle: 16, snapshotIntervalMs: 1000 });
			trackers.push(tracker);
			return tracker;
		};
		const origin = make(), peer = make(), p = mockPlatform(), q = mockPlatform();
		const ws = mockWs({ id: 'mover' });
		await origin.attach(ws, 'room', p);
		await peer.attach(mockWs({ id: 'observer' }), 'room', q);
		const eraser = who === 'origin' ? origin : peer;
		for (const x of [1, 2]) {
			origin.update(ws, 'room', { x }, p);
			await vi.advanceTimersByTimeAsync(0);
			const key = p.sent.find(frame => frame.event === 'you').data.key;
			expect(await client.redis.hget(client.key('cursor:{room}'), key)).toBeNull();
			expect(await eraser.purgeUser(null, 'mover')).toBe(1);
			await vi.advanceTimersByTimeAsync(1);
			for (const platform of [p, q]) {
				expect(platform.published.filter(frame => frame.event === 'remove' && frame.data.key === key)).toHaveLength(1);
				platform.reset();
			}
		}
		await vi.advanceTimersByTimeAsync(1001);
		expect(await origin.list('room')).toEqual([]);
		expect(await eraser.purgeUser(null, 'mover')).toBe(0);
	});

	it('withdraws a queued snapshot for an erased cursor and still writes the other cursors', async () => {
		const client = mockRedisClient(); clients.push(client);
		const tracker = createCursor(client, { binary: false, throttle: 0, topicThrottle: 0, snapshotIntervalMs: 100 });
		trackers.push(tracker);
		const platform = mockPlatform();
		const mover = mockWs({ id: 'mover' }), other = mockWs({ id: 'other' });
		await tracker.attach(mover, 'room', platform);
		await tracker.attach(other, 'room', platform);
		const { redis } = client;
		const occupied = Promise.withResolvers();
		const get = redis.get.bind(redis);
		const waiting = vi.spyOn(redis, 'get').mockImplementation(async key => {
			if (key === 'busy') await occupied.promise;
			return get(key);
		});
		const pipelineWork = Array.from({ length: MAX_REDIS_INFLIGHT_BATCHES }, () => execMultiSlot(redis, [['get', 'busy']]));
		try {
			tracker.update(mover, 'room', { x: 1 }, platform);
			tracker.update(other, 'room', { x: 2 }, platform);
			await vi.advanceTimersByTimeAsync(100);
			const hash = client.key('cursor:{room}');
			const moverKey = platform.sent.find(frame => frame.ws === mover && frame.event === 'you').data.key;
			expect(await redis.hgetall(hash)).toEqual({});
			expect(await tracker.purgeUser(null, 'mover')).toBe(1);
			occupied.resolve();
			await Promise.all(pipelineWork);
			await vi.advanceTimersByTimeAsync(10);
			expect(await redis.hget(hash, moverKey)).toBeNull();
			expect(await tracker.list('room')).toEqual([expect.objectContaining({ user: { id: 'other' }, data: { x: 2 } })]);
		} finally {
			occupied.resolve();
			await Promise.all(pipelineWork);
			waiting.mockRestore();
		}
	});

	it('keeps a replacement occupant when a delayed receipt is retried', async () => {
		const client = mockRedisClient(); clients.push(client);
		const tracker = createCursor(client, { binary: false }); trackers.push(tracker);
		const room = client.key('cursor:{odd}room}');
		await client.redis.hset(room, 'same-field', JSON.stringify({ user: 'before', ts: Date.now(), data: { x: 1 } }));
		const refused = refuseEraseCommand(client, 'PUBLISH');
		await expect(tracker.purgeUser(null, 'before')).rejects.toMatchObject({ code: 'ERASURE_INCOMPLETE', removed: 0 });
		refused.mockRestore();
		const replacement = JSON.stringify({ user: 'after', ts: Date.now(), data: { x: 2 } });
		await client.redis.hset(room, 'same-field', replacement);
		expect(await tracker.purgeUser(null, 'before')).toBe(0);
		expect(await client.redis.hget(room, 'same-field')).toBe(replacement);
	});

	it('erases an independently observed same-user replacement while retiring an interrupted receipt', async () => {
		const client = mockRedisClient(); clients.push(client);
		const tracker = createCursor(client, { binary: false }); trackers.push(tracker);
		const room = client.key('cursor:{room}');
		const value = activation => JSON.stringify({ user: 'mover', activation, data: { x: activation }, ts: Date.now() });
		await client.redis.hset(room, 'same-field', value(1));
		const refused = refuseEraseCommand(client, 'PUBLISH');
		await expect(tracker.purgeUser(null, 'mover')).rejects.toMatchObject({ code: 'ERASURE_INCOMPLETE' });
		refused.mockRestore();
		await client.redis.hset(room, 'same-field', value(2));
		expect(await tracker.purgeUser(null, 'mover')).toBe(1);
		expect(await client.redis.hget(room, 'same-field')).toBeNull();
		expect(await tracker.purgeUser(null, 'mover')).toBe(0);
	});

	it.each([false, true])('erases the selected peer JOIN when its snapshot arrives after discovery (old receipt retired: %s)', async retired => {
		const client = mockRedisClient(); clients.push(client);
		const make = () => {
			const tracker = createCursor(client, { binary: false, throttle: 0, topicThrottle: 0, snapshotIntervalMs: 1000 });
			trackers.push(tracker);
			return tracker;
		};
		const origin = make(), peer = make(), p = mockPlatform(), q = mockPlatform(), ws = mockWs({ id: 'mover' });
		await origin.attach(ws, 'room', p);
		await peer.attach(mockWs({ id: 'observer' }), 'room', q);
		origin.update(ws, 'room', { x: 1 }, p);
		await vi.advanceTimersByTimeAsync(1);
		const room = client.key('cursor:{room}'), field = p.sent.find(frame => frame.event === 'you').data.key;
		expect(await peer.purgeUser(null, 'mover')).toBe(1);
		await vi.advanceTimersByTimeAsync(1);
		const marker = ERASE_FIELD + field, receipt = JSON.parse(await client.redis.hget(room, marker));
		await client.redis.hset(room, marker, JSON.stringify({ ...receipt, state: 'deleted' }));
		p.reset(); q.reset();
		origin.update(ws, 'room', { x: 2 }, p);
		await vi.advanceTimersByTimeAsync(1);
		expect(q.published.some(frame => frame.event === 'join' && frame.data.key === field)).toBe(true);
		expect(await client.redis.hget(room, field)).toBeNull();
		const evaluate = client.redis.eval.bind(client.redis);
		let beforeEval, resume;
		const paused = new Promise(resolve => { beforeEval = resolve; });
		const gate = new Promise(resolve => { resume = resolve; });
		vi.spyOn(client.redis, 'eval').mockImplementation(async (script, ...args) => {
			if (script.includes('-- CURSOR_ERASE_V1')) { beforeEval(); await gate; }
			return evaluate(script, ...args);
		});
		const purge = peer.purgeUser(null, 'mover');
		await paused;
		await vi.advanceTimersByTimeAsync(1001);
		expect(JSON.parse(await client.redis.hget(room, field))).toMatchObject({ activation: 2, data: { x: 2 } });
		if (retired) await client.redis.hdel(room, marker);
		resume();
		expect(await purge).toBe(1);
		await vi.advanceTimersByTimeAsync(2);
		expect(await client.redis.hget(room, field)).toBeNull();
		for (const platform of [p, q]) expect(platform.published.filter(frame => frame.event === 'remove' && frame.data.key === field)).toHaveLength(1);
		expect(await peer.purgeUser(null, 'mover')).toBe(0);
	});

	it.each([['scan', 0], ['scan', 1000], ['eval', 0], ['eval', 1000]])(
		'preserves a rejoin during the earlier purge %s at snapshot interval %i', async (step, snapshotIntervalMs) => {
		const client = mockRedisClient(); clients.push(client);
		const make = () => {
			const tracker = createCursor(client, { binary: false, throttle: 0, topicThrottle: 0, snapshotIntervalMs });
			trackers.push(tracker);
			return tracker;
		};
		const origin = make(), peer = make();
		const p = mockPlatform(), q = mockPlatform(), ws = mockWs({ id: 'mover' });
		await origin.attach(ws, 'room', p);
		await peer.attach(mockWs({ id: 'observer' }), 'room', q);
		origin.update(ws, 'room', { x: 1 }, p);
		await vi.advanceTimersByTimeAsync(1);
		const key = p.sent.find(frame => frame.event === 'you').data.key;
		const room = client.key('cursor:{room}');
		let release, entered;
		const gate = new Promise(resolve => { release = resolve; });
		const scanning = new Promise(resolve => { entered = resolve; });
		if (step === 'scan') {
			const scan = client.redis.scan.bind(client.redis);
			vi.spyOn(client.redis, 'scan').mockImplementationOnce(async (...args) => { entered(); await gate; return scan(...args); });
		} else {
			const evaluate = client.redis.eval.bind(client.redis);
			let paused = false;
			vi.spyOn(client.redis, 'eval').mockImplementation(async (script, ...args) => {
				if (!paused && script.includes('-- CURSOR_ERASE_V1')) { paused = true; entered(); await gate; }
				return evaluate(script, ...args);
			});
		}
		const purgeA = origin.purgeUser(null, 'mover');
		await scanning;
		p.reset(); q.reset();
		origin.update(ws, 'room', { x: 2 }, p);
		await vi.advanceTimersByTimeAsync(1);
		for (const platform of [p, q]) expect(platform.published.some(frame => frame.event === 'join' && frame.data.key === key)).toBe(true);
		release();
		// If B already reached Redis, the old erase did not delete it. If B
		// is still buffered, A can commit its removal without withdrawing B.
		expect(await purgeA).toBe(snapshotIntervalMs ? 1 : 0);
		await vi.advanceTimersByTimeAsync(snapshotIntervalMs + 2);
		for (const platform of [p, q]) expect(platform.published.filter(frame => frame.event === 'remove' && frame.data.key === key)).toHaveLength(0);
		expect(JSON.parse(await client.redis.hget(room, key))).toMatchObject({ data: { x: 2 }, activation: 2 });
		expect(await origin.list('room')).toContainEqual(expect.objectContaining({ key, data: { x: 2 } }));
		expect(await peer.list('room')).toContainEqual(expect.objectContaining({ key, data: { x: 2 } }));
		expect(await origin.purgeUser(null, 'mover')).toBe(1);
		await vi.advanceTimersByTimeAsync(2);
		for (const platform of [p, q]) expect(platform.published.filter(frame => frame.event === 'remove' && frame.data.key === key)).toHaveLength(1);
	});

	it('finishes known local work and reports an incomplete scan', async () => {
		const client = mockRedisClient(); clients.push(client);
		const tracker = createCursor(client, { binary: false, throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
		trackers.push(tracker);
		const platform = mockPlatform(), ws = mockWs({ id: 'mover' });
		await tracker.attach(ws, 'room', platform);
		tracker.update(ws, 'room', { x: 3 }, platform);
		await vi.advanceTimersByTimeAsync(0);
		const failed = vi.spyOn(client.redis, 'scan').mockRejectedValue(new Error('scan unavailable'));
		await expect(tracker.purgeUser(null, 'mover')).rejects.toMatchObject({ code: 'ERASURE_INCOMPLETE', removed: 1 });
		failed.mockRestore();
		expect(await tracker.purgeUser(null, 'mover')).toBe(0);
		expect(await tracker.list('room')).toEqual([]);
	});

	it('does not announce a durable erasure that Redis refused', async () => {
		const client = mockRedisClient(); clients.push(client);
		const t = createCursor(client, { binary: false, throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 }); trackers.push(t);
		const p = mockPlatform(), victim = mockWs({ id: 'erased' });
		await t.attach(victim, 'room', p); t.update(victim, 'room', { x: 10 }, p); await vi.advanceTimersByTimeAsync(0); p.reset();
		refuseEraseCommand(client, 'HDEL');
		await expect(t.purgeUser(null, 'erased')).rejects.toMatchObject({ code: 'ERASURE_INCOMPLETE', removed: 0 });
		await vi.advanceTimersByTimeAsync(1);
		expect(p.published.filter(frame => frame.event === 'remove')).toHaveLength(0);
	});

	it('fails closed when a retry sees a replacement incomplete receipt for the same subject', async () => {
		const client = mockRedisClient(); clients.push(client);
		const tracker = createCursor(client, { binary: false }); trackers.push(tracker);
		const room = client.key('cursor:{room}');
		const marker = ERASE_FIELD + 'same-field';
		const value = activation => JSON.stringify({ user: 'mover', activation, data: { x: activation }, ts: Date.now() });
		await client.redis.hset(room, 'same-field', value(1));
		const refused = refuseEraseCommand(client, 'PUBLISH');
		await expect(tracker.purgeUser(null, 'mover')).rejects.toMatchObject({ code: 'ERASURE_INCOMPLETE' });
		refused.mockRestore();
		const oldReceipt = JSON.parse(await client.redis.hget(room, marker));
		await client.redis.hset(room, 'same-field', value(2));
		const evaluate = client.redis.eval.bind(client.redis);
		let injected = false;
		const spy = vi.spyOn(client.redis, 'eval').mockImplementation(async (script, ...args) => {
			if (!injected && script.includes('-- CURSOR_ERASE_V1')) {
				injected = true;
				await client.redis.hset(room, marker, JSON.stringify({ ...oldReceipt, activation: '2', nonce: 'worker-3', state: 'prepared' }));
			}
			return evaluate(script, ...args);
		});
		try {
			await expect(tracker.purgeUser(null, 'mover')).rejects.toMatchObject({ code: 'ERASURE_INCOMPLETE', removed: 0 });
			expect(await client.redis.hget(room, 'same-field')).toBe(value(2));
		} finally { spy.mockRestore(); }
		expect(await tracker.purgeUser(null, 'mover')).toBe(1);
		expect(await client.redis.hget(room, 'same-field')).toBeNull();
	});

	it('clears a stale prepared receipt when a retry observes a newer activation', async () => {
		const client = mockRedisClient(); clients.push(client);
		const tracker = createCursor(client, { binary: false }); trackers.push(tracker);
		const room = client.key('cursor:{room}');
		const marker = ERASE_FIELD + 'same-field';
		const value = (user, activation) => JSON.stringify({ user, activation, data: { x: activation }, ts: Date.now() });
		await client.redis.hset(room, 'same-field', value('mover', 1));
		const refused = refuseEraseCommand(client, 'HDEL');
		await expect(tracker.purgeUser(null, 'mover')).rejects.toMatchObject({ code: 'ERASURE_INCOMPLETE' });
		refused.mockRestore();
		const prior = JSON.parse(await client.redis.hget(room, marker));
		expect(prior.state).toBe('prepared');
		// Field is replaced by a newer activation for the same user; retrying the old receipt retires it.
		await client.redis.hset(room, 'same-field', value('mover', 2));
		const erase = (expected, activation) => client.redis.eval(ERASE_SCRIPT, 1, room, 'same-field', marker,
			prior.subject, expected, JSON.stringify(prior), '"mover"', '0', 60, client.key('cursor:events'),
			JSON.stringify({ payload: { key: 'same-field' } }), 'retry-nonce', activation);
		expect(await erase(value('mover', 2), '1')).toBe(0);
		expect(await client.redis.hget(room, marker)).toBeNull();
		// A later purge is not blocked by the retired prepared receipt.
		expect(await tracker.purgeUser(null, 'mover')).toBe(1);
		expect(await client.redis.hget(room, 'same-field')).toBeNull();
	});

	it('does not delete a live newer-activation incomplete receipt when an older purge resumes', async () => {
		const client = mockRedisClient(); clients.push(client);
		const origin = createCursor(client, { binary: false, throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 }); trackers.push(origin);
		const workerB = createCursor(client, { binary: false, throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 }); trackers.push(workerB);
		const platform = mockPlatform();
		const ws = mockWs({ id: 'mover' });
		await origin.attach(ws, 'room', platform);
		origin.update(ws, 'room', { x: 1 }, platform);
		await vi.advanceTimersByTimeAsync(0);
		const room = client.key('cursor:{room}');
		const field = Object.keys(await snapshotRows(client.redis, room)).find(k => !k.startsWith(ERASE_FIELD));
		const marker = ERASE_FIELD + field;

		const scanGate = Promise.withResolvers();
		const scanStarted = Promise.withResolvers();
		const realScan = client.redis.scan.bind(client.redis);
		let held = false;
		const scanSpy = vi.spyOn(client.redis, 'scan').mockImplementation(async (...args) => {
			if (!held) {
				held = true;
				scanStarted.resolve();
				await scanGate.promise;
			}
			return realScan(...args);
		});
		const workerAPurge = origin.purgeUser(null, 'mover');
		await scanStarted.promise;
		scanSpy.mockRestore();

		// Mover advances to activation 2 and worker B leaves an incomplete prepared receipt for it.
		origin.update(ws, 'room', { x: 2 }, platform);
		await vi.advanceTimersByTimeAsync(0);
		const value2 = await client.redis.hget(await storageKey(client.redis, room), field);
		const refused = refuseEraseCommand(client, 'HDEL');
		await expect(workerB.purgeUser(null, 'mover')).rejects.toMatchObject({ code: 'ERASURE_INCOMPLETE' });
		refused.mockRestore();
		const receipt2 = await client.redis.hget(room, marker);
		expect(JSON.parse(receipt2)).toMatchObject({ state: 'prepared', activation: '2' });

		// Worker A resumes with its activation 1 selection and must fail closed without touching receipt2.
		scanGate.resolve();
		await expect(workerAPurge).rejects.toMatchObject({ code: 'ERASURE_INCOMPLETE', removed: 0 });
		expect(await client.redis.hget(room, field)).toBe(value2);
		expect(await client.redis.hget(room, marker)).toBe(receipt2);

		// Direct ERASE_SCRIPT call with receipt.activation > activation also fails closed.
		const parsedReceipt2 = JSON.parse(receipt2);
		expect(await client.redis.eval(ERASE_SCRIPT, 1, room, field, marker,
			parsedReceipt2.subject, '', receipt2, '"mover"', '1', 60,
			client.key('cursor:events'), JSON.stringify({ payload: { key: field } }), 'retry-old', '1')).toBe(-1);
		expect(await client.redis.hget(room, marker)).toBe(receipt2);
	});
});

describe('cursor erasure of a numeric user', () => {
	const users = { bare: 42, id: { id: 42 }, userId: { userId: 42 }, longer: 420, text: '420', yes: true, none: { id: null } };
	const snapshot = user => JSON.stringify({ user, data: { x: 1 }, activation: 1, ts: Date.now() });

	it('matches the text of a stored number and nothing else', async () => {
		const client = mockRedisClient(); clients.push(client);
		const tracker = createCursor(client); trackers.push(tracker);
		const hash = client.key('cursor:{room}');
		for (const [field, user] of Object.entries(users)) await client.redis.hset(hash, field, snapshot(user));
		for (const other of ['4', '042', '42.0', 'true', 'null']) expect(await tracker.purgeUser(null, other)).toBe(0);
		expect(await tracker.purgeUser(null, '42')).toBe(3);
		expect((await tracker.list('room')).map(entry => entry.user)).toEqual([420, '420', true, { id: null }]);
	});

	it('matches a snapshot that the scan did not see', async () => {
		const client = mockRedisClient(); clients.push(client);
		const hash = client.key('cursor:{room}');
		const erase = (field, userId) => client.redis.eval(ERASE_SCRIPT, 1, hash, field, ERASE_FIELD + field, 'subject', '', '',
			JSON.stringify(userId), '1', 60, client.key('cursor:events'), '{}', field, '1');
		for (const [field, user] of Object.entries({ ...users, big: 1e21, small: -1.5e-7 })) await client.redis.hset(hash, field, snapshot(user));
		for (const [field, userId] of [['longer', '42'], ['text', '42'], ['yes', 'true'], ['none', 'null']]) expect(await erase(field, userId)).toBe(0);
		for (const [field, userId] of [['bare', '42'], ['id', '42'], ['userId', '42'], ['big', '1e+21'], ['small', '-1.5e-7']]) {
			expect(await erase(field, userId)).toEqual([1, '1']);
		}
	});
});
