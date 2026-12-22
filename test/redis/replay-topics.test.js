import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs, subscribedWs } from '../helpers/mock-ws.js';
import { countRedisIO } from '../helpers/redis-io-counter.js';
import { createReplay } from '../../src/redis/replay.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { setOperationalEventSink } from '../../src/shared/diagnostic.js';
import { EXTENSIONS_ERROR_IDS, extensionsErrorDefinition } from '../../src/error-registry.js';
import { createMetrics } from '../../src/prometheus/index.js';

const FIRST_REPORTS = Symbol.for('svelte-adapter-uws-extensions.first-reports.v1');

const BACKENDS = [
	{ name: 'sorted-set', options: {}, buf: 'buf' },
	{ name: 'stream', options: { storage: 'stream' }, buf: 'streambuf' }
];

let clock;
beforeEach(() => {
	clock = 1_700_000_000_000;
	setRuntimeEnv({ clock: { now: () => clock, wallEpoch: () => clock, monotonic: () => clock } });
});
afterEach(() => {
	resetRuntimeEnv();
});

for (const backend of BACKENDS) {
	describe(`redis replay maxTopics and generations (${backend.name})`, () => {
		let client;
		let platform;

		beforeEach(() => {
			client = mockRedisClient('t:');
			platform = mockPlatform();
		});

		const create = (options = {}) => createReplay(client, { ...backend.options, ...options });
		const key = (kind, topic) => client.key('replay:' + kind + ':{' + topic + '}');
		const registryKey = () => client.key('replay:topics:{replay-topics}');
		async function publishAt(replay, ms, topic, n = 1) {
			clock = ms;
			for (let i = 0; i < n; i++) await replay.publish(platform, topic, 'msg', { i });
			// Let the in-memory scan and its eviction finish before inspecting the registry.
			await new Promise(resolve => setImmediate(resolve));
		}

		it('keeps the first append ahead of the second while eviction waits', async () => {
			const replay = create({ maxTopics: 1 });
			await publishAt(replay, 1000, 'old');
			const seen = Promise.withResolvers(), release = Promise.withResolvers();
			const evaluate = client.redis.eval.bind(client.redis);
			let held = false;
			client.redis.eval = async (script, ...args) => {
				const result = await evaluate(script, ...args);
				if (!held && script.includes('REPLAY_TOPIC_RESERVE')) {
					held = true;
					seen.resolve();
					await release.promise;
				}
				return result;
			};
			clock = 2000;
			const first = replay.publish(platform, 'new', 'msg', 1);
			await seen.promise;
			try {
				await replay.publish(platform, 'new', 'msg', 2);
				expect(platform.published.filter(f => f.topic === 'new').map(f => f.data)).toEqual([1, 2]);
			} finally { release.resolve(); await first; }
			expect((await replay.since('new', 0)).map(row => row.data)).toEqual([1, 2]);
			expect(await replay.seq('old')).toBe(0);
		});

		it('writes through a burst on a fresh topic without a second trip for its first events', async () => {
			const replay = create();
			const evaluate = client.redis.eval.bind(client.redis);
			vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
			try {
				client.redis.eval = async (...args) => {
					await new Promise(resolve => setTimeout(resolve, 10));
					const result = await evaluate(...args);
					await new Promise(resolve => setTimeout(resolve, 10));
					return result;
				};
				const writes = [];
				const values = Array.from({ length: 12 }, (_, i) => i);
				for (const i of values) {
					writes.push(replay.publish(platform, 'burst', 'msg', i));
					await vi.advanceTimersByTimeAsync(10);
				}
				await vi.runAllTimersAsync();
				await Promise.all(writes);
				client.redis.eval = evaluate;
				expect((await replay.since('burst', 0)).map(row => row.data)).toEqual(values);
				expect(platform.published.map(f => f.data)).toEqual(values);
			} finally { vi.useRealTimers(); }
		});

		it('completes appends during the initial scan and evicts after the scan', async () => {
			const reader = client.redis.duplicate();
			client.redis.duplicate = () => reader;
			const scan = reader.scan.bind(reader);
			const held = Promise.withResolvers(), started = Promise.withResolvers();
			reader.scan = async (...args) => { started.resolve(); await held.promise; return scan(...args); };
			const store = create({ maxTopics: 1 });
			vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
			try {
				const first = store.publish(platform, 'first', 'msg', 1);
				await started.promise;
				const next = store.publish(platform, 'second', 'msg', 2);
				await vi.advanceTimersByTimeAsync(1);
				expect(platform.published.map(f => f.data)).toEqual([1, 2]);
				await Promise.all([first, next]);
				await vi.advanceTimersByTimeAsync(2100);
				await store.publish(platform, 'second', 'msg', 3);
				expect(platform.published.map(f => f.data)).toEqual([1, 2, 3]);
			} finally { held.resolve(); vi.useRealTimers(); }
			await expect.poll(() => client.redis.zrange(registryKey(), 0, -1)).toEqual(['second']);
		});

		it('retains the fan-out result and retries a refused registration on the next creation', async () => {
			const replay = create();
			await client.redis.hset(client.key('replay:seed:{replay-topics}'), 'seeded', '1');
			const evaluate = client.redis.eval.bind(client.redis);
			client.redis.eval = (script, ...args) => {
				if (script.includes('REPLAY_TOPIC_RESERVE')) throw new Error('registration down');
				return evaluate(script, ...args);
			};
			platform.publish = (...args) => { platform.published.push(args); return true; };
			const result = await replay.publish(platform, 'first', 'msg', 1);
			expect(result).toMatchObject({ outcome: 'retention-failed', persisted: true, broadcasted: true, seq: 1 });
			expect(await replay.seq('first')).toBe(1);
			client.redis.eval = evaluate;
			await replay.publish(platform, 'second', 'msg', 2);
			expect((await client.redis.zrange(registryKey(), 0, -1)).sort()).toEqual(['first', 'second']);
			expect(platform.published.map(f => f[2])).toEqual([1, 2]);
		});

		it('validates maxTopics like the in-memory plugin', () => {
			for (const maxTopics of [0, -1, 1.5, '5', NaN]) {
				expect(() => create({ maxTopics })).toThrow('maxTopics must be a positive integer');
			}
			expect(() => create({ maxTopics: 1 })).not.toThrow();
		});

		it('defaults to 100 topics and evicts the least recently published past it', async () => {
			const replay = create();
			for (let i = 0; i <= 100; i++) await publishAt(replay, clock + 1000, 'room-' + i);
			expect(await replay.seq('room-0')).toBe(0);
			expect(await replay.since('room-0', 0)).toEqual([]);
			expect(await replay.currentEpoch('room-0')).toBeGreaterThan(0);
			for (const i of [1, 50, 100]) expect(await replay.seq('room-' + i)).toBe(1);
			expect(await client.redis.zcard(registryKey())).toBe(100);
		});

		it('evicts by last publish, not by creation order', async () => {
			const replay = create({ maxTopics: 2 });
			await publishAt(replay, 1000, 'a');
			await publishAt(replay, 2000, 'b');
			// A steady publish touches only a's own slot; eviction still sees it.
			await publishAt(replay, 3000, 'a');
			await publishAt(replay, 4000, 'c');
			expect(await replay.seq('a')).toBe(2);
			expect(await replay.seq('b')).toBe(0);
			expect(await replay.seq('c')).toBe(1);
			expect(await client.redis.zcard(registryKey())).toBe(2);
		});

		it('evicts when the created topic ties the oldest score and sorts first', async () => {
			// Same clock second, and 'other' < 'room': a candidate list that
			// counts the creating topic itself would evict nothing.
			const replay = create({ maxTopics: 1 });
			await publishAt(replay, 1000, 'room');
			await publishAt(replay, 1000, 'other');
			expect(await replay.seq('room')).toBe(0);
			expect(await replay.seq('other')).toBe(1);
			expect(await client.redis.zcard(registryKey())).toBe(1);
		});

		it('evicts when the created topic scores below the others (a clock behind)', async () => {
			const replay = create({ maxTopics: 1 });
			await publishAt(replay, 5000, 'room');
			await publishAt(replay, 1000, 'late');
			expect(await replay.seq('room')).toBe(0);
			expect(await replay.seq('late')).toBe(1);
		});

		if (backend.name === 'stream') {
			it('republishes an idempotent request into the generation that follows an eviction', async () => {
				const replay = create({ maxTopics: 1 });
				clock = 1000;
				const opts = { producerId: 'p', requestId: 'r1' };
				expect(await replay.publishIdempotent(platform, 'room', 'msg', { id: 1 }, opts)).toEqual({ seq: 1, isDuplicate: false });
				expect(await replay.publishIdempotent(platform, 'room', 'msg', { id: 1 }, opts)).toEqual({ seq: 1, isDuplicate: true });
				await new Promise(resolve => setImmediate(resolve));
				await replay.publish(platform, 'other', 'msg', { id: 1 });
				expect(await replay.publishIdempotent(platform, 'room', 'msg', { id: 1 }, opts)).toEqual({ seq: 1, isDuplicate: false });
			});
		}

		const drawing = u32 => setRuntimeEnv({ clock: { now: () => clock, wallEpoch: () => clock, monotonic: () => clock }, rng: { u32: () => u32 } });

		it('takes an epoch from the runtime RNG and separates creations that share a draw', async () => {
			const epochs = [];
			for (const [draw, at] of [[41, 1000], [42, 1000], [41, 1001]]) {
				drawing(draw);
				const replay = create({ maxTopics: 10 });
				await publishAt(replay, at, 'a');
				epochs.push(await replay.currentEpoch('a'));
				await replay.clear();
			}
			expect(new Set(epochs).size).toBe(3);
			for (const epoch of epochs) {
				expect(Number.isInteger(epoch) && epoch >= 1 && epoch <= 4294967295).toBe(true);
			}
		});

		it('a recreated topic never takes the epoch still stored for it', async () => {
			drawing(41);
			const replay = create({ maxTopics: 10 });
			await publishAt(replay, 1000, 'a');
			const first = await replay.currentEpoch('a');
			// The counter is lost but the epoch survives; the same draw comes up.
			await client.redis.del(key('seq', 'a'));
			await publishAt(replay, 1000, 'a');
			expect(await replay.currentEpoch('a')).toBe(first + 1);
			await replay.clearTopic('a');
			expect(await replay.currentEpoch('a')).toBe(42);
		});

		it('wraps a drawn epoch within 1 .. 2^32 - 1', async () => {
			drawing(4294967295);
			const replay = create({ maxTopics: 10 });
			expect(await replay.currentEpoch('a')).toBe(1);
			await publishAt(replay, 1000, 'a');
			expect(await replay.currentEpoch('a')).toBe(1);
			await replay.clearTopic('a');
			expect(await replay.currentEpoch('a')).toBe(2);
		});

		it('scans for existing topics in one instance only', async () => {
			const reader = client.redis.duplicate();
			const scan = vi.spyOn(reader, 'scan');
			const disconnect = vi.spyOn(reader, 'disconnect');
			client.redis.duplicate = () => reader;
			await publishAt(create({ maxTopics: 10 }), 1000, 'a');
			const first = scan.mock.calls.length;
			expect(first).toBeGreaterThan(0);
			expect(disconnect).toHaveBeenCalledOnce();
			await publishAt(create({ maxTopics: 10 }), 2000, 'b');
			expect(scan).toHaveBeenCalledTimes(first);
		});

		it('creates a topic within a bounded wait while another instance holds the seed lease', async () => {
			clock = Date.now();
			const seed = client.key('replay:seed:{replay-topics}');
			await client.redis.hset(seed, 'lease', 'other', 'leaseUntil', String(clock + 600_000));
			await client.redis.set(key('seq', 'legacy'), '4');
			const started = Date.now();
			const replay = create({ maxTopics: 10 });
			await replay.publish(platform, 'fresh', 'msg', 1);
			expect(Date.now() - started).toBeLessThan(5000);
			expect(await replay.currentEpoch('fresh')).toBeGreaterThan(0);
			// The scan belongs to the lease holder: nothing was enrolled here.
			expect(await client.redis.zrange(registryKey(), 0, -1)).not.toContain('legacy');
		}, 10_000);

		it('warns once and counts evictions when existing topics exceed the cap', async () => {
			delete globalThis[FIRST_REPORTS];
			const records = [];
			const dispose = setOperationalEventSink((record) => { records.push(record); });
			try {
				for (const topic of ['l1', 'l2', 'l3']) await client.redis.set(key('seq', topic), '1');
				const metrics = createMetrics();
				const replay = create({ maxTopics: 2, metrics });
				await publishAt(replay, 1000, 'fresh');
				const { event } = extensionsErrorDefinition(EXTENSIONS_ERROR_IDS.REDIS_REPLAY_TOPICS_OVER_CAP);
				const warnings = records.filter((r) => r.event === event);
				expect(warnings).toHaveLength(1);
				expect(warnings[0].attributes).toEqual({ topics: 4, maxTopics: 2 });
				expect(await metrics.serialize()).toMatch(/replay_topic_evictions_total 2/);
			} finally {
				dispose();
				delete globalThis[FIRST_REPORTS];
			}
		});

		it('the seed deletes leftovers of topics without a seq key instead of enrolling them', async () => {
			await client.redis.set(key('epoch', 'dead'), '7');
			await client.redis.set(key('used', 'dead'), '5');
			await client.redis.set(key('seq', 'live'), '3');
			const replay = create({ maxTopics: 10 });
			await publishAt(replay, 1000, 'fresh');
			const registry = await client.redis.zrange(registryKey(), 0, -1);
			expect(registry).toContain('live');
			expect(registry).not.toContain('dead');
			expect(await client.redis.exists(key('epoch', 'dead'))).toBe(0);
			expect(await client.redis.exists(key('used', 'dead'))).toBe(0);
		});

		it('ranks existing topics with a ttl by their remaining expiry', async () => {
			// ttl 600 s: 'aaa' was published 10 s ago, 'zzz' 500 s ago.
			await client.redis.set(key('seq', 'aaa'), '3', 'PX', 590_000);
			await client.redis.set(key('seq', 'zzz'), '3', 'PX', 100_000);
			const replay = create({ maxTopics: 2, ttlSeconds: 600 });
			await publishAt(replay, clock, 'fresh');
			expect(await replay.seq('zzz')).toBe(0);
			expect(await replay.seq('aaa')).toBe(3);
		});

		it('counts an eviction only when the topic still had keys to remove', async () => {
			const metrics = createMetrics();
			const replay = create({ maxTopics: 1, metrics });
			await publishAt(replay, 1000, 'expired');
			// Its keys expired; only the registry entry is left.
			for (const kind of ['seq', backend.buf, 'epoch', 'used', 'vacant']) await client.redis.del(key(kind, 'expired'));
			await publishAt(replay, 2000, 'next');
			expect(await client.redis.zrange(registryKey(), 0, -1)).toEqual(['next']);
			expect(await metrics.serialize()).not.toMatch(/replay_topic_evictions_total [1-9]/);
			await publishAt(replay, 3000, 'third');
			expect(await metrics.serialize()).toMatch(/replay_topic_evictions_total 1/);
		});

		it('removes every per-topic key of an evicted topic', async () => {
			const replay = create({ maxTopics: 1 });
			await publishAt(replay, 1000, 'gone', 3);
			await publishAt(replay, 2000, 'kept');
			for (const kind of ['seq', backend.buf, 'epoch', 'used', 'vacant']) {
				expect(await client.redis.exists(key(kind, 'gone'))).toBe(0);
			}
		});

		it('never reuses an evicted epoch; a client holding it rehydrates', async () => {
			const replay = create({ maxTopics: 1 });
			await publishAt(replay, 1000, 'room', 3);
			const evictedEpoch = await replay.currentEpoch('room');
			await publishAt(replay, 2000, 'other');

			// A client holding the old baseline cannot resume an evicted generation.
			const hook = replay.resumeHook();
			platform.reset();
			await hook(mockWs({}), { lastSeenSeqs: { room: 3 }, lastSeenEpochs: { room: 0 }, platform });
			expect(platform.sent.some((s) => s.topic === '__replay:room' && s.event === 'rehydrate')).toBe(true);

			await publishAt(replay, 3000, 'room', 2);
			const recreated = await replay.currentEpoch('room');
			expect(recreated).not.toBe(evictedEpoch);
			expect(recreated).toBeGreaterThan(0);

			platform.reset();
			await hook(mockWs({}), { lastSeenSeqs: { room: 1 }, lastSeenEpochs: { room: evictedEpoch }, platform });
			expect(platform.sent.some((s) => s.topic === '__replay:room' && s.event === 'rehydrate')).toBe(true);
			expect(platform.sent.some((s) => s.topic === '__replay:room' && s.event === 'msg')).toBe(false);
		});

		it('enrolls topics stored before the upgrade and recreates them under a new epoch', async () => {
			// A deployment upgraded from a release without the registry: a room at
			// seq 50 under epoch 2, and an idle topic whose epoch reached 40.
			await client.redis.set(key('seq', 'room'), '50');
			await client.redis.set(key('epoch', 'room'), '2');
			await client.redis.set(key('epoch', 'idle'), '40');
			const replay = create({ maxTopics: 1 });

			await publishAt(replay, 1000, 'fresh');
			// Both legacy topics were enrolled and, never published since, are
			// the least recently used: the room is evicted.
			expect(await replay.seq('room')).toBe(0);

			await publishAt(replay, 2000, 'room');
			expect(await replay.currentEpoch('room')).not.toBe(2);
			platform.reset();
			await replay.resumeHook()(mockWs({}), { lastSeenSeqs: { room: 50 }, lastSeenEpochs: { room: 2 }, platform });
			expect(platform.sent.some((s) => s.topic === '__replay:room' && s.event === 'rehydrate')).toBe(true);
			expect(platform.sent.some((s) => s.topic === '__replay:room' && s.event === 'msg')).toBe(false);
		});

		it('keeps a topic stored before the upgrade that is published after it', async () => {
			await client.redis.set(key('seq', 'a'), '5');
			await client.redis.set(key('seq', 'b'), '5');
			const replay = create({ maxTopics: 2 });
			await publishAt(replay, 1000, 'seeder');
			// The enrollment pass registered a and b at score 0; seeder made it
			// three, so one went. Publishing to the survivor stamps it as used.
			const survivor = (await replay.seq('a')) > 0 ? 'a' : 'b';
			await publishAt(replay, 2000, survivor);
			await publishAt(replay, 3000, 'later');
			expect(await replay.seq(survivor)).toBe(6);
			expect(await replay.seq('seeder')).toBe(0);
			expect(await replay.seq('later')).toBe(1);
		});

		it('publishes to an existing topic in one round trip that touches no shared key', async () => {
			const meter = countRedisIO(client);
			const replay = createReplay(meter.client, { ...backend.options, maxTopics: 1 });
			await publishAt(replay, 1000, 'room');
			const registry = await client.redis.zrange(registryKey(), 0, -1);
			meter.reset();
			await publishAt(replay, 2000, 'room', 5);
			expect(meter.read()).toBe(5);
			expect(await client.redis.zrange(registryKey(), 0, -1)).toEqual(registry);
		});

		it('creates a topic in two round trips while the registry is under the cap', async () => {
			const meter = countRedisIO(client);
			const replay = createReplay(meter.client, { ...backend.options, maxTopics: 10 });
			await publishAt(replay, 1000, 'first');
			meter.reset();
			await publishAt(replay, 2000, 'second');
			expect(meter.read()).toBe(2);
		});

		for (const kind of ['seq', 'since', 'gap', 'replay']) {
			it(`${kind}() counts as use at most once a minute per topic, in its own round trip`, async () => {
				const meter = countRedisIO(client);
				const replay = createReplay(meter.client, { ...backend.options, maxTopics: 5 });
				const read = {
					seq: () => replay.seq('room'),
					since: () => replay.since('room', 0),
					gap: () => replay.gap('room', 1),
					replay: () => replay.replay(subscribedWs('room'), 'room', 1, platform)
				}[kind];
				await publishAt(replay, 1000, 'room', 3);
				const registry = await client.redis.zrange(registryKey(), 0, -1);
				clock = 2000;
				meter.reset();
				await read();
				const trips = meter.read();
				expect(await client.redis.get(key('used', 'room'))).toBe('2000');
				clock = 30_000;
				meter.reset();
				await read();
				expect(meter.read()).toBe(trips);
				// Coalesced: the stamp did not move within the minute.
				expect(await client.redis.get(key('used', 'room'))).toBe('2000');
				clock = 70_000;
				meter.reset();
				await read();
				expect(meter.read()).toBe(trips);
				expect(await client.redis.get(key('used', 'room'))).toBe('70000');
				expect(await client.redis.zrange(registryKey(), 0, -1)).toEqual(registry);
			});
		}

		it('keeps a topic that is only read over one published earlier', async () => {
			const replay = create({ maxTopics: 2 });
			await publishAt(replay, 1000, 'readonly');
			await publishAt(replay, 2000, 'written');
			clock = 70_000;
			await replay.since('readonly', 0);
			await publishAt(replay, 71_000, 'third');
			expect(await replay.seq('readonly')).toBe(1);
			expect(await replay.seq('written')).toBe(0);
		});

		it('a read never creates keys for an unknown topic', async () => {
			const replay = create({ maxTopics: 5 });
			clock = 70_000;
			await replay.seq('ghost');
			await replay.since('ghost', 0);
			expect(await client.redis.exists(key('used', 'ghost'))).toBe(0);
		});

		it('still stores and broadcasts when eviction fails', async () => {
			const replay = create({ maxTopics: 1 });
			await publishAt(replay, 1000, 'old');
			const original = client.redis.eval;
			client.redis.eval = async (script, ...args) => {
				if (script.includes('REPLAY_TOPIC_EVICT')) throw new Error('evict down');
				return original.call(client.redis, script, ...args);
			};
			try {
				platform.reset();
				await publishAt(replay, 2000, 'new');
			} finally {
				client.redis.eval = original;
			}
			expect(await replay.seq('new')).toBe(1);
			expect(platform.published.filter((p) => p.topic === 'new')).toHaveLength(1);
			// Over the cap until the next creation evicts.
			expect(await replay.seq('old')).toBe(1);
			await publishAt(replay, 3000, 'third');
			expect(await replay.seq('old')).toBe(0);
		});

		it('gives a topic created by two instances at once one seq space and one epoch', async () => {
			const one = create({ maxTopics: 10 });
			const two = create({ maxTopics: 10 });
			await Promise.all([
				one.publish(platform, 'room', 'msg', { n: 1 }),
				two.publish(platform, 'room', 'msg', { n: 2 }),
				one.publish(platform, 'room', 'msg', { n: 3 }),
				two.publish(platform, 'room', 'msg', { n: 4 })
			]);
			expect(await one.seq('room')).toBe(4);
			expect((await one.since('room', 0)).map(m => [m.seq, m.data.n])).toEqual([[1, 1], [2, 2], [3, 3], [4, 4]]);
			expect(await one.currentEpoch('room')).toBeGreaterThan(0);
		});

		it('clear keeps only the seed state', async () => {
			const replay = create({ maxTopics: 5 });
			await publishAt(replay, 1000, 'a');
			await publishAt(replay, 2000, 'b');
			const before = await replay.currentEpoch('a');
			await replay.clear();
			const [, left] = await client.redis.scan('0', 'MATCH', client.key('replay:*'));
			expect(left).toEqual([client.key('replay:seed:{replay-topics}')]);
			await publishAt(replay, 3000, 'a');
			expect(await replay.currentEpoch('a')).not.toBe(before);
		});

		it('clear leaves a topic published meanwhile whole and registered', async () => {
			const replay = create({ maxTopics: 5 });
			await publishAt(replay, 1000, 'a', 3);
			await publishAt(replay, 2000, 'b', 3);
			await publishAt(replay, 2500, 'gone');
			for (const kind of ['seq', 'epoch', 'used', 'vacant', backend.buf]) await client.redis.del(key(kind, 'gone'));
			// The scan hands out one key at a time and a publish lands after each.
			const scan = client.redis.scan.bind(client.redis);
			const pages = new Map();
			let n = 0;
			client.redis.scan = async (cursor, ...args) => {
				if (cursor === '0') pages.set(args[1], (await scan('0', ...args))[1]);
				const found = pages.get(args[1]);
				clock++;
				for (const topic of ['a', 'b', 'new']) await replay.publish(platform, topic, 'msg', { n: ++n });
				const at = Number(cursor);
				return [at + 1 < found.length ? String(at + 1) : '0', found.slice(at, at + 1)];
			};
			await replay.clear();
			client.redis.scan = scan;
			for (const topic of ['a', 'b', 'new']) {
				await replay.publish(platform, topic, 'msg', { n: ++n });
				const rows = await replay.since(topic, 0);
				expect(rows.map(({ seq }) => seq)).toEqual(Array.from({ length: await replay.seq(topic) }, (_, i) => i + 1));
				expect(await replay.currentEpoch(topic)).toBeGreaterThan(0);
			}
			expect((await client.redis.zrange(registryKey(), 0, -1)).toSorted()).toEqual(['a', 'b', 'new']);
		});

		it('clearTopic counts as a use and registers the topic', async () => {
			const replay = create({ maxTopics: 2 });
			await publishAt(replay, 1000, 'a');
			await publishAt(replay, 2000, 'b');
			clock = 3000;
			await replay.clearTopic('a');
			await publishAt(replay, 4000, 'c');
			expect(await replay.currentEpoch('a')).toBeGreaterThan(0);
			expect(await replay.seq('b')).toBe(0);
			expect(await replay.currentEpoch('b')).toBeGreaterThan(0);
		});
	});
}
