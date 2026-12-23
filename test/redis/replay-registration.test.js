import { setImmediate } from 'node:timers/promises';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createReplay } from '../../src/redis/replay.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockRedisClient } from '../helpers/mock-redis.js';

let client, platform, clock, registry, seed;
beforeEach(() => {
	clock = 1_700_000_000_000;
	setRuntimeEnv({ clock: { now: () => clock, wallEpoch: () => clock, monotonic: () => clock } });
	client = mockRedisClient('t:');
	platform = mockPlatform();
	registry = client.key('replay:topics:{replay-topics}');
	seed = client.key('replay:seed:{replay-topics}');
});
afterEach(() => { resetRuntimeEnv(); });

const create = options => createReplay(client, { ttlSeconds: 240, ...options });
const publish = (store, topic) => store.publish(platform, topic, 'msg', topic);
const sequence = topic => client.redis.get(client.key('replay:seq:{' + topic + '}'));

it.each(['default', 'replicated'])('keeps stream calls in order as the first capability probe resolves (%s)', async mode => {
	const options = mode === 'replicated' ? { durability: mode, minReplicas: 1, replicationTimeoutMs: 100 } : {};
	const store = create({ storage: 'stream', ...options });
	await client.redis.hset(seed, 'seeded', '1');
	try {
		for (const topic of ['cold', 'warm']) {
			const writes = [store.publishIdempotent(platform, topic, 'msg', 1, { producerId: 'pub', requestId: topic })];
			// Enqueue the next call before publishing. It can then run after
			// the first probe waiter resumes but ahead of a later waiter.
			const values = Array.from({ length: 24 }, (_, i) => i + 1);
			await new Promise(resolve => {
				function next(value) {
					if (value > values.length) return resolve();
					queueMicrotask(() => next(value + 1));
					writes.push(store.publish(platform, topic, 'msg', value));
				}
				queueMicrotask(() => next(2));
			});
			await Promise.all(writes);
			const stored = await store.since(topic, 0);
			const live = platform.published.filter(frame => frame.topic === topic);
			const expected = values.map(value => [value, value]);
			expect.soft(stored.map(row => [row.seq, row.data]), topic + ' storage').toEqual(expected);
			expect.soft(live.map(frame => [frame.options.seq, frame.data]), topic + ' delivery').toEqual(expected);
		}
	} finally { store.destroy(); }
});

it('registers a topic whose first idempotent delivery throws', async () => {
	const store = create({ storage: 'stream' });
	await client.redis.hset(seed, 'seeded', '1');
	platform.publish = () => { throw new Error('transport closed'); };
	await expect(store.publishIdempotent(platform, 'a', 'msg', 1, { producerId: 'pub', requestId: 'first' })).rejects.toThrow('transport closed');
	expect(await sequence('a')).toBe('1');
	expect(await client.redis.zrange(registry, 0, -1)).toEqual(['a']);
});

describe.each(['sortedset', 'stream'])('replay registration (%s)', storage => {
	it.each(['retry', 'retry of unknown age', 'same millisecond'])('keeps a recreated topic across a stale eviction settlement (%s)', async mode => {
		const retry = mode !== 'same millisecond';
		const store = create({ storage, maxTopics: retry ? 2 : 1 });
		await client.redis.hset(seed, 'seeded', '1');
		await publish(store, 'a');
		if (mode === 'retry of unknown age') {
			// A seed scan leaves a topic without a TTL like this.
			await client.redis.zadd(registry, 0, 'a');
			await client.redis.del(client.key('replay:used:{a}'));
		}
		if (retry) {
			clock += 100;
			await publish(store, 'b');
			clock += 100;
		}

		const held = Promise.withResolvers(), release = Promise.withResolvers();
		const evaluate = client.redis.eval.bind(client.redis);
		let settling = false, refuse = retry;
		client.redis.eval = async (script, ...args) => {
			if (!settling && script.includes('REPLAY_TOPIC_SETTLE')) {
				settling = true;
				held.resolve();
				await release.promise;
			} else if (settling && script.includes('REPLAY_TOPIC_RESERVE')) {
				if (refuse) {
					refuse = false;
					throw new Error('registration unavailable');
				}
				// Let the old settlement run after registration but before
				// the new candidates can refresh the registry scores.
				const reply = await evaluate(script, ...args);
				release.resolve();
				await evicting;
				return reply;
			}
			return evaluate(script, ...args);
		};

		const evicting = publish(store, 'other');
		try {
			await held.promise;
			expect(await sequence('a')).toBeNull();
			if (retry) clock += 100;
			const recreated = await publish(store, 'a');
			if (retry) {
				expect(recreated).toMatchObject({ outcome: 'retention-failed', persisted: true });
				clock += 100;
				await publish(store, 'c');
			}
		} finally { release.resolve(); await evicting; }
		expect.soft((await client.redis.zrange(registry, 0, -1)).sort()).toEqual(retry ? ['a', 'c'] : ['a']);
		// The topic was dropped after its first event and went on from there.
		expect(await sequence('a')).toBe('2');
		expect(await sequence('other')).toBeNull();
		if (retry) {
			expect(await sequence('b')).toBeNull();
			expect(await sequence('c')).toBe('1');
		}
	});

	// One gap outlasts the scan lease, the other stays below the scan's retry
	// interval. The first topic is within its TTL in both.
	it.each([31_000, 10])('bounds topics created %i ms apart while every seed scan fails', async gap => {
		const store = create({ storage, maxTopics: 1 });
		const duplicate = client.redis.duplicate.bind(client.redis);
		const scan = vi.fn().mockRejectedValue(new Error('SCAN unavailable'));
		client.redis.duplicate = () => Object.assign(duplicate(), { scan });
		const names = ['a', 'b', 'c', 'd', 'e', 'f'];
		for (const topic of names) {
			clock += gap;
			expect(await publish(store, topic)).toMatchObject({ persisted: true });
			await setImmediate();
		}
		expect(scan.mock.calls.length > 1).toBe(gap > 30_000);
		expect.soft(await client.redis.zrange(registry, 0, -1)).toEqual(['f']);
		expect(await Promise.all(names.map(sequence))).toEqual([null, null, null, null, null, '1']);
	});

	it('forgets failed registrations on clear', async () => {
		const store = create({ storage });
		await client.redis.hset(seed, 'seeded', '1');
		const evaluate = client.redis.eval.bind(client.redis);
		client.redis.eval = async (script, ...args) => {
			if (script.includes('REPLAY_TOPIC_RESERVE')) throw new Error('registration unavailable');
			return evaluate(script, ...args);
		};
		expect(await publish(store, 'a')).toMatchObject({ outcome: 'retention-failed' });
		client.redis.eval = evaluate;
		await store.clear();
		await publish(store, 'b');
		expect(await client.redis.zrange(registry, 0, -1)).toEqual(['b']);
	});

	it('evicts what was created during a scan that fails', async () => {
		const store = create({ storage, maxTopics: 1 });
		const pending = Promise.withResolvers();
		const duplicate = client.redis.duplicate.bind(client.redis);
		client.redis.duplicate = () => Object.assign(duplicate(), { scan: () => pending.promise });
		for (const topic of ['a', 'b', 'c']) {
			await publish(store, topic);
			clock += 100;
		}
		expect(await client.redis.zrange(registry, 0, -1)).toEqual(['a', 'b', 'c']);
		pending.reject(new Error('SCAN unavailable'));
		await setImmediate();
		expect(await client.redis.zrange(registry, 0, -1)).toEqual(['c']);
		expect(await Promise.all(['a', 'b', 'c'].map(sequence))).toEqual([null, null, '1']);
	});

	async function duringScan(store, run) {
		const reader = client.redis.duplicate();
		client.redis.duplicate = () => reader;
		const scan = reader.scan.bind(reader);
		const started = Promise.withResolvers(), release = Promise.withResolvers();
		reader.scan = async (...args) => {
			started.resolve();
			await release.promise;
			return scan(...args);
		};
		const first = publish(store, 'a');
		try {
			await started.promise;
			expect(await sequence('a')).toBe('1');
			await run();
		} finally { release.resolve(); await first; }
		// The mock completes all remaining Lua and pipeline work in microtasks.
		await setImmediate();
		expect(await client.redis.hget(seed, 'seeded')).toBe('1');
	}

	it('keeps the newest creation from another instance when the scan finishes', async () => {
		const store = create({ storage, maxTopics: 1 });
		const peer = create({ storage, maxTopics: 1 });
		await duringScan(store, async () => {
			clock += 100;
			await publish(peer, 'b');
		});
		expect(await client.redis.zrange(registry, 0, -1)).toEqual(['b']);
		expect(await sequence('a')).toBeNull();
		expect(await sequence('b')).toBe('1');
	});

	it('finishes trimming after five candidates need their scores refreshed', async () => {
		const store = create({ storage, maxTopics: 5 });
		await duringScan(store, async () => {
			for (const topic of ['b', 'c', 'd', 'e', 'a', 'b', 'c', 'd', 'e', 'f']) {
				clock += 100;
				await publish(store, topic);
			}
		});
		expect((await client.redis.zrange(registry, 0, -1)).sort()).toEqual(['b', 'c', 'd', 'e', 'f']);
		expect(await sequence('a')).toBeNull();
		expect(await sequence('b')).toBe('2');
		expect(await sequence('f')).toBe('1');
	});
});
