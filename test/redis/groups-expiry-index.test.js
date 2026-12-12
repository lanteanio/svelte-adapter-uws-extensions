import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';
import { installSteppedClock } from '../helpers/stepped-clock.js';
import { resetRuntimeEnv } from '../../src/shared/runtime.js';
import { createGroup } from '../../src/redis/groups.js';

describe('Redis group expiry index recovery', () => {
	const flush = async () => {
		for (let i = 0; i < 5; i++) await new Promise((r) => setImmediate(r));
	};

	let clock;
	let client;
	let platform;
	let membersKey;
	let expKey;
	/** @type {Array<{ destroy(): void }>} */
	let groups;

	beforeEach(() => {
		clock = installSteppedClock({ start: 1_700_000_000_000 });
		client = mockRedisClient('expiry:');
		platform = mockPlatform();
		membersKey = client.key('group:{room}:members');
		expKey = client.key('group:{room}:exp');
		groups = [];
	});

	afterEach(() => {
		for (const group of groups) group.destroy();
		resetRuntimeEnv();
	});

	/** One worker's group, with a function that runs its heartbeat once. */
	function start(options = {}) {
		const before = clock.intervals.length;
		const group = createGroup(client, 'room', { memberTtl: 120, ...options });
		groups.push(group);
		const timers = clock.intervals.slice(before);
		expect(timers).toHaveLength(1);
		return { group, beat: async () => { timers[0].cb(); await flush(); } };
	}

	/** Join one socket and return the roster field it wrote. */
	async function joinOne(group) {
		const before = new Set(Object.keys(await client.redis.hgetall(membersKey)));
		expect(await group.join(mockWs(), platform)).toBe(true);
		const added = Object.keys(await client.redis.hgetall(membersKey)).filter((field) => !before.has(field));
		expect(added).toHaveLength(1);
		return added[0];
	}

	/** Advance in 5 s beats until `until`, beating each worker in order. */
	async function beatUntil(until, ...workers) {
		while (clock.t + 5000 <= until) {
			clock.advance(5000);
			for (const worker of workers) await worker.beat();
		}
	}

	// Recreate a restored roster whose index has the right cardinality but
	// stale scores or a missing field. The roster decides which entries live.
	async function writeMember(id, ts, score) {
		await client.redis.hset(membersKey, id, JSON.stringify({ role: 'member', instanceId: 'peer', ts }));
		if (score !== undefined) await client.redis.zadd(expKey, score, id);
	}

	it('repairs a stale score on heartbeat, then expires the member after renewal stops', async () => {
		const worker = start();
		const t0 = clock.t;
		const localId = await joinOne(worker.group);
		await writeMember('peer', t0, t0);
		await writeMember('expired', t0, t0);
		await beatUntil(t0 + 120_000, worker);
		await writeMember('peer', clock.t);
		expect(await worker.group.count()).toBe(3);
		clock.advance(1);
		expect(await worker.group.count()).toBe(2);

		await worker.beat();
		expect(await client.redis.zscore(expKey, 'peer')).toBe(String(t0 + 120_000));
		expect(await client.redis.hget(membersKey, 'expired')).toBeNull();
		expect(await client.redis.hget(membersKey, localId)).not.toBeNull();
		expect(await client.redis.zcard(expKey)).toBe(2);

		await beatUntil(clock.t + 120_000, worker);
		expect(await client.redis.hget(membersKey, 'peer')).toBeNull();
		expect(await client.redis.hlen(membersKey)).toBe(1);
		expect(await client.redis.zcard(expKey)).toBe(1);
		expect(await worker.group.count()).toBe(1);
	});

	it('counts a live entry with a stale score against capacity on join', async () => {
		const { group } = start({ maxMembers: 2 });
		await writeMember('peer', clock.t, clock.t - 200_000);
		expect(await group.join(mockWs(), platform)).toBe(true);
		expect(await client.redis.hget(membersKey, 'peer')).not.toBeNull();
		expect(await group.join(mockWs(), platform)).toBe(false);
		expect(await group.count()).toBe(2);
	});

	it('rebuilds the index if an expired field is absent from an equally large roster', async () => {
		const worker = start();
		await joinOne(worker.group);
		await writeMember('unindexed', clock.t);
		await client.redis.zadd(expKey, clock.t - 200_000, 'missing');
		expect(await client.redis.hlen(membersKey)).toBe(await client.redis.zcard(expKey));

		expect(await worker.group.count()).toBe(2);
		await worker.beat();
		expect(await client.redis.zscore(expKey, 'missing')).toBeNull();
		expect(await client.redis.zscore(expKey, 'unindexed')).toBe(String(clock.t));
		expect(await worker.group.count()).toBe(2);
	});
});
