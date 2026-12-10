import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';
import { installSteppedClock } from '../helpers/stepped-clock.js';
import { resetRuntimeEnv } from '../../src/shared/runtime.js';
import { createGroup } from '../../src/redis/groups.js';
import { createGroup as createNext65Group } from '../fixtures/groups-next65.js';

// Workers of 0.6.0-next.65 and of this release share one Redis while a fleet
// upgrades. The older heartbeat rewrites a member's roster entry with a new
// ts and never touches the expiry index this release keeps beside it.
describe('redis groups during a rolling upgrade from 0.6.0-next.65', () => {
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
		client = mockRedisClient('rolling:');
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
	function start(factory, options = {}) {
		const before = clock.intervals.length;
		const group = factory(client, 'room', { memberTtl: 120, ...options });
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

	it('keeps a member the older worker heartbeats past its index score and still evicts expired members', async () => {
		const older = start(createNext65Group);
		const olderCrashed = start(createNext65Group);
		const current = start(createGroup);
		const currentCrashed = start(createGroup);
		const t0 = clock.t;

		const olderId = await joinOne(older.group);
		const olderCrashedId = await joinOne(olderCrashed.group);
		// The first join on this release indexes the entries the older one wrote.
		const currentId = await joinOne(current.group);
		const currentCrashedId = await joinOne(currentCrashed.group);
		olderCrashed.group.destroy();
		currentCrashed.group.destroy();
		expect(await client.redis.zscore(expKey, olderId)).toBe(String(t0));
		expect(await client.redis.zcard(expKey)).toBe(4);

		// At memberTtl every entry written at t0 is still live.
		await beatUntil(t0 + 120_000, older, current);
		expect(await client.redis.zscore(expKey, olderId)).toBe(String(t0));
		expect(await current.group.count()).toBe(4);

		// One millisecond later the scores from t0 are past the cutoff. The
		// older worker rewrote its member's entry at t0 + 120 s, so it is live;
		// the members of both crashed workers are not.
		clock.advance(1);
		expect(await current.group.count()).toBe(2);
		await current.beat();
		expect(await client.redis.hget(membersKey, olderId)).not.toBeNull();
		expect(await client.redis.zscore(expKey, olderId)).toBe(String(t0 + 120_000));
		expect(await client.redis.hget(membersKey, olderCrashedId)).toBeNull();
		expect(await client.redis.hget(membersKey, currentCrashedId)).toBeNull();
		expect(await client.redis.hget(membersKey, currentId)).not.toBeNull();
		expect(await client.redis.zcard(expKey)).toBe(2);
		expect(await current.group.count()).toBe(2);

		// It stays while its worker beats, through several index expiries.
		await beatUntil(t0 + 480_000, older, current);
		expect(await client.redis.hget(membersKey, olderId)).not.toBeNull();
		expect(await current.group.count()).toBe(2);

		// Once its worker stops, it expires like any other member.
		older.group.destroy();
		const lastBeat = clock.t;
		await beatUntil(lastBeat + 125_000, current);
		expect(await client.redis.hget(membersKey, olderId)).toBeNull();
		expect(await client.redis.hlen(membersKey)).toBe(1);
		expect(await client.redis.zcard(expKey)).toBe(1);
		expect(await current.group.count()).toBe(1);
	});

	it('a join on this release keeps the older worker\'s member and counts it against maxMembers', async () => {
		const older = start(createNext65Group, { maxMembers: 3 });
		const current = start(createGroup, { maxMembers: 3 });
		const t0 = clock.t;

		const olderId = await joinOne(older.group);
		await joinOne(current.group);
		await beatUntil(t0 + 120_000, older, current);
		clock.advance(1);

		// No heartbeat of this release ran since the older member's score
		// expired, so the join is the sweep that meets it.
		expect(await current.group.join(mockWs(), platform)).toBe(true);
		expect(await client.redis.hget(membersKey, olderId)).not.toBeNull();
		expect(await current.group.join(mockWs(), platform)).toBe(false);
		expect(await current.group.count()).toBe(3);
	});

	it('counts the roster when the older worker swapped an indexed entry for an unindexed one', async () => {
		const older = start(createNext65Group);
		const olderCrashed = start(createNext65Group);
		const current = start(createGroup);
		const t0 = clock.t;

		const crashedId = await joinOne(olderCrashed.group);
		await joinOne(current.group);
		olderCrashed.group.destroy();
		await beatUntil(t0 + 120_000, older, current);
		clock.advance(1);

		// The older cleanup deletes the expired entry from the hash only, and
		// an older join adds an entry the index does not hold: HLEN and ZCARD
		// match again, while the index holds a member the roster does not.
		await older.beat();
		expect(await client.redis.hget(membersKey, crashedId)).toBeNull();
		const unindexedId = await joinOne(older.group);
		expect(await client.redis.hlen(membersKey)).toBe(await client.redis.zcard(expKey));

		expect(await current.group.count()).toBe(2);
		await current.beat();
		expect(await client.redis.zscore(expKey, crashedId)).toBeNull();
		expect(await client.redis.zscore(expKey, unindexedId)).toBe(String(t0 + 120_001));
		expect(await current.group.count()).toBe(2);
	});
});
