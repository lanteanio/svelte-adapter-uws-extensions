import { nativeTestServer, hashFieldTtl } from '../helpers/capabilities.js';
/**
 * Integration tests for redis/presence against a real Redis 7.4+ (or
 * Valkey 9.0+) server, selected by INTEGRATION_REDIS_URL.
 *
 * Exercises the JOIN_SCRIPT / LEAVE_SCRIPT Lua bodies plus the per-field
 * HPEXPIRE TTL primitive that the in-memory mock can only approximate.
 * Covers the storage layout (per-user hash + per-topic hash keyed by
 * userKey, no compound fields), real server-side field expiry
 * timing, multi-tab dedup, cross-instance broadcast semantics, and the
 * activation gate that rejects servers without per-field hash TTL.
 *
 * Validated against a real Valkey 9.0.4 server (point INTEGRATION_REDIS_URL
 * at it): this suite passes identically to Redis 7.4, and Valkey's hash-field
 * expiry fires the same keyspace-event sequence as Redis 7.4 - `hexpired` then
 * `del` when a hash's last field lapses, but NOT `expired`, and identical
 * on both servers.
 *
 * The mock-based suite at test/redis/presence.test.js covers the public-
 * API contract end-to-end (including the Valkey version gate); this file is
 * additive and asserts properties that only show up on a real server.
 */
import { describe, it, expect, beforeAll, beforeEach, afterEach, afterAll, vi } from 'vitest';
import { randomUUID } from 'node:crypto';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { createBackendClient, resetBackendKeys, setBackendConfig } from '../helpers/backend.js';
import { waitRedisMs } from '../helpers/backend-clock.js';
import { createPresence } from '../../../src/redis/presence.js';
import { JOIN_SCRIPT, FINALIZE_JOIN_SCRIPT, ROLLBACK_JOIN_SCRIPT, RESTORE_IDENTITY_SCRIPT, LEAVE_SCRIPT, UPDATE_SCRIPT } from '../../../src/redis/presence/lua.js';
import * as next66 from '../helpers/presence-next66.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { createReplay } from '../../../src/redis/replay.js';
import { evalCached, evalCachedName } from '../../../src/shared/eval-cached.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { mockWs } from '../../helpers/mock-ws.js';
import { holdFrames, parkFrame } from '../../helpers/park-frame.js';
import { captureRegistered } from '../../helpers/diagnostic-line.js';

function wait(ms) {
	return new Promise((r) => setTimeout(r, ms));
}

function joinDiffsFor(platform, key) {
	return platform.published
		.filter((p) => p.event === 'diff')
		.filter((p) => p.data && p.data.joins && key in p.data.joins);
}

function leaveDiffsFor(platform, key) {
	return platform.published
		.filter((p) => p.event === 'diff')
		.filter((p) => p.data && p.data.leaves && key in p.data.leaves);
}

// Runs on both backends: the per-topic keys (presence:topic:{topic} and
// presence:user:{topic}:{userKey}) share a {topic}
// hash tag, so the JOIN / LEAVE / UPDATE Lua scripts co-locate on a single slot in a cluster.
const describeIntegration = describe.skipIf(!hashFieldTtl);

describeIntegration('redis presence (integration)', () => {
	let client;
	let platform;
	/** @type {Array<ReturnType<typeof createPresence>>} */
	let trackers;

	beforeAll(() => {
		client = createBackendClient({
			keyPrefix: 'inttest-presence:'
		});
	});

	beforeEach(async () => {
		// Wipe under our prefix so each test starts clean.
		await resetBackendKeys(client);

		platform = mockPlatform();
		trackers = [];
	});

	afterEach(() => {
		for (const t of trackers) t.destroy();
	});

	afterAll(async () => {
		await client.quit();
	});

	function makeTracker(opts = {}, backend = client) {
		const t = createPresence(backend, {
			key: 'id',
			select: (ud) => ({ id: ud.id, name: ud.name }),
			heartbeat: 60000,
			ttlSeconds: 180,
			...opts
		});
		trackers.push(t);
		return t;
	}

	it('keeps a held identity across a peer reconnect, while eviction releases only local ownership', async () => {
		const first = makeTracker({ grace: 10000, maxConnections: 2, binary: false });
		const other = makeTracker({ grace: 10000, maxConnections: 2, binary: false }), peer = mockPlatform();
		const alice = mockWs({ id: 'alice' }), bob = mockWs({ id: 'bob' });
		await first.join(alice, 'grace', platform);
		await first.join(bob, 'grace', platform);
		await first.hooks.close(alice, { code: 1006, platform });
		await first.hooks.close(bob, { code: 1000, platform });
		expect(await other.count('grace')).toBe(2);
		await other.join(mockWs({ id: 'alice' }), 'grace', peer);
		await first.join(mockWs({ id: 'carol' }), 'grace', platform);
		expect(first.releaseHeld('grace', 'alice')).toBe(false);
		expect(first.releaseHeld('grace', 'bob')).toBe(true);
		await vi.waitFor(async () => expect(await other.count('grace')).toBe(2));
		expect((await other.list('grace')).map(member => member.id).sort()).toEqual(['alice','carol']);
		expect(await client.redis.hlen(userHashKey('grace', 'alice'))).toBe(1);
	});

	it('expires a grace hold exactly once and leaves immediately on an intentional close', async () => {
		const tracker = makeTracker({ grace: 80, binary: false });
		const short = mockWs({ id: 'short' }), intentional = mockWs({ id: 'intent' });
		await tracker.join(short, 'closing', platform);
		await tracker.join(intentional, 'closing', platform);
		await tracker.hooks.close(intentional, { code: 4410, leave: true, platform });
		expect(await tracker.count('closing')).toBe(1);
		await tracker.hooks.close(short, { code: 1006, platform });
		expect(await tracker.count('closing')).toBe(1);
		await vi.waitFor(async () => expect(await tracker.count('closing')).toBe(0));
		// Redis can expire the field before the local grace timer announces the leave.
		await vi.waitFor(() => expect(leaveDiffsFor(platform, 'short')).toHaveLength(1));
		expect(tracker.releaseHeld('closing', 'short')).toBe(false);
	});

	it('stores two anonymous identities across factories and removes them independently', async () => {
		const first = makeTracker();
		const second = makeTracker();
		const peer = mockPlatform();
		const a = mockWs({ name: 'first' });
		const b = mockWs({ name: 'second' });
		await first.join(a, 'anonymous', platform);
		await second.join(b, 'anonymous', peer);
		expect(await first.count('anonymous')).toBe(2);
		expect(await client.redis.hlen(topicHashKey('anonymous'))).toBe(2);
		await first.leave(a, platform, 'anonymous');
		expect(await second.count('anonymous')).toBe(1);
		await second.leave(b, peer, 'anonymous');
		expect(await first.count('anonymous')).toBe(0);
	});

	function topicHashKey(topic) {
		return client.key('presence:topic:{' + topic + '}');
	}

	function userHashKey(topic, userKey) {
		return client.key('presence:user:{' + topic + '}:' + userKey);
	}

	it('restores surviving tab identity after heartbeat extends the original TTL', async () => {
		const a = makeTracker({ heartbeat: 100, ttlSeconds: 1, binary: false });
		const b = makeTracker({ heartbeat: 100, ttlSeconds: 1, binary: false });
		const peer = mockPlatform();
		const old = mockWs({ id: 'alice', name: 'Old' }), recent = mockWs({ id: 'alice', name: 'Recent' });
		await b.join(mockWs({ id: 'bob', name: 'Bob' }), 'room', peer);
		await a.join(old, 'room', platform);
		await a.join(recent, 'room', platform);
		await wait(1500);
		expect(await client.redis.hget(client.key('presence:pending:{room}'), 'alice')).not.toBeNull();
		await a.leave(recent, platform, 'room');
		await vi.waitFor(() => {
			a.flushDiffs(); b.flushDiffs();
			expect(joinDiffsFor(peer, 'alice').at(-1)?.data.joins.alice.name).toBe('Old');
		});
		for (const tracker of [a, b]) expect(await tracker.list('room')).toContainEqual({ id: 'alice', name: 'Old' });
		for (const p of [platform, peer]) expect(joinDiffsFor(p, 'alice').at(-1)?.data.joins.alice).toEqual({ id: 'alice', name: 'Old' });
	});

	describe('Design G storage layout', () => {
		it('writes the user to the per-topic hash (field=userKey) and per-user hash (field=instanceId)', async () => {
			const presence = makeTracker({ ttlSeconds: 120 });
			const ws = mockWs({ id: 'alice', name: 'Alice' });
			await presence.join(ws, 'room', platform);

			// Per-topic hash: one field per userKey, value = JSON {data, ts}.
			const topicFields = await client.redis.hkeys(topicHashKey('room'));
			expect(topicFields).toEqual(['alice']);
			const rawTopicVal = await client.redis.hget(topicHashKey('room'), 'alice');
			const parsed = JSON.parse(rawTopicVal);
			expect(parsed.data).toEqual({ id: 'alice', name: 'Alice' });
			expect(typeof parsed.ts).toBe('number');

			// Per-user hash: one field per instanceId, holding its membership token.
			// Field name shape: 16 lower-hex chars (8 random bytes -> hex).
			const userFields = await client.redis.hkeys(userHashKey('room', 'alice'));
			expect(userFields).toHaveLength(1);
			expect(userFields[0]).toMatch(/^[0-9a-f]{16}$/);
		});

		it('applies per-field TTL via HPEXPIRE on both hashes', async () => {
			const presence = makeTracker({ ttlSeconds: 120 });
			const ws = mockWs({ id: 'alice', name: 'Alice' });
			await presence.join(ws, 'room', platform);

			const userFields = await client.redis.hkeys(userHashKey('room', 'alice'));
			const instanceId = userFields[0];

			// HPTTL returns an array (one entry per requested field).
			const userFieldTtl = await client.redis.hpttl(
				userHashKey('room', 'alice'), 'FIELDS', 1, instanceId
			);
			expect(Array.isArray(userFieldTtl)).toBe(true);
			expect(userFieldTtl[0]).toBeGreaterThan(0);
			expect(userFieldTtl[0]).toBeLessThanOrEqual(120_000);

			const topicFieldTtl = await client.redis.hpttl(
				topicHashKey('room'), 'FIELDS', 1, 'alice'
			);
			expect(topicFieldTtl[0]).toBeGreaterThan(0);
			expect(topicFieldTtl[0]).toBeLessThanOrEqual(120_000);

			// Whole-key TTL is NOT set in Design G - per-field TTLs auto-expire
			// fields field-by-field, and the key implicitly disappears when its
			// last field expires.
			expect(await client.redis.ttl(topicHashKey('room'))).toBe(-1);
			expect(await client.redis.ttl(userHashKey('room', 'alice'))).toBe(-1);
		});

		it('LEAVE removes the user from both hashes when the last instance disconnects', async () => {
			const presence = makeTracker();
			const ws = mockWs({ id: 'alice', name: 'Alice' });
			await presence.join(ws, 'room', platform);

			expect(await client.redis.exists(topicHashKey('room'))).toBe(1);
			expect(await client.redis.exists(userHashKey('room', 'alice'))).toBe(1);

			await presence.leave(ws, platform);

			// Both keys gone. HDEL'ing the last field deletes the hash key.
			expect(await client.redis.exists(topicHashKey('room'))).toBe(0);
			expect(await client.redis.exists(userHashKey('room', 'alice'))).toBe(0);
		});
	});

	describe('leaveAll across multiple topics (one connection, many topics)', () => {
		it('removes the connection from every topic it held on disconnect', async () => {
			const presence = makeTracker();
			const ws = mockWs({ id: 'alice', name: 'Alice' });
			const topics = ['room-a', 'room-b', 'room-c', 'room-d'];

			for (const topic of topics) {
				await presence.join(ws, topic, platform);
			}
			for (const topic of topics) {
				expect(await client.redis.exists(topicHashKey(topic))).toBe(1);
				expect(await client.redis.exists(userHashKey(topic, 'alice'))).toBe(1);
			}

			// leave() with no topic runs leaveAll: one batched LEAVE_SCRIPT
			// pipeline across every topic the connection held. On a cluster the
			// topics span slots, so this exercises the multi-slot pipeline path
			// (each eval's two keys still co-locate via the {topic} hash tag).
			await presence.leave(ws, platform);

			for (const topic of topics) {
				expect(await client.redis.exists(topicHashKey(topic))).toBe(0);
				expect(await client.redis.exists(userHashKey(topic, 'alice'))).toBe(0);
				expect(await presence.count(topic)).toBe(0);
			}
		});
	});

	describe('JOIN_SCRIPT atomic semantics', () => {
		it('returns wasEmpty=1 on first instance and 0 on subsequent', async () => {
			const presence = makeTracker();

			// First join (alice) - script returns 1, broadcast fires.
			const wsA = mockWs({ id: 'alice', name: 'Alice' });
			await presence.join(wsA, 'room', platform);
			presence.flushDiffs();
			expect(joinDiffsFor(platform, 'alice')).toHaveLength(1);
			platform.reset();

			// Plant a second instance's field directly to simulate cross-instance.
			await client.redis.hset(userHashKey('room', 'alice'), 'other-instance', String(Date.now()));

			// A fresh tracker on a "third instance" joining alice sees live fields
			// and returns 0; presence.join should NOT broadcast a join diff
			// for cross-instance idempotency.
			const presence2 = makeTracker();
			const wsA2 = mockWs({ id: 'alice', name: 'Alice' });
			await presence2.join(wsA2, 'room', platform);
			presence2.flushDiffs();
			// Locally, the tracker still broadcasts a join (its own state went from
			// empty to one user via the open-handler path). Verify via Redis state:
			// the per-user hash now has THREE instances for alice.
			const userFields = await client.redis.hkeys(userHashKey('room', 'alice'));
			expect(userFields).toHaveLength(3);
			expect(userFields).toContain('other-instance');
		});

		it('count returns 0 for an unknown topic', async () => {
			const presence = makeTracker();
			expect(await presence.count('does-not-exist')).toBe(0);
		});

		it('list and count read the per-topic hash directly', async () => {
			const presence = makeTracker();
			await presence.join(mockWs({ id: 'alice', name: 'Alice' }), 'room', platform);
			await presence.join(mockWs({ id: 'bob', name: 'Bob' }), 'room', platform);

			expect(await presence.count('room')).toBe(2);
			const list = await presence.list('room');
			expect(list).toHaveLength(2);
			const ids = list.map((u) => u.id).sort();
			expect(ids).toEqual(['alice', 'bob']);
		});
	});

	describe('LEAVE_SCRIPT cross-instance behavior', () => {
		it('user present on another instance suppresses the leave broadcast', async () => {
			const presence = makeTracker();
			const ws = mockWs({ id: 'alice', name: 'Alice' });
			await presence.join(ws, 'room', platform);

			// Simulate a second instance: plant its field on the per-user hash AND
			// the per-topic hash. (Real cross-instance JOIN_SCRIPT would do both.)
			await client.redis.hset(userHashKey('room', 'alice'), 'other-instance', String(Date.now()));

			platform.reset();
			await presence.leave(ws, platform);
			presence.flushDiffs();

			// LEAVE_SCRIPT saw other-instance still there -> returned 0
			// -> no leave broadcast.
			expect(leaveDiffsFor(platform, 'alice')).toHaveLength(0);

			// other-instance's field remains. The per-topic hash still has alice
			// (we did not HDEL it).
			expect(await client.redis.hexists(userHashKey('room', 'alice'), 'other-instance')).toBe(1);
			expect(await client.redis.hexists(topicHashKey('room'), 'alice')).toBe(1);
		});

		it('an expired membership of another instance does not suppress the leave', async () => {
			const presence = makeTracker();
			const ws = mockWs({ id: 'alice', name: 'Alice' });
			await presence.join(ws, 'room', platform);
			await client.redis.hset(userHashKey('room', 'alice'), 'dead-instance', String(Date.now()));
			await client.redis.hpexpire(userHashKey('room', 'alice'), 100, 'FIELDS', 1, 'dead-instance');
			// Past the field's TTL, but usually before the server's background
			// expiry has reclaimed it, so HLEN would still count it.
			await waitRedisMs(client, 150);

			platform.reset();
			await presence.leave(ws, platform);
			presence.flushDiffs();

			expect(leaveDiffsFor(platform, 'alice')).toHaveLength(1);
			expect(await client.redis.hexists(topicHashKey('room'), 'alice')).toBe(0);
		});

		it('the broadcast suppression scales to many cross-instance fields without scanning', async () => {
			const presence = makeTracker();
			const ws = mockWs({ id: 'alice', name: 'Alice' });
			await presence.join(ws, 'room', platform);

			// Plant fields for unrelated users on the per-topic hash.
			const pipe = client.redis.pipeline();
			for (let i = 0; i < 5000; i++) {
				pipe.hset(topicHashKey('room'), 'noise-' + i, JSON.stringify({ data: { id: 'n' + i }, ts: Date.now() }));
			}
			await pipe.exec();
			expect(await client.redis.hlen(topicHashKey('room'))).toBe(5001);

			platform.reset();
			await presence.leave(ws, platform);
			presence.flushDiffs();

			expect(leaveDiffsFor(platform, 'alice')).toHaveLength(1);
			// Run the same script for another last owner. Reject a roster scan
			// inside Lua even when it finishes faster than a network round trip.
			// Iterating a single user's instance hash remains legal.
			const guardedLeave = `
local call = redis.call
local scans = { HKEYS=true, HVALS=true, HGETALL=true, HSCAN=true }
local redis = { call = function(cmd, key, ...)
  assert(key ~= KEYS[2] or not scans[string.upper(cmd)], 'leave scanned the topic roster')
  return call(cmd, key, ...)
end }
${LEAVE_SCRIPT}`;
			const user = userHashKey('room', 'bob');
			const topic = topicHashKey('room');
			await client.redis.hset(user, 'instance', '1');
			await client.redis.hset(topic, 'bob', JSON.stringify({ data: { id: 'bob' } }));
			expect(await evalCached(client.redis, guardedLeave, 3, user, topic,
				client.key('presence:pending:{room}'), 'instance', 'bob',
				client.key('presence:events:room'), JSON.stringify({ key: 'bob' }))).toBe(1);
			expect(await client.redis.hlen(topic)).toBe(5000);
		});
	});

	describe('multi-tab dedup (Redis-side)', () => {
		it('two tabs same user produce ONE per-topic field and ONE per-user instance entry', async () => {
			const presence = makeTracker();
			await presence.join(mockWs({ id: 'alice', name: 'Alice' }), 'room', platform);
			presence.flushDiffs();
			const joinsBefore = joinDiffsFor(platform, 'alice').length;

			await presence.join(mockWs({ id: 'alice', name: 'Alice' }), 'room', platform);
			presence.flushDiffs();
			const joinsAfter = joinDiffsFor(platform, 'alice').length;
			expect(joinsAfter).toBe(joinsBefore);

			expect(await presence.count('room')).toBe(1);
			expect(await client.redis.hlen(topicHashKey('room'))).toBe(1);
			expect(await client.redis.hlen(userHashKey('room', 'alice'))).toBe(1);
		});

		it('closing the last tab removes the entries from both hashes and broadcasts a leave', async () => {
			const presence = makeTracker();
			const ws1 = mockWs({ id: 'alice', name: 'Alice' });
			const ws2 = mockWs({ id: 'alice', name: 'Alice' });
			await presence.join(ws1, 'room', platform);
			await presence.join(ws2, 'room', platform);

			platform.reset();
			await presence.leave(ws1, platform);
			presence.flushDiffs();
			expect(leaveDiffsFor(platform, 'alice')).toHaveLength(0);

			await presence.leave(ws2, platform);
			presence.flushDiffs();
			expect(leaveDiffsFor(platform, 'alice')).toHaveLength(1);
			expect(await presence.count('room')).toBe(0);
			expect(await client.redis.exists(topicHashKey('room'))).toBe(0);
			expect(await client.redis.exists(userHashKey('room', 'alice'))).toBe(0);
		});
	});

	describe('per-field HPEXPIRE staleness (real Redis 7.4 field expiry)', () => {
		it('a field whose owning instance stops heartbeating disappears from list() and count()', async () => {
			const presence = makeTracker({ ttlSeconds: 5, heartbeat: 1000 });
			await presence.join(mockWs({ id: 'alice', name: 'Alice' }), 'room', platform);

			// Plant a stale instance entry directly with a 500ms TTL.
			await client.redis.hset(userHashKey('room', 'ghost'), 'dead-instance', String(Date.now()));
			await client.redis.hpexpire(userHashKey('room', 'ghost'), 500, 'FIELDS', 1, 'dead-instance');
			await client.redis.hset(topicHashKey('room'), 'ghost', JSON.stringify({ data: { id: 'ghost' }, ts: Date.now() }));
			await client.redis.hpexpire(topicHashKey('room'), 500, 'FIELDS', 1, 'ghost');

			// Before expiry: ghost is present.
			expect(await presence.count('room')).toBe(2);
			expect((await presence.list('room')).map((u) => u.id).sort()).toEqual(['alice', 'ghost']);

			// Wait past the TTL on Redis's OWN clock (TIME), where the
			// HPEXPIRE deadline lives - immune to host/VM clock drift. No
			// application-side cleanup needed - Redis expires the ghost field
			// by background task.
			await waitRedisMs(client, 700);

			expect(await presence.count('room')).toBe(1);
			expect((await presence.list('room')).map((u) => u.id)).toEqual(['alice']);
		});

		it('JOIN_SCRIPT keeps the newer-ts entry when two instances both write the same userKey', async () => {
			const presence = makeTracker();
			await presence.join(mockWs({ id: 'alice', name: 'Alice (older)' }), 'room', platform);

			// Pretend a second instance wrote a newer entry directly. JOIN_SCRIPT
			// uses HGET + ts-compare to keep the newer value on the topic hash.
			const newerTs = Date.now() + 1000;
			await client.redis.hset(
				topicHashKey('room'),
				'alice',
				JSON.stringify({ data: { id: 'alice', name: 'Alice (newer)' }, ts: newerTs })
			);

			// Now run a JOIN_SCRIPT-eq path with an OLDER ts. The script must
			// NOT overwrite. Use presence.join with a fresh tracker that thinks
			// it has older data (simulate via a tab-rejoin with same user).
			const wsOld = mockWs({ id: 'alice', name: 'Alice (older still)' });
			// Force the join's ts to be older than newerTs by issuing it now
			// (Date.now() < newerTs by ~1s). The join's ts is whatever Date.now()
			// returns inside join(), which is "now" -- still < newerTs.
			await presence.join(wsOld, 'room', platform);

			const list = await presence.list('room');
			expect(list).toHaveLength(1);
			expect(list[0].name).toBe('Alice (newer)');
		});
	});

	describe('keyspace-notification cleanup (real del on topic-hash expiry)', () => {
		it('emits an empty snapshot to local subscribers when a topic empties via field TTL', async () => {
			// The cleanup psubscribes `__keyevent@*__:del` - key deletion is the
			// generic (`g`) class on BOTH Redis 7.4 and Valkey 9.0, so one flag
			// works everywhere. (The hash-field-expiry event `hexpired` is class
			// `h` on Redis but `x` on Valkey, which is why we key on the deletion.)
			// Keyspace notifications are per-node, so enable them on every master:
			// on a cluster the del fires on whichever node owns presence:topic:{room}
			// and the tracker psubscribes every master to catch it.
			await setBackendConfig(client, 'notify-keyspace-events', 'Eg');

			const presence = makeTracker({ keyspaceNotifications: true });
			await presence.join(mockWs({ id: 'alice', name: 'Alice' }), 'room', platform);

			// Force the topic field to expire shortly - as if the presenting
			// instance stopped heartbeating. Its lapse removes the per-topic hash's
			// last field, so the server deletes the key, fires a `del` keyevent, and
			// the cleanup emits an empty snapshot to this instance's subscribers.
			await client.redis.hpexpire(topicHashKey('room'), 300, 'FIELDS', 1, 'alice');

			await waitRedisMs(client, 500); // past the TTL on the server's own clock
			await wait(300); // del delivery + the async existence re-check + the emit

			const emptyStates = platform.published.filter(
				(p) =>
					p.event === 'state' &&
					p.topic === '__presence:room' &&
					p.data &&
					Object.keys(p.data).length === 0
			);
			expect(emptyStates.length).toBeGreaterThan(0);
			// And the topic hash is genuinely gone (the cleanup did not fire on a
			// still-populated key).
			expect(await client.redis.exists(topicHashKey('room'))).toBe(0);
		});
	});

	describe('keyspace notification setting check', () => {
		it('reports a server whose flags cannot deliver the deletion the cleanup listens for', async () => {
			const sink = captureRegistered();
			try {
				await setBackendConfig(client, 'notify-keyspace-events', 'Kg');
				const presence = makeTracker({ keyspaceNotifications: true });
				await presence.join(mockWs({ id: 'alice', name: 'Alice' }), 'room', platform);
				await wait(200);
				const reports = sink.records.filter((r) => r.event === 'redis.presence.keyspace-events.off');
				expect(reports.length).toBeGreaterThan(0);
				expect(reports[0].attributes.flags).not.toContain('E');
			} finally {
				sink.stop();
				await setBackendConfig(client, 'notify-keyspace-events', 'Eg');
			}
		});

		it('stays quiet when the flags deliver it', async () => {
			await setBackendConfig(client, 'notify-keyspace-events', 'Eg');
			const sink = captureRegistered();
			try {
				const presence = makeTracker({ keyspaceNotifications: true });
				await presence.join(mockWs({ id: 'alice', name: 'Alice' }), 'room', platform);
				await wait(200);
				expect(sink.records.filter((r) => r.event === 'redis.presence.keyspace-events.off')).toEqual([]);
			} finally {
				sink.stop();
			}
		});
	});

	describe('cross-instance via two presence trackers', () => {
		it('user present on instance B keeps surviving after instance A leave', async () => {
			const platformA = mockPlatform();
			const platformB = mockPlatform();
			const trackerA = makeTracker();
			const trackerB = makeTracker();

			const wsA = mockWs({ id: 'alice', name: 'Alice' });
			const wsB = mockWs({ id: 'alice', name: 'Alice' });

			await trackerA.join(wsA, 'room', platformA);
			await trackerB.join(wsB, 'room', platformB);

			await trackerA.leave(wsA, platformA);

			const list = await trackerB.list('room');
			expect(list).toHaveLength(1);
			expect(list[0]).toEqual({ id: 'alice', name: 'Alice' });
			expect(await trackerB.count('room')).toBe(1);
		});

		it('leave broadcasts only fire once both instances disconnect', async () => {
			const platformA = mockPlatform();
			const platformB = mockPlatform();
			const trackerA = makeTracker();
			const trackerB = makeTracker();

			const wsA = mockWs({ id: 'alice', name: 'Alice' });
			const wsB = mockWs({ id: 'alice', name: 'Alice' });

			await trackerA.join(wsA, 'room', platformA);
			await trackerB.join(wsB, 'room', platformB);
			platformA.reset();
			platformB.reset();

			await trackerA.leave(wsA, platformA);
			trackerA.flushDiffs();
			expect(leaveDiffsFor(platformA, 'alice')).toHaveLength(0);

			await trackerB.leave(wsB, platformB);
			trackerB.flushDiffs();
			expect(leaveDiffsFor(platformB, 'alice')).toHaveLength(1);
		});
	});

	describe('concurrent joins (atomicity under parallel EVAL)', () => {
		it('100 distinct users joining in parallel all land in one per-topic hash with no loss', async () => {
			const presence = makeTracker();
			const N = 100;
			const wss = Array.from({ length: N }, (_, i) =>
				mockWs({ id: `u${i}`, name: `User ${i}` })
			);

			await Promise.all(wss.map((ws) => presence.join(ws, 'room', platform)));

			const fields = await client.redis.hkeys(topicHashKey('room'));
			expect(fields).toHaveLength(N);
			expect(await presence.count('room')).toBe(N);
		});
	});

	describe('heartbeat (HPEXPIRE refresh, real Redis 7.4 timing)', () => {
		it('keeps refreshing a remote observer until the owner stops, without renewing its membership', async () => {
			const owner = makeTracker({ heartbeat: 100, ttlSeconds: 1 });
			const watcher = makeTracker({ heartbeat: 100, ttlSeconds: 1 });
			const remote = mockPlatform();
			await watcher.sync(mockWs({ id: 'observer' }), 'room', remote);
			await owner.join(mockWs({ id: 'alice', name: 'Alice' }), 'room', platform);
			const received = () => remote.published.filter(frame =>
				frame.event === 'heartbeat' && frame.topic === '__presence:room' && frame.data.alice?.name === 'Alice');
			await expect.poll(() => received().length, { timeout: 5000 }).toBeGreaterThanOrEqual(3);
			owner.destroy();
			await expect.poll(() => watcher.count('room'), { timeout: 5000 }).toBe(0);
			const last = received().length;
			await new Promise(resolve => setTimeout(resolve, 300));
			expect(received()).toHaveLength(last);
		});

		it('refreshes per-field TTL across every topic a multi-topic connection holds', async () => {
			// One connection on several topics. The heartbeat refreshes per-field
			// TTLs across all of them every tick; on a cluster those topics span
			// slots, so a topic whose HPEXPIRE was silently dropped (a multi-slot
			// pipeline delivered to one node) would expire and count() -> 0.
			const presence = makeTracker({ ttlSeconds: 2, heartbeat: 250 });
			const ws = mockWs({ id: 'alice', name: 'Alice' });
			const topics = ['hb-a', 'hb-b', 'hb-c', 'hb-d'];
			for (const topic of topics) await presence.join(ws, topic, platform);

			// Wait past the 2s ttl on Redis's OWN clock (TIME), where the
			// per-field deadlines decay: only continuous cross-node refresh
			// keeps the fields alive this long, and the backend-clock wait
			// guarantees the window really elapsed despite host/VM drift.
			await waitRedisMs(client, 2400);

			for (const topic of topics) {
				expect(await presence.count(topic)).toBe(1);
			}
		});


		it('per-field TTL is refreshed by the heartbeat tick before it would expire', async () => {
			// ttlSeconds:3s + heartbeat:300ms means the heartbeat fires ~10x per ttl
			// window. After 700ms the per-field HPTTL must still be > 1s.
			const presence = makeTracker({ ttlSeconds: 3, heartbeat: 300 });
			await presence.join(mockWs({ id: 'alice', name: 'Alice' }), 'room', platform);

			// Decay the window on Redis's OWN clock so the HPTTL math below
			// holds regardless of host/VM clock drift.
			await waitRedisMs(client, 700);

			const topicTtl = await client.redis.hpttl(
				topicHashKey('room'), 'FIELDS', 1, 'alice'
			);
			// Generous lower bound: 1000ms remaining means the heartbeat re-
			// applied HPEXPIRE since the original 3s would have decayed to ~2.3s.
			expect(topicTtl[0]).toBeGreaterThan(1000);

			const userFields = await client.redis.hkeys(userHashKey('room', 'alice'));
			const userTtl = await client.redis.hpttl(
				userHashKey('room', 'alice'), 'FIELDS', 1, userFields[0]
			);
			expect(userTtl[0]).toBeGreaterThan(1000);
		});

		it('heartbeat does NOT re-HSET data fields (would clear HPEXPIRE TTL on Redis 7.4+)', async () => {
			// Probe by watching the field value across two heartbeat ticks.
			// If heartbeat did HSET, Redis 7.4 would clear the per-field TTL
			// and we would see HPTTL = -1 immediately after the tick. Instead
			// the TTL stays above zero (only HPEXPIRE refreshes are issued).
			const presence = makeTracker({ ttlSeconds: 60, heartbeat: 100 });
			await presence.join(mockWs({ id: 'alice', name: 'Alice' }), 'room', platform);

			await wait(250); // 2-3 heartbeat ticks

			const topicTtl = await client.redis.hpttl(
				topicHashKey('room'), 'FIELDS', 1, 'alice'
			);
			expect(topicTtl[0]).toBeGreaterThan(0);
			expect(topicTtl[0]).toBeLessThanOrEqual(60_000);
		});
	});

	describe('clear', () => {
		it('SCAN+UNLINK wipes both per-topic and per-user hashes under the client prefix', async () => {
			const presence = makeTracker();
			await presence.join(mockWs({ id: 'alice', name: 'Alice' }), 'room-a', platform);
			await presence.join(mockWs({ id: 'bob', name: 'Bob' }), 'room-b', platform);

			// Plant an outsider key that should NOT be touched by clear().
			const outsiderKey = 'inttest-presence-outsider:should-survive';
			await client.redis.set(outsiderKey, 'untouched');

			await presence.clear();

			expect(await presence.count('room-a')).toBe(0);
			expect(await presence.count('room-b')).toBe(0);
			expect(await client.redis.exists(userHashKey('room-a', 'alice'))).toBe(0);
			expect(await client.redis.exists(userHashKey('room-b', 'bob'))).toBe(0);
			expect(await client.redis.get(outsiderKey)).toBe('untouched');

			await client.redis.unlink(outsiderKey);
		});
	});

	describe('cross-instance receiver routes events through the diff buffer', () => {
		it('a remote join lands as diff (not as legacy join/updated/leave events)', async () => {
			// The wire shape on `__presence:{topic}` is state /
			// diff / heartbeat. The cross-instance `presence:events:
			// {topic}` channel still carries internal 'join'/'leave'/'updated'
			// envelopes between instances; the receiver MUST translate into
			// bufferDiff so observers on the remote instance see the diff
			// shape, never the legacy names.
			const platformA = mockPlatform();
			const platformB = mockPlatform();
			const trackerA = makeTracker();
			const trackerB = makeTracker();

			// Bring B's subscriber up so it receives A's broadcast.
			const wsBrun = mockWs({ id: 'b-bootstrap', name: 'BBoot' });
			await trackerB.join(wsBrun, 'room', platformB);
			platformB.reset();

			const N = 10;
			const wssA = Array.from({ length: N }, (_, i) =>
				mockWs({ id: `u${i}`, name: `User ${i}` })
			);
			await Promise.all(wssA.map((ws) => trackerA.join(ws, 'room', platformA)));

			await wait(150);
			trackerB.flushDiffs();

			const diffFrames = platformB.published.filter((p) => p.event === 'diff');
			const legacy = platformB.published.filter(
				(p) => p.event === 'join' || p.event === 'updated' || p.event === 'leave' || p.event === 'list'
			);
			expect(legacy).toHaveLength(0);

			const allJoinKeys = new Set();
			for (const f of diffFrames) {
				if (f.data && f.data.joins) {
					for (const k of Object.keys(f.data.joins)) allJoinKeys.add(k);
				}
			}
			for (let i = 0; i < N; i++) {
				expect(allJoinKeys.has(`u${i}`)).toBe(true);
			}
			expect(diffFrames.length).toBeLessThanOrEqual(N);
		});
	});

	describe('field-level update - real Lua + real cross-instance pub/sub', () => {
		it('UPDATE_SCRIPT merges a durable field into the per-topic hash value', async () => {
			const presence = makeTracker();
			const ws = mockWs({ id: 'alice', name: 'Alice' });
			await presence.join(ws, 'room', platform);
			await presence.update(ws, 'room', { color: 'red' }, platform);

			const parsed = JSON.parse(await client.redis.hget(topicHashKey('room'), 'alice'));
			expect(parsed.data).toEqual({ id: 'alice', name: 'Alice' });
			expect(parsed.fields).toEqual({ color: 'red' });
			expect(typeof parsed.ts).toBe('number');
		});

		it('distinguishes array and object updates even with matching keys', async () => {
			const tracker = makeTracker(), ws = mockWs({ id: 'alice' });
			await tracker.join(ws, 'room', platform);
			const before = { a: [], b: {}, c: { 0: 'a' }, d: { length: 1 } };
			const after = { a: {}, b: [], c: ['a'], d: ['different'] };
			await tracker.update(ws, 'room', before, platform);
			tracker.flushDiffs();
			platform.reset();
			await tracker.update(ws, 'room', after, platform);
			tracker.flushDiffs();
			expect(await tracker.list('room')).toEqual([{ id: 'alice', ...after }]);
			expect(platform.published.at(-1).data.updates.alice).toEqual(after);
		});

		it('keeps an object selected by a second tab after the array tab leaves', async () => {
			const tracker = makeTracker({ select: u => u.profile });
			const first = mockWs({ profile: { id: 'alice', roles: [] } });
			const second = mockWs({ profile: { id: 'alice', roles: {} } });
			await tracker.join(first, 'room', platform);
			await tracker.join(second, 'room', platform);
			expect(platform.sent.at(-1).data.alice).toEqual({ id: 'alice', roles: {} });
			await tracker.leave(first, platform, 'room');
			expect(await tracker.list('room')).toEqual([{ id: 'alice', roles: {} }]);
		});

		it('snapshots mutable field values before buffering and comparing another update', async () => {
			const tracker = makeTracker({ topicThrottle: 1000 }), ws = mockWs({ id: 'alice' });
			await tracker.join(ws, 'room', platform);
			tracker.flushDiffs();
			const prefs = { chosen: [] };
			const pending = tracker.update(ws, 'room', { prefs }, platform);
			prefs.chosen.push('red');
			await pending;
			tracker.flushDiffs();
			expect(platform.published.at(-1).data.updates.alice).toEqual({ prefs: { chosen: [] } });
			await tracker.update(ws, 'room', { prefs }, platform);
			expect(await tracker.list('room')).toEqual([{ id: 'alice', prefs }]);
			tracker.flushDiffs();
			platform.reset();
			await tracker.update(ws, 'room', { prefs: structuredClone(prefs) }, platform);
			tracker.flushDiffs();
			expect(platform.published).toEqual([]);
		});

		it('keeps split surrogate member keys distinct through deduplication and erasure', async () => {
			const tracker = makeTracker({ binary: false }), peer = makeTracker({ binary: false });
			const ids = ['sam\ud83d', 'sam\ude00', 'sam\ufffd', 'sam\ud83d\ude00'];
			const escaped = '__conn:json:' + Buffer.from(JSON.stringify(ids[0])).toString('base64url');
			ids.push(escaped);
			for (const [i, id] of ids.entries()) {
				const ws = mockWs({ id });
				await tracker.join(ws, 'room', platform);
				await tracker.update(ws, 'room', { color: i }, platform);
			}
			await peer.join(mockWs({ id: ids[0] }), 'room', platform);
			const state = platform.sent.at(-1).data;
			expect(Object.keys(state)).toHaveLength(ids.length);
			expect(state[escaped]).toEqual({ id: ids[0], color: 0 });
			expect(state['__conn:user:' + escaped]).toEqual({ id: escaped, color: 4 });
			expect(state[ids[2]]).toEqual({ id: ids[2], color: 2 });
			expect(await peer.count('room')).toBe(ids.length);
			expect(await peer.purgeUser(null, ids[0])).toBe(1);
			expect(await peer.purgeUser(null, ids[0])).toBe(0);
			const survivors = ids.map((id, color) => ({ id, color })).slice(1);
			expect(await tracker.list('room')).toHaveLength(survivors.length);
			expect(await tracker.list('room')).toEqual(expect.arrayContaining(survivors));
		});

		it('persists 70000 changed fields in one bounded update and keeps unrelated values', async () => {
			const tracker = makeTracker({ maxFieldsBytes: 1 << 20, maxTotalFieldsBytes: 1 << 20 });
			const ws = mockWs({ id: 'alice' });
			await tracker.join(ws, 'room', platform);
			await tracker.update(ws, 'room', { keep: 'first' }, platform);
			const patch = Object.create(null);
			for (let i = 0; i < 70000; i++) patch['k' + i] = 1;
			expect(Buffer.byteLength(JSON.stringify(patch))).toBe(758891);
			await tracker.update(ws, 'room', patch, platform);
			const row = JSON.parse(await client.redis.hget(topicHashKey('room'), 'alice'));
			expect(Object.keys(row.fields).length).toBe(70001);
			expect(row.fields.keep).toBe('first');
			expect(Object.keys(patch).every(k => row.fields[k] === 1)).toBe(true);
		});

		it('updates a spaced string containing a comma without swallowing the next field', async () => {
			const tracker = makeTracker(), ws = mockWs({ id: 'alice' });
			const topic = topicHashKey('room');
			await tracker.join(ws, 'room', platform);
			const raw = await client.redis.hget(topic, 'alice');
			await client.redis.hset(topic, 'alice', raw.slice(0, -1) + ',"fields":{"badge": "a,b","color":"red"}}');
			await tracker.update(ws, 'room', { badge: 'gold' }, platform);
			expect(await tracker.list('room')).toEqual([{ id: 'alice', badge: 'gold', color: 'red' }]);
		});

		it('matches equivalent escaped field names without confusing a literal backslash', async () => {
			const tracker = makeTracker(), ws = mockWs({ id: 'alice' });
			const topic = topicHashKey('room');
			await tracker.join(ws, 'room', platform);
			const key = 'x/\ud83d\ude00\ud83d', literal = 'x/\\ud83d\\ude00\\ud83d';
			const encoded = JSON.stringify({ data: { id: 'alice' }, ts: 1, fields: { [key]: 'old', [literal]: 'literal' } });
			await client.redis.hset(topic, 'alice', encoded.replace(JSON.stringify(key), '"\\u0078\\/\\uD83D\\uDE00\\uD83D"'));
			await tracker.update(ws, 'room', { [key]: 'new' }, platform);
			const raw = await client.redis.hget(topic, 'alice');
			expect(raw).not.toContain('"old"');
			expect(JSON.parse(raw).fields).toEqual({ [key]: 'new', [literal]: 'literal' });
		});

		it('keeps formatted fields and unknown outer members across rejoin, update and restore', async () => {
			const tracker = makeTracker(), ws = mockWs({ id: 'alice' }), second = mockWs({ id: 'alice', name: 'New' });
			const topic = topicHashKey('room');
			await tracker.join(ws, 'room', platform);
			const fields = { badge: 'a,b', keep: ['\ud83d', [], 0.1234567890123456] };
			const extra = { v: 2, other: { fields: [], n: Number.MAX_SAFE_INTEGER } };
			const row = { data: { id: 'alice' }, ts: 1, fields, ...extra };
			await client.redis.hset(topic, 'alice', ' \n' + JSON.stringify(row, null, '\t') + '\r\n');
			await tracker.join(second, 'room', platform);
			expect(await tracker.list('room')).toEqual([{ id: 'alice', name: 'New', ...fields }]);
			await tracker.update(second, 'room', { badge: 'gold' }, platform);
			await tracker.leave(second, platform, 'room');
			expect(JSON.parse(await client.redis.hget(topic, 'alice'))).toEqual({
				...row, ts: expect.any(Number), fields: { ...fields, badge: 'gold' }
			});
		});

		it.each(['null', '[1,2]', '"value"', 'false'])('replaces non-object fields %s and keeps unknown members', async fields => {
			const tracker = makeTracker(), ws = mockWs({ id: 'alice' });
			const topic = topicHashKey('room');
			await tracker.join(ws, 'room', platform);
			const raw = await client.redis.hget(topic, 'alice');
			await client.redis.hset(topic, 'alice', raw.slice(0, -1) + ',"fields":' + fields + ',"v":2}');
			await tracker.update(ws, 'room', { badge: 'gold' }, platform);
			expect(JSON.parse(await client.redis.hget(topic, 'alice'))).toEqual({
				data: { id: 'alice' }, ts: expect.any(Number), fields: { badge: 'gold' }, v: 2
			});
		});

		it('keeps arrays and full precision across tab changes and repairs a lost roster', async () => {
			const tracker = makeTracker({ heartbeat: 100, select: u => u.profile, binary: false });
			const data = { id: 'alice', roles: [], account: Number.MAX_SAFE_INTEGER, d: 0.1234567890123456 };
			const first = mockWs({ profile: data });
			const topic = topicHashKey('room'), pending = client.key('presence:pending:{room}');
			await tracker.join(first, 'room', platform);
			expect(await tracker.list('room')).toEqual([data]);
			const before = await client.redis.hget(pending, 'alice');
			await tracker.join(mockWs({ profile: data }), 'room', platform);
			expect(await client.redis.hget(pending, 'alice')).toBe(before);

			const fields = { badge: ['\ud83d', [], {}], details: { score: data.d, label: '"q"\\' } };
			await tracker.update(first, 'room', fields, platform);
			const newer = mockWs({ profile: { ...data, name: 'New\ud83d' } });
			await tracker.join(newer, 'room', platform);
			expect(await tracker.list('room')).toEqual([{ ...data, name: 'New\ud83d', ...fields }]);
			await tracker.leave(newer, platform, 'room');
			expect(await tracker.list('room')).toEqual([{ ...data, ...fields }]);
			await client.redis.del(topic, pending, userHashKey('room', 'alice'));
			await expect.poll(() => tracker.list('room'), { timeout: 5000 }).toEqual([{ ...data, ...fields }]);
			expect(JSON.parse(await client.redis.hget(pending, 'alice')).identity).toBe(JSON.stringify(data));
			await tracker.update(first, 'room', { badge: [], note: '\ude00' }, platform);
			expect(await tracker.list('room')).toEqual([{ ...data, ...fields, badge: [], note: '\ude00' }]);
		});

		it('merges escaped legacy field names and ignores nested names when replacing a field', async () => {
			const tracker = makeTracker(), ws = mockWs({ id: 'alice', name: 'Alice' });
			const topic = topicHashKey('room');
			await tracker.join(ws, 'room', platform);
			const legacy = { 'a/b': 'old', keep: { x: '"a/b":1' } };
			await evalCached(client.redis, next66.UPDATE_SCRIPT, 1, topic, 'alice', JSON.stringify(legacy), Date.now(), 60000, '0');
			const key = 'x"\\\0\ud83d';
			const nested = [{ 'a/b': [[], '\ud83d'], [key]: true }, '},"]\\'];
			await tracker.update(ws, 'room', { nested, 'a/b': [], [key]: { x: 1 } }, platform);
			await tracker.update(ws, 'room', { [key]: false }, platform);
			await tracker.update(ws, 'room', { 'a/b': 0.1234567890123456, omitted: undefined }, platform);
			const raw = await client.redis.hget(topic, 'alice');
			expect(JSON.parse(raw).fields).toEqual({ nested, 'a/b': 0.1234567890123456, [key]: false, keep: legacy.keep });
			expect(raw).not.toContain('"a\\/b":');
		});

		it('rejects malformed, trailing and non-object patches in UPDATE_SCRIPT without mutating Redis', async () => {
			const tracker = makeTracker(), ws = mockWs({ id: 'alice', name: 'Alice' });
			const topic = topicHashKey('room');
			const pending = client.key('presence:pending:{room}');
			await tracker.join(ws, 'room', platform);
			const badPatches = [
				'{"x":1',
				'{"x":1} trailing',
				'[1,2]',
				'{"x":1,}',
				'{"x":bad}',
				'{"x":01}',
				'{"x":[1,]}',
				'{"x":"\\z"}',
				'{"x":"\u0001"}',
				'"scalar"',
				'123',
				'null',
				''
			];
			const checkAllRejected = async () => {
				const beforeRow = await client.redis.hget(topic, 'alice');
				const beforeMeta = JSON.parse(await client.redis.hget(pending, 'alice'));
				for (const patch of badPatches) {
					expect(await evalCached(client.redis, UPDATE_SCRIPT, 1, topic, 'alice', patch, Date.now(), 60000, '0'), patch).toBe(0);
					expect(await client.redis.hget(topic, 'alice')).toBe(beforeRow);
					expect(await evalCached(client.redis, UPDATE_SCRIPT, 2, topic, pending, 'alice', patch, Date.now(), 60000, '0', beforeMeta.epoch), patch).toBe(0);
					expect(await client.redis.hget(topic, 'alice')).toBe(beforeRow);
					expect(JSON.parse(await client.redis.hget(pending, 'alice')).revision).toBe(beforeMeta.revision);
				}
			};
			// Both before any fields exist and after durable fields are already present.
			await checkAllRejected();
			await tracker.update(ws, 'room', { keep: 'ok' }, platform);
			await checkAllRejected();

			// Valid patches including lone surrogates, DEL byte, empty containers and outer whitespace still succeed.
			const meta = JSON.parse(await client.redis.hget(pending, 'alice'));
			const good = ' {"tag":"a\\ud83d\x7f","arr":[],"obj":{}} ';
			const later = meta.revision + 1000;
			expect(await evalCached(client.redis, UPDATE_SCRIPT, 2, topic, pending, 'alice', good, later, 60000, '0', meta.epoch)).toBe(later);
			// A clock that is behind does not take the number back.
			expect(await evalCached(client.redis, UPDATE_SCRIPT, 2, topic, pending, 'alice', good, meta.revision, 60000, '0', meta.epoch)).toBe(later + 1);
			expect(JSON.parse(await client.redis.hget(topic, 'alice')).fields).toEqual({ keep: 'ok', tag: 'a\ud83d\x7f', arr: [], obj: {} });

			// Duplicate keys and \u-escaped keys in existing fields cannot shadow a later single-key update.
			await client.redis.hset(topic, 'alice', JSON.stringify({ data: { id: 'alice' }, ts: Date.now() }));
			expect(await evalCached(client.redis, UPDATE_SCRIPT, 1, topic, 'alice', '{"a":1,"a":2}', Date.now(), 60000, '0')).toBe(1);
			expect(await evalCached(client.redis, UPDATE_SCRIPT, 1, topic, 'alice', '{"a":"updated"}', Date.now(), 60000, '0')).toBe(1);
			expect(JSON.parse(await client.redis.hget(topic, 'alice')).fields).toEqual({ a: 'updated' });

			// DEL (\x7f) and \u007f canonicalize identically in real Redis lua-cjson for both UPDATE_SCRIPT and sameIdentity.
			await client.redis.hset(topic, 'alice', '{"data":{"id":"alice"},"ts":10,"fields":{"k\\u007f":1}}');
			expect(await evalCached(client.redis, UPDATE_SCRIPT, 1, topic, 'alice', '{"k\x7f":2}', Date.now(), 60000, '0')).toBe(1);
			const rawDel = await client.redis.hget(topic, 'alice');
			expect(rawDel).not.toContain('k\\u007f');
			expect(JSON.parse(rawDel).fields).toEqual({ 'k\x7f': 2 });

			const userKey = userHashKey('room', 'alice');
			await client.redis.hset(userKey, 'inst', 'tok0');
			await client.redis.hset(topic, 'alice', '{"data":{"id":"a\\u007f"},"ts":10}');
			await client.redis.hset(pending, 'alice', JSON.stringify({ epoch: 'e-del', version: 1, committedVersion: 1, ts: 10, identity: '{"id":"a\x7f"}', revision: 1 }));
			const delJoin = await evalCached(client.redis, JOIN_SCRIPT, 3, userKey, topic, pending, 'inst', 'alice', '{"data":{"id":"a\x7f"},"ts":20}', 20, 60000, 'tok1', '0', '');
			expect(delJoin[6]).toBe(1);
		});

		it('handles deeply nested legacy-writer identities in bounded single-pass time', async () => {
			const nest = (depth, leaf) => '{"id":"alice","n":' + '{"a":'.repeat(depth) + leaf + '}'.repeat(depth) + '}';
			const userKey = userHashKey('room', 'alice');
			const topic = topicHashKey('room');
			const pending = client.key('presence:pending:{room}');
			for (const depth of [250, 500, 750]) {
				const sameA = nest(depth, '{"x":1,"y":[]}');
				const sameB = nest(depth, '{"y":[],"x":1}');
				const diff = nest(depth, '{"x":2,"y":[]}');
				let fastest = Infinity;
				// The best of three: a busy host can hold up any single round.
				for (let round = 0; round < 3; round++) {
					await client.redis.del(userKey, topic, pending);
					await client.redis.hset(userKey, 'inst', 'tok0');
					await client.redis.hset(topic, 'alice', '{"data":' + sameB + ',"ts":10}');
					await client.redis.hset(pending, 'alice', JSON.stringify({ epoch: 'e1', version: 1, committedVersion: 1, ts: 10, identity: sameA, revision: 1 }));
					const t0 = performance.now();
					const sameJoin = await evalCached(client.redis, JOIN_SCRIPT, 3, userKey, topic, pending, 'inst', 'alice', '{"data":' + sameA + ',"ts":20}', 20, 60000, 'tok1', '0', '');
					const sameFin = await evalCached(client.redis, FINALIZE_JOIN_SCRIPT, 3, userKey, topic, pending, 'inst', 'alice', 'tok1', 'e1', 2, sameA, 20, 60000, '0');
					await client.redis.hset(topic, 'alice', '{"data":' + diff + ',"ts":20}');
					const diffJoin = await evalCached(client.redis, JOIN_SCRIPT, 3, userKey, topic, pending, 'inst', 'alice', '{"data":' + sameA + ',"ts":30}', 30, 60000, 'tok2', '0', '');
					fastest = Math.min(fastest, performance.now() - t0);
					expect(sameJoin[6]).toBe(1);
					expect(sameFin[4]).toBe(20);
					expect(diffJoin[6]).toBe(21);
				}
				// Previously O(depth^2) blocked Redis for 13.7 / 46.3 / 110.3 ms per call; single-pass finishes 3 calls in a few ms.
				expect(fastest).toBeLessThan(200);
			}
			// Past the 1000-level cap, comparison bails out cleanly and fences rather than monopolizing Redis.
			const deepA = nest(1100, '1');
			const deepB = nest(1100, ' 1 ');
			await client.redis.del(userKey, topic, pending);
			await client.redis.hset(userKey, 'inst', 'tok0');
			await client.redis.hset(topic, 'alice', '{"data":' + deepB + ',"ts":10}');
			await client.redis.hset(pending, 'alice', JSON.stringify({ epoch: 'e1', version: 1, committedVersion: 1, ts: 10, identity: deepA, revision: 1 }));
			const t0 = performance.now();
			const cappedJoin = await evalCached(client.redis, JOIN_SCRIPT, 3, userKey, topic, pending, 'inst', 'alice', '{"data":' + deepA + ',"ts":20}', 20, 60000, 'tok1', '0', '');
			expect(cappedJoin[6]).toBe(2);
			expect(performance.now() - t0).toBeLessThan(50);
		});

		it('a transient-only update is never persisted to Redis', async () => {
			const presence = makeTracker({ transient: ['typing'] });
			const ws = mockWs({ id: 'alice', name: 'Alice' });
			await presence.join(ws, 'room', platform);
			await presence.update(ws, 'room', { typing: true }, platform);

			const parsed = JSON.parse(await client.redis.hget(topicHashKey('room'), 'alice'));
			expect(parsed.fields).toBeUndefined();
		});

		it('treats a selected user key containing glob characters literally', async () => {
			const p = mockPlatform(), tracker = makeTracker();
			const literal = 'alice*?[x]\\';
			await tracker.join(mockWs({ id: literal }), 'room', p);
			await tracker.join(mockWs({ id: 'alice1x' }), 'room', p);
			expect(await tracker.purgeUser(null, literal)).toBe(1);
			expect((await tracker.list('room')).map(row => row.id)).toEqual(['alice1x']);
		});

		it('retires erased tabs from both workers before the next roster heartbeat', async () => {
			const pa = mockPlatform(), pb = mockPlatform();
			const a = makeTracker({ heartbeat: 100 }), b = makeTracker({ heartbeat: 100 });
			const tab = mockWs({ id: 'alice', name: 'Alice' });
			await a.join(mockWs({ id: 'bob' }), 'room', pa);
			await b.join(mockWs({ id: 'eve' }), 'room', pb);
			await b.join(tab, 'room', pb);
			await vi.waitFor(() => {
				expect(pa.published.some(f => f.event === 'heartbeat' && f.data.alice?.name === 'Alice')).toBe(true);
			}, { timeout: 5000 });
			expect(await a.purgeUser(null, 'alice')).toBe(1);
			const observers = [pa, pb];
			await vi.waitFor(() => {
				for (const p of observers) expect(leaveDiffsFor(p, 'alice').at(-1)?.data.leaves.alice).toBeNull();
			}, { timeout: 5000 });
			const afterLeave = p => p.published.slice(p.published.indexOf(leaveDiffsFor(p, 'alice')[0]) + 1);
			await b.update(tab, 'room', { color: 'red' }, pb);
			await vi.waitFor(() => {
				for (const p of observers) {
					expect(afterLeave(p).filter(f => f.event === 'heartbeat' && f.data.eve).length).toBeGreaterThanOrEqual(3);
				}
			}, { timeout: 5000 });
			for (const p of observers) expect(JSON.stringify(afterLeave(p))).not.toContain('alice');
			expect(b._consistencyAuditor.runOnce()).toEqual([]);
			await b.join(mockWs({ id: 'alice', name: 'New' }), 'room', pb);
			await b.hooks.close(tab, { platform: pb });
			expect(await a.list('room')).toContainEqual({ id: 'alice', name: 'New' });
		});

		it('relays a cross-instance identity change and retains it in heartbeats', async () => {
			const pa = mockPlatform();
			const pb = mockPlatform();
			const a = makeTracker({ heartbeat: 100 });
			const b = makeTracker({ heartbeat: 100 });
			const alice = mockWs({ id: 'alice', name: 'Alice' });
			await a.join(alice, 'room', pa);
			await a.update(alice, 'room', { color: 'red' }, pa);
			a.flushDiffs();
			pa.reset();
			await wait(2);
			await b.join(mockWs({ id: 'alice', name: 'Albert' }), 'room', pb);
			const expected = { id: 'alice', name: 'Albert', color: 'red' };
			await vi.waitFor(() => {
				for (const p of [pa, pb]) {
					expect(joinDiffsFor(p, 'alice').some((f) => JSON.stringify(f.data.joins.alice) === JSON.stringify(expected))).toBe(true);
					expect(p.published.some((f) => f.event === 'heartbeat' && f.data.alice?.name === 'Albert' && f.data.alice.color === 'red')).toBe(true);
				}
			});
		});

		it.each([false, true])('retains peer identity after an older local tab leaves (all topics: %s)', async closeAll => {
			const pa = mockPlatform(), pb = mockPlatform();
			const a = makeTracker({ heartbeat: 100 }), b = makeTracker({ heartbeat: 100 });
			const first = mockWs({ id: 'alice', name: 'Old' });
			await a.join(first, 'room', pa);
			await a.join(mockWs({ id: 'alice', name: 'Old' }), 'room', pa);
			await a.update(first, 'room', { name: 'Badge', color: 'red' }, pa);
			await wait(2);
			await b.join(mockWs({ id: 'alice', name: 'New' }), 'room', pb);
			await vi.waitFor(() => expect(pa.published.some(frame => frame.event === 'heartbeat' && frame.data.alice?.name === 'Badge')).toBe(true));
			await a.leave(first, pa, closeAll ? undefined : 'room');
			await a.join(mockWs({ id: 'alice', name: 'New' }), 'room', pa);
			const stored = JSON.parse(await client.redis.hget(topicHashKey('room'), 'alice'));
			expect(stored.data).toEqual({ id: 'alice', name: 'New' });
			expect(stored.fields).toEqual({ name: 'Badge', color: 'red' });
			pa.reset(); pb.reset();
			await vi.waitFor(() => {
				for (const p of [pa, pb]) expect(p.published.some(frame => frame.event === 'heartbeat' && frame.data.alice?.name === 'Badge' && frame.data.alice.color === 'red')).toBe(true);
			});
		});

		it.each([
			{ selected: 'Old', local: true, peer: 'New', expected: 'New' },
			{ selected: 'Failed', local: true, peer: 'New', expected: 'New' },
			{ selected: 'Failed', local: false, expected: 'Old' },
			{ selected: 'Failed', local: true, fields: true, expected: 'Old' }
		])('compensates only a failed join own identity write: %j', async scenario => {
			const pa = mockPlatform(), pb = mockPlatform();
			const a = makeTracker({ heartbeat: 100 }), b = makeTracker();
			const peer = mockWs({ id: 'alice', name: 'Old' });
			await b.join(peer, 'room', pb);
			if (scenario.local) await a.join(mockWs({ id: 'alice', name: 'Old' }), 'room', pa);
			await b.update(peer, 'room', { color: 'blue' }, pb);
			const hgetall = client.redis.hgetall.bind(client.redis);
			let release, sawRead;
			const read = new Promise(resolve => { sawRead = resolve; });
			let hold = true;
			client.redis.hgetall = key => {
				if (hold && key === topicHashKey('room')) {
					hold = false; sawRead();
					return new Promise((resolve, reject) => { release = () => reject(new Error('snapshot unavailable')); });
				}
				return hgetall(key);
			};
			try {
				const pending = a.join(mockWs({ id: 'alice', name: scenario.selected }), 'room', pa).catch(error => error);
				await read;
				if (scenario.peer) await b.join(mockWs({ id: 'alice', name: scenario.peer }), 'room', pb);
				if (scenario.fields) await b.update(peer, 'room', { color: 'red' }, pb);
				release();
				expect(await pending).toMatchObject({ message: 'snapshot unavailable' });
				const expected = { id: 'alice', name: scenario.expected, color: scenario.fields ? 'red' : 'blue' };
				expect(await a.list('room')).toEqual([expected]);
				expect(await b.list('room')).toEqual([expected]);
				const [ttl] = await client.redis.hpttl(topicHashKey('room'), 'FIELDS', 1, 'alice');
				expect(ttl).toBeGreaterThan(0);
				if (scenario.local) {
					pa.reset();
					await vi.waitFor(() => expect(pa.published.some(frame => frame.event === 'heartbeat' && frame.data.alice?.name === expected.name && frame.data.alice.color === expected.color)).toBe(true));
				}
			} finally { client.redis.hgetall = hgetall; }
		});

		it.each(['delayed', 'newer', 'legacy-newer', 'legacy-older'])('compensates a failed join with overlapping %s field relays', async order => {
			const pa = mockPlatform(), pb = mockPlatform();
			const reader = { ...client };
			const delayed = holdFrames(reader, frame =>
				(frame.event === 'fields' && frame.payload.durable.badge === 'silver') ||
				(frame.event === 'updated' && frame.payload.data.name === 'New') ||
				(frame.event === 'fields' && frame.payload.transient.typing));
			const a = makeTracker({ heartbeat: 100, transient: ['typing'] }, reader), b = makeTracker();
			const peer = mockWs({ id: 'alice', name: 'Old' });
			await b.join(peer, 'room', pb);
			const local = mockWs({ id: 'alice', name: 'Old' });
			await a.join(local, 'room', pa);

			const redis = client.redis, hgetall = redis.hgetall.bind(redis);
			const command = evalCachedName(redis, ROLLBACK_JOIN_SCRIPT), rollback = redis[command].bind(redis);
			const writeLegacyBadge = badge => evalCached(redis, next66.UPDATE_SCRIPT, 1, topicHashKey('room'), 'alice', JSON.stringify({ badge }), Date.now(), 180000, '0');
			// Commit the peer's identity between reservation and the failure to read a snapshot.
			redis.hgetall = async key => {
				redis.hgetall = hgetall;
				expect(key).toBe(topicHashKey('room'));
				await b.join(mockWs({ id: 'alice', name: 'New' }), 'room', pb);
				throw new Error('snapshot unavailable');
			};
			let snapshot;
			redis[command] = async (...args) => {
				const result = await rollback(...args);
				if (order !== 'delayed') {
					if (order === 'newer') {
						await b.update(peer, 'room', { badge: 'gold', size: 2 }, pb);
					} else {
						if (order === 'legacy-newer') expect(await writeLegacyBadge('gold')).toBe(1);
						await redis.publish(client.key('presence:events:room'), JSON.stringify({
							instanceId: 'legacy', topic: 'room', event: 'fields', payload: { key: 'alice', durable: { badge: 'gold' }, transient: {} }
						}));
					}
					await vi.waitFor(() => {
						a.flushDiffs();
						expect(pa.published.some(frame => frame.event === 'diff' && frame.data.updates?.alice?.badge === 'gold')).toBe(true);
					});
				}
				snapshot = JSON.parse(result[0]);
				return result;
			};
			try {
				if (order === 'legacy-older') expect(await writeLegacyBadge('gold')).toBe(1);
				await b.update(peer, 'room', { color: 'blue', badge: 'silver', ...(order === 'delayed' && { typing: true }) }, pb);
				await expect(a.join(mockWs({ id: 'alice', name: 'Failed' }), 'room', pa)).rejects.toThrow('snapshot unavailable');
				expect(snapshot).toMatchObject({ data: { id: 'alice', name: 'New' }, fields: { color: 'blue', badge: 'silver' } });
				await expect.poll(() => delayed.frames.map(({ frame }) => frame.event)).toEqual(['fields', 'updated']);
				delayed.releaseAll();
				const expected = { id: 'alice', name: 'New', color: 'blue', badge: order === 'newer' || order === 'legacy-newer' ? 'gold' : 'silver', ...(order === 'newer' && { size: 2 }) };
				expect(await a.list('room')).toEqual([expected]);
				pa.reset();
				await vi.waitFor(() => expect(pa.published.findLast(frame => frame.event === 'heartbeat')?.data.alice).toEqual(expected));
				if (order === 'delayed') {
					// The peer persisted typing, but it is transient on this worker.
					await a.update(local, 'room', { typing: true }, pa);
					await expect.poll(() => delayed.frames.map(({ frame }) => frame.payload.transient)).toEqual([{ typing: true }]);
					delayed.releaseAll();
				}
			} finally {
				redis.hgetall = hgetall;
				redis[command] = rollback;
			}
		});

		it.each([false, true])('restores a lost JOIN reply without replacing newer peer data: %s', async peerWins => {
			const a = makeTracker(), b = makeTracker();
			const pa = mockPlatform(), pb = mockPlatform();
			const peer = mockWs({ id: 'alice', name: 'Old' });
			await b.join(peer, 'room', pb);
			await b.update(peer, 'room', { color: 'blue' }, pb);
			const command = evalCachedName(client.redis, JOIN_SCRIPT);
			const evaluate = client.redis[command].bind(client.redis);
			let lose = true;
			client.redis[command] = async (...args) => {
				const result = await evaluate(...args);
				if (lose) {
					lose = false;
					expect(JSON.parse(await client.redis.hget(topicHashKey('room'), 'alice')).data.name).toBe('Old');
					if (peerWins) await b.join(mockWs({ id: 'alice', name: 'New' }), 'room', pb);
					else await b.update(peer, 'room', { color: 'red' }, pb);
					throw new Error('JOIN reply lost');
				}
				return result;
			};
			try {
				await expect(a.join(mockWs({ id: 'alice', name: 'Failed' }), 'room', pa)).rejects.toThrow('JOIN reply lost');
				expect(await b.list('room')).toEqual([{ id: 'alice', name: peerWins ? 'New' : 'Old', color: peerWins ? 'blue' : 'red' }]);
				expect(await client.redis.hlen(userHashKey('room', 'alice'))).toBe(1);

			} finally { client.redis[command] = evaluate; }
		});

		it.each(['both-fail-older-first', 'both-fail-newer-first', 'rollback-before-finalize', 'finalize-before-rollback', 'newer-commits-first', 'fresh-incarnation'])('bounds concurrent identity recovery in real Lua: %s', async scenario => {
			const user = userHashKey('room', 'alice'), topic = topicHashKey('room'), pending = client.key('presence:pending:{room}');
			const ts = Date.now(), ttl = 60000;
			const operations = new Map();
			async function join(name) {
				const token = name + ':1';
				const result = await evalCached(client.redis, JOIN_SCRIPT, 3, user, topic, pending, name, 'alice', JSON.stringify({ data: { id: 'alice', name }, ts, identityToken: token }), ts, ttl, token);
				operations.set(name, { token, version: result[3], epoch: result[4] });
			}
			const finalize = name => {
				const op = operations.get(name);
				return evalCached(client.redis, FINALIZE_JOIN_SCRIPT, 3, user, topic, pending, name, 'alice', op.token, op.epoch, op.version, JSON.stringify({ id: 'alice', name }), ts, ttl);
			};
			const rollback = name => evalCached(client.redis, ROLLBACK_JOIN_SCRIPT, 3, user, topic, pending, name, 'alice', operations.get(name).token, '1', ttl);
			let expected;
			if (scenario.startsWith('both-fail')) {
				await join('Stable'); await finalize('Stable');
				await join('A'); await join('B');
				for (const name of scenario.endsWith('older-first') ? ['A', 'B'] : ['B', 'A']) await rollback(name);
				expected = 'Stable';
			} else {
				await join('A');
				if (scenario === 'fresh-incarnation') await evalCached(client.redis, LEAVE_SCRIPT, 3, user, topic, pending, 'A', 'alice');
				await join('B');
				if (scenario === 'rollback-before-finalize') {
					await rollback('B');
					expect(await makeTracker().list('room')).toEqual([]);
					expect(await makeTracker().count('room')).toBe(0);
					await finalize('A'); expected = 'A';
				} else if (scenario === 'finalize-before-rollback') {
					await finalize('A'); await rollback('B'); expected = 'A';
				} else {
					await finalize('B');
					if (scenario === 'fresh-incarnation') {
						await client.redis.hset(user, 'A', 'replacement');
						expect(await finalize('A')).toBeNull();
					} else await finalize('A');
					expected = 'B';
				}
			}
			const value = JSON.parse(await client.redis.hget(topic, 'alice'));
			expect(value.data.name).toBe(expected);
			expect(value.identityPending).toBeUndefined();
			expect(value.identityBaseline).toBeUndefined();
			expect(await makeTracker().list('room')).toEqual([{ id: 'alice', name: expected }]);
			expect(await makeTracker().count('room')).toBe(1);
		});

		it.each(['owner-fails-first', 'fallback-first', 'owner-commits', 'new-incarnation', 'placeholder-admission'])('keeps clock-skew fallback bounded: %s', async scenario => {
			const user = userHashKey('room', 'alice'), topic = topicHashKey('room'), pending = client.key('presence:pending:{room}'), ttl = 60000;
			const join = (name, ts) => evalCached(client.redis, JOIN_SCRIPT, 3, user, topic, pending, name, 'alice', JSON.stringify({ data: { id: 'alice', name }, ts, identityToken: name }), ts, ttl, name);
			const owner = await join('A', 200), fallback = await join('B', 100);
			expect(fallback[2]).toBe(0);
			expect(fallback[5]).toBe(1);
			const finalize = (name, result, ts) => evalCached(client.redis, FINALIZE_JOIN_SCRIPT, 3, user, topic, pending, name, 'alice', name, result[4], result[3], JSON.stringify({ id: 'alice', name }), ts, ttl);
			const rollback = () => evalCached(client.redis, ROLLBACK_JOIN_SCRIPT, 3, user, topic, pending, 'A', 'alice', 'A', '1', ttl);
			if (scenario === 'owner-fails-first') { await rollback(); await finalize('B', fallback, 100); }
			else if (scenario === 'fallback-first') { await finalize('B', fallback, 100); await rollback(); }
			else if (scenario === 'owner-commits') { await finalize('A', owner, 200); await finalize('B', fallback, 100); }
			else if (scenario === 'placeholder-admission') {
				await rollback();
				const later = await join('C', 50);
				expect(later[2]).toBe(0); expect(later[5]).toBe(1);
				await finalize('C', later, 50); await finalize('B', fallback, 100);
			}
			else {
				await evalCached(client.redis, LEAVE_SCRIPT, 3, user, topic, pending, 'A', 'alice');
				await evalCached(client.redis, LEAVE_SCRIPT, 3, user, topic, pending, 'B', 'alice');
				const fresh = await join('C', 300); await finalize('C', fresh, 300);
				await client.redis.hset(user, 'B', 'replacement');
				expect(await finalize('B', fallback, 100)).toBeNull();
			}
			expect(await makeTracker().list('room')).toEqual([{ id: 'alice', name: scenario === 'owner-commits' ? 'A' : scenario === 'new-incarnation' || scenario === 'placeholder-admission' ? 'C' : 'B' }]);
		});

		it.each(['last-leave', 'purge', 'clear', 'expiry'])('cleans hidden pending metadata independently: %s', async action => {
			const topic = '@t/one/room', pending = client.key('presence:pending:{' + topic + '}');
			const other = client.key('presence:pending:{@t/two/room}');
			const metadata = JSON.stringify({ data: null, ts: Date.now(), identityEpoch: 'abandoned', identityVersion: 2, identityCommittedVersion: 0 });
			await client.redis.hset(pending, 'alice', metadata, 'bob', metadata);
			await client.redis.hpexpire(pending, action === 'expiry' ? 150 : 60000, 'FIELDS', 1, 'alice');
			await client.redis.hpexpire(pending, 60000, 'FIELDS', 1, 'bob');
			await client.redis.hset(other, 'alice', metadata);
			await client.redis.hpexpire(other, 60000, 'FIELDS', 1, 'alice');
			const tracker = makeTracker();
			if (action === 'last-leave') {
				await client.redis.hset(userHashKey(topic, 'alice'), 'instance', 'token');
				await evalCached(client.redis, LEAVE_SCRIPT, 3, userHashKey(topic, 'alice'), topicHashKey(topic), pending, 'instance', 'alice');
			} else if (action === 'purge') expect(await tracker.purgeUser('one', 'alice')).toBe(1);
			else if (action === 'clear') await tracker.clear();
			else {
				// Refresh another field while Alice expires; a topic-wide TTL
				// must not keep an abandoned user's metadata indefinitely.
				await client.redis.hpexpire(pending, 60000, 'FIELDS', 1, 'bob');
				await waitRedisMs(client, 200);
			}
			expect(await client.redis.hget(pending, 'alice')).toBeNull();
			if (action !== 'clear') {
				expect(await client.redis.hget(pending, 'bob')).toBe(metadata);
				expect(await client.redis.hget(other, 'alice')).toBe(metadata);
			}
			expect(await tracker.count(topic)).toBe(0);
			expect(await tracker.list(topic)).toEqual([]);
		});

		it('upgrades a next.66 reservation and keeps its fields across reordered identity keys', async () => {
			const user = userHashKey('room', 'alice'), topic = topicHashKey('room'), pending = client.key('presence:pending:{room}');
			const keys = [3, user, topic, pending], ts = Date.now(), ttl = 60000;
			const data = { id: 'alice', name: 'Old', profile: { a: 1, b: 2 } };
			const reserve = (script, token, time) => evalCached(client.redis, script, ...keys, token, 'alice', JSON.stringify({ data, ts: time }), time, ttl, token);
			const old = await reserve(next66.JOIN_SCRIPT, 'old', ts);
			await evalCached(client.redis, next66.FINALIZE_JOIN_SCRIPT, ...keys, 'old', 'alice', 'old', old[4], old[3], JSON.stringify(data), ts, ttl);
			const metadata = async () => JSON.parse(await client.redis.hget(pending, 'alice'));
			expect((await metadata()).data).toEqual(data);
			const reservation = await reserve(JOIN_SCRIPT, 'new', ts + 1);
			expect(reservation[4]).toBe(old[4]);
			const upgraded = await metadata();
			expect(upgraded).not.toHaveProperty('data');
			expect(JSON.parse(upgraded.identity)).toEqual(data);
			const reordered = { profile: { b: 2, a: 1 }, name: 'Old', id: 'alice' };
			await client.redis.hset(topic, 'alice', JSON.stringify({ ts, fields: { badge: 'silver' }, data: reordered }));
			const next = { ...data, name: 'New\ud83d', tags: [] };
			const result = await evalCached(client.redis, FINALIZE_JOIN_SCRIPT, ...keys, 'new', 'alice', 'new', reservation[4], reservation[3], JSON.stringify(next), ts + 1, ttl);
			expect(JSON.parse(result[0])).toEqual({ data: next, fields: { badge: 'silver' }, ts: ts + 1 });
			expect((await metadata()).identity).toBe(JSON.stringify(next));
		});

		it('keeps a later legacy writer authoritative during modern finalization', async () => {
			const user = userHashKey('room', 'alice'), topic = topicHashKey('room'), pending = client.key('presence:pending:{room}');
			const ts = Date.now(), ttl = 60000;
			const result = await evalCached(client.redis, JOIN_SCRIPT, 3, user, topic, pending, 'modern', 'alice', JSON.stringify({ data: { id: 'alice', name: 'Modern' }, ts, identityToken: 'modern' }), ts, ttl, 'modern');
			await evalCached(client.redis, next66.JOIN_SCRIPT, 2, user, topic, 'legacy', 'alice', JSON.stringify({ data: { id: 'alice', name: 'Legacy' }, ts: ts + 1 }), ts + 1, ttl);
			await evalCached(client.redis, FINALIZE_JOIN_SCRIPT, 3, user, topic, pending, 'modern', 'alice', 'modern', result[4], result[3], JSON.stringify({ id: 'alice', name: 'Modern' }), ts, ttl);
			expect(await makeTracker().list('room')).toEqual([{ id: 'alice', name: 'Legacy' }]);
			expect(JSON.parse(await client.redis.hget(topic, 'alice')).identityEpoch).toBeUndefined();
		});

		it('fences a pending join when a legacy writer replaces a nested array with an object', async () => {
			const topic = topicHashKey('room'), pending = client.key('presence:pending:{room}');
			const keys = [3, userHashKey('room', 'alice'), topic, pending];
			const first = { id: 'alice', profile: [{ roles: [] }] };
			const tracker = makeTracker({ select: u => u.profile });
			await tracker.join(mockWs({ profile: first }), 'room', platform);
			const ts = Date.now() + 1;
			const op = await evalCached(client.redis, JOIN_SCRIPT, ...keys, 'other', 'alice', JSON.stringify({ data: first, ts }), ts, 60000, 'ticket');
			const data = { id: 'alice', profile: [{ roles: {} }] };
			await evalCached(client.redis, next66.JOIN_SCRIPT, 2, keys[1], topic, 'old', 'alice', JSON.stringify({ data, ts }), ts, 60000);
			const raw = await client.redis.hget(topic, 'alice');
			const result = await evalCached(client.redis, FINALIZE_JOIN_SCRIPT, ...keys, 'other', 'alice', 'ticket', op[4], op[3], '{"id":"alice"}', ts, 60000);
			expect(result).toEqual([raw, 0, '']);
			expect(await tracker.list('room')).toEqual([data]);
		});

		it('fences a pending commit when another identity contains a different lone surrogate', async () => {
			const topic = topicHashKey('room'), pending = client.key('presence:pending:{room}');
			const keys = [3, userHashKey('room', 'alice'), topic, pending];
			const first = { id: 'alice', name: 'A\ud83d' }, replacement = { ...first, name: 'A\ude00' };
			const tracker = makeTracker();
			await tracker.join(mockWs(first), 'room', platform);
			const ts = Date.now() + 1;
			const op = await evalCached(client.redis, JOIN_SCRIPT, ...keys, 'other', 'alice', JSON.stringify({ data: first, ts }), ts, 60000, 'ticket');
			const raw = JSON.stringify({ data: replacement, ts: ts + 1 });
			await client.redis.hset(topic, 'alice', raw);
			const result = await evalCached(client.redis, FINALIZE_JOIN_SCRIPT, ...keys, 'other', 'alice', 'ticket', op[4], op[3], JSON.stringify(first), ts, 60000);
			expect(result).toEqual([raw, 0, '']);
			expect(await tracker.list('room')).toEqual([replacement]);
		});

		it.each(['Stable', 'Changed'])('broadcasts the last visible leave after a pending %s join fails', async selected => {
			const tracker = makeTracker(), observer = makeTracker(), remote = mockPlatform();
			const anchor = mockWs({ id: 'alice', name: 'Stable' });
			await tracker.join(anchor, 'room', platform);
			await observer.sync(mockWs({ id: 'observer' }), 'room', remote);
			const hgetall = client.redis.hgetall.bind(client.redis);
			let release;
			try {
				let sawRead;
				const reading = new Promise(resolve => { sawRead = resolve; });
				let hold = true;
				client.redis.hgetall = key => {
					if (hold && key === topicHashKey('room')) {
						hold = false; sawRead();
						return new Promise((resolve, reject) => { release = () => reject(new Error('snapshot failed')); });
					}
					return hgetall(key);
				};
				const joining = tracker.join(mockWs({ id: 'alice', name: selected }), 'room', platform).catch(error => error);
				await reading;
				await tracker.leave(anchor, platform, 'room');
				release();
				expect((await joining).message).toBe('snapshot failed');
				expect(await tracker.count('room')).toBe(0);
				expect(await client.redis.hlen(userHashKey('room', 'alice'))).toBe(0);
				await vi.waitFor(() => expect(leaveDiffsFor(remote, 'alice')).toHaveLength(1));
				expect(leaveDiffsFor(remote, 'alice')[0].data.leaves.alice.name).toBe('Stable');
			} finally { release?.(); client.redis.hgetall = hgetall; }
		});

		it('retains a same-identity replacement admitted after failed cleanup was submitted', async () => {
			const tracker = makeTracker(), anchor = mockWs({ id: 'alice', name: 'Stable' });
			const replacement = mockWs({ id: 'alice', name: 'Stable' });
			await tracker.join(anchor, 'room', platform);
			const hgetall = client.redis.hgetall.bind(client.redis), command = evalCachedName(client.redis, ROLLBACK_JOIN_SCRIPT);
			const rollback = client.redis[command].bind(client.redis);
			let release, replace = true;
			try {
				let sawRead;
				const reading = new Promise(resolve => { sawRead = resolve; });
				let hold = true;
				client.redis.hgetall = key => {
					if (hold && key === topicHashKey('room')) {
						hold = false; sawRead();
						return new Promise((resolve, reject) => { release = () => reject(new Error('snapshot failed')); });
					}
					return hgetall(key);
				};
				client.redis[command] = async (...args) => {
					if (replace) { replace = false; await tracker.join(replacement, 'room', platform); }
					return rollback(...args);
				};
				const joining = tracker.join(mockWs({ id: 'alice', name: 'Stable' }), 'room', platform).catch(error => error);
				await reading;
				await tracker.leave(anchor, platform, 'room');
				release();
				expect((await joining).message).toBe('snapshot failed');
				expect(replace).toBe(false);
				expect(await client.redis.hlen(userHashKey('room', 'alice'))).toBe(1);
				expect(await tracker.list('room')).toEqual([{ id: 'alice', name: 'Stable' }]);
				await tracker.leave(replacement, platform, 'room');
				expect(await tracker.count('room')).toBe(0);
			} finally { release?.(); client.redis.hgetall = hgetall; client.redis[command] = rollback; }
		});

		it('keeps private metadata off durable updates and fences expired generations', async () => {
			const user = userHashKey('room', 'alice'), topic = topicHashKey('room'), pending = client.key('presence:pending:{room}');
			const ts = Date.now(), ttl = 60000;
			const tracker = makeTracker(), ws = mockWs({ id: 'alice', name: 'Stable' });
			await tracker.join(ws, 'room', platform);
			const result = await evalCached(client.redis, JOIN_SCRIPT, 3, user, topic, pending, 'delayed', 'alice', JSON.stringify({ data: { id: 'alice', name: 'Delayed' }, ts }), ts, ttl, 'delayed');
			expect(await tracker.list('room')).toEqual([{ id: 'alice', name: 'Stable' }]);
			await tracker.update(ws, 'room', { color: 'red' }, platform);
			const value = JSON.parse(await client.redis.hget(topic, 'alice'));
			expect(Object.keys(value).sort()).toEqual(['data', 'fields', 'ts']);
			expect(value.fields).toEqual({ color: 'red' });
			await client.redis.hpexpire(pending, 1, 'FIELDS', 1, 'alice');
			await new Promise(resolve => setTimeout(resolve, 10));
			expect(await evalCached(client.redis, FINALIZE_JOIN_SCRIPT, 3, user, topic, pending, 'delayed', 'alice', 'delayed', result[4], result[3], JSON.stringify({ id: 'alice', name: 'Delayed' }), ts, ttl)).toBeNull();
			expect(await tracker.list('room')).toEqual([{ id: 'alice', name: 'Stable', color: 'red' }]);
		});

		it.each([false, true])('fences a legacy replacement after a lost finalization reply, replaced=%s', async replaced => {
			const tracker = makeTracker(), ws = mockWs({ id: 'alice', name: 'Modern' });
			const command = evalCachedName(client.redis, FINALIZE_JOIN_SCRIPT), finalize = client.redis[command].bind(client.redis);
			let lose = true;
			client.redis[command] = async (...args) => {
				const result = await finalize(...args);
				if (lose) {
					lose = false;
					const hash = topicHashKey('room'), old = JSON.parse(await client.redis.hget(hash, 'alice'));
					// A real legacy writer does not know or clear the private hash.
					const data = replaced ? { id: 'alice', name: 'Legacy' } : { name: old.data.name, id: old.data.id };
					await client.redis.hset(hash, 'alice', JSON.stringify({ data, ts: old.ts + 1, fields: { color: 'red' } }));
					throw new Error('finalization reply lost');
				}
				return result;
			};
			try {
				await tracker.join(ws, 'room', platform);
				expect(await tracker.list('room')).toEqual([{ id: 'alice', name: replaced ? 'Legacy' : 'Modern', color: 'red' }]);
			} finally { client.redis[command] = finalize; }
		});

		it('reconciles a lost real finalization reply idempotently', async () => {
			const tracker = makeTracker(), command = evalCachedName(client.redis, FINALIZE_JOIN_SCRIPT);
			const finalize = client.redis[command].bind(client.redis);
			let attempts = 0;
			client.redis[command] = async (...args) => {
				const result = await finalize(...args);
				if (++attempts === 1) throw new Error('finalize reply lost');
				return result;
			};
			try {
				await tracker.join(mockWs({ id: 'alice', name: 'Alice' }), 'room', platform);
				expect(attempts).toBe(2);
				expect(await tracker.list('room')).toEqual([{ id: 'alice', name: 'Alice' }]);
			} finally { client.redis[command] = finalize; }
		});

		for (const closeAll of [false, true]) for (const sameInstance of [false, true]) it('keeps a pending join valid through partial leave in real Redis, closeAll=' + closeAll + ', sameInstance=' + sameInstance, async () => {
			const a = makeTracker({ binary: false, heartbeat: 100 }), b = makeTracker({ binary: false, heartbeat: 100 });
			const pb = mockPlatform();
			const old = mockWs({ id: 'alice', name: 'Old' }), recent = mockWs({ id: 'alice', name: 'Recent' });
			await a.join(old, 'room', platform); await a.join(recent, 'room', platform);
			await a.update(old, 'room', { color: 'blue' }, platform);
			const hgetall = client.redis.hgetall.bind(client.redis);
			let release;
			try {
				let sawRead, hold = true;
				const reading = new Promise(resolve => { sawRead = resolve; });
				client.redis.hgetall = key => {
					if (hold && key === topicHashKey('room')) {
						hold = false; sawRead();
						return new Promise(resolve => { release = () => resolve(hgetall(key)); });
					}
					return hgetall(key);
				};
				const joining = (sameInstance ? a : b).join(mockWs({ id: 'alice', name: 'Newest' }), 'room', sameInstance ? platform : pb);
				await reading;
				await a.leave(recent, platform, closeAll ? undefined : 'room');
				release();
				await joining;
				const expected = { id: 'alice', name: 'Newest', color: 'blue' };
				expect(await a.list('room')).toEqual([expected]);
				await vi.waitFor(() => {
					for (const p of sameInstance ? [platform] : [platform, pb]) expect(p.published.findLast(frame => frame.event === 'heartbeat')?.data.alice).toEqual(expected);
				});
			} finally { release?.(); client.redis.hgetall = hgetall; }
		});

		for (const closeAll of [false, true]) for (const afterWrite of [false, true]) it('keeps newer peer identity through a delayed native restore, closeAll=' + closeAll + ', afterWrite=' + afterWrite, async () => {
			const a = makeTracker({ binary: false, heartbeat: 100 }), b = makeTracker({ binary: false, heartbeat: 100 }), pb = mockPlatform();
			const old = mockWs({ id: 'alice', name: 'Old' }), recent = mockWs({ id: 'alice', name: 'Recent' });
			await a.join(old, 'room', platform); await a.join(recent, 'room', platform);
			const command = evalCachedName(client.redis, RESTORE_IDENTITY_SCRIPT), restore = client.redis[command].bind(client.redis);
			let raced = false;
			client.redis[command] = async (...args) => {
				raced = true;
				const result = afterWrite ? await restore(...args) : undefined;
				await b.join(mockWs({ id: 'alice', name: 'Newest' }), 'room', pb);
				await vi.waitFor(() => expect(platform.published.findLast(frame => frame.event === 'heartbeat')?.data.alice?.name).toBe('Newest'));
				return afterWrite ? result : restore(...args);
			};
			try {
				await a.leave(recent, platform, closeAll ? undefined : 'room');
				expect(raced).toBe(true);
				expect(await a.list('room')).toEqual([{ id: 'alice', name: 'Newest' }]);
				await vi.waitFor(() => {
					for (const p of [platform, pb]) expect(p.published.findLast(frame => frame.event === 'heartbeat')?.data.alice).toEqual({ id: 'alice', name: 'Newest' });
				});
			} finally { client.redis[command] = restore; }
		});

		it('fences a partial restore after an equal-identity peer generation commits', async () => {
			const a = makeTracker(), b = makeTracker(), pb = mockPlatform();
			const old = mockWs({ id: 'alice', name: 'Old' }), recent = mockWs({ id: 'alice', name: 'Recent' });
			await a.join(old, 'room', platform); await a.join(recent, 'room', platform);
			await b.join(mockWs({ id: 'alice', name: 'Recent' }), 'room', pb);
			// Equal public data needs no update frame. Verify the second
			// generation actually committed before the local restore.
			expect(await client.redis.hlen(userHashKey('room', 'alice'))).toBe(2);
			await a.leave(recent, platform, 'room');
			expect(await a.list('room')).toEqual([{ id: 'alice', name: 'Recent' }]);
		});

		it('relays the restored field at its Redis revision while an earlier field is still arriving locally', async () => {
			const delayedClient = { ...client }, observer = { ...client }, pb = mockPlatform(), pc = mockPlatform();
			const held = holdFrames(delayedClient, frame => frame.event === 'fields');
			const restored = holdFrames(observer, frame => frame.event === 'updated' && frame.payload.fields?.color === 'red');
			const a = makeTracker({ heartbeat: 100 }, delayedClient), b = makeTracker({ heartbeat: 100 }), c = makeTracker({}, observer);
			const peer = mockWs({ id: 'alice', name: 'Old' }), recent = mockWs({ id: 'alice', name: 'Recent' });
			await c.sync(mockWs({ id: 'observer' }), 'room', pc);
			await b.join(peer, 'room', pb);
			await vi.waitFor(() => {
				c.flushDiffs();
				expect(joinDiffsFor(pc, 'alice').at(-1)?.data.joins.alice.name).toBe('Old');
			});
			await a.join(mockWs({ id: 'alice', name: 'Old' }), 'room', platform);
			await a.join(recent, 'room', platform);
			await vi.waitFor(() => {
				c.flushDiffs();
				expect(joinDiffsFor(pc, 'alice').at(-1)?.data.joins.alice.name).toBe('Recent');
				expect(pb.published.findLast(frame => frame.event === 'heartbeat')?.data.alice?.name).toBe('Recent');
			});
			const redis = client.redis, command = evalCachedName(redis, RESTORE_IDENTITY_SCRIPT), restore = redis[command].bind(redis);
			let observed;
			try {
				for (const color of ['blue', 'red']) {
					await b.update(peer, 'room', { color }, pb);
					await vi.waitFor(() => {
						c.flushDiffs();
						expect(pc.published.findLast(frame => frame.event === 'diff')?.data.updates?.alice?.color).toBe(color);
					});
				}
				await vi.waitFor(() => expect(held.frames).toHaveLength(2));
				redis[command] = async (...args) => {
					const result = await restore(...args);
					held.frames[0].deliver();
					await vi.waitFor(() => expect(platform.published.findLast(frame => frame.event === 'heartbeat')?.data.alice?.color).toBe('blue'));
					observed = { row: JSON.parse(result[0]), revision: result[3] };
					return result;
				};
				await a.leave(recent, platform, 'room');
				expect(observed.row).toMatchObject({ data: { name: 'Old' }, fields: { color: 'red' } });
				held.frames[1].deliver();
				const expected = { id: 'alice', name: 'Old', color: 'red' };
				await expect.poll(() => restored.frames.length).toBe(1);
				const outgoing = restored.frames[0].frame;
				restored.releaseAll();
				expect(outgoing.payload).toMatchObject({ revision: observed.revision, fields: { color: 'red' }, data: expected });
				expect(await a.list('room')).toEqual([expected]);
				platform.reset();
				await vi.waitFor(() => {
					c.flushDiffs();
					expect(joinDiffsFor(pc, 'alice').at(-1)?.data.joins.alice).toEqual(expected);
					expect(platform.published.findLast(frame => frame.event === 'heartbeat')?.data.alice).toEqual(expected);
				});
			} finally { redis[command] = restore; }
		});

		it('keeps durable updates when a native identity relay arrives later', async () => {
			const reader = { ...client };
			const held = parkFrame(reader, frame => frame.event === 'updated' && frame.payload.data?.name === 'New');
			const a = makeTracker({ binary: false, heartbeat: 100 }), b = makeTracker({ binary: false, heartbeat: 100 }, reader), pb = mockPlatform();
			const ws = mockWs({ id: 'alice', name: 'Old' });
			await a.join(mockWs({ id: 'alice', name: 'Old' }), 'room', platform); await b.join(ws, 'room', pb);
			await b.update(ws, 'room', { color: 'blue' }, pb);
			await a.join(mockWs({ id: 'alice', name: 'New' }), 'room', platform);
			const release = await held;
			await b.update(ws, 'room', { color: 'red' }, pb);
			release();
			const expected = { id: 'alice', name: 'New', color: 'red' };
			await vi.waitFor(() => expect(pb.published.findLast(frame => frame.event === 'diff' && frame.data.joins.alice)?.data.joins.alice).toEqual(expected));
			await vi.waitFor(() => {
				for (const p of [platform, pb]) expect(p.published.findLast(frame => frame.event === 'heartbeat')?.data.alice).toEqual(expected);
			});
			expect(await a.list('room')).toEqual([expected]);
		});

		it('JOIN_SCRIPT preserves durable fields across a newer-data overwrite (real Lua)', async () => {
			const a = makeTracker();
			const wsA = mockWs({ id: 'alice', name: 'Alice' });
			await a.join(wsA, 'room', platform);
			await a.update(wsA, 'room', { color: 'red' }, platform);

			// A second instance joins the SAME user with different identity data and
			// a newer timestamp; its JOIN_SCRIPT overwrites `data` but must preserve
			// the durable `fields` already stored.
			const b = makeTracker();
			await wait(2);
			await b.join(mockWs({ id: 'alice', name: 'Albert' }), 'room', mockPlatform());

			const parsed = JSON.parse(await client.redis.hget(topicHashKey('room'), 'alice'));
			expect(parsed.data.name).toBe('Albert');
			expect(parsed.fields).toEqual({ color: 'red' });
		});

		it('drops durable fields on a full leave + rejoin', async () => {
			const presence = makeTracker();
			const ws = mockWs({ id: 'alice', name: 'Alice' });
			await presence.join(ws, 'room', platform);
			await presence.update(ws, 'room', { color: 'red' }, platform);
			await presence.leave(ws, platform);

			expect(await client.redis.exists(topicHashKey('room'))).toBe(0);

			const ws2 = mockWs({ id: 'alice', name: 'Alice' });
			await presence.join(ws2, 'room', platform);
			const parsed = JSON.parse(await client.redis.hget(topicHashKey('room'), 'alice'));
			expect(parsed.fields).toBeUndefined();
			expect(parsed.data).toEqual({ id: 'alice', name: 'Alice' });
		});

		it('relays a field-level update to another instance over real Redis pub/sub', async () => {
			const platformA = mockPlatform();
			const platformB = mockPlatform();
			const a = makeTracker({ transient: ['typing'] });
			const b = makeTracker({ transient: ['typing'] });

			const wsA = mockWs({ id: 'alice', name: 'Alice' });
			await a.join(wsA, 'room', platformA);
			const wsB = mockWs({ id: 'bob', name: 'Bob' });
			await b.join(wsB, 'room', platformB);

			// Let the cross-instance join relays settle, then drain both buffers.
			await wait(50);
			a.flushDiffs();
			b.flushDiffs();
			platformA.reset();
			platformB.reset();

			await a.update(wsA, 'room', { color: 'red', typing: true }, platformA);
			a.flushDiffs();

			// Instance B sees the update fan out to its local subscribers, in one
			// diff or in two.
			await expect.poll(() => {
				b.flushDiffs();
				return Object.assign({}, ...platformB.published.filter((p) => p.event === 'diff').map((p) => p.data.updates?.alice));
			}, { timeout: 5000, interval: 10 }).toEqual({ color: 'red', typing: true });

			// Durable color persisted to Redis (by A); a fresh observer on B reads
			// it from the snapshot, while transient typing is excluded.
			platformB.reset();
			const obs = mockWs({ id: 'obs' });
			await b.sync(obs, 'room', platformB);
			const state = platformB.sent.filter((s) => s.event === 'state').pop();
			expect(state.data.alice).toEqual({ id: 'alice', name: 'Alice', color: 'red' });
		});
	});

	describe('dual-role teardown + tap-channel authz (real Redis)', () => {
		it('a participant leaving a topic does not evict a co-resident sync-observer', async () => {
			const a = makeTracker();
			// One socket is BOTH a participant (join) and a sync-observer
			// (presence-snapshot) of the same topic. Both run against real Redis
			// (JOIN_SCRIPT + the cross-instance subscribeToTopic + syncCounts).
			const dual = mockWs({ id: 'dual', name: 'Dual' });
			await a.join(dual, 'board', platform);
			await a.sync(dual, 'board', platform);
			expect(dual.isSubscribed('__presence:board')).toBe(true);

			// Participant leaves (real LEAVE_SCRIPT runs); the observer role must
			// survive so its roster keeps updating.
			await a.leave(dual, platform, 'board');
			expect(dual.isSubscribed('__presence:board')).toBe(true);

			// A subsequent join still produces a diff on the channel the observer
			// is subscribed to (proving the wire + cross-instance subscription
			// survived the participant leave).
			platform.reset();
			const other = mockWs({ id: 'other', name: 'Other' });
			await a.join(other, 'board', platform);
			a.flushDiffs();
			expect(joinDiffsFor(platform, 'other').length).toBeGreaterThan(0);
		});

		it('denies a presence-snapshot for a topic the client cannot subscribe to', async () => {
			const a = makeTracker();
			const attacker = mockWs({ id: 'attacker' });
			// checkSubscribe gates the snapshot on the real topic's authorization.
			const denyPlatform = { ...platform, checkSubscribe: async (_ws, t) => (t === 'board' ? 'FORBIDDEN' : null) };

			await a.sync(attacker, 'board', denyPlatform);
			expect(attacker.isSubscribed('__presence:board')).toBe(false); // not subscribed, no roster read

			// An authorized topic still works.
			await a.sync(attacker, 'lobby', denyPlatform);
			expect(attacker.isSubscribed('__presence:lobby')).toBe(true);
		});
	});

	describe('topic channel ownership across a closed join and a syncing observer', () => {
		it('keeps an observer subscribed when a join whose socket closed finishes subscribing after it', async () => {
			const local = makeTracker();
			const remote = makeTracker();
			// Hold the replies to the room channel's SUBSCRIBEs until released, in
			// the order they were sent; the commands reach Redis at once.
			const held = [];
			const duplicate = client.duplicate.bind(client);
			let hold = true;
			client.duplicate = (...args) => {
				const dup = duplicate(...args);
				// An accessor, so the hold also wraps the subscribe the subscriber
				// guard installs over the client's own. A call the guard makes
				// into the wrapped original while it runs is not held again.
				let subscribe = dup.subscribe;
				let depth = 0;
				Object.defineProperty(dup, 'subscribe', {
					configurable: true,
					get() {
						const fn = subscribe;
						return (...channels) => {
							let reply;
							depth++;
							try { reply = Promise.resolve(fn.apply(dup, channels)); } finally { depth--; }
							if (depth > 0 || !hold || !channels.some((c) => String(c).includes('room'))) return reply;
							return new Promise((resolve, reject) => held.push(() => reply.then(resolve, reject)));
						};
					},
					set(fn) { subscribe = fn; }
				});
				return dup;
			};
			try {
				const A = mockWs({ id: 'a', name: 'A' });
				const joinA = local.join(A, 'room', platform).catch((e) => e.code);
				await vi.waitFor(() => expect(held.length).toBeGreaterThan(0));
				await local.leave(A, platform);
				const syncO = local.sync(mockWs({ id: 'obs', name: 'Obs' }), 'room', platform);
				await wait(50);
				hold = false;
				// The closed join's reply first, then any later one.
				while (held.length > 0) {
					held.shift()();
					await wait(50);
				}
				expect(await joinA).toBe('WS_CLOSED');
				await syncO;
			} finally {
				client.duplicate = duplicate;
			}
			platform.reset();
			await remote.join(mockWs({ id: 'remote', name: 'Remote' }), 'room', mockPlatform());
			await vi.waitFor(() => {
				local.flushDiffs();
				expect(joinDiffsFor(platform, 'remote').length).toBeGreaterThan(0);
			}, { timeout: 3000 });
		});
	});

	describe.runIf(nativeTestServer)('cross-node Redis grace lease over real WebSockets', () => {
		const servers = [];
		const sockets = [];

		afterEach(async () => {
			for (const ws of sockets.splice(0)) {
				try { ws.terminate(); } catch { /* ignore */ }
			}
			for (const srv of servers.splice(0)) {
				await srv.close();
			}
		});

		async function openPresenceServer(presence) {
			const server = await createTestServer({
				handler: {
					upgrade: ({ headers }) => ({
						id: headers['x-id'],
						name: headers['x-name'] || headers['x-id'],
						observe: headers['x-observe'] === '1'
					}),
					subscribe(ws, topic, ctx) {
						if (ws.getUserData().observe) return null;
						return presence.hooks.subscribe(ws, topic, ctx);
					},
					unsubscribe: presence.hooks.unsubscribe,
					message: presence.hooks.message,
					close: presence.hooks.close
				}
			});
			servers.push(server);
			return server;
		}

		async function connectWs(server, id, name = id, observe = false) {
			const headers = { 'x-id': id, 'x-name': name };
			if (observe) headers['x-observe'] = '1';
			const socket = server.track(new WebSocket(server.wsUrl, { headers }));
			sockets.push(socket);
			const frames = [];
			const receive = (frame) => {
				if (frame && frame.type === 'batch' && Array.isArray(frame.events)) {
					for (const entry of frame.events) receive(entry);
				} else if (frame) {
					frames.push(frame);
				}
			};
			socket.on('message', (raw, binary) => {
				if (binary) return;
				try { receive(JSON.parse(raw.toString())); } catch { /* ignore */ }
			});
			await vi.waitFor(() => expect(socket.readyState).toBe(WebSocket.OPEN), { timeout: 5000 });
			return { socket, frames };
		}

		async function subscribeWs(conn, topic) {
			const ref = randomUUID();
			conn.socket.send(JSON.stringify({ type: 'subscribe', topic, ref }));
			await vi.waitFor(
				() => expect(conn.frames.some((f) => f.type === 'subscribed' && f.topic === topic && f.ref === ref)).toBe(true),
				{ timeout: 5000 }
			);
		}

		it('delivers exact member JSON in state, diff, heartbeat and concurrent field writes', async ({ onTestFinished }) => {
			const room = 'json-' + randomUUID();
			const values = { empty: [], object: {}, nested: [[], { names: ['\ud83d', '"}],"', '\0'] }], n: Number.MAX_SAFE_INTEGER, d: 0.1234567890123456 };
			const alice = { id: 'alice', name: 'Ann\ud83d', ...values };
			const settings = { select: u => u.id === 'alice' ? alice : { id: u.id }, binary: false, topicThrottle: 0, heartbeat: 100 };
			const peer = createBackendClient({ keyPrefix: 'inttest-presence:' });
			const a = makeTracker(settings), b = makeTracker(settings, peer);
			onTestFinished(() => peer.quit());
			const sa = await openPresenceServer(a), sb = await openPresenceServer(b);
			const viewer = await connectWs(sb, 'viewer');
			await subscribeWs(viewer, room);
			const first = await connectWs(sa, 'alice');
			await subscribeWs(first, room);
			// Each replica sends a separate heartbeat for the members it hosts.
			const member = (client, event) => client.frames.findLast(f => f.event === event && f.data?.alice)?.data.alice;
			await expect.poll(() => member(first, 'state')).toEqual(alice);
			await expect.poll(() => viewer.frames.find(f => f.event === 'diff' && f.data?.joins?.alice)?.data.joins.alice).toEqual(alice);
			await expect.poll(() => member(viewer, 'heartbeat')).toEqual(alice);
			const second = await connectWs(sb, 'alice');
			await subscribeWs(second, room);
			const socket = server => [...server.wsConnections].find(ws => ws.getUserData().id === 'alice');
			const patch = { details: values, status: 'here\ude00' }, other = { color: 'blue' };
			await Promise.all([a.update(socket(sa), room, patch, sa.platform), b.update(socket(sb), room, other, sb.platform)]);
			const expected = { ...alice, ...patch, ...other };
			expect(await b.list(room)).toContainEqual(expected);
			await expect.poll(() => member(first, 'heartbeat'), { timeout: 5000 }).toEqual(expected);
			await expect.poll(() => viewer.frames.find(f => f.event === 'diff' && f.data?.updates?.alice?.details)?.data.updates.alice.details).toEqual(values);
			const later = await connectWs(sa, 'later');
			await subscribeWs(later, room);
			await expect.poll(() => member(later, 'state')).toEqual(expected);
		});

		it('delivers distinct roster keys and changed JSON shapes to a remote viewer', async ({ onTestFinished }) => {
			const room = 'json-' + randomUUID();
			const ids = { high: 'sam\ud83d', low: 'sam\ude00', literal: 'sam\ufffd' };
			const settings = {
				key: 'member', select: u => ({ member: ids[u.id] ?? u.id }),
				binary: false, topicThrottle: 0, heartbeat: 100
			};
			const peer = createBackendClient({ keyPrefix: 'inttest-presence:' });
			onTestFinished(() => peer.quit());
			const tracker = makeTracker(settings);
			const a = await openPresenceServer(tracker), b = await openPresenceServer(makeTracker(settings, peer));
			for (const id of Object.keys(ids)) await subscribeWs(await connectWs(a, id), room);
			const viewer = await connectWs(b, 'viewer');
			await subscribeWs(viewer, room);
			const state = viewer.frames.find(f => f.event === 'state').data;
			expect(Object.values(state).map(v => v.member).sort()).toEqual([...Object.values(ids), 'viewer'].sort());
			const key = Object.keys(state).find(k => state[k].member === ids.high);
			const ws = [...a.wsConnections].find(ws => ws.getUserData().id === 'high');
			const prefs = { tags: [] };
			const updates = () => viewer.frames.filter(f => f.event === 'diff' && f.data.updates?.[key]).map(f => f.data.updates[key]);
			await tracker.update(ws, room, { prefs }, a.platform);
			await expect.poll(updates).toEqual([{ prefs: { tags: [] } }]);
			prefs.tags = {};
			await tracker.update(ws, room, { prefs }, a.platform);
			await expect.poll(updates).toEqual([{ prefs: { tags: [] } }, { prefs }]);
			await expect.poll(() => viewer.frames.findLast(f => f.event === 'heartbeat' && f.data[key])?.data[key]).toEqual({ member: ids.high, prefs });
		});

		it('admits five truncated names without opening a breaker shared with replay', async () => {
			const breaker = createCircuitBreaker(), replay = createReplay(client, { breaker, ttlSeconds: 60 });
			const tracker = makeTracker({ breaker, binary: false, select: u => ({ id: u.id, name: 'Ann\ud83d\ude00'.slice(0, 4) }) });
			const failure = vi.spyOn(breaker, 'failure');
			try {
				const server = await openPresenceServer(tracker);
				const member = await connectWs(server, 'alice');
				for (let i = 0; i < 5; i++) await subscribeWs(member, 'json-' + i);
				expect(failure).not.toHaveBeenCalled();
				expect(breaker.state).toBe('healthy');
				await replay.publish(platform, 'chat', 'change', { n: 1 });
				expect(platform.published.at(-1)?.data).toEqual({ n: 1 });
				expect(await replay.seq('chat')).toBe(1);
			} finally { replay.destroy(); breaker.destroy(); }
		});

		it('holds across an abrupt drop, silently re-binds on another node, and leaves immediately on 4410', async () => {
			const room = 'grace-ws-' + randomUUID();
			const presenceA = makeTracker({ grace: 5000, ttlSeconds: 180, heartbeat: 60000, binary: false, topicThrottle: 0 });
			const presenceB = makeTracker({ grace: 5000, ttlSeconds: 180, heartbeat: 60000, binary: false, topicThrottle: 0 });
			const serverA = await openPresenceServer(presenceA);
			const serverB = await openPresenceServer(presenceB);

			const bob = await connectWs(serverB, 'bob', 'Bob');
			await subscribeWs(bob, room);

			const aliceA = await connectWs(serverA, 'alice', 'Alice');
			await subscribeWs(aliceA, room);
			await vi.waitFor(() => {
				expect(bob.frames.some((f) => f.topic === '__presence:' + room && f.event === 'diff' && f.data?.joins?.alice)).toBe(true);
			}, { timeout: 5000 });

			const leaseKey = client.key('presence:grace:{' + room + '}:alice');
			bob.frames.length = 0;

			// Abrupt network drop on Server A (code 1006).
			aliceA.socket.terminate();
			await vi.waitFor(async () => {
				expect(await client.redis.exists(leaseKey)).toBe(1);
			}, { timeout: 5000 });

			// Public roster row is capped to graceMs (5s), not ttl (180s), and bob sees no leave.
			const topicTtl = await client.redis.hpttl(topicHashKey(room), 'FIELDS', 1, 'alice');
			expect(topicTtl[0]).toBeGreaterThan(0);
			expect(topicTtl[0]).toBeLessThanOrEqual(5000);
			expect(await presenceB.count(room)).toBe(2);
			await wait(150);
			expect(bob.frames.filter((f) => f.topic === '__presence:' + room && f.event === 'diff' && (f.data?.leaves?.alice || f.data?.joins?.alice))).toEqual([]);

			// Reconnect on Server B inside the grace window -> silent takeover, old lease retired.
			const aliceB = await connectWs(serverB, 'alice', 'Alice');
			await subscribeWs(aliceB, room);
			await vi.waitFor(async () => {
				expect(await client.redis.exists(leaseKey)).toBe(0);
			}, { timeout: 5000 });
			expect(await client.redis.hkeys(userHashKey(room, 'alice'))).toHaveLength(1);
			await wait(150);
			expect(bob.frames.filter((f) => f.topic === '__presence:' + room && f.event === 'diff' && (f.data?.leaves?.alice || f.data?.joins?.alice))).toEqual([]);

			// Willful disconnect (code 4410) on Server B -> immediate leave across cluster, well before 5s grace.
			const leaveStarted = Date.now();
			aliceB.socket.close(4410);
			await vi.waitFor(() => {
				expect(bob.frames.some((f) => f.topic === '__presence:' + room && f.event === 'diff' && f.data?.leaves?.alice)).toBe(true);
			}, { timeout: 2500 });
			expect(Date.now() - leaveStarted).toBeLessThan(2500);
			expect(await presenceA.count(room)).toBe(1);
			expect(await client.redis.exists(leaseKey)).toBe(0);
		});

		it('expires a held lease on Redis at grace without heartbeat renewal when the holding server dies', async () => {
			const room = 'grace-crash-' + randomUUID();
			await setBackendConfig(client, 'notify-keyspace-events', 'Eg');
			const presenceA = makeTracker({ grace: 1200, ttlSeconds: 180, heartbeat: 60000, binary: false, topicThrottle: 0 });
			const presenceB = makeTracker({ grace: 1200, ttlSeconds: 180, heartbeat: 60000, binary: false, topicThrottle: 0, keyspaceNotifications: true });
			const serverA = await openPresenceServer(presenceA);
			const serverB = await openPresenceServer(presenceB);

			const observer = await connectWs(serverB, 'obs', 'Observer', true);
			await subscribeWs(observer, room);
			observer.socket.send(JSON.stringify({ type: 'presence-snapshot', topic: room }));
			await vi.waitFor(() => {
				expect(observer.frames.some((f) => f.topic === '__presence:' + room && f.event === 'state')).toBe(true);
			}, { timeout: 5000 });

			const alice = await connectWs(serverA, 'alice', 'Alice');
			await subscribeWs(alice, room);
			await vi.waitFor(() => expect(presenceB.count(room)).resolves.toBe(1), { timeout: 5000 });

			const leaseKey = client.key('presence:grace:{' + room + '}:alice');
			alice.socket.terminate();
			await vi.waitFor(async () => expect(await client.redis.exists(leaseKey)).toBe(1), { timeout: 5000 });

			// Destroy Server A's tracker so its local grace timer never runs.
			presenceA.destroy();

			// Still present briefly inside the 1200ms grace window.
			expect(await presenceB.count(room)).toBe(1);

			// Redis itself expires the roster row at ~1200ms (not 180s) and fires keyspace del.
			await vi.waitFor(async () => {
				expect(await presenceB.count(room)).toBe(0);
			}, { timeout: 5000 });
			await vi.waitFor(() => {
				const states = observer.frames.filter((f) => f.topic === '__presence:' + room && f.event === 'state');
				expect(states.length).toBeGreaterThanOrEqual(2);
				expect(states.at(-1).data).toEqual({});
			}, { timeout: 4000 });

			// Lingering witness key is erasable via purgeUser.
			expect(await presenceB.purgeUser(null, 'alice')).toBe(1);
			expect(await client.redis.exists(leaseKey)).toBe(0);
		});

		it('preserves a grace period longer than ttlSeconds across durable updates', async () => {
			const room = 'grace-long-' + randomUUID();
			// Leave room for a slow observer after the active field has expired.
			const settings = { grace: 10000, ttlSeconds: 1, heartbeat: 300, binary: false };
			const presenceA = makeTracker(settings);
			const presenceB = makeTracker(settings);
			const wsA = mockWs({ id: 'alice', name: 'Alice' });
			const wsB = mockWs({ id: 'alice', name: 'Alice' });
			await presenceA.join(wsA, room, platform);
			await presenceB.join(wsB, room, mockPlatform());

			const field = [topicHashKey(room), 'FIELDS', 1, 'alice'];
			const [active] = await client.redis.hpttl(...field);
			expect(active).toBeGreaterThan(0);
			expect(active).toBeLessThanOrEqual(1000);
			await presenceA.hooks.close(wsA, { code: 1006, platform });
			const [heldUntil] = await client.redis.hpexpiretime(...field);
			await presenceB.update(wsB, room, { status: 'focused' }, mockPlatform());
			presenceB.destroy();

			const [afterUpdate] = await client.redis.hpexpiretime(...field);
			expect(afterUpdate).toBe(heldUntil);
			const [remaining] = await client.redis.hpttl(...field);
			expect(remaining).toBeGreaterThan(1500);
			expect(remaining).toBeLessThanOrEqual(settings.grace);
			await waitRedisMs(client, 1300);
			const entries = await presenceA.list(room);
			expect(entries).toContainEqual({ id: 'alice', name: 'Alice', status: 'focused' });
		});

		it.each(['default hooks', 'deny-list subscribe wrapper', 'grant-gated message hook'])(
			'refuses presence-snapshot for an unjoined topic without subscribing Redis or registering an observer (%s)',
			async (mode) => {
				const room = 'unjoined-' + randomUUID();
				const presence = makeTracker({ heartbeat: 60000, binary: false, topicThrottle: 0, snapshotRateLimit: false });
				const message = (ws, ctx) => {
					const handled = presence.hooks.message(ws, ctx);
					if (ctx.msg?.type === 'ping') ctx.platform.send(ws, 'control', 'pong', { ref: ctx.msg.ref });
					return handled;
				};
				const handler = mode === 'default hooks'
					? {
						...presence.hooks,
						message,
						upgrade: ({ headers }) => ({ id: headers['x-id'], name: headers['x-id'] })
					}
					: mode === 'deny-list subscribe wrapper'
						? {
							...presence.hooks,
							message,
							upgrade: ({ headers }) => ({ id: headers['x-id'], name: headers['x-id'] }),
							subscribe(ws, topic, ctx) {
								if (topic === 'secret') return 'FORBIDDEN';
								return presence.hooks.subscribe(ws, topic, ctx);
							}
						}
						: {
							message,
							unsubscribe: presence.hooks.unsubscribe,
							close: presence.hooks.close,
							upgrade: ({ headers }) => ({ id: headers['x-id'], name: headers['x-id'] })
						};
				const server = await createTestServer({ handler, authorizeWireSubscribe: mode !== 'deny-list subscribe wrapper' });
				servers.push(server);
				const outsider = await connectWs(server, 'outsider');
				const ws = [...server.wsConnections].find((s) => s.getUserData().id === 'outsider');
				const channel = client.key('presence:events:' + room);
				const numsub = async () => {
					const nodes = typeof client.redis.nodes === 'function' ? client.redis.nodes('all') : [client.redis];
					const replies = await Promise.all(nodes.map((node) => node.pubsub('NUMSUB', channel)));
					return replies.reduce((sum, reply) => sum + Number(reply[1]), 0);
				};

				// Send presence-snapshot followed by a ping on the same socket so the
				// pong proves the server processed the snapshot frame in FIFO order.
				const pingRef = randomUUID();
				outsider.socket.send(JSON.stringify({ type: 'presence-snapshot', topic: room }));
				outsider.socket.send(JSON.stringify({ type: 'ping', ref: pingRef }));
				await vi.waitFor(
					() => expect(outsider.frames.some((f) => f.event === 'pong' && f.data?.ref === pingRef)).toBe(true),
					{ timeout: 5000 }
				);
				await new Promise((r) => setTimeout(r, 80));

				expect(await numsub()).toBe(0);
				expect(ws.isSubscribed('__presence:' + room)).toBe(false);
				expect(outsider.frames.filter((f) => f.topic === '__presence:' + room && f.event === 'state')).toEqual([]);

				// Positive control: once the socket holds a grant/subscription to room,
				// presence-snapshot subscribes Redis and delivers the state frame.
				if (mode !== 'deny-list subscribe wrapper') {
					expect(await server.platform.subscribe(ws, room)).toBeNull();
				} else {
					await subscribeWs(outsider, room);
				}
				outsider.frames.length = 0;
				outsider.socket.send(JSON.stringify({ type: 'presence-snapshot', topic: room }));
				await vi.waitFor(
					() => expect(outsider.frames.some((f) => f.topic === '__presence:' + room && f.event === 'state')).toBe(true),
					{ timeout: 5000 }
				);
				expect(await numsub()).toBe(1);
				expect(ws.isSubscribed('__presence:' + room)).toBe(true);
			}
		);
	});
});
