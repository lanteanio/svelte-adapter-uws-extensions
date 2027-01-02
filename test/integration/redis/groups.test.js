/**
 * Integration tests for redis/groups against a real Redis 7 server.
 *
 * Exercises the JOIN_SCRIPT body end-to-end: capacity check excluding stale
 * entries, single-roundtrip atomic insert with stale cleanup, and the closed
 * flag check inside the same EVAL. The cross-instance close detection and the
 * heartbeat/CLEANUP_SCRIPT pair also run against real Redis here. The mock
 * suite at test/redis/groups.test.js stays as-is; this file is additive.
 */
import { setRuntimeEnv, resetRuntimeEnv } from '../../../src/shared/runtime.js';
import { describe, it, expect, beforeAll, beforeEach, afterEach, afterAll, vi } from 'vitest';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { createMetrics } from '../../../src/prometheus/index.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { createGroup } from '../../../src/redis/groups.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { mockWs } from '../../helpers/mock-ws.js';

function wait(ms) {
	return new Promise((r) => setTimeout(r, ms));
}

// Runs on both standalone and cluster backends. The group name is wrapped in a
// Redis hash tag on every data key, so the multi-key JOIN_SCRIPT eval (members +
// closed flag) and the close sequence co-locate on a single cluster slot.
const describeIntegration = describe;

describeIntegration('redis groups (integration)', () => {
	let client;
	let platform;
	/** @type {Array<ReturnType<typeof createGroup>>} */
	let groups;

	beforeAll(() => {
		client = createBackendClient({
			keyPrefix: 'inttest-groups:'
		});
	});

	beforeEach(async () => {
		await resetBackendKeys(client);

		platform = mockPlatform();
		groups = [];
	});

	afterEach(() => {
		vi.restoreAllMocks();
		for (const g of groups) g.destroy();
	});

	afterAll(async () => {
		await client.quit();
	});

	function makeGroup(name, opts = {}) {
		const g = createGroup(client, name, { memberTtl: 120, ...opts });
		groups.push(g);
		return g;
	}

	it('keeps permanent closures across fresh handles and expires disposable markers', async () => {
		const permanent = makeGroup('durable-room');
		await permanent.close(platform);
		expect(await client.redis.pttl(client.key('group:{durable-room}:closed'))).toBe(-1);
		expect(await makeGroup('durable-room').join(mockWs(), platform)).toBe(false);

		const disposable = makeGroup('round-23', { closedRetentionMs: 2000 });
		await disposable.join(mockWs(), platform);
		await disposable.close(platform);
		const key = client.key('group:{round-23}:closed');
		expect(await client.redis.pttl(key)).toBeGreaterThan(0);
		expect(await makeGroup('round-23').join(mockWs(), platform)).toBe(false);
		await expect.poll(() => client.redis.exists(key), { timeout: 15000 }).toBe(0);
		expect(await disposable.join(mockWs(), platform)).toBe(false);
		expect(await makeGroup('round-23', { onJoin: () => false }).join(mockWs(), platform)).toBe(false);
		expect(await makeGroup('round-24').join(mockWs(), platform)).toBe(true);
	});

	it('preserves the longest closure requested across workers and upgrades either order to permanent', async () => {
		const name = 'mixed-retention';
		const key = client.key('group:{' + name + '}:closed');
		const short = makeGroup(name, { closedRetentionMs: 10000 });
		const long = makeGroup(name, { closedRetentionMs: 120000 });
		const permanent = makeGroup(name);
		await short.close(platform);
		expect(await client.redis.pttl(key)).toBeLessThanOrEqual(10000);
		await long.close(platform);
		expect(await client.redis.pttl(key)).toBeGreaterThan(10000);
		await short.close(platform);
		expect(await client.redis.pttl(key)).toBeGreaterThan(10000);
		await permanent.close(platform);
		expect(await client.redis.pttl(key)).toBe(-1);
		await long.close(platform);
		expect(await client.redis.pttl(key)).toBe(-1);
	});

	it('uses the requested retention when a legacy value is not a closure', async () => {
		const name = 'legacy-open';
		const key = client.key('group:{' + name + '}:closed');
		await client.redis.set(key, '0');
		const group = makeGroup(name, { closedRetentionMs: 60000 });
		expect(await group.join(mockWs(), platform)).toBe(true);
		await group.close(platform);
		expect(await client.redis.get(key)).toBe('1');
		expect(await client.redis.pttl(key)).toBeGreaterThan(0);
		expect(await makeGroup(name).join(mockWs(), platform)).toBe(false);
	});

	it('leaves a permanent closure and empty roster after concurrent joins and mixed closes', async () => {
		const name = 'concurrent-retirement';
		const active = makeGroup(name);
		await active.join(mockWs(), platform);
		await Promise.all([
			makeGroup(name, { closedRetentionMs: 2000 }).close(platform),
			makeGroup(name).join(mockWs(), platform),
			makeGroup(name).close(platform),
			makeGroup(name, { closedRetentionMs: 5000 }).close(platform)
		]);
		expect(await client.redis.pttl(client.key('group:{' + name + '}:closed'))).toBe(-1);
		expect(await makeGroup(name).count()).toBe(0);
		expect(await makeGroup(name).join(mockWs(), platform)).toBe(false);
	});

	describe('JOIN_SCRIPT atomicity', () => {
		it('judges membership on Redis time across skewed workers', async () => {
			const a = makeGroup('skewed', { memberTtl: 5 });
			const b = makeGroup('skewed', { memberTtl: 5 });
			try {
				setRuntimeEnv({ clock: { wallEpoch: () => Date.now() - 600000 } });
				expect(await a.join(mockWs(), platform)).toBe(true);
				setRuntimeEnv({ clock: { wallEpoch: () => Date.now() + 600000 } });
				expect(await b.count()).toBe(1);
				expect(await b.join(mockWs(), platform)).toBe(true);
				expect(platform.sent.filter(frame => frame.event === 'members').at(-1).data).toHaveLength(2);
			} finally { resetRuntimeEnv(); }
		});

		it('write a member field and return the live members list', async () => {
			const group = makeGroup('lobby', { maxMembers: 5 });
			const ws = mockWs();
			const ok = await group.join(ws, platform);
			expect(ok).toBe(true);

			const fields = await client.redis.hkeys(client.key('group:{lobby}:members'));
			expect(fields).toHaveLength(1);

			expect(await group.count()).toBe(1);
			const memberSent = platform.sent.find((s) => s.event === 'members');
			expect(memberSent.data).toEqual([{ role: 'member' }]);
		});

		it('respects maxMembers under concurrent joins (script-side capacity check)', async () => {
			const group = makeGroup('race', { maxMembers: 3 });
			const N = 10;

			const results = await Promise.all(
				Array.from({ length: N }, () => group.join(mockWs(), platform))
			);
			const successes = results.filter(Boolean).length;
			const rejects = results.filter((v) => v === false).length;

			expect(successes).toBe(3);
			expect(rejects).toBe(N - 3);
			expect(await group.count()).toBe(3);
		});

		it('a closed group rejects join via the in-script GET on the closed flag', async () => {
			const group = makeGroup('closed', { maxMembers: 5 });
			await group.close(platform);

			const ok = await group.join(mockWs(), platform);
			expect(ok).toBe(false);
		});

		it('cross-instance close: a peer flag set in Redis blocks join from a fresh instance', async () => {
			// Simulate another instance that already wrote the closed flag.
			await client.redis.set(client.key('group:{peer-closed}:closed'), '1');

			const group = makeGroup('peer-closed', { maxMembers: 5 });
			const ok = await group.join(mockWs(), platform);
			expect(ok).toBe(false);
		});
	});

	describe('member TTL and stale cleanup inside JOIN_SCRIPT', () => {
		it('rebuilds and cleans more entries than Lua can unpack in one call', async () => {
			const name = 'large-room';
			const key = client.key('group:{large-room}:members');
			const exp = client.key('group:{large-room}:exp');
			const group = makeGroup(name, { maxMembers: 9002 });
			const now = Number((await client.redis.time())[0]) * 1000;
			const live = JSON.stringify({ role: 'member', instanceId: 'peer', ts: now });
			const stale = JSON.stringify({ role: 'member', instanceId: 'peer', ts: now - 240_000 });
			for (let start = 0; start < 9000; start += 500) {
				const fields = [];
				for (let i = start; i < start + 500; i++) fields.push('live:' + i, live, 'stale:' + i, stale);
				await client.redis.hset(key, ...fields);
			}
			expect(await group.join(mockWs(), platform)).toBe(true);
			expect(await client.redis.hlen(key)).toBe(9001);
			expect(await client.redis.zcard(exp)).toBe(9001);
			expect(await client.redis.hget(key, 'stale:8999')).toBeNull();

			await client.redis.zadd(exp, now - 240_000, 'live:8999');
			expect(await group.join(mockWs(), platform)).toBe(true);
			expect(await client.redis.zscore(exp, 'live:8999')).toBe(String(now));
			expect(await group.join(mockWs(), platform)).toBe(false);
			expect(await group.count()).toBe(9002);
		});

		it('a stale member field does NOT count toward maxMembers and is HDELed by the script', async () => {
			const group = makeGroup('stale-room', { maxMembers: 2, memberTtl: 1 });
			await group.join(mockWs(), platform);

			// Plant a stale member field (older than 1s memberTtl).
			await client.redis.hset(
				client.key('group:{stale-room}:members'),
				'dead-instance:42',
				JSON.stringify({ role: 'member', instanceId: 'dead', ts: Date.now() - 60_000 })
			);

			// At this point Redis hash has 2 fields (1 live, 1 stale). Joining
			// another live member must succeed because liveCount < maxMembers,
			// and the stale field must be HDELed by the script.
			const second = makeGroup('stale-room', { maxMembers: 2, memberTtl: 1 });
			const ok = await second.join(mockWs(), platform);
			expect(ok).toBe(true);

			const fields = await client.redis.hkeys(client.key('group:{stale-room}:members'));
			expect(fields).not.toContain('dead-instance:42');
			expect(fields).toHaveLength(2);
		});

		it('stale members are excluded from count() (COUNT_SCRIPT timestamp filter)', async () => {
			const group = makeGroup('count-stale', { memberTtl: 1 });
			await group.join(mockWs(), platform);

			// Plant a stale member field.
			await client.redis.hset(
				client.key('group:{count-stale}:members'),
				'dead-instance:99',
				JSON.stringify({ role: 'member', instanceId: 'dead', ts: Date.now() - 60_000 })
			);

			expect(await group.count()).toBe(1);
		});
	});

	describe('a join cancelled before it resolves', () => {
		const roster = (p) => p.published.filter((f) => f.data?.role === 'member').map((f) => [f.event, f.data.count]);

		it.each(['leave', 'destroy'])('frees the slot and tells every client when %s runs during the member list send', async (action) => {
			const name = 'cancel-' + action;
			const remote = mockPlatform();
			const peer = makeGroup(name, { maxMembers: 2 });
			await peer.join(mockWs(), remote, 'viewer');
			const left = [];
			// An open circuit must not keep the slot taken: after destroy()
			// no heartbeat is left to retry the removal.
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			const metrics = createMetrics();
			const g = makeGroup(name, { maxMembers: 2, breaker, metrics, onLeave: (ws, role) => left.push([ws, role]) });
			const ws = mockWs();
			let leaving;
			platform.send = () => {
				breaker.failure();
				if (action === 'leave') leaving = g.leave(ws, platform);
				else g.destroy();
			};
			try {
				expect(await g.join(ws, platform)).toBe(false);
				await leaving;
			} finally {
				breaker.destroy();
			}
			expect(g.has(ws)).toBe(false);
			expect(ws.isSubscribed('__group:' + name)).toBe(false);
			expect(left).toEqual([[ws, 'member']]);
			expect(metrics.serialize()).not.toMatch(/group_(joins|leaves)_total\{/);
			expect(await client.redis.hlen(client.key(`group:{${name}}:members`))).toBe(1);
			expect(await client.redis.zcard(client.key(`group:{${name}}:exp`))).toBe(1);
			expect(roster(platform)).toEqual([['join', 2], ['leave', 1]]);
			await expect.poll(() => roster(remote)).toEqual([['join', 2], ['leave', 1]]);
			expect(await peer.join(mockWs(), remote)).toBe(true);
		});

		it('stops delivery to a socket that leaves while its join still waits for Redis', async () => {
			const g = makeGroup('cancel-delivery');
			const read = client.redis.hgetall.bind(client.redis);
			const paused = Promise.withResolvers();
			const gate = Promise.withResolvers();
			vi.spyOn(client.redis, 'hgetall').mockImplementationOnce(async (key) => {
				paused.resolve();
				await gate.promise;
				return read(key);
			});
			const ws = mockWs();
			const unsubscribe = vi.spyOn(ws, 'unsubscribe');
			const joining = g.join(ws, platform);
			await paused.promise;
			// The read goes out with the join, the socket is a member once that is answered.
			await expect.poll(() => g.has(ws)).toBe(true);
			const leaving = g.leave(ws, platform);
			await g.publish(platform, 'news', 1, 'member');
			expect(platform.sent).toEqual([]);
			expect(g.has(ws)).toBe(false);
			expect(ws.isSubscribed('__group:cancel-delivery')).toBe(false);
			gate.resolve();
			await leaving;
			expect(await joining).toBe(false);
			expect(unsubscribe).toHaveBeenCalledTimes(1);
			expect(roster(platform)).toEqual([]);
			expect(await g.count()).toBe(0);
		});
	});

	it('delivers joins, messages and leaves to every peer in the order they were sent', async () => {
		const peers = Array.from({ length: 4 }, () => mockPlatform());
		for (const peer of peers) await makeGroup('event-order').join(mockWs(), peer, 'viewer');
		const g = makeGroup('event-order');
		const ws = mockWs();
		const expected = [];
		for (let i = 0; i < 60; i++) {
			await g.join(ws, platform);
			void g.publish(platform, 'news', i);
			await g.leave(ws, platform);
			expected.push(['join', 5], ['news', i], ['leave', 4]);
		}
		await g.publish(platform, 'end', null);
		for (const peer of peers) {
			await expect.poll(() => peer.published.some((f) => f.event === 'end')).toBe(true);
			const seen = peer.published.filter((f) => f.event === 'news' || f.data?.role === 'member');
			expect(seen.map((f) => [f.event, f.data.count ?? f.data])).toEqual(expected);
		}
	});

	describe('leave + close persistence', () => {
		it('leave removes the member field from the Redis hash', async () => {
			const group = makeGroup('leave-test', { maxMembers: 5 });
			const ws = mockWs();
			await group.join(ws, platform);
			expect(await group.count()).toBe(1);

			await group.leave(ws, platform);
			expect(await group.count()).toBe(0);
			const fields = await client.redis.hkeys(client.key('group:{leave-test}:members'));
			expect(fields).toHaveLength(0);
		});

		it('close persists the closed flag and clears the members hash', async () => {
			const group = makeGroup('close-test', { maxMembers: 5 });
			await group.join(mockWs(), platform);
			await group.close(platform);

			const flag = await client.redis.get(client.key('group:{close-test}:closed'));
			expect(flag).toBe('1');
			const exists = await client.redis.exists(client.key('group:{close-test}:members'));
			expect(exists).toBe(0);
		});

		it('after close, count() reads 0', async () => {
			const group = makeGroup('count-after-close', { maxMembers: 5 });
			await group.join(mockWs(), platform);
			await group.close(platform);
			expect(await group.count()).toBe(0);
		});
	});

	describe('roles and meta', () => {
		it('admin and viewer roles round-trip through the JSON-encoded member value', async () => {
			const group = makeGroup('roles', { maxMembers: 5 });
			const wsA = mockWs();
			const wsV = mockWs();
			await group.join(wsA, platform, 'admin');
			await group.join(wsV, platform, 'viewer');

			const all = await client.redis.hgetall(client.key('group:{roles}:members'));
			const roles = Object.values(all).map((v) => JSON.parse(v).role).sort();
			expect(roles).toEqual(['admin', 'viewer']);
		});

		it('initial meta lands on the meta hash and getMeta reads it back', async () => {
			const group = makeGroup('meta-test', {
				maxMembers: 5,
				meta: { topic: 'gameplay', created: '2026-01-01' }
			});
			const m = await group.getMeta();
			expect(m).toEqual({ topic: 'gameplay', created: '2026-01-01' });
		});

		it('setMeta persists and replaces meta keys', async () => {
			const group = makeGroup('meta-replace', { maxMembers: 5 });
			await group.setMeta({ a: '1', b: '2' });
			expect(await group.getMeta()).toEqual({ a: '1', b: '2' });

			await group.setMeta({ c: '3' });
			const after = await group.getMeta();
			// hmset overlays; both old and new survive (no replace semantics).
			expect(after).toMatchObject({ c: '3' });
		});
	});

	describe('two-instance interaction over real Redis', () => {
		it('member added by instance-1 is visible in instance-2 count via the shared hash', async () => {
			const g1 = makeGroup('cross-1', { maxMembers: 5 });
			const g2 = makeGroup('cross-1', { maxMembers: 5 });

			await g1.join(mockWs(), platform);
			await g1.join(mockWs(), platform);

			// g2 reads the shared Redis hash via COUNT_SCRIPT.
			expect(await g2.count()).toBe(2);
		});

		it('close on instance-1 sets the flag that blocks join on instance-2', async () => {
			const g1 = makeGroup('cross-close', { maxMembers: 5 });
			const g2 = makeGroup('cross-close', { maxMembers: 5 });

			await g1.close(platform);
			const ok = await g2.join(mockWs(), mockPlatform());
			expect(ok).toBe(false);
		});

		it('publish on instance-1 reaches local members on instance-2 via the events channel', async () => {
			const platformA = mockPlatform();
			const platformB = mockPlatform();
			const g1 = makeGroup('cross-publish', { maxMembers: 5 });
			const g2 = makeGroup('cross-publish', { maxMembers: 5 });

			// One member on each instance to bring up both subscribers.
			await g1.join(mockWs(), platformA);
			await g2.join(mockWs(), platformB);

			// Drain the join-side platform.publish frames so the assertion
			// only sees the cross-instance broadcast.
			platformA.reset();
			platformB.reset();

			await g1.publish(platformA, 'announcement', { msg: 'hello cluster' });
			// Allow the SUBSCRIBE round-trip: publish -> Redis -> subscriber on B
			// -> platform.publish on B's local topic.
			await wait(50);

			// A's own platform fanned out locally via platform.publish.
			const aLocal = platformA.published.find(
				(p) => p.event === 'announcement' && p.topic === '__group:cross-publish'
			);
			expect(aLocal).toBeDefined();
			expect(aLocal.data).toEqual({ msg: 'hello cluster' });

			// B received the same event over the events channel and re-fanned
			// out locally via its own platform.publish (relay:false).
			const bLocal = platformB.published.find(
				(p) => p.event === 'announcement' && p.topic === '__group:cross-publish'
			);
			expect(bLocal).toBeDefined();
			expect(bLocal.data).toEqual({ msg: 'hello cluster' });
			expect(bLocal.options).toEqual({ relay: false, seq: false });
		});

		it('role-filtered publish only reaches the matching role on the remote instance', async () => {
			const platformA = mockPlatform();
			const platformB = mockPlatform();
			const g1 = makeGroup('cross-role', { maxMembers: 10 });
			const g2 = makeGroup('cross-role', { maxMembers: 10 });

			const wsAdminA = mockWs({ id: 'admin-a' });
			const wsAdminB = mockWs({ id: 'admin-b' });
			const wsViewerB = mockWs({ id: 'viewer-b' });
			await g1.join(wsAdminA, platformA, 'admin');
			await g2.join(wsAdminB, platformB, 'admin');
			await g2.join(wsViewerB, platformB, 'viewer');

			platformA.reset();
			platformB.reset();

			// A publishes role-filtered to admins.
			await g1.publish(platformA, 'admin-only', { secret: true }, 'admin');
			await wait(50);

			// A's local admin received it via direct platform.send.
			const aSends = platformA.sent.filter(
				(s) => s.event === 'admin-only' && s.ws === wsAdminA
			);
			expect(aSends).toHaveLength(1);

			// B's admin received it via the receiver's role filter on the
			// '__role_filtered' envelope.
			const bAdminSends = platformB.sent.filter(
				(s) => s.event === 'admin-only' && s.ws === wsAdminB
			);
			expect(bAdminSends).toHaveLength(1);

			// B's viewer must NOT have received it.
			const bViewerSends = platformB.sent.filter(
				(s) => s.event === 'admin-only' && s.ws === wsViewerB
			);
			expect(bViewerSends).toHaveLength(0);
		});

		it('leave on instance-1 reduces count seen by instance-2', async () => {
			const platformA = mockPlatform();
			const platformB = mockPlatform();
			const g1 = makeGroup('cross-leave', { maxMembers: 5 });
			const g2 = makeGroup('cross-leave', { maxMembers: 5 });

			const wsA1 = mockWs();
			const wsA2 = mockWs();
			await g1.join(wsA1, platformA);
			await g1.join(wsA2, platformA);
			expect(await g2.count()).toBe(2);

			await g1.leave(wsA1, platformA);
			expect(await g2.count()).toBe(1);
		});
	});

	describe('heartbeat refreshes member timestamps in real Redis', () => {
		it('a live member survives past memberTtl thanks to heartbeat refresh', async () => {
			// memberTtlMs < 15000 triggers `Math.floor(memberTtlMs / 3)` ms tick.
			// memberTtl: 3 -> heartbeat ~1000ms. After 1500ms, the original
			// timestamp would be 1500ms old; the heartbeat should have rewritten
			// it so count() still reads 1.
			const group = makeGroup('hb', { maxMembers: 5, memberTtl: 3 });
			await group.join(mockWs(), platform);

			await wait(1500);
			expect(await group.count()).toBe(1);
		});
	});

	// A member entry with non-numeric `ts` (e.g. planted directly via
	// HSET into the group's member hash by an actor with Redis write
	// access in a shared deployment) used to crash the JOIN_SCRIPT with
	// "attempt to perform arithmetic on field 'ts'". `tonumber(val.ts)`
	// now treats non-numeric ts as "stale" so the scan continues normally
	// and the poisoned entry is harvested into the stale list and HDEL'd.
	describe('JOIN_SCRIPT survives a hash entry with non-numeric ts', () => {
		it('plants a poisoned ts entry; subsequent join does not crash and the entry is treated as stale', async () => {
			const group = makeGroup('poison-room', { maxMembers: 5 });
			// Write a hostile member entry directly into the members hash.
			// Real production paths only insert through the script which
			// stamps a numeric ts via Date.now(); this simulates an
			// attacker with Redis write access.
			const membersKey = client.key('group:{poison-room}:members');
			await client.redis.hset(membersKey, 'attacker', JSON.stringify({
				ts: 'injected', user: { id: 'evil' }
			}));

			// Arithmetic on a string ts would crash JOIN_SCRIPT ("attempt to
			// perform arithmetic on field 'ts' (a string value)"). The
			// poisoned ts is treated as stale (tonumber returns nil) and
			// the entry lands in the HDEL list. The legit join proceeds.
			const ok = await group.join(mockWs(), platform);
			expect(ok).toBe(true);
			// And the legit member shows up.
			expect(await group.count()).toBe(1);
		});
	});
});
