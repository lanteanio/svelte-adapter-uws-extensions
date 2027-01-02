import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { receivedLists } from '../helpers/group-lists.js';
import { mockWs } from '../helpers/mock-ws.js';
import { createGroup } from '../../src/redis/groups.js';
import { createGroup as createLocalGroup } from 'svelte-adapter-uws/plugins/groups';
import { createCircuitBreaker, CircuitBrokenError } from '../../src/shared/breaker.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { installSteppedClock } from '../helpers/stepped-clock.js';
import { CLEANUP_SCRIPT } from '../../src/shared/scripts.js';
import { evalCached, evalCachedName } from '../../src/shared/eval-cached.js';
import { captureRegistered } from '../helpers/diagnostic-line.js';

function interceptNextGroupLeave(redis, handler) {
	const originalDefine = redis.defineCommand.bind(redis);
	let commandName;
	let originalCommand;
	const defineSpy = vi.spyOn(redis, 'defineCommand').mockImplementation((name, options) => {
		originalDefine(name, options);
		if (!options.lua.includes('GROUP_LEAVE')) return;
		commandName = name;
		originalCommand = redis[name];
		redis[name] = async (...args) => {
			redis[name] = originalCommand;
			defineSpy.mockRestore();
			return handler(originalCommand.bind(redis), args);
		};
	});
	return () => {
		defineSpy.mockRestore();
		if (commandName) redis[commandName] = originalCommand;
	};
}

function failNextGroupLeave(redis) {
	return interceptNextGroupLeave(redis, async () => { throw new Error('leave script failed'); });
}

describe('redis groups', () => {
	let client;
	let platform;
	let group;

	beforeEach(() => {
		client = mockRedisClient('test:');
		platform = mockPlatform();
		group = createGroup(client, 'lobby', { maxMembers: 5, memberTtl: 120 });
	});

	afterEach(() => {
		group.destroy();
	});

	describe('createGroup', () => {
		it('returns a group with the expected API', () => {
			expect(typeof group.join).toBe('function');
			expect(typeof group.leave).toBe('function');
			expect(typeof group.publish).toBe('function');
			expect(typeof group.send).toBe('function');
			expect(typeof group.localMembers).toBe('function');
			expect(typeof group.count).toBe('function');
			expect(typeof group.has).toBe('function');
			expect(typeof group.close).toBe('function');
			expect(typeof group.destroy).toBe('function');
			expect(group.name).toBe('lobby');
		});

		it('throws on empty/non-string name', () => {
			expect(() => createGroup(client, '')).toThrow('non-empty string');
			expect(() => createGroup(client, null)).toThrow('non-empty string');
			expect(() => createGroup(client, 42)).toThrow('non-empty string');
		});

		it('throws on invalid maxMembers', () => {
			expect(() => createGroup(client, 'x', { maxMembers: 0 })).toThrow('positive number');
			expect(() => createGroup(client, 'x', { maxMembers: -1 })).toThrow('positive number');
		});

		it('throws on non-function hooks', () => {
			expect(() => createGroup(client, 'x', { onJoin: 'bad' })).toThrow('function');
			expect(() => createGroup(client, 'x', { onLeave: 42 })).toThrow('function');
			expect(() => createGroup(client, 'x', { onFull: {} })).toThrow('function');
			expect(() => createGroup(client, 'x', { onClose: [] })).toThrow('function');
		});

		it.each([0, -1, 0.1, Infinity, '5000'])('rejects invalid closedRetentionMs %s', invalid => {
			expect(() => createGroup(client, 'room', { closedRetentionMs: invalid })).toThrow(/closedRetentionMs/);
		});

		it('throws on invalid memberTtl', () => {
			expect(() => createGroup(client, 'x', { memberTtl: 0 })).toThrow('positive number');
			expect(() => createGroup(client, 'x', { memberTtl: -1 })).toThrow('positive number');
			expect(() => createGroup(client, 'x', { memberTtl: NaN })).toThrow('positive number');
			expect(() => createGroup(client, 'x', { memberTtl: Infinity })).toThrow('positive number');
		});
	});

	describe('join', () => {
		it('adds member and subscribes to internal topic', async () => {
			const ws = mockWs();
			const result = await group.join(ws, platform);

			expect(result).toBe(true);
			expect(ws.isSubscribed('__group:lobby')).toBe(true);
			expect(await group.count()).toBe(1);
		});

		it('stamps a key-level TTL on the members hash so an abandoned group expires', async () => {
			// The members hash has no engine TTL; a member joining then crashing
			// before the first heartbeat used to leak the roster forever. Join now
			// sets a PEXPIRE with a margin over memberTtl (heartbeat refreshes it
			// while the group stays open, so it only fires once every instance dies).
			const titled = createGroup(client, 'titled', { meta: { title: 'x' } });
			try {
				await titled.join(mockWs(), platform);
				for (const part of ['members', 'exp', 'meta']) {
					// 2 * memberTtl(120s) in ms.
					const left = await client.redis.pttl(client.key('group:{titled}:' + part));
					expect(left, part).toBeGreaterThan(230000);
					expect(left, part).toBeLessThanOrEqual(240000);
				}
			} finally { titled.destroy(); }
		});

		it('takes two round trips, the one of the event included', async () => {
			await group.join(mockWs(), platform);
			const { redis } = client, seen = [];
			let open = 0;
			const answered = () => { open--; };
			const scripts = Object.keys(redis).filter((name) => name.startsWith('ecmd_'));
			for (const name of ['hgetall', 'time', 'publish', 'pipeline', ...scripts]) {
				const run = redis[name];
				redis[name] = (...args) => {
					seen.push([scripts.includes(name) ? 'script' : name, open++ === 0]);
					const reply = new Promise((resolve) => setImmediate(resolve)).then(() => run(...args));
					reply.then(answered, answered);
					return reply;
				};
			}
			expect(await group.join(mockWs(), platform)).toBe(true);
			expect(seen).toEqual([['script', true], ['hgetall', false], ['time', false], ['publish', true]]);
		});

		it('does not read the roster for a join that is likely to be refused', async () => {
			const small = createGroup(client, 'small', { maxMembers: 1 });
			try {
				expect(await small.join(mockWs(), platform)).toBe(true);
				const reads = vi.spyOn(client.redis, 'hgetall');
				expect(await small.join(mockWs(), platform)).toBe(false);
				expect(await small.join(mockWs(), platform)).toBe(false);
				expect(reads).not.toHaveBeenCalled();
			} finally { small.destroy(); }
		});

		it('sends members list to joining ws', async () => {
			const ws = mockWs();
			await group.join(ws, platform);

			const membersSent = platform.sent.filter((s) => s.event === 'members');
			expect(membersSent).toHaveLength(1);
			expect(membersSent[0].topic).toBe('__group:lobby');
			expect(membersSent[0].data).toEqual([{ role: 'member' }]);
		});

		it('publishes the join event worker-local and unsequenced', async () => {
			const ws = mockWs();
			await group.join(ws, platform);

			const joins = platform.published.filter((p) => p.event === 'join');
			expect(joins).toHaveLength(1);
			expect(joins[0].data).toEqual({ role: 'member', count: 1 });
			// The group's own channel reaches the other workers, so the adapter's
			// in-process relay would deliver it to them twice.
			expect(joins[0].options).toEqual({ relay: false, seq: false });
		});

		it('default role is member', async () => {
			const ws = mockWs();
			await group.join(ws, platform);
			expect(group.localMembers()[0].role).toBe('member');
		});

		it('accepts admin and viewer roles', async () => {
			const ws1 = mockWs();
			const ws2 = mockWs();
			await group.join(ws1, platform, 'admin');
			await group.join(ws2, platform, 'viewer');

			const roles = group.localMembers().map((m) => m.role);
			expect(roles).toContain('admin');
			expect(roles).toContain('viewer');
		});

		it('throws on invalid role', async () => {
			const ws = mockWs();
			await expect(group.join(ws, platform, 'superuser')).rejects.toThrow('invalid role');
		});

		it('is idempotent', async () => {
			const ws = mockWs();
			await group.join(ws, platform);
			const pubCount = platform.published.length;

			expect(await group.join(ws, platform)).toBe(true);
			expect(platform.published.length).toBe(pubCount);
			expect(await group.count()).toBe(1);
		});

		it('returns false when group is full', async () => {
			const g = createGroup(client, 'small', { maxMembers: 2, memberTtl: 120 });
			await g.join(mockWs(), platform);
			await g.join(mockWs(), platform);

			expect(await g.join(mockWs(), platform)).toBe(false);
			expect(await g.count()).toBe(2);
			g.destroy();
		});

		it('calls onFull when full', async () => {
			const fullCalls = [];
			const g = createGroup(client, 'small2', {
				maxMembers: 1,
				memberTtl: 120,
				onFull: (ws, role) => fullCalls.push(role)
			});
			await g.join(mockWs(), platform);
			await g.join(mockWs(), platform);

			expect(fullCalls).toEqual(['member']);
			g.destroy();
		});

		it('refuses a full group before onJoin and hands onFull the requested role, as the adapter does', async () => {
			const run = async (make) => {
				const calls = [];
				const g = make({
					maxMembers: 2,
					onJoin: (ws, role) => { calls.push(['join', ws.getUserData().id, role]); return 'viewer'; },
					onFull: (ws, role) => calls.push(['full', ws.getUserData().id, role])
				});
				const joins = [];
				for (const id of ['a', 'b', 'c']) joins.push(await g.join(mockWs({ id }), platform, 'member'));
				g.destroy?.();
				return { joins, calls };
			};
			const local = await run((o) => createLocalGroup('order-local', o));
			const redisSide = await run((o) => createGroup(client, 'order-redis', o));
			expect(local).toEqual({
				joins: [true, true, false],
				calls: [['join', 'a', 'member'], ['join', 'b', 'member'], ['full', 'c', 'member']]
			});
			expect(redisSide).toEqual(local);
		});

		it('when a concurrent join fills the group after the count, the atomic join refuses and onFull gets the requested role', async () => {
			// Both joins pass the count (the group is empty), so both run onJoin;
			// the JOIN script admits one. This race and the per-instance member
			// cap are the only cases where onJoin runs for a join that ends full.
			const calls = [];
			const g = createGroup(client, 'race', {
				maxMembers: 1,
				onJoin: (ws, role) => { calls.push(['join', ws.getUserData().id, role]); return 'viewer'; },
				onFull: (ws, role) => calls.push(['full', ws.getUserData().id, role])
			});
			const joins = await Promise.all([g.join(mockWs({ id: 'a' }), platform), g.join(mockWs({ id: 'b' }), platform)]);
			expect(joins.filter(Boolean)).toHaveLength(1);
			expect(calls.filter(([kind]) => kind === 'join')).toHaveLength(2);
			const loser = joins[0] ? 'b' : 'a';
			expect(calls.filter(([kind]) => kind === 'full')).toEqual([['full', loser, 'member']]);
			expect(await g.count()).toBe(1);
			g.destroy();
		});

		it('a capped join with onJoin below the cap costs one HLEN and no count script; otherwise neither', async () => {
			let seq = 0;
			const cost = async (maxMembers, onJoin) => {
				const g = createGroup(client, 'cost-' + (seq++), { maxMembers, onJoin });
				const evalSpy = vi.spyOn(client.redis, 'eval');
				const hlenSpy = vi.spyOn(client.redis, 'hlen');
				await g.join(mockWs({ id: 'a' }), platform);
				const counted = { hlen: hlenSpy.mock.calls.length, count: evalSpy.mock.calls.filter(([script]) => String(script).includes('GROUP_COUNT')).length };
				evalSpy.mockRestore();
				hlenSpy.mockRestore();
				g.destroy();
				return counted;
			};
			const onJoin = () => {};
			expect(await cost(10, onJoin)).toEqual({ hlen: 1, count: 0 });
			expect(await cost(Infinity, onJoin)).toEqual({ hlen: 0, count: 0 });
			// Without onJoin the JOIN script's refusal has the same outcome.
			expect(await cost(10, undefined)).toEqual({ hlen: 0, count: 0 });
		});

		it('a close() that lands during the capacity read stops the join before onJoin', async () => {
			const calls = [];
			const g = createGroup(client, 'close-during-read', { maxMembers: 5, onJoin: () => { calls.push('join'); } });
			const hlen = client.redis.hlen.bind(client.redis);
			const hlenSpy = vi.spyOn(client.redis, 'hlen').mockImplementation(async (key) => {
				await g.close(platform);
				return hlen(key);
			});
			expect(await g.join(mockWs({ id: 'a' }), platform)).toBe(false);
			expect(calls).toEqual([]);
			hlenSpy.mockRestore();
			g.destroy();
		});

		it('a join of the same socket that completes during the capacity read makes the second one a no-op', async () => {
			const calls = [];
			const g = createGroup(client, 'same-ws', { maxMembers: 5, onJoin: () => { calls.push('join'); } });
			const ws = mockWs({ id: 'a' });
			const hlen = client.redis.hlen.bind(client.redis);
			let first = null;
			const hlenSpy = vi.spyOn(client.redis, 'hlen').mockImplementation(async (key) => {
				// The second join's read resolves only after the first join is done.
				if (first) await first;
				return hlen(key);
			});
			first = g.join(ws, platform);
			const second = g.join(ws, platform);
			expect(await first).toBe(true);
			expect(await second).toBe(true);
			expect(calls).toEqual(['join']);
			expect(await g.count()).toBe(1);
			hlenSpy.mockRestore();
			g.destroy();
		});

		it('a group whose stored entries reach the cap but are partly stale still admits, through the full count', async () => {
			const calls = [];
			const g = createGroup(client, 'stale-full', {
				maxMembers: 2,
				memberTtl: 120,
				onJoin: (ws) => { calls.push(['join', ws.getUserData().id]); },
				onFull: (ws, role) => { calls.push(['full', ws.getUserData().id, role]); }
			});
			const members = client.key('group:{stale-full}:members');
			// Two stored entries, one of them long expired: HLEN says full, the
			// live count says one.
			await client.redis.hset(members, 'old', JSON.stringify({ role: 'member', instanceId: 'gone', ts: Date.now() - 10 * 60 * 1000 }));
			await client.redis.hset(members, 'live', JSON.stringify({ role: 'member', instanceId: 'other', ts: Date.now() }));
			const evalSpy = vi.spyOn(client.redis, 'eval');
			const joined = await g.join(mockWs({ id: 'a' }), platform);
			const countRuns = evalSpy.mock.calls.filter(([script]) => String(script).includes('GROUP_COUNT')).length;
			evalSpy.mockRestore();
			expect(joined).toBe(true);
			expect(countRuns).toBe(1);
			expect(await g.count()).toBe(2);
			const refused = await g.join(mockWs({ id: 'b' }), platform);
			expect(refused).toBe(false);
			// The second join meets two live members and is refused before onJoin.
			expect(calls).toEqual([['join', 'a'], ['full', 'b', 'member']]);
			g.destroy();
		});

		it('matches the adapter onJoin admission contract', async () => {
			const decisions = [false, 'viewer', 'superuser', Promise.resolve('admin')];
			for (const [index, decision] of decisions.entries()) {
				const local = createLocalGroup(`admission-${index}`, { onJoin: () => decision });
				const localPlatform = mockPlatform();
				let localResult;
				let localError;
				try { localResult = local.join(mockWs(), localPlatform, 'member'); }
				catch (err) { localError = err; }

				const g = createGroup(client, `admission-${index}`, { onJoin: () => decision });
				const distributedPlatform = mockPlatform();
				let result;
				let error;
				try { result = await g.join(mockWs(), distributedPlatform, 'member'); }
				catch (err) { error = err; }

				expect(result).toBe(localResult);
				expect(error?.message).toBe(localError?.message);
				expect(await g.count()).toBe(local.count());
				expect(distributedPlatform.published.filter((p) => p.event === 'join')).toHaveLength(localPlatform.published.filter((p) => p.event === 'join').length);
				if (result === true) expect(g.localMembers()[0].role).toBe(local.members()[0].role);
				g.destroy();
			}
		});

		it('refuses onJoin before subscriber, roster and publish side effects', async () => {
			const duplicate = vi.spyOn(client, 'duplicate');
			const g = createGroup(client, 'refused', { onJoin: () => false });

			expect(await g.join(mockWs(), platform)).toBe(false);

			expect(duplicate).not.toHaveBeenCalled();
			expect(await client.redis.hgetall(client.key('group:{refused}:members'))).toEqual({});
			expect(platform.published).toEqual([]);
			expect(platform.sent).toEqual([]);
			g.destroy();
		});

		it('does not write or publish a refused cross-instance join', async () => {
			const allowed = createGroup(client, 'shared-admission');
			const refused = createGroup(client, 'shared-admission', { onJoin: () => false });
			const refusedPlatform = mockPlatform();
			try {
				await allowed.join(mockWs(), platform);
				expect(await refused.join(mockWs(), refusedPlatform)).toBe(false);

				expect(await allowed.count()).toBe(1);
				expect(refused.localMembers()).toEqual([]);
				expect(refusedPlatform.published).toEqual([]);
				expect(platform.published.filter((p) => p.event === 'join')).toHaveLength(1);
			} finally {
				allowed.destroy();
				refused.destroy();
			}
		});

		it('does not install membership when onJoin returns a Promise', async () => {
			const g = createGroup(client, 'async-admission', { onJoin: () => Promise.resolve('admin') });

			await expect(g.join(mockWs(), platform)).rejects.toThrow('group: onJoin must be synchronous');
			expect(await g.count()).toBe(0);
			expect(g.localMembers()).toEqual([]);
			expect(platform.published).toEqual([]);
			g.destroy();
		});

		it('returns false when group is closed', async () => {
			await group.close(platform);
			expect(await group.join(mockWs(), platform)).toBe(false);
		});

		it('atomic maxMembers prevents overfill under concurrent joins', async () => {
			const g = createGroup(client, 'race', { maxMembers: 1, memberTtl: 120 });

			// Both should try to join, only one should succeed
			const ws1 = mockWs();
			const ws2 = mockWs();
			const [r1, r2] = await Promise.all([
				g.join(ws1, platform),
				g.join(ws2, platform)
			]);

			// Exactly one should succeed
			const successes = [r1, r2].filter(Boolean);
			expect(successes).toHaveLength(1);
			expect(await g.count()).toBe(1);
			g.destroy();
		});
	});

	describe('leave', () => {
		it('removes member and unsubscribes', async () => {
			const ws = mockWs();
			await group.join(ws, platform);
			await group.leave(ws, platform);

			expect(await group.count()).toBe(0);
			expect(ws.isSubscribed('__group:lobby')).toBe(false);
		});

		it('publishes leave event', async () => {
			const ws = mockWs();
			await group.join(ws, platform);
			platform.reset();

			await group.leave(ws, platform);

			const leaves = platform.published.filter((p) => p.event === 'leave');
			expect(leaves).toHaveLength(1);
			expect(leaves[0].data).toEqual({ role: 'member', count: 0 });
		});

		it('excludes stale and corrupt roster fields from the leave count', async () => {
			const ws = mockWs();
			await group.join(ws, platform);
			const membersKey = client.key('group:{lobby}:members');
			await client.redis.hset(membersKey, 'expired', JSON.stringify({ role: 'member', instanceId: 'old', ts: 0 }));
			await client.redis.hset(membersKey, 'corrupt', 'not-json');
			platform.reset();

			await group.leave(ws, platform);

			expect(platform.published.find((p) => p.event === 'leave').data).toEqual({ role: 'member', count: 0 });
			expect(await client.redis.hgetall(membersKey)).toEqual({});
		});

		it('calls onLeave hook', async () => {
			const leaveCalls = [];
			const g = createGroup(client, 'hooks2', {
				onLeave: (ws, role) => leaveCalls.push(role)
			});
			const ws = mockWs();
			await g.join(ws, platform);
			await g.leave(ws, platform);
			expect(leaveCalls).toEqual(['member']);
			g.destroy();
		});

		it('is safe for non-member', async () => {
			await group.leave(mockWs(), platform);
			// Should not throw
		});
	});

	it('matches the adapter join and leave event payload shape', async () => {
		const local = createLocalGroup('parity');
		const localPlatform = mockPlatform();
		const localWs = mockWs();
		local.join(localWs, localPlatform, 'admin');
		local.join(mockWs(), localPlatform, 'member');

		const distributed = createGroup(client, 'parity');
		const peer = createGroup(client, 'parity');
		const peerPlatform = mockPlatform();
		const distributedWs = mockWs();
		try {
			await distributed.join(distributedWs, platform, 'admin');
			await peer.join(mockWs(), peerPlatform, 'member');
			const localJoin = localPlatform.published.filter((p) => p.event === 'join').at(-1);
			const distributedJoin = peerPlatform.published.filter((p) => p.event === 'join').at(-1);
			expect(distributedJoin.data).toEqual(localJoin.data);
			expect(distributedJoin.data.count).toBe(2);

			local.leave(localWs, localPlatform);
			await distributed.leave(distributedWs, platform);
			const localLeave = localPlatform.published.filter((p) => p.event === 'leave').at(-1);
			const distributedLeave = platform.published.filter((p) => p.event === 'leave').at(-1);
			expect(distributedLeave.data).toEqual(localLeave.data);
			expect(distributedLeave.data.count).toBe(1);
		} finally {
			distributed.destroy();
			peer.destroy();
		}
	});

	describe('publish', () => {
		it('broadcasts to all members via internal topic', async () => {
			await group.join(mockWs(), platform);
			platform.reset();

			await group.publish(platform, 'chat', { text: 'hello' });

			const pubs = platform.published.filter((p) => p.topic === '__group:lobby');
			expect(pubs).toHaveLength(1);
			expect(pubs[0].event).toBe('chat');
			expect(pubs[0].data).toEqual({ text: 'hello' });
		});

		it('filtered by role: only matching role members receive', async () => {
			const ws1 = mockWs();
			const ws2 = mockWs();
			const ws3 = mockWs();
			await group.join(ws1, platform, 'admin');
			await group.join(ws2, platform, 'member');
			await group.join(ws3, platform, 'admin');
			platform.reset();

			await group.publish(platform, 'admin-msg', { secret: true }, 'admin');

			// Role-filtered uses send() not publish()
			const adminSent = platform.sent.filter((s) => s.event === 'admin-msg');
			expect(adminSent).toHaveLength(2);
			expect(adminSent[0].ws).toBe(ws1);
			expect(adminSent[1].ws).toBe(ws3);
		});

		it('is no-op when group is closed', async () => {
			await group.join(mockWs(), platform);
			await group.close(platform);
			platform.reset();

			await group.publish(platform, 'chat', {});
			expect(platform.published).toHaveLength(0);
		});
	});

	describe('publish - cross-instance role filtering', () => {
		it('remote instances filter role-filtered events locally', async () => {
			// Simulate: instance1 publishes role-filtered, instance2 receives
			const platform2 = mockPlatform();
			const instance1 = createGroup(client, 'cross-role', { memberTtl: 120 });
			const instance2 = createGroup(client, 'cross-role', { memberTtl: 120 });

			const wsAdmin = mockWs();
			const wsMember = mockWs();

			await instance1.join(mockWs(), platform, 'admin');
			await instance2.join(wsAdmin, platform2, 'admin');
			await instance2.join(wsMember, platform2, 'member');
			platform.reset();
			platform2.reset();

			// Publish role-filtered from instance1
			await instance1.publish(platform, 'secret', { data: 'admins-only' }, 'admin');

			// The cross-instance event was published to Redis.
			// Simulate instance2 receiving the __role_filtered event via pub/sub
			// by directly checking what publishEvent sent.
			// In real deployment, the subscriber on instance2 would receive and
			// filter locally. We verify the event structure is correct.
			const publishCalls = [];
			const origPublish = client.redis.publish;
			client.redis.publish = async (ch, msg) => {
				publishCalls.push(JSON.parse(msg));
				return origPublish.call(client.redis, ch, msg);
			};

			await instance1.publish(platform, 'secret2', { data: 'test' }, 'admin');

			const filtered = publishCalls.find((p) => p.event === '__role_filtered');
			expect(filtered).toBeDefined();
			expect(filtered.data.event).toBe('secret2');
			expect(filtered.data.role).toBe('admin');

			instance1.destroy();
			instance2.destroy();
		});
	});

	describe('send', () => {
		it('sends to a single member', async () => {
			const ws = mockWs();
			await group.join(ws, platform);
			platform.reset();

			group.send(platform, ws, 'whisper', { text: 'hi' });

			expect(platform.sent).toHaveLength(1);
			expect(platform.sent[0].ws).toBe(ws);
			expect(platform.sent[0].event).toBe('whisper');
		});

		it('throws for non-member ws', () => {
			expect(() => group.send(platform, mockWs(), 'msg', {}))
				.toThrow('not a member');
		});
	});

	describe('localMembers / count / has', () => {
		it('localMembers() returns array with ws and role', async () => {
			const ws = mockWs();
			await group.join(ws, platform, 'admin');

			const m = group.localMembers();
			expect(m).toHaveLength(1);
			expect(m[0].ws).toBe(ws);
			expect(m[0].role).toBe('admin');
		});

		it('count() returns total member count', async () => {
			expect(await group.count()).toBe(0);
			await group.join(mockWs(), platform);
			expect(await group.count()).toBe(1);
			await group.join(mockWs(), platform);
			expect(await group.count()).toBe(2);
		});

		it('has() returns true for members, false otherwise', async () => {
			const ws = mockWs();
			expect(group.has(ws)).toBe(false);

			await group.join(ws, platform);
			expect(group.has(ws)).toBe(true);

			await group.leave(ws, platform);
			expect(group.has(ws)).toBe(false);
		});
	});

	describe('meta', () => {
		it('get/set metadata', async () => {
			await group.setMeta({ game: 'chess', round: 1 });
			const meta = await group.getMeta();
			expect(meta.game).toBe('chess');
			expect(meta.round).toBe('1'); // Redis stores as strings
		});

		it('initial meta from options is stored', async () => {
			const g = createGroup(client, 'with-meta', { meta: { game: 'chess' } });
			const meta = await g.getMeta();
			expect(meta.game).toBe('chess');
			g.destroy();
		});

		it('retries failed initial meta write on getMeta', async () => {
			const warnSpy = vi.spyOn(console, 'warn').mockImplementation(() => {});
			const hostile = 'hmset failed ' + String.fromCodePoint(0x85, 0x202e, 0x5e9);
			const origHmset = client.redis.hmset;
			let failOnce = true;
			client.redis.hmset = async (...args) => {
				if (failOnce) {
					failOnce = false;
					throw new Error(hostile);
				}
				return origHmset.apply(client.redis, args);
			};

			const g = createGroup(client, 'meta-retry', { meta: { game: 'go' } });
			await new Promise((r) => setTimeout(r, 10));

			client.redis.hmset = origHmset;
			const meta = await g.getMeta();
			expect(meta.game).toBe('go');
			expect(warnSpy).toHaveBeenCalledOnce();
			const line = warnSpy.mock.calls[0][0];
			expect(line).toMatch(/^\[lantean\/diagnostic source=svelte-adapter-uws-extensions component=runtime\.redis\.groups event=redis\.groups\.meta-initialize\.failed severity=warn\]/);
			expect(line).not.toMatch(/[\u0000-\u001f\u007f-\uffff]/);
			expect(JSON.parse(line.slice(line.indexOf('{'))).attributes).toEqual({
				group: 'meta-retry',
				error: { name: 'Error', code: null, message: hostile }
			});
			warnSpy.mockRestore();
			g.destroy();
		});

		it('setMeta clears metaInitError so getMeta does not overwrite newer data', async () => {
			const origHmset = client.redis.hmset;
			let failOnce = true;
			client.redis.hmset = async (...args) => {
				if (failOnce) {
					failOnce = false;
					throw new Error('hmset failed');
				}
				return origHmset.apply(client.redis, args);
			};

			const g = createGroup(client, 'meta-overwrite', { meta: { game: 'go' } });
			await new Promise((r) => setTimeout(r, 10));

			client.redis.hmset = origHmset;
			await g.setMeta({ game: 'chess' });

			const meta = await g.getMeta();
			expect(meta.game).toBe('chess');
			g.destroy();
		});
	});

	describe('close', () => {
		it('publishes close event', async () => {
			await group.join(mockWs(), platform);
			platform.reset();

			await group.close(platform);

			const closes = platform.published.filter((p) => p.event === 'close');
			expect(closes).toHaveLength(1);
		});

		it('unsubscribes all members', async () => {
			const ws1 = mockWs();
			const ws2 = mockWs();
			await group.join(ws1, platform);
			await group.join(ws2, platform);

			await group.close(platform);

			expect(ws1.isSubscribed('__group:lobby')).toBe(false);
			expect(ws2.isSubscribed('__group:lobby')).toBe(false);
		});

		it('clears member list', async () => {
			await group.join(mockWs(), platform);
			await group.close(platform);

			expect(await group.count()).toBe(0);
			expect(group.localMembers()).toEqual([]);
		});

		it('reports a rejection of an async event hook with the group and the hook', async () => {
			const sink = captureRegistered();
			const failing = (hook) => async () => { throw new Error(hook + ' failed'); };
			const g = createGroup(client, 'async-hooks', {
				maxMembers: 1, onLeave: failing('onLeave'), onFull: failing('onFull'), onClose: failing('onClose')
			});
			try {
				const member = mockWs({});
				expect(await g.join(member, platform)).toBe(true);
				expect(await g.join(mockWs({}), platform)).toBe(false);
				await g.leave(member, platform);
				await g.close(platform);
				await new Promise((resolve) => setImmediate(resolve));
				const failed = sink.records.filter((record) => record.event === 'redis.groups.event-hook.failed');
				expect(failed.map(({ attributes }) => [attributes.group, attributes.hook, attributes.error.message])).toEqual(
					['onFull', 'onLeave', 'onClose'].map((hook) => ['async-hooks', hook, hook + ' failed'])
				);
			} finally {
				g.destroy();
				sink.stop();
			}
		});

		it('calls onClose hook', async () => {
			let called = false;
			const g = createGroup(client, 'close-hook', { onClose: () => { called = true; } });
			await g.close(platform);
			expect(called).toBe(true);
			g.destroy();
		});

		it('subsequent joins return false', async () => {
			await group.close(platform);
			expect(await group.join(mockWs(), platform)).toBe(false);
		});

		it('subsequent publish is no-op', async () => {
			await group.close(platform);
			platform.reset();
			await group.publish(platform, 'chat', {});
			expect(platform.published).toHaveLength(0);
		});

		it('closing twice is safe', async () => {
			await group.close(platform);
			await group.close(platform); // should not throw
		});
	});

	describe('platform update', () => {
		it('uses the latest platform for remote event forwarding', async () => {
			const platform1 = mockPlatform();
			const platform2 = mockPlatform();
			const g = createGroup(client, 'platform-update', { memberTtl: 120 });

			// Join with platform1 to set up subscriber
			const ws1 = mockWs();
			await g.join(ws1, platform1);
			platform1.reset();

			// Join with platform2 - subscriber should update its platform ref
			const ws2 = mockWs();
			await g.join(ws2, platform2);
			platform2.reset();

			// Simulate a remote event via Redis pub/sub
			const channel = client.key('group:{platform-update}:events');
			const msg = JSON.stringify({
				instanceId: 'remote-instance',
				event: 'chat',
				data: { text: 'hello' }
			});
			await client.redis.publish(channel, msg);

			// The event should have been forwarded using platform2 (latest), not platform1
			const chatEvents = platform2.published.filter((p) => p.event === 'chat');
			expect(chatEvents).toHaveLength(1);
			expect(chatEvents[0].options).toEqual({ relay: false, seq: false });
			expect(platform1.published.filter((p) => p.event === 'chat')).toHaveLength(0);

			g.destroy();
		});
	});

	describe('member lists and overlapping events', () => {
		const event = (kind, extra) => JSON.stringify({ instanceId: 'other-server', event: kind, data: { role: 'admin', count: 2 }, ...extra });
		const listsFor = (ws) => platform.sent.filter((frame) => frame.ws === ws && frame.event === 'members').map((frame) => frame.data.map(({ role }) => role));
		const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
		let group, ws;

		beforeEach(async () => {
			receivedLists(platform);
			group = createGroup(client, 'lists');
			ws = mockWs();
			await group.join(ws, platform);
		});
		afterEach(() => group.destroy());
		const deliver = (kind, extra) => client.redis.publish(client.key('group:{lists}:events'), event(kind, extra));

		it.each([
			['no newer than the list', () => ({ id: 'x:1', at: Date.now() - 60000 }), 2],
			['newer than the list', () => ({ id: 'x:1', at: Date.now() + 60000 }), 1],
			['from a release that sends no time', () => ({}), 2]
		])('after an event %s', async (_label, extra, lists) => {
			await deliver('join', extra());
			await wait(250);
			expect(listsFor(ws)).toHaveLength(lists);
			expect(listsFor(ws).at(-1)).toEqual(['member']);
		});

		it('puts a change that arrives during the roster read into the list', async () => {
			const late = mockWs();
			const hgetall = client.redis.hgetall.bind(client.redis);
			client.redis.hgetall = async (...args) => {
				const entries = await hgetall(...args);
				await deliver('join', { id: 'x:1', at: Date.now() + 60000 });
				await deliver('join', { id: 'x:2', at: Date.now() + 60000 });
				await deliver('leave', { id: 'x:2', at: Date.now() + 60000 });
				await wait(5);
				return entries;
			};
			await group.join(late, platform);
			expect(listsFor(late)).toEqual([['member', 'member', 'admin']]);
		});

		it('corrects a member counted twice although another join on its way makes the numbers equal', async () => {
			const reader = mockWs(), roster = client.key('group:{lists}:members');
			const seat = (id) => client.redis.hset(roster, id, JSON.stringify({ role: 'admin', ts: Date.now() }));
			await seat('x:1');
			const first = Date.now();
			await wait(5);
			await group.join(reader, platform);
			expect(listsFor(reader)).toEqual([['member', 'admin', 'member']]);
			await deliver('join', { id: 'x:1', at: first });
			await seat('x:2');
			const second = Date.now();
			await wait(250);
			// The client shows two admins and there are two, but not the same two.
			expect(listsFor(reader)).toHaveLength(1);
			await deliver('join', { id: 'x:2', at: second });
			await expect.poll(() => listsFor(reader).length).toBe(2);
			expect(listsFor(reader)[1].toSorted()).toEqual(['admin', 'admin', 'member', 'member']);
		});

		it('sends nothing to a member who left, and nothing after destroy()', async () => {
			const second = mockWs();
			await group.join(second, platform);
			await deliver('join', {});
			await wait(5);
			await group.leave(second, platform);
			group.destroy();
			await wait(250);
			expect(listsFor(ws)).toHaveLength(1);
			expect(listsFor(second)).toHaveLength(1);
		});

		it('checks lists that were sent in another order than they were read', async () => {
			const [first, second] = [mockWs(), mockWs()];
			const publish = client.redis.publish.bind(client.redis);
			const gate = Promise.withResolvers();
			client.redis.publish = async (...args) => { client.redis.publish = publish; await gate.promise; return publish(...args); };
			const held = group.join(first, platform);
			await expect.poll(() => client.redis.publish === publish).toBe(true);
			await wait(20);
			const between = Date.now();
			await wait(20);
			await group.join(second, platform);
			gate.resolve();
			await held;
			await deliver('join', { id: 'x:1', at: between });
			await expect.poll(() => listsFor(second).length).toBe(2);
			expect(listsFor(second)[1]).toEqual(['member', 'member', 'member']);
		});

		it.each([
			['here', async (gone) => { failNextGroupLeave(client.redis); await group.leave(gone.ws, platform); }],
			['on another server', (gone) => deliver('leave', { id: gone.id })]
		])('leaves out a member who left %s before Redis removed the entry', async (_label, leave) => {
			const gone = { ws: mockWs(), id: 'x:1' }, reader = mockWs(), late = mockWs();
			await group.join(gone.ws, platform, 'admin');
			await client.redis.hset(client.key('group:{lists}:members'), gone.id, JSON.stringify({ role: 'admin', ts: Date.now() }));
			await group.join(reader, platform);
			expect(listsFor(reader)[0].toSorted()).toEqual(['admin', 'admin', 'member', 'member']);
			await leave(gone);
			await wait(250);
			// The leave event has already corrected this client. A list for all changes nothing.
			for (const list of listsFor(reader).slice(1)) expect(list.toSorted()).toEqual(['admin', 'member', 'member']);
			await group.join(late, platform);
			expect(listsFor(late)[0].toSorted()).toEqual(['admin', 'member', 'member', 'member']);
		});

		it.each([
			['destroy()', () => group.destroy()],
			['close()', () => group.close(platform)]
		])('sends no list read before %s', async (_label, stop) => {
			const hgetall = client.redis.hgetall.bind(client.redis);
			const gate = Promise.withResolvers();
			let reading = false;
			client.redis.hgetall = async (...args) => { reading = true; await gate.promise; return hgetall(...args); };
			await deliver('join', {});
			await expect.poll(() => reading).toBe(true);
			await stop();
			gate.resolve();
			await wait(20);
			expect(listsFor(ws)).toHaveLength(1);
		});

		describe('a seat that is given back before its join was announced', () => {
			let far, farPlatform, early, late;
			beforeEach(async () => {
				farPlatform = receivedLists(mockPlatform());
				far = createGroup(client, 'lists', { memberTtl: 1 });
				early = mockWs();
				// Not in the millisecond of the joins around it, which would send lists again.
				await wait(5);
				await far.join(early, farPlatform);
				await wait(5);
			});
			afterEach(() => far.destroy());
			const farLists = (ws) => farPlatform.sent.filter((frame) => frame.ws === ws && frame.event === 'members').map((frame) => frame.data.map(({ role }) => role).toSorted());

			/** Someone joins on each server while this join reads the roster, then the socket leaves. */
			async function cancelledJoin(target, targetPlatform, here) {
				late = mockWs();
				const socket = mockWs(), hgetall = client.redis.hgetall;
				client.redis.hgetall = async (...args) => {
					client.redis.hgetall = hgetall;
					await far.join(late, farPlatform, 'viewer');
					if (here) await group.join(here, platform, 'viewer');
					void target.leave(socket, targetPlatform);
					return hgetall(...args);
				};
				return target.join(socket, targetPlatform, 'admin');
			}

			it('is taken out of the lists read meanwhile, on both servers and without an event', async () => {
				const here = mockWs();
				expect(await cancelledJoin(group, platform, here)).toBe(false);
				expect(farLists(late)[0]).toContain('admin');
				const present = ['member', 'member', 'viewer', 'viewer'];
				await expect.poll(() => farLists(late).at(-1)).toEqual(present);
				await expect.poll(() => listsFor(here).at(-1).toSorted()).toEqual(present);
				for (const { published } of [platform, farPlatform]) expect(published.filter(({ event }) => event === 'leave')).toEqual([]);
				// Nobody who had a list from before the join gets another one for it.
				expect(farLists(early)).toHaveLength(1);
			});

			it('is taken out of a list if Redis removed it between reading the roster and the clock', async () => {
				const { hgetall, publish, time } = client.redis;
				const socket = mockWs(), reading = Promise.withResolvers(), removed = Promise.withResolvers(), listed = Promise.withResolvers();
				late = mockWs();
				client.redis.hgetall = async (...args) => {
					client.redis.hgetall = hgetall;
					await null;
					client.redis.time = async () => {
						client.redis.time = time;
						reading.resolve();
						await removed.promise;
						await wait(5);
						return time();
					};
					void far.join(late, farPlatform, 'viewer').then(listed.resolve);
					await reading.promise;
					void group.leave(socket, platform);
					return hgetall(...args);
				};
				client.redis.publish = async (channel, raw) => {
					if (JSON.parse(raw).gone) { removed.resolve(); await listed.promise; }
					return publish(channel, raw);
				};
				expect(await group.join(socket, platform, 'admin')).toBe(false);
				await listed.promise;
				expect(farLists(late)).toEqual([['admin', 'member', 'member', 'viewer']]);
				await expect.poll(() => farLists(late).at(-1)).toEqual(['member', 'member', 'viewer']);
			});

			it('is taken out once the heartbeat freed it, after a rollback that failed', async () => {
				const beating = createGroup(client, 'lists', { memberTtl: 1 });
				const removed = vi.spyOn(client.redis, 'pipeline');
				failNextGroupLeave(client.redis);
				expect(await cancelledJoin(beating, platform)).toBe(false);
				expect(farLists(late)[0]).toContain('admin');
				await expect.poll(() => farLists(late).at(-1), { timeout: 3000 }).toEqual(['member', 'member', 'viewer']);
				expect(removed).toHaveBeenCalled();
				beating.destroy();
			});

			it.each([
				['was read before the seat was taken', () => ({ from: Date.now() + 60000 }), 1],
				['was read after the seat was taken', () => ({ from: 1 }), 2],
				['was sent before the join, whose time is unknown', () => ({ age: -60000 }), 1],
				['was sent after the join, whose time is unknown', () => ({ age: 60000 }), 2]
			])('leaves alone a list unless it can hold the seat: one that %s', async (_label, gone, lists) => {
				const holder = mockWs(), roster = client.key('group:{lists}:members');
				await client.redis.hset(roster, 'x:1', JSON.stringify({ role: 'admin', ts: Date.now() }));
				await group.join(holder, platform);
				expect(listsFor(holder)[0]).toContain('admin');
				await client.redis.hdel(roster, 'x:1');
				await deliver('__role_filtered', { data: { event: 'leave', role: '' }, gone: { id: 'x:1', age: 0, ...gone() } });
				await wait(250);
				expect(listsFor(holder)).toHaveLength(lists);
				// This one never held it.
				expect(listsFor(ws)).toHaveLength(1);
				expect(platform.published.filter(({ event }) => event === 'leave')).toEqual([]);
			});

			it.each([
				['confirmed', ['join', 'leave']],
				// A server that joined in after the leave event can have the member in its lists.
				// The removal that failed may also have removed others, so all lists are checked.
				['failed', ['join', 'leave', '__role_filtered', '__role_filtered']]
			])('is mentioned after a leave only if its removal %s', async (removal, events) => {
				const publish = vi.spyOn(client.redis, 'publish');
				const beating = createGroup(client, 'lists', { memberTtl: 1 }), member = mockWs();
				await beating.join(member, platform);
				if (removal === 'failed') failNextGroupLeave(client.redis);
				await beating.leave(member, platform);
				await wait(800);
				expect(publish.mock.calls.map(([, raw]) => JSON.parse(raw).event)).toEqual(events);
				beating.destroy();
			});
		});

		it('tries again after a heartbeat when the roster cannot be read', async () => {
			const quick = createGroup(client, 'quick', { memberTtl: 1 });
			const member = mockWs();
			await quick.join(member, platform);
			const hgetall = client.redis.hgetall.bind(client.redis);
			let reads = 0;
			client.redis.hgetall = async (...args) => { if (++reads < 3) throw new Error('LOADING'); return hgetall(...args); };
			const started = performance.now();
			await client.redis.publish(client.key('group:{quick}:events'), event('join', {}));
			await expect.poll(() => listsFor(member).length, { timeout: 5000 }).toBe(2);
			expect(reads).toBe(3);
			expect(performance.now() - started).toBeGreaterThan(600);
			quick.destroy();
		});
	});

	describe('remote close', () => {
		it('remote close clears local members and unsubscribes ws', async () => {
			// Simulate two instances sharing the same Redis
			const platform2 = mockPlatform();
			const instance1 = createGroup(client, 'remote-close', { memberTtl: 120 });
			const instance2 = createGroup(client, 'remote-close', { memberTtl: 120 });

			const ws1 = mockWs();
			const ws2 = mockWs();

			await instance1.join(ws1, platform);
			await instance2.join(ws2, platform2);

			// Instance1 closes the group
			await instance1.close(platform);

			// Instance2 should have received the close event via pub/sub
			// and cleaned up its local members
			expect(instance2.localMembers()).toEqual([]);
			expect(instance2.has(ws2)).toBe(false);
			expect(ws2.isSubscribed('__group:remote-close')).toBe(false);

			// Remote close should use relay: false
			const closeEvents = platform2.published.filter((p) => p.event === 'close');
			expect(closeEvents).toHaveLength(1);
			expect(closeEvents[0].options).toEqual({ relay: false, seq: false });

			instance1.destroy();
			instance2.destroy();
		});

		it('remote close fires onClose callback', async () => {
			let closeCalled = false;
			const instance1 = createGroup(client, 'remote-close-hook', { memberTtl: 120 });
			const instance2 = createGroup(client, 'remote-close-hook', {
				memberTtl: 120,
				onClose: () => { closeCalled = true; }
			});

			await instance1.join(mockWs(), platform);
			await instance2.join(mockWs(), mockPlatform());

			await instance1.close(platform);

			expect(closeCalled).toBe(true);

			instance1.destroy();
			instance2.destroy();
		});

		it('remote close prevents further joins', async () => {
			const instance1 = createGroup(client, 'remote-close-join', { memberTtl: 120 });
			const instance2 = createGroup(client, 'remote-close-join', { memberTtl: 120 });

			await instance1.join(mockWs(), platform);
			await instance2.join(mockWs(), mockPlatform());

			await instance1.close(platform);

			// The closed key is set in Redis, so instance2 should reject new joins
			const ws = mockWs();
			expect(await instance2.join(ws, mockPlatform())).toBe(false);

			instance1.destroy();
			instance2.destroy();
		});
	});

	describe('hooks', () => {
		it('API shape includes hooks with subscribe, unsubscribe, and close', () => {
			expect(typeof group.hooks.subscribe).toBe('function');
			expect(typeof group.hooks.unsubscribe).toBe('function');
			expect(typeof group.hooks.close).toBe('function');
		});

		it('hooks.subscribe auto-joins when subscribing to the group topic', async () => {
			const ws = mockWs();
			await group.hooks.subscribe(ws, '__group:lobby', { platform });

			expect(group.has(ws)).toBe(true);
			expect(await group.count()).toBe(1);
		});

		it('hooks.subscribe holds back a client that leaves and joins in turn', async () => {
			const ws = mockWs();
			const enter = () => group.hooks.subscribe(ws, '__group:lobby', { platform });
			const exit = () => group.hooks.unsubscribe(ws, '__group:lobby', { platform });
			const lists = () => platform.sent.filter((s) => s.ws === ws && s.event === 'members').length;
			const announced = () => platform.published.filter((p) => p.event === 'join' || p.event === 'leave').length;

			expect(await enter()).toBeUndefined();
			for (let i = 0; i < 20; i++) expect(await enter()).toBeUndefined();
			await exit();
			expect([lists(), announced()]).toEqual([1, 2]);

			// Gone before its turn: nobody hears of it.
			const gone = [enter(), enter()];
			await exit();
			expect(await Promise.all(gone)).toEqual(['RATE_LIMITED', 'RATE_LIMITED']);
			expect([lists(), announced()]).toEqual([1, 2]);

			const started = Date.now();
			const back = [enter(), enter()];
			await new Promise((r) => setTimeout(r, 20));
			expect(lists()).toBe(1);
			expect(await Promise.all(back)).toEqual([undefined, undefined]);
			expect(Date.now() - started).toBeLessThan(1000);
			expect([lists(), announced(), await group.count()]).toEqual([2, 3, 1]);
		});

		it('hooks.subscribe gives up the wait on close and destroy, and a direct join never waits', async () => {
			for (const end of ['close', 'destroy']) {
				const g = createGroup(client, end);
				const ws = mockWs(), topic = '__group:' + end;
				await g.hooks.subscribe(ws, topic, { platform });
				await g.leave(ws, platform);
				await g.join(ws, platform);
				await g.leave(ws, platform);
				const waiting = g.hooks.subscribe(ws, topic, { platform });
				if (end === 'close') await g.hooks.close(ws, { platform }); else g.destroy();
				expect(await waiting).toBe(false);
				expect(await g.count()).toBe(0);
				g.destroy();
			}
		});

		it('hooks.subscribe refuses a client that server code takes out during its join', async () => {
			const topic = '__group:lobby', enter = (ws) => group.hooks.subscribe(ws, topic, { platform });
			const joining = mockWs(), waiting = mockWs();
			const running = enter(joining);
			await group.leave(joining, platform);
			expect(await running).toBe(false);

			await enter(waiting);
			await group.hooks.unsubscribe(waiting, topic, { platform });
			const second = enter(waiting);
			await group.leave(waiting, platform);
			expect(await second).toBe(false);
			expect(await group.count()).toBe(0);
		});

		it('hooks.subscribe asks a client to try again whose join ended with an unsubscribe', async () => {
			const ws = mockWs(), topic = '__group:lobby';
			const running = group.hooks.subscribe(ws, topic, { platform });
			await group.hooks.unsubscribe(ws, topic, { platform });
			expect(await running).toBe('RATE_LIMITED');
		});

		it('hooks.subscribe lets a refused client ask again at once', async () => {
			let open = false;
			const g = createGroup(client, 'door', { onJoin: () => open ? undefined : false });
			const ws = mockWs();
			const ask = () => g.hooks.subscribe(ws, '__group:door', { platform });
			expect(await ask()).toBe(false);
			open = true;
			const started = Date.now();
			expect(await ask()).toBeUndefined();
			expect(Date.now() - started).toBeLessThan(200);
			g.destroy();
		});

		it('hooks.subscribe ignores unrelated topics', async () => {
			const ws = mockWs();
			await group.hooks.subscribe(ws, 'other-topic', { platform });

			expect(group.has(ws)).toBe(false);
		});

		it('hooks.unsubscribe auto-leaves the group', async () => {
			const ws = mockWs();
			await group.join(ws, platform);
			platform.reset();

			await group.hooks.unsubscribe(ws, '__group:lobby', { platform });

			expect(group.has(ws)).toBe(false);
			expect(await group.count()).toBe(0);
		});

		it('hooks.close leaves the group', async () => {
			const ws = mockWs();
			await group.join(ws, platform);
			platform.reset();

			await group.hooks.close(ws, { platform });

			expect(group.has(ws)).toBe(false);
		});
	});

	describe('stale member cleanup', () => {
		it('heartbeat removes stale entries from crashed instances', async () => {
			// Use a short memberTtl so the heartbeat interval is 5s (the minimum)
			const g = createGroup(client, 'cleanup-test', { memberTtl: 10 });
			const membersKey = client.key('group:{cleanup-test}:members');

			// Add a live member so the heartbeat runs
			const ws = mockWs();
			await g.join(ws, platform);

			// Insert a stale member entry directly into Redis after join
			// (join's Lua script cleans stale entries, so we add it afterwards)
			const staleData = JSON.stringify({
				role: 'member',
				instanceId: 'dead-instance',
				ts: Date.now() - 20_000 // 20 seconds ago, well past 10s TTL
			});
			await client.redis.hset(membersKey, 'dead-instance:1', staleData);

			// Verify stale entry exists before heartbeat
			let all = await client.redis.hgetall(membersKey);
			expect(Object.keys(all)).toContain('dead-instance:1');

			// Wait for the heartbeat to fire (interval is max(memberTtlMs/3, 5000) = 5s)
			// We use real timers, so wait just past the interval.
			await new Promise((r) => setTimeout(r, 5100));

			// Stale entry should be cleaned up
			all = await client.redis.hgetall(membersKey);
			expect(Object.keys(all)).not.toContain('dead-instance:1');

			g.destroy();
		}, 10000);
	});

	describe('close under broken breaker', () => {
		it('throws when breaker is broken so peers learn about the close', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			const g = createGroup(client, 'breaker-close', { breaker, memberTtl: 120 });

			const ws = mockWs();
			await g.join(ws, platform);

			// Break the circuit
			breaker.failure();
			expect(breaker.state).toBe('broken');

			await expect(g.close(platform)).rejects.toThrow(CircuitBrokenError);

			// isClosed should NOT be set - the group is still open
			// so new joins on a peer instance should still succeed
			breaker.reset();
			const ws2 = mockWs();
			expect(await g.join(ws2, platform)).toBe(true);

			g.destroy();
		});

		it('close succeeds after breaker recovers', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			const g = createGroup(client, 'breaker-recover', { breaker, memberTtl: 120 });

			const ws = mockWs();
			await g.join(ws, platform);

			breaker.failure();
			await expect(g.close(platform)).rejects.toThrow(CircuitBrokenError);

			breaker.reset();
			await g.close(platform);

			// Now the group is actually closed
			expect(await g.join(mockWs(), platform)).toBe(false);

			g.destroy();
		});

		it('peer instance rejects joins after close persists to Redis', async () => {
			const g1 = createGroup(client, 'peer-close', { memberTtl: 120 });
			const g2 = createGroup(client, 'peer-close', { memberTtl: 120 });

			await g1.join(mockWs(), platform);
			await g2.join(mockWs(), mockPlatform());

			// g1 closes successfully - closedKey is set in Redis
			await g1.close(platform);

			// g2 should reject new joins because it reads closedKey from Redis
			expect(await g2.join(mockWs(), mockPlatform())).toBe(false);

			g1.destroy();
			g2.destroy();
		});
	});

	describe('leave when the roster removal fails', () => {
		it('still ends the local membership, publishes leave and fires onLeave', async () => {
			const leaveCalls = [];
			const g = createGroup(client, 'hdel-fail', {
				onLeave: (ws, role) => leaveCalls.push(role)
			});
			const ws = mockWs();
			await g.join(ws, platform);
			platform.reset();

			const restoreLeave = failNextGroupLeave(client.redis);
			try {
				await g.leave(ws, platform);
			} finally {
				restoreLeave();
			}

			expect(g.has(ws)).toBe(false);
			expect(platform.published.filter((p) => p.event === 'leave')).toHaveLength(1);
			expect(leaveCalls).toEqual(['member']);
			g.destroy();
		});

		it('the next heartbeat removes a roster field whose HDEL failed', async () => {
			const g = createGroup(client, 'hdel-retry', { memberTtl: 1 });
			const membersKey = client.key('group:{hdel-retry}:members');
			const ws = mockWs();
			await g.join(ws, platform);

			const restoreLeave = failNextGroupLeave(client.redis);
			try {
				await g.leave(ws, platform);
				expect(Object.keys(await client.redis.hgetall(membersKey))).toHaveLength(1);
				await new Promise((r) => setTimeout(r, 800));
			} finally {
				restoreLeave();
			}
			expect(g.has(ws)).toBe(false);
			expect(await client.redis.hgetall(membersKey)).toEqual({});
			g.destroy();
		});

		it('a leave under a broken breaker is removed from the roster once it recovers', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			const leaveCalls = [];
			const g = createGroup(client, 'leave-breaker', { breaker, memberTtl: 1, onLeave: (ws, role) => leaveCalls.push(role) });
			const membersKey = client.key('group:{leave-breaker}:members');
			const ws = mockWs();
			await g.join(ws, platform);
			platform.reset();

			breaker.failure();
			await g.leave(ws, platform);
			expect(g.has(ws)).toBe(false);
			expect(platform.published.filter((p) => p.event === 'leave')).toHaveLength(1);
			expect(leaveCalls).toEqual(['member']);

			breaker.reset();
			await new Promise((r) => setTimeout(r, 800));
			expect(await client.redis.hgetall(membersKey)).toEqual({});
			expect(g.has(ws)).toBe(false);
			g.destroy();
			breaker.destroy();
		});
	});

	describe('leave keeps the roster consistent on hdel failure', () => {
		it('count() counts the member until its removal is retried', async () => {
			const ws = mockWs();
			await group.join(ws, platform);

			const restoreLeave = failNextGroupLeave(client.redis);
			try {
				await group.leave(ws, platform);
				expect(group.has(ws)).toBe(false);
				expect(await group.count()).toBe(1);
			} finally {
				restoreLeave();
			}
		});
	});

	describe('subscriber poisoning on startup failure', () => {
		it('does not poison subscriber when subscribe() fails', async () => {
			const origDuplicate = client.duplicate.bind(client);
			let failOnce = true;
			client.duplicate = (overrides) => {
				const dup = origDuplicate(overrides);
				const origSub = dup.subscribe.bind(dup);
				dup.subscribe = async (ch) => {
					if (failOnce) {
						failOnce = false;
						throw new Error('subscribe failed');
					}
					return origSub(ch);
				};
				return dup;
			};

			const g = createGroup(client, 'poison-test', { memberTtl: 120 });
			const ws1 = mockWs();

			// First join should fail because subscriber setup fails
			await expect(g.join(ws1, platform)).rejects.toThrow('subscribe failed');

			// Subscriber should not be poisoned - retry should work
			const ws2 = mockWs();
			const result = await g.join(ws2, platform);
			expect(result).toBe(true);
			expect(await g.count()).toBe(1);

			g.destroy();
		});

		it('cleans up Redis membership when subscriber setup fails', async () => {
			const origDuplicate = client.duplicate.bind(client);
			client.duplicate = (overrides) => {
				const dup = origDuplicate(overrides);
				dup.subscribe = async () => { throw new Error('subscribe failed'); };
				return dup;
			};

			const g = createGroup(client, 'cleanup-fail', { memberTtl: 120 });
			const ws = mockWs();

			await expect(g.join(ws, platform)).rejects.toThrow('subscribe failed');

			// Redis membership should have been cleaned up
			expect(await g.count()).toBe(0);

			g.destroy();
		});
	});

	describe('close relay failure', () => {
		it('throws when close pub/sub relay fails', async () => {
			const g = createGroup(client, 'relay-fail', { memberTtl: 120 });
			const ws = mockWs();
			await g.join(ws, platform);

			// Make redis.publish fail
			const origPublish = client.redis.publish;
			client.redis.publish = async () => { throw new Error('publish failed'); };

			await expect(g.close(platform)).rejects.toThrow('publish failed');

			client.redis.publish = origPublish;
			g.destroy();
		});

		it('closedKey is still set in Redis even when relay fails', async () => {
			const g = createGroup(client, 'relay-key', { memberTtl: 120 });
			const ws = mockWs();
			await g.join(ws, platform);

			const origPublish = client.redis.publish;
			client.redis.publish = async () => { throw new Error('publish failed'); };

			await expect(g.close(platform)).rejects.toThrow('publish failed');

			client.redis.publish = origPublish;

			// closedKey should still be set, blocking new joins
			const g2 = createGroup(client, 'relay-key', { memberTtl: 120 });
			expect(await g2.join(mockWs(), platform)).toBe(false);

			g.destroy();
			g2.destroy();
		});
	});

	describe('member expiry', () => {
		it('stale members are excluded from count', async () => {
			// Manually insert a stale member entry into Redis
			const membersKey = client.key('group:{lobby}:members');
			const staleData = JSON.stringify({
				role: 'member',
				instanceId: 'dead-instance',
				ts: Date.now() - 200_000 // 200 seconds ago, well past 120s TTL
			});
			await client.redis.hset(membersKey, 'dead-instance:1', staleData);

			// Add a live member
			const ws = mockWs();
			await group.join(ws, platform);

			// Count should only include the live member
			expect(await group.count()).toBe(1);
		});

		it('stale members do not block joins with maxMembers', async () => {
			const g = createGroup(client, 'expiry-test', { maxMembers: 1, memberTtl: 120 });
			const membersKey = client.key('group:{expiry-test}:members');

			// Insert a stale member
			const staleData = JSON.stringify({
				role: 'member',
				instanceId: 'dead-instance',
				ts: Date.now() - 200_000
			});
			await client.redis.hset(membersKey, 'dead-instance:1', staleData);

			// Should still be able to join because the stale member doesn't count
			const ws = mockWs();
			expect(await g.join(ws, platform)).toBe(true);
			g.destroy();
		});

		it('roster entries that are not JSON objects count as expired instead of failing the scripts', async () => {
			const membersKey = client.key('group:{lobby}:members');
			await client.redis.hset(membersKey, 'number', '7', 'flag', 'true', 'nothing', 'null');
			expect(await group.count()).toBe(0);
			expect(await group.join(mockWs(), platform)).toBe(true);
			expect(await client.redis.hlen(membersKey)).toBe(1);
			expect(await group.count()).toBe(1);
		});
	});

	describe('close partial-close state', () => {
		it('isClosed blocks publish even when close relay fails', async () => {
			const g = createGroup(client, 'partial-close', { memberTtl: 120 });
			const ws = mockWs();
			await g.join(ws, platform);

			const origPublish = client.redis.publish;
			client.redis.publish = async () => { throw new Error('publish failed'); };

			await expect(g.close(platform)).rejects.toThrow('publish failed');

			// isClosed is true, so publish() is a no-op even though
			// the relay failed
			platform.reset();
			await g.publish(platform, 'msg', { data: 'hi' });
			expect(platform.published).toHaveLength(0);

			client.redis.publish = origPublish;
			g.destroy();
		});

		it('local members are NOT cleaned up when close relay fails', async () => {
			const g = createGroup(client, 'partial-members', { memberTtl: 120 });
			const ws = mockWs();
			await g.join(ws, platform);

			const origPublish = client.redis.publish;
			client.redis.publish = async () => { throw new Error('publish failed'); };

			await expect(g.close(platform)).rejects.toThrow('publish failed');

			// Local members remain because cleanup happens after the relay.
			// The close() threw before reaching the cleanup code.
			expect(g.localMembers()).toHaveLength(1);
			expect(g.has(ws)).toBe(true);

			client.redis.publish = origPublish;
			g.destroy();
		});

		it('second close attempt succeeds and cleans up after relay recovery', async () => {
			const g = createGroup(client, 'close-retry', { memberTtl: 120 });
			const ws = mockWs();
			await g.join(ws, platform);

			let failCount = 0;
			const origPublish = client.redis.publish;
			client.redis.publish = async (ch, msg) => {
				failCount++;
				if (failCount <= 1) throw new Error('publish failed');
				return origPublish.call(client.redis, ch, msg);
			};

			await expect(g.close(platform)).rejects.toThrow('publish failed');

			// Retry - closedKey is already set, so this takes the "already closed" path
			await g.close(platform);

			expect(g.localMembers()).toHaveLength(0);
			expect(g.has(ws)).toBe(false);

			client.redis.publish = origPublish;
			g.destroy();
		});
	});

	describe('join rollback with hdel failure', () => {
		it('subscribe failure before JOIN_SCRIPT leaves no Redis entry', async () => {
			const origDuplicate = client.duplicate.bind(client);
			client.duplicate = (overrides) => {
				const dup = origDuplicate(overrides);
				dup.subscribe = async () => { throw new Error('subscribe failed'); };
				return dup;
			};

			const g = createGroup(client, 'sub-before-join', { memberTtl: 120 });
			const ws = mockWs();

			await expect(g.join(ws, platform)).rejects.toThrow('subscribe failed');

			expect(g.has(ws)).toBe(false);
			expect(g.localMembers()).toHaveLength(0);

			const count = await g.count();
			expect(count).toBe(0);

			g.destroy();
		});
	});

	describe('breaker accounting in groups', () => {
		it('join records success() after JOIN_SCRIPT eval succeeds', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 5 });
			const g = createGroup(client, 'breaker-join', { breaker, memberTtl: 120 });

			breaker.failure();
			expect(breaker.failures).toBe(1);

			const ws = mockWs();
			await g.join(ws, platform);
			expect(breaker.failures).toBe(0);

			g.destroy();
			breaker.destroy();
		});

		it('join records failure() when JOIN_SCRIPT eval throws', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 5 });
			const g = createGroup(client, 'breaker-join-fail', { breaker, memberTtl: 120 });

			const origEval = client.redis.eval;
			client.redis.eval = async () => { throw new Error('Redis down'); };

			const ws = mockWs();
			await expect(g.join(ws, platform)).rejects.toThrow('Redis down');
			expect(breaker.failures).toBe(1);

			client.redis.eval = origEval;
			g.destroy();
			breaker.destroy();
		});

		it('leave records success() when hdel succeeds', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 5 });
			const g = createGroup(client, 'breaker-leave', { breaker, memberTtl: 120 });

			const ws = mockWs();
			await g.join(ws, platform);
			breaker.failure();
			expect(breaker.failures).toBe(1);

			await g.leave(ws, platform);
			expect(breaker.failures).toBe(0);

			g.destroy();
			breaker.destroy();
		});

		it('leave records failure() when hdel throws', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 5 });
			const g = createGroup(client, 'breaker-leave-fail', { breaker, memberTtl: 120 });

			const ws = mockWs();
			await g.join(ws, platform);

			const restoreLeave = failNextGroupLeave(client.redis);
			try {
				await g.leave(ws, platform);
				expect(breaker.failures).toBe(1);
			} finally {
				restoreLeave();
			}
			g.destroy();
			breaker.destroy();
		});

		it('close records success() on Redis set', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 5 });
			const g = createGroup(client, 'breaker-close', { breaker, memberTtl: 120 });

			breaker.failure();
			expect(breaker.failures).toBe(1);

			await g.close(platform);
			expect(breaker.failures).toBe(0);

			g.destroy();
			breaker.destroy();
		});

		it('ensureSubscriber failure records breaker failure', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 5 });
			const origDuplicate = client.duplicate.bind(client);
			client.duplicate = (overrides) => {
				const dup = origDuplicate(overrides);
				dup.subscribe = async () => { throw new Error('subscribe failed'); };
				return dup;
			};

			const g = createGroup(client, 'breaker-sub-fail', { breaker, memberTtl: 120 });
			const ws = mockWs();

			await expect(g.join(ws, platform)).rejects.toThrow('subscribe failed');
			expect(breaker.failures).toBe(1);

			g.destroy();
			breaker.destroy();
		});
	});

	describe('close retry relays to peers', () => {
		it('retried close re-publishes close event and clears members', async () => {
			const platform2 = mockPlatform();
			const instance1 = createGroup(client, 'retry-relay', { memberTtl: 120 });
			const instance2 = createGroup(client, 'retry-relay', { memberTtl: 120 });

			const ws1 = mockWs();
			const ws2 = mockWs();
			await instance1.join(ws1, platform);
			await instance2.join(ws2, platform2);

			let failCount = 0;
			const origPublish = client.redis.publish;
			client.redis.publish = async (ch, msg) => {
				failCount++;
				if (failCount <= 1) throw new Error('publish failed');
				return origPublish.call(client.redis, ch, msg);
			};

			await expect(instance1.close(platform)).rejects.toThrow('publish failed');

			expect(instance1.localMembers()).toHaveLength(1);

			await instance1.close(platform);

			expect(instance1.localMembers()).toHaveLength(0);

			expect(instance2.localMembers()).toHaveLength(0);
			expect(instance2.has(ws2)).toBe(false);

			client.redis.publish = origPublish;
			instance1.destroy();
			instance2.destroy();
		});

		it('retried close blocks new joins on peer instances', async () => {
			const g1 = createGroup(client, 'retry-join-block', { memberTtl: 120 });
			const g2 = createGroup(client, 'retry-join-block', { memberTtl: 120 });

			await g1.join(mockWs(), platform);
			await g2.join(mockWs(), mockPlatform());

			let failCount = 0;
			const origPublish = client.redis.publish;
			client.redis.publish = async (ch, msg) => {
				failCount++;
				if (failCount <= 1) throw new Error('publish failed');
				return origPublish.call(client.redis, ch, msg);
			};

			await expect(g1.close(platform)).rejects.toThrow('publish failed');

			client.redis.publish = origPublish;
			await g1.close(platform);

			expect(await g2.join(mockWs(), mockPlatform())).toBe(false);

			g1.destroy();
			g2.destroy();
		});

		it('close relay failure still blocks local publish', async () => {
			const g = createGroup(client, 'relay-block', { memberTtl: 120 });
			const ws = mockWs();
			await g.join(ws, platform);

			const origPublish = client.redis.publish;
			client.redis.publish = async () => { throw new Error('publish failed'); };

			await expect(g.close(platform)).rejects.toThrow('publish failed');

			platform.reset();
			await g.publish(platform, 'msg', { data: 'hello' });
			expect(platform.published).toHaveLength(0);

			client.redis.publish = origPublish;
			g.destroy();
		});
	});

	describe('join/close TOCTOU race', () => {
		it('join atomically checks closedKey inside the Lua script', async () => {
			const g1 = createGroup(client, 'toctou', { memberTtl: 120 });
			const g2 = createGroup(client, 'toctou', { memberTtl: 120 });

			await g1.join(mockWs(), platform);
			await g1.close(platform);

			const ws = mockWs();
			const result = await g2.join(ws, platform);
			expect(result).toBe(false);
			expect(g2.has(ws)).toBe(false);

			g1.destroy();
			g2.destroy();
		});

		it('join returns false and sets local isClosed when Lua detects closed', async () => {
			const g = createGroup(client, 'toctou-local', { memberTtl: 120 });

			await client.redis.set(client.key('group:{toctou-local}:closed'), '1');

			const ws1 = mockWs();
			expect(await g.join(ws1, platform)).toBe(false);

			const ws2 = mockWs();
			expect(await g.join(ws2, platform)).toBe(false);

			g.destroy();
		});
	});

	describe('leave racing a heartbeat', () => {
		it('a heartbeat during the leave does not write the departing member back', async () => {
			// memberTtl 1 beats every 333ms. The removal reaches Redis at once but
			// its reply is held past a beat, so a beat that still counted the
			// member would re-add it after the removal and leave a member nobody
			// holds until memberTtl reaps it.
			const g = createGroup(client, 'leave-race', { memberTtl: 1 });
			const membersKey = client.key('group:{leave-race}:members');
			const ws = mockWs();
			await g.join(ws, platform);
			const restoreLeave = interceptNextGroupLeave(client.redis, async (leave, args) => {
				const result = await leave(...args);
				await new Promise((r) => setTimeout(r, 500));
				return result;
			});
			try {
				await g.leave(ws, platform);
			} finally {
				restoreLeave();
			}
			expect(g.has(ws)).toBe(false);
			expect(await client.redis.hgetall(membersKey)).toEqual({});
			g.destroy();
		});
	});

	describe('concurrent leave and join', () => {
		it('a second leave waits for the first, so a failed first removal leaves no phantom', async () => {
			const leaveCalls = [];
			const g = createGroup(client, 'double-leave', { memberTtl: 3, onLeave: (ws, role) => leaveCalls.push(role) });
			const membersKey = client.key('group:{double-leave}:members');
			const ws = mockWs();
			await g.join(ws, platform);
			platform.reset();

			const hdel = client.redis.hdel;
			client.redis.hdel = async (...args) => {
				const result = await hdel.apply(client.redis, args);
				await new Promise((r) => setTimeout(r, 1500));
				return result;
			};
			const restoreLeave = interceptNextGroupLeave(client.redis, async () => {
				await new Promise((r) => setTimeout(r, 100));
				throw new Error('leave script failed');
			});
			try {
				await Promise.all([g.leave(ws, platform), g.leave(ws, platform)]);
				// Past the next beat (memberTtl 3 beats every second), well short of
				// the 3 s a rewritten member would take to be reaped.
				await new Promise((r) => setTimeout(r, 1300));
			} finally {
				restoreLeave();
				client.redis.hdel = hdel;
			}
			expect(g.has(ws)).toBe(false);
			expect(await client.redis.hgetall(membersKey)).toEqual({});
			expect(leaveCalls).toEqual(['member']);
			expect(platform.published.filter((p) => p.event === 'leave')).toHaveLength(1);
			g.destroy();
		});

		it('a join during an in-flight leave waits for it and joins again', async () => {
			const g = createGroup(client, 'rejoin', { memberTtl: 120 });
			const membersKey = client.key('group:{rejoin}:members');
			const ws = mockWs();
			await g.join(ws, platform);
			const firstId = Object.keys(await client.redis.hgetall(membersKey))[0];

			const restoreLeave = interceptNextGroupLeave(client.redis, async (leave, args) => {
				const result = await leave(...args);
				await new Promise((r) => setTimeout(r, 500));
				return result;
			});
			let rejoined;
			try {
				const leaving = g.leave(ws, platform);
				await new Promise((r) => setTimeout(r, 50));
				rejoined = await g.join(ws, platform);
				await leaving;
			} finally {
				restoreLeave();
			}
			expect(rejoined).toBe(true);
			expect(g.has(ws)).toBe(true);
			const fields = Object.keys(await client.redis.hgetall(membersKey));
			expect(fields).toHaveLength(1);
			expect(fields[0]).not.toBe(firstId);
			g.destroy();
		});

		it('a heartbeat that never replies holds neither the leave nor a rejoin, and the removal lands after recovery', async () => {
			const g = createGroup(client, 'silent-beat', { memberTtl: 1 });
			const membersKey = client.key('group:{silent-beat}:members');
			const ws = mockWs();
			await g.join(ws, platform);
			const firstId = Object.keys(await client.redis.hgetall(membersKey))[0];

			const pipeline = client.redis.pipeline;
			let silent = true;
			let beatSent;
			const beatSeen = new Promise((r) => { beatSent = r; });
			client.redis.pipeline = () => {
				const batch = pipeline.call(client.redis);
				return new Proxy(batch, {
					get(target, prop) {
						if (prop !== 'exec') return target[prop];
						if (!silent) return () => target.exec();
						return () => {
							beatSent();
							return new Promise(() => {});
						};
					}
				});
			};
			const timeout = (ms) => new Promise((r) => setTimeout(() => r('timed out'), ms));
			try {
				await beatSeen;
				silent = false;
				const leaving = g.leave(ws, platform);
				expect(await Promise.race([g.join(ws, platform), timeout(2000)])).toBe(true);
				expect(await Promise.race([leaving.then(() => 'left'), timeout(2000)])).toBe('left');
				// memberTtl 1 beats every 333 ms: the queued removal rides the next one.
				await new Promise((r) => setTimeout(r, 800));
			} finally {
				client.redis.pipeline = pipeline;
			}
			const fields = Object.keys(await client.redis.hgetall(membersKey));
			expect(fields).not.toContain(firstId);
			expect(fields).toHaveLength(1);
			expect(g.has(ws)).toBe(true);
			g.destroy();
		});

		it('a leave waits for a heartbeat already sent, so its HDEL lands after the beat', async () => {
			// A connection that queues commands while it is not ready can
			// deliver a pipeline built before the leave after the leave's own
			// HDEL. The mock models that with a beat whose exec is delayed.
			const g = createGroup(client, 'late-beat', { memberTtl: 1 });
			const membersKey = client.key('group:{late-beat}:members');
			const ws = mockWs();
			await g.join(ws, platform);

			const pipeline = client.redis.pipeline;
			let beatSent;
			const beatSeen = new Promise((r) => { beatSent = r; });
			client.redis.pipeline = () => {
				const batch = pipeline.call(client.redis);
				return new Proxy(batch, {
					get(target, prop) {
						if (prop !== 'exec') return target[prop];
						return async () => {
							beatSent();
							await new Promise((r) => setTimeout(r, 200));
							return target.exec();
						};
					}
				});
			};
			try {
				await beatSeen;
				await g.leave(ws, platform);
				// Long enough for the delayed beat to land in either order.
				await new Promise((r) => setTimeout(r, 300));
			} finally {
				client.redis.pipeline = pipeline;
			}
			expect(await client.redis.hgetall(membersKey)).toEqual({});
			g.destroy();
		});
	});

	describe('small memberTtl heartbeat interval', () => {
		// A virtual clock and captured heartbeat intervals, installed through the
		// runtime seam, so real event-loop delays cannot move a member past its
		// TTL. The cached now() lags the exact clock and refreshes every 1010 ms,
		// as it does in production.
		let clock;
		beforeEach(() => { clock = installSteppedClock(); });
		afterEach(() => resetRuntimeEnv());

		const flush = async () => {
			for (let i = 0; i < 5; i++) await new Promise((r) => setImmediate(r));
		};
		const beat = async () => {
			clock.tick();
			await flush();
		};

		it('memberTtl: 1 does not expire live members before first heartbeat', async () => {
			const g = createGroup(client, 'short-ttl', { memberTtl: 1 });
			try {
				expect(clock.intervals.map((h) => h.ms)).toEqual([333]);
				const ws = mockWs();
				await g.join(ws, platform);
				expect(await g.count()).toBe(1);

				// The first beat is due one interval after the group was created.
				clock.advance(333);
				expect(await g.count()).toBe(1);
				await beat();

				// 1332 ms after join: only the beat's refresh keeps it live. The
				// cached clock refreshed at 1010 ms, so a stamp read from it at
				// the beat would read as 1010 ms old here.
				clock.advance(999);
				expect(await g.count()).toBe(1);

				for (let i = 0; i < 6; i++) {
					await beat();
					clock.advance(333);
					expect(g.has(ws)).toBe(true);
					expect(await g.count()).toBe(1);
				}
			} finally {
				g.destroy();
			}
		});

		it('memberTtl: 1 expires a member one TTL after its last beat on the exact clock', async () => {
			const g = createGroup(client, 'short-ttl-expiry', { memberTtl: 1 });
			try {
				const ws = mockWs();
				await g.join(ws, platform);
				clock.advance(333);
				await beat();

				// No further beat runs.
				clock.advance(1000);
				expect(await g.count()).toBe(1);
				clock.advance(1);
				expect(await g.count()).toBe(0);
			} finally {
				g.destroy();
			}
		});

		it('memberTtl: 1 keeps the live members of another instance through cleanup', async () => {
			const a = createGroup(client, 'short-ttl-shared', { memberTtl: 1 });
			const b = createGroup(client, 'short-ttl-shared', { memberTtl: 1 });
			const [beatA, beatB] = clock.intervals;
			const membersKey = client.key('group:{short-ttl-shared}:members');
			try {
				await a.join(mockWs(), platform);
				await b.join(mockWs(), mockPlatform());
				clock.advance(333);
				await beat();

				// B refreshes its member 20 ms before A's beat, with the cached
				// clock refreshing in between, so the two beats would stamp and
				// judge on cached readings 1010 ms apart.
				clock.advance(660);
				beatB.cb();
				await flush();
				clock.advance(20);
				beatA.cb();
				await flush();

				expect(Object.keys(await client.redis.hgetall(membersKey))).toHaveLength(2);
				expect(await a.count()).toBe(2);
			} finally {
				a.destroy();
				b.destroy();
			}
		});
	});

	describe('local durations under a wall-clock step', () => {
		// The exact wall clock jumps (an NTP step) while monotonic time runs on.
		let clock;
		beforeEach(() => {
			clock = { t: 1_000_000, wallOffset: 0, intervals: [] };
			setRuntimeEnv({
				clock: { now: () => clock.t + clock.wallOffset, monotonic: () => clock.t, wallEpoch: () => clock.t + clock.wallOffset },
				timers: {
					setInterval: (cb, ms) => { const h = { cb, ms, cleared: false, unref() {} }; clock.intervals.push(h); return h; },
					clearInterval: (h) => { if (h) h.cleared = true; }
				}
			});
		});
		afterEach(() => resetRuntimeEnv());
		const flush = async () => {
			for (let i = 0; i < 5; i++) await new Promise((r) => setImmediate(r));
		};

		it('a queued removal is retried until Redis takes it, whatever the wall clock does', async () => {
			const g = createGroup(client, 'step-back', { memberTtl: 1 });
			const [heartbeat] = clock.intervals;
			const ws = mockWs();
			await g.join(ws, platform);

			const pipeline = client.redis.pipeline;
			const restoreLeave = failNextGroupLeave(client.redis);
			let retries = 0;
			client.redis.pipeline = () => {
				const batch = pipeline.call(client.redis);
				return new Proxy(batch, {
					get(target, prop) {
						if (prop === 'hdel') return (...args) => { retries++; return target.hdel(...args); };
						if (prop === 'exec') return async () => { throw new Error('beat failed'); };
						return target[prop];
					}
				});
			};
			try {
				await g.leave(ws, platform);
				clock.wallOffset = -3_600_000;
				for (let i = 0; i < 5; i++) {
					clock.t += 333;
					heartbeat.cb();
					await flush();
				}
			} finally {
				restoreLeave();
				client.redis.pipeline = pipeline;
				g.destroy();
			}
			// The last two are past memberTtl. The peers still have to hear of it.
			expect(retries).toBe(5);
		});

		it('a leave still waits for a beat in flight when the wall clock steps forward', async () => {
			const g = createGroup(client, 'step-forward', { memberTtl: 1 });
			const membersKey = client.key('group:{step-forward}:members');
			const [heartbeat] = clock.intervals;
			const ws = mockWs();
			await g.join(ws, platform);

			const pipeline = client.redis.pipeline;
			let release;
			const held = new Promise((r) => { release = r; });
			client.redis.pipeline = () => {
				const batch = pipeline.call(client.redis);
				return new Proxy(batch, {
					get(target, prop) {
						if (prop !== 'exec') return target[prop];
						return async () => { await held; return target.exec(); };
					}
				});
			};
			let direct = 0;
			const restoreLeave = interceptNextGroupLeave(client.redis, (leave, args) => { direct++; return leave(...args); });
			try {
				clock.t += 333;
				heartbeat.cb();
				clock.wallOffset = 3_600_000;
				const leaving = g.leave(ws, platform);
				await flush();
				release();
				await leaving;
			} finally {
				client.redis.pipeline = pipeline;
				restoreLeave();
				g.destroy();
			}
			// The leave script ran once the beat settled instead of being queued.
			expect(direct).toBe(1);
			expect(await client.redis.hgetall(membersKey)).toEqual({});
		});
	});

	describe('close() propagates membersKey deletion failure', () => {
		it('close() throws when redis.del(membersKey) fails', async () => {
			const g = createGroup(client, 'del-fail', { memberTtl: 120 });
			const ws = mockWs();
			await g.join(ws, platform);

			const origDel = client.redis.del;
			client.redis.del = async () => { throw new Error('del failed'); };

			await expect(g.close(platform)).rejects.toThrow('del failed');

			client.redis.del = origDel;
			g.destroy();
		});

		it('count() returns 0 after successful close()', async () => {
			const g = createGroup(client, 'del-ok', { memberTtl: 120 });
			await g.join(mockWs(), platform);
			await g.close(platform);

			expect(await g.count()).toBe(0);
			g.destroy();
		});
	});

	describe('join ws.subscribe failure with hdel failure', () => {
		it('throws when ws.subscribe fails and rollback hdel also fails', async () => {
			const g = createGroup(client, 'double-fail', { memberTtl: 120 });
			const ws = mockWs();
			ws.close();

			const origHdel = client.redis.hdel;
			client.redis.hdel = async () => { throw new Error('hdel failed'); };

			await expect(g.join(ws, platform)).rejects.toThrow('join rollback failed');

			client.redis.hdel = origHdel;
			g.destroy();
		});

		it('returns false when ws.subscribe fails but rollback hdel succeeds', async () => {
			const g = createGroup(client, 'sub-fail-clean', { memberTtl: 120 });
			const ws = mockWs();
			ws.close();

			const result = await g.join(ws, platform);
			expect(result).toBe(false);
			expect(g.has(ws)).toBe(false);
			expect(await g.count()).toBe(0);

			g.destroy();
		});
	});

	describe('join snapshot failure rolls back', () => {
		it('throws and rolls back when post-join hgetall fails', async () => {
			const g = createGroup(client, 'snapshot-fail', { memberTtl: 120 });
			const ws = mockWs();

			const origHgetall = client.redis.hgetall;
			client.redis.hgetall = async () => { throw new Error('hgetall failed'); };

			await expect(g.join(ws, platform)).rejects.toThrow('hgetall failed');

			expect(g.has(ws)).toBe(false);
			expect(g.localMembers()).toHaveLength(0);

			client.redis.hgetall = origHgetall;
			expect(await g.count()).toBe(0);

			g.destroy();
		});

		it('does not publish join or leave events on snapshot failure', async () => {
			const g = createGroup(client, 'snapshot-leave', { memberTtl: 120 });
			const ws = mockWs();

			const origHgetall = client.redis.hgetall;
			client.redis.hgetall = async () => { throw new Error('hgetall failed'); };

			platform.reset();
			await expect(g.join(ws, platform)).rejects.toThrow('hgetall failed');

			const joins = platform.published.filter((p) => p.event === 'join');
			const leaves = platform.published.filter((p) => p.event === 'leave');
			expect(joins).toHaveLength(0);
			expect(leaves).toHaveLength(0);

			client.redis.hgetall = origHgetall;
			g.destroy();
		});

		it('throws rollback error when snapshot fails and hdel also fails', async () => {
			const g = createGroup(client, 'snapshot-hdel-fail', { memberTtl: 120 });
			const ws = mockWs();

			const origHgetall = client.redis.hgetall;
			const origHdel = client.redis.hdel;
			client.redis.hgetall = async () => { throw new Error('hgetall failed'); };
			client.redis.hdel = async () => { throw new Error('hdel failed'); };

			await expect(g.join(ws, platform)).rejects.toThrow('join rollback failed');

			client.redis.hgetall = origHgetall;
			client.redis.hdel = origHdel;
			g.destroy();
		});

		it('does not publish join or leave when rollback hdel fails', async () => {
			const g = createGroup(client, 'snapshot-no-leave', { memberTtl: 120 });
			const ws = mockWs();

			const origHgetall = client.redis.hgetall;
			const origHdel = client.redis.hdel;
			client.redis.hgetall = async () => { throw new Error('hgetall failed'); };
			client.redis.hdel = async () => { throw new Error('hdel failed'); };

			platform.reset();
			await expect(g.join(ws, platform)).rejects.toThrow('join rollback failed');

			const joins = platform.published.filter((p) => p.event === 'join');
			const leaves = platform.published.filter((p) => p.event === 'leave');
			expect(joins).toHaveLength(0);
			expect(leaves).toHaveLength(0);

			client.redis.hgetall = origHgetall;
			client.redis.hdel = origHdel;
			g.destroy();
		});
	});

	describe('onLeave on leave', () => {
		it('calls onLeave once when breaker is broken', async () => {
			const leaveCalls = [];
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			const g = createGroup(client, 'leave-no-cb', {
				breaker,
				memberTtl: 120,
				onLeave: (ws, role) => leaveCalls.push(role)
			});

			const ws = mockWs();
			await g.join(ws, platform);

			breaker.failure();
			await g.leave(ws, platform);

			expect(leaveCalls).toEqual(['member']);
			expect(g.has(ws)).toBe(false);

			g.destroy();
			breaker.destroy();
		});

		it('calls onLeave only after successful hdel and local removal', async () => {
			const leaveCalls = [];
			const g = createGroup(client, 'leave-success-cb', {
				onLeave: (ws, role) => leaveCalls.push(role)
			});

			const ws = mockWs();
			await g.join(ws, platform);

			await g.leave(ws, platform);
			expect(leaveCalls).toEqual(['member']);
			expect(g.has(ws)).toBe(false);

			g.destroy();
		});
	});

	describe('destroy under subscriber quit() failure', () => {
		it('falls back to disconnect() without throwing TypeError when quit rejects', async () => {
			// destroy() runs subscriber.quit().catch(() => ...disconnect()) and then
			// sets subscriber = null. The catch can fire AFTER the null-assignment,
			// where reading subscriber.disconnect would throw TypeError, so destroy()
			// captures the subscriber in a local before nulling the outer reference.
			let disconnectCalled = false;
			const origDuplicate = client.duplicate.bind(client);
			client.duplicate = (overrides) => {
				const sub = origDuplicate(overrides);
				sub.quit = () => Promise.reject(new Error('connection lost'));
				sub.disconnect = () => { disconnectCalled = true; };
				return sub;
			};

			const g = createGroup(client, 'destroy-fallback', { maxMembers: 5, memberTtl: 120 });
			await g.join(mockWs(), platform);

			// Capture any unhandled rejection that escapes destroy().
			let unhandled = null;
			const onRejection = (err) => { unhandled = err; };
			process.once('unhandledRejection', onRejection);

			g.destroy();

			// Allow the rejected quit() promise + .catch chain to settle.
			await Promise.resolve();
			await Promise.resolve();
			await Promise.resolve();

			process.removeListener('unhandledRejection', onRejection);

			expect(disconnectCalled).toBe(true);
			expect(unhandled).toBeNull();
		});
	});

	describe('large rosters and chunked Lua expiry cleanup', () => {
		it('JOIN_SCRIPT handles >8500 live and stale entries without Lua unpack overflow and uses the ZSET index without HGETALL in steady state', async () => {
			const g = createGroup(client, 'large-roster', { maxMembers: 20_000, memberTtl: 120 });
			const membersKey = client.key('group:{large-roster}:members');
			const expKey = client.key('group:{large-roster}:exp');
			const now = Date.now();
			const staleTs = now - 600_000;

			// Seed 8500 stale entries + 8500 live entries in synced hash + expiry ZSET.
			// Give live:0 a non-JSON payload: if JOIN_SCRIPT ran HGETALL + cjson.decode
			// in steady state, live:0 would be evicted as corrupt. Its survival proves
			// JOIN_SCRIPT stayed on the O(log N) ZSET path without HGETALL.
			const hsetArgs = [];
			const zaddArgs = [];
			for (let i = 0; i < 8500; i++) {
				hsetArgs.push('stale:' + i, JSON.stringify({ role: 'member', instanceId: 'dead', ts: staleTs }));
				zaddArgs.push(staleTs, 'stale:' + i);
				hsetArgs.push('live:' + i, i === 0 ? 'non-json-sentinel' : JSON.stringify({ role: 'member', instanceId: 'peer', ts: now }));
				zaddArgs.push(now, 'live:' + i);
			}
			await client.redis.hset(membersKey, ...hsetArgs);
			await client.redis.zadd(expKey, ...zaddArgs);

			const ws = mockWs();
			const joined = await g.join(ws, platform);
			expect(joined).toBe(true);
			expect(await client.redis.hget(membersKey, 'live:0')).toBe('non-json-sentinel');
			expect(await g.count()).toBe(8501);
			expect(await client.redis.hlen(membersKey)).toBe(8501);
			expect(await client.redis.zcard(expKey)).toBe(8501);

			await g.leave(ws, platform);
			expect(await g.count()).toBe(8500);
			g.destroy();
		});

		it('LEAVE_SCRIPT and heartbeat cleanup handle >8500 stale entries without Lua unpack overflow', async () => {
			vi.useFakeTimers();
			try {
				const base = 1_700_000_000_000;
				setRuntimeEnv({ clock: { wallEpoch: () => base, now: () => base, monotonic: () => 0 } });
				const g = createGroup(client, 'large-leave', { maxMembers: 20_000, memberTtl: 10 });
				const membersKey = client.key('group:{large-leave}:members');
				const expKey = client.key('group:{large-leave}:exp');

				const ws = mockWs();
				expect(await g.join(ws, platform)).toBe(true);

				// Plant 8500 expired synced entries before leaving.
				const staleTs = base - 60_000;
				const hsetArgs = [];
				const zaddArgs = [];
				for (let i = 0; i < 8500; i++) {
					hsetArgs.push('stale-l:' + i, JSON.stringify({ role: 'member', instanceId: 'dead', ts: staleTs }));
					zaddArgs.push(staleTs, 'stale-l:' + i);
				}
				await client.redis.hset(membersKey, ...hsetArgs);
				await client.redis.zadd(expKey, ...zaddArgs);

				await g.leave(ws, platform);
				expect(await g.count()).toBe(0);
				expect(await client.redis.hlen(membersKey)).toBe(0);
				expect(await client.redis.zcard(expKey)).toBe(0);

				// Re-seed 8500 stale entries and verify heartbeat GROUP_CLEANUP_SCRIPT cleans them.
				await client.redis.hset(membersKey, ...hsetArgs);
				await client.redis.zadd(expKey, ...zaddArgs);
				await vi.advanceTimersByTimeAsync(3500);
				expect(await client.redis.hlen(membersKey)).toBe(0);
				expect(await client.redis.zcard(expKey)).toBe(0);

				g.destroy();
			} finally {
				resetRuntimeEnv();
				vi.useRealTimers();
			}
		});

		it('reconciles >8500 raw-HSET stale entries, heals same-cardinality divergence, and preserves expKey TTL', async () => {
			const g = createGroup(client, 'large-reconcile', { maxMembers: 100, memberTtl: 120 });
			const membersKey = client.key('group:{large-reconcile}:members');
			const expKey = client.key('group:{large-reconcile}:exp');
			const now = Date.now();
			const staleTs = now - 600_000;
			const hsetArgs = [];
			for (let i = 0; i < 8500; i++) {
				hsetArgs.push('old:' + i, JSON.stringify({ role: 'member', instanceId: 'dead', ts: staleTs }));
			}
			await client.redis.hset(membersKey, ...hsetArgs);

			const ws = mockWs();
			expect(await g.join(ws, platform)).toBe(true);
			expect(await g.count()).toBe(1);
			expect(await client.redis.hlen(membersKey)).toBe(1);
			expect(await client.redis.pttl(expKey)).toBeGreaterThan(0);

			// Force same-cardinality divergence: replace hash entry with a different live member
			// while expKey holds an expired phantom id, then verify eviction rebuilds cleanly
			// and preserves key TTL on expKey.
			await client.redis.del(membersKey, expKey);
			await client.redis.hset(membersKey, 'real-live', JSON.stringify({ role: 'member', instanceId: 'peer', ts: now }));
			await client.redis.pexpire(membersKey, 180_000);
			await client.redis.zadd(expKey, staleTs, 'phantom-stale');

			const g2 = createGroup(client, 'large-reconcile', { maxMembers: 1, memberTtl: 120 });
			// Group is full because real-live is still live; rebuild must NOT undercount or strip expKey TTL.
			expect(await g2.join(mockWs(), platform)).toBe(false);
			expect(await client.redis.zcard(expKey)).toBe(1);
			expect(await client.redis.pttl(expKey)).toBeGreaterThan(0);

			g.destroy();
			g2.destroy();
		});

		it('enforces exact TTL boundary (now - ts == memberTtl live, +1 stale) and negative cutoffs', async () => {
			let wall = 50_000;
			setRuntimeEnv({ clock: { wallEpoch: () => wall, now: () => wall, monotonic: () => wall } });
			try {
				const g = createGroup(client, 'boundary', { maxMembers: 5, memberTtl: 120 });
				const membersKey = client.key('group:{boundary}:members');
				const expKey = client.key('group:{boundary}:exp');
				// wall (50_000) < memberTtlMs (120_000) -> negative cutoff (-70_000).
				const ws = mockWs();
				expect(await g.join(ws, platform)).toBe(true);
				expect(await g.count()).toBe(1);

				// Exactly at memberTtl boundary: now - ts == 120_000 -> still live.
				wall = 50_000 + 120_000;
				expect(await g.count()).toBe(1);
				const ws2 = mockWs();
				expect(await g.join(ws2, platform)).toBe(true);
				expect(await client.redis.hlen(membersKey)).toBe(2);
				expect(await client.redis.zcard(expKey)).toBe(2);

				// 1 ms past boundary for ws (ts=50_000): now - ts == 120_001 -> evicted.
				wall = 50_000 + 120_001;
				expect(await g.count()).toBe(1);
				const ws3 = mockWs();
				expect(await g.join(ws3, platform)).toBe(true);
				expect(await client.redis.hlen(membersKey)).toBe(2);
				expect(await client.redis.zcard(expKey)).toBe(2);
				g.destroy();
			} finally {
				resetRuntimeEnv();
			}
		});

		it('maintains expKey lifecycle on pexpire, rollback, close, and Redis Cluster mode', async () => {
			const clusterClient = mockRedisClient('cluster:', { cluster: true });
			const g = createGroup(clusterClient, 'cluster-room', { maxMembers: 5, memberTtl: 60 });
			const expKey = clusterClient.key('group:{cluster-room}:exp');
			const membersKey = clusterClient.key('group:{cluster-room}:members');

			const ws = mockWs();
			expect(await g.join(ws, platform)).toBe(true);
			expect(await clusterClient.redis.pttl(expKey)).toBeGreaterThan(0);
			expect(await g.count()).toBe(1);

			// Rollback on closed-socket subscribe refusal cleans expKey as well as membersKey.
			const badWs = mockWs();
			badWs.close();
			expect(await g.join(badWs, platform)).toBe(false);
			expect(await clusterClient.redis.hlen(membersKey)).toBe(1);
			expect(await clusterClient.redis.zcard(expKey)).toBe(1);

			await g.close(platform);
			expect(await clusterClient.redis.exists(membersKey)).toBe(0);
			expect(await clusterClient.redis.exists(expKey)).toBe(0);
			g.destroy();
		});

		it('shared CLEANUP_SCRIPT chunks HDEL above 8500 stale entries without unpack overflow', async () => {
			const key = client.key('shared-cleanup-large');
			const staleTs = Date.now() - 600_000;
			const hsetArgs = [];
			for (let i = 0; i < 8500; i++) {
				hsetArgs.push('entry:' + i, JSON.stringify({ ts: staleTs }));
			}
			await client.redis.hset(key, ...hsetArgs);

			const removed = await evalCached(client.redis, CLEANUP_SCRIPT, 1, key, 120_000);
			expect(removed).toBe(8500);
			expect(await client.redis.hlen(key)).toBe(0);
		});
	});
});
