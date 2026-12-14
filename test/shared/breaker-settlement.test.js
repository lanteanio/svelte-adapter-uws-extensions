import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { createGroup } from '../../src/redis/groups.js';
import { createDistributedSession } from '../../src/redis/session.js';
import { createCursor } from '../../src/redis/cursor.js';
import { createPresence } from '../../src/redis/presence.js';
import { createTopicBroadcast } from '../../src/redis/topic-broadcast.js';
import { createConnectionRegistry } from '../../src/redis/registry.js';
import { createCrdtCluster } from '../../src/redis/crdt.js';
import { createSmoothCluster } from '../../src/redis/smooth-cluster.js';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { createReplay } from '../../src/redis/replay.js';
import { createReplay as createPgReplay } from '../../src/postgres/replay.js';
import { createIdempotencyStore } from '../../src/postgres/idempotency.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPgClient } from '../helpers/mock-pg.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs, subscribedWs } from '../helpers/mock-ws.js';
import { stubReplicatedConnections } from '../helpers/replicated-connections.js';

// A healthy breaker accepts concurrent admissions. Count each operation's
// settlements, including explicit probe releases, before teardown can hide
// a missing verdict. Report the first unbalanced public call.
describe('breaker admission settlement', () => {
	let client, breaker, platform, ws, admissions, releases, cleanup;

	beforeEach(() => {
		vi.useFakeTimers();
		client = mockRedisClient('settlement:');
		platform = mockPlatform();
		ws = mockWs({ id: 'alice' });
		cleanup = [];
		admissions = releases = 0;
		breaker = createCircuitBreaker();
		const guard = breaker.guard;
		breaker.guard = key => {
			const release = guard(key);
			admissions++;
			return () => { releases++; release(); };
		};
		vi.spyOn(breaker, 'success');
		vi.spyOn(breaker, 'failure');
	});

	afterEach(async () => {
		try {
			for (const close of cleanup) await close();
		} finally {
			breaker.destroy();
			vi.useRealTimers();
		}
	});

	async function check(action) {
		const before = admissions;
		await action();
		if (vi.isFakeTimers()) await vi.advanceTimersByTimeAsync(0);
		expect(admissions).toBeGreaterThan(before);
		expect(releases + breaker.success.mock.calls.length + breaker.failure.mock.calls.length).toBe(admissions);
	}

	it.each(['plain', 'user', 'tenant'])('balances %s session reads, edits and erasure', async kind => {
		const options = kind === 'tenant' ? { forgetIdentity: data => ({ tenantId: 't', userId: data.id }) }
			: kind === 'user' ? { forgetUserId: data => data.id } : {};
		const store = createDistributedSession(client, { breaker, ...options });
		await check(() => store.set('token', { id: 'alice' }));
		await check(() => store.get('token'));
		await check(() => store.touch('token'));
		await check(() => store.delete('token'));
		await check(() => store.create({ id: 'alice' }));
		if (kind !== 'plain') await check(() => store.purgeUser('t', 'alice'));
		await check(() => store.clear());
	});

	it('balances group metadata, roster and close operations', async () => {
		const group = createGroup(client, 'room', { breaker });
		cleanup.push(() => group.destroy());
		await check(() => group.getMeta());
		await check(() => group.join(ws, platform));
		await check(() => group.leave(ws, platform));
		await check(() => group.close(platform));
	});

	it('balances presence membership transitions', async () => {
		const presence = createPresence(client, { breaker });
		cleanup.push(() => presence.destroy());
		await check(() => presence.join(ws, 'room', platform));
		await check(() => presence.leave(ws, platform, 'room'));
		await check(() => presence.clear());
	});

	it('balances cursor snapshots and removal', async () => {
		const cursor = createCursor(client, { breaker, snapshotIntervalMs: 0, throttle: 0, topicThrottle: 0 });
		cleanup.push(() => cursor.destroy());
		await check(() => cursor.update(ws, 'room', { x: 1 }, platform));
		await check(() => cursor.list('room'));
		await check(() => cursor.remove(ws, platform, 'room'));
		await check(() => cursor.clear());
	});

	it('balances connection lookup', async () => {
		const registry = createConnectionRegistry(client, { identify: () => 'alice', breaker });
		cleanup.push(() => registry.destroy());
		await check(() => registry.lookup('alice'));
	});

	it('balances CRDT updates', async () => {
		const cluster = createCrdtCluster(client, { breaker });
		cleanup.push(() => cluster.destroy());
		await check(() => cluster.relayUpdate('board', 'room', new Uint8Array([1])));
	});

	it('balances smooth relays', async () => {
		const cluster = createSmoothCluster(client, { breaker });
		cleanup.push(() => cluster.destroy());
		await check(() => cluster.relayCommand('__smooth:room', 'member', cluster.instanceId, []));
	});

	it.each([['standard', createPubSubBus], ['sharded', createShardedBus]])('balances %s activation and relay', async (_, make) => {
		const bus = make(client, { breaker });
		cleanup.push(() => bus.deactivate());
		await check(() => bus.activate(platform));
		if (bus.follow) await check(() => bus.follow('room'));
		await check(() => bus.wrap(platform).publish('room', 'message', 1));
	});

	it('balances topic broadcasts across instances', async () => {
		const a = createTopicBroadcast(client, { breaker });
		const b = createTopicBroadcast(client);
		cleanup.push(() => a.destroy(), () => b.destroy());
		a.onRequest(async () => []);
		b.onRequest(async () => []);
		await vi.advanceTimersByTimeAsync(0);
		await check(() => a.broadcast('room', 'ping', null));
	});

	it.each(['stream', 'sortedset'])('balances replicated %s writes and reads', async storage => {
		stubReplicatedConnections(client);
		const replay = createReplay(client, { storage, breaker, durability: 'replicated' });
		cleanup.push(() => replay.destroy());
		const published = replay.publish(platform, 'room', 'event', 1);
		await vi.advanceTimersByTimeAsync(0);
		await published;
		await check(() => replay.replay(subscribedWs('room'), 'room', 0, platform));
	});

	it('balances PostgreSQL replay and idempotency', async () => {
		vi.useRealTimers();
		const pg = mockPgClient();
		const replay = createPgReplay(pg, { breaker, ttlSeconds: 60, cleanupInterval: 0 });
		const store = createIdempotencyStore(pg, { breaker, cleanupInterval: 0 });
		cleanup.push(() => replay.destroy(), () => store.destroy());
		await check(() => replay.publish(platform, 'room', 'event', 1));
		await check(() => store.acquire('one', 60));
	});
});

describe.each(['answers', 'fails'])('a cursor command that %s after another caller took the probe', outcome => {
	it.each([
		['list', cursor => cursor.list('room')],
		['update', (cursor, ws, platform) => cursor.update(ws, 'room', { x: 2 }, platform)],
		['remove', (cursor, ws, platform) => cursor.remove(ws, platform, 'room')],
		['connection close', (cursor, ws, platform) => cursor.remove(ws, platform)],
		['clear', cursor => cursor.clear()]
	])('leaves that probe alone: %s', async (_, send) => {
		const client = mockRedisClient('late:');
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 5 });
		const cursor = createCursor(client, { breaker, snapshotIntervalMs: 0, throttle: 0, topicThrottle: 0 });
		const ws = mockWs({ id: 'alice' }), platform = mockPlatform();
		const gate = Promise.withResolvers();
		let sent = 0;
		try {
			await cursor.update(ws, 'room', { x: 1 }, platform);
			await new Promise(resolve => setTimeout(resolve, 20));
			for (const name of ['hgetall', 'eval', 'evalsha', 'hset', 'publish', 'scan']) {
				const original = client.redis[name]?.bind(client.redis);
				if (original) client.redis[name] = async (...args) => {
					sent++;
					await gate.promise;
					if (outcome === 'fails') throw new Error('connection lost');
					return original(...args);
				};
			}
			const pending = Promise.resolve(send(cursor, ws, platform)).catch(() => {});
			await expect.poll(() => sent).toBeGreaterThan(0);
			breaker.failure(new Error('another store failed'));
			await expect.poll(() => breaker.state).toBe('probing');
			breaker.guard();
			gate.resolve();
			await pending;
			await new Promise(resolve => setTimeout(resolve, 20));
			expect(breaker.state).toBe('probing');
			expect(() => breaker.guard()).toThrow();
		} finally {
			gate.resolve();
			cursor.destroy();
			breaker.destroy();
		}
	});
});

describe('periodic cursor snapshot WRONGTYPE settlement during probing', () => {
	it.each([false, true])('keeps probing admission open until retirement is verified (retired=%s)', async retired => {
		const client = mockRedisClient('snap:');
		const transitions = [];
		const breaker = createCircuitBreaker({
			failureThreshold: 1,
			resetTimeout: 15,
			onStateChange: (from, to) => transitions.push([from, to])
		});
		const cursor = createCursor(client, { breaker, snapshotIntervalMs: 120, throttle: 0, topicThrottle: 0 });
		const ws = mockWs({ id: 'alice' }), platform = mockPlatform();
		const checkStarted = Promise.withResolvers();
		const checkGate = Promise.withResolvers();
		try {
			await cursor.update(ws, 'room', { x: 1 }, platform);
			const anchor = client.key('cursor:{room}');
			await expect.poll(() => client.redis.hget(anchor, '\0cursor.active'), { interval: 5 }).toBeTruthy();
			const token = await client.redis.hget(anchor, '\0cursor.active');
			const genKey = anchor + ':' + token;
			await client.redis.del(genKey);
			if (retired) {
				// Mirror ERASE_SCRIPT retirement: anchor no longer points to genKey,
				// and genKey holds the retired:<deadline> tombstone string.
				await client.redis.hdel(anchor, '\0cursor.active');
				await client.redis.hset(anchor, 'kept', JSON.stringify({ user: { id: 'bob' }, data: { x: 0 }, activation: 1, ts: Date.now() }));
				await client.redis.set(genKey, 'retired:' + (Date.now() + 60_000));
			} else {
				await client.redis.set(genKey, 'foreign');
			}

			const origEval = client.redis.eval.bind(client.redis);
			client.redis.eval = async (script, numKeys, ...args) => {
				if (String(script).includes('^retired:%d+$')) {
					checkStarted.resolve();
					await checkGate.promise;
				}
				return origEval(script, numKeys, ...args);
			};

			// Queue a pending snapshot update while healthy, then move breaker to probing
			// well before the next 120ms periodic snapshot interval runs.
			await cursor.update(ws, 'room', { x: 2 }, platform);
			breaker.failure(new Error('another store failed'));
			await expect.poll(() => breaker.state, { interval: 5 }).toBe('probing');

			// Wait until REFRESH_RETIREMENT starts under the probing admission; while it
			// is still verifying retirement, no second probe may be admitted.
			await checkStarted.promise;
			expect(breaker.state).toBe('probing');
			expect(() => breaker.guard()).toThrow();
			checkGate.resolve();

			if (retired) {
				await expect.poll(() => {
					try { const r = breaker.guard(); r(); return true; } catch { return false; }
				}, { interval: 5 }).toBe(true);
				expect(breaker.state).toBe('probing');
				expect(transitions).not.toContainEqual(['probing', 'broken']);
			} else {
				await expect.poll(() => transitions, { interval: 5 }).toContainEqual(['probing', 'broken']);
			}
		} finally {
			checkGate.resolve();
			cursor.destroy();
			breaker.destroy();
		}
	});

	it('still reports a real non-WRONGTYPE failure in the same cycle after a retired WRONGTYPE', async () => {
		const client = mockRedisClient('snap-mix:');
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60_000 });
		const cursor = createCursor(client, { breaker, snapshotIntervalMs: 30, throttle: 0, topicThrottle: 0 });
		const ws = mockWs({ id: 'alice' }), platform = mockPlatform();
		try {
			await cursor.update(ws, 'roomA', { x: 1 }, platform);
			await cursor.update(ws, 'roomB', { x: 1 }, platform);
			const anchorA = client.key('cursor:{roomA}');
			await expect.poll(() => client.redis.hget(anchorA, '\0cursor.active')).toBeTruthy();
			const tokenA = await client.redis.hget(anchorA, '\0cursor.active');
			const genKeyA = anchorA + ':' + tokenA;
			await client.redis.del(genKeyA);
			await client.redis.set(genKeyA, 'retired:' + (Date.now() + 60_000));

			const origPipeline = client.redis.pipeline.bind(client.redis);
			vi.spyOn(client.redis, 'pipeline').mockImplementationOnce(() => {
				const pipe = origPipeline();
				return new Proxy(pipe, {
					get(target, prop, receiver) {
						if (prop !== 'exec') return Reflect.get(target, prop, receiver);
						return async () => {
							const results = await target.exec();
							// Inject an OOM failure on roomB's command right after roomA's WRONGTYPE.
							for (let i = 0; i < results.length; i++) {
								if (!results[i][0] && i >= 2) {
									results[i] = [new Error('OOM command not allowed'), undefined];
									break;
								}
							}
							return results;
						};
					}
				});
			});

			await cursor.update(ws, 'roomA', { x: 2 }, platform);
			await cursor.update(ws, 'roomB', { x: 2 }, platform);
			await expect.poll(() => breaker.state).toBe('broken');
		} finally {
			cursor.destroy();
			breaker.destroy();
		}
	});

	it('still reports a real failure on the paired expire command after a retired WRONGTYPE', async () => {
		const client = mockRedisClient('snap-expire:');
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60_000 });
		const cursor = createCursor(client, { breaker, snapshotIntervalMs: 30, throttle: 0, topicThrottle: 0 });
		const ws = mockWs({ id: 'alice' }), platform = mockPlatform();
		try {
			await cursor.update(ws, 'roomA', { x: 1 }, platform);
			const anchorA = client.key('cursor:{roomA}');
			await expect.poll(() => client.redis.hget(anchorA, '\0cursor.active'), { interval: 5 }).toBeTruthy();
			const tokenA = await client.redis.hget(anchorA, '\0cursor.active');
			const genKeyA = anchorA + ':' + tokenA;
			await client.redis.hdel(anchorA, '\0cursor.active');
			await client.redis.hset(anchorA, 'kept', JSON.stringify({ user: { id: 'bob' }, data: { x: 0 }, activation: 1, ts: Date.now() }));
			await client.redis.del(genKeyA);
			await client.redis.set(genKeyA, 'retired:' + (Date.now() + 60_000));

			const origPipeline = client.redis.pipeline.bind(client.redis);
			vi.spyOn(client.redis, 'pipeline').mockImplementationOnce(() => {
				const pipe = origPipeline();
				return new Proxy(pipe, {
					get(target, prop, receiver) {
						if (prop !== 'exec') return Reflect.get(target, prop, receiver);
						return async () => {
							const results = await target.exec();
							// Index 0 is the retired WRONGTYPE hset; index 1 is the paired expire.
							if (results.length >= 2) results[1] = [new Error('READONLY You cannot write against a read only replica.'), undefined];
							return results;
						};
					}
				});
			});

			await cursor.update(ws, 'roomA', { x: 2 }, platform);
			await expect.poll(() => breaker.state, { interval: 5 }).toBe('broken');
		} finally {
			cursor.destroy();
			breaker.destroy();
		}
	});

	it('uses a fresh breaker admission when a deferred busy-owner snapshot flush fails', async () => {
		const client = mockRedisClient('snap-defer:');
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60_000 });
		const cursor = createCursor(client, { breaker, snapshotIntervalMs: 20, throttle: 0, topicThrottle: 0 });
		const ws = mockWs({ id: 'alice' }), platform = mockPlatform();
		const firstGate = Promise.withResolvers();
		const firstStarted = Promise.withResolvers();
		try {
			const origPipeline = client.redis.pipeline.bind(client.redis);
			let call = 0;
			vi.spyOn(client.redis, 'pipeline').mockImplementation(() => {
				const n = ++call;
				const pipe = origPipeline();
				return new Proxy(pipe, {
					get(target, prop, receiver) {
						if (prop !== 'exec') return Reflect.get(target, prop, receiver);
						return async () => {
							if (n === 1) {
								firstStarted.resolve();
								await firstGate.promise;
								return target.exec();
							}
							if (n === 2) throw new Error('ECONNRESET');
							return target.exec();
						};
					}
				});
			});

			await cursor.update(ws, 'room', { x: 1 }, platform);
			await firstStarted.promise;
			// Queue a second update on a separate topic while flush #1 is still in flight on the same owner.
			await cursor.update(ws, 'room2', { x: 2 }, platform);
			await new Promise(resolve => setTimeout(resolve, 40));
			firstGate.resolve();
			await expect.poll(() => breaker.state).toBe('broken');
		} finally {
			firstGate.resolve();
			cursor.destroy();
			breaker.destroy();
		}
	});
});
