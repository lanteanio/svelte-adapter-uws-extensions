import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';
import { createConnectionRegistry } from '../../src/redis/registry.js';
import { createMetrics } from '../../src/prometheus/index.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { WS_SESSION_ID } from 'svelte-adapter-uws/testing';
import { createDistributedSession } from '../../src/redis/session.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';

function wsWithSession(userData, sessionId) {
	const ws = mockWs(userData);
	ws.getUserData()[WS_SESSION_ID] = sessionId;
	return ws;
}

async function observeRegistryEvents(client) {
	const sub = client.duplicate();
	const events = [];
	sub.on('message', (_, message) => events.push(JSON.parse(message)));
	await sub.subscribe(client.key('__registry-events'));
	return { sub, events };
}

describe('redis connection registry', () => {
	let client;
	let platform;
	let registry;

	beforeEach(() => {
		client = mockRedisClient('app:');
		platform = mockPlatform();
		registry = createConnectionRegistry(client, {
			identify: (ws) => ws.getUserData()?.userId,
			heartbeat: 60000,
			ttlSeconds: 90
		});
	});

	afterEach(async () => {
		await registry.destroy();
	});

	it.each(['request', 'requestSession'])('validates %s timeout before Redis lookup', async method => {
		const lookup = vi.spyOn(client.redis, 'hgetall');
		for (const timeoutMs of [0, -1, NaN, Infinity, '10', 2 ** 31]) {
			await expect(registry[method]('target', 'event', null, { timeoutMs })).rejects.toThrow('timeoutMs');
		}
		expect(lookup).not.toHaveBeenCalled();
	});

	describe('construction', () => {
		it('requires options with identify', () => {
			expect(() => createConnectionRegistry(client)).toThrow();
			expect(() => createConnectionRegistry(client, {})).toThrow('identify must be a function');
		});

		it('rejects invalid ttlSeconds', () => {
			expect(() => createConnectionRegistry(client, {
				identify: () => 'x',
				ttlSeconds: 0
			})).toThrow();
		});

		it('rejects invalid heartbeat', () => {
			expect(() => createConnectionRegistry(client, {
				identify: () => 'x',
				heartbeat: -1
			})).toThrow();
		});

		it('rejects invalid requestTimeoutMs', () => {
			expect(() => createConnectionRegistry(client, {
				identify: () => 'x',
				requestTimeoutMs: 'soon'
			})).toThrow();
		});

		it('exposes a stable instanceId per registry', () => {
			expect(typeof registry.instanceId).toBe('string');
			expect(registry.instanceId.length).toBeGreaterThan(0);

			const r2 = createConnectionRegistry(client, { identify: () => 'x' });
			expect(r2.instanceId).not.toBe(registry.instanceId);
			r2.destroy();
		});
	});

	describe('hooks.open / close', () => {
		it('registers a user with userId + sessionId', async () => {
			const ws = wsWithSession({ userId: 'u-1' }, 's-1');
			await registry.hooks.open(ws, { platform });

			const entry = await registry.lookup('u-1');
			expect(entry).toMatchObject({
				instanceId: registry.instanceId,
				sessionId: 's-1'
			});
			expect(entry.ts).toBeGreaterThan(0);
		});

		it('skips anonymous connections (identify returns null)', async () => {
			const ws = wsWithSession({}, 's-1');
			await registry.hooks.open(ws, { platform });
			expect(registry.size()).toBe(0);
		});

		it('skips when sessionId is not stamped', async () => {
			const ws = mockWs({ userId: 'u-1' });
			await registry.hooks.open(ws, { platform });
			expect(registry.size()).toBe(0);
		});

		it('most-recent-wins: a second device replaces the first', async () => {
			const wsA = wsWithSession({ userId: 'u-1' }, 's-laptop');
			const wsB = wsWithSession({ userId: 'u-1' }, 's-phone');
			await registry.hooks.open(wsA, { platform });
			await registry.hooks.open(wsB, { platform });

			expect(registry.size()).toBe(1);
			const entry = await registry.lookup('u-1');
			expect(entry.sessionId).toBe('s-phone');
		});

		it('close removes the user from the registry', async () => {
			const ws = wsWithSession({ userId: 'u-1' }, 's-1');
			await registry.hooks.open(ws, { platform });
			await registry.hooks.close(ws, { platform });

			expect(registry.size()).toBe(0);
			expect(await registry.lookup('u-1')).toBeNull();
		});

		it('close is safe for anonymous connections', async () => {
			const ws = wsWithSession({}, 's-1');
			await expect(registry.hooks.close(ws, { platform })).resolves.toBeUndefined();
		});

		it('close does NOT delete entries owned by another instance', async () => {
			// Pre-populate Redis as if another instance had registered the user.
			const otherInstanceId = 'other-instance-id-XYZ';
			await client.redis.hset(
				client.key('conns:u-1'),
				'instanceId', otherInstanceId,
				'sessionId', 's-other',
				'ts', Date.now()
			);

			// Local close hook with the same userId fires (e.g. user just
			// migrated away). The compare-and-delete must leave the other
			// instance's record intact.
			const ws = wsWithSession({ userId: 'u-1' }, 's-local');
			await registry.hooks.close(ws, { platform });

			const entry = await registry.lookup('u-1');
			expect(entry.instanceId).toBe(otherInstanceId);
			expect(entry.sessionId).toBe('s-other');
		});
	});

	describe('lookup', () => {
		it('returns null for unknown users', async () => {
			expect(await registry.lookup('nobody')).toBeNull();
		});

		it('returns the entry for a registered user', async () => {
			const ws = wsWithSession({ userId: 'u-1' }, 's-1');
			await registry.hooks.open(ws, { platform });
			const entry = await registry.lookup('u-1');
			expect(entry).toMatchObject({ instanceId: registry.instanceId, sessionId: 's-1' });
		});
	});

	describe('request: self-targeting (origin owns the user)', () => {
		it('short-circuits to local platform.request without a Redis hop', async () => {
			const ws = wsWithSession({ userId: 'u-1' }, 's-1');
			await registry.hooks.open(ws, { platform });

			platform.request = async (target, event, data) => {
				return { received: { target: target === ws, event, data } };
			};

			const reply = await registry.request('u-1', 'confirm', { op: 'go' });
			expect(reply.received.event).toBe('confirm');
			expect(reply.received.data).toEqual({ op: 'go' });
			expect(reply.received.target).toBe(true);
		});

		it('rejects when the user is offline', async () => {
			await expect(registry.request('nobody', 'event'))
				.rejects.toThrow(/offline/);
		});

		it('rejects when the local sessionId map has no ws (race after disconnect)', async () => {
			const ws = wsWithSession({ userId: 'u-1' }, 's-1');
			await registry.hooks.open(ws, { platform });

			// Force the entry to look like ours but drop the local sessionToWs binding
			// by closing through the hook (which deletes both local maps and Redis).
			await registry.hooks.close(ws, { platform });
			await expect(registry.request('u-1', 'event')).rejects.toThrow(/offline/);
		});

		it('propagates handler errors from local platform.request', async () => {
			const ws = wsWithSession({ userId: 'u-1' }, 's-1');
			await registry.hooks.open(ws, { platform });
			platform.request = async () => { throw new Error('rejected'); };

			await expect(registry.request('u-1', 'confirm')).rejects.toThrow('rejected');
		});
	});

	describe('request: cross-instance routing', () => {
		it('routes to the owning instance and resolves with the reply', async () => {
			const platformOwner = mockPlatform();
			const owner = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId
			});
			const ws = wsWithSession({ userId: 'u-1' }, 's-1');
			await owner.hooks.open(ws, { platform: platformOwner });

			platformOwner.request = async (targetWs, event, data) => {
				return { ok: true, event, data, sameWs: targetWs === ws };
			};

			// Origin instance does NOT own the user; uses cross-instance path.
			const reply = await registry.request('u-1', 'confirm', { id: 42 });
			expect(reply.ok).toBe(true);
			expect(reply.event).toBe('confirm');
			expect(reply.data).toEqual({ id: 42 });
			expect(reply.sameWs).toBe(true);

			await owner.destroy();
		});

		it('rejects with a handler error when the owning instance throws', async () => {
			const platformOwner = mockPlatform();
			const owner = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId
			});
			const ws = wsWithSession({ userId: 'u-1' }, 's-1');
			await owner.hooks.open(ws, { platform: platformOwner });
			platformOwner.request = async () => { throw new Error('handler kaboom'); };

			await expect(registry.request('u-1', 'event')).rejects.toThrow(/handler kaboom/);
			await owner.destroy();
		});

		it('rejects with offline when the owning instance no longer has the ws', async () => {
			// Owner registers, then drops the ws locally without removing the
			// Redis entry (simulates a crash mid-flight).
			const platformOwner = mockPlatform();
			const owner = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId
			});
			const ws = wsWithSession({ userId: 'u-1' }, 's-1');
			await owner.hooks.open(ws, { platform: platformOwner });

			// Simulate the owner crashing and losing its local sessionToWs map
			// without dropping the Redis registry entry.
			await owner.destroy();

			// Re-register the same userId in Redis under a fresh phantom
			// instanceId so origin's request finds an "owning" instance whose
			// subscriber is gone. The request must time out (no reply path).
			await client.redis.hset(
				client.key('conns:u-1'),
				'instanceId', 'phantom-instance',
				'sessionId', 's-1',
				'ts', Date.now()
			);

			await expect(
				registry.request('u-1', 'event', null, { timeoutMs: 50 })
			).rejects.toThrow(/timed out/);
		});
	});

	describe('requestSession: app-session cluster routing', () => {
		const sessionIdentify = (ws) => ws.getUserData()?.sid;

		it('short-circuits to local platform.request when this instance owns the session', async () => {
			const r = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				sessionIdentify
			});
			const ws = wsWithSession({ userId: 'u-1', sid: 'sess-A' }, 's-1');
			await r.hooks.open(ws, { platform });
			platform.request = async (target, event, data) => ({ here: target === ws, event, data });

			const reply = await r.requestSession('sess-A', 'confirm', { op: 'go' });
			expect(reply.here).toBe(true);
			expect(reply.event).toBe('confirm');
			expect(reply.data).toEqual({ op: 'go' });
			await r.destroy();
		});

		it('rejects when the session is offline', async () => {
			const r = createConnectionRegistry(client, {
				identify: () => null,
				sessionIdentify
			});
			await expect(r.requestSession('nobody', 'event')).rejects.toThrow(/offline/);
			await r.destroy();
		});

		it('registers an anonymous-but-sessioned connection (no userId) and routes to it', async () => {
			const r = createConnectionRegistry(client, {
				identify: () => null, // anonymous: never registers a userId
				sessionIdentify
			});
			const ws = wsWithSession({ sid: 'sess-anon' }, 's-9');
			await r.hooks.open(ws, { platform });
			// No userId was registered...
			expect(await r.lookup('anything')).toBeNull();
			// ...but the app session is owned and reachable.
			const entry = await r.lookupSession('sess-anon');
			expect(entry).toMatchObject({ instanceId: r.instanceId });
			platform.request = async () => ({ ok: true });
			expect((await r.requestSession('sess-anon', 'ping')).ok).toBe(true);
			await r.destroy();
		});

		it('routes to the owning instance and resolves with the reply (cross-instance)', async () => {
			const platformOwner = mockPlatform();
			const owner = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				sessionIdentify
			});
			const ws = wsWithSession({ userId: 'u-1', sid: 'sess-X' }, 's-1');
			await owner.hooks.open(ws, { platform: platformOwner });
			platformOwner.request = async (targetWs, event, data) => ({ ok: true, event, data, sameWs: targetWs === ws });

			// `registry` (the beforeEach origin) does not own the session and need
			// not even track sessions itself - it routes via the Redis owner map.
			const reply = await registry.requestSession('sess-X', 'confirm', { id: 7 });
			expect(reply).toEqual({ ok: true, event: 'confirm', data: { id: 7 }, sameWs: true });
			await owner.destroy();
		});

		it('propagates a handler error from the owning instance (cross-instance)', async () => {
			const platformOwner = mockPlatform();
			const owner = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				sessionIdentify
			});
			const ws = wsWithSession({ userId: 'u-1', sid: 'sess-Y' }, 's-1');
			await owner.hooks.open(ws, { platform: platformOwner });
			platformOwner.request = async () => { throw new Error('session kaboom'); };

			await expect(registry.requestSession('sess-Y', 'event')).rejects.toThrow(/session kaboom/);
			await owner.destroy();
		});

		it('drains the session on close so it becomes offline', async () => {
			const r = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				sessionIdentify
			});
			const ws = wsWithSession({ userId: 'u-1', sid: 'sess-Z' }, 's-1');
			await r.hooks.open(ws, { platform });
			expect(await r.lookupSession('sess-Z')).not.toBeNull();
			await r.hooks.close(ws, { platform });
			expect(await r.lookupSession('sess-Z')).toBeNull();
			await expect(r.requestSession('sess-Z', 'event')).rejects.toThrow(/offline/);
			await r.destroy();
		});

		it('is opt-in: no sessionIdentify means no session tracking', async () => {
			// The default `registry` (beforeEach) has no sessionIdentify.
			const ws = wsWithSession({ userId: 'u-1', sid: 'sess-untracked' }, 's-1');
			await registry.hooks.open(ws, { platform });
			expect(await registry.lookupSession('sess-untracked')).toBeNull();
		});
	});

	describe('same-instance reconnect (resume race)', () => {
		it('a stale userId close after a same-instance resume does not unbind the live socket', async () => {
			const wsA = wsWithSession({ userId: 'u-1' }, 's-A');
			await registry.hooks.open(wsA, { platform });
			// Resume on a new socket: same user, same instance, fresh transport session.
			const wsB = wsWithSession({ userId: 'u-1' }, 's-B');
			await registry.hooks.open(wsB, { platform });
			// The OLD socket's close arrives late (open(B) preceded close(A)).
			await registry.hooks.close(wsA, { platform });

			// The user must still be reachable on wsB, in Redis AND locally.
			const entry = await registry.lookup('u-1');
			expect(entry).toMatchObject({ instanceId: registry.instanceId, sessionId: 's-B' });
			platform.request = async (target) => ({ live: target === wsB });
			expect((await registry.request('u-1', 'ping')).live).toBe(true);
		});

		it('a normal userId close (no resume) still drains the user', async () => {
			const ws = wsWithSession({ userId: 'u-1' }, 's-A');
			await registry.hooks.open(ws, { platform });
			await registry.hooks.close(ws, { platform });
			expect(await registry.lookup('u-1')).toBeNull();
		});

		it('a stale app-session close after a same-instance resume keeps the session reachable', async () => {
			const r = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				sessionIdentify: (ws) => ws.getUserData()?.sid
			});
			const wsA = wsWithSession({ userId: 'u-1', sid: 'sess-A' }, 's-A');
			await r.hooks.open(wsA, { platform });
			const wsB = wsWithSession({ userId: 'u-1', sid: 'sess-A' }, 's-B');
			await r.hooks.open(wsB, { platform });
			await r.hooks.close(wsA, { platform });

			expect(await r.lookupSession('sess-A')).not.toBeNull();
			platform.request = async (target) => ({ live: target === wsB });
			expect((await r.requestSession('sess-A', 'ping')).live).toBe(true);
			await r.destroy();
		});
	});

	describe('request: timeout handling', () => {
		it('rejects with a timeout error when no reply arrives', async () => {
			// Plant an entry with no live owning subscriber.
			await client.redis.hset(
				client.key('conns:u-1'),
				'instanceId', 'no-listener',
				'sessionId', 's-1',
				'ts', Date.now()
			);

			await expect(
				registry.request('u-1', 'event', null, { timeoutMs: 30 })
			).rejects.toThrow(/timed out/);
		});

		it('uses the configured default timeoutMs when no per-call override is passed', async () => {
			const fast = createConnectionRegistry(client, {
				identify: () => 'x',
				requestTimeoutMs: 30
			});
			await client.redis.hset(
				client.key('conns:u-1'),
				'instanceId', 'no-listener',
				'sessionId', 's-1',
				'ts', Date.now()
			);
			await expect(fast.request('u-1', 'event')).rejects.toThrow(/timed out/);
			await fast.destroy();
		});
	});

	describe('late replies (mid-flight migration)', () => {
		it('drops a reply whose request already timed out and increments the counter', async () => {
			const metrics = createMetrics();
			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				metrics,
				requestTimeoutMs: 30
			});

			// Set up an owner whose handler delays past the timeout.
			const platformOwner = mockPlatform();
			const owner = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId
			});
			const ws = wsWithSession({ userId: 'u-1' }, 's-1');
			await owner.hooks.open(ws, { platform: platformOwner });
			platformOwner.request = async () => {
				await new Promise((r) => setTimeout(r, 60));
				return { tooLate: true };
			};

			await expect(
				local.request('u-1', 'event', null, { timeoutMs: 30 })
			).rejects.toThrow(/timed out/);

			// Wait for the owner's reply to arrive after timeout.
			await new Promise((r) => setTimeout(r, 80));

			const out = await metrics.serialize();
			expect(out).toMatch(/push_late_replies_total\s+1/);
			expect(out).toMatch(/push_requests_total\{result="timeout"\}\s+1/);

			await owner.destroy();
			await local.destroy();
		});
	});

	describe('inbound: no local ws (offline at receive)', () => {
		it('replies with offline error when the sessionId is not local', async () => {
			// Owner registers user but local sessionToWs is empty by manipulating
			// state through a separate registry that wrote to Redis but lost ws.
			const platformOwner = mockPlatform();
			const owner = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId
			});
			const ws = wsWithSession({ userId: 'u-1' }, 's-1');
			await owner.hooks.open(ws, { platform: platformOwner });

			// Drop the ws locally (simulate connection close that didn't propagate
			// to the close hook yet). We do this by mutating the sessionToWs map
			// indirectly: trigger close hook then re-write the Redis entry to
			// point back to the same instance + same session.
			await owner.hooks.close(ws, { platform: platformOwner });
			await client.redis.hset(
				client.key('conns:u-1'),
				'instanceId', owner.instanceId,
				'sessionId', 's-1',
				'ts', Date.now()
			);

			await expect(
				registry.request('u-1', 'event', null, { timeoutMs: 100 })
			).rejects.toThrow(/offline/);

			await owner.destroy();
		});
	});

	describe('metrics', () => {
		it('counts request results by outcome', async () => {
			const metrics = createMetrics();
			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				metrics
			});

			// Self-target ok
			const ws = wsWithSession({ userId: 'u-1' }, 's-1');
			await local.hooks.open(ws, { platform });
			platform.request = async () => ({ ok: true });
			await local.request('u-1', 'event');

			// Offline
			await expect(local.request('nobody', 'event')).rejects.toThrow();

			const out = await metrics.serialize();
			expect(out).toMatch(/push_requests_total\{result="ok"\}\s+1/);
			expect(out).toMatch(/push_requests_total\{result="offline"\}\s+1/);
			await local.destroy();
		});

		it('records reply latency on success', async () => {
			const metrics = createMetrics();
			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				metrics
			});
			const ws = wsWithSession({ userId: 'u-1' }, 's-1');
			await local.hooks.open(ws, { platform });
			platform.request = async () => ({ ok: true });
			await local.request('u-1', 'event');

			const out = await metrics.serialize();
			expect(out).toMatch(/push_reply_latency_ms_count\s+1/);
			expect(out).toContain('push_reply_latency_ms_bucket{le="1000"} 1');
			expect(out).not.toContain('push_reply_latency_ms_bucket{le="0.005"}');
			await local.destroy();
		});

		it('exposes registry size as a gauge that scrapes from local map', async () => {
			const metrics = createMetrics();
			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				metrics
			});
			const ws1 = wsWithSession({ userId: 'u-1' }, 's-1');
			const ws2 = wsWithSession({ userId: 'u-2' }, 's-2');
			await local.hooks.open(ws1, { platform });
			await local.hooks.open(ws2, { platform });

			const out = await metrics.serialize();
			expect(out).toMatch(/push_registry_size\s+2/);
			await local.destroy();
		});
	});

	describe('breaker integration', () => {
		it('lookup returns null without throwing when breaker is broken', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
			breaker.failure(new Error('down'));
			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				breaker
			});
			expect(await local.lookup('u-1')).toBeNull();
			await local.destroy();
		});

		it('request rejects with offline when breaker is broken (lookup short-circuits)', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
			breaker.failure(new Error('down'));
			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				breaker
			});
			await expect(local.request('u-1', 'event')).rejects.toThrow(/offline/);
			await local.destroy();
		});
	});

	describe('sendCoalesced: self-targeting', () => {
		it('short-circuits to local platform.sendCoalesced without a Redis hop', async () => {
			const ws = wsWithSession({ userId: 'u-1' }, 's-1');
			await registry.hooks.open(ws, { platform });

			await registry.sendCoalesced('u-1', {
				key: 'cursor:doc-7',
				topic: 'doc:7',
				event: 'cursor',
				data: { x: 10, y: 20 }
			});

			expect(platform.sentCoalesced).toHaveLength(1);
			expect(platform.sentCoalesced[0]).toMatchObject({
				ws,
				key: 'cursor:doc-7',
				topic: 'doc:7',
				event: 'cursor',
				data: { x: 10, y: 20 }
			});
		});

		it('silently drops when the user is offline', async () => {
			await expect(
				registry.sendCoalesced('nobody', { key: 'k', topic: 't', event: 'e' })
			).resolves.toBeUndefined();
			expect(platform.sentCoalesced).toHaveLength(0);
		});

		it('silently drops when the local sessionToWs has no ws (race after disconnect)', async () => {
			const ws = wsWithSession({ userId: 'u-1' }, 's-1');
			await registry.hooks.open(ws, { platform });
			await registry.hooks.close(ws, { platform });

			await registry.sendCoalesced('u-1', { key: 'k', topic: 't', event: 'e' });
			expect(platform.sentCoalesced).toHaveLength(0);
		});
	});

	describe('sendCoalesced: cross-instance routing', () => {
		it('publishes the coalesced envelope on the owning instance push channel', async () => {
			const platformOwner = mockPlatform();
			const owner = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId
			});
			const ws = wsWithSession({ userId: 'u-1' }, 's-1');
			await owner.hooks.open(ws, { platform: platformOwner });

			await registry.sendCoalesced('u-1', {
				key: 'cursor:doc-7',
				topic: 'doc:7',
				event: 'cursor',
				data: { x: 100, y: 200 }
			});

			// Allow the pubsub dispatch + microtask to process.
			await new Promise((r) => setImmediate(r));

			expect(platformOwner.sentCoalesced).toHaveLength(1);
			expect(platformOwner.sentCoalesced[0]).toMatchObject({
				ws,
				key: 'cursor:doc-7',
				topic: 'doc:7',
				event: 'cursor',
				data: { x: 100, y: 200 }
			});

			await owner.destroy();
		});

		it('drops on the receiver when the local sessionId no longer maps to a ws', async () => {
			const metrics = createMetrics();
			const platformOwner = mockPlatform();
			const owner = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				metrics
			});

			// Owner registers and immediately drops the ws locally without a
			// Redis cleanup, then the remote envelope arrives.
			const ws = wsWithSession({ userId: 'u-1' }, 's-1');
			await owner.hooks.open(ws, { platform: platformOwner });
			await owner.hooks.close(ws, { platform: platformOwner });

			// Re-plant the registry entry so origin still routes to owner.
			await client.redis.hset(
				client.key('conns:u-1'),
				'instanceId', owner.instanceId,
				'sessionId', 's-1',
				'ts', Date.now()
			);

			await registry.sendCoalesced('u-1', { key: 'k', topic: 't', event: 'e', data: 1 });
			await new Promise((r) => setImmediate(r));

			expect(platformOwner.sentCoalesced).toHaveLength(0);
			const out = await metrics.serialize();
			expect(out).toMatch(/push_coalesced_total\{result="late"\}\s+1/);

			await owner.destroy();
		});

		it('does not return a reply (fire-and-forget)', async () => {
			const platformOwner = mockPlatform();
			const owner = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId
			});
			const ws = wsWithSession({ userId: 'u-1' }, 's-1');
			await owner.hooks.open(ws, { platform: platformOwner });

			const result = await registry.sendCoalesced('u-1', {
				key: 'k', topic: 't', event: 'e'
			});
			expect(result).toBeUndefined();
			await owner.destroy();
		});
	});

	describe('sendCoalesced: validation', () => {
		it('rejects an empty target', async () => {
			await expect(
				registry.sendCoalesced('', { key: 'k', topic: 't', event: 'e' })
			).rejects.toThrow(/non-empty/);
		});

		it('rejects a non-object message', async () => {
			await expect(registry.sendCoalesced('u', null)).rejects.toThrow();
			await expect(registry.sendCoalesced('u', 'string')).rejects.toThrow();
		});

		it('rejects a missing or non-string key', async () => {
			await expect(
				registry.sendCoalesced('u', { topic: 't', event: 'e' })
			).rejects.toThrow(/key/);
			await expect(
				registry.sendCoalesced('u', { key: '', topic: 't', event: 'e' })
			).rejects.toThrow(/key/);
		});
	});

	describe('sendCoalesced: metrics', () => {
		it('counts outcomes ok | self | offline | late', async () => {
			const metrics = createMetrics();
			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				metrics
			});

			// self
			const ws = wsWithSession({ userId: 'u-1' }, 's-1');
			await local.hooks.open(ws, { platform });
			await local.sendCoalesced('u-1', { key: 'k', topic: 't', event: 'e' });

			// offline
			await local.sendCoalesced('nobody', { key: 'k', topic: 't', event: 'e' });

			// ok (cross-instance) - spin up a sibling owner
			const platformOwner = mockPlatform();
			const owner = createConnectionRegistry(client, {
				identify: (w) => w.getUserData()?.userId
			});
			const wsB = wsWithSession({ userId: 'u-2' }, 's-2');
			await owner.hooks.open(wsB, { platform: platformOwner });

			await local.sendCoalesced('u-2', { key: 'k', topic: 't', event: 'e' });
			await new Promise((r) => setImmediate(r));

			const out = await metrics.serialize();
			expect(out).toMatch(/push_coalesced_total\{result="self"\}\s+1/);
			expect(out).toMatch(/push_coalesced_total\{result="offline"\}\s+1/);
			expect(out).toMatch(/push_coalesced_total\{result="ok"\}\s+1/);

			await owner.destroy();
			await local.destroy();
		});
	});

	describe('send: self-targeting', () => {
		it('short-circuits to local platform.send without a Redis hop', async () => {
			const ws = wsWithSession({ userId: 'u-1' }, 's-1');
			await registry.hooks.open(ws, { platform });

			await registry.send('u-1', 'notifications', 'incoming', { id: 42 });

			expect(platform.sent).toHaveLength(1);
			expect(platform.sent[0]).toMatchObject({
				ws,
				topic: 'notifications',
				event: 'incoming',
				data: { id: 42 }
			});
		});

		it('silently drops when the user is offline', async () => {
			await expect(
				registry.send('nobody', 'notifications', 'incoming')
			).resolves.toBeUndefined();
			expect(platform.sent).toHaveLength(0);
		});

		it('silently drops when the local sessionToWs has no ws', async () => {
			const ws = wsWithSession({ userId: 'u-1' }, 's-1');
			await registry.hooks.open(ws, { platform });
			await registry.hooks.close(ws, { platform });

			await registry.send('u-1', 'notifications', 'incoming');
			expect(platform.sent).toHaveLength(0);
		});
	});

	describe('send: cross-instance routing', () => {
		it('routes the envelope and calls platform.send on the owning instance', async () => {
			const platformOwner = mockPlatform();
			const owner = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId
			});
			const ws = wsWithSession({ userId: 'u-1' }, 's-1');
			await owner.hooks.open(ws, { platform: platformOwner });

			await registry.send('u-1', 'notifications', 'incoming', { id: 42 });
			await new Promise((r) => setImmediate(r));

			expect(platformOwner.sent).toHaveLength(1);
			expect(platformOwner.sent[0]).toMatchObject({
				ws,
				topic: 'notifications',
				event: 'incoming',
				data: { id: 42 }
			});

			await owner.destroy();
		});

		it('drops with a late counter increment when the receiver no longer has the ws', async () => {
			const metrics = createMetrics();
			const platformOwner = mockPlatform();
			const owner = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				metrics
			});

			const ws = wsWithSession({ userId: 'u-1' }, 's-1');
			await owner.hooks.open(ws, { platform: platformOwner });
			await owner.hooks.close(ws, { platform: platformOwner });

			// Re-plant the registry entry so origin still routes to owner.
			await client.redis.hset(
				client.key('conns:u-1'),
				'instanceId', owner.instanceId,
				'sessionId', 's-1',
				'ts', Date.now()
			);

			await registry.send('u-1', 'topic', 'event', null);
			await new Promise((r) => setImmediate(r));

			expect(platformOwner.sent).toHaveLength(0);
			const out = await metrics.serialize();
			expect(out).toMatch(/push_sends_total\{result="late"\}\s+1/);

			await owner.destroy();
		});

		it('does not return a reply (fire-and-forget)', async () => {
			const platformOwner = mockPlatform();
			const owner = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId
			});
			const ws = wsWithSession({ userId: 'u-1' }, 's-1');
			await owner.hooks.open(ws, { platform: platformOwner });

			const result = await registry.send('u-1', 't', 'e');
			expect(result).toBeUndefined();
			await owner.destroy();
		});
	});

	describe('send: validation', () => {
		it('rejects an empty target', async () => {
			await expect(registry.send('', 't', 'e')).rejects.toThrow(/non-empty/);
		});

		it('rejects a missing topic', async () => {
			await expect(registry.send('u', '', 'e')).rejects.toThrow(/topic/);
		});

		it('rejects a missing event', async () => {
			await expect(registry.send('u', 't', '')).rejects.toThrow(/event/);
		});
	});

	describe('send: metrics', () => {
		it('counts outcomes self | offline | ok', async () => {
			const metrics = createMetrics();
			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				metrics
			});

			// self
			const ws = wsWithSession({ userId: 'u-1' }, 's-1');
			await local.hooks.open(ws, { platform });
			await local.send('u-1', 't', 'e', { x: 1 });

			// offline
			await local.send('nobody', 't', 'e');

			// ok (cross-instance) - spin up a sibling owner
			const platformOwner = mockPlatform();
			const owner = createConnectionRegistry(client, {
				identify: (w) => w.getUserData()?.userId
			});
			const wsB = wsWithSession({ userId: 'u-2' }, 's-2');
			await owner.hooks.open(wsB, { platform: platformOwner });

			await local.send('u-2', 't', 'e');
			await new Promise((r) => setImmediate(r));

			const out = await metrics.serialize();
			expect(out).toMatch(/push_sends_total\{result="self"\}\s+1/);
			expect(out).toMatch(/push_sends_total\{result="offline"\}\s+1/);
			expect(out).toMatch(/push_sends_total\{result="ok"\}\s+1/);

			await owner.destroy();
			await local.destroy();
		});
	});

	describe('destroy', () => {
		it('refuses routing without Redis access regardless of where a target lives', async () => {
			const owner = createConnectionRegistry(client, { identify: () => 'remote', sessionIdentify: () => 'remote' });
			try {
				await owner.hooks.open(wsWithSession({}, 'r'), { platform });
				await registry.hooks.open(wsWithSession({ userId: 'local' }, 'l'), { platform: mockPlatform() });
				await registry.send('remote', 'room', 'ping');
				await new Promise(resolve => setImmediate(resolve));
				expect(platform.sent).toHaveLength(1);
				await registry.destroy();
				const lookup = vi.spyOn(client.redis, 'hgetall');
				const publish = vi.spyOn(client.redis, 'publish');
				const error = { code: 'REGISTRY_DESTROYED' };
				for (const target of ['missing', 'local', 'remote']) {
					await expect(registry.request(target, 'ping')).rejects.toMatchObject(error);
					await expect(registry.requestSession(target, 'ping')).rejects.toMatchObject(error);
					await expect(registry.send(target, 'room', 'ping')).rejects.toMatchObject(error);
					await expect(registry.sendCoalesced(target, { key: 'k', topic: 'room', event: 'ping' })).rejects.toMatchObject(error);
				}
				await expect(registry.sendTo({ role: 'reader' }, 'room', 'ping')).rejects.toMatchObject(error);
				expect(lookup).not.toHaveBeenCalled();
				expect(publish).not.toHaveBeenCalled();
				expect(platform.sent).toHaveLength(1);
			} finally { await owner.destroy(); }
		});

		it('does not publish when shutdown starts during a lookup', async () => {
			const publish = vi.spyOn(client.redis, 'publish');
			let release;
			const result = new Promise(resolve => { release = resolve; });
			vi.spyOn(client.redis, 'hgetall').mockReturnValue(result);
			const sends = [
				registry.request('user', 'ping'),
				registry.requestSession('session', 'ping'),
				registry.send('user', 'room', 'ping'),
				registry.sendCoalesced('user', { key: 'k', topic: 'room', event: 'ping' })
			];
			await registry.destroy();
			release({ instanceId: 'remote', sessionId: 'r' });
			for (const outcome of await Promise.allSettled(sends)) {
				expect(outcome).toMatchObject({ status: 'rejected', reason: { code: 'REGISTRY_DESTROYED' } });
			}
			expect(publish).not.toHaveBeenCalled();
		});

		it.each([true, false])('does not publish after shutdown while subscribing (success: %s)', async (success) => {
			await client.redis.hset(client.key('conns:remote'), 'instanceId', 'peer', 'sessionId', 'remote');
			const sub = client.redis.duplicate();
			vi.spyOn(client.redis, 'duplicate').mockReturnValue(sub);
			const publish = vi.spyOn(client.redis, 'publish');
			let release;
			const ready = new Promise((resolve, reject) => { release = () => success ? resolve() : reject(new Error('connection closed')); });
			const subscribe = vi.spyOn(sub, 'subscribe').mockReturnValue(ready);
			const request = registry.request('remote', 'ping', null, { timeoutMs: 100 });
			await vi.waitFor(() => expect(subscribe).toHaveBeenCalled());
			await registry.destroy();
			release();
			await expect(request).rejects.toMatchObject({ code: 'REGISTRY_DESTROYED' });
			expect(publish).not.toHaveBeenCalled();
		});

		it.each(['request', 'requestSession', 'send', 'sendCoalesced'])('does not publish if %s payload encoding shuts the registry down', async method => {
			await client.redis.hset(client.key('conns:remote'), 'instanceId', 'peer', 'sessionId', 'remote');
			await client.redis.hset(client.key('regsess:remote'), 'instanceId', 'peer');
			const publish = vi.spyOn(client.redis, 'publish');
			let stopped;
			const data = { toJSON() { stopped = registry.destroy(); return {}; } };
			const call = method === 'send' ? registry.send('remote', 'room', 'ping', data)
				: method === 'sendCoalesced' ? registry.sendCoalesced('remote', { key: 'k', topic: 'room', event: 'ping', data })
				: registry[method]('remote', 'ping', data, { timeoutMs: 100 });
			await expect(call).rejects.toMatchObject({ code: 'REGISTRY_DESTROYED' });
			await stopped;
			expect(publish).not.toHaveBeenCalled();
		});

		it('rejects all in-flight requests', async () => {
			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				requestTimeoutMs: 5000
			});
			// Plant an entry pointing at a phantom instance so the request
			// stays in-flight (no listener on the phantom push channel).
			await client.redis.hset(
				client.key('conns:u-1'),
				'instanceId', 'phantom',
				'sessionId', 's-1',
				'ts', Date.now()
			);
			const inflight = local.request('u-1', 'event');
			// Allow microtasks to register the pending entry.
			await new Promise((r) => setImmediate(r));
			await local.destroy();
			await expect(inflight).rejects.toThrow(/destroyed/);
		});

		it('is idempotent', async () => {
			await registry.destroy();
			await expect(registry.destroy()).resolves.toBeUndefined();
		});
	});

	describe('attributes / sendTo: construction', () => {
		it('rejects a non-function attributes option', () => {
			expect(() => createConnectionRegistry(client, {
				identify: () => 'x',
				attributes: 'nope'
			})).toThrow(/attributes/);
			expect(() => createConnectionRegistry(client, {
				identify: () => 'x',
				attributes: {}
			})).toThrow(/attributes/);
		});

		it('accepts a valid attributes function', () => {
			const r = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId })
			});
			expect(typeof r.sendTo).toBe('function');
			r.destroy();
		});

		it('sendTo throws when no attributes option was supplied', async () => {
			await expect(
				registry.sendTo({ tenantId: 't' }, 'topic', 'event')
			).rejects.toThrow(/attributes/);
		});
	});

	describe('attributes / sendTo: prototype-named keys', () => {
		const cases = [['__proto__', 'target'], ['constructor', 7], ['prototype', true]];
		const opts = {
			identify: (ws) => ws.getUserData()?.userId,
			attributes: (ws) => ws.getUserData()?.attrs,
			heartbeat: 60000
		};
		const drain = async () => {
			await new Promise((resolve) => setImmediate(resolve));
			await new Promise((resolve) => setImmediate(resolve));
		};

		it.each(cases)('preserves %s through open, lookup and local matching', async (key, value) => {
			const local = createConnectionRegistry(client, opts);
			try {
				const match = wsWithSession({ userId: 'match', attrs: { [key]: value } }, 'match-s');
				const other = wsWithSession({ userId: 'other', attrs: { [key]: 'other' } }, 'other-s');
				await local.hooks.open(match, { platform });
				await local.hooks.open(other, { platform });
				const entry = await local.lookup('match');
				expect(Object.getPrototypeOf(entry.attrs)).toBe(null);
				expect(Object.keys(entry.attrs)).toEqual([key]);
				expect(Object.hasOwn(entry.attrs, key)).toBe(true);
				expect(entry.attrs[key]).toBe(String(value));
				const raw = await client.redis.hgetall(client.key('conns:match'));
				expect(Object.keys(JSON.parse(raw.attrs))).toEqual([key]);
				expect(await local.sendTo({ [key]: value }, 'notice', 'changed', { n: 1 })).toBe(1);
				expect(platform.sent).toEqual([{ ws: match, topic: 'notice', event: 'changed', data: { n: 1 } }]);
				expect(await local.sendTo({ [key]: 'absent' }, 'notice', 'changed')).toBe(0);
				expect(platform.sent).toHaveLength(1);
			} finally {
				await local.destroy();
			}
		});

		for (const phase of ['event', 'bootstrap']) {
			it.each(cases)(`routes %s through ${phase} hydration and receiver matching`, async (key, value) => {
				const origin = createConnectionRegistry(client, opts);
				const owner = createConnectionRegistry(client, opts);
				const ownedPlatform = mockPlatform();
				const match = wsWithSession({ userId: 'remote-match', attrs: { [key]: value } }, 'remote-match-s');
				const other = wsWithSession({ userId: 'remote-other', attrs: { [key]: 'other' } }, 'remote-other-s');
				const activateOrigin = async () => {
					await origin.hooks.open(wsWithSession({ userId: 'origin' }, 'origin-s'), { platform });
					await drain();
				};
				try {
					if (phase === 'event') await activateOrigin();
					await owner.hooks.open(match, { platform: ownedPlatform });
					await owner.hooks.open(other, { platform: ownedPlatform });
					await drain();
					if (phase === 'bootstrap') await activateOrigin();
					expect(await origin.sendTo({ [key]: value }, 'notice', 'changed', { n: 2 })).toBe(1);
					await drain();
					expect(ownedPlatform.sent).toEqual([{ ws: match, topic: 'notice', event: 'changed', data: { n: 2 } }]);
					expect(platform.sent).toHaveLength(0);
					await client.redis.publish(client.key('__push:' + owner.instanceId), JSON.stringify({
						type: 'sendTo', criteria: { [key]: 'absent' }, topic: 'notice', event: 'changed'
					}));
					await drain();
					expect(ownedPlatform.sent).toHaveLength(1);
				} finally {
					await origin.destroy();
					await owner.destroy();
				}
			});
		}

		it('drops inherited keys and non-scalar values, retaining a proto-free empty record', async () => {
			const local = createConnectionRegistry(client, opts);
			try {
				const attrs = Object.create({ ['__proto__']: 'inherited', constructor: 'inherited' });
				attrs.prototype = { nested: true };
				const ws = wsWithSession({ userId: 'empty', attrs }, 'empty-s');
				await local.hooks.open(ws, { platform });
				const entry = await local.lookup('empty');
				expect(Object.getPrototypeOf(entry.attrs)).toBe(null);
				expect(Object.keys(entry.attrs)).toEqual([]);
				await expect(local.sendTo(attrs, 'notice', 'changed')).rejects.toThrow('at least one attribute key');
				expect(platform.sent).toHaveLength(0);
			} finally {
				await local.destroy();
			}
		});
	});

	describe('attributes / sendTo: oversized envelope', () => {
		it('still delivers to local sockets when no peer needs an envelope', async () => {
			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId }),
				maxEnvelopeBytes: 512
			});
			try {
				const ws = wsWithSession({ userId: 'u-1', tenantId: 't42' }, 's-1');
				await local.hooks.open(ws, { platform });
				await new Promise((r) => setImmediate(r));
				platform.reset();

				// The cap bounds the REDIS envelope. Every match here lives on
				// this instance, so no envelope is built at all - encoding up
				// front would refuse a delivery that needs nothing from Redis,
				// and on a single-instance deployment that is every recipient.
				const big = { blob: 'x'.repeat(4096) };
				await expect(
					local.sendTo({ tenantId: 't42' }, 'announcements', 'created', big)
				).resolves.toBe(1);
				expect(platform.sent).toHaveLength(1);
				expect(platform.sent[0].data).toBe(big);
			} finally {
				await local.destroy();
			}
		});

		it('delivers locally before refusing an envelope no peer would accept', async () => {
			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId }),
				maxEnvelopeBytes: 512
			});
			try {
				const ws = wsWithSession({ userId: 'u-local', tenantId: 't42' }, 's-1');
				await local.hooks.open(ws, { platform });
				await new Promise((r) => setImmediate(r));

				await client.redis.publish(
					client.key('__registry-events'),
					JSON.stringify({
						type: 'open',
						userId: 'u-remote',
						instanceId: 'aaaaaaaaaaaaaaa1',
						attrs: { tenantId: 't42' }
					})
				);
				await new Promise((r) => setImmediate(r));
				platform.reset();

				const big = { blob: 'x'.repeat(4096) };
				await expect(
					local.sendTo({ tenantId: 't42' }, 'a', 'c', big)
				).rejects.toThrow(/maxEnvelopeBytes/);
				// The remote bucket is genuinely undeliverable, but the local
				// socket is reachable without touching Redis and must not be
				// collateral damage of that refusal.
				expect(platform.sent).toHaveLength(1);
			} finally {
				await local.destroy();
			}
		});
	});

	describe('attributes / sendTo: storage and registry events', () => {
		it('persists attrs as a JSON-encoded field on the registry hash', async () => {
			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({
					tenantId: ws.getUserData()?.tenantId,
					role: ws.getUserData()?.role
				})
			});
			try {
				const ws = wsWithSession({ userId: 'u-1', tenantId: 't42', role: 'admin' }, 's-1');
				await local.hooks.open(ws, { platform });

				const raw = await client.redis.hgetall(client.key('conns:u-1'));
				expect(raw.attrs).toBeDefined();
				expect(JSON.parse(raw.attrs)).toEqual({ tenantId: 't42', role: 'admin' });

				const entry = await local.lookup('u-1');
				expect(entry.attrs).toEqual({ tenantId: 't42', role: 'admin' });
			} finally {
				await local.destroy();
			}
		});

		it('omits the attrs field when attributes returns an empty object', async () => {
			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: () => ({})
			});
			try {
				const ws = wsWithSession({ userId: 'u-1' }, 's-1');
				await local.hooks.open(ws, { platform });

				const raw = await client.redis.hgetall(client.key('conns:u-1'));
				expect(raw.attrs).toBeUndefined();

				const entry = await local.lookup('u-1');
				expect(entry.attrs).toEqual({});
			} finally {
				await local.destroy();
			}
		});

		it('coerces number / boolean attribute values to strings; drops null / object values', async () => {
			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ws.getUserData()?.attrs
			});
			try {
				const ws = wsWithSession({
					userId: 'u-1',
					attrs: {
						tenantId: 't42',
						seat: 7,
						isAdmin: true,
						preferences: { theme: 'dark' }, // dropped
						deletedAt: null // dropped
					}
				}, 's-1');
				await local.hooks.open(ws, { platform });

				const entry = await local.lookup('u-1');
				expect(entry.attrs).toEqual({ tenantId: 't42', seat: '7', isAdmin: 'true' });
			} finally {
				await local.destroy();
			}
		});

		it('publishes an open event on the registry-events channel after a successful registration', async () => {
			const events = [];
			const sub = client.duplicate({ enableReadyCheck: false });
			sub.on('message', (ch, raw) => {
				if (ch === client.key('__registry-events')) {
					events.push(JSON.parse(raw));
				}
			});
			await sub.subscribe(client.key('__registry-events'));

			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId })
			});
			try {
				const ws = wsWithSession({ userId: 'u-1', tenantId: 't42' }, 's-1');
				await local.hooks.open(ws, { platform });
				await new Promise((r) => setImmediate(r));

				expect(events).toEqual([{
					type: 'open',
					userId: 'u-1',
					instanceId: local.instanceId,
					attrs: { tenantId: 't42' }
				}]);
			} finally {
				await local.destroy();
				await sub.quit().catch(() => sub.disconnect());
			}
		});

		it('publishes a close event when the close hook fires', async () => {
			const events = [];
			const sub = client.duplicate({ enableReadyCheck: false });
			sub.on('message', (ch, raw) => {
				if (ch === client.key('__registry-events')) {
					events.push(JSON.parse(raw));
				}
			});
			await sub.subscribe(client.key('__registry-events'));

			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId })
			});
			try {
				const ws = wsWithSession({ userId: 'u-1', tenantId: 't42' }, 's-1');
				await local.hooks.open(ws, { platform });
				await local.hooks.close(ws, { platform });
				await new Promise((r) => setImmediate(r));

				expect(events.map((e) => e.type)).toEqual(['open', 'close']);
				expect(events[1]).toEqual({
					type: 'close',
					userId: 'u-1',
					instanceId: local.instanceId
				});
			} finally {
				await local.destroy();
				await sub.quit().catch(() => sub.disconnect());
			}
		});
	});

	describe('attributes / sendTo: secondary index from registry events', () => {
		it('builds the index from sibling open events', async () => {
			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId })
			});
			try {
				// Trigger ensureSubscriber so the events listener is wired.
				const lws = wsWithSession({ userId: 'self', tenantId: 't1' }, 'self-s');
				await local.hooks.open(lws, { platform });
				await new Promise((r) => setImmediate(r));

				// Inject a sibling open event manually.
				await client.redis.publish(
					client.key('__registry-events'),
					JSON.stringify({
						type: 'open',
						userId: 'remote-u',
						instanceId: 'aaaaaaaaaaaaaaa1',
						attrs: { tenantId: 't42' }
					})
				);
				await new Promise((r) => setImmediate(r));

				// resolveMatches isn't public, so exercise via sendTo against a
				// fake remote to confirm the index registered the user.
				let captured = null;
				const handlers = client._pubsubHandlers;
				const probe = client.duplicate({ enableReadyCheck: false });
				probe.on('message', (ch, raw) => {
					if (ch === client.key('__push:aaaaaaaaaaaaaaa1')) captured = JSON.parse(raw);
				});
				await probe.subscribe(client.key('__push:aaaaaaaaaaaaaaa1'));

				await local.sendTo({ tenantId: 't42' }, 'announcements', 'created', { id: 1 });
				await new Promise((r) => setImmediate(r));

				expect(captured).toMatchObject({
					type: 'sendTo',
					criteria: { tenantId: 't42' },
					topic: 'announcements',
					event: 'created'
				});

				await probe.quit().catch(() => probe.disconnect());
			} finally {
				await local.destroy();
			}
		});

		it('removes from the index on a sibling close event', async () => {
			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId })
			});
			try {
				const lws = wsWithSession({ userId: 'self', tenantId: 't1' }, 'self-s');
				await local.hooks.open(lws, { platform });
				await new Promise((r) => setImmediate(r));

				await client.redis.publish(
					client.key('__registry-events'),
					JSON.stringify({
						type: 'open',
						userId: 'remote-u',
						instanceId: 'aaaaaaaaaaaaaaa1',
						attrs: { tenantId: 't42' }
					})
				);
				await new Promise((r) => setImmediate(r));

				await client.redis.publish(
					client.key('__registry-events'),
					JSON.stringify({
						type: 'close',
						userId: 'remote-u',
						instanceId: 'aaaaaaaaaaaaaaa1'
					})
				);
				await new Promise((r) => setImmediate(r));

				const metrics = createMetrics();
				const localM = createConnectionRegistry(client, {
					identify: (ws) => ws.getUserData()?.userId,
					attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId }),
					metrics
				});
				const lws2 = wsWithSession({ userId: 'self2', tenantId: 't1' }, 'self2-s');
				await localM.hooks.open(lws2, { platform });
				await new Promise((r) => setImmediate(r));

				// Now sendTo for tenant t42 from a fresh registry should resolve empty.
				await localM.sendTo({ tenantId: 't42' }, 'topic', 'event');
				const out = await metrics.serialize();
				expect(out).toMatch(/push_sendto_total\{result="empty"\}\s+1/);

				await localM.destroy();
			} finally {
				await local.destroy();
			}
		});

		it('updates the index when a re-registration changes attrs', async () => {
			const metrics = createMetrics();
			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId }),
				metrics
			});
			try {
				const lws = wsWithSession({ userId: 'self', tenantId: 't1' }, 'self-s');
				await local.hooks.open(lws, { platform });
				await new Promise((r) => setImmediate(r));

				const captured = [];
				const probe = client.duplicate({ enableReadyCheck: false });
				probe.on('message', (ch, raw) => captured.push({ ch, env: JSON.parse(raw) }));
				await probe.subscribe(
					client.key('__push:aaaaaaaaaaaaaaaa'),
					client.key('__push:bbbbbbbbbbbbbbbb')
				);

				// Initial registration on tenant 't42' / aaaaaaaaaaaaaaaa.
				await client.redis.publish(
					client.key('__registry-events'),
					JSON.stringify({
						type: 'open',
						userId: 'mover',
						instanceId: 'aaaaaaaaaaaaaaaa',
						attrs: { tenantId: 't42' }
					})
				);
				await new Promise((r) => setImmediate(r));

				// Re-registration on tenant 't99' / bbbbbbbbbbbbbbbb.
				await client.redis.publish(
					client.key('__registry-events'),
					JSON.stringify({
						type: 'open',
						userId: 'mover',
						instanceId: 'bbbbbbbbbbbbbbbb',
						attrs: { tenantId: 't99' }
					})
				);
				await new Promise((r) => setImmediate(r));

				// t42 should be empty (mover was reindexed under t99).
				captured.length = 0;
				await local.sendTo({ tenantId: 't42' }, 'topic', 'event');
				await new Promise((r) => setImmediate(r));
				expect(captured).toHaveLength(0);

				// t99 should resolve to one envelope on bbbbbbbbbbbbbbbb's push channel.
				await local.sendTo({ tenantId: 't99' }, 'topic', 'event');
				await new Promise((r) => setImmediate(r));
				expect(captured).toHaveLength(1);
				expect(captured[0].ch).toBe(client.key('__push:bbbbbbbbbbbbbbbb'));

				const out = await metrics.serialize();
				expect(out).toMatch(/push_sendto_total\{result="empty"\}\s+1/);
				expect(out).toMatch(/push_sendto_total\{result="ok"\}\s+1/);

				await probe.quit().catch(() => probe.disconnect());
			} finally {
				await local.destroy();
			}
		});
	});

	describe('attributes / sendTo: bootstrap from existing Redis state', () => {
		it('populates the index from existing hash entries on activate', async () => {
			// Plant entries before any registry boots up.
			await client.redis.hset(
				client.key('conns:pre-1'),
				'instanceId', 'aaaaaaaaaaaaaaaa',
				'sessionId', 'pre-1-s',
				'ts', Date.now(),
				'attrs', JSON.stringify({ tenantId: 't42', role: 'admin' })
			);
			await client.redis.hset(
				client.key('conns:pre-2'),
				'instanceId', 'aaaaaaaaaaaaaaaa',
				'sessionId', 'pre-2-s',
				'ts', Date.now(),
				'attrs', JSON.stringify({ tenantId: 't42', role: 'member' })
			);
			await client.redis.hset(
				client.key('conns:pre-3'),
				'instanceId', 'bbbbbbbbbbbbbbbb',
				'sessionId', 'pre-3-s',
				'ts', Date.now(),
				'attrs', JSON.stringify({ tenantId: 't99' })
			);

			let captured = [];
			const probe = client.duplicate({ enableReadyCheck: false });
			probe.on('message', (ch, raw) => {
				if (ch.startsWith(client.key('__push:'))) {
					captured.push({ ch, env: JSON.parse(raw) });
				}
			});
			await probe.subscribe(client.key('__push:aaaaaaaaaaaaaaaa'), client.key('__push:bbbbbbbbbbbbbbbb'));

			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId })
			});
			try {
				// Trigger activate via a no-op open to ensure the bootstrap fires.
				const ws = wsWithSession({ userId: 'self', tenantId: 't1' }, 'self-s');
				await local.hooks.open(ws, { platform });
				// Bootstrap is async; let the event loop drain.
				await new Promise((r) => setImmediate(r));
				await new Promise((r) => setImmediate(r));

				captured = []; // ignore the open event from self
				await local.sendTo({ tenantId: 't42' }, 'topic', 'event');
				await new Promise((r) => setImmediate(r));

				// Both pre-1 and pre-2 are on aaaaaaaaaaaaaaaa, so one envelope on aaaaaaaaaaaaaaaa.
				const aEnvs = captured.filter((c) => c.ch === client.key('__push:aaaaaaaaaaaaaaaa'));
				expect(aEnvs).toHaveLength(1);
				expect(aEnvs[0].env).toMatchObject({
					type: 'sendTo',
					criteria: { tenantId: 't42' },
					topic: 'topic',
					event: 'event'
				});
			} finally {
				await local.destroy();
				await probe.quit().catch(() => probe.disconnect());
			}
		});

		it('uses one pipelined HGETALL batch per SCAN page (not N serial HGETALLs)', async () => {
			// Plant 5 entries. With COUNT 100 SCAN, all 5 land in one page,
			// so bootstrap should construct ONE pipeline with all 5 hgetalls
			// queued inside - not 5 separate redis.pipeline() instances or
			// 5 separate exec round-trips.
			for (let i = 1; i <= 5; i++) {
				await client.redis.hset(
					client.key('conns:pipe-' + i),
					'instanceId', 'inst-X',
					'sessionId', 'pipe-' + i + '-s',
					'ts', Date.now(),
					'attrs', JSON.stringify({ tenantId: 'tP' })
				);
			}

			let pipelineExecs = 0;
			// Track the MAX hgetalls queued across all pipelines this test
			// triggers (not just the last). setEntry also uses a pipeline
			// MULTI/EXEC for the HSET + HDEL + EXPIRE round-trip; without the
			// max, a setEntry pipeline running AFTER the bootstrap pipeline
			// would zero this counter out.
			let maxHgetallsInOnePipeline = 0;

			const origPipeline = client.redis.pipeline.bind(client.redis);
			client.redis.pipeline = () => {
				const pipe = origPipeline();
				let count = 0;
				return new Proxy(pipe, {
					get(target, prop) {
						if (prop === 'hgetall') {
							return (...args) => { count++; return target.hgetall(...args); };
						}
						if (prop === 'exec') {
							return async () => {
								pipelineExecs++;
								if (count > maxHgetallsInOnePipeline) maxHgetallsInOnePipeline = count;
								return target.exec();
							};
						}
						return target[prop];
					}
				});
			};

			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId })
			});
			try {
				const ws = wsWithSession({ userId: 'self', tenantId: 't1' }, 'self-s');
				await local.hooks.open(ws, { platform });
				await new Promise((r) => setImmediate(r));
				await new Promise((r) => setImmediate(r));

				// At least one pipeline batch (the bootstrap SCAN page) queued
				// five HGETALLs. Calling redis.hgetall(k) directly for each
				// key would never construct a pipeline at all.
				expect(pipelineExecs).toBeGreaterThanOrEqual(1);
				expect(maxHgetallsInOnePipeline).toBeGreaterThanOrEqual(5);
			} finally {
				client.redis.pipeline = origPipeline;
				await local.destroy();
			}
		});

		it('sets the registration and its expiry in the same MULTI/EXEC', async () => {
			// A crash between separate writes would leave a row without a TTL.
			const transactions = [];
			const origMulti = client.redis.multi.bind(client.redis);
			client.redis.multi = () => {
				const tx = origMulti();
				const commands = [];
				transactions.push(commands);
				return new Proxy(tx, {
					get(target, prop) {
						if (prop === 'eval') return (...args) => { commands.push(['write', args[2]]); return target.eval(...args); };
						if (prop === 'expire') return (...args) => { commands.push(['expire', args[0], args[1]]); return target.expire(...args); };
						return target[prop];
					}
				});
			};

			const local = createConnectionRegistry(client, {
				ttlSeconds: 120,
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId })
			});
			try {
				const ws = wsWithSession({ userId: 'multi-user', tenantId: 't1' }, 's-1');
				await local.hooks.open(ws, { platform });

				const key = client.key('conns:multi-user');
				expect(transactions).toEqual([[['write', key], ['expire', key, 120]]]);
				expect(await client.redis.hgetall(key)).toMatchObject({ instanceId: local.instanceId, sessionId: 's-1' });
			} finally {
				client.redis.multi = origMulti;
				await local.destroy();
			}
		});
	});

	describe('attributes / sendTo: first call on an instance without sockets', () => {
		let cold, scan;

		beforeEach(async () => {
			await client.redis.hset(client.key('conns:admin'), 'instanceId', 'aaaaaaaaaaaaaaaa', 'sessionId', 's', 'ts', 1, 'attrs', '{"role":"admin"}');
			scan = vi.spyOn(client.redis, 'scan');
		});

		afterEach(async () => {
			vi.useRealTimers();
			vi.restoreAllMocks();
			await cold.destroy();
		});

		const open = heartbeat => cold = createConnectionRegistry(client, { identify: () => null, attributes: () => ({}), heartbeat });
		const call = () => cold.sendTo({ role: 'admin' }, 'alerts', 'warning');

		it('waits for one scan shared by concurrent calls and reads nothing afterwards', async () => {
			open(60000);
			expect(await Promise.all([call(), call()])).toEqual([1, 1]);
			const read = vi.spyOn(client.redis, 'pipeline');
			expect(await call()).toBe(1);
			expect(await cold.sendTo({ role: 'nobody' }, 'alerts', 'warning')).toBe(0);
			expect(scan).toHaveBeenCalledTimes(1);
			expect(read).not.toHaveBeenCalled();
		});

		it.each(['scan', 'row'])('leaves retries of a refused %s to the heartbeat', async refused => {
			vi.useFakeTimers();
			if (refused === 'scan') scan.mockRejectedValueOnce(new Error('NOPERM'));
			else vi.spyOn(client.redis, 'pipeline').mockReturnValueOnce({ hgetall() {}, exec: async () => [[new Error('NOPERM')]] });
			open(20);
			expect([await call(), await call(), await call()]).toEqual([0, 0, 0]);
			expect(scan).toHaveBeenCalledTimes(1);
			// The heartbeat has started the next scan, which the call waits for.
			vi.advanceTimersByTime(20);
			expect(await call()).toBe(1);
		});

		it('does not reject when Redis refuses the subscription', async () => {
			const duplicate = client.redis.duplicate.bind(client.redis);
			vi.spyOn(client.redis, 'duplicate').mockImplementationOnce((...args) =>
				Object.assign(duplicate(...args), { subscribe: async () => { throw new Error('NOPERM channel'); } }));
			open(20);
			expect(await call()).toBe(0);
			await expect.poll(call).toBe(1);
		});

		it('answers after 5 seconds while Redis does not', async () => {
			vi.useFakeTimers();
			scan.mockReturnValueOnce(new Promise(() => {}));
			open(60000);
			const settled = vi.fn();
			call().then(settled);
			// More calls share the wait. Each would stay behind it in memory otherwise.
			const timers = vi.getTimerCount();
			const others = Array.from({ length: 10 }, call);
			expect(vi.getTimerCount()).toBe(timers);
			await vi.advanceTimersByTimeAsync(4999);
			expect(settled).not.toHaveBeenCalled();
			await vi.advanceTimersByTimeAsync(1);
			expect(settled).toHaveBeenCalledWith(0);
			expect(new Set(await Promise.all(others))).toEqual(new Set([0]));
		});

		it('rejects a call that destroy() overtakes', async () => {
			open(60000);
			const pending = call();
			await cold.destroy();
			await expect(pending).rejects.toMatchObject({ code: 'REGISTRY_DESTROYED' });
		});
	});

	describe('attributes / sendTo: routing', () => {
		it('self-targeting matches deliver via local platform.send without a Redis hop', async () => {
			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId })
			});
			try {
				const ws1 = wsWithSession({ userId: 'u-1', tenantId: 't42' }, 's-1');
				const ws2 = wsWithSession({ userId: 'u-2', tenantId: 't42' }, 's-2');
				const ws3 = wsWithSession({ userId: 'u-3', tenantId: 't99' }, 's-3');
				await local.hooks.open(ws1, { platform });
				await local.hooks.open(ws2, { platform });
				await local.hooks.open(ws3, { platform });
				await new Promise((r) => setImmediate(r));

				platform.sent.length = 0;
				await local.sendTo({ tenantId: 't42' }, 'announcements', 'created', { id: 1 });
				await new Promise((r) => setImmediate(r));

				// Both u-1 and u-2 received; u-3 (different tenant) did not.
				expect(platform.sent).toHaveLength(2);
				const wssReached = new Set(platform.sent.map((s) => s.ws));
				expect(wssReached).toEqual(new Set([ws1, ws2]));
				expect(platform.sent[0]).toMatchObject({
					topic: 'announcements',
					event: 'created',
					data: { id: 1 }
				});
			} finally {
				await local.destroy();
			}
		});

		it('compound criteria intersect attributes (AND semantics)', async () => {
			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => {
					const ud = ws.getUserData();
					return { tenantId: ud.tenantId, role: ud.role };
				}
			});
			try {
				const wsAdmin = wsWithSession({ userId: 'u-1', tenantId: 't42', role: 'admin' }, 's-1');
				const wsMember = wsWithSession({ userId: 'u-2', tenantId: 't42', role: 'member' }, 's-2');
				const wsOtherTenant = wsWithSession({ userId: 'u-3', tenantId: 't99', role: 'admin' }, 's-3');
				await local.hooks.open(wsAdmin, { platform });
				await local.hooks.open(wsMember, { platform });
				await local.hooks.open(wsOtherTenant, { platform });
				await new Promise((r) => setImmediate(r));

				platform.sent.length = 0;
				await local.sendTo({ tenantId: 't42', role: 'admin' }, 'audit', 'created', { e: 1 });
				await new Promise((r) => setImmediate(r));

				expect(platform.sent).toHaveLength(1);
				expect(platform.sent[0].ws).toBe(wsAdmin);
			} finally {
				await local.destroy();
			}
		});

		it('publishes one envelope per owning instance for cross-instance matches', async () => {
			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId })
			});
			try {
				const lws = wsWithSession({ userId: 'self', tenantId: 't1' }, 'self-s');
				await local.hooks.open(lws, { platform });
				await new Promise((r) => setImmediate(r));

				// Two remote users on instance A, one remote user on instance B.
				for (const env of [
					{ userId: 'r-1', instanceId: 'aaaaaaaaaaaaaaaa', attrs: { tenantId: 't42' } },
					{ userId: 'r-2', instanceId: 'aaaaaaaaaaaaaaaa', attrs: { tenantId: 't42' } },
					{ userId: 'r-3', instanceId: 'bbbbbbbbbbbbbbbb', attrs: { tenantId: 't42' } }
				]) {
					await client.redis.publish(
						client.key('__registry-events'),
						JSON.stringify({ type: 'open', ...env })
					);
				}
				await new Promise((r) => setImmediate(r));

				const captured = [];
				const probe = client.duplicate({ enableReadyCheck: false });
				probe.on('message', (ch, raw) => captured.push({ ch, env: JSON.parse(raw) }));
				await probe.subscribe(
					client.key('__push:aaaaaaaaaaaaaaaa'),
					client.key('__push:bbbbbbbbbbbbbbbb')
				);

				await local.sendTo({ tenantId: 't42' }, 'topic', 'event');
				await new Promise((r) => setImmediate(r));

				// Two distinct push channels -> two envelopes (not three, since
				// aaaaaaaaaaaaaaaa coalesces r-1 + r-2 into one).
				expect(captured).toHaveLength(2);
				const channels = new Set(captured.map((c) => c.ch));
				expect(channels).toEqual(new Set([
					client.key('__push:aaaaaaaaaaaaaaaa'),
					client.key('__push:bbbbbbbbbbbbbbbb')
				]));

				await probe.quit().catch(() => probe.disconnect());
			} finally {
				await local.destroy();
			}
		});

		it('mixed local + remote: local fires immediately, remote ships an envelope', async () => {
			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId })
			});
			try {
				const lws = wsWithSession({ userId: 'local-u', tenantId: 't42' }, 'local-s');
				await local.hooks.open(lws, { platform });
				await new Promise((r) => setImmediate(r));

				await client.redis.publish(
					client.key('__registry-events'),
					JSON.stringify({
						type: 'open',
						userId: 'remote-u',
						instanceId: 'bbbbbbbbbbbbbbbb',
						attrs: { tenantId: 't42' }
					})
				);
				await new Promise((r) => setImmediate(r));

				const captured = [];
				const probe = client.duplicate({ enableReadyCheck: false });
				probe.on('message', (ch, raw) => captured.push({ ch, env: JSON.parse(raw) }));
				await probe.subscribe(client.key('__push:bbbbbbbbbbbbbbbb'));

				platform.sent.length = 0;
				await local.sendTo({ tenantId: 't42' }, 'topic', 'event', { x: 1 });
				await new Promise((r) => setImmediate(r));

				expect(platform.sent).toHaveLength(1);
				expect(platform.sent[0].ws).toBe(lws);
				expect(captured).toHaveLength(1);
				expect(captured[0].env).toMatchObject({
					type: 'sendTo',
					criteria: { tenantId: 't42' },
					topic: 'topic',
					event: 'event',
					data: { x: 1 }
				});

				await probe.quit().catch(() => probe.disconnect());
			} finally {
				await local.destroy();
			}
		});

		it('empty-match returns without publishing or sending', async () => {
			const metrics = createMetrics();
			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId }),
				metrics
			});
			try {
				const lws = wsWithSession({ userId: 'self', tenantId: 't1' }, 'self-s');
				await local.hooks.open(lws, { platform });
				await new Promise((r) => setImmediate(r));

				platform.sent.length = 0;
				await local.sendTo({ tenantId: 'unknown-tenant' }, 'topic', 'event');
				expect(platform.sent).toHaveLength(0);

				const out = await metrics.serialize();
				expect(out).toMatch(/push_sendto_total\{result="empty"\}\s+1/);
			} finally {
				await local.destroy();
			}
		});
	});

	describe('attributes / sendTo: receiver-side', () => {
		it('iterates the receiver own local matches at receive time', async () => {
			const platformOwner = mockPlatform();
			const owner = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId })
			});
			try {
				const ws1 = wsWithSession({ userId: 'u-1', tenantId: 't42' }, 's-1');
				const ws2 = wsWithSession({ userId: 'u-2', tenantId: 't42' }, 's-2');
				const ws3 = wsWithSession({ userId: 'u-3', tenantId: 't99' }, 's-3');
				await owner.hooks.open(ws1, { platform: platformOwner });
				await owner.hooks.open(ws2, { platform: platformOwner });
				await owner.hooks.open(ws3, { platform: platformOwner });
				await new Promise((r) => setImmediate(r));

				// Synthesize an inbound sendTo envelope on owner's push channel.
				platformOwner.sent.length = 0;
				await client.redis.publish(
					client.key('__push:' + owner.instanceId),
					JSON.stringify({
						type: 'sendTo',
						criteria: { tenantId: 't42' },
						topic: 'announcements',
						event: 'created',
						data: { id: 1 }
					})
				);
				await new Promise((r) => setImmediate(r));

				// u-1 and u-2 should receive; u-3 (different tenant) should not.
				expect(platformOwner.sent).toHaveLength(2);
				const reached = new Set(platformOwner.sent.map((s) => s.ws));
				expect(reached).toEqual(new Set([ws1, ws2]));
			} finally {
				await owner.destroy();
			}
		});

		it('no-ops cleanly when the receiver has no local matches', async () => {
			const platformOwner = mockPlatform();
			const owner = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId })
			});
			try {
				const ws1 = wsWithSession({ userId: 'u-1', tenantId: 't1' }, 's-1');
				await owner.hooks.open(ws1, { platform: platformOwner });
				await new Promise((r) => setImmediate(r));

				platformOwner.sent.length = 0;
				await client.redis.publish(
					client.key('__push:' + owner.instanceId),
					JSON.stringify({
						type: 'sendTo',
						criteria: { tenantId: 't42' },
						topic: 'announcements',
						event: 'created'
					})
				);
				await new Promise((r) => setImmediate(r));

				expect(platformOwner.sent).toHaveLength(0);
			} finally {
				await owner.destroy();
			}
		});
	});

	describe('attributes / sendTo: validation', () => {
		let withAttrs;
		beforeEach(() => {
			withAttrs = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId })
			});
		});
		afterEach(async () => {
			await withAttrs.destroy();
		});

		it('rejects null criteria', async () => {
			await expect(withAttrs.sendTo(null, 't', 'e')).rejects.toThrow(/criteria/);
		});

		it('rejects an empty object after normalization', async () => {
			// All values get dropped (null / object) so the result is empty.
			await expect(
				withAttrs.sendTo({ ignored: { nested: 'obj' } }, 't', 'e')
			).rejects.toThrow(/at least one/);
		});

		it('rejects a missing topic / event', async () => {
			await expect(withAttrs.sendTo({ tenantId: 't' }, '', 'e')).rejects.toThrow(/topic/);
			await expect(withAttrs.sendTo({ tenantId: 't' }, 't', '')).rejects.toThrow(/event/);
		});
	});

	describe('attributes / sendTo: metrics', () => {
		it('counts ok / empty / error outcomes on the push_sendto_total counter', async () => {
			const metrics = createMetrics();
			const local = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId }),
				metrics
			});
			try {
				const ws = wsWithSession({ userId: 'self', tenantId: 't42' }, 's-self');
				await local.hooks.open(ws, { platform });
				await new Promise((r) => setImmediate(r));

				// Empty path
				await local.sendTo({ tenantId: 'nope' }, 'topic', 'event');
				// Self-only path - sender doesn't publish anywhere remotely; ok still recorded
				// because there were matches (one local) and no publish error.
				await local.sendTo({ tenantId: 't42' }, 'topic', 'event');

				await new Promise((r) => setImmediate(r));

				const out = await metrics.serialize();
				expect(out).toMatch(/push_sendto_total\{result="empty"\}\s+1/);
				expect(out).toMatch(/push_sendto_total\{result="ok"\}\s+1/);
			} finally {
				await local.destroy();
			}
		});
	});
	describe('attributes / sendTo: a peer close for a user still connected here', () => {
		it('keeps the local socket reachable and takes ownership back', async () => {
			const opts = {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId })
			};
			const a = createConnectionRegistry(client, opts);
			const b = createConnectionRegistry(client, opts);
			const pa = mockPlatform();
			const pb = mockPlatform();
			try {
				const onA = wsWithSession({ userId: 'u', tenantId: 't' }, 'sa');
				const onB = wsWithSession({ userId: 'u', tenantId: 't' }, 'sb');
				await a.hooks.open(onA, { platform: pa });
				await b.hooks.open(onB, { platform: pb });
				expect((await a.lookup('u'))?.instanceId).toBe(b.instanceId);

				await b.hooks.close(onB, { platform: pb });

				await a.sendTo({ tenantId: 't' }, 'room', 'ping', 1);
				expect(pa.sent.filter((f) => f.ws === onA && f.event === 'ping')).toHaveLength(1);
				await expect.poll(async () => (await b.lookup('u'))?.instanceId).toBe(a.instanceId);

				await expect.poll(async () => {
					await b.sendTo({ tenantId: 't' }, 'room', 'pong', 2);
					return pa.sent.some((f) => f.ws === onA && f.event === 'pong');
				}).toBe(true);
			} finally {
				await a.destroy();
				await b.destroy();
			}
		});

		it('leaves a row a newer owner wrote before the close arrived and stops claiming the user', async () => {
			const opts = {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId })
			};
			const a = createConnectionRegistry(client, opts);
			const b = createConnectionRegistry(client, opts);
			const pa = mockPlatform();
			const rowKey = client.key('conns:u');
			const { sub, events } = await observeRegistryEvents(client);
			try {
				const onA = wsWithSession({ userId: 'u', tenantId: 't' }, 'sa');
				const onB = wsWithSession({ userId: 'u', tenantId: 't' }, 'sb');
				await a.hooks.open(onA, { platform: pa });
				await b.hooks.open(onB, { platform: mockPlatform() });

				// A third instance registers the user between B's row delete and
				// the close announcement reaching A.
				events.length = 0;
				const evalScript = client.redis.eval.bind(client.redis);
				vi.spyOn(client.redis, 'eval').mockImplementation(async (script, ...args) => {
					const announce = "redis.call('publish', ARGV[2], ARGV[3])";
					if (script.includes('REGISTRY_CLOSE')) {
						script = script.replace(announce, "redis.call('hset', KEYS[1], 'instanceId', 'newer-instance', 'sessionId', 'sn')\n" + announce);
					}
					return evalScript(script, ...args);
				});
				await b.hooks.close(onB);

				// The refused restore withdraws A's interim claim on the user.
				await expect.poll(() => a.sendTo({ tenantId: 't' }, 'room', 'ping', 1)).toBe(0);
				expect(await client.redis.hgetall(rowKey)).toMatchObject({ instanceId: 'newer-instance', sessionId: 'sn' });
				expect(events.map(event => event.type)).toEqual(['close']);
			} finally {
				vi.restoreAllMocks();
				await sub.quit();
				await a.destroy();
				await b.destroy();
			}
		});

		it.each([
			['is its own', async () => {}, 0],
			['belongs to a newer owner', (row) => client.redis.hset(row, 'instanceId', 'newer-instance'), 1],
			['is gone', (row) => client.redis.del(row), 0],
			['cannot be read', async (row) => { await client.redis.del(row); await client.redis.set(row, 'foreign'); }, 1]
		])('closes with one command that deletes and announces when the row %s', async (_state, prepare, left) => {
			const r = createConnectionRegistry(client, { identify: (ws) => ws.getUserData()?.userId, attributes: () => ({ tenantId: 't' }) });
			const { sub, events } = await observeRegistryEvents(client);
			const row = client.key('conns:u'), ws = wsWithSession({ userId: 'u' }, 's');
			try {
				await r.hooks.open(ws, { platform: mockPlatform() });
				await prepare(row);
				events.length = 0;
				const sent = vi.spyOn(client.redis, 'eval');
				await r.hooks.close(ws);
				expect(sent).toHaveBeenCalledTimes(1);
				expect(await client.redis.exists(row)).toBe(left);
				await expect.poll(() => events.map(({ type, userId, instanceId }) => [type, userId, instanceId])).toEqual([['close', 'u', r.instanceId]]);
			} finally {
				vi.restoreAllMocks();
				await sub.quit();
				await r.destroy();
			}
		});

		it('re-announces a row this instance still owns when a stale owner closes', async () => {
			const opts = {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId })
			};
			const a = createConnectionRegistry(client, opts);
			const b = createConnectionRegistry(client, opts);
			const peer = createConnectionRegistry(client, opts);
			const pa = mockPlatform();
			const rowKey = client.key('conns:u');
			try {
				const onA = wsWithSession({ userId: 'u', tenantId: 't' }, 'sa');
				const onB = wsWithSession({ userId: 'u', tenantId: 't' }, 'sb');
				await a.hooks.open(onA, { platform: pa });
				await b.hooks.open(onB, { platform: mockPlatform() });
				await peer.hooks.open(wsWithSession({ userId: 'p', tenantId: 'other' }, 'sp'), { platform: mockPlatform() });
				// The cluster indexes B, but A's row is the one in Redis.
				await client.redis.hset(rowKey, 'instanceId', a.instanceId, 'sessionId', 'sa');

				await b.hooks.close(onB);

				// A's restore finds its own row: it keeps the user and announces it.
				await expect.poll(() => peer.sendTo({ tenantId: 't' }, 'room', 'ping', 1)).toBe(1);
				await expect.poll(() => pa.sent.some((f) => f.ws === onA && f.event === 'ping')).toBe(true);
				expect(await a.sendTo({ tenantId: 't' }, 'room', 'pong', 2)).toBe(1);
				expect((await client.redis.hgetall(rowKey)).instanceId).toBe(a.instanceId);
			} finally {
				await a.destroy();
				await b.destroy();
				await peer.destroy();
			}
		});

		it('announces a restore before a reopen that lands after it, so peers route to the newest socket', async () => {
			const opts = {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId })
			};
			const a = createConnectionRegistry(client, opts);
			const b = createConnectionRegistry(client, opts);
			const peer = createConnectionRegistry(client, opts);
			const pa = mockPlatform();
			const pb = mockPlatform();
			const { sub, events } = await observeRegistryEvents(client);
			try {
				const onA = wsWithSession({ userId: 'u', tenantId: 't' }, 'sa');
				const onB = wsWithSession({ userId: 'u', tenantId: 't' }, 'sb');
				const onB2 = wsWithSession({ userId: 'u', tenantId: 't' }, 'sb2');
				await a.hooks.open(onA, { platform: pa });
				await b.hooks.open(onB, { platform: pb });
				await peer.hooks.open(wsWithSession({ userId: 'p', tenantId: 'other' }, 'sp'), { platform: mockPlatform() });

				// B reopens the user after A's restore ran in Redis but before
				// A reads the reply.
				events.length = 0;
				const evalScript = client.redis.eval.bind(client.redis);
				let reopened = false;
				vi.spyOn(client.redis, 'eval').mockImplementation(async (script, ...args) => {
					const result = await evalScript(script, ...args);
					if (!reopened && String(script).includes('REGISTRY_REFRESH')) {
						reopened = true;
						await b.hooks.open(onB2, { platform: pb });
					}
					return result;
				});
				await b.hooks.close(onB);

				const opens = () => events
					.filter((e) => e.type === 'open' && e.userId === 'u')
					.map((e) => e.instanceId);
				await expect.poll(() => reopened).toBe(true);
				await expect.poll(opens).toEqual([a.instanceId, b.instanceId]);
				expect((await client.redis.hgetall(client.key('conns:u'))).instanceId).toBe(b.instanceId);
				await peer.sendTo({ tenantId: 't' }, 'room', 'ping', 1);
				await expect.poll(() => pb.sent.some((f) => f.ws === onB2 && f.event === 'ping')).toBe(true);
				expect(pa.sent.some((f) => f.event === 'ping')).toBe(false);
			} finally {
				vi.restoreAllMocks();
				await sub.quit();
				await a.destroy();
				await b.destroy();
				await peer.destroy();
			}
		});

		for (const [label, forgetFirst] of [
			['an erasure that lands between the close and the restore', false],
			['an erasure announced before the restore reply', true]
		]) {
			it(`does not resurrect a user after ${label}`, async () => {
				const opts = {
					identify: (ws) => ws.getUserData()?.userId,
					attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId })
				};
				const a = createConnectionRegistry(client, opts);
				const b = createConnectionRegistry(client, opts);
				const peer = createConnectionRegistry(client, opts);
				const pa = mockPlatform();
				const rowKey = client.key('conns:u');
				try {
					const onA = wsWithSession({ userId: 'u', tenantId: 't' }, 'sa');
					const onB = wsWithSession({ userId: 'u', tenantId: 't' }, 'sb');
					await a.hooks.open(onA, { platform: pa });
					await b.hooks.open(onB, { platform: mockPlatform() });
					await peer.hooks.open(wsWithSession({ userId: 'p', tenantId: 'other' }, 'sp'), { platform: mockPlatform() });

					// The eraser's DEL reaches Redis before A's restore. A learns of
					// the forget either after handling the restore reply or before.
					const evalScript = client.redis.eval.bind(client.redis);
					const publish = client.redis.publish.bind(client.redis);
					/** @type {Promise<number> | null} */
					let purge = null;
					/** @type {Promise<unknown> | null} */
					let restore = null;
					const publishSpy = vi.spyOn(client.redis, 'publish').mockImplementation(async (channel, message) => {
						if (!forgetFirst && restore && String(message).includes('"forget"')) {
							// Deliver once A's reply handler has run.
							await restore;
							await new Promise((r) => setImmediate(r));
						}
						return publish(channel, message);
					});
					const evalSpy = vi.spyOn(client.redis, 'eval').mockImplementation(async (script, ...args) => {
						if (purge === null && String(script).includes('REGISTRY_REFRESH')) {
							let done;
							restore = new Promise((r) => { done = r; });
							purge = peer.purgeUser(null, 'u');
							if (forgetFirst) await purge;
							try { return await evalScript(script, ...args); } finally { done(); }
						}
						return evalScript(script, ...args);
					});
					await b.hooks.close(onB);
					await expect.poll(() => purge !== null).toBe(true);
					await purge;

					await expect.poll(async () => Object.keys(await client.redis.hgetall(rowKey))).toEqual(['__erased__']);
					expect(await client.redis.hexists(rowKey, 'instanceId')).toBe(0);
					expect(await client.redis.pttl(rowKey)).toBeGreaterThan(0);
					expect(await peer.lookup('u')).toBeNull();
					evalSpy.mockRestore();
					publishSpy.mockRestore();
					await expect.poll(() => peer.sendTo({ tenantId: 't' }, 'room', 'ping', 1)).toBe(0);
					expect(await a.sendTo({ tenantId: 't' }, 'room', 'ping', 1)).toBe(0);
					expect(pa.sent.some((f) => f.event === 'ping')).toBe(false);
				} finally {
					await a.destroy();
					await b.destroy();
					await peer.destroy();
				}
			});
		}
	});
	describe('a socket that closes while the open hook waits', () => {
		const opts = {
			identify: (ws) => ws.getUserData()?.userId,
			sessionIdentify: (ws) => ws.getUserData()?.sid,
			attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId })
		};
		let intervals;
		beforeEach(() => {
			intervals = [];
			setRuntimeEnv({ timers: {
				setInterval(cb) { const handle = { cb, unref() {} }; intervals.push(handle); return handle; },
				clearInterval(handle) { handle.cb = () => {}; }
			} });
		});
		afterEach(() => resetRuntimeEnv());

		async function expectNothingRegistered(a, peer) {
			const settle = async () => { for (let i = 0; i < 5; i++) await new Promise((r) => setImmediate(r)); };
			await settle();
			// Heartbeats renew and restore nothing for the closed socket.
			for (const handle of intervals) handle.cb();
			await settle();
			expect(a.size()).toBe(0);
			expect(await client.redis.exists(client.key('conns:u'))).toBe(0);
			expect(await client.redis.exists(client.key('regsess:app-1'))).toBe(0);
			expect(await peer.lookup('u')).toBeNull();
			expect(await peer.lookupSession('app-1')).toBeNull();
			expect(await peer.sendTo({ tenantId: 't' }, 'room', 'ping', 1)).toBe(0);
			expect(await a.sendTo({ tenantId: 't' }, 'room', 'ping', 1)).toBe(0);
		}

		for (const [label, warm] of [
			['the first open, which waits for the subscriber', false],
			['an open that waits for the app-session write', true]
		]) {
			it(`registers nothing for ${label}`, async () => {
				const a = createConnectionRegistry(client, opts);
				const peer = createConnectionRegistry(client, opts);
				const pa = mockPlatform();
				const other = wsWithSession({ userId: 'q', tenantId: 'other' }, 'sq');
				try {
					await peer.hooks.open(wsWithSession({ userId: 'p', tenantId: 'other' }, 'sp'), { platform: mockPlatform() });
					if (warm) await a.hooks.open(other, { platform: mockPlatform() });

					// A closed socket still answers getUserData(), as on uWS.
					const ws = wsWithSession({ userId: 'u', sid: 'app-1', tenantId: 't' }, 's1');
					const opening = a.hooks.open(ws, { platform: pa });
					ws.close();
					await a.hooks.close(ws, { platform: pa });
					await opening;

					if (warm) await a.hooks.close(other);
					await expectNothingRegistered(a, peer);
				} finally {
					await a.destroy();
					await peer.destroy();
				}
			});
		}

		it('releases the user when the close hook could not identify it during the row write', async () => {
			let closing = false;
			const a = createConnectionRegistry(client, {
				...opts,
				identify: (ws) => { if (closing) throw new Error('gone'); return ws.getUserData()?.userId; }
			});
			const peer = createConnectionRegistry(client, opts);
			const other = wsWithSession({ userId: 'q', tenantId: 'other' }, 'sq');
			try {
				await peer.hooks.open(wsWithSession({ userId: 'p', tenantId: 'other' }, 'sp'), { platform: mockPlatform() });
				await a.hooks.open(other, { platform: mockPlatform() });
				// The row write ran; its reply is in flight when the socket closes.
				/** @type {Array<() => void>} */
				const held = [];
				const multi = client.redis.multi.bind(client.redis);
				vi.spyOn(client.redis, 'multi').mockImplementation(() => {
					const tx = multi();
					return new Proxy(tx, {
						get(target, prop) {
							if (prop !== 'exec') return target[prop];
							return () => {
								const reply = target.exec();
								return new Promise((resolve) => { held.push(() => resolve(reply)); });
							};
						}
					});
				});
				const ws = wsWithSession({ userId: 'u', tenantId: 't' }, 's1');
				const opening = a.hooks.open(ws, { platform: mockPlatform() });
				await expect.poll(() => held.length).toBe(1);
				vi.restoreAllMocks();
				closing = true;
				await a.hooks.close(ws);
				closing = false;
				held.shift()();
				await opening;
				await a.hooks.close(other);
				await expectNothingRegistered(a, peer);
			} finally {
				vi.restoreAllMocks();
				await a.destroy();
				await peer.destroy();
			}
		});
	});
	describe('attributes / sendTo: a socket that closes right after opening', () => {
		it('announces the open before the close, so peers do not index the gone user', async () => {
			const opts = {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId })
			};
			const b = createConnectionRegistry(client, opts);
			const peer = createConnectionRegistry(client, opts);
			const { sub, events } = await observeRegistryEvents(client);
			try {
				await peer.hooks.open(wsWithSession({ userId: 'p', tenantId: 'other' }, 'sp'), { platform: mockPlatform() });
				// The open's transaction ran in Redis; its reply is still in flight
				// when the socket closes.
				/** @type {Array<() => void>} */
				const held = [];
				const multi = client.redis.multi.bind(client.redis);
				vi.spyOn(client.redis, 'multi').mockImplementation(() => {
					const tx = multi();
					return new Proxy(tx, {
						get(target, prop) {
							if (prop !== 'exec') return target[prop];
							return () => {
								const reply = target.exec();
								return new Promise((resolve) => { held.push(() => resolve(reply)); });
							};
						}
					});
				});
				const onB = wsWithSession({ userId: 'u', tenantId: 't' }, 'sb');
				const opening = b.hooks.open(onB, { platform: mockPlatform() });
				await expect.poll(() => held.length).toBe(1);
				await b.hooks.close(onB);
				held.shift()();
				await opening;
				for (let i = 0; i < 5; i++) await new Promise((r) => setImmediate(r));

				expect(events.filter(e => e.userId === 'u').map(e => e.type)).toEqual(['open', 'close']);
				expect(await client.redis.exists(client.key('conns:u'))).toBe(0);
				expect(await peer.sendTo({ tenantId: 't' }, 'room', 'ping', 1)).toBe(0);
			} finally {
				vi.restoreAllMocks();
				await sub.quit();
				await b.destroy();
				await peer.destroy();
			}
		});
	});
	describe('attributes / sendTo: event routing on a cluster', () => {
		it('announces every event for a user through the node that owns the user row', async () => {
			const opts = {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId })
			};
			const b = createConnectionRegistry(client, opts);
			const peer = createConnectionRegistry(client, opts);
			try {
				await peer.hooks.open(wsWithSession({ userId: 'p', tenantId: 'other' }, 'sp'), { platform: mockPlatform() });
				// A keyless PUBLISH may leave from any cluster node. Model a slow
				// one by holding every such publish until released. Publishes a
				// script or a transaction makes leave from the row's node with the
				// row writes; the reply to the open's transaction is held instead.
				const evalScript = client.redis.eval.bind(client.redis);
				let onRowNode = 0;
				vi.spyOn(client.redis, 'eval').mockImplementation((script, ...args) => {
					onRowNode++;
					try { return evalScript(script, ...args); } finally { onRowNode--; }
				});
				/** @type {Array<() => void>} */
				const held = [];
				const multi = client.redis.multi.bind(client.redis);
				vi.spyOn(client.redis, 'multi').mockImplementation(() => {
					const tx = multi();
					return new Proxy(tx, {
						get(target, prop) {
							if (prop !== 'exec') return target[prop];
							return () => {
								onRowNode++;
								let reply;
								try { reply = target.exec(); } finally { onRowNode--; }
								return new Promise((resolve) => { held.push(() => resolve(reply)); });
							};
						}
					});
				});
				const publish = client.redis.publish.bind(client.redis);
				const stray = [];
				vi.spyOn(client.redis, 'publish').mockImplementation((channel, message) => {
					if (onRowNode === 0) {
						stray.push(message);
						return new Promise((resolve) => { held.push(() => resolve(publish(channel, message))); });
					}
					return publish(channel, message);
				});

				const onB = wsWithSession({ userId: 'u', tenantId: 't' }, 'sb');
				const opening = b.hooks.open(onB, { platform: mockPlatform() });
				await expect.poll(() => client.redis.exists(client.key('conns:u'))).toBe(1);
				await b.hooks.close(onB);
				expect(held.length).toBeGreaterThan(0);
				while (held.length > 0) {
					held.shift()();
					await new Promise((r) => setImmediate(r));
				}
				await opening;
				vi.restoreAllMocks();

				expect(stray).toEqual([]);
				await expect.poll(() => peer.sendTo({ tenantId: 't' }, 'room', 'ping', 1)).toBe(0);
			} finally {
				vi.restoreAllMocks();
				await b.destroy();
				await peer.destroy();
			}
		});
	});
	describe('subscriber: a refused SUBSCRIBE', () => {
		const NOPERM = 'NOPERM this user has no permissions to access one of the channels';
		let clock;
		let realDuplicate;
		let opened;
		let refuse;

		beforeEach(() => {
			clock = 0;
			setRuntimeEnv({ clock: { monotonic: () => clock } });
			realDuplicate = client.redis.duplicate.bind(client.redis);
			opened = [];
			refuse = true;
			client.redis.duplicate = (overrides) => {
				const dup = realDuplicate(overrides);
				opened.push(dup);
				if (refuse) dup.subscribe = async () => { throw new Error(NOPERM); };
				return dup;
			};
		});

		afterEach(() => {
			client.redis.duplicate = realDuplicate;
			resetRuntimeEnv();
		});

		it('tears the connection down and lets a later open subscribe again', async () => {
			const first = wsWithSession({ userId: 'u-a' }, 's-a');
			await registry.hooks.open(first, { platform });
			expect(opened).toHaveLength(1);

			refuse = false;
			clock += 60000;
			const second = wsWithSession({ userId: 'u-b' }, 's-b');
			await registry.hooks.open(second, { platform });
			expect(opened).toHaveLength(2);

			// The second subscriber is live: a send routed to this instance
			// over its push channel reaches the local socket.
			const remote = createConnectionRegistry(client, { identify: (ws) => ws.getUserData()?.userId, heartbeat: 60000, ttlSeconds: 90 });
			try {
				await remote.send('u-b', 'room', 'hello', 1);
				await expect.poll(() => platform.sent.filter((f) => f.ws === second && f.event === 'hello').length).toBe(1);
			} finally {
				await remote.destroy();
			}
		});

		function withAttributes() {
			return createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ tenantId: ws.getUserData()?.tenantId }),
				heartbeat: 60000,
				ttlSeconds: 90
			});
		}

		it('opens no further connection per call while the refusal persists', async () => {
			const remote = withAttributes();
			const local = withAttributes();
			try {
				// The peer subscribed fine; only this instance is refused.
				refuse = false;
				await remote.hooks.open(wsWithSession({ userId: 'u-away', tenantId: 't' }, 's-away'), { platform: mockPlatform() });
				refuse = true;
				const before = opened.length;
				for (let i = 0; i < 5; i++) {
					await local.hooks.open(wsWithSession({ userId: 'u-' + i, tenantId: 't' }, 's-' + i), { platform }).catch(() => {});
					await local.send('u-away', 'room', 'e', i).catch(() => {});
					await local.sendTo({ tenantId: 't' }, 'room', 'e', i).catch(() => {});
					await local.sendCoalesced('u-away', { key: 'k', topic: 'room', event: 'e', data: i }).catch(() => {});
					await expect(local.request('u-away', 'e', i)).rejects.toThrow('NOPERM');
				}
				expect(opened.length - before).toBe(1);

				// Once the backoff runs out the next call retries, exactly once.
				clock += 60000;
				await local.hooks.open(wsWithSession({ userId: 'u-late', tenantId: 't' }, 's-late'), { platform });
				expect(opened.length - before).toBe(2);
			} finally {
				await local.destroy();
				await remote.destroy();
			}
		});

		it('registers the socket and delivers locally while the subscription is refused', async () => {
			const local = withAttributes();
			try {
				const ws = wsWithSession({ userId: 'u-local', tenantId: 't' }, 's-local');
				await local.hooks.open(ws, { platform });
				expect(await local.lookup('u-local')).toMatchObject({ instanceId: local.instanceId, sessionId: 's-local' });

				await local.sendTo({ tenantId: 't' }, 'room', 'fanout', 1);
				await local.send('u-local', 'room', 'direct', 1);
				await local.sendCoalesced('u-local', { key: 'k', topic: 'room', event: 'coalesced', data: 1 });
				expect(platform.sent.filter((f) => f.ws === ws && f.event === 'fanout')).toHaveLength(1);
				expect(platform.sent.filter((f) => f.ws === ws && f.event === 'direct')).toHaveLength(1);
			} finally {
				await local.destroy();
			}
		});
	});
	describe('app-session routing beside the session store', () => {
		it('keeps its own keys when the session id is the session-store token', async () => {
			const r = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				sessionIdentify: (ws) => ws.getUserData()?.sid
			});
			const sessions = createDistributedSession(client);
			try {
				await sessions.set('tok-1', { userId: 'u-1' });
				const ws = wsWithSession({ userId: 'u-1', sid: 'tok-1' }, 's-1');
				await r.hooks.open(ws, { platform });

				expect(await sessions.get('tok-1')).toEqual({ userId: 'u-1' });
				expect((await r.lookupSession('tok-1'))?.instanceId).toBe(r.instanceId);

				await sessions.clear();
				expect((await r.lookupSession('tok-1'))?.instanceId).toBe(r.instanceId);
				await sessions.set('tok-1', { userId: 'u-1', again: true });
				expect((await r.lookupSession('tok-1'))?.instanceId).toBe(r.instanceId);
				expect(await sessions.get('tok-1')).toEqual({ userId: 'u-1', again: true });
			} finally {
				await r.destroy();
				sessions.destroy?.();
			}
		});
	});

	describe('purgeUser failure handling', () => {
		afterEach(() => {
			vi.useRealTimers();
			vi.restoreAllMocks();
		});

		it.each([false, true])('reports a refused forget announcement after durable removal (qualified %s)', async qualified => {
			const breaker = createCircuitBreaker({ failureThreshold: 2 });
			const r = createConnectionRegistry(client, {
				...(qualified
					? { identifyIdentity: () => ({ tenantId: null, userId: 'u-1' }) }
					: { identify: () => 'u-1' }),
				breaker
			});
			try {
				await r.hooks.open(wsWithSession({}, 's-1'), { platform });
				const refusal = Object.assign(new Error('NOPERM'), { command: { name: 'eval', args: ['secret'] } });
				const origEval = client.redis.eval.bind(client.redis);
				let refused = false;
				vi.spyOn(client.redis, 'eval').mockImplementation(async (script, ...args) => {
					if (!refused && String(script).includes('REGISTRY_ANNOUNCE')) {
						refused = true;
						throw refusal;
					}
					return origEval(script, ...args);
				});
				const error = await r.purgeUser(null, 'u-1').catch(e => e);
				expect(error).toMatchObject({ code: 'ERASURE_INCOMPLETE', erasureIncomplete: true, removed: 1 });
				expect(error.cause.command).toEqual({ name: 'eval' });
				expect(breaker.failures).toBe(1);
				expect(await r.purgeUser(null, 'u-1')).toBe(0);
			} finally {
				await r.destroy();
				breaker.destroy();
			}
		});

		it('throws ERASURE_INCOMPLETE with redacted cause when durable purge fails', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 2 });
			const r = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				attributes: (ws) => ({ role: ws.getUserData()?.role || 'member' }),
				heartbeat: 60000,
				ttlSeconds: 90,
				breaker
			});
			try {
				const ws = wsWithSession({ userId: 'u-1', role: 'admin' }, 's-1');
				await r.hooks.open(ws, { platform });

				const purgeErr = Object.assign(new Error('READONLY'), {
					command: { name: 'eval', args: [client.key('conns:u-1')] }
				});
				const evalSpy = vi.spyOn(client.redis, 'eval').mockRejectedValueOnce(purgeErr);

				const err = await r.purgeUser(null, 'u-1').catch((e) => e);
				expect(err).toMatchObject({ code: 'ERASURE_INCOMPLETE', erasureIncomplete: true, removed: 0 });
				expect(err.cause.command).toEqual({ name: 'eval' });
				expect(err.cause.command).not.toHaveProperty('args');
				expect(breaker.failures).toBe(1);
				expect(await client.redis.hget(client.key('conns:u-1'), 'instanceId')).toBe(r.instanceId);

				evalSpy.mockRestore();
				expect(await r.purgeUser(null, 'u-1')).toBe(1);
				expect(await r.lookup('u-1')).toBeNull();
				const remaining = await client.redis.hgetall(client.key('conns:u-1'));
				expect(remaining.instanceId).toBeUndefined();
				expect(remaining.sessionId).toBeUndefined();
				expect(remaining.attrs).toBeUndefined();
			} finally {
				await r.destroy();
				breaker.destroy();
			}
		});

		it('throws ERASURE_INCOMPLETE without hitting Redis when the circuit breaker is open', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			const r = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				heartbeat: 60000,
				ttlSeconds: 90,
				breaker
			});
			try {
				const ws = wsWithSession({ userId: 'u-1' }, 's-1');
				await r.hooks.open(ws, { platform });
				expect(r.size()).toBe(1);

				breaker.failure(new Error('offline'));
				expect(breaker.state).toBe('broken');

				const delSpy = vi.spyOn(client.redis, 'del');
				const evalSpy = vi.spyOn(client.redis, 'eval');
				const err = await r.purgeUser(null, 'u-1').catch((e) => e);
				expect(err).toMatchObject({ code: 'ERASURE_INCOMPLETE', erasureIncomplete: true, removed: 0 });
				expect(err.cause?.code).toBe('CIRCUIT_BROKEN');
				expect(delSpy).not.toHaveBeenCalled();
				expect(evalSpy).not.toHaveBeenCalled();
				expect(r.size()).toBe(0);
				expect(await client.redis.exists(client.key('conns:u-1'))).toBe(1);
			} finally {
				await r.destroy();
				breaker.destroy();
			}
		});

		it('transitions a probing breaker on failure and on subsequent success', async () => {
			vi.useFakeTimers();
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10 });
			const r = createConnectionRegistry(client, {
				identify: (ws) => ws.getUserData()?.userId,
				heartbeat: 60000,
				ttlSeconds: 90,
				breaker
			});
			try {
				const ws = wsWithSession({ userId: 'u-1' }, 's-1');
				await r.hooks.open(ws, { platform });

				breaker.failure(new Error('offline'));
				await vi.advanceTimersByTimeAsync(10);
				expect(breaker.state).toBe('probing');

				const evalSpy = vi.spyOn(client.redis, 'eval').mockRejectedValueOnce(new Error('still down'));
				await expect(r.purgeUser(null, 'u-1')).rejects.toMatchObject({
					code: 'ERASURE_INCOMPLETE',
					erasureIncomplete: true,
					removed: 0
				});
				expect(breaker.state).toBe('broken');
				evalSpy.mockRestore();

				await vi.advanceTimersByTimeAsync(10);
				expect(breaker.state).toBe('probing');
				expect(await r.purgeUser(null, 'u-1')).toBe(1);
				expect(breaker.state).toBe('healthy');
			} finally {
				await r.destroy();
				breaker.destroy();
			}
		});
	});
});
