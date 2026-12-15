import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';
import { createConnectionRegistry } from '../../src/redis/registry.js';
import { createGroup } from '../../src/redis/groups.js';
import { createLeader } from '../../src/redis/leader.js';
import { createDistributedLock } from '../../src/redis/lock.js';
import { createClusterClock } from '../../src/redis/clock.js';
import { createClockSkewSampler } from '../../src/redis/clock-skew.js';
import { createPublishRateAggregator } from '../../src/redis/publish-rate.js';
import { createDistributedSession } from '../../src/redis/session.js';

describe.each(['healthy', 'broken', 'probing'])('shared Redis breaker while %s', (state) => {
	let client, breaker, release;

	beforeEach(() => {
		vi.useFakeTimers();
		client = mockRedisClient('gated:');
		breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 100 });
		if (state !== 'healthy') breaker.failure(new Error('offline'));
		if (state === 'probing') {
			vi.advanceTimersByTime(100);
			release = breaker.guard();
		}
		vi.spyOn(breaker, 'success');
		vi.spyOn(breaker, 'failure');
	});

	afterEach(() => {
		try {
			expect(breaker.state).toBe(state);
			expect(breaker.failure).not.toHaveBeenCalled();
			if (state === 'healthy') expect(breaker.success).toHaveBeenCalled();
			else {
				expect(breaker.success).not.toHaveBeenCalled();
				expect(() => breaker.guard()).toThrow(expect.objectContaining({ code: 'CIRCUIT_BROKEN' }));
			}
		} finally {
			release?.();
			breaker.destroy();
			vi.restoreAllMocks();
			vi.useRealTimers();
		}
	});

	it('elects a leader and returns its identity', async () => {
		const leader = createLeader(client, { breaker, onError() {} });
		try {
			await vi.advanceTimersByTimeAsync(0);
			expect(leader.isLeader()).toBe(true);
			expect(await leader.currentLeader()).toBe(leader.instanceId);
		} finally { await leader.stop(); }
	});

	it('acquires and releases a fenced lock', async () => {
		const lock = createDistributedLock(client, { breaker, fence: true });
		await expect(lock.withLock('item', (_, fence) => fence)).resolves.toBe(1);
		await expect(lock.withLock('item', (_, fence) => fence)).resolves.toBe(2);
	});

	if (state !== 'healthy') it('refuses a group join before opening its subscriber', async () => {
		const calls = ['get', 'set', 'time', 'publish', 'exists', 'pexpire', 'pttl', 'hkeys', 'info', 'multi', 'unlink']
			.map(name => vi.spyOn(client.redis, name));
		const group = createGroup(client, 'room', { breaker });
		const duplicate = vi.spyOn(client, 'duplicate');
		try {
			await expect(group.join(mockWs({}), mockPlatform())).rejects.toMatchObject({ code: 'CIRCUIT_BROKEN' });
			expect(duplicate).not.toHaveBeenCalled();
			for (const command of calls) expect(command).not.toHaveBeenCalled();
		} finally { await group.destroy(); }
	});

	it.each([['cluster clock', createClusterClock], ['clock skew', createClockSkewSampler]])('samples TIME for %s', async (_, factory) => {
		const clock = factory(client, { breaker, immediate: false, onError() {} });
		const time = vi.spyOn(client.redis, 'time');
		try {
			expect(Number.isFinite(await clock.sample())).toBe(true);
			expect(time).toHaveBeenCalled();
		}
		finally { await clock.stop(); }
	});

	it('broadcasts the current rate slice', async () => {
		const rates = createPublishRateAggregator(client, { breaker });
		await rates.activate(mockPlatform());
		const publish = vi.spyOn(client.redis, 'publish');
		try {
			await rates._broadcastNow();
			expect(publish).toHaveBeenCalledOnce();
			expect(JSON.parse(publish.mock.calls[0][1])).toHaveProperty('slice');
		}
		finally { await rates.deactivate(); }
	});

	it('loads and updates plain and indexed sessions', async () => {
		const options = [
			{},
			{ forgetUserId: data => data.id },
			{ forgetIdentity: data => ({ tenantId: 't', userId: data.id }) }
		];
		for (const opts of options) {
			const store = createDistributedSession(client, { breaker, ...opts });
			const token = await store.create({ id: 'alice' });
			await store.set(token, { id: 'alice', count: 1 });
			expect(await store.touch(token)).toBe(true);
			expect(await store.get(token)).toEqual({ id: 'alice', count: 1 });
		}
	});
});

describe.each(['broken', 'probing'])('existing work while the breaker is %s', (state) => {
	let breaker, client;

	beforeEach(() => {
		vi.useFakeTimers();
		// The production clock reads node:perf_hooks independently of
		// Vitest's timers. Run lease deadlines on the same simulated clock.
		setRuntimeEnv({ clock: { monotonic: () => Date.now() } });
		client = mockRedisClient('owned:');
		breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: state === 'probing' ? 100 : 30_000, probeTimeout: 30_000 });
	});

	function trip() {
		breaker.failure(new Error('another store failed'));
		if (state === 'probing') {
			vi.advanceTimersByTime(100);
			breaker.guard();
		}
		for (const op of ['guard', 'success', 'failure']) vi.spyOn(breaker, op);
	}

	afterEach(() => {
		try {
			expect(breaker.state).toBe(state);
			for (const op of ['guard', 'success', 'failure']) expect(breaker[op]).not.toHaveBeenCalled();
		} finally {
			breaker.destroy();
			resetRuntimeEnv();
			vi.restoreAllMocks();
			vi.useRealTimers();
		}
	});

	it('keeps renewing owned leases and releases them without a verdict', async () => {
		const leader = createLeader(client, { breaker, leaseMs: 900, renewMs: 250 });
		const lock = createDistributedLock(client, { breaker, defaultTtlMs: 900, heartbeatMs: 250 });
		try {
			await vi.advanceTimersByTimeAsync(0);
			expect(leader.isLeader()).toBe(true);
			await lock.withLock('item', async signal => {
				trip();
				await vi.advanceTimersByTimeAsync(2_000);
				expect(leader.isLeader()).toBe(true);
				expect(signal.aborted).toBe(false);
				const rival = createDistributedLock(client, { maxWaitMs: 0 });
				await expect(rival.withLock('item', vi.fn())).rejects.toMatchObject({ name: 'LockAcquireTimeoutError' });
			});
			expect(await client.redis.get(client.key('lock:item'))).toBeNull();
		} finally { await leader.stop(); }
	});

	it.each([
		['plain', {}],
		['indexed', { forgetUserId: data => data.id }],
		['tenant', { forgetIdentity: data => ({ tenantId: 't', userId: data.id }) }]
	])('persists %s changes at disconnect but never recreates a deleted session', async (_, opts) => {
		const store = createDistributedSession(client, { breaker, identify: ctx => ctx.token, ...opts });
		const hooks = store.withHooks();
		async function connect(id) {
			const token = await store.create({ id, count: 0 });
			const data = await hooks.upgrade({ token });
			const ws = { getUserData: () => data };
			store.of(ws).count++;
			return { token, ws };
		}
		const live = await connect('alice');
		const gone = await connect('bob');
		await store.delete(gone.token);
		trip();
		for (const { ws } of [live, gone]) await hooks.close(ws, {});
		const reader = createDistributedSession(client, { ...opts, refreshOnGet: false });
		expect(await reader.get(live.token)).toMatchObject({ d: { count: 1 } });
		expect(await reader.get(gone.token)).toBeNull();
	});

	it('routes a user and an app session to their newest connection', async () => {
		const identity = { identify: ws => ws.getUserData().userId, sessionIdentify: ws => ws.getUserData().app };
		const owner = createConnectionRegistry(client, { ...identity, breaker });
		const previous = createConnectionRegistry(client, identity);
		const peer = createConnectionRegistry(client, identity);
		const platform = mockPlatform();
		const socket = id => mockWs({ userId: 'alice', app: 'app-session', sessionId: id });
		try {
			await peer.hooks.open(mockWs({}), { platform: mockPlatform() });
			await previous.hooks.open(socket('old'), { platform: mockPlatform() });
			trip();
			const newest = socket('new');
			await owner.hooks.open(newest, { platform });
			expect(await peer.lookup('alice')).toMatchObject({ instanceId: owner.instanceId, sessionId: 'new' });
			expect(await peer.lookupSession('app-session')).toMatchObject({ instanceId: owner.instanceId });
			await peer.request('alice', 'ping');
			await peer.requestSession('app-session', 'ping');
			expect(platform.requested.map(r => r.ws)).toEqual([newest, newest]);
		} finally { for (const r of [owner, previous, peer]) await r.destroy(); }
	});

	it('withdraws both registry bindings on close without a verdict', async () => {
		const registry = createConnectionRegistry(client, {
			identify: () => 'alice', sessionIdentify: () => 'app-session', breaker
		});
		const ws = mockWs({ sessionId: 'ws-session' });
		try {
			await registry.hooks.open(ws, { platform: mockPlatform() });
			expect(await registry.lookup('alice')).not.toBeNull();
			expect(await registry.lookupSession('app-session')).not.toBeNull();
			trip();
			await registry.hooks.close(ws, {});
			expect(await client.redis.exists(client.key('conns:alice'))).toBe(0);
			expect(await client.redis.exists(client.key('regsess:app-session'))).toBe(0);
		} finally { await registry.destroy(); }
	});

	it.each(['registry', 'group'])('ignores a late %s lookup verdict', async name => {
		const target = name === 'registry'
			? createConnectionRegistry(client, { identify: () => 'alice', breaker })
			: createGroup(client, 'room', { breaker });
		const reply = Promise.withResolvers();
		const read = vi.spyOn(client.redis, 'hgetall').mockReturnValueOnce(reply.promise);
		try {
			const pending = name === 'registry' ? target.lookup('alice') : target.getMeta();
			expect(read).toHaveBeenCalledOnce();
			trip();
			reply.resolve({});
			await pending;
		} finally { await target.destroy(); }
	});
});

describe.each(['broken', 'probing'])('logout while the breaker is %s', state => {
	it.each([
		['plain', {}],
		['indexed', { forgetUserId: data => data.id }],
		['tenant', { forgetIdentity: data => ({ tenantId: 't', userId: data.id }) }]
	])('revokes %s sessions by token, by user and all at once without settling another probe', async (_, opts) => {
		vi.useFakeTimers();
		const client = mockRedisClient('gated:');
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: state === 'probing' ? 10 : 30_000 });
		const store = createDistributedSession(client, { breaker, ...opts });
		const reader = createDistributedSession(client, { ...opts, refreshOnGet: false });
		try {
			await store.set('one', { id: 'alice' });
			await store.set('two', { id: 'alice' });
			await store.set('three', { id: 'bob' });
			breaker.failure(new Error('another store failed'));
			if (state === 'probing') {
				vi.advanceTimersByTime(10);
				breaker.guard();
			}
			expect(await store.delete('one')).toBe(true);
			expect(await reader.get('one')).toBeNull();
			expect(await reader.get('two')).toEqual({ id: 'alice' });
			if (opts.forgetIdentity || opts.forgetUserId) {
				expect(await store.purgeUser('t', 'alice')).toBe(1);
				expect(await reader.get('two')).toBeNull();
			}
			await store.clear();
			expect(await reader.get('two')).toBeNull();
			expect(await reader.get('three')).toBeNull();
			expect(breaker.state).toBe(state);
			expect(() => breaker.guard()).toThrow();
		} finally {
			breaker.destroy();
			vi.useRealTimers();
		}
	});
});

it('reports a failed logout to the breaker that admitted it', async () => {
	const client = mockRedisClient('gated:');
	const breaker = createCircuitBreaker({ failureThreshold: 1 });
	const store = createDistributedSession(client, { breaker });
	vi.spyOn(client.redis, 'unlink').mockRejectedValueOnce(new Error('offline'));
	try {
		await expect(store.delete('token')).rejects.toThrow('offline');
		expect(breaker.state).toBe('broken');
	} finally {
		breaker.destroy();
		vi.restoreAllMocks();
	}
});

it('shares a coverage renewal with a concurrent disconnect while the circuit is open', async () => {
	vi.useFakeTimers();
	setRuntimeEnv({ clock: { monotonic: () => Date.now() } });
	const client = mockRedisClient('gated:');
	const breaker = createCircuitBreaker({ failureThreshold: 1 });
	const store = createDistributedSession(client, { breaker, identify: ctx => ctx.token, ttl: 4000 });
	const hooks = store.withHooks();
	try {
		const token = await store.create({ count: 0 });
		const data = await hooks.upgrade({ token });
		const ws = { getUserData: () => data };
		store.of(ws).count++;
		await vi.advanceTimersByTimeAsync(1500);
		breaker.failure();
		await Promise.all([
			store.set('other', { count: 2 }),
			hooks.close(ws, {})
		]);
		expect(await store.get('other')).toEqual({ count: 2 });
		expect(JSON.parse(await client.redis.get(client.key('sess:' + token))).d.count).toBe(1);
		expect(breaker.state).toBe('broken');
	} finally {
		breaker.destroy();
		resetRuntimeEnv();
		vi.useRealTimers();
	}
});

it('keeps a late session operation from settling another caller\'s probe', async () => {
	vi.useFakeTimers();
	const client = mockRedisClient('gated:');
	const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10, probeTimeout: 20 });
	const store = createDistributedSession(client, { breaker });
	const reply = Promise.withResolvers();
	vi.spyOn(client.redis, 'pttl').mockReturnValueOnce(reply.promise);
	try {
		breaker.failure();
		await vi.advanceTimersByTimeAsync(10);
		const clear = store.clear();
		await vi.advanceTimersByTimeAsync(30);
		breaker.guard();
		reply.resolve(-2);
		await clear;
		expect(breaker.state).toBe('probing');
		expect(() => breaker.guard()).toThrow();
	} finally {
		breaker.destroy();
		vi.restoreAllMocks();
		vi.useRealTimers();
	}
});

it('releases an owned lock without closing a probe that started during its callback', async () => {
	vi.useFakeTimers();
	const client = mockRedisClient('gated:');
	const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10 });
	const lock = createDistributedLock(client, { breaker });
	try {
		await lock.withLock('item', async () => {
			breaker.failure(new Error('offline'));
			vi.advanceTimersByTime(10);
			breaker.guard();
		});
		expect(await client.redis.get(client.key('lock:item'))).toBeNull();
		expect(breaker.state).toBe('probing');
	} finally {
		breaker.destroy();
		vi.useRealTimers();
	}
});

it('rolls back a failed confirmation without settling a foreign probe', async () => {
	vi.useFakeTimers();
	const client = mockRedisClient('gated:');
	const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10 });
	const store = createDistributedSession(client, { breaker, forgetIdentity: data => ({ tenantId: 't', userId: data.id }) });
	// Index transaction, record transaction, then confirmation.
	breaker.failure();
	vi.advanceTimersByTime(10);
	breaker.guard();
	const multi = client.redis.multi.bind(client.redis);
	const denied = new Error('transaction failed');
	vi.spyOn(client.redis, 'multi').mockImplementationOnce(multi).mockImplementationOnce(multi).mockImplementationOnce(() => { throw denied; });
	const failure = vi.spyOn(breaker, 'failure');
	try {
		await expect(store.set('token', { id: 'alice' })).rejects.toMatchObject({ erasureIndexIncomplete: true, cause: denied });
		expect(await client.redis.get(client.key('sess:token'))).toBeNull();
		expect(failure).not.toHaveBeenCalled();
		expect(breaker.state).toBe('probing');
		expect(() => breaker.guard()).toThrow();
	} finally {
		breaker.destroy();
		vi.restoreAllMocks();
		vi.useRealTimers();
	}
});
