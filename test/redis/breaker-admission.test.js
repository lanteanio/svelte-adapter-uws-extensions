import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { createLeader } from '../../src/redis/leader.js';
import { createDistributedLock } from '../../src/redis/lock.js';
import { createClusterClock } from '../../src/redis/clock.js';
import { createClockSkewSampler } from '../../src/redis/clock-skew.js';
import { createPublishRateAggregator } from '../../src/redis/publish-rate.js';
import { createDistributedSession } from '../../src/redis/session.js';

describe.each(['broken', 'probing'])('shared Redis breaker while %s', (state) => {
	let client, breaker, calls, release;

	beforeEach(() => {
		vi.useFakeTimers();
		client = mockRedisClient('gated:');
		breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 100 });
		breaker.failure(new Error('offline'));
		if (state === 'probing') {
			vi.advanceTimersByTime(100);
			release = breaker.guard();
		}
		calls = ['get', 'set', 'time', 'publish', 'exists', 'pexpire', 'pttl', 'hkeys', 'info', 'multi', 'unlink']
			.map(name => vi.spyOn(client.redis, name));
		vi.spyOn(breaker, 'success');
		vi.spyOn(breaker, 'failure');
	});

	afterEach(() => {
		try {
			expect(breaker.state).toBe(state);
			expect(breaker.success).not.toHaveBeenCalled();
			expect(breaker.failure).not.toHaveBeenCalled();
			for (const command of calls) expect(command).not.toHaveBeenCalled();
		} finally {
			release?.();
			breaker.destroy();
			vi.restoreAllMocks();
			vi.useRealTimers();
		}
	});

	it('declines leadership and skips the leader lookup', async () => {
		const leader = createLeader(client, { breaker, onError() {} });
		try {
			expect(await leader.currentLeader()).toBeNull();
			expect(leader.isLeader()).toBe(false);
		} finally { await leader.stop(); }
	});

	it('refuses lock acquisition', async () => {
		const lock = createDistributedLock(client, { breaker, fence: true });
		await expect(lock.withLock('item', vi.fn())).rejects.toMatchObject({ code: 'CIRCUIT_BROKEN' });
	});

	it.each([['cluster clock', createClusterClock], ['clock skew', createClockSkewSampler]])('skips TIME for %s', async (_, factory) => {
		const clock = factory(client, { breaker, immediate: false, onError() {} });
		try { expect(await clock.sample()).toBeNull(); }
		finally { await clock.stop(); }
	});

	it('skips rate broadcasts', async () => {
		const rates = createPublishRateAggregator(client, { breaker });
		await rates.activate(mockPlatform());
		try { await rates._broadcastNow(); }
		finally { await rates.deactivate(); }
	});

	it('gates sessions including coverage, indexes and lifecycle writes', async () => {
		const options = [
			{},
			{ forgetUserId: data => data.id },
			{ forgetIdentity: data => ({ tenantId: 't', userId: data.id }) }
		];
		for (const opts of options) {
			const store = createDistributedSession(client, { breaker, ...opts });
			for (const call of [
				() => store.get('token'), () => store.touch('token'), () => store.delete('token'),
				() => store.set('token', { id: 'alice' }), () => store.create({ id: 'alice' }),
				() => store.clear()
			]) await expect(call()).rejects.toThrow();
			if (opts.forgetIdentity || opts.forgetUserId) {
				await expect(store.purgeUser('t', 'alice')).rejects.toMatchObject({ removed: 0 });
			}
		}
	});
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

it('rolls back a qualified write when its confirmation is refused without stealing the probe', async () => {
	const client = mockRedisClient('gated:');
	const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10 });
	const store = createDistributedSession(client, { breaker, forgetIdentity: data => ({ tenantId: 't', userId: data.id }) });
	// Index transaction, record transaction, then confirmation.
	const guard = breaker.guard.bind(breaker);
	const denied = new Error('probe held');
	vi.spyOn(breaker, 'guard').mockImplementationOnce(guard).mockImplementationOnce(guard).mockImplementationOnce(() => { throw denied; });
	const failure = vi.spyOn(breaker, 'failure');
	try {
		await expect(store.set('token', { id: 'alice' })).rejects.toMatchObject({ erasureIndexIncomplete: true, cause: denied });
		expect(await client.redis.get(client.key('sess:token'))).toBeNull();
		expect(failure).not.toHaveBeenCalled();
	} finally {
		breaker.destroy();
		vi.restoreAllMocks();
	}
});
