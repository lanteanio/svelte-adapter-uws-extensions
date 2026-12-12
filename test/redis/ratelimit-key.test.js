import { afterEach, describe, expect, it, vi } from 'vitest';
import { WS_ATTRIBUTION } from 'svelte-adapter-uws/testing';
import { createRateLimit } from 'svelte-adapter-uws-extensions/redis/ratelimit';
import { createMetrics } from '../../src/prometheus/index.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { mockRedisClient } from '../helpers/mock-redis.js';

const limits = { points: 3, interval: 60000 };
const socket = { getUserData: () => ({ ip: '192.0.2.1', [WS_ATTRIBUTION]: { tenantId: 'north' } }) };

afterEach(() => vi.restoreAllMocks());

describe('explicit rate limit keys', () => {
	it.each(['consumeKey', 'peekKey'])('rejects invalid %s arguments before storage or fallback', async method => {
		const client = mockRedisClient();
		const command = vi.spyOn(client.redis, 'eval');
		const read = vi.spyOn(client.redis, 'get');
		const limiter = createRateLimit(client, { ...limits, localFloorOnStorageFailure: true });
		for (const key of ['', null, undefined, 0, 42, true, Symbol(), { toString() { throw new Error('coerced'); } }]) {
			await expect(limiter[method](key)).rejects.toThrow('non-empty string key');
		}
		for (const cost of [0, -1, 0.1, null, NaN, Infinity, 'north']) {
			await expect(limiter[method]('user', cost)).rejects.toThrow('cost must be a positive integer');
		}
		await expect(limiter[method]('user', 1, 42)).rejects.toThrow('tenant id passed to ' + method);
		await expect(limiter[method]('user', 1, 'bad\0tenant')).rejects.toThrow('NUL');
		expect(command).not.toHaveBeenCalled();
		expect(read).not.toHaveBeenCalled();
	});

	it.each(['window', 'sliding', 'gcra'])('shares the attributed socket bucket for %s refill', async refill => {
		const limiter = createRateLimit(mockRedisClient(), { ...limits, refill });
		expect((await limiter.peekKey('192.0.2.1', 3, 'north')).allowed).toBe(true);
		expect((await limiter.consume(socket, 2)).allowed).toBe(true);
		expect((await limiter.peekKey('192.0.2.1', 2, 'north')).allowed).toBe(false);
		expect((await limiter.consumeKey('192.0.2.1', 1, 'north')).allowed).toBe(true);
		expect((await limiter.peek(socket)).allowed).toBe(false);
		expect((await limiter.consumeKey('192.0.2.1', 3, 'south')).allowed).toBe(true);
		expect((await limiter.consumeKey('192.0.2.1', 3, null)).allowed).toBe(true);
	});

	it('bypasses socket resolvers and records only spending decisions', async () => {
		const resolver = vi.fn(() => { throw new Error('no socket'); });
		const metrics = createMetrics();
		const limiter = createRateLimit(mockRedisClient(), { ...limits, metrics, keyBy: resolver, tenant: resolver });
		await limiter.peekKey('key', 1, 'north');
		await limiter.consumeKey('key', 3, 'north');
		await limiter.peekKey('key', 1, 'north');
		await limiter.consumeKey('key', 1, 'north');
		expect(resolver).not.toHaveBeenCalled();
		expect(metrics.serialize()).toContain('ratelimit_allowed_total{tenant_id="all"} 1');
		expect(metrics.serialize()).toContain('ratelimit_denied_total{tenant_id="all"} 1');
		expect(metrics.serialize()).not.toContain('north');
	});

	it('does not infer a proxy configuration problem from an explicit key', async () => {
		const warnings = vi.spyOn(console, 'warn').mockImplementation(() => {});
		const limiter = createRateLimit(mockRedisClient(), limits);
		expect((await limiter.consumeKey('127.0.0.1', 4)).allowed).toBe(false);
		expect(warnings).not.toHaveBeenCalled();
	});

	it('requires the tenant and ignores the key for an aggregate budget', async () => {
		const limiter = createRateLimit(mockRedisClient(), { ...limits, budget: 'tenant' });
		const ignored = { toString() { throw new Error('coerced'); } };
		await expect(limiter.consumeKey('key')).rejects.toThrow('Pass the tenant id');
		await expect(limiter.peekKey('key', 1, '')).rejects.toThrow('Pass the tenant id');
		expect((await limiter.consumeKey(ignored, 2, 'north')).allowed).toBe(true);
		expect((await limiter.peekKey(null, 2, 'north')).allowed).toBe(false);
		expect((await limiter.consume(socket)).allowed).toBe(true);
		expect((await limiter.consumeKey('', 1, 'north')).allowed).toBe(false);
		expect((await limiter.peekKey('', 3, 'south')).allowed).toBe(true);
	});

	it('rejects storage and breaker failures without an opted-in floor', async () => {
		const client = mockRedisClient();
		const failure = vi.spyOn(client.redis, 'eval').mockRejectedValue(new Error('offline'));
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
		const limiter = createRateLimit(client, { ...limits, breaker });
		await expect(limiter.consumeKey('key')).rejects.toThrow('offline');
		await expect(limiter.consumeKey('key')).rejects.toMatchObject({ code: 'CIRCUIT_BROKEN' });
		await expect(limiter.peekKey('key')).rejects.toMatchObject({ code: 'CIRCUIT_BROKEN' });
		expect(failure).toHaveBeenCalledTimes(1);
	});

	it('shares the local floor with socket checks while the breaker is open', async () => {
		const client = mockRedisClient();
		const failure = vi.spyOn(client.redis, 'eval').mockRejectedValue(new Error('offline'));
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
		const limiter = createRateLimit(client, { ...limits, breaker, localFloorOnStorageFailure: { points: 2 } });
		const key = '192.0.2.1';
		expect((await limiter.peekKey(key, 2, 'north')).allowed).toBe(true);
		expect((await limiter.consume(socket)).allowed).toBe(true);
		const calls = await Promise.all(Array.from({ length: 10 }, () => limiter.consumeKey(key, 1, 'north')));
		expect(calls.filter(v => v.allowed)).toHaveLength(1);
		expect((await limiter.peekKey(key, 1, 'north')).allowed).toBe(false);
		expect((await limiter.consumeKey(key, 2, 'south')).allowed).toBe(true);
		expect(failure).toHaveBeenCalledTimes(1);
	});
});
