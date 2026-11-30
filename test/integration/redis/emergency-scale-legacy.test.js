/**
 * Integration tests for the emergency factor's earlier key on a real Redis:
 * the script that retires a factor there checks the key's type and removes it
 * in one call, so a bucket hash at the same key is left alone. The unit tier
 * runs a JavaScript model of that script and cannot prove its body. Runs in
 * both backend tiers (standalone and cluster-mirror).
 */
import { describe, it, expect, beforeAll, beforeEach, afterAll } from 'vitest';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { createRateLimit, createRateLimitEmergency } from '../../../src/redis/ratelimit.js';

describe('emergency factor and the earlier key (integration)', () => {
	let client;
	let legacy;

	beforeAll(() => {
		client = createBackendClient({ keyPrefix: 'inttest-emergency-legacy:' });
		legacy = client.key('v1:ratelimit:emergency');
	});
	beforeEach(async () => {
		await resetBackendKeys(client);
	});
	afterAll(async () => {
		await client.quit().catch(() => {});
	});

	it.each([
		['a limiter', (c) => createRateLimit(c, { points: 10, interval: 60000 }).emergency],
		['the standalone surface', (c) => createRateLimitEmergency(c)]
	])('%s leaves a bucket at the earlier key alone on set and on clear', async (_name, build) => {
		const emergency = build(client);
		await client.redis.hset(legacy, 'points', '3', 'resetAt', '99', 'bannedUntil', '0');
		await emergency.set(0.5);
		expect(await client.redis.type(legacy)).toBe('hash');
		expect(await client.redis.hgetall(legacy)).toEqual({ points: '3', resetAt: '99', bannedUntil: '0' });
		expect(await emergency.get()).toBe(0.5);
		await emergency.clear();
		expect(await client.redis.hgetall(legacy)).toEqual({ points: '3', resetAt: '99', bannedUntil: '0' });
		// A bucket there is not a factor: GET answers WRONGTYPE, read as none.
		expect(await emergency.get()).toBe(1);
	});

	it('retires a factor at the earlier key on set and on clear', async () => {
		const emergency = createRateLimitEmergency(client);
		await client.redis.set(legacy, '0.2');
		expect(await emergency.get()).toBe(0.2);
		await emergency.set(0.5);
		expect(await client.redis.exists(legacy)).toBe(0);
		await client.redis.set(legacy, '0.2');
		await emergency.clear();
		expect(await client.redis.exists(legacy)).toBe(0);
		expect(await emergency.get()).toBe(1);
	});

	it('sets and clears with nothing at the earlier key', async () => {
		const emergency = createRateLimitEmergency(client);
		await emergency.set(0.25);
		expect(await emergency.get()).toBe(0.25);
		await emergency.clear();
		expect(await emergency.get()).toBe(1);
		expect(await client.redis.exists(legacy)).toBe(0);
	});
});
