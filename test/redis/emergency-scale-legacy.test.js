// The emergency factor's earlier key, `v1:ratelimit:emergency`, sat inside the
// bucket keyspace of the versions that wrote it. So that key can hold a factor
// (a string) or one of their buckets named `emergency` (a hash), and an
// instance of such a version may still be writing either during a rolling
// upgrade. set() and clear() retire a factor there and leave a bucket alone.

import { describe, it, expect, beforeEach } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createRateLimit, createRateLimitEmergency } from '../../src/redis/ratelimit.js';

describe('emergency factor and the earlier key', () => {
	let client;
	let legacy;

	beforeEach(() => {
		client = mockRedisClient('app:');
		legacy = client.key('v1:ratelimit:emergency');
	});

	it.each([
		['a limiter', (c) => createRateLimit(c, { points: 10, interval: 60000 }).emergency],
		['the standalone surface', (c) => createRateLimitEmergency(c)]
	])('%s leaves a bucket at the earlier key alone on set and on clear', async (_name, build) => {
		const emergency = build(client);
		await client.redis.hset(legacy, 'points', '3', 'resetAt', '99', 'bannedUntil', '0');
		await emergency.set(0.5);
		expect(await client.redis.hgetall(legacy)).toEqual({ points: '3', resetAt: '99', bannedUntil: '0' });
		expect(await emergency.get()).toBe(0.5);
		await emergency.clear();
		expect(await client.redis.hgetall(legacy)).toEqual({ points: '3', resetAt: '99', bannedUntil: '0' });
		// A bucket there is not a factor.
		expect(await emergency.get()).toBe(1);
	});

	it('retires a factor at the earlier key on set and on clear', async () => {
		const emergency = createRateLimitEmergency(client);
		await client.redis.set(legacy, '0.2');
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
