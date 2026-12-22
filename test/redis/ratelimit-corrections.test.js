import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createRateLimit, createCompositeRateLimit } from '../../src/redis/ratelimit.js';
import { createFloorBuckets } from '../../src/redis/_ratelimit-floor.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';
import { mockRedisClient } from '../helpers/mock-redis.js';

const ws = (key, tenant) => ({ getUserData: () => ({ key, tenant }) });
const keyBy = socket => socket.getUserData().key;
const tenant = socket => socket.getUserData().tenant;
const control = { points: 20000, interval: 120000, keyBy: () => 'control' };
afterEach(() => { resetRuntimeEnv(); vi.restoreAllMocks(); });

it.each(['principal', 'tenant', 'composite'])('names the admin operation when %s tenant validation fails', async mode => {
	const breaker = { guard: vi.fn() };
	const client = mockRedisClient();
	const dimension = { points: 2, interval: 60000, keyBy };
	const limiter = mode === 'composite'
		? createCompositeRateLimit(client, { breaker, dimensions: { account: dimension, control } })
		: createRateLimit(client, { breaker, ...dimension, budget: mode });
	const keyArgs = mode === 'composite' ? ['account', 'alice'] : ['alice'];
	const operations = {
		reset: [...keyArgs, 42],
		ban: [...keyArgs, 1000, 42],
		unban: [...keyArgs, 42],
		clear: [42]
	};
	for (const [operation, args] of Object.entries(operations)) {
		await expect(limiter[operation](...args)).rejects.toMatchObject({
			name: 'TypeError',
			message: expect.stringContaining(`the tenant id passed to ${operation} must be a string`)
		});
	}
	await expect(limiter.clear('')).rejects.toMatchObject({
		name: 'TypeError',
		message: expect.stringContaining('clear needs a non-empty tenant id, or none to clear everything')
	});
	expect(breaker.guard).not.toHaveBeenCalled();
});

it('validates tenant-budget requests and erasure before the breaker', async () => {
	const breaker = { guard: vi.fn(), failure: vi.fn(), success: vi.fn() };
	const limiter = createRateLimit(mockRedisClient(), { points: 2, interval: 60000, budget: 'tenant', tenant, breaker });
	await expect(limiter.consume(ws('alice', 42))).rejects.toBeInstanceOf(TypeError);
	await expect(limiter.peek(ws('alice'))).rejects.toThrow("budget 'tenant' needs a tenant id for every connection, and this one has none");
	await expect(limiter.reset(null, 42)).rejects.toBeInstanceOf(TypeError);
	await expect(limiter.ban(null, 1000, 42)).rejects.toThrow('the tenant id passed to ban must be a string');
	await expect(limiter.unban(null)).rejects.toThrow('Pass the tenant id to name the bucket to act on');
	await expect(limiter.purgeUser(42, '')).rejects.toBeInstanceOf(TypeError);
	await expect(limiter.purgeUser('bad\0scope', 'alice')).rejects.toThrow('NUL byte');
	await expect(limiter.purgeUser('scope', 'alice')).resolves.toBe(0);
	expect(breaker.guard).not.toHaveBeenCalled();
});

it('tracks the first expiring ban through unordered deadlines and re-bans', () => {
	const buckets = createFloorBuckets(3);
	for (const [key, bannedUntil] of [['first', 3000], ['second', 1000], ['third', 2000]]) {
		buckets.touch(key, { bannedUntil: 0 }, 0);
		buckets.protect(key, { bannedUntil });
	}
	expect(buckets.retryMs(100)).toBe(900);
	buckets.protect('second', { bannedUntil: 4000 });
	expect(buckets.retryMs(100)).toBe(1900);
	expect(buckets.retryMs(2000)).toBe(0);
	buckets.touch('new', { bannedUntil: 0 }, 2000);
	expect(buckets.get('third')).toBeUndefined();
	expect(buckets.get('first')).toEqual({ bannedUntil: 3000 });
	expect(buckets.get('second')).toEqual({ bannedUntil: 4000 });
});

it.each(['window', 'sliding', 'gcra', 'composite'])('preserves active %s floor bans under churn', async (refill) => {
	setRuntimeEnv({ clock: { monotonic: () => 1000, wallEpoch: () => 1_800_000_000_000 } });
	vi.spyOn(console, 'warn').mockImplementation(() => {});
	const breaker = { guard() { throw new Error('test store unavailable'); } };
	const client = mockRedisClient();
	const dimension = { points: 1, interval: 120000, blockDuration: 60000, keyBy };
	const options = { breaker, localFloorOnStorageFailure: true };
	const limiter = refill === 'composite'
		? createCompositeRateLimit(client, { ...options, dimensions: { account: dimension, control } })
		: createRateLimit(client, { ...options, ...dimension, refill });
	const retained = ws('retained');
	await expect(limiter.consume(retained)).resolves.toMatchObject({ allowed: true });
	await expect(limiter.consume(retained)).resolves.toMatchObject({ allowed: false, resetMs: 60000 });
	for (let i = 0; i <= 10000; i++) await limiter.consume(ws(String(i)));
	await expect(limiter.peek(retained)).resolves.toMatchObject({ allowed: false, resetMs: 60000 });
});

it('refuses composite ban timestamp overflow only after reading the Redis clock', async () => {
	const start = 1_800_000_000_000;
	let time = start;
	setRuntimeEnv({ clock: { wallEpoch: () => time } });
	const client = mockRedisClient();
	const breaker = createCircuitBreaker({ failureThreshold: 1 });
	const limiter = createCompositeRateLimit(client, { breaker, dimensions: { account: { points: 2, interval: 60000, keyBy }, control } });
	const evaluate = client.redis.eval.bind(client.redis);
	vi.spyOn(client.redis, 'eval').mockImplementationOnce((...args) => { time += 1000; return evaluate(...args); });
	const duration = Number.MAX_SAFE_INTEGER - start - 500;
	await expect(limiter.ban('account', 'alice', duration)).rejects.toBeInstanceOf(RangeError);
	expect(client._hashes.size).toBe(0);
	await expect(limiter.consume(ws('alice'))).resolves.toMatchObject({ allowed: true });

	breaker.failure(new Error('store unavailable'));
	await expect(limiter.ban('account', 'alice', duration)).rejects.toMatchObject({ name: 'CircuitBrokenError' });
});

describe.each(['window', 'sliding', 'gcra', 'composite'])('%s allowance after a manual ban', refill => {
	const interval = 60000;
	const start = 1_800_000_000_000;
	let time, client, limiter, name;

	beforeEach(() => {
		time = start;
		setRuntimeEnv({ clock: { wallEpoch: () => time } });
		client = mockRedisClient();
		const composite = refill === 'composite';
		limiter = composite
			? createCompositeRateLimit(client, { dimensions: { account: { points: 5, interval, keyBy }, control } })
			: createRateLimit(client, { points: 5, interval, refill, keyBy });
		name = key => composite ? ['account', key] : [key];
	});

	const left = verdict => ({ ...verdict, remaining: verdict.remaining.account ?? verdict.remaining });

	it('gives an unseen key its full allowance once the ban ends or is lifted', async () => {
		await limiter.ban(...name('ended'), 379);
		await limiter.ban(...name('lifted'), 10000);
		await limiter.unban(...name('lifted'));
		const fresh = await limiter.peek(ws('never banned'));
		expect(left(fresh)).toMatchObject({ allowed: true, remaining: 4 });
		await expect(limiter.peek(ws('lifted'))).resolves.toEqual(fresh);

		time = start + 378;
		expect(left(await limiter.consume(ws('ended')))).toMatchObject({ allowed: false, remaining: 0, resetMs: 1 });
		time = start + 379;
		const expected = await limiter.peek(ws('never banned'));
		await expect(limiter.peek(ws('ended'))).resolves.toEqual(expected);
		await expect(limiter.consume(ws('ended'), 5)).resolves.toMatchObject({ allowed: true });
		await expect(limiter.consume(ws('ended'))).resolves.toMatchObject({ allowed: false });
	});

	it('keeps what a known key had spent and when it comes back', async () => {
		for (const [key, cost] of [['partial', 2], ['partial, not banned', 2], ['empty', 5], ['empty, not banned', 5]]) {
			await limiter.consume(ws(key), cost);
		}
		await limiter.ban(...name('partial'), 379);
		await limiter.ban(...name('empty'), 379);
		time = start + 378;
		await expect(limiter.peek(ws('partial'))).resolves.toMatchObject({ allowed: false, resetMs: 1 });
		for (const at of [379, 1000, interval - 1, interval, 2 * interval]) {
			time = start + at;
			for (const key of ['partial', 'empty']) {
				await expect(limiter.peek(ws(key)), `${key} after ${at} ms`).resolves
					.toEqual(await limiter.peek(ws(key + ', not banned')));
			}
		}
	});

	it('does not depend on whether Redis still holds the finished window', async () => {
		await limiter.consume(ws('kept'), 5);
		time = start + 2 * interval;
		await limiter.ban(...name('kept'), 379);
		await limiter.ban(...name('gone'), 379);
		time += 379;
		const kept = await limiter.peek(ws('kept'));
		expect(left(kept)).toMatchObject({ allowed: true, remaining: 4 });
		await expect(limiter.peek(ws('gone'))).resolves.toEqual(kept);
	});

	it('keeps the bucket of an unseen key only for the ban', async () => {
		await limiter.ban(...name('alice'), 379);
		const [bucket] = client._hashes.keys();
		expect(await client.redis.pttl(bucket)).toBe(60379);
		await limiter.ban(...name('alice'), 5000);
		expect(await client.redis.pttl(bucket)).toBe(65000);
		await limiter.ban(...name('alice'), 1000);
		expect(await client.redis.pttl(bucket)).toBe(65000);

		// Older releases left a hash without an expiry when they unbanned a missing key.
		await client.redis.del(bucket);
		await client.redis.hset(bucket, 'bannedUntil', 0);
		await limiter.ban(...name('alice'), 1000);
		expect(await client.redis.pttl(bucket)).toBe(61000);
	});

	it('gives no expiry to a known bucket that has none', async () => {
		await limiter.consume(ws('bob'));
		const bucket = [...client._hashes.keys()].find(key => key.includes('bob'));
		await client.redis.persist(bucket);
		await limiter.ban(...name('bob'), 1000);
		expect(await client.redis.pttl(bucket)).toBe(-1);
	});
});
