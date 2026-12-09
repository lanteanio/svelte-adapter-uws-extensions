import { afterEach, expect, it, vi } from 'vitest';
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
