// The rate limiters accept a fractional interval or blockDuration, as the
// adapter's in-memory limiter does. Redis refuses a fractional PEXPIRE, so
// every expiry the limiter scripts set must be rounded up; one that is not
// fails every consume or ban that reaches it.
import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createRateLimit, createCompositeRateLimit } from '../../src/redis/ratelimit.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';

const read = (path) => readFileSync(fileURLToPath(new URL(path, import.meta.url)), 'utf8');
const sources = {
	'token-bucket-script.js': read('../../src/redis/token-bucket-script.js'),
	'composite-ratelimit.js': read('../../src/redis/composite-ratelimit.js')
};

function mockWs(userData = {}) {
	return { getUserData: () => userData };
}

describe('rate-limit expiries are whole milliseconds', () => {
	it.each(Object.entries(sources))('%s rounds every PEXPIRE argument up', (_name, source) => {
		const calls = source.split('\n').filter((line) => /pexpire/i.test(line) && !/^\s*(\/\/|--|\*)/.test(line));
		expect(calls.length).toBeGreaterThan(0);
		for (const line of calls) {
			expect(line).toMatch(/redis\.call\('pexpire', [^,]+, math\.ceil\(|redis\.pexpire\([^,]+, Math\.ceil\(/);
		}
	});

	it('passes the checked, rounded ban lifetime to PEXPIRE', () => {
		const source = read('../../src/redis/_ratelimit-key.js');
		expect(source).toContain('local ttl = math.ceil(duration + 60000)');
		expect(source).toContain("redis.call('pexpire', key, ttl)");
	});
});

describe('auto-ban preserves window and existing key TTL', () => {
	const DAY_MS = 86_400_000;
	const BAN_MS = 60_000;
	let client;
	let wallMs;

	beforeEach(() => {
		client = mockRedisClient('ttl-test:');
		wallMs = DAY_MS * 10;
		setRuntimeEnv({ clock: { now: () => wallMs, monotonic: () => wallMs, wallEpoch: () => wallMs } });
	});

	afterEach(() => {
		resetRuntimeEnv();
	});

	function createLimiter(mode) {
		if (mode === 'composite') {
			return createCompositeRateLimit(client, {
				dimensions: {
					account: { points: 1, interval: DAY_MS, blockDuration: BAN_MS, keyBy: (ws) => ws.getUserData().user },
					wide: { points: 1000, interval: DAY_MS, keyBy: () => 'shared' }
				}
			});
		}
		return createRateLimit(client, {
			points: 1,
			interval: DAY_MS,
			blockDuration: BAN_MS,
			refill: mode,
			keyBy: (ws) => ws.getUserData().user
		});
	}

	function bucketKeyFor(mode) {
		const keys = [...client._hashes.keys()];
		return mode === 'composite' ? keys.find((k) => k.includes(':account')) : keys[0];
	}

	function minWindowTtl(mode) {
		return (mode === 'sliding' ? DAY_MS * 2 : DAY_MS) + 60_000;
	}

	it.each(['window', 'sliding', 'gcra', 'composite'])('%s does not truncate window TTL when blockDuration < interval', async (mode) => {
		const limiter = createLimiter(mode);
		const ws = mockWs({ user: 'alice' });

		expect((await limiter.consume(ws)).allowed).toBe(true);
		const key = bucketKeyFor(mode);
		expect(key).toBeTruthy();
		const ttlBefore = await client.redis.pttl(key);
		expect(ttlBefore).toBeGreaterThanOrEqual(minWindowTtl(mode));

		const denied = await limiter.consume(ws);
		expect(denied.allowed).toBe(false);
		expect(denied.resetMs).toBe(BAN_MS);

		const ttlAfter = await client.redis.pttl(key);
		expect(ttlAfter).toBeGreaterThanOrEqual(ttlBefore);
		expect(ttlAfter).toBeGreaterThanOrEqual(minWindowTtl(mode));

		// Advancing past blockDuration + 60s must not expire the 24h bucket.
		wallMs += BAN_MS + 60_001;
		expect(await client.redis.pttl(key)).toBeGreaterThan(0);
		expect((await limiter.consume(ws)).allowed).toBe(false);
	});

	it.each(['window', 'sliding', 'gcra', 'composite'])('%s never shrinks an existing longer TTL on auto-ban', async (mode) => {
		const limiter = createLimiter(mode);
		const ws = mockWs({ user: 'bob' });

		expect((await limiter.consume(ws)).allowed).toBe(true);
		const key = bucketKeyFor(mode);
		const longTtl = DAY_MS * 5;
		await client.redis.pexpire(key, longTtl);

		expect((await limiter.consume(ws)).allowed).toBe(false);
		expect(await client.redis.pttl(key)).toBe(longTtl);
	});

	it.each(['window', 'sliding', 'gcra', 'composite'])('%s preserves persistent keys (pttl = -1) on auto-ban', async (mode) => {
		const limiter = createLimiter(mode);
		const ws = mockWs({ user: 'carol' });

		expect((await limiter.consume(ws)).allowed).toBe(true);
		const key = bucketKeyFor(mode);
		await client.redis.persist(key);
		expect(await client.redis.pttl(key)).toBe(-1);

		expect((await limiter.consume(ws)).allowed).toBe(false);
		expect(await client.redis.pttl(key)).toBe(-1);
	});

	it.each(['window', 'sliding', 'gcra', 'composite'])('%s sets at least window TTL when auto-ban initializes a new key (pttl = -2)', async (mode) => {
		const limiter = createLimiter(mode);
		const ws = mockWs({ user: 'dave' });

		const denied = await limiter.consume(ws, 2);
		expect(denied.allowed).toBe(false);
		expect(denied.resetMs).toBe(BAN_MS);

		const key = bucketKeyFor(mode);
		expect(key).toBeTruthy();
		expect(await client.redis.pttl(key)).toBe(minWindowTtl(mode));
	});
});
