/**
 * Integration tests for redis/webhook-controls.js on a real Redis: the token
 * bucket scripts the admission gate and the retry budget share (continuous
 * refill on the server clock, checked against Redis TIME from both sides, the
 * maxKeys bound across connections, the slot of a caller that names no key,
 * key expiry), agreement of the adapter's in-process controls and of the
 * in-memory double with them, and the breaker's shared failure count (PEXPIRE
 * with a rounded, a short and a very large window, and a reset that reaches
 * every key). Runs in both backend tiers (standalone and cluster-mirror); on a
 * cluster the two keys of a bucket set must share a slot or every script fails
 * with CROSSSLOT.
 */
import { describe, it, expect, beforeAll, beforeEach, afterEach, afterAll } from 'vitest';
import * as inProcess from 'svelte-adapter-uws/plugins/webhooks';
import { countBackendKeys, createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { redisNowMs, waitRedisMs } from '../helpers/backend-clock.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../../src/shared/runtime.js';
import { mockRedisClient } from '../../../src/testing/mock-redis.js';
import { createRetryBudget, createWebhookAdmission, createWebhookBreaker, WebhookCircuitOpenError } from '../../../src/redis/webhook-controls.js';

const PREFIX = 'inttest-webhook-controls:';
/** One token per 1000 s: nothing refills while a test runs. */
const STILL = 0.001;
const DAY_MS = 24 * 60 * 60 * 1000;

/**
 * The bucket scripts' refill, in the order the script computes it: the stored
 * count plus what accrued from its stamp up to the whole millisecond `now`
 * falls in, at most `capacity`.
 */
function refill({ capacity, refillPerSec }, tokens, ts, now) {
	const t = Math.floor(now);
	return Math.min(t > ts ? tokens + (t - ts) / 1000 * refillPerSec : tokens, capacity);
}

describe('redis webhook controls (integration)', () => {
	let client;
	const extra = [];

	beforeAll(() => {
		client = createBackendClient({ keyPrefix: PREFIX });
	});
	beforeEach(async () => {
		await resetBackendKeys(client);
	});
	afterEach(async () => {
		resetRuntimeEnv();
		while (extra.length) await extra.pop().quit().catch(() => {});
	});
	afterAll(async () => {
		await client.quit().catch(() => {});
	});

	function connection() {
		const c = createBackendClient({ keyPrefix: PREFIX });
		extra.push(c);
		return c;
	}

	/** Wait until the Redis clock reads at least `target` ms. */
	async function waitUntilServerMs(target) {
		const left = target - await redisNowMs(client);
		if (left > 0) await waitRedisMs(client, left);
	}

	const tokensKey = () => client.key('whadmission:{gate}:tokens');
	const fullKey = () => client.key('whadmission:{gate}:full');

	describe('createWebhookAdmission', () => {
		it('drains a destination across connections and leaves another untouched', async () => {
			const options = { capacity: 2, refillPerSec: STILL };
			const here = createWebhookAdmission(client, options);
			const there = createWebhookAdmission(connection(), options);
			expect([await here.take('10.0.0.1:443'), await there.take('10.0.0.1:443'), await here.take('10.0.0.1:443')]).toEqual([true, true, false]);
			expect(await there.take('10.0.0.2:443')).toBe(true);
			const left = await there.tokensFor('10.0.0.1:443');
			expect(left).toBeGreaterThanOrEqual(0);
			expect(left).toBeLessThan(1);
			expect(await here.tokensFor('10.0.0.9:443')).toBe(2);
		});

		it('keeps the original refill anchor and expiry when a destination is denied', async () => {
			const gate = createWebhookAdmission(client, { capacity: 1, refillPerSec: STILL });
			expect(await gate.take('a')).toBe(true);
			const state = await client.redis.hgetall(tokensKey());
			await client.redis.pexpire(tokensKey(), 20000);
			await client.redis.pexpire(fullKey(), 20000);
			expect(await gate.take('a')).toBe(false);
			expect(await client.redis.hgetall(tokensKey())).toEqual(state);
			for (const key of [tokensKey(), fullKey()]) {
				const ttl = await client.redis.pttl(key);
				expect(ttl).toBeGreaterThan(0);
				expect(ttl).toBeLessThanOrEqual(20000);
			}
		});

		it('refills on the server clock', async () => {
			// One token per 100 ms.
			const gate = createWebhookAdmission(client, { capacity: 1, refillPerSec: 10 });
			expect(await gate.take('a')).toBe(true);
			await waitRedisMs(client, 150);
			expect(await gate.take('a')).toBe(true);
		});

		it('takes a fractional capacity and a fractional refill rate through the script', async () => {
			const half = createWebhookAdmission(client, { capacity: 0.5, refillPerSec: 0.25 });
			expect(await half.take('a')).toBe(false);
			expect(await client.redis.exists(tokensKey())).toBe(0);
			expect(await half.tokensFor('a')).toBe(0.5);
			await half.reset();
			const gate = createWebhookAdmission(client, { capacity: 2.5, refillPerSec: 0 });
			expect([await gate.take('a'), await gate.take('a'), await gate.take('a')]).toEqual([true, true, false]);
			expect(await gate.tokensFor('a')).toBe(0.5);
		});

		it('holds maxKeys destinations for the fleet and refuses the next until a slot is handed back', async () => {
			const options = { capacity: 1, refillPerSec: STILL, maxKeys: 2 };
			const here = createWebhookAdmission(client, options);
			const there = createWebhookAdmission(connection(), options);
			expect([await here.take('a'), await there.take('b')]).toEqual([true, true]);
			expect(await here.take('c')).toBe(false);
			// It spent nothing: it was refused a slot, not an allowance.
			expect(await there.tokensFor('c')).toBe(1);
			await there.reset('a');
			expect(await here.take('c')).toBe(true);
			expect(await there.take('d')).toBe(false);
			await here.reset();
			expect(await client.redis.exists(tokensKey())).toBe(0);
			expect(await client.redis.exists(fullKey())).toBe(0);
			expect(await there.take('d')).toBe(true);
		});

		it('gives a refilled bucket\'s slot to a new destination', async () => {
			const gate = createWebhookAdmission(client, { capacity: 1, refillPerSec: 10, maxKeys: 1 });
			expect(await gate.take('a')).toBe(true);
			await waitRedisMs(client, 150);
			expect(await gate.take('b')).toBe(true);
			expect(await client.redis.hkeys(tokensKey())).toEqual(['b']);
			expect(await client.redis.zrange(fullKey(), 0, -1)).toEqual(['b']);
		});

		it('serves a caller that names no destination from its own slot', async () => {
			const gate = createWebhookAdmission(client, { capacity: 1, refillPerSec: STILL, maxKeys: 1 });
			expect([await gate.take('a'), await gate.take(), await gate.take(), await gate.take('b')]).toEqual([true, true, false, false]);
		});

		it('expires both keys once every bucket is full again, and never without a refill', async () => {
			const refilling = createWebhookAdmission(client, { capacity: 3, refillPerSec: 2 });
			await refilling.take('a');
			for (const key of [tokensKey(), fullKey()]) {
				const ttl = await client.redis.pttl(key);
				expect(ttl).toBeGreaterThan(0);
				expect(ttl).toBeLessThanOrEqual(1500);
			}
			const held = createWebhookAdmission(client, { capacity: 3, refillPerSec: 0 });
			await held.take('a');
			expect(await client.redis.pttl(tokensKey())).toBe(-1);
			expect(await client.redis.pttl(fullKey())).toBe(-1);
		});
	});

	// The gate and the budget run one script set under their own keys. Each
	// case reads the clock the script read from what it stored, and brackets a
	// read with Redis TIME before and after it, so the bounds hold however long
	// a call takes.
	describe.each([
		['createWebhookAdmission', createWebhookAdmission, inProcess.createWebhookAdmission, 'whadmission:{gate}'],
		['createRetryBudget', createRetryBudget, inProcess.createRetryBudget, 'whbudget:{budget}']
	])('%s on the Redis clock', (_name, build, buildInProcess, base) => {
		const tokens = () => client.key(base + ':tokens');
		const full = () => client.key(base + ':full');

		/** The `[tokens, refilledAtMs]` a take stored for a key. */
		async function stored(key) {
			const raw = await client.redis.hget(tokens(), key);
			expect(typeof raw).toBe('string');
			const [count, at] = raw.split(' ').map(Number);
			return [count, at];
		}

		it('refills at refillPerSec, never faster, and decides on the count at the millisecond it read', async () => {
			// Empty to full in one second.
			const options = { capacity: 2, refillPerSec: 2 };
			const bucket = build(client, options);
			expect(await bucket.take('a')).toBe(true);
			expect(await bucket.take('a')).toBe(true);
			const [spent, spentAt] = await stored('a');
			expect(spent).toBeGreaterThanOrEqual(0);
			expect(spent).toBeLessThan(1);

			const before = await redisNowMs(client);
			const reported = await bucket.tokensFor('a');
			const after = await redisNowMs(client);
			expect(reported).toBeGreaterThanOrEqual(refill(options, spent, spentAt, before));
			expect(reported).toBeLessThanOrEqual(refill(options, spent, spentAt, after));

			const verdict = await bucket.take('a');
			const [left, takenAt] = await stored('a');
			expect(takenAt).toBeGreaterThanOrEqual(spentAt);
			const had = refill(options, spent, spentAt, takenAt);
			expect(verdict).toBe(had >= 1);
			expect(left).toBeCloseTo(verdict ? had - 1 : had, 9);
			expect(Number(await client.redis.zscore(full(), 'a'))).toBeCloseTo(takenAt + (options.capacity - left) / options.refillPerSec * 1000, 3);

			// A whole token is back once the Redis clock passes the millisecond it accrues in.
			await waitUntilServerMs(takenAt + Math.ceil((1 - left) / options.refillPerSec * 1000) + 1);
			expect(await bucket.take('a')).toBe(true);
		});

		it('expires both keys at the refill span measured on the Redis clock', async () => {
			// Empty to full in 100 ms, so both keys expire 100 ms after a take.
			const options = { capacity: 2, refillPerSec: 20 };
			const span = 100;
			const bucket = build(client, options);
			expect(await bucket.take('a')).toBe(true);
			const [, takenAt] = await stored('a');
			for (const key of [tokens(), full()]) {
				const ttl = await client.redis.pttl(key);
				const at = await redisNowMs(client);
				expect(ttl).toBeLessThanOrEqual(span);
				expect(ttl).toBeGreaterThanOrEqual(span - (Math.ceil(at) - takenAt) - 1);
			}
			await waitUntilServerMs(takenAt + span + 2);
			expect(await client.redis.exists(tokens())).toBe(0);
			expect(await client.redis.exists(full())).toBe(0);
		});

		it('does not give the slot of a caller that names no key to another key once it is full', async () => {
			// Full 100 ms after one take; the keys live 1000 ms past it.
			const bucket = build(client, { capacity: 10, refillPerSec: 10, maxKeys: 1 });
			expect(await bucket.take()).toBe(true);
			const [, takenAt] = await stored('');
			await waitUntilServerMs(takenAt + 101);
			expect(await bucket.tokensFor()).toBe(10);
			expect(await bucket.take('y')).toBe(false);
			expect(await bucket.take('')).toBe(true);
			expect(await client.redis.hkeys(tokens())).toEqual(['']);
		});

		it('retains the unnamed slot after reset and after every bucket refills', async () => {
			const options = { capacity: 1, refillPerSec: 10, maxKeys: 1 };
			const local = buildInProcess(options);
			const shared = build(client, options);
			for (const control of [local, shared]) expect(await control.take()).toBe(true);
			await waitUntilServerMs(await redisNowMs(client) + 200);
			for (const control of [local, shared]) {
				expect(await control.take('idle')).toBe(false);
				await control.reset('');
				expect(await control.tokensFor('')).toBe(1);
				expect(await control.take('first')).toBe(false);
			}
			await waitUntilServerMs(await redisNowMs(client) + 200);
			for (const control of [local, shared]) {
				expect(await control.take('second')).toBe(false);
				expect(await control.take()).toBe(true);
				await control.reset();
				expect(await control.take('third')).toBe(true);
			}
		});

		it('reclaims a named bucket when the unnamed bucket refilled first', async () => {
			const bucket = build(client, { capacity: 10, refillPerSec: 1, maxKeys: 2 });
			expect(await bucket.take()).toBe(true);
			const [, unnamedAt] = await stored('');
			await waitUntilServerMs(unnamedAt + 1);
			expect(await bucket.take('a')).toBe(true);
			expect(await client.redis.pttl(tokens())).toBe(-1);
			const [, namedAt] = await stored('a');
			await waitUntilServerMs(namedAt + 1001);
			expect(await bucket.take('b')).toBe(true);
			expect(await client.redis.hkeys(tokens())).toEqual(expect.arrayContaining(['', 'b']));
			expect(await bucket.take('c')).toBe(false);
		});

		it('decides as the adapter control and the in-memory double do', async () => {
			const t = await client.redis.time();
			const serverMs = Number(t[0]) * 1000 + Math.floor(Number(t[1]) / 1000);
			setRuntimeEnv({ clock: { wallEpoch: () => serverMs, now: () => serverMs }, rng: { u32: () => 0 } }, { force: true });
			// No refill, so the verdicts do not depend on when each call lands.
			const options = { capacity: 2.5, refillPerSec: 0, maxKeys: 2 };
			const steps = async (bucket) => {
				const seen = [];
				for (const key of ['a', 'a', 'a', 'b', 'c']) seen.push(await bucket.take(key));
				seen.push(await bucket.tokensFor('a'), await bucket.tokensFor('b'), await bucket.tokensFor('c'));
				await bucket.reset('a');
				seen.push(await bucket.take('c'), await bucket.take('a'), await bucket.tokensFor('a'));
				await bucket.reset();
				seen.push(await bucket.tokensFor('b'), await bucket.take('a'));
				return seen;
			};
			const real = await steps(build(client, options));
			expect(await steps(buildInProcess(options))).toEqual(real);
			expect(await steps(build(mockRedisClient('double:'), options))).toEqual(real);
			expect(real).toEqual([true, true, false, true, false, 0.5, 1.5, 2.5, true, false, 2.5, 2.5, true]);
		});
	});

	describe('createRetryBudget', () => {
		it('allows no retry below one token and spends the whole tokens of a fractional capacity', async () => {
			const half = createRetryBudget(client, { capacity: 0.5, refillPerSec: STILL });
			expect(await half.take('half')).toBe(false);
			const budget = createRetryBudget(client, { capacity: 2.5, refillPerSec: STILL });
			expect([await budget.take('k'), await budget.take('k'), await budget.take('k')]).toEqual([true, true, false]);
		});
	});

	describe('createWebhookBreaker', () => {
		const failKey = (key = 'k') => client.key('whbreaker:fail:' + key);
		const down = new Error('down');

		it('with resetMs 0 counts failures to the threshold, keeps the count a day and admits the probe at once', async () => {
			const breaker = createWebhookBreaker(client, { failureThreshold: 2, resetMs: 0 });
			await breaker.failure(down, 'k');
			expect(await client.redis.get(failKey())).toBe('1');
			expect(await client.redis.pttl(failKey())).toBeGreaterThan(0);
			await breaker.failure(down, 'k');
			expect(await client.redis.get(failKey())).toBe('2');
			const ttl = await client.redis.pttl(failKey());
			expect(ttl).toBeGreaterThan(DAY_MS - 60_000);
			expect(ttl).toBeLessThanOrEqual(DAY_MS);
			expect(() => breaker.guard('k')).not.toThrow();
			expect(() => breaker.guard('k')).toThrow(WebhookCircuitOpenError);
			await breaker.success('k');
			expect(await client.redis.exists(failKey())).toBe(0);
			expect(() => breaker.guard('k')).not.toThrow();
		});

		it('counts failures spaced further apart than a short resetMs', async () => {
			const breaker = createWebhookBreaker(client, { failureThreshold: 2, resetMs: 0.5 });
			await breaker.failure(down, 'k');
			await waitRedisMs(client, 5);
			await breaker.failure(down, 'k');
			expect(await client.redis.get(failKey())).toBe('2');
			expect(breaker.stateOf('k')).toBe('broken');
		});

		it('rounds a fractional resetMs past a day up for the shared count', async () => {
			const breaker = createWebhookBreaker(client, { failureThreshold: 1, resetMs: 2 * DAY_MS + 0.5 });
			await breaker.failure(down, 'k');
			const ttl = await client.redis.pttl(failKey());
			expect(ttl).toBeGreaterThan(2 * DAY_MS + 1 - 60_000);
			expect(ttl).toBeLessThanOrEqual(2 * DAY_MS + 1);
			expect(breaker.stateOf('k')).toBe('broken');
		});

		it('keeps counting with the largest resetMs a number can hold', async () => {
			const breaker = createWebhookBreaker(client, { failureThreshold: 2, resetMs: Number.MAX_VALUE });
			await breaker.failure(down, 'k');
			await breaker.failure(down, 'k');
			expect(await client.redis.get(failKey())).toBe('2');
			expect(await client.redis.pttl(failKey())).toBeGreaterThan(2 ** 52);
			expect(breaker.stateOf('k')).toBe('broken');
		});

		it('resets one endpoint, and every endpoint on the key prefix wherever its count lives', async () => {
			const breaker = createWebhookBreaker(client, { failureThreshold: 1, resetMs: 60_000 });
			const keys = ['k1', 'k2', 'k3', 'k4', 'k5', 'k6'];
			for (const key of keys) await breaker.failure(down, key);
			expect(await countBackendKeys(client, failKey('*'))).toBe(keys.length);
			await breaker.reset('k1');
			expect(await client.redis.exists(failKey('k1'))).toBe(0);
			expect(breaker.stateOf('k1')).toBe('healthy');
			expect(() => breaker.guard('k2')).toThrow(WebhookCircuitOpenError);
			await breaker.reset();
			expect(await countBackendKeys(client, failKey('*'))).toBe(0);
			expect(keys.map((key) => breaker.stateOf(key))).toEqual(keys.map(() => 'healthy'));
		});
	});
});
