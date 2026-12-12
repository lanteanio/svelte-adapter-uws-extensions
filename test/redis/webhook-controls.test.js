// Cluster-shared outbound-webhook delivery controls (redis/webhook-controls.js):
// a first-attempt admission gate and a retry budget built on one shared token
// bucket script, and a shared-count endpoint-ejection breaker with a
// synchronous local guard. Exercised against the in-process Redis double; the
// breaker's local reset countdown is driven through a fake monotonic clock
// installed on the runtime seam. The second half runs one configuration
// through the adapter's in-process controls and these, on one scripted clock.

import { createServer } from 'node:http';
import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import * as inProcess from 'svelte-adapter-uws/plugins/webhooks';
import { setRuntimeEnv as setAdapterRuntimeEnv, resetRuntimeEnv as resetAdapterRuntimeEnv } from 'svelte-adapter-uws/sim';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import {
	createRetryBudget,
	createWebhookAdmission,
	createWebhookBreaker,
	WebhookCircuitOpenError
} from '../../src/redis/webhook-controls.js';

const DAY_MS = 24 * 60 * 60 * 1000;

it('does not coerce numeric webhook control keys into another endpoint', async () => {
	const client = mockRedisClient('key-types:');
	for (const make of [createRetryBudget, createWebhookAdmission]) {
		const gate = make(client, { capacity: 1, refillPerSec: 0 });
		await expect(gate.take(1)).rejects.toThrow(TypeError);
		expect(await gate.take('1')).toBe(true);
		await expect(gate.reset(1)).rejects.toThrow(TypeError);
		expect(await gate.take('1')).toBe(false);
	}
	const breaker = createWebhookBreaker(client, { failureThreshold: 1 });
	expect(() => breaker.guard(1)).toThrow(TypeError);
	expect(() => breaker.failure(new Error('down'), 1)).toThrow(TypeError);
	expect(breaker.stateOf('1')).toBe('healthy');
});

describe('redis createRetryBudget', () => {
	let client;
	beforeEach(() => { client = mockRedisClient('test:'); });

	it('validates its options', () => {
		expect(() => createRetryBudget(client, { capacity: 0 })).toThrow(/capacity/);
		expect(() => createRetryBudget(client, { refillPerSec: -1 })).toThrow(/refillPerSec/);
		expect(() => createRetryBudget(client, { maxKeys: 0 })).toThrow(/maxKeys/);
	});

	it('refuses intervalMs and names the option that replaces it', () => {
		expect(() => createRetryBudget(client, { capacity: 100, intervalMs: 10000 })).toThrow(
			'redis retry budget: intervalMs was removed. The budget refills continuously, as the adapter\'s ' +
			'createRetryBudget does: pass refillPerSec: capacity * 1000 / intervalMs for the same rate'
		);
	});

	it('drains capacity then denies', async () => {
		const budget = createRetryBudget(client, { capacity: 2, refillPerSec: 0 });
		expect(await budget.take('k')).toBe(true);
		expect(await budget.take('k')).toBe(true);
		expect(await budget.take('k')).toBe(false);
	});

	it('keeps endpoints isolated', async () => {
		const budget = createRetryBudget(client, { capacity: 1, refillPerSec: 0 });
		expect(await budget.take('a')).toBe(true);
		expect(await budget.take('a')).toBe(false);
		expect(await budget.take('b')).toBe(true); // b's bucket is untouched by a
	});

	it('keeps its buckets apart from an admission gate on the same client', async () => {
		const budget = createRetryBudget(client, { capacity: 1, refillPerSec: 0 });
		const gate = createWebhookAdmission(client, { capacity: 1, refillPerSec: 0 });
		expect(await budget.take('k')).toBe(true);
		expect(await gate.take('k')).toBe(true);
		expect(await budget.take('k')).toBe(false);
	});
});

describe('redis createWebhookBreaker', () => {
	let client;
	let clock;
	beforeEach(() => {
		client = mockRedisClient('test:');
		clock = 0;
		setRuntimeEnv({ clock: { monotonic: () => clock } });
	});
	afterEach(() => { resetRuntimeEnv(); });

	it('validates its options', () => {
		expect(() => createWebhookBreaker(client, { failureThreshold: 0 })).toThrow(/failureThreshold/);
		expect(() => createWebhookBreaker(client, { resetMs: -1 })).toThrow(/resetMs/);
		expect(() => createWebhookBreaker(client, { maxKeys: 0 })).toThrow(/maxKeys/);
	});

	it('refuses probeConcurrency and says the breaker admits one probe', () => {
		expect(() => createWebhookBreaker(client, { probeConcurrency: 2 })).toThrow(
			'redis webhook breaker: probeConcurrency was removed. The breaker admits one half-open probe per ' +
			'reset window, as the adapter\'s createWebhookBreaker does'
		);
	});

	it('stays healthy below the threshold', async () => {
		const br = createWebhookBreaker(client, { failureThreshold: 3, resetMs: 1000 });
		await br.failure(new Error('x'), 'k');
		await br.failure(new Error('x'), 'k');
		expect(() => br.guard('k')).not.toThrow();
		expect(br.stateOf('k')).toBe('healthy');
	});

	it('opens once the shared count reaches the threshold', async () => {
		const br = createWebhookBreaker(client, { failureThreshold: 3, resetMs: 1000 });
		await br.failure(new Error('x'), 'k');
		await br.failure(new Error('x'), 'k');
		await br.failure(new Error('x'), 'k');
		expect(br.stateOf('k')).toBe('broken');
		expect(() => br.guard('k')).toThrow(WebhookCircuitOpenError);
	});

	it('keeps endpoint credentials out of circuit errors', async () => {
		const br = createWebhookBreaker(client, { failureThreshold: 1, resetMs: 1000 });
		const key = 'https://bot:secret@hooks.example.org/private-path?token=private-query';
		await br.failure(new Error('x'), key);
		expect(() => br.guard(key)).toThrow(expect.objectContaining({
			code: 'WEBHOOK_CIRCUIT_OPEN',
			message: expect.not.stringMatching(/secret|hooks\.example|private-/)
		}));
	});

	it('heals on success', async () => {
		const br = createWebhookBreaker(client, { failureThreshold: 1, resetMs: 1000 });
		await br.failure(new Error('x'), 'k');
		expect(() => br.guard('k')).toThrow();
		await br.success('k');
		expect(br.stateOf('k')).toBe('healthy');
		expect(() => br.guard('k')).not.toThrow();
	});

	it('shares the failure count across instances on one client', async () => {
		const brA = createWebhookBreaker(client, { failureThreshold: 3, resetMs: 1000 });
		const brB = createWebhookBreaker(client, { failureThreshold: 3, resetMs: 1000 });
		await brA.failure(new Error('x'), 'k'); // shared count 1
		await brA.failure(new Error('x'), 'k'); // shared count 2
		await brB.failure(new Error('x'), 'k'); // shared count 3 -> B crosses, opens locally
		expect(() => brB.guard('k')).toThrow(WebhookCircuitOpenError);
		expect(() => brA.guard('k')).not.toThrow(); // A only observed counts 1,2 so far
		await brA.failure(new Error('x'), 'k'); // shared count 4 -> A now opens too
		expect(() => brA.guard('k')).toThrow(WebhookCircuitOpenError);
	});

	it('allows one half-open probe after resetMs and closes on success', async () => {
		const br = createWebhookBreaker(client, { failureThreshold: 1, resetMs: 1000 });
		await br.failure(new Error('x'), 'k'); // opens at 0
		expect(() => br.guard('k')).toThrow();
		clock = 500;
		expect(() => br.guard('k')).toThrow(); // window not elapsed
		clock = 1000;
		expect(br.stateOf('k')).toBe('broken'); // until a guard lets the probe through
		const release = br.guard('k'); // one probe allowed
		expect(br.stateOf('k')).toBe('probing');
		expect(() => br.guard('k')).toThrow(); // only one
		const success = br.success('k');
		release();
		expect(br.stateOf('k')).toBe('healthy');
		await success;
	});

	it('re-opens when the half-open probe fails', async () => {
		const br = createWebhookBreaker(client, { failureThreshold: 1, resetMs: 1000 });
		await br.failure(new Error('x'), 'k'); // open at 0
		clock = 1000;
		br.guard('k'); // probe allowed -> probing
		await br.failure(new Error('x'), 'k'); // probe failed -> re-open at 1000
		expect(() => br.guard('k')).toThrow(WebhookCircuitOpenError);
		clock = 2000;
		expect(() => br.guard('k')).not.toThrow();
	});

	it('releases an unused half-open probe without extending the cooldown or changing the shared count', async () => {
		const br = createWebhookBreaker(client, { failureThreshold: 1, resetMs: 1000 });
		const releaseHealthy = br.guard('k');
		expect(br.guard('another')).toBe(releaseHealthy);
		await br.failure(new Error('x'), 'k');
		clock = 1000;
		const release = br.guard('k');
		releaseHealthy();
		expect(br.stateOf('k')).toBe('probing');
		release();
		expect(br.stateOf('k')).toBe('broken');
		expect(Number(await client.redis.get(client.key('whbreaker:fail:k')))).toBe(1);

		const releaseNext = br.guard('k');
		release();
		expect(() => br.guard('k')).toThrow(WebhookCircuitOpenError);
		releaseNext();
		expect(br.stateOf('k')).toBe('broken');
	});

	it.each([
		['success', (br) => br.success('k')],
		['failure', (br) => br.failure(new Error('x'), 'k')],
		['key reset', (br) => br.reset('k')],
		['full reset', (br) => br.reset()]
	])('ignores a stale probe release after %s', async (verdict, settle) => {
		const br = createWebhookBreaker(client, { failureThreshold: 1, resetMs: 1000 });
		await br.failure(new Error('down'), 'k');
		clock = 1000;
		const releaseOld = br.guard('k');
		await settle(br);
		if (verdict !== 'failure') await br.failure(new Error('down'), 'k');
		clock = 2000;
		const releaseCurrent = br.guard('k');
		releaseOld();
		expect(() => br.guard('k')).toThrow(WebhookCircuitOpenError);
		releaseCurrent();
		expect(br.stateOf('k')).toBe('broken');
	});

	it('resets one key, clearing the shared count, or every key', async () => {
		const br = createWebhookBreaker(client, { failureThreshold: 1, resetMs: 1000 });
		await br.failure(new Error('x'), 'a');
		await br.failure(new Error('x'), 'b');
		await br.reset('a');
		expect(br.stateOf('a')).toBe('healthy');
		expect(await client.redis.exists(client.key('whbreaker:fail:a'))).toBe(0);
		expect(() => br.guard('b')).toThrow(WebhookCircuitOpenError);
		await br.reset();
		expect(br.stateOf('b')).toBe('healthy');
		expect(await client.redis.exists(client.key('whbreaker:fail:b'))).toBe(0);
		expect(() => br.guard('b')).not.toThrow();
	});

	it('records one backend operation and opens the circuit with an expiring count', async () => {
		let guards = 0, successes = 0;
		const backend = {
			guard() { if (++guards > 1) throw new Error('backend circuit open'); },
			success() { successes++; },
			failure() { throw new Error('unexpected backend failure'); }
		};
		const br = createWebhookBreaker(client, { breaker: backend, failureThreshold: 1 });
		await br.failure(new Error('delivery failed'), 'k');
		expect(await client.redis.pttl(client.key('whbreaker:fail:k'))).toBeGreaterThan(0);
		expect(br.stateOf('k')).toBe('broken');
		expect([guards, successes]).toEqual([1, 1]);
	});

	it('rejects reset on a Redis error and never rejects success or failure', async () => {
		const br = createWebhookBreaker(client, { failureThreshold: 1, resetMs: 1000 });
		client.redis.del = async () => { throw new Error('connection lost'); };
		client.redis.incr = async () => { throw new Error('connection lost'); };
		await expect(br.failure(new Error('x'), 'k')).resolves.toBeUndefined();
		await expect(br.success('k')).resolves.toBeUndefined();
		await expect(br.reset('k')).rejects.toThrow('connection lost');
	});
});

// One configuration, both implementations. The adapter's controls read its
// runtime clock and the Redis ones read the double's server clock and the
// extensions runtime clock; all three follow `clock.t`.
describe('webhook controls against the adapter in-process controls', () => {
	const START = 1_000_000;
	const clock = { t: START };
	let client;

	beforeEach(() => {
		clock.t = START;
		client = mockRedisClient('parity:');
		setRuntimeEnv({ clock: { monotonic: () => clock.t, wallEpoch: () => clock.t, now: () => clock.t } });
		setAdapterRuntimeEnv({ clock: { monotonic: () => clock.t } });
	});
	afterEach(() => {
		resetRuntimeEnv();
		resetAdapterRuntimeEnv();
	});

	/** What a factory answers for an options bag: `'ok'`, or the message it throws. */
	function construction(build) {
		try { build(); return 'ok'; }
		catch (error) { return error.message; }
	}

	const NUMBERS = [100, 1, 1.5, 0.5, 1e-9, 0, -1, NaN, Infinity, '5'];
	// Every option the adapter's bucket factories declare, one value at a time
	// and all together.
	const BUCKET_BAGS = [
		...NUMBERS.map((capacity) => ({ capacity })),
		...[10, 0.5, 0, -1, NaN, Infinity, '1'].map((refillPerSec) => ({ refillPerSec })),
		...[1, 1024, 0, 1.5, -1, NaN, '8'].map((maxKeys) => ({ maxKeys })),
		{ capacity: 5, refillPerSec: 2, maxKeys: 8 },
		{}, { capacity: null, refillPerSec: null, maxKeys: null }
	];
	const FACTORIES = {
		createWebhookAdmission: {
			redis: (options) => createWebhookAdmission(client, options),
			bags: BUCKET_BAGS
		},
		createRetryBudget: {
			redis: (options) => createRetryBudget(client, options),
			bags: BUCKET_BAGS
		},
		createWebhookBreaker: {
			redis: (options) => createWebhookBreaker(client, options),
			bags: [
				...[30000, 1, 0, 0.5, 1500.5, Number.MAX_VALUE, -1, -0.5, NaN, Infinity, '30000'].map((resetMs) => ({ resetMs })),
				...[1, 5, 0, 1.5, -1, NaN].map((failureThreshold) => ({ failureThreshold })),
				...[1, 1024, 0, 1.5, -1, NaN, '8'].map((maxKeys) => ({ maxKeys })),
				{ failureThreshold: 2, resetMs: 100, maxKeys: 4 },
				{}, { resetMs: null, failureThreshold: null, maxKeys: null }
			]
		}
	};

	it.each(Object.keys(FACTORIES))('%s accepts and refuses the option values the adapter does', (name) => {
		const { redis, bags } = FACTORIES[name];
		const expected = {};
		const actual = {};
		for (const bag of bags) {
			const label = JSON.stringify(bag, (key, value) => (typeof value === 'number' && !Number.isFinite(value) ? String(value) : value));
			const answer = construction(() => inProcess[name](bag));
			expected[label] = answer === 'ok' ? 'ok' : 'redis ' + answer;
			actual[label] = construction(() => redis(bag));
		}
		expect(actual).toEqual(expected);
		expect(Object.values(expected)).toContain('ok');
		expect(Object.values(expected).some((answer) => answer !== 'ok')).toBe(true);
	});

	it.each(Object.keys(FACTORIES))('%s has the members of the adapter control', (name) => {
		const members = (control) => Object.keys(control).filter((key) => typeof control[key] === 'function').sort();
		expect(members(FACTORIES[name].redis({}))).toEqual(members(inProcess[name]({})));
	});

	/** Run scripted steps: a number lets that many ms pass, anything else is a key to take for. */
	async function takes(gate, steps) {
		clock.t = START;
		const verdicts = [];
		for (const step of steps) {
			if (typeof step === 'number') clock.t += step;
			else verdicts.push(await gate.take(step === '(none)' ? undefined : step));
		}
		return verdicts;
	}

	const TAKE_CASES = [
		['a burst, then the refill', { capacity: 3, refillPerSec: 2 }, ['a', 'a', 'a', 'a', 400, 'a', 100, 'a', 'a', 5000, 'a', 'a', 'a', 'a']],
		['a capacity below one token', { capacity: 0.5, refillPerSec: 10 }, ['a', 1000, 'a', 'b']],
		['a fractional capacity without refill', { capacity: 2.5, refillPerSec: 0 }, ['a', 'a', 'a', 60000, 'a', 'b']],
		['a fractional refill rate', { capacity: 1, refillPerSec: 0.25 }, ['a', 'a', 3999, 'a', 1, 'a', 'a']],
		['keys past maxKeys', { capacity: 1, refillPerSec: 1, maxKeys: 2 }, ['a', 'b', 'c', 500, 'c', 500, 'c', 'd', 'a']],
		['a slot freed by a refilled bucket', { capacity: 2, refillPerSec: 1, maxKeys: 2 }, ['a', 'b', 'c', 1000, 'c', 'a', 'b']],
		['the slot of a caller that names no key', { capacity: 1, refillPerSec: 0, maxKeys: 1 }, ['x', '(none)', '(none)', 'y', '']],
		['a refilled unnamed slot is not given away', { capacity: 1, refillPerSec: 1, maxKeys: 1 }, ['(none)', 1000, 'y', '(none)', 'y']],
		['an unnamed bucket ahead of the refilled named bucket', { capacity: 4, refillPerSec: 1, maxKeys: 2 }, ['(none)', 1, 'a', 2000, 'b', 'c']],
		// Keys that keep spending hold every slot; a new key waits for a refill.
		['spending keys holding every slot', { capacity: 1, refillPerSec: 1, maxKeys: 2 }, ['a', 'b', 'c', 'd', 999, 'e', 1, 'e', 'f']]
	];

	it.each(TAKE_CASES)('createWebhookAdmission admits what the adapter admits: %s', async (_case, options, steps) => {
		const expected = await takes(inProcess.createWebhookAdmission(options), steps);
		const actual = await takes(createWebhookAdmission(client, options), steps);
		expect(actual).toEqual(expected);
		expect(expected).toContain(false);
	});

	it.each(TAKE_CASES)('createRetryBudget allows what the adapter allows: %s', async (_case, options, steps) => {
		const expected = await takes(inProcess.createRetryBudget(options), steps);
		const actual = await takes(createRetryBudget(client, options), steps);
		expect(actual).toEqual(expected);
		expect(expected).toContain(false);
	});

	it.each([
		['createWebhookAdmission', (options) => createWebhookAdmission(client, options)],
		['createRetryBudget', (options) => createRetryBudget(client, options)]
	])('%s reports and resets an allowance as the adapter does', async (name, build) => {
		const options = { capacity: 4, refillPerSec: 0.5 };
		const observe = async (gate) => {
			clock.t = START;
			const seen = [await gate.tokensFor('a')];
			await gate.take('a');
			await gate.take('a');
			await gate.take('b');
			seen.push(await gate.tokensFor('a'));
			clock.t += 1500;
			seen.push(await gate.tokensFor('a'), await gate.tokensFor('b'), await gate.tokensFor('never-taken'));
			await gate.reset('a');
			seen.push(await gate.tokensFor('a'), await gate.tokensFor('b'));
			await gate.reset();
			seen.push(await gate.tokensFor('b'));
			return seen;
		};
		const expected = await observe(inProcess[name](options));
		expect(await observe(build(options))).toEqual(expected);
		expect(expected).toEqual([4, 2, 2.75, 3.75, 4, 4, 3.75, 4]);
	});

	it.each([
		['createWebhookAdmission', createWebhookAdmission],
		['createRetryBudget', createRetryBudget]
	])('%s reclaims a refilled slot during the in-process sweep backoff', async (name, build) => {
		const opts = { capacity: 1, refillPerSec: 10, maxKeys: 1 };
		const steps = ['a', 50, 'b', 70, 'c'];
		expect(await takes(inProcess[name](opts), steps)).toEqual([true, false, false]);
		expect(await takes(build(client, opts), steps)).toEqual([true, false, true]);
	});

	it.each([
		['createWebhookAdmission', createWebhookAdmission],
		['createRetryBudget', createRetryBudget]
	])('%s keeps its unnamed slot until a reset of all keys', async (name, build) => {
		const options = { capacity: 1, refillPerSec: 10, maxKeys: 1 };
		const run = async (control) => {
			clock.t = START;
			const results = [await control.take()];
			clock.t += 2000;
			results.push(await control.take('idle'));
			await control.reset('');
			results.push(await control.tokensFor(''), await control.take('a'));
			clock.t += 2000;
			results.push(await control.take('b'), await control.take());
			await control.reset();
			results.push(await control.take('c'));
			return results;
		};
		const expected = await run(inProcess[name](options));
		expect(expected).toEqual([true, false, 1, false, false, true, true]);
		expect(await run(build(client, options))).toEqual(expected);
	});

	it('createRetryBudget spends a fractional capacity as the adapter does', async () => {
		for (const capacity of [0.5, 1, 2.5]) {
			const spend = async (budget) => [await budget.take('k'), await budget.take('k'), await budget.take('k'), await budget.take('k')];
			const expected = await spend(inProcess.createRetryBudget({ capacity }));
			expect(await spend(createRetryBudget(mockRedisClient('budget-' + capacity + ':'), { capacity }))).toEqual(expected);
		}
	});

	/**
	 * Scripted steps on a breaker: a number lets that many ms pass; `guard`
	 * records whether the delivery was let through, `state` records stateOf.
	 */
	async function guards(breaker, steps) {
		clock.t = START;
		const seen = [];
		let release;
		for (const step of steps) {
			if (typeof step === 'number') clock.t += step;
			else if (step === 'fail') await breaker.failure(new Error('down'), 'k');
			else if (step === 'ok') await breaker.success('k');
			else if (step === 'reset') await breaker.reset('k');
			else if (step === 'resetAll') await breaker.reset();
			else if (step === 'release') release();
			else if (step === 'state') seen.push(breaker.stateOf('k'));
			else {
				try { release = breaker.guard('k'); seen.push('through'); }
				catch (error) { seen.push(error.code); }
			}
		}
		return seen;
	}

	it.each([
		['resetMs 0 admits the probe at once', { failureThreshold: 2, resetMs: 0 },
			['guard', 'fail', 'guard', 'fail', 'guard', 'guard', 'fail', 'guard', 'guard', 'ok', 'guard', 'guard']],
		['a resetMs below one millisecond', { failureThreshold: 2, resetMs: 0.5 },
			['fail', 'fail', 'guard', 0.25, 'guard', 0.25, 'guard', 'guard', 'ok', 'guard']],
		['a fractional resetMs', { failureThreshold: 1, resetMs: 1500.5 },
			['fail', 'guard', 1500, 'guard', 0.5, 'guard', 'guard', 'fail', 1500, 'guard', 0.5, 'guard']],
		// The count of consecutive failures does not depend on how short resetMs is.
		['failures spaced past a short resetMs', { failureThreshold: 2, resetMs: 0.5 },
			['fail', 5, 'fail', 'guard', 1, 'guard']],
		['the state before and after the probe', { failureThreshold: 1, resetMs: 100 },
			['fail', 'guard', 'state', 100, 'state', 'guard', 'state', 'fail', 'state', 100, 'guard', 'ok', 'state']],
		['a failure while open keeps the window', { failureThreshold: 1, resetMs: 100 },
			['fail', 50, 'fail', 'guard', 50, 'guard']],
		['reset closes one circuit and every circuit', { failureThreshold: 1, resetMs: 1000 },
			['fail', 'guard', 'reset', 'guard', 'state', 'fail', 'guard', 'resetAll', 'guard', 'state']]
	])('createWebhookBreaker opens and probes as the adapter does: %s', async (_case, options, steps) => {
		const expected = await guards(inProcess.createWebhookBreaker(options), steps);
		expect(await guards(createWebhookBreaker(client, options), steps)).toEqual(expected);
		expect(expected).toContain('WEBHOOK_CIRCUIT_OPEN');
		expect(expected).toContain('through');
	});

	it.skipIf(typeof inProcess.createWebhookBreaker().guard() !== 'function')('releases an unused half-open probe as the adapter does', async () => {
		const options = { failureThreshold: 1, resetMs: 100 };
		const steps = ['guard', 'release', 'fail', 'guard', 100, 'guard', 'release', 'release', 'state', 'guard', 'ok', 'release', 'state'];
		const expected = await guards(inProcess.createWebhookBreaker(options), steps);
		expect(expected).toEqual(['through', 'WEBHOOK_CIRCUIT_OPEN', 'through', 'broken', 'through', 'healthy']);
		expect(await guards(createWebhookBreaker(client, options), steps)).toEqual(expected);
	});

	it('createWebhookBreaker tracks at most maxKeys keys as the adapter does', async () => {
		// The adapter's rule (svelte-adapter-uws src/plugins/webhooks/controls.js
		// lines 328-354): a key holds a slot from its first failure; at the cap a
		// new key reclaims only slots without a failure since their last success,
		// a pass that frees nothing waits 1000 ms, and a key that gets no slot
		// is handed a detached healthy state, so it is never ejected there. The
		// '' slot is never refused.
		const run = async (breaker) => {
			clock.t = START;
			const seen = [];
			const guard = (key) => {
				try { breaker.guard(key); seen.push(key + ':through'); }
				catch (error) { seen.push(key + ':' + error.code); }
			};
			await breaker.failure(new Error('down'), 'a');
			await breaker.failure(new Error('down'), 'b');
			await breaker.failure(new Error('down'), 'b');
			guard('b');
			await breaker.failure(new Error('down'), 'a');
			guard('a');
			await breaker.failure(new Error('down'), '');
			await breaker.failure(new Error('down'), '');
			guard('');
			await breaker.success('a');
			await breaker.failure(new Error('down'), 'c');
			guard('c');
			clock.t += 1000;
			await breaker.failure(new Error('down'), 'd');
			await breaker.failure(new Error('down'), 'd');
			guard('d');
			seen.push(breaker.stateOf('a'), breaker.stateOf('b'), breaker.stateOf('d'));
			return seen;
		};
		const options = { failureThreshold: 2, resetMs: 1000, maxKeys: 1 };
		const expected = await run(inProcess.createWebhookBreaker(options));
		expect(await run(createWebhookBreaker(client, options))).toEqual(expected);
		expect(expected).toEqual([
			'b:through', 'a:WEBHOOK_CIRCUIT_OPEN', ':WEBHOOK_CIRCUIT_OPEN', 'c:through', 'd:WEBHOOK_CIRCUIT_OPEN',
			'healthy', 'healthy', 'broken'
		]);
	});

	it.each([
		[1500.5, DAY_MS],
		[0.5, DAY_MS],
		[0, DAY_MS],
		[2 * DAY_MS + 0.5, 2 * DAY_MS + 1],
		// The largest whole expiry; the double adds it to its clock as a float.
		[Number.MAX_VALUE, 2 ** 53]
	])('createWebhookBreaker with resetMs %s keeps the shared failure count %s ms', async (resetMs, ttl) => {
		const breaker = createWebhookBreaker(client, { failureThreshold: 3, resetMs });
		await breaker.failure(new Error('down'), 'k');
		await breaker.failure(new Error('down'), 'k');
		expect(await client.redis.get(client.key('whbreaker:fail:k'))).toBe('2');
		expect(await client.redis.pttl(client.key('whbreaker:fail:k'))).toBe(ttl);
		expect(breaker.stateOf('k')).toBe('healthy');
		await breaker.failure(new Error('down'), 'k');
		expect(breaker.stateOf('k')).not.toBe('healthy');
	});

	it.each([[DAY_MS, 'broken'], [DAY_MS + 1, 'healthy']])('createWebhookBreaker counts a failure %s ms after the previous one: %s', async (gap, state) => {
		const breaker = createWebhookBreaker(client, { failureThreshold: 2, resetMs: 1000 });
		await breaker.failure(new Error('down'), 'k');
		clock.t += gap;
		await breaker.failure(new Error('down'), 'k');
		expect(breaker.stateOf('k')).toBe(state);
	});
});

describe('redis createWebhookAdmission', () => {
	const START = 2_000_000;
	const clock = { t: START };
	let client;

	beforeEach(() => {
		clock.t = START;
		client = mockRedisClient('gate:');
		setRuntimeEnv({ clock: { monotonic: () => clock.t, wallEpoch: () => clock.t, now: () => clock.t } });
	});
	afterEach(() => { resetRuntimeEnv(); });

	it('shares one allowance and one maxKeys bound between gates on one client prefix', async () => {
		const options = { capacity: 2, refillPerSec: 0, maxKeys: 2 };
		const here = createWebhookAdmission(client, options);
		const there = createWebhookAdmission(client, options);
		expect([await here.take('a'), await there.take('a'), await here.take('a')]).toEqual([true, true, false]);
		expect(await there.take('b')).toBe(true);
		expect(await here.take('c')).toBe(false);
		expect(await there.tokensFor('c')).toBe(2);
	});

	it('keeps both keys in one hash slot and lets them expire once every bucket is full', async () => {
		const tokens = client.key('whadmission:{gate}:tokens');
		const full = client.key('whadmission:{gate}:full');
		expect(client._slotOf(tokens)).toBe(client._slotOf(full));
		const gate = createWebhookAdmission(client, { capacity: 3, refillPerSec: 2 });
		expect(await gate.take('a')).toBe(true);
		expect(await client.redis.exists(tokens, full)).toBe(2);
		clock.t += 1500;
		expect(await gate.tokensFor('a')).toBe(3);
		expect(await client.redis.exists(tokens, full)).toBe(2);
		clock.t += 1;
		expect(await gate.tokensFor('a')).toBe(3);
		expect(await client.redis.exists(tokens, full)).toBe(0);
	});

	it('rejects take on a backend failure', async () => {
		const gate = createWebhookAdmission(client, {});
		client.redis.eval = async () => { throw new Error('connection lost'); };
		await expect(gate.take('a')).rejects.toThrow('connection lost');
	});
});

// The adapter's delivery calls the gate with the address it pinned and reads
// the awaited answer; a refusal ends the delivery before any request. Only a
// `false` from a gate or a budget refuses: one that rejects lets the delivery
// go, so a Redis outage fails open there.
describe('redis webhook controls in the adapter delivery', () => {
	let server;
	let port;
	let requests;
	let failFirst;

	beforeEach(async () => {
		requests = 0;
		failFirst = 0;
		server = createServer((req, res) => {
			requests++;
			req.resume();
			if (failFirst > 0) {
				failFirst--;
				res.statusCode = 500;
			}
			res.end('ok');
		});
		await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
		port = server.address().port;
	});
	afterEach(async () => {
		await new Promise((resolve) => server.close(resolve));
	});

	const config = (attempts) => ({
		url: 'http://127.0.0.1:' + port + '/hook', urlMode: 'off', retry: { attempts, initialDelayMs: 1, maxDelayMs: 1 }
	});

	it.each([
		['the Redis gate', () => createWebhookAdmission(mockRedisClient('delivery:'), { capacity: 1, refillPerSec: 0 })],
		['the in-process gate', () => inProcess.createWebhookAdmission({ capacity: 1, refillPerSec: 0 })]
	])('%s admits the first delivery to an address and refuses the next', async (_name, build) => {
		const admission = build();
		const first = await inProcess.deliverWebhook(config(1), 'orders', 'created', { id: 1 }, { admission });
		const second = await inProcess.deliverWebhook(config(1), 'orders', 'created', { id: 2 }, { admission });
		expect(first).toEqual({ ok: true });
		expect(second.ok).toBe(false);
		expect(second.attempts).toBe(0);
		expect(second.err.code).toBe('WEBHOOK_ADMISSION_DENIED');
		expect(requests).toBe(1);
		expect(await admission.tokensFor('127.0.0.1:' + port)).toBe(0);
	});

	it('delivers when the Redis gate cannot answer', async () => {
		const client = mockRedisClient('delivery-down:');
		const admission = createWebhookAdmission(client, { capacity: 1, refillPerSec: 0 });
		client.redis.eval = async () => { throw new Error('connection lost'); };
		expect(await inProcess.deliverWebhook(config(1), 'orders', 'created', { id: 1 }, { admission })).toEqual({ ok: true });
		expect(requests).toBe(1);
	});

	it('retries when the Redis budget cannot answer', async () => {
		const client = mockRedisClient('budget-down:');
		const budget = createRetryBudget(client, { capacity: 1, refillPerSec: 0 });
		client.redis.eval = async () => { throw new Error('connection lost'); };
		failFirst = 1;
		expect(await inProcess.deliverWebhook(config(2), 'orders', 'created', { id: 1 }, { budget, key: 'hook-1' })).toEqual({ ok: true });
		expect(requests).toBe(2);
	});

	it('fast-fails while the Redis breaker holds the endpoint open', async () => {
		const breaker = createWebhookBreaker(mockRedisClient('delivery-breaker:'), { failureThreshold: 1, resetMs: 60000 });
		await breaker.failure(new Error('down'), 'hook-1');
		const outcome = await inProcess.deliverWebhook(config(1), 'orders', 'created', { id: 1 }, { breaker, key: 'hook-1' });
		expect(outcome.ok).toBe(false);
		expect(outcome.attempts).toBe(0);
		expect(outcome.err.code).toBe('WEBHOOK_CIRCUIT_OPEN');
		expect(requests).toBe(0);
	});

	// The published peer's deliverWebhook predates the probe-release contract.
	it.skipIf(typeof inProcess.createWebhookBreaker().guard() !== 'function')('releases a Redis breaker probe when admission denies delivery before the first attempt', async () => {
		const client = mockRedisClient('delivery-probe:');
		const breaker = createWebhookBreaker(client, { failureThreshold: 1, resetMs: 0 });
		const admission = createWebhookAdmission(client, { capacity: 1, refillPerSec: 0 });
		const address = '127.0.0.1:' + port;
		await breaker.failure(new Error('down'), 'hook-1');
		expect(await admission.take(address)).toBe(true);
		const hooks = { admission, breaker, key: 'hook-1' };

		const denied = await inProcess.deliverWebhook(config(1), 'orders', 'created', { id: 1 }, hooks);

		expect(denied).toMatchObject({ ok: false, attempts: 0, err: { code: 'WEBHOOK_ADMISSION_DENIED' } });
		expect(requests).toBe(0);
		expect(breaker.stateOf('hook-1')).toBe('broken');
		expect(Number(await client.redis.get(client.key('whbreaker:fail:hook-1')))).toBe(1);

		await admission.reset(address);
		expect(await inProcess.deliverWebhook(config(1), 'orders', 'created', { id: 2 }, hooks)).toEqual({ ok: true });
		expect(requests).toBe(1);
		expect(breaker.stateOf('hook-1')).toBe('healthy');
	});
});

describe('webhook control key normalization and prefix escaping', () => {
	it.each([0, false, NaN, '', null, undefined])('maps falsy key %p onto the default empty slot like the adapter controls', async (falsyKey) => {
		const client = mockRedisClient('falsy:');
		const redisBudget = createRetryBudget(client, { capacity: 1, refillPerSec: 0 });
		const memBudget = inProcess.createRetryBudget({ capacity: 1, refillPerSec: 0 });
		expect(await redisBudget.take(falsyKey)).toBe(memBudget.take(falsyKey));
		expect(await redisBudget.tokensFor('')).toBe(memBudget.tokensFor(''));
		expect(await redisBudget.take('')).toBe(memBudget.take(''));

		const redisBreaker = createWebhookBreaker(client, { failureThreshold: 1, resetMs: 60000 });
		const memBreaker = inProcess.createWebhookBreaker({ failureThreshold: 1, resetMs: 60000 });
		await redisBreaker.failure(new Error('down'), falsyKey);
		memBreaker.failure(new Error('down'), falsyKey);
		expect(redisBreaker.stateOf('')).toBe(memBreaker.stateOf(''));
		expect(redisBreaker.stateOf(falsyKey)).toBe('broken');
		await redisBreaker.reset(falsyKey);
		expect(redisBreaker.stateOf('')).toBe('healthy');
	});

	it('escapes glob metacharacters in the client key prefix during breaker reset()', async () => {
		const client = mockRedisClient('tenant[a-z]*?:');
		const breaker = createWebhookBreaker(client, { failureThreshold: 2, resetMs: 60000 });
		await breaker.failure(new Error('down'), 'ep');
		const bystanderKey = 'tenantaXX:whbreaker:fail:ep';
		await client.redis.set(bystanderKey, '1');
		await breaker.reset();
		expect(await client.redis.get(client.key('whbreaker:fail:ep'))).toBeNull();
		expect(await client.redis.get(bystanderKey)).toBe('1');
	});
});
