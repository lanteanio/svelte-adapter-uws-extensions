import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createLeader } from '../../src/redis/leader.js';
import { createMetrics } from '../../src/prometheus/index.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { EXTENSIONS_ERROR_IDS } from '../../src/error-registry.js';
import { captureRegistered } from '../helpers/diagnostic-line.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/** Wait until `pred()` returns truthy, polling `intervalMs` up to `timeoutMs`. */
async function waitFor(pred, { intervalMs = 5, timeoutMs = 1000 } = {}) {
	const deadline = Date.now() + timeoutMs;
	while (Date.now() < deadline) {
		if (pred()) return;
		await sleep(intervalMs);
	}
	throw new Error('waitFor: timed out');
}

describe('redis leader', () => {
	let client;
	let leaders;

	beforeEach(() => {
		client = mockRedisClient('app:');
		leaders = [];
	});

	afterEach(async () => {
		for (const l of leaders) await l.stop();
	});

	function track(l) {
		leaders.push(l);
		return l;
	}

	describe('construction', () => {
		it('requires a redis client', () => {
			expect(() => createLeader(null)).toThrow(/client/);
			expect(() => createLeader({})).toThrow(/client/);
		});

		it('rejects invalid options', () => {
			expect(() => createLeader(client, { key: '' })).toThrow(/key/);
			expect(() => createLeader(client, { instanceId: '' })).toThrow(/instanceId/);
			expect(() => createLeader(client, { leaseMs: 0 })).toThrow(/leaseMs/);
			expect(() => createLeader(client, { renewMs: 0 })).toThrow(/renewMs/);
			expect(() => createLeader(client, { leaseMs: 100, renewMs: 100 })).toThrow(/renewMs must be < leaseMs/);
			expect(() => createLeader(client, { leaseMs: 100, renewMs: 200 })).toThrow(/renewMs must be < leaseMs/);
			expect(() => createLeader(client, { onError: 'nope' })).toThrow(/onError/);
			expect(() => createLeader(client, { mapKey: 'nope' })).toThrow(/mapKey/);
		});

		it('returns the public API shape', () => {
			const l = track(createLeader(client));
			expect(typeof l.isLeader).toBe('function');
			expect(typeof l.currentLeader).toBe('function');
			expect(typeof l.stop).toBe('function');
			expect(typeof l.instanceId).toBe('string');
			expect(l.instanceId.length).toBeGreaterThan(0);
			expect(typeof l.key).toBe('string');
			expect(l.key).toBe('app:leader');
		});

		it('honors a custom instanceId', () => {
			const l = track(createLeader(client, { instanceId: 'worker-7' }));
			expect(l.instanceId).toBe('worker-7');
		});

		it('honors a custom key', () => {
			const l = track(createLeader(client, { key: 'cron:nightly' }));
			expect(l.key).toBe('app:cron:nightly');
		});

		it('isLeader() is false synchronously at construction (acquire is async)', () => {
			const l = track(createLeader(client));
			expect(l.isLeader()).toBe(false);
		});
	});

	describe('single-worker acquire / renew / stop', () => {
		it('acquires within one tick and isLeader() flips true', async () => {
			const l = track(createLeader(client, { leaseMs: 600, renewMs: 200 }));
			await waitFor(() => l.isLeader());
			expect(l.isLeader()).toBe(true);
			expect(await client.redis.get('app:leader')).toBe(l.instanceId);
		});

		it('renews periodically while held', async () => {
			const m = createMetrics();
			const l = track(createLeader(client, { leaseMs: 600, renewMs: 60, metrics: m }));
			await waitFor(() => l.isLeader());

			// Wait long enough for at least 3 renewal ticks.
			await sleep(250);

			const out = m.serialize();
			const match = out.match(/leader_renewals_total\{key_class="all"\}\s+(\d+)/);
			expect(match).not.toBeNull();
			expect(Number(match[1])).toBeGreaterThanOrEqual(2);
		});

		it('stop() releases the lease with a short-lived clean-release marker', async () => {
			const l = createLeader(client, { leaseMs: 600, renewMs: 60 });
			await waitFor(() => l.isLeader());
			expect(await client.redis.get('app:leader')).toBe(l.instanceId);

			await l.stop();

			expect(l.isLeader()).toBe(false);
			expect(await client.redis.get('app:leader')).toBe('');
			expect(await l.currentLeader()).toBe(null);
		});

		it('stop() is idempotent', async () => {
			const l = createLeader(client, { leaseMs: 600, renewMs: 60 });
			await waitFor(() => l.isLeader());

			await l.stop();
			await l.stop();
			await l.stop();
			expect(l.isLeader()).toBe(false);
		});

		it('stop() before first acquire completes still resolves cleanly', async () => {
			const l = createLeader(client, { leaseMs: 600, renewMs: 60 });
			await l.stop();
			expect(l.isLeader()).toBe(false);
		});
	});

	it('runs a cron job whose claim Redis refuses, reports it once per streak and leaves no note', async () => {
		const onError = vi.fn();
		const l = track(createLeader(client, { leaseMs: 600, renewMs: 200, onError }));
		await waitFor(() => l.isLeader());
		const cron = l.isLeader[Symbol.for('svelte-realtime.cron-slots.v1')];
		cron.onLead = () => {};
		const send = client.redis.eval;
		const refuse = async (...args) => {
			if (args[0].includes('LEADER_CLAIM')) throw new Error('NOPERM');
			return send.apply(client.redis, args);
		};
		const sink = captureRegistered();
		try {
			client.redis.eval = refuse;
			expect(await cron.claim('jobs/a', 60_000, false)).toBe(true);
			expect(await cron.claim('jobs/a', 120_000, false)).toBe(true);
			expect(sink.ids()).toEqual([EXTENSIONS_ERROR_IDS.LEADER_CLAIM]);
			expect(onError).toHaveBeenCalledTimes(2);
			client.redis.eval = send;
			expect(await cron.claim('jobs/a', 180_000, false)).toBe(true);
			client.redis.eval = refuse;
			await cron.claim('jobs/a', 240_000, false);
			expect(sink.ids()).toHaveLength(2);
		} finally {
			sink.stop();
			client.redis.eval = send;
		}
		await l.stop();
		expect(await client.redis.get('app:leader:handover')).toBeNull();
	});

	describe('multi-worker mutual exclusion', () => {
		it('only one of two workers holds leadership at any moment', async () => {
			const a = track(createLeader(client, { instanceId: 'a', leaseMs: 600, renewMs: 60 }));
			const b = track(createLeader(client, { instanceId: 'b', leaseMs: 600, renewMs: 60 }));

			await waitFor(() => a.isLeader() || b.isLeader());

			// Sample several times - mutual exclusion is the invariant.
			for (let i = 0; i < 5; i++) {
				expect(a.isLeader() && b.isLeader()).toBe(false);
				await sleep(20);
			}

			expect(await a.currentLeader()).toBe(a.isLeader() ? 'a' : 'b');
		});

		it('the loser becomes leader after the winner stops', async () => {
			const a = track(createLeader(client, { instanceId: 'a', leaseMs: 600, renewMs: 30 }));
			const b = track(createLeader(client, { instanceId: 'b', leaseMs: 600, renewMs: 30 }));

			await waitFor(() => a.isLeader() || b.isLeader());

			const winner = a.isLeader() ? a : b;
			const loser = winner === a ? b : a;
			expect(loser.isLeader()).toBe(false);

			await winner.stop();

			// Loser's next renew-tick (within ~30ms) sees the empty key and
			// acquires.
			await waitFor(() => loser.isLeader(), { timeoutMs: 500 });
			expect(loser.isLeader()).toBe(true);
		});
	});

	describe('lease expiry', () => {
		// The renew loop refreshes the lease through the eval compare-and-pexpire
		// script and PEXPIRE, both of which the mock keeps TTL-inert, so a healthy
		// leader's key never lapses here on wall-clock timing. Cross-worker
		// expiry-then-handoff is exercised end-to-end in the integration suite
		// where real Redis enforces TTL. Here we cover the self-healing recovery
		// path deterministically: we simulate the lease vanishing by DELETING the
		// key (rather than sleeping past a modeled PX, which would be wall-clock
		// timing dependent), the renewal loop notices via the compare-and-pexpire
		// script returning 0, transitions to non-leader, then re-acquires next tick.
		it('leader re-acquires on its next tick once the lease key is gone', async () => {
			const l = track(createLeader(client, { leaseMs: 600, renewMs: 30 }));
			await waitFor(() => l.isLeader());

			await client.redis.del('app:leader');

			// One tick observes the missing key (renew returns 0,
			// _isLeader flips false), the next tick re-acquires via SET NX.
			await sleep(120);
			expect(l.isLeader()).toBe(true);
			expect(await client.redis.get('app:leader')).toBe(l.instanceId);
		});
	});

	describe('redis failure', () => {
		it('isLeader() flips false on first renewal failure and onError fires', async () => {
			const errors = [];
			const l = track(createLeader(client, {
				leaseMs: 600,
				renewMs: 50,
				onError: (err) => errors.push(err)
			}));
			await waitFor(() => l.isLeader());

			client.redis.eval = async () => { throw new Error('redis down'); };

			await waitFor(() => !l.isLeader(), { timeoutMs: 500 });
			expect(l.isLeader()).toBe(false);
			expect(errors.length).toBeGreaterThanOrEqual(1);
			expect(errors[0].message).toBe('redis down');
		});

		it('names the failing step, renew or acquire, on the tick diagnostic', async () => {
			const lines = [];
			const warn = console.warn;
			const error = console.error;
			console.warn = (line) => lines.push(String(line));
			console.error = (line) => lines.push(String(line));
			try {
				const l = track(createLeader(client, { leaseMs: 600, renewMs: 50, onError: () => {} }));
				await waitFor(() => l.isLeader());

				const failEval = async () => { throw new Error('tick down'); };
				client.redis.eval = failEval;
				client.redis.evalsha = failEval;
				await waitFor(() => !l.isLeader(), { timeoutMs: 500 });
				// Inside the confirmed lease a retry still renews; afterwards it acquires.
				await waitFor(() => lines.some((line) => line.includes('"operation":"acquire"')), { timeoutMs: 2000 });
			} finally {
				console.warn = warn;
				console.error = error;
			}
			const operations = lines
				.filter((line) => line.includes('event=redis.leader.tick.failed'))
				.map((line) => JSON.parse(line.slice(line.indexOf('{'))).attributes.operation);
			expect(operations[0]).toBe('renew');
			expect(operations.slice(1)).toContain('acquire');
			expect(new Set(operations)).toEqual(new Set(['renew', 'acquire']));
		});

		it('renewal-interval errors do not throw out of the worker', async () => {
			// If a setInterval callback rejects synchronously, vitest sees
			// an unhandled rejection. We assert the run completes normally.
			const l = track(createLeader(client, { leaseMs: 600, renewMs: 30 }));
			await waitFor(() => l.isLeader());
			client.redis.eval = async () => { throw new Error('boom'); };
			client.redis.set = async () => { throw new Error('boom-set'); };

			await sleep(150);
			// Surviving the sleep without an unhandled rejection is the test.
			expect(l.isLeader()).toBe(false);
		});

		it('on Redis recovery, normal acquire resumes', async () => {
			const l = track(createLeader(client, { leaseMs: 400, renewMs: 30 }));
			await waitFor(() => l.isLeader());

			const origEval = client.redis.eval;
			const origSet = client.redis.set;
			client.redis.eval = async () => { throw new Error('down'); };
			client.redis.set = async () => { throw new Error('down'); };

			await waitFor(() => !l.isLeader(), { timeoutMs: 500 });

			// Recover the connection and clear the stale key. The renew path is
			// TTL-inert in the mock, so we delete the key to stand in for the
			// server-side TTL expiry deterministically (rather than on wall time).
			client.redis.eval = origEval;
			client.redis.set = origSet;
			await client.redis.del('app:leader');

			await waitFor(() => l.isLeader(), { timeoutMs: 1000 });
			expect(l.isLeader()).toBe(true);
		});

		it('onError listener that throws does not crash the renewal loop', async () => {
			const l = track(createLeader(client, {
				leaseMs: 600,
				renewMs: 30,
				onError: () => { throw new Error('listener buggy'); }
			}));
			await waitFor(() => l.isLeader());

			client.redis.eval = async () => { throw new Error('boom'); };

			await sleep(120);
			// The renewal loop survived a throwing listener.
			expect(l.isLeader()).toBe(false);
		});
	});

	describe('currentLeader()', () => {
		it.each(['rack:1:abcdef0123456789', 'rack:0123456789abcdef0123456789abcdef'])(
			'keeps the original id %s when a replacement starts before the old lease expires', async instanceId => {
			await client.redis.set('app:leader', instanceId, 'PX', 30000);
			const next = track(createLeader(client, { instanceId, leaseMs: 600, renewMs: 60 }));
			expect(await next.currentLeader()).toBe(instanceId);
			await next.stop();
			expect(await client.redis.get('app:leader')).toBe(instanceId);
		});

		it('returns the owner instanceId when held', async () => {
			const l = track(createLeader(client, { instanceId: 'owner-1', leaseMs: 600, renewMs: 60 }));
			await waitFor(() => l.isLeader());

			expect(await l.currentLeader()).toBe('owner-1');
		});

		it('returns null when unowned', async () => {
			const l = track(createLeader(client));
			// Don't wait for acquire; just delete the key.
			await client.redis.del('app:leader');
			expect(await l.currentLeader()).toBe(null);
		});

		it('returns null and calls onError on Redis failure', async () => {
			const errors = [];
			const l = track(createLeader(client, { onError: (err) => errors.push(err) }));
			client.redis.get = async () => { throw new Error('get failed'); };

			const sink = captureRegistered();
			try {
				expect(await l.currentLeader()).toBe(null);
			} finally {
				sink.stop();
			}
			expect(errors.length).toBe(1);
			expect(sink.ids()).toEqual([EXTENSIONS_ERROR_IDS.LEADER_READ_CURRENT]);
		});

		it('reports a failed lease release on stop and still steps down', async () => {
			const l = track(createLeader(client, { leaseMs: 60_000, renewMs: 30_000 }));
			await waitFor(() => l.isLeader());
			client.redis.eval = async () => { throw new Error('release failed'); };

			const sink = captureRegistered();
			try {
				await l.stop();
			} finally {
				sink.stop();
			}
			expect(l.isLeader()).toBe(false);
			expect(sink.ids()).toEqual([EXTENSIONS_ERROR_IDS.LEADER_RELEASE]);
		});
	});

	describe('after one lost renewal', () => {
		let breaker, evals;
		const claims = () => evals.mock.calls.filter(([script]) => script.includes('LEADER_ACQUIRE')).length;

		beforeEach(() => {
			vi.useFakeTimers();
			setRuntimeEnv({ clock: { monotonic: () => Date.now() } });
			breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60_000 });
		});

		afterEach(async () => {
			for (const l of leaders) await l.stop();
			breaker.destroy();
			resetRuntimeEnv();
			vi.useRealTimers();
		});

		async function loseOneRenewal(renewMs = 100) {
			const l = track(createLeader(client, { leaseMs: 300, renewMs, breaker, onError() {} }));
			await vi.advanceTimersByTimeAsync(0);
			expect(l.isLeader()).toBe(true);
			breaker.failure(new Error('another store failed'));
			vi.spyOn(client.redis, 'evalsha').mockRejectedValueOnce(new Error('connection lost'));
			vi.spyOn(client.redis, 'eval').mockRejectedValueOnce(new Error('connection lost'));
			await vi.advanceTimersByTimeAsync(renewMs);
			expect(l.isLeader()).toBe(false);
			vi.restoreAllMocks();
			evals = vi.spyOn(client.redis, 'eval');
			return l;
		}

		it('leads again on the next tick by extending its own lease, even with an open breaker', async () => {
			const l = await loseOneRenewal();
			await vi.advanceTimersByTimeAsync(100);
			expect(l.isLeader()).toBe(true);
			expect(claims()).toBe(0);
			expect(breaker.state).toBe('broken');
		});

		it('claims a lease that vanished meanwhile on the same tick', async () => {
			const l = await loseOneRenewal();
			await client.redis.del('app:leader');
			await vi.advanceTimersByTimeAsync(100);
			expect(l.isLeader()).toBe(true);
			expect(breaker.state).toBe('broken');
		});

		it('claims a lease that ended before the next tick without waiting for the breaker', async () => {
			const l = await loseOneRenewal(200);
			await client.redis.del('app:leader');
			await vi.advanceTimersByTimeAsync(200);
			expect(await client.redis.get('app:leader')).toBe(l.instanceId);
			await vi.advanceTimersByTimeAsync(300);
			expect(l.isLeader()).toBe(true);
			expect(breaker.state).toBe('broken');
		});

		it('continues contending without taking a lease held by another worker', async () => {
			const l = await loseOneRenewal();
			await client.redis.del('app:leader');
			await client.redis.set('app:leader', 'other', 'PX', 60_000);
			await vi.advanceTimersByTimeAsync(400);
			expect(l.isLeader()).toBe(false);
			expect(await client.redis.get('app:leader')).toBe('other');
			evals.mockClear();
			await vi.advanceTimersByTimeAsync(400);
			expect(claims()).toBeGreaterThan(0);
			expect(await client.redis.get('app:leader')).toBe('other');
			expect(breaker.state).toBe('broken');
		});

		it('recovers from sustained Redis failures while another store holds the circuit open', async () => {
			const l = await loseOneRenewal(100);
			const evalsha = vi.spyOn(client.redis, 'evalsha').mockRejectedValue(new Error('still down'));
			const evalSpy = vi.spyOn(client.redis, 'eval').mockRejectedValue(new Error('still down'));
			await vi.advanceTimersByTimeAsync(400);
			expect(l.isLeader()).toBe(false);
			evalsha.mockRestore();
			evalSpy.mockRestore();
			await vi.advanceTimersByTimeAsync(100);
			expect(await client.redis.get('app:leader')).toBe(l.instanceId);
			await vi.advanceTimersByTimeAsync(300);
			expect(l.isLeader()).toBe(true);
			expect(breaker.state).toBe('broken');
		});

		it('extends its own live key when an unanswered renewal outlived the local deadline', async () => {
			const l = await loseOneRenewal(200);
			await client.redis.set('app:leader', l.instanceId, 'PX', 60_000);
			evals.mockClear();
			await vi.advanceTimersByTimeAsync(200);
			expect(l.isLeader()).toBe(true);
			expect(claims()).toBe(0);
			expect(breaker.state).toBe('broken');
		});

		it('reclaims its own live key after a renewal reply arrives past the local deadline', async () => {
			const l = track(createLeader(client, { leaseMs: 300, renewMs: 100, breaker, onError() {} }));
			await vi.advanceTimersByTimeAsync(0);
			expect(l.isLeader()).toBe(true);
			breaker.failure(new Error('another store failed'));
			const origEval = client.redis.eval.bind(client.redis);
			vi.spyOn(client.redis, 'eval').mockImplementationOnce(async (...args) => {
				// Simulate a slow command that reaches Redis late (extending the key
				// to t = 550) and returns its reply after the local deadline (t = 400).
				await new Promise(resolve => setTimeout(resolve, 150));
				const res = await origEval(...args);
				await new Promise(resolve => setTimeout(resolve, 200));
				return res;
			});
			evals = client.redis.eval;
			await vi.advanceTimersByTimeAsync(450);
			expect(l.isLeader()).toBe(false);
			await vi.advanceTimersByTimeAsync(100);
			expect(l.isLeader()).toBe(true);
			expect(claims()).toBe(0);
			expect(breaker.state).toBe('broken');
		});
	});

	describe('breaker integration', () => {
		it('reports renewal failure and steps down without charging the acquisition breaker', async () => {
			vi.useFakeTimers();
			setRuntimeEnv({ clock: { monotonic: () => Date.now() } });
			const breaker = createCircuitBreaker({ failureThreshold: 5 });
			const onError = vi.fn();
			const l = track(createLeader(client, { leaseMs: 600, renewMs: 30, breaker, onError }));
			try {
				await vi.advanceTimersByTimeAsync(0);
				expect(l.isLeader()).toBe(true);
				client.redis.eval = async () => { throw new Error('down'); };
				await vi.advanceTimersByTimeAsync(30);
				expect(l.isLeader()).toBe(false);
				expect(onError).toHaveBeenCalledOnce();
				expect(breaker.failures).toBe(0);
			} finally {
				await l.stop();
				breaker.destroy();
				resetRuntimeEnv();
				vi.useRealTimers();
			}
		});

	});

	describe('metrics', () => {
		it('emits leader_acquired_total on initial acquire', async () => {
			const m = createMetrics();
			const l = track(createLeader(client, { leaseMs: 600, renewMs: 60, metrics: m }));
			await waitFor(() => l.isLeader());

			const out = m.serialize();
			expect(out).toMatch(/leader_acquired_total\{key_class="all"\} 1/);
		});

		it('emits leader_lost_total on transition to non-leader', async () => {
			const m = createMetrics();
			const l = track(createLeader(client, { leaseMs: 600, renewMs: 30, metrics: m }));
			await waitFor(() => l.isLeader());

			client.redis.eval = async () => { throw new Error('down'); };
			await waitFor(() => !l.isLeader(), { timeoutMs: 500 });

			const out = m.serialize();
			expect(out).toMatch(/leader_lost_total\{key_class="all"\} 1/);
		});

		it('mapKey controls the key_class label', async () => {
			const m = createMetrics();
			const l = track(createLeader(client, {
				key: 'cron:nightly',
				leaseMs: 600,
				renewMs: 60,
				metrics: m,
				mapKey: () => 'cron'
			}));
			await waitFor(() => l.isLeader());

			const out = m.serialize();
			expect(out).toMatch(/leader_acquired_total\{key_class="cron"\} 1/);
		});
	});

	describe('monotonic lease deadline, bounded ticks, and concurrent stop', () => {
		afterEach(() => {
			resetRuntimeEnv();
			vi.useRealTimers();
		});

		it('isLeader() flips false synchronously once the monotonic lease deadline elapses', async () => {
			let mono = 1000;
			setRuntimeEnv({ clock: { monotonic: () => mono } });
			const l = track(createLeader(client, { leaseMs: 300, renewMs: 100 }));
			await waitFor(() => l.isLeader());
			expect(l.isLeader()).toBe(true);

			// Simulate a GC pause / event-loop stall past leaseMs without any timer firing.
			mono += 300;
			expect(l.isLeader()).toBe(false);
		});

		it('rejects a late acquire or renew reply that arrives after the monotonic lease deadline', async () => {
			let mono = 1000;
			setRuntimeEnv({ clock: { monotonic: () => mono } });

			let resolveAcquire;
			const origEval0 = client.redis.eval.bind(client.redis);
			client.redis.eval = (...args) => new Promise((resolve) => {
				resolveAcquire = () => resolve(origEval0(...args));
			});

			const l = track(createLeader(client, { leaseMs: 300, renewMs: 100 }));
			// Slow RTT past leaseMs before Redis reply returns.
			mono += 350;
			resolveAcquire();
			await sleep(20);
			expect(l.isLeader()).toBe(false);

			// Now allow normal acquire, then stall renewal past leaseMs.
			client.redis.eval = origEval0;
			await l.stop();
			vi.useFakeTimers();
			mono = 5000;
			let resolveRenew;
			const origEval = client.redis.eval.bind(client.redis);
			const origEvalsha = client.redis.evalsha.bind(client.redis);
			client.redis.eval = (...args) => {
				if (String(args[0]).includes('PEXPIRE')) {
					return new Promise((resolve) => { resolveRenew = () => resolve(origEval(...args)); });
				}
				return origEval(...args);
			};
			client.redis.evalsha = (...args) => origEvalsha(...args);
			try {
				const m = createMetrics();
				const l2 = track(createLeader(client, { key: 'renew-late', leaseMs: 300, renewMs: 100, metrics: m }));
				for (let i = 0; i < 6; i++) await Promise.resolve();
				expect(l2.isLeader()).toBe(true);

				// Start renewal tick, stall past leaseMs, then resolve with 1.
				vi.advanceTimersByTime(100);
				for (let i = 0; i < 4; i++) await Promise.resolve();
				expect(typeof resolveRenew).toBe('function');
				mono += 350;
				resolveRenew();
				for (let i = 0; i < 6; i++) await Promise.resolve();
				expect(l2.isLeader()).toBe(false);
				expect(m.serialize()).toMatch(/leader_lost_total\{key_class="all"\} 1/);
			} finally {
				client.redis.eval = origEval;
				client.redis.evalsha = origEvalsha;
			}
		});

		it('drops overlapping interval ticks during a Redis stall without a burst storm on recovery', async () => {
			vi.useFakeTimers();
			let acquireCalls = 0;
			let renewCalls = 0;
			let resolveFirst;
			const origEval = client.redis.eval.bind(client.redis);
			client.redis.eval = (...args) => {
				if (String(args[0]).includes('LEADER_ACQUIRE')) {
					acquireCalls++;
					if (acquireCalls === 1) {
						return new Promise((resolve) => { resolveFirst = () => resolve(origEval(...args)); });
					}
				} else if (String(args[0]).includes('PEXPIRE')) {
					renewCalls++;
				}
				return origEval(...args);
			};

			const l = track(createLeader(client, { leaseMs: 3000, renewMs: 50 }));
			expect(acquireCalls).toBe(1);
			// Advance through 20 missed intervals while the first tick is stalled.
			vi.advanceTimersByTime(1000);
			expect(acquireCalls).toBe(1);

			// Unblock the first tick: no queued backlog of ticks should burst immediately.
			resolveFirst();
			await vi.advanceTimersByTimeAsync(0);
			expect(l.isLeader()).toBe(true);
			expect(acquireCalls).toBe(1);
			expect(renewCalls).toBe(0);
			await vi.advanceTimersByTimeAsync(50);
			expect(renewCalls).toBe(1);
			client.redis.eval = origEval;
			await l.stop();
		});

		it('concurrent stop() calls share the same teardown promise', async () => {
			const l = createLeader(client, { leaseMs: 600, renewMs: 60 });
			await waitFor(() => l.isLeader());

			let resolveRelease;
			const origEval = client.redis.eval.bind(client.redis);
			client.redis.eval = (...args) => new Promise((resolve) => {
				resolveRelease = () => resolve(origEval(...args));
			});

			let secondDone = false;
			const p1 = l.stop();
			const rawP2 = l.stop();
			expect(rawP2).toBe(p1);
			const p2 = rawP2.then(() => { secondDone = true; });
			await sleep(20);
			// Second caller must NOT resolve before release finishes.
			expect(secondDone).toBe(false);
			expect(l.isLeader()).toBe(false);

			resolveRelease();
			await Promise.all([p1, p2]);
			expect(secondDone).toBe(true);
		});

		it('stop() during an in-flight acquire or renew releases the Redis key and does not emit leader_lost_total', async () => {
			// Case 1: stop() while initial acquire script is in-flight.
			let resolveAcquire;
			const origEval1 = client.redis.eval.bind(client.redis);
			let interceptedAcq = false;
			client.redis.eval = (...args) => {
				if (!interceptedAcq && String(args[0]).includes('LEADER_ACQUIRE')) {
					interceptedAcq = true;
					return new Promise((resolve) => { resolveAcquire = () => resolve(origEval1(...args)); });
				}
				return origEval1(...args);
			};
			const m1 = createMetrics();
			const l1 = createLeader(client, { key: 'stop-acq', leaseMs: 600, renewMs: 100, metrics: m1 });
			const stop1 = l1.stop();
			expect(l1.isLeader()).toBe(false);
			resolveAcquire();
			await stop1;
			expect(await client.redis.get('app:stop-acq')).toBe('');
			expect(await l1.currentLeader()).toBeNull();
			expect(m1.serialize()).not.toMatch(/leader_lost_total\{/);

			// Case 2: stop() while renewal LEASE_RENEW_SCRIPT is in-flight.
			client.redis.eval = origEval1;
			vi.useFakeTimers();
			const m2 = createMetrics();
			const l2 = createLeader(client, { key: 'stop-ren', leaseMs: 600, renewMs: 100, metrics: m2 });
			for (let i = 0; i < 6; i++) await Promise.resolve();
			expect(l2.isLeader()).toBe(true);

			let resolveRenew;
			const origEval = client.redis.eval.bind(client.redis);
			let intercepted = false;
			client.redis.eval = (...args) => {
				if (!intercepted && String(args[0]).includes('PEXPIRE')) {
					intercepted = true;
					return new Promise((resolve) => { resolveRenew = () => resolve(origEval(...args)); });
				}
				return origEval(...args);
			};
			try {
				vi.advanceTimersByTime(100);
				for (let i = 0; i < 4; i++) await Promise.resolve();
				const stop2 = l2.stop();
				expect(l2.isLeader()).toBe(false);
				resolveRenew();
				await stop2;
				expect(await client.redis.get('app:stop-ren')).toBe('');
				expect(await l2.currentLeader()).toBeNull();
				expect(m2.serialize()).not.toMatch(/leader_lost_total\{/);
			} finally {
				client.redis.eval = origEval;
			}
		});

		it('post-stall tick drops stale leadership, emits leader_lost_total, and claims the key at once but leads a lease later', async () => {
			vi.useFakeTimers();
			let mono = 1000;
			setRuntimeEnv({ clock: { monotonic: () => mono } });
			const m = createMetrics();
			const l = track(createLeader(client, { key: 'post-stall', leaseMs: 300, renewMs: 100, metrics: m }));
			for (let i = 0; i < 6; i++) await Promise.resolve();
			expect(l.isLeader()).toBe(true);

			// Expire the lease in Redis and advance monotonic clock past leaseDeadline.
			await client.redis.del('app:post-stall');
			mono += 500;
			expect(l.isLeader()).toBe(false);

			// Next tick should record the loss and re-acquire in the same tick.
			vi.advanceTimersByTime(100);
			for (let i = 0; i < 8; i++) await Promise.resolve();
			expect(await client.redis.get('app:post-stall')).toBe(l.instanceId);
			// Another worker may have led during the stall.
			mono += 290;
			expect(l.isLeader()).toBe(false);
			vi.advanceTimersByTime(100);
			for (let i = 0; i < 8; i++) await Promise.resolve();
			mono += 10;
			expect(l.isLeader()).toBe(true);
			const out = m.serialize();
			expect(out).toMatch(/leader_lost_total\{key_class="all"\} 1/);
			expect(out).toMatch(/leader_acquired_total\{key_class="all"\} 2/);
		});

		it('recovers immediately on the next tick instead of self-locking out after an unanswered initial acquire', async () => {
			vi.useFakeTimers();
			setRuntimeEnv({ clock: { monotonic: () => Date.now() } });
			const origEval = client.redis.eval.bind(client.redis);
			let first = true;
			client.redis.eval = async (...args) => {
				if (first && String(args[0]).includes('LEADER_ACQUIRE')) {
					first = false;
					// Redis writes our key, then the reply is lost on the wire.
					await origEval(...args);
					throw new Error('reply lost');
				}
				return origEval(...args);
			};

			const l = track(createLeader(client, { key: 'unanswered-acq', leaseMs: 30_000, renewMs: 100, onError() {} }));
			await vi.advanceTimersByTimeAsync(0);
			expect(l.isLeader()).toBe(false);
			expect(await client.redis.get('app:unanswered-acq')).toBe(l.instanceId);

			// Next tick must re-acquire our own unexpired lease via owner-aware Lua
			// rather than failing against our own instanceId for leaseMs.
			await vi.advanceTimersByTimeAsync(100);
			expect(l.isLeader()).toBe(true);
			client.redis.eval = origEval;
			await l.stop();
		});

		it('recovers without self-lockout when renewal fails past reclaimUntil while our own key is still live', async () => {
			vi.useFakeTimers();
			let mono = 1000;
			setRuntimeEnv({ clock: { monotonic: () => mono } });
			const l = track(createLeader(client, { key: 'past-reclaim', leaseMs: 300, renewMs: 100, onError() {} }));
			await vi.advanceTimersByTimeAsync(0);
			expect(l.isLeader()).toBe(true);

			const evalSpy = vi.spyOn(client.redis, 'eval').mockRejectedValue(new Error('transient outage'));
			// Advance the local monotonic clock past reclaimUntil while the Redis key's
			// server TTL (300 ms) is still live.
			mono += 500;
			await vi.advanceTimersByTimeAsync(100);
			expect(l.isLeader()).toBe(false);
			expect(await client.redis.get('app:past-reclaim')).toBe(l.instanceId);

			// Redis recovers while our own key is still present.
			evalSpy.mockRestore();
			await vi.advanceTimersByTimeAsync(100);
			expect(l.isLeader()).toBe(false);
			mono += 290;
			await vi.advanceTimersByTimeAsync(100);
			mono += 10;
			expect(l.isLeader()).toBe(true);
			await l.stop();
		});

		it('stop() releases an owned lease even when _isLeader is false after a transient renewal error or unanswered acquire', async () => {
			vi.useFakeTimers();
			setRuntimeEnv({ clock: { monotonic: () => Date.now() } });

			// Case 1: transient renewal error flipped _isLeader to false while key is still ours.
			const l1 = createLeader(client, { key: 'stop-after-err', leaseMs: 30_000, renewMs: 100, onError() {} });
			await vi.advanceTimersByTimeAsync(0);
			expect(l1.isLeader()).toBe(true);

			const evalSpy = vi.spyOn(client.redis, 'eval').mockRejectedValueOnce(new Error('blip'));
			await vi.advanceTimersByTimeAsync(100);
			expect(l1.isLeader()).toBe(false);
			expect(await client.redis.get('app:stop-after-err')).toBe(l1.instanceId);

			evalSpy.mockRestore();
			await l1.stop();
			expect(await client.redis.get('app:stop-after-err')).toBe('');
			expect(await l1.currentLeader()).toBeNull();

			// Case 2: unanswered initial acquire wrote our key before rejecting.
			const origEval = client.redis.eval.bind(client.redis);
			let failedOnce = false;
			client.redis.eval = async (...args) => {
				if (!failedOnce && String(args[0]).includes('LEADER_ACQUIRE')) {
					failedOnce = true;
					await origEval(...args);
					throw new Error('reply lost');
				}
				return origEval(...args);
			};
			const l2 = createLeader(client, { key: 'stop-after-acq-err', leaseMs: 30_000, renewMs: 100, onError() {} });
			await vi.advanceTimersByTimeAsync(0);
			expect(l2.isLeader()).toBe(false);
			expect(await client.redis.get('app:stop-after-acq-err')).toBe(l2.instanceId);

			client.redis.eval = origEval;
			await l2.stop();
			expect(await client.redis.get('app:stop-after-acq-err')).toBe('');
			expect(await l2.currentLeader()).toBeNull();
		});
	});

	describe('a lease key that Redis loses early', () => {
		const slow = { leaseMs: 30_000, renewMs: 10_000 };

		beforeEach(() => {
			vi.useFakeTimers();
			setRuntimeEnv({ clock: { monotonic: () => Date.now(), wallEpoch: () => Date.now() } });
		});

		afterEach(async () => {
			for (const l of leaders) await l.stop();
			leaders = [];
			resetRuntimeEnv();
			vi.useRealTimers();
		});

		async function start(instanceId, options = slow) {
			const l = track(createLeader(client, { instanceId, onError() {}, ...options }));
			await vi.advanceTimersByTimeAsync(0);
			return l;
		}

		// Milliseconds until `next` leads. Fails if `old` ever leads at the same time.
		async function untilLeads(next, old, limit) {
			for (let ms = 0; ms <= limit; ms += 10) {
				if (next.isLeader()) {
					expect(old.isLeader()).toBe(false);
					return ms;
				}
				await vi.advanceTimersByTimeAsync(10);
			}
			return Infinity;
		}

		// Hold back what the workers send, by script and owner id.
		function intercept(script, instanceId, handle) {
			const origEval = client.redis.eval.bind(client.redis);
			client.redis.eval = (...args) => String(args[0]).includes(script) && args[3].startsWith(instanceId)
				? handle(() => origEval(...args))
				: origEval(...args);
			return () => { client.redis.eval = origEval; };
		}

		it('makes a follower that ticks first wait until the old leader has certainly stepped down', async () => {
			const a = await start('a');
			await vi.advanceTimersByTimeAsync(4_000);
			const b = await start('b');
			await vi.advanceTimersByTimeAsync(8_000);
			await client.redis.del('app:leader');

			await vi.advanceTimersByTimeAsync(2_000);
			expect(await b.currentLeader()).toBe('b');
			expect(a.isLeader()).toBe(true);
			expect(await untilLeads(b, a, 40_000)).toBe(30_000);
		});

		it('lets the leader take the lease back when its own renewal comes first', async () => {
			const a = await start('a');
			await vi.advanceTimersByTimeAsync(1_000);
			const b = await start('b');
			await vi.advanceTimersByTimeAsync(6_000);
			await client.redis.del('app:leader');
			await vi.advanceTimersByTimeAsync(3_000);
			expect(a.isLeader()).toBe(true);
			expect(await a.currentLeader()).toBe('a');
			await vi.advanceTimersByTimeAsync(30_000);
			expect(a.isLeader()).toBe(true);
			expect(b.isLeader()).toBe(false);
		});

		it.each([
			[30_000, 10_000, 4],
			[1_000, 600, 8],
			[1_000, 900, 8],
			[30_000, 29_990, 20]
		])('holds for leaseMs %i and renewMs %i without flooding Redis', async (leaseMs, renewMs, looks) => {
			const a = await start('a', { leaseMs, renewMs });
			await vi.advanceTimersByTimeAsync(leaseMs / 10);
			let sent = 0;
			intercept('LEADER_ACQUIRE', 'b', send => { sent++; return send(); });
			const b = await start('b', { leaseMs, renewMs });
			await vi.advanceTimersByTimeAsync(3 * renewMs);
			expect(a.isLeader()).toBe(true);
			expect(sent).toBeLessThanOrEqual(3 * looks);
			await client.redis.del('app:leader');
			expect(await untilLeads(b, a, 3 * leaseMs)).toBeGreaterThan(leaseMs - 50);
		});

		it.each([[30_000, 10_000], [900, 300], [1_000, 900]])(
			'replaces a crashed leader as soon as its lease ends (leaseMs %i, renewMs %i)', async (leaseMs, renewMs) => {
			const a = await start('a', { leaseMs, renewMs });
			intercept('PEXPIRE', 'a', async () => { throw new Error('gone'); });
			intercept('LEADER_ACQUIRE', 'a', async () => { throw new Error('gone'); });
			// The follower sees the lease end 3 ms before and after Redis does.
			intercept('LEADER_ACQUIRE', 'b', async send => {
				await new Promise(r => setTimeout(r, 3));
				const reply = await send();
				await new Promise(r => setTimeout(r, 3));
				return reply;
			});
			await vi.advanceTimersByTimeAsync(100);
			const b = await start('b', { leaseMs, renewMs });
			const waited = await untilLeads(b, a, 3 * leaseMs);
			expect(waited).toBeGreaterThanOrEqual(leaseMs - 100);
			expect(waited).toBeLessThanOrEqual(leaseMs * 1.06 + 50);
		});

		it.each([0.95, 1.05])('replaces a crashed leader on time when the Redis clock runs at %f times ours', async rate => {
			setRuntimeEnv({ clock: { monotonic: () => Date.now(), wallEpoch: () => Date.now() * rate } });
			const a = await start('a');
			intercept('PEXPIRE', 'a', async () => { throw new Error('gone'); });
			intercept('LEADER_ACQUIRE', 'a', async () => { throw new Error('gone'); });
			const b = await start('b');
			const waited = await untilLeads(b, a, 60_000);
			expect(waited).toBeGreaterThan(30_000 / rate + 1_750);
			expect(waited).toBeLessThan(30_000 / rate + 1_850);
		});

		it('does not lead next to a leader that is cut off from a Redis with a faster clock', async () => {
			setRuntimeEnv({ clock: { monotonic: () => Date.now(), wallEpoch: () => Date.now() * 1.05 } });
			const a = await start('a');
			intercept('PEXPIRE', 'a', () => new Promise(() => {}));
			const b = await start('b');
			leaders = [b];
			await vi.advanceTimersByTimeAsync(29_900);
			expect(a.isLeader()).toBe(true);
			expect(await b.currentLeader()).toBe('b');
			expect(await untilLeads(b, a, 5_000)).toBeLessThan(1_000);
		});

		it('waits when the follower could not look while the holder kept renewing', async () => {
			const a = await start('a');
			await vi.advanceTimersByTimeAsync(5_000);
			const b = await start('b');
			// Commands of b sit in the client's queue until its connection is back.
			const queued = [];
			const restore = intercept('LEADER_ACQUIRE', 'b', send => new Promise(r => queued.push(() => r(send()))));
			await vi.advanceTimersByTimeAsync(26_000);
			expect(a.isLeader()).toBe(true);
			await client.redis.del('app:leader');
			restore();
			for (const run of queued) run();
			await vi.advanceTimersByTimeAsync(0);
			expect(await b.currentLeader()).toBe('b');
			expect(await untilLeads(b, a, 40_000)).toBe(30_000);
		});

		it.each(['answered', 'lost'])('makes a former leader wait that comes back after another one took over (claim %s)', async claim => {
			const a = await start('a');
			const b = await start('b');
			const queued = [];
			const restore = intercept('PEXPIRE', 'a', send => new Promise(r => queued.push(() => r(send()))));
			await vi.advanceTimersByTimeAsync(36_000);
			expect(b.isLeader()).toBe(true);
			await client.redis.del('app:leader');
			restore();
			if (claim === 'lost') {
				let first = true;
				intercept('LEADER_ACQUIRE', 'a', async send => {
					const reply = await send();
					if (!first) return reply;
					first = false;
					throw new Error('reply lost');
				});
			}
			for (const run of queued) run();
			await vi.advanceTimersByTimeAsync(0);
			expect(await a.currentLeader()).toBe('a');
			expect(await untilLeads(a, b, 60_000)).toBeGreaterThanOrEqual(30_000);
		});

		it.each([false, true])('does not take its own value from an unanswered claim as proof that nobody else led (stops: %s)', async stops => {
			const often = { leaseMs: 30_000, renewMs: 3_000 };
			const a = await start('a', often);
			const b = await start('b', often);
			// The renewal at 3 s fails after 25 s, the ones after it at once.
			let wait = 25_000;
			const restore = intercept('PEXPIRE', 'a', () => new Promise((_, reject) => { setTimeout(() => reject(new Error('gone')), wait); wait = 0; }));
			await vi.advanceTimersByTimeAsync(34_000);
			expect(b.isLeader()).toBe(true);
			restore();
			intercept('PEXPIRE', 'b', () => new Promise(() => {}));
			leaders = [a];
			await client.redis.del('app:leader');
			const claim = intercept('LEADER_ACQUIRE', 'a', async send => { await send(); throw new Error('reply lost'); });
			await vi.advanceTimersByTimeAsync(3_000);
			claim();
			expect(await a.currentLeader()).toBe('a');
			if (stops) {
				await a.stop();
				expect(await client.redis.get('app:leader')).not.toBe('');
				return;
			}
			expect(await untilLeads(a, b, 60_000)).toBeGreaterThanOrEqual(29_000);
		});

		it('does not take the key back beside a successor it has seen when the key is lost again', async () => {
			const a = await start('a');
			await vi.advanceTimersByTimeAsync(4_000);
			const b = await start('b');
			await vi.advanceTimersByTimeAsync(8_000);
			await client.redis.del('app:leader');
			// b takes the key at 14 s, a sees it at 20 s, b renews at 24 s.
			await vi.advanceTimersByTimeAsync(12_500);
			expect(await a.currentLeader()).toBe('b');
			intercept('PEXPIRE', 'b', () => new Promise(() => {}));
			leaders = [a];
			await client.redis.del('app:leader');
			await vi.advanceTimersByTimeAsync(20_500);
			expect(await a.currentLeader()).toBe('a');
			expect(b.isLeader()).toBe(true);
			expect(await untilLeads(a, b, 40_000)).toBeLessThan(20_000);
		});

		it('waits when its look at an ending lease comes too late to rule out a successor', async () => {
			const a = await start('a');
			intercept('PEXPIRE', 'a', async () => { throw new Error('gone'); });
			intercept('LEADER_ACQUIRE', 'a', async () => { throw new Error('gone'); });
			const b = await start('b');
			const c = await start('c');
			await vi.advanceTimersByTimeAsync(29_000);
			const queued = [];
			const restore = intercept('LEADER_ACQUIRE', 'b', send => new Promise(r => queued.push(() => r(send()))));
			await vi.advanceTimersByTimeAsync(4_000);
			expect(c.isLeader()).toBe(true);
			await client.redis.del('app:leader');
			restore();
			for (const run of queued) run();
			await vi.advanceTimersByTimeAsync(0);
			expect(await b.currentLeader()).toBe('b');
			expect(await untilLeads(b, c, 40_000)).toBe(30_000);
		});

		it('waits when an overdue renewal may have landed after the last look', async () => {
			const a = await start('a');
			intercept('PEXPIRE', 'a', send => new Promise(r => setTimeout(() => r(send()), 14_000)));
			const b = await start('b');
			// The last look of b shows less than 7 s left, the renewal lands at 24 s.
			await vi.advanceTimersByTimeAsync(23_500);
			const queued = [];
			const restore = intercept('LEADER_ACQUIRE', 'b', send => new Promise(r => queued.push(() => r(send()))));
			await vi.advanceTimersByTimeAsync(8_000);
			expect(a.isLeader()).toBe(true);
			await client.redis.del('app:leader');
			restore();
			for (const run of queued) run();
			await vi.advanceTimersByTimeAsync(0);
			expect(await b.currentLeader()).toBe('b');
			expect(a.isLeader() && b.isLeader()).toBe(false);
			expect(await untilLeads(b, a, 40_000)).toBe(30_000);
		});

		it('waits when the reply to the early claim was lost', async () => {
			const a = await start('a');
			await vi.advanceTimersByTimeAsync(4_000);
			const b = await start('b');
			await vi.advanceTimersByTimeAsync(6_000);
			await client.redis.del('app:leader');
			intercept('PEXPIRE', 'a', () => new Promise(() => {}));
			const restore = intercept('LEADER_ACQUIRE', 'b', async send => { await send(); throw new Error('reply lost'); });
			await vi.advanceTimersByTimeAsync(4_000);
			expect(await b.currentLeader()).toBe('b');
			restore();
			leaders = [b];
			expect(await untilLeads(b, a, 50_000)).toBeGreaterThan(30_000);
		});

		it('keeps waiting across a failed renewal', async () => {
			const a = await start('a');
			await vi.advanceTimersByTimeAsync(4_000);
			const b = await start('b');
			await client.redis.del('app:leader');
			await vi.advanceTimersByTimeAsync(6_000);
			// The leader ticked first and has the key again. Lose it once more.
			await client.redis.del('app:leader');
			await vi.advanceTimersByTimeAsync(4_000);
			expect(await b.currentLeader()).toBe('b');
			const restore = intercept('PEXPIRE', 'b', async () => { throw new Error('blip'); });
			await vi.advanceTimersByTimeAsync(10_000);
			restore();
			expect(await untilLeads(b, a, 40_000)).toBe(20_000);
		});

		it('waits after a key without a TTL disappears', async () => {
			await client.redis.set('app:leader', 'manual');
			const b = await start('b', { leaseMs: 3_000, renewMs: 1_000 });
			await client.redis.del('app:leader');
			await vi.advanceTimersByTimeAsync(3_900);
			expect(b.isLeader()).toBe(false);
			await vi.advanceTimersByTimeAsync(200);
			expect(b.isLeader()).toBe(true);
		});

		it('hands over on the next tick after stop()', async () => {
			const a = await start('a');
			await vi.advanceTimersByTimeAsync(1_000);
			const b = await start('b');
			await a.stop();
			expect(await b.currentLeader()).toBeNull();
			await vi.advanceTimersByTimeAsync(10_000);
			expect(b.isLeader()).toBe(true);
		});

		it('lets its lease run out when it stops before it led', async () => {
			const a = await start('a');
			intercept('PEXPIRE', 'a', () => new Promise(() => {}));
			await vi.advanceTimersByTimeAsync(4_000);
			const b = await start('b');
			await client.redis.del('app:leader');
			await vi.advanceTimersByTimeAsync(10_000);
			expect(await b.currentLeader()).toBe('b');
			await b.stop();
			// A worker that never saw a's lease must not lead next to it.
			const c = await start('c');
			expect(a.isLeader()).toBe(true);
			leaders = [c];
			expect(await untilLeads(c, a, 60_000)).toBeLessThanOrEqual(31_850);
		});
	});
});
