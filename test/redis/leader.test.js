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

		it('stop() releases the lease via compare-and-delete', async () => {
			const l = createLeader(client, { leaseMs: 600, renewMs: 60 });
			await waitFor(() => l.isLeader());
			expect(await client.redis.get('app:leader')).toBe(l.instanceId);

			await l.stop();

			expect(l.isLeader()).toBe(false);
			expect(await client.redis.get('app:leader')).toBe(null);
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

				client.redis.eval = async () => { throw new Error('renew down'); };
				await waitFor(() => !l.isLeader(), { timeoutMs: 500 });
				client.redis.set = async () => { throw new Error('acquire down'); };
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
		let breaker, acquired;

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
			acquired = vi.spyOn(client.redis, 'set');
			await vi.advanceTimersByTimeAsync(renewMs);
			expect(l.isLeader()).toBe(false);
			vi.restoreAllMocks();
			acquired = vi.spyOn(client.redis, 'set');
			return l;
		}

		it('leads again on the next tick by extending its own lease, even with an open breaker', async () => {
			const l = await loseOneRenewal();
			await vi.advanceTimersByTimeAsync(100);
			expect(l.isLeader()).toBe(true);
			expect(acquired).not.toHaveBeenCalled();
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
			acquired.mockClear();
			await vi.advanceTimersByTimeAsync(400);
			expect(acquired).toHaveBeenCalled();
			expect(await client.redis.get('app:leader')).toBe('other');
			expect(breaker.state).toBe('broken');
		});

		it('recovers from sustained Redis failures while another store holds the circuit open', async () => {
			const l = await loseOneRenewal(100);
			const evalsha = vi.spyOn(client.redis, 'evalsha').mockRejectedValue(new Error('still down'));
			const evalSpy = vi.spyOn(client.redis, 'eval').mockRejectedValue(new Error('still down'));
			acquired.mockRejectedValue(new Error('still down'));
			await vi.advanceTimersByTimeAsync(400);
			expect(l.isLeader()).toBe(false);
			evalsha.mockRestore();
			evalSpy.mockRestore();
			acquired.mockRestore();
			await vi.advanceTimersByTimeAsync(100);
			expect(l.isLeader()).toBe(true);
			expect(await client.redis.get('app:leader')).toBe(l.instanceId);
			expect(breaker.state).toBe('broken');
		});

		it('extends its own live key when an unanswered renewal outlived the local deadline', async () => {
			const l = await loseOneRenewal(200);
			await client.redis.set('app:leader', l.instanceId, 'PX', 60_000);
			acquired.mockClear();
			await vi.advanceTimersByTimeAsync(200);
			expect(l.isLeader()).toBe(true);
			expect(acquired).not.toHaveBeenCalled();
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
			acquired = vi.spyOn(client.redis, 'set');
			await vi.advanceTimersByTimeAsync(450);
			expect(l.isLeader()).toBe(false);
			await vi.advanceTimersByTimeAsync(100);
			expect(l.isLeader()).toBe(true);
			expect(acquired).not.toHaveBeenCalled();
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

			let resolveSet;
			const origSet = client.redis.set.bind(client.redis);
			client.redis.set = (...args) => new Promise((resolve) => {
				resolveSet = () => resolve(origSet(...args));
			});

			const l = track(createLeader(client, { leaseMs: 300, renewMs: 100 }));
			// Slow RTT past leaseMs before Redis reply returns.
			mono += 350;
			resolveSet();
			await sleep(20);
			expect(l.isLeader()).toBe(false);

			// Now allow normal acquire, then stall renewal past leaseMs.
			client.redis.set = origSet;
			await l.stop();
			vi.useFakeTimers();
			mono = 5000;
			let resolveRenew;
			const origEval = client.redis.eval.bind(client.redis);
			client.redis.eval = (...args) => new Promise((resolve) => {
				resolveRenew = () => resolve(origEval(...args));
			});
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
			}
		});

		it('drops overlapping interval ticks during a Redis stall without a burst storm on recovery', async () => {
			vi.useFakeTimers();
			const renewals = vi.spyOn(client.redis, 'eval');
			let setCalls = 0;
			let resolveFirst;
			const origSet = client.redis.set.bind(client.redis);
			client.redis.set = (...args) => {
				setCalls++;
				if (setCalls === 1) {
					return new Promise((resolve) => { resolveFirst = () => resolve(origSet(...args)); });
				}
				return origSet(...args);
			};

			const l = track(createLeader(client, { leaseMs: 3000, renewMs: 50 }));
			expect(setCalls).toBe(1);
			// Advance through 20 missed intervals while the first tick is stalled.
			vi.advanceTimersByTime(1000);
			expect(setCalls).toBe(1);

			// Unblock the first tick: no queued backlog of ticks should burst immediately.
			resolveFirst();
			await vi.advanceTimersByTimeAsync(0);
			expect(l.isLeader()).toBe(true);
			expect(setCalls).toBe(1);
			expect(renewals).not.toHaveBeenCalled();
			await vi.advanceTimersByTimeAsync(50);
			expect(renewals).toHaveBeenCalledOnce();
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
			// Case 1: stop() while initial SET NX PX is in-flight.
			let resolveAcquire;
			const origSet = client.redis.set.bind(client.redis);
			client.redis.set = (...args) => new Promise((resolve) => {
				resolveAcquire = () => resolve(origSet(...args));
			});
			const m1 = createMetrics();
			const l1 = createLeader(client, { key: 'stop-acq', leaseMs: 600, renewMs: 100, metrics: m1 });
			const stop1 = l1.stop();
			expect(l1.isLeader()).toBe(false);
			resolveAcquire();
			await stop1;
			expect(await client.redis.get('app:stop-acq')).toBeNull();
			expect(m1.serialize()).not.toMatch(/leader_lost_total\{/);

			// Case 2: stop() while renewal LEASE_RENEW_SCRIPT is in-flight.
			client.redis.set = origSet;
			vi.useFakeTimers();
			const m2 = createMetrics();
			const l2 = createLeader(client, { key: 'stop-ren', leaseMs: 600, renewMs: 100, metrics: m2 });
			for (let i = 0; i < 6; i++) await Promise.resolve();
			expect(l2.isLeader()).toBe(true);

			let resolveRenew;
			const origEval = client.redis.eval.bind(client.redis);
			let intercepted = false;
			client.redis.eval = (...args) => {
				if (!intercepted) {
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
				expect(await client.redis.get('app:stop-ren')).toBeNull();
				expect(m2.serialize()).not.toMatch(/leader_lost_total\{/);
			} finally {
				client.redis.eval = origEval;
			}
		});

		it('post-stall tick drops stale leadership, emits leader_lost_total, and immediately attempts fresh acquire', async () => {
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

			// Next tick should record the loss and immediately re-acquire in the same tick.
			vi.advanceTimersByTime(100);
			for (let i = 0; i < 8; i++) await Promise.resolve();
			expect(l.isLeader()).toBe(true);
			const out = m.serialize();
			expect(out).toMatch(/leader_lost_total\{key_class="all"\} 1/);
			expect(out).toMatch(/leader_acquired_total\{key_class="all"\} 2/);
		});

		it('recovers immediately on the next tick instead of self-locking out after an unanswered initial acquire', async () => {
			vi.useFakeTimers();
			setRuntimeEnv({ clock: { monotonic: () => Date.now() } });
			const origSet = client.redis.set.bind(client.redis);
			let first = true;
			client.redis.set = async (...args) => {
				if (first) {
					first = false;
					// Redis writes our key, then the reply is lost on the wire.
					await origSet(...args);
					throw new Error('reply lost');
				}
				return origSet(...args);
			};

			const l = track(createLeader(client, { key: 'unanswered-acq', leaseMs: 30_000, renewMs: 100, onError() {} }));
			await vi.advanceTimersByTimeAsync(0);
			expect(l.isLeader()).toBe(false);
			expect(await client.redis.get('app:unanswered-acq')).toBe(l.instanceId);

			// Next tick must re-acquire our own unexpired lease via owner-aware Lua
			// rather than failing SET NX against our own instanceId for leaseMs.
			await vi.advanceTimersByTimeAsync(100);
			expect(l.isLeader()).toBe(true);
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
			expect(await client.redis.get('app:stop-after-err')).toBeNull();

			// Case 2: unanswered initial acquire wrote our key before rejecting.
			const origSet = client.redis.set.bind(client.redis);
			client.redis.set = async (...args) => {
				await origSet(...args);
				throw new Error('reply lost');
			};
			const l2 = createLeader(client, { key: 'stop-after-acq-err', leaseMs: 30_000, renewMs: 100, onError() {} });
			await vi.advanceTimersByTimeAsync(0);
			expect(l2.isLeader()).toBe(false);
			expect(await client.redis.get('app:stop-after-acq-err')).toBe(l2.instanceId);

			client.redis.set = origSet;
			await l2.stop();
			expect(await client.redis.get('app:stop-after-acq-err')).toBeNull();
		});
	});
});
