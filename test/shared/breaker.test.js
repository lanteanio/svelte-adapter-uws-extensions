import { tryBehind } from '../../src/shared/breaker-admission.js';
import { subscribedWs } from '../helpers/mock-ws.js';
import { guardBreaker, observeBreaker, sendRegardless } from '../../src/shared/breaker-admission.js';
import { describe, it, expect, beforeEach, vi } from 'vitest';
import { createCircuitBreaker, CircuitBrokenError, withBreaker } from '../../src/shared/breaker.js';
import { withBreaker as withPgBreaker } from '../../src/postgres/_breaker.js';
import { MAX_BREAKER_KEYS } from '../../src/shared/caps.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { interceptReplayRead } from '../helpers/replay-generations.js';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { createPresence } from '../../src/redis/presence.js';
import { createReplay } from '../../src/redis/replay.js';
import { createRateLimit } from '../../src/redis/ratelimit.js';
import { createGroup } from '../../src/redis/groups.js';
import { createCursor } from '../../src/redis/cursor.js';
import { createCrdtCluster } from '../../src/redis/crdt.js';
import { createTopicBroadcast } from '../../src/redis/topic-broadcast.js';
import { createDistributedSession } from '../../src/redis/session.js';
import { createDistributedLock } from '../../src/redis/lock.js';
import { createLeader } from '../../src/redis/leader.js';

function mockWs(userData = {}) {
	const subscriptions = new Set();
	return {
		getUserData: () => ({ ...userData, __subscriptions: subscriptions }),
		subscribe(topic) { subscriptions.add(topic); },
		unsubscribe(topic) { subscriptions.delete(topic); },
		isSubscribed(topic) { return subscriptions.has(topic); },
		getBufferedAmount() { return 0; }
	};
}

describe('circuit breaker', () => {
	it('reports results to a custom observer without an admission guard', async () => {
		const client = mockRedisClient();
		const breaker = { success: vi.fn(), failure: vi.fn() };
		const session = createDistributedSession(client, { breaker });
		const token = await session.create({ user: 'alice' });
		expect(await session.get(token)).toEqual({ d: { user: 'alice' }, c: expect.any(Number) });
		expect(breaker.success).toHaveBeenCalled();
		breaker.success.mockClear();
		const lock = createDistributedLock(client, { breaker });
		await expect(lock.withLock('item', async () => 42)).resolves.toBe(42);
		expect(breaker.success).toHaveBeenCalled();
		breaker.success.mockClear();
		const leader = createLeader(client, { breaker });
		try {
			await vi.waitFor(() => expect(leader.isLeader()).toBe(true));
			expect(breaker.success).toHaveBeenCalled();
		} finally {
			await leader.stop();
		}
		const unavailable = new Error('unavailable');
		await expect(withBreaker(breaker, async () => { throw unavailable; })).rejects.toBe(unavailable);
		expect(breaker.failure).toHaveBeenCalledWith(unavailable, undefined);
	});

	it('keeps native breaker admission on the direct path', () => {
		const breaker = createCircuitBreaker();
		try {
			expect(observeBreaker(breaker)).toBe(breaker);
		} finally { breaker.destroy(); }
	});

	it('releases a custom probe when observation cannot be installed', async () => {
		vi.useFakeTimers();
		const native = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10 });
		const observer = {
			success: native.success,
			failure: native.failure,
			stateOf: native.stateOf,
			guard(key) {
				const release = native.guard(key);
				return () => release();
			},
			subscribe() { throw new Error('listeners unavailable'); }
		};
		try {
			native.failure(new Error('offline'));
			await vi.advanceTimersByTimeAsync(10);
			expect(native.state).toBe('probing');
			await expect(sendRegardless(observeBreaker(observer), async () => 42)).resolves.toBe(42);
			expect(native.state).toBe('probing');
			const release = native.guard();
			release();
		} finally {
			native.destroy();
			vi.useRealTimers();
		}
	});

	describe('per-key isolation', () => {
		it('one key can break without tripping another key or the default', () => {
			const breaker = createCircuitBreaker({ failureThreshold: 2 });
			breaker.failure(undefined, 'a');
			breaker.failure(undefined, 'a');
			expect(breaker.stateOf('a')).toBe('broken');
			expect(() => breaker.guard('a')).toThrow(CircuitBrokenError);
			// Key 'b' and the default '' key are untouched.
			expect(breaker.stateOf('b')).toBe('healthy');
			expect(breaker.state).toBe('healthy'); // default key
			expect(() => breaker.guard('b')).not.toThrow();
			expect(() => breaker.guard()).not.toThrow();
			breaker.destroy();
		});

		it('reset(key) clears only that key', () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			breaker.failure(undefined, 'a');
			breaker.failure(undefined, 'b');
			expect(breaker.stateOf('a')).toBe('broken');
			expect(breaker.stateOf('b')).toBe('broken');
			breaker.reset('a');
			expect(breaker.stateOf('a')).toBe('healthy');
			expect(breaker.stateOf('b')).toBe('broken'); // untouched
			breaker.destroy();
		});

		it('withBreaker(b, fn, key) partitions failures by key', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			const boom = () => Promise.reject(new Error('x'));
			await expect(withBreaker(breaker, boom, 'a')).rejects.toThrow('x');
			expect(breaker.stateOf('a')).toBe('broken');
			expect(breaker.stateOf('b')).toBe('healthy');
			// A guarded op on the healthy key 'b' runs; on the broken key 'a' it fails fast.
			await expect(withBreaker(breaker, async () => 'ok', 'b')).resolves.toBe('ok');
			await expect(withBreaker(breaker, async () => 'ok', 'a')).rejects.toThrow(CircuitBrokenError);
			breaker.destroy();
		});

		it('no key -> the single global breaker (byte-identical)', () => {
			const breaker = createCircuitBreaker({ failureThreshold: 2 });
			breaker.failure();
			breaker.failure();
			expect(breaker.state).toBe('broken');
			expect(breaker.failures).toBe(2);
			expect(breaker.stateOf('')).toBe('broken'); // same slot as the no-key default
			breaker.destroy();
		});

		it('keeps reads read-only and evicts healthy non-default keys before broken ones at MAX_BREAKER_KEYS', () => {
			const breaker = createCircuitBreaker({ failureThreshold: 2 });
			breaker.failure(undefined, 'k0');
			breaker.failure(undefined, 'k0'); // k0 is broken
			expect(breaker.stateOf('k0')).toBe('broken');

			// Read-only lookups and healthy guards across > MAX_BREAKER_KEYS keys
			// must not allocate slots or evict broken keys.
			for (let i = 1; i <= MAX_BREAKER_KEYS + 50; i++) {
				expect(breaker.stateOf('read-' + i)).toBe('healthy');
				expect(breaker.failuresOf('read-' + i)).toBe(0);
				breaker.guard('read-' + i);
			}
			expect(breaker.stateOf('k0')).toBe('broken');

			// Fill the remaining slots with partially-failed (still healthy) keys,
			// then add one more: a healthy key is evicted while broken 'k0' survives.
			for (let i = 1; i < MAX_BREAKER_KEYS; i++) breaker.failure(undefined, 'h-' + i);
			breaker.failure(undefined, 'h-overflow');
			expect(breaker.stateOf('k0')).toBe('broken');
			expect(breaker.failuresOf('h-1')).toBe(0);
			breaker.destroy();
		});

		it('caps the per-key map when all entries are broken by evicting the oldest non-default key', () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
			breaker.failure(undefined, 'k0');
			expect(breaker.stateOf('k0')).toBe('broken');
			for (let i = 1; i <= MAX_BREAKER_KEYS; i++) breaker.failure(undefined, 'b-' + i);
			expect(breaker.stateOf('k0')).toBe('healthy');
			breaker.destroy();
		});

		it('passes the partition key as the third argument to onStateChange and subscribe listeners', () => {
			const seenOnChange = [];
			const seenSub = [];
			const breaker = createCircuitBreaker({
				failureThreshold: 1,
				onStateChange: (from, to, key) => seenOnChange.push([from, to, key])
			});
			breaker.subscribe((from, to, key) => seenSub.push([from, to, key]));
			breaker.failure();
			breaker.failure(undefined, 'tenant-a');
			breaker.reset('tenant-a');
			breaker.reset();
			const expected = [
				['healthy', 'broken', ''],
				['healthy', 'broken', 'tenant-a'],
				['broken', 'healthy', 'tenant-a'],
				['broken', 'healthy', '']
			];
			expect(seenOnChange).toEqual(expected);
			expect(seenSub).toEqual(expected);
			breaker.destroy();
		});

		it('re-opens a hung probe after probeTimeout and schedules the next probe window', async () => {
			vi.useFakeTimers();
			try {
				const transitions = [];
				const breaker = createCircuitBreaker({
					failureThreshold: 1,
					resetTimeout: 50,
					probeTimeout: 40,
					onStateChange: (from, to, key) => transitions.push([from, to, key])
				});
				breaker.failure(undefined, 't1');
				await vi.advanceTimersByTimeAsync(50);
				expect(breaker.stateOf('t1')).toBe('probing');

				const staleRelease = breaker.guard('t1');
				expect(() => breaker.guard('t1')).toThrow(CircuitBrokenError);

				// Probe hangs past probeTimeout -> circuit re-opens.
				await vi.advanceTimersByTimeAsync(40);
				expect(breaker.stateOf('t1')).toBe('broken');
				expect(() => breaker.guard('t1')).toThrow(CircuitBrokenError);

				// Late release from the hung probe must not leak budget into the next window.
				staleRelease();
				await vi.advanceTimersByTimeAsync(50);
				expect(breaker.stateOf('t1')).toBe('probing');
				const release2 = breaker.guard('t1');
				expect(() => breaker.guard('t1')).toThrow(CircuitBrokenError);

				// Releasing cancels the probe timeout so the circuit stays probing until verdict.
				release2();
				await vi.advanceTimersByTimeAsync(100);
				expect(breaker.stateOf('t1')).toBe('probing');
				breaker.success('t1');
				expect(breaker.stateOf('t1')).toBe('healthy');
				expect(transitions).toEqual([
					['healthy', 'broken', 't1'],
					['broken', 'probing', 't1'],
					['probing', 'broken', 't1'],
					['broken', 'probing', 't1'],
					['probing', 'healthy', 't1']
				]);
				breaker.destroy();
			} finally {
				vi.useRealTimers();
			}
		});

		it.each([
			['shared', withBreaker, undefined],
			['tenant', withBreaker, 't1'],
			['PostgreSQL', withPgBreaker, undefined]
		])('ignores expired %s probe verdicts while a replacement is running', async (_, run, key) => {
			vi.useFakeTimers();
			try {
				for (const failed of [false, true]) {
					const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 50, probeTimeout: 40 });
					breaker.failure(undefined, key);
					await vi.advanceTimersByTimeAsync(50);
					const expired = Promise.withResolvers();
					const original = run(breaker, () => expired.promise, key);
					await vi.advanceTimersByTimeAsync(90);
					const pending = Promise.withResolvers();
					const replacement = run(breaker, () => pending.promise, key);
					if (failed) {
						const error = new Error('late rejection');
						expired.reject(error);
						await expect(original).rejects.toBe(error);
					} else {
						expired.resolve('late reply');
						await expect(original).resolves.toBe('late reply');
					}
					expect(breaker.stateOf(key)).toBe('probing');
					await expect(run(breaker, async () => true, key)).rejects.toThrow(CircuitBrokenError);
					await vi.advanceTimersByTimeAsync(40);
					expect(breaker.stateOf(key)).toBe('broken');
					pending.resolve();
					await replacement;
					await vi.advanceTimersByTimeAsync(50);
					await run(breaker, async () => true, key);
					expect(breaker.stateOf(key)).toBe('healthy');
					breaker.destroy();
				}
			} finally { vi.useRealTimers(); }
		});

		it('does not let earlier healthy work or a sibling probe decide a new window', async () => {
			vi.useFakeTimers();
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10, probeConcurrency: 2 });
			try {
				const slow = Promise.withResolvers();
				const earlier = withBreaker(breaker, () => slow.promise);
				breaker.failure();
				await vi.advanceTimersByTimeAsync(10);
				const sibling = Promise.withResolvers();
				const stale = withBreaker(breaker, () => sibling.promise);
				slow.resolve();
				await earlier;
				expect(breaker.state).toBe('probing');
				await withBreaker(breaker, async () => true);
				sibling.reject(new Error('late failure'));
				await expect(stale).rejects.toThrow('late failure');
				expect(breaker.state).toBe('healthy');
				expect(breaker.failures).toBe(0);
			} finally { breaker.destroy(); vi.useRealTimers(); }
		});

		it('lets another call probe after a minute when a probe is lost, unless the timeout is off', async () => {
			vi.useFakeTimers();
			try {
				for (const options of [{}, { probeTimeout: 0 }]) {
					const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 50, ...options });
					breaker.failure(new Error('outage'));
					await vi.advanceTimersByTimeAsync(50);
					// A wrapper that drops the release function leaves the probe like this.
					breaker.guard();
					await vi.advanceTimersByTimeAsync(59_999);
					expect(() => breaker.guard()).toThrow(CircuitBrokenError);
					await vi.advanceTimersByTimeAsync(1);
					expect(breaker.state).toBe('probing');
					if (options.probeTimeout === 0) expect(() => breaker.guard()).toThrow(CircuitBrokenError);
					else expect(await withBreaker(breaker, async () => 'worked')).toBe('worked');
					expect(breaker.state).toBe(options.probeTimeout === 0 ? 'probing' : 'healthy');
					breaker.destroy();
				}
			} finally { vi.useRealTimers(); }
		});

		it('takes the result of a probe that needs longer than a minute, and lends its place only once', async () => {
			vi.useFakeTimers();
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 50 });
			try {
				breaker.failure(new Error('outage'));
				await vi.advanceTimersByTimeAsync(50);
				const slow = Promise.withResolvers();
				const probe = withBreaker(breaker, () => slow.promise);
				await vi.advanceTimersByTimeAsync(60_500);
				const second = breaker.guard();
				expect(() => breaker.guard()).toThrow(CircuitBrokenError);
				second();
				slow.resolve('worked');
				expect(await probe).toBe('worked');
				expect(breaker.state).toBe('healthy');
				expect(() => breaker.guard()()).not.toThrow();

				breaker.failure(new Error('outage'));
				await vi.advanceTimersByTimeAsync(50);
				const late = breaker.guard();
				await vi.advanceTimersByTimeAsync(60_000);
				late();
				breaker.guard();
				expect(() => breaker.guard()).toThrow(CircuitBrokenError);
			} finally { breaker.destroy(); vi.useRealTimers(); }
		});

		it('validates probeTimeout', () => {
			expect(() => createCircuitBreaker({ probeTimeout: -1 })).toThrow('non-negative number');
			expect(() => createCircuitBreaker({ probeTimeout: NaN })).toThrow('non-negative number');
			expect(() => createCircuitBreaker({ probeTimeout: '50' })).toThrow('non-negative number');
		});

		it('destroy() clears listeners and prevents post-destroy failures from arming timers', async () => {
			vi.useFakeTimers();
			try {
				const events = [];
				const breaker = createCircuitBreaker({
					failureThreshold: 1,
					resetTimeout: 50,
					probeTimeout: 50,
					onStateChange: (from, to) => events.push([from, to])
				});
				breaker.subscribe((from, to) => events.push(['sub', from, to]));
				breaker.destroy();

				const unsub = breaker.subscribe((from, to) => events.push(['post', from, to]));
				unsub();
				breaker.failure(new Error('late'));
				expect(events).toEqual([]);
				expect(vi.getTimerCount()).toBe(0);
				await vi.advanceTimersByTimeAsync(200);
				expect(breaker.state).toBe('broken');
			} finally {
				vi.useRealTimers();
			}
		});

		it('does not arm a reset timer when an onStateChange listener resets the breaker during transition to broken', async () => {
			vi.useFakeTimers();
			try {
				let breaker;
				breaker = createCircuitBreaker({
					failureThreshold: 1,
					resetTimeout: 50,
					onStateChange: (_from, to, key) => {
						if (to === 'broken') breaker.reset(key);
					}
				});
				breaker.failure();
				expect(breaker.state).toBe('healthy');
				expect(vi.getTimerCount()).toBe(0);
				await vi.advanceTimersByTimeAsync(200);
				expect(breaker.state).toBe('healthy');

				breaker.failure(undefined, 'tenant-r');
				expect(breaker.stateOf('tenant-r')).toBe('healthy');
				expect(vi.getTimerCount()).toBe(0);
				await vi.advanceTimersByTimeAsync(200);
				expect(breaker.stateOf('tenant-r')).toBe('healthy');
				breaker.destroy();
			} finally {
				vi.useRealTimers();
			}
		});

		it('clears sibling probe timers on probeConcurrency > 1 timeout, success, destroy, and eviction', async () => {
			vi.useFakeTimers();
			try {
				const b1 = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 50, probeConcurrency: 2, probeTimeout: 40 });
				b1.failure();
				await vi.advanceTimersByTimeAsync(50);
				const r1 = b1.guard();
				await vi.advanceTimersByTimeAsync(20);
				const r2 = b1.guard();
				expect(vi.getTimerCount()).toBe(2);
				// First probe times out at t=40 -> re-opens circuit and clears second probe's timer.
				await vi.advanceTimersByTimeAsync(20);
				expect(b1.state).toBe('broken');
				expect(vi.getTimerCount()).toBe(1); // only resetTimer remains
				r1();
				r2();
				await vi.advanceTimersByTimeAsync(50);
				expect(b1.state).toBe('probing');
				b1.guard();
				b1.guard();
				expect(vi.getTimerCount()).toBe(2);
				b1.success();
				expect(b1.state).toBe('healthy');
				expect(vi.getTimerCount()).toBe(0);
				b1.destroy();

				const b2 = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 50, probeTimeout: 40 });
				b2.failure(undefined, 'in-flight');
				await vi.advanceTimersByTimeAsync(50);
				b2.guard('in-flight');
				expect(vi.getTimerCount()).toBe(1);
				b2.destroy();
				expect(vi.getTimerCount()).toBe(0);

				const b3 = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 50, probeTimeout: 40 });
				b3.failure(undefined, 'victim');
				await vi.advanceTimersByTimeAsync(50);
				b3.guard('victim');
				expect(vi.getTimerCount()).toBe(1);
				for (let i = 0; i < MAX_BREAKER_KEYS; i++) b3.failure(undefined, 'fill-' + i);
				expect(b3.stateOf('victim')).toBe('healthy');
				b3.destroy();
				expect(vi.getTimerCount()).toBe(0);
			} finally {
				vi.useRealTimers();
			}
		});
	});

	describe('state machine', () => {
		it('starts healthy', () => {
			const breaker = createCircuitBreaker();
			expect(breaker.state).toBe('healthy');
			expect(breaker.isHealthy).toBe(true);
			expect(breaker.failures).toBe(0);
			breaker.destroy();
		});

		it('stays healthy below the failure threshold', () => {
			const breaker = createCircuitBreaker({ failureThreshold: 3 });
			breaker.failure();
			breaker.failure();
			expect(breaker.state).toBe('healthy');
			expect(breaker.failures).toBe(2);
			breaker.destroy();
		});

		it('transitions to broken when threshold is reached', () => {
			const breaker = createCircuitBreaker({ failureThreshold: 3 });
			breaker.failure();
			breaker.failure();
			breaker.failure();
			expect(breaker.state).toBe('broken');
			expect(breaker.isHealthy).toBe(false);
			breaker.destroy();
		});

		it('guard() throws CircuitBrokenError when broken', () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			breaker.failure();
			expect(() => breaker.guard()).toThrow(CircuitBrokenError);
			breaker.destroy();
		});

		it('guard() does not throw when healthy', () => {
			const breaker = createCircuitBreaker();
			expect(() => breaker.guard()).not.toThrow();
			breaker.destroy();
		});

		it('transitions to probing after resetTimeout', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 50 });
			breaker.failure();
			expect(breaker.state).toBe('broken');

			await new Promise((r) => setTimeout(r, 80));
			expect(breaker.state).toBe('probing');
			breaker.destroy();
		});

		it('allows one probe request through in probing state', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 50 });
			breaker.failure();

			await new Promise((r) => setTimeout(r, 80));
			expect(breaker.state).toBe('probing');

			// First guard() should succeed (the probe)
			expect(() => breaker.guard()).not.toThrow();
			// Second guard() should throw (probe in flight)
			expect(() => breaker.guard()).toThrow(CircuitBrokenError);
			breaker.destroy();
		});

		it('probeConcurrency admits that many concurrent probes, then throws', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 50, probeConcurrency: 3 });
			breaker.failure();

			await new Promise((r) => setTimeout(r, 80));
			expect(breaker.state).toBe('probing');

			expect(() => breaker.guard()).not.toThrow();
			expect(() => breaker.guard()).not.toThrow();
			expect(() => breaker.guard()).not.toThrow();
			// The probe budget is spent.
			expect(() => breaker.guard()).toThrow(CircuitBrokenError);
			breaker.destroy();
		});

		it('probeConcurrency: the first probe success closes the circuit', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 50, probeConcurrency: 2 });
			breaker.failure();

			await new Promise((r) => setTimeout(r, 80));
			breaker.guard();
			breaker.guard();
			breaker.success(); // first probe reply wins

			expect(breaker.state).toBe('healthy');
			expect(() => breaker.guard()).not.toThrow();
			breaker.destroy();
		});

		it('probeConcurrency: a probe failure re-opens and zeroes the remaining budget', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 50, probeConcurrency: 2 });
			breaker.failure();

			await new Promise((r) => setTimeout(r, 80));
			breaker.guard(); // one probe out, one budget slot left
			breaker.failure();

			expect(breaker.state).toBe('broken');
			// The leftover budget slot must not leak a request through while broken.
			expect(() => breaker.guard()).toThrow(CircuitBrokenError);
			breaker.destroy();
		});

		it('validates probeConcurrency', () => {
			expect(() => createCircuitBreaker({ probeConcurrency: 0 })).toThrow('positive integer');
			expect(() => createCircuitBreaker({ probeConcurrency: 1.5 })).toThrow('positive integer');
			expect(() => createCircuitBreaker({ probeConcurrency: 'two' })).toThrow('positive integer');
		});

		it('transitions from probing to healthy on success', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 50 });
			breaker.failure();

			await new Promise((r) => setTimeout(r, 80));
			breaker.guard(); // consume the probe
			breaker.success();

			expect(breaker.state).toBe('healthy');
			expect(breaker.failures).toBe(0);
			breaker.destroy();
		});

		it('transitions from probing back to broken on failure', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 50 });
			breaker.failure();

			await new Promise((r) => setTimeout(r, 80));
			breaker.guard(); // consume the probe
			breaker.failure();

			expect(breaker.state).toBe('broken');
			breaker.destroy();
		});

		it('success() resets failure count in healthy state', () => {
			const breaker = createCircuitBreaker({ failureThreshold: 5 });
			breaker.failure();
			breaker.failure();
			expect(breaker.failures).toBe(2);
			breaker.success();
			expect(breaker.failures).toBe(0);
			breaker.destroy();
		});

		it('failures counter caps at failureThreshold during sustained outages', () => {
			const breaker = createCircuitBreaker({ failureThreshold: 3 });
			for (let i = 0; i < 10000; i++) breaker.failure();
			expect(breaker.state).toBe('broken');
			expect(breaker.failures).toBe(3);
			breaker.destroy();
		});

		it('reset() forces back to healthy', () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			breaker.failure();
			expect(breaker.state).toBe('broken');
			breaker.reset();
			expect(breaker.state).toBe('healthy');
			expect(breaker.failures).toBe(0);
			breaker.destroy();
		});

		it('calls onStateChange callback', () => {
			const transitions = [];
			const breaker = createCircuitBreaker({
				failureThreshold: 1,
				onStateChange: (from, to) => transitions.push({ from, to })
			});
			breaker.failure();
			expect(transitions).toEqual([{ from: 'healthy', to: 'broken' }]);
			breaker.reset();
			expect(transitions).toEqual([
				{ from: 'healthy', to: 'broken' },
				{ from: 'broken', to: 'healthy' }
			]);
			breaker.destroy();
		});

		it('validates options', () => {
			expect(() => createCircuitBreaker({ failureThreshold: 0 })).toThrow();
			expect(() => createCircuitBreaker({ failureThreshold: -1 })).toThrow();
			expect(() => createCircuitBreaker({ failureThreshold: 1.5 })).toThrow();
			expect(() => createCircuitBreaker({ resetTimeout: -1 })).toThrow();
		});
	});

	describe('subscribe', () => {
		it('returns an unsubscribe function', () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			const unsubscribe = breaker.subscribe(() => {});
			expect(typeof unsubscribe).toBe('function');
			unsubscribe();
			breaker.destroy();
		});

		it('delivers transitions to multiple subscribers', () => {
			const a = [];
			const b = [];
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			breaker.subscribe((from, to) => a.push({ from, to }));
			breaker.subscribe((from, to) => b.push({ from, to }));
			breaker.failure();
			expect(a).toEqual([{ from: 'healthy', to: 'broken' }]);
			expect(b).toEqual([{ from: 'healthy', to: 'broken' }]);
			breaker.destroy();
		});

		it('unsubscribed listener stops receiving transitions', () => {
			const a = [];
			const b = [];
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			const unsubscribe = breaker.subscribe((from, to) => a.push({ from, to }));
			breaker.subscribe((from, to) => b.push({ from, to }));
			breaker.failure();
			unsubscribe();
			breaker.reset();
			expect(a).toHaveLength(1);
			expect(b).toHaveLength(2);
			breaker.destroy();
		});

		it('coexists with the constructor onStateChange', () => {
			const a = [];
			const b = [];
			const breaker = createCircuitBreaker({
				failureThreshold: 1,
				onStateChange: (from, to) => a.push({ from, to })
			});
			breaker.subscribe((from, to) => b.push({ from, to }));
			breaker.failure();
			expect(a).toEqual([{ from: 'healthy', to: 'broken' }]);
			expect(b).toEqual([{ from: 'healthy', to: 'broken' }]);
			breaker.destroy();
		});

		it('a throwing listener does not affect the others', () => {
			const a = [];
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			breaker.subscribe(() => { throw new Error('boom'); });
			breaker.subscribe((from, to) => a.push({ from, to }));
			breaker.failure();
			expect(a).toEqual([{ from: 'healthy', to: 'broken' }]);
			breaker.destroy();
		});

		it('rejects a non-function handler', () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			expect(() => breaker.subscribe('not a function')).toThrow('must be a function');
			expect(() => breaker.subscribe(null)).toThrow('must be a function');
			breaker.destroy();
		});
	});

	describe('CircuitBrokenError', () => {
		it('is an instance of Error', () => {
			const err = new CircuitBrokenError();
			expect(err).toBeInstanceOf(Error);
			expect(err.name).toBe('CircuitBrokenError');
			expect(err.message).toContain('circuit breaker');
		});
	});

	describe('extension integration', () => {
		let client, platform;

		beforeEach(() => {
			client = mockRedisClient();
			platform = mockPlatform();
		});

		it('ratelimit: guard() throws on consume when broken', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			breaker.failure(); // break it

			const limiter = createRateLimit(client, {
				points: 10,
				interval: 60000,
				breaker
			});
			const ws = mockWs({ remoteAddress: '1.2.3.4' });

			await expect(limiter.consume(ws)).rejects.toThrow(CircuitBrokenError);
			breaker.destroy();
		});

		it('ratelimit: tracks success on successful consume', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 5 });
			const limiter = createRateLimit(client, {
				points: 10,
				interval: 60000,
				breaker
			});
			const ws = mockWs({ remoteAddress: '1.2.3.4' });

			await limiter.consume(ws);
			expect(breaker.failures).toBe(0);
			breaker.destroy();
		});

		it('replay: publish reports a storage rejection when broken', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			breaker.failure();

			const replay = createReplay(client, { breaker });
			const result = await replay.publish(platform, 'chat', 'msg', {});
			expect(result).toMatchObject({ outcome: 'storage-rejected', persisted: false, broadcasted: false });
			expect(result.error).toBeInstanceOf(CircuitBrokenError);
			expect(result.error).toMatchObject({ code: 'CIRCUIT_BROKEN' });
			breaker.destroy();
		});

		it('replay: tracks success on successful publish', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 5 });
			const replay = createReplay(client, { breaker });

			await replay.publish(platform, 'chat', 'msg', { text: 'hi' });
			expect(breaker.failures).toBe(0);
			breaker.destroy();
		});

		it('presence: guard() throws on join when broken', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			breaker.failure();

			const presence = createPresence(client, { breaker, key: 'id' });
			const ws = mockWs({ id: 'u1' });

			await expect(presence.join(ws, 'room', platform)).rejects.toThrow(CircuitBrokenError);
			presence.destroy();
			breaker.destroy();
		});

		it('groups: guard() throws on join when broken', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			breaker.failure();

			const group = createGroup(client, 'lobby', { breaker });
			const ws = mockWs({ id: 'u1' });

			await expect(group.join(ws, platform)).rejects.toThrow(CircuitBrokenError);
			group.destroy();
			breaker.destroy();
		});

		it('extensions work normally without a breaker', async () => {
			const limiter = createRateLimit(client, {
				points: 10,
				interval: 60000
			});
			const ws = mockWs({ remoteAddress: '1.2.3.4' });
			const result = await limiter.consume(ws);
			expect(result.allowed).toBe(true);
		});

		it('shared breaker trips from failures across extensions', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 2 });

			const replay = createReplay(client, { breaker });
			const limiter = createRateLimit(client, {
				points: 10,
				interval: 60000,
				breaker
			});

			// Sabotage the Redis client to make eval fail
			const origEval = client.redis.eval;
			client.redis.eval = async () => { throw new Error('connection lost'); };

			// First failure from replay
			await replay.publish(platform, 'chat', 'msg', {});
			expect(breaker.failures).toBe(1);
			expect(breaker.state).toBe('healthy');

			// Second failure from ratelimit trips the breaker
			const ws = mockWs({ remoteAddress: '1.2.3.4' });
			await limiter.consume(ws).catch(() => {});
			expect(breaker.state).toBe('broken');

			// Both extensions now fail fast
			const replayResult = await replay.publish(platform, 'a', 'b', {});
			expect(replayResult).toMatchObject({ outcome: 'storage-rejected', persisted: false, broadcasted: false });
			expect(replayResult.error).toBeInstanceOf(CircuitBrokenError);
			await expect(limiter.consume(ws)).rejects.toThrow(CircuitBrokenError);

			// Restore and reset
			client.redis.eval = origEval;
			breaker.reset();

			// Should work again
			const result = await limiter.consume(ws);
			expect(result.allowed).toBe(true);
			breaker.destroy();
		});

		it('pubsub: skips relay when breaker is not healthy', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			breaker.failure();

			const bus = createPubSubBus(client, { breaker });
			const wrapped = bus.wrap(platform);

			const publishCalls = [];
			client.redis.publish = async (ch, msg) => { publishCalls.push(ch); };

			wrapped.publish('chat', 'msg', { text: 'hi' });
			await Promise.resolve(); // flush microtask

			// Should have skipped the Redis publish
			expect(publishCalls).toHaveLength(0);
			// But local publish should still work
			expect(platform.published).toHaveLength(1);

			breaker.destroy();
		});

		it('cursor: skips Redis pipeline when breaker is not healthy', () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			breaker.failure();

			const cursor = createCursor(client, { throttle: 0, breaker });
			const ws = mockWs({ id: 'u1' });

			// Should not throw - local broadcast still works, Redis is skipped
			cursor.update(ws, 'doc', { x: 10 }, platform);
			expect(platform.published.length).toBeGreaterThan(0);

			cursor.destroy();
			breaker.destroy();
		});

		it('replay: replay() does not double-guard when probing', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 50 });
			const replay = createReplay(client, { breaker });

			await replay.publish(platform, 'chat', 'msg', { id: 1 });

			breaker.failure();
			await new Promise((r) => setTimeout(r, 80));
			expect(breaker.state).toBe('probing');

			const ws = subscribedWs('chat');
			await replay.replay(ws, 'chat', 0, platform);
			expect(breaker.state).toBe('healthy');

			breaker.destroy();
		});

		it('replay: seq() recovers breaker from probing', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 50 });
			const replay = createReplay(client, { breaker });

			breaker.failure();
			await new Promise((r) => setTimeout(r, 80));
			expect(breaker.state).toBe('probing');

			await replay.seq('chat');
			expect(breaker.state).toBe('healthy');

			breaker.destroy();
		});

		it('replay: clear() recovers breaker from probing', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 50 });
			const replay = createReplay(client, { breaker });

			breaker.failure();
			await new Promise((r) => setTimeout(r, 80));

			await replay.clear();
			expect(breaker.state).toBe('healthy');

			breaker.destroy();
		});

		it('ratelimit: reset() recovers breaker from probing', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 50 });
			const limiter = createRateLimit(client, { points: 10, interval: 60000, breaker });

			breaker.failure();
			await new Promise((r) => setTimeout(r, 80));

			await limiter.reset('test-key');
			expect(breaker.state).toBe('healthy');

			breaker.destroy();
		});

		it('ratelimit: clear() recovers breaker from probing', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 50 });
			const limiter = createRateLimit(client, { points: 10, interval: 60000, breaker });

			breaker.failure();
			await new Promise((r) => setTimeout(r, 80));

			await limiter.clear();
			expect(breaker.state).toBe('healthy');

			breaker.destroy();
		});

		it('groups: count() recovers breaker from probing', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 50 });
			const group = createGroup(client, 'bp', { breaker });

			breaker.failure();
			await new Promise((r) => setTimeout(r, 80));

			await group.count();
			expect(breaker.state).toBe('healthy');

			group.destroy();
			breaker.destroy();
		});

		it('presence: clear() guards and recovers breaker from probing', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 50 });
			const presence = createPresence(client, { breaker, key: 'id' });

			breaker.failure();
			await new Promise((r) => setTimeout(r, 80));
			expect(breaker.state).toBe('probing');

			await presence.clear();
			expect(breaker.state).toBe('healthy');

			presence.destroy();
			breaker.destroy();
		});

		it('cursor: clear() guards and recovers breaker from probing', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 50 });
			const cursor = createCursor(client, { throttle: 0, breaker });

			breaker.failure();
			await new Promise((r) => setTimeout(r, 80));
			expect(breaker.state).toBe('probing');

			await cursor.clear();
			expect(breaker.state).toBe('healthy');

			cursor.destroy();
			breaker.destroy();
		});

		it('groups: close() does not leave breaker healthy if del fails', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 5 });
			const group = createGroup(client, 'close-del', { breaker, memberTtl: 120 });

			const ws = mockWs({ id: 'u1' });
			await group.join(ws, platform);

			const origDel = client.redis.del;
			client.redis.del = async () => { throw new Error('del failed'); };

			await expect(group.close(platform)).rejects.toThrow('del failed');
			expect(breaker.failures).toBe(1);

			client.redis.del = origDel;
			group.destroy();
			breaker.destroy();
		});

		it('postgres replay: clear() does not double-guard on fresh instance', async () => {
			const { mockPgClient } = await import('../helpers/mock-pg.js');
			const pgClient = mockPgClient();
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 50 });
			const { createReplay: createPgReplay } = await import('../../src/postgres/replay.js');
			const replay = createPgReplay(pgClient, { breaker, cleanupInterval: 0 });

			breaker.failure();
			await new Promise((r) => setTimeout(r, 80));
			expect(breaker.state).toBe('probing');

			await replay.clear();
			expect(breaker.state).toBe('healthy');

			replay.destroy();
			breaker.destroy();
		});

		it('postgres replay: publish() blocks DDL on broken breaker', async () => {
			const pgClient = {
				pool: {},
				_queries: [],
				async query(textOrObj) {
					const sql = typeof textOrObj === 'object' ? textOrObj.text : textOrObj;
					pgClient._queries.push(sql);
					return { rows: [{ seq: '1' }], rowCount: 1 };
				},
				async end() {}
			};
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			breaker.failure();

			const { createReplay: createPgReplay } = await import('../../src/postgres/replay.js');
			const replay = createPgReplay(pgClient, { breaker, cleanupInterval: 0 });

			const result = await replay.publish(platform, 'chat', 'msg', {});
			expect(result).toMatchObject({ outcome: 'storage-rejected', persisted: false, broadcasted: false });
			expect(result.error).toBeInstanceOf(CircuitBrokenError);
			expect(pgClient._queries).toHaveLength(0);

			replay.destroy();
			breaker.destroy();
		});

		it('presence: clear() does not unsubscribe ws when breaker is broken', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			const presence = createPresence(client, { breaker, key: 'id' });

			const ws = mockWs({ id: '1' });
			await presence.join(ws, 'room', platform);
			expect(ws.isSubscribed('__presence:room')).toBe(true);

			breaker.failure();

			await expect(presence.clear()).rejects.toThrow(CircuitBrokenError);
			expect(ws.isSubscribed('__presence:room')).toBe(true);

			breaker.reset();
			expect(await presence.count('room')).toBe(1);

			presence.destroy();
			breaker.destroy();
		});

		it('cursor: clear() does not wipe local state when breaker is broken', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			// topicThrottle: 0 forces the immediate-broadcast path so
			// `queueSnapshot` populates the in-memory pending map
			// synchronously. The default (16ms) defers the snapshot to
			// the next tick; this test asserts state preservation under
			// breaker rejection and shouldn't depend on tick timing.
			const cursor = createCursor(client, { throttle: 0, topicThrottle: 0, breaker });

			const ws = mockWs({ id: '1' });
			cursor.update(ws, 'room', { x: 10 }, platform);

			breaker.failure();

			await expect(cursor.clear()).rejects.toThrow(CircuitBrokenError);

			breaker.reset();
			const list = await cursor.list('room');
			expect(list).toHaveLength(1);

			cursor.destroy();
			breaker.destroy();
		});

		it('pubsub: relay metrics only count on successful publish', async () => {
			const metrics = (await import('../../src/prometheus/index.js')).createMetrics();
			const failClient = mockRedisClient();
			failClient.redis.publish = async () => { throw new Error('publish failed'); };

			const bus = createPubSubBus(failClient, { metrics });
			const wrapped = bus.wrap(platform);

			wrapped.publish('chat', 'msg', { text: 'a' });
			await new Promise((r) => setTimeout(r, 20));

			const output = metrics.serialize();
			const sampleLines = output.split('\n').filter((l) => !l.startsWith('#') && l.includes('pubsub_messages_relayed_total'));
			expect(sampleLines).toHaveLength(0);
		});

		it('postgres replay: DDL failure records breaker failure on fresh instance', async () => {
			const { mockPgClient } = await import('../helpers/mock-pg.js');
			const pgClient = mockPgClient();
			const connect = pgClient.connect.bind(pgClient);
			let ddlFailed = false;
			pgClient.connect = async () => {
				const connection = await connect();
				const query = connection.query.bind(connection);
				connection.query = async (sql, values) => {
					const text = typeof sql === 'string' ? sql : sql.text;
					if (text.startsWith('CREATE TABLE')) { ddlFailed = true; throw new Error('DDL failed'); }
					return query(sql, values);
				};
				return connection;
			};
			const breaker = createCircuitBreaker({ failureThreshold: 5 });
			const { createReplay: createPgReplay } = await import('../../src/postgres/replay.js');
			const replay = createPgReplay(pgClient, { breaker, cleanupInterval: 0 });

			await expect(replay.publish(platform, 'chat', 'msg', {})).resolves.toMatchObject({ outcome: 'storage-rejected', persisted: false, error: { message: 'DDL failed' } });
			expect(ddlFailed).toBe(true);
			expect(breaker.failures).toBe(1);

			replay.destroy();
			breaker.destroy();
		});
	});
});


describe('cancelled breaker admissions', () => {
	it('keeps healthy and absent breakers usable when work is cancelled', () => {
		const breaker = createCircuitBreaker();
		const cancel = breaker.guard();
		cancel();
		cancel();
		expect(breaker.state).toBe('healthy');
		expect(() => breaker.guard()).not.toThrow();
		expect(() => guardBreaker(undefined)()).not.toThrow();
		expect(() => guardBreaker(false)()).not.toThrow();
		expect(() => guardBreaker({ guard: () => 1 })()).not.toThrow();
		breaker.destroy();
	});

	it('returns one probe without giving a backend verdict', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 0 });
		try {
			breaker.failure(new Error('offline'));
			await new Promise((resolve) => setTimeout(resolve, 5));
			const cancel = breaker.guard();
			expect(() => breaker.guard()).toThrow(CircuitBrokenError);
			cancel();
			expect(breaker.state).toBe('probing');
			expect(breaker.failures).toBe(1);
			breaker.guard();
			cancel();
			expect(() => breaker.guard()).toThrow(CircuitBrokenError);
		} finally {
			breaker.destroy();
		}
	});

	it('releases only the issuing key and tolerates duplicate and post-destroy calls', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 0 });
		try {
			breaker.failure(new Error('offline'), 'a');
			breaker.failure(new Error('offline'), 'b');
			await new Promise(resolve => setTimeout(resolve, 5));
			const releaseA = breaker.guard('a');
			const releaseB = breaker.guard('b');
			releaseA();
			releaseA();
			expect(() => breaker.guard('b')).toThrow(CircuitBrokenError);
			breaker.guard('a');
			expect(() => breaker.guard('a')).toThrow(CircuitBrokenError);
			breaker.destroy();
			expect(() => releaseB()).not.toThrow();
			expect(() => breaker.guard('b')).toThrow(CircuitBrokenError);
		} finally {
			breaker.destroy();
		}
	});

	it('cannot release a probe from a later generation', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 0 });
		try {
			breaker.failure(new Error('offline'));
			await new Promise((resolve) => setTimeout(resolve, 5));
			const cancel = breaker.guard();
			breaker.failure(new Error('still offline'));
			await new Promise((resolve) => setTimeout(resolve, 5));
			breaker.guard();
			cancel();
			expect(() => breaker.guard()).toThrow(CircuitBrokenError);
		} finally {
			breaker.destroy();
		}
	});

	it('releases the probe slot when cursor snapshot serialization fails with snapshotIntervalMs: 0', async () => {
		const client = mockRedisClient('cursor-probe:');
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 0 });
		const platform = mockPlatform();
		const ws = mockWs({ name: 'alice' });
		const user = { name: 'alice' };
		const cursor = createCursor(client, {
			breaker,
			snapshotIntervalMs: 0,
			throttle: 0,
			topicThrottle: 0,
			select: () => user
		});
		try {
			await cursor.attach(ws, 'board', platform);
			cursor.update(ws, 'board', { x: 1, y: 2 }, platform);

			breaker.failure(new Error('offline'));
			await new Promise((resolve) => setTimeout(resolve, 10));
			expect(breaker.state).toBe('probing');

			// Make the cached user object circular so queueSnapshot's JSON.stringify
			// throws after taking the probe slot, and fail relay's own JSON.stringify
			// (call #3, after update's size check and mockPlatform.publishWire) so
			// nothing else touches the breaker afterwards.
			user.self = user;
			let calls = 0;
			const data = {
				x: 3,
				y: 4,
				toJSON() {
					calls++;
					if (calls <= 2) return { x: 3, y: 4 };
					throw new Error('cannot serialize relay');
				}
			};
			cursor.update(ws, 'board', data, platform);
			expect(breaker.state).toBe('probing');
			expect(() => breaker.guard()).not.toThrow();
		} finally {
			cursor.destroy();
			breaker.destroy();
		}
	});

	it.each(['sortedset', 'stream'])('keeps late %s replay delivery separate from a replacement probe', async storage => {
		vi.useFakeTimers();
		const client = mockRedisClient('late-replay:');
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10, probeTimeout: 20 });
		const platform = mockPlatform();
		const replay = createReplay(client, { storage, breaker });
		try {
			await replay.publish(platform, 'room', 'msg', { n: 1 });
			const read = Promise.withResolvers();
			interceptReplayRead(client, async next => { await read.promise; return next(); });
			breaker.failure();
			await vi.advanceTimersByTimeAsync(10);
			const delivery = replay.replay(subscribedWs('room'), 'room', 0, platform);
			await vi.advanceTimersByTimeAsync(30);
			const replacement = breaker.guard();
			read.resolve();
			await expect(delivery).resolves.toBe(1);
			expect(platform.sent.map(frame => frame.event)).toEqual(['msg', 'end']);
			expect(breaker.state).toBe('probing');
			expect(() => breaker.guard()).toThrow(CircuitBrokenError);
			replacement();
		} finally { replay.destroy(); breaker.destroy(); vi.useRealTimers(); }
	});

	it('settles a probing breaker on non-stale stream replay reads', async () => {
		const client = mockRedisClient('stream-probe:');
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 0 });
		const platform = mockPlatform();
		const ws = subscribedWs('room');
		const replay = createReplay(client, { storage: 'stream', breaker });
		try {
			await replay.publish(platform, 'room', 'msg', { n: 1 });
			breaker.failure(new Error('offline'));
			await new Promise((resolve) => setTimeout(resolve, 10));
			expect(breaker.state).toBe('probing');

			await replay.replay(ws, 'room', 0, platform);
			expect(breaker.state).toBe('healthy');
			expect(() => breaker.guard()).not.toThrow();
		} finally {
			breaker.destroy();
		}
	});

	it('does not leak or falsely heal a probing breaker when closing an idle cursor spectator or redundant presence socket', async () => {
		const client = mockRedisClient('idle-probe:');
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 0 });
		const platform = mockPlatform();
		const spectator = mockWs({ name: 'viewer' });
		const wsA = mockWs({ id: 'u1', name: 'alice' });
		const wsB = mockWs({ id: 'u1', name: 'alice' });
		const cursor = createCursor(client, { breaker, select: (u) => ({ name: u.name }) });
		const presence = createPresence(client, { breaker, key: 'id', select: (u) => ({ id: u.id, name: u.name }) });
		try {
			await cursor.attach(spectator, 'board', platform);
			await presence.join(wsA, 'room', platform);
			await presence.join(wsB, 'room', platform);

			breaker.failure(new Error('offline'));
			await new Promise((resolve) => setTimeout(resolve, 10));
			expect(breaker.state).toBe('probing');

			await cursor.hooks.close(spectator, { platform });
			expect(breaker.state).toBe('probing');
			await presence.hooks.close(wsA, { platform });
			expect(breaker.state).toBe('probing');
			expect(() => breaker.guard()).not.toThrow();
		} finally {
			cursor.destroy();
			presence.destroy();
			breaker.destroy();
		}
	});

	it('releases parked CRDT and topic-broadcast probe slots synchronously on destroy while subscribe is pending', async () => {
		const stallClient = (prefix) => {
			const base = mockRedisClient(prefix);
			const messageListeners = [];
			return {
				...base,
				deliverMessage(channel, payload) {
					for (const fn of messageListeners) fn(channel, payload);
				},
				duplicate() {
					const dup = base.duplicate();
					const origOn = dup.on.bind(dup);
					dup.on = (event, fn) => {
						if (event === 'message') messageListeners.push(fn);
						return origOn(event, fn);
					};
					dup.subscribe = () => new Promise(() => {});
					return dup;
				}
			};
		};
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 0 });
		const crdtClient = stallClient('crdt-destroy:');
		const tbClient = stallClient('tb-destroy:');
		const crdt = createCrdtCluster(crdtClient, { breaker });
		const broadcast = createTopicBroadcast(tbClient, { breaker, requestTimeoutMs: 50 });
		try {
			crdt.onMessage({ onUpdate() {}, onSyncRequest() {}, onSyncReply() {} });
			broadcast.onRequest(async () => []);

			breaker.failure(new Error('offline'));
			await new Promise((resolve) => setTimeout(resolve, 10));
			expect(breaker.state).toBe('probing');

			crdt.relayUpdate('doc', 'room', new Uint8Array([1, 2, 3]));
			expect(() => breaker.guard()).toThrow(CircuitBrokenError);
			crdt.destroy();
			expect(breaker.state).toBe('probing');
			expect(() => breaker.guard()).not.toThrow();

			breaker.failure(new Error('still offline'));
			await new Promise((resolve) => setTimeout(resolve, 10));
			expect(breaker.state).toBe('probing');

			// Deliver an inbound request so publish() takes the probe slot and parks on subscriberReady.
			tbClient.deliverMessage('tb-destroy:topic-broadcast:events', JSON.stringify({
				i: 'peer', k: 'treq', ref: 'r1', t: 'room', e: 'ping', d: {}, ms: 50
			}));
			await new Promise((resolve) => setTimeout(resolve, 0));
			expect(() => breaker.guard()).toThrow(CircuitBrokenError);
			// Release must happen synchronously inside destroy(), before zrem or quit settles.
			const destroying = broadcast.destroy();
			expect(breaker.state).toBe('probing');
			expect(() => breaker.guard()).not.toThrow();
			await destroying;
		} finally {
			crdt.destroy();
			await broadcast.destroy();
			breaker.destroy();
		}
	});

	it('invokes custom breaker release() at most once when destroy() rejects pending subscribe on CRDT and topic-broadcast', async () => {
		const rejectingClient = (prefix) => {
			const base = mockRedisClient(prefix);
			const messageListeners = [];
			let rejectSub = null;
			return {
				...base,
				deliverMessage(channel, payload) {
					for (const fn of messageListeners) fn(channel, payload);
				},
				duplicate() {
					const dup = base.duplicate();
					const origOn = dup.on.bind(dup);
					dup.on = (event, fn) => {
						if (event === 'message') messageListeners.push(fn);
						return origOn(event, fn);
					};
					dup.subscribe = () => new Promise((_, reject) => { rejectSub = reject; });
					dup.quit = () => {
						rejectSub?.(new Error('Connection is closed'));
						return Promise.resolve('OK');
					};
					return dup;
				}
			};
		};
		const countingBreaker = () => {
			let guards = 0;
			let releases = 0;
			return {
				get guards() { return guards; },
				get releases() { return releases; },
				guard() {
					guards++;
					return () => { releases++; };
				},
				success() {},
				failure() {}
			};
		};

		const crdtBreaker = countingBreaker();
		const tbBreaker = countingBreaker();
		const crdt = createCrdtCluster(rejectingClient('crdt-once:'), { breaker: crdtBreaker });
		const tbClient = rejectingClient('tb-once:');
		const broadcast = createTopicBroadcast(tbClient, { breaker: tbBreaker, requestTimeoutMs: 50 });
		try {
			crdt.onMessage({ onUpdate() {}, onSyncRequest() {}, onSyncReply() {} });
			broadcast.onRequest(async () => []);

			crdt.relayUpdate('doc', 'room', new Uint8Array([1, 2, 3]));
			expect(crdtBreaker.guards).toBe(1);
			crdt.destroy();
			await new Promise((resolve) => setTimeout(resolve, 10));
			expect(crdtBreaker.releases).toBe(1);

			// A stalled subscription must not advertise this instance.
			expect(tbBreaker.guards).toBe(0);
			tbClient.deliverMessage('tb-once:topic-broadcast:events', JSON.stringify({
				i: 'peer', k: 'treq', ref: 'r1', t: 'room', e: 'ping', d: {}, ms: 50
			}));
			await new Promise((resolve) => setTimeout(resolve, 0));
			expect(tbBreaker.guards).toBe(1); // The parked reply alone.
			await broadcast.destroy();
			await new Promise((resolve) => setTimeout(resolve, 10));
			expect(tbBreaker.releases).toBe(1);
		} finally {
			crdt.destroy();
			await broadcast.destroy();
		}
	});

	it('releases CRDT resync round probes after round timeout on stalled publish or subscribe and synchronously on destroy', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 0 });
		let stallPublish = false;
		// Case 1: stalled redis.publish + syncWindowMs timeout + destroy()
		const pubStallBase = mockRedisClient('crdt-round-pub:');
		const pubStallClient = {
			...pubStallBase,
			redis: {
				...pubStallBase.redis,
				publish: (...args) => (stallPublish ? new Promise(() => {}) : pubStallBase.redis.publish(...args))
			}
		};
		const crdtPub = createCrdtCluster(pubStallClient, { breaker, persistLeaseMs: 90 });
		// Case 2: stalled subscriberReady + syncWindowMs timeout
		const subStallBase = mockRedisClient('crdt-round-sub:');
		const subStallClient = {
			...subStallBase,
			duplicate() {
				const dup = subStallBase.duplicate();
				dup.subscribe = () => new Promise(() => {});
				return dup;
			}
		};
		const crdtSub = createCrdtCluster(subStallClient, { breaker, persistLeaseMs: 90 });
		try {
			crdtPub.onMessage({
				onUpdate() {},
				onSyncRequest(declKey, topic, _sv, from) { crdtPub.sendSyncReply(declKey, topic, [9], from); },
				onSyncReply() {}
			});
			await new Promise((resolve) => setTimeout(resolve, 10));

			breaker.failure(new Error('offline'));
			// Refused while breaker is open: marks 'room' known + stale (no KIND_UPDATE in inflight).
			crdtPub.requestSync('doc', 'room', []);
			stallPublish = true;
			await new Promise((resolve) => setTimeout(resolve, 10));
			expect(breaker.state).toBe('probing');

			const persistPub = crdtPub.acquirePersist('room').catch((e) => e);
			expect(() => breaker.guard()).toThrow(CircuitBrokenError);
			const pubErr = await persistPub;
			expect(pubErr).toBeInstanceOf(Error);
			// Round timed out and left `rounds`, while stalled redis.publish still holds the probe.
			expect(() => breaker.guard()).toThrow(CircuitBrokenError);
			crdtPub.destroy();
			expect(breaker.state).toBe('probing');
			expect(() => breaker.guard()).not.toThrow();

			breaker.failure(new Error('still offline'));
			crdtSub.onMessage({
				onUpdate() {},
				onSyncRequest(declKey, topic, _sv, from) { crdtSub.sendSyncReply(declKey, topic, [9], from); },
				onSyncReply() {}
			});
			crdtSub.requestSync('doc', 'room', []);
			await new Promise((resolve) => setTimeout(resolve, 10));
			expect(breaker.state).toBe('probing');

			const persistSub = crdtSub.acquirePersist('room').catch((e) => e);
			expect(() => breaker.guard()).toThrow(CircuitBrokenError);
			const subErr = await persistSub;
			expect(subErr).toBeInstanceOf(Error);
			// Once the round timed out on a stalled subscribe, its parked publishes were cancelled
			// and the probe slot is released instead of wedging subsequent retries.
			await new Promise((resolve) => setTimeout(resolve, 0));
			expect(breaker.state).toBe('probing');
			expect(() => breaker.guard()).not.toThrow();
		} finally {
			crdtPub.destroy();
			crdtSub.destroy();
			breaker.destroy();
		}
	});

	it('presence leaveTopic releases probing slot without tripping breaker if leaveArgs serialization throws', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 2, resetTimeout: 0 });
		const client = mockRedisClient('presence-ser:');
		const platform = mockPlatform();
		const ws = mockWs({ id: 'u1', name: 'alice' });
		const presence = createPresence(client, { breaker, key: 'id', select: (u) => ({ id: u.id, name: u.name }) });
		try {
			await presence.join(ws, 'room', platform);
			expect(await presence.count('room')).toBe(1);

			breaker.failure(new Error('err1'));
			breaker.failure(new Error('err2'));
			await new Promise((resolve) => setTimeout(resolve, 10));
			expect(breaker.state).toBe('probing');

			// Inject a JSON.stringify failure on leaveArgs so leaveTopic cancels its probe cleanly.
			const origStringify = JSON.stringify;
			let thrown = false;
			JSON.stringify = (...args) => {
				if (!thrown) { thrown = true; throw new TypeError('Converting circular structure to JSON'); }
				return origStringify(...args);
			};
			try {
				await presence.leave(ws, platform, 'room');
			} finally {
				JSON.stringify = origStringify;
			}
			expect(thrown).toBe(true);
			expect(breaker.state).toBe('probing');
			expect(breaker.failures).toBe(2);
			expect(() => breaker.guard()).not.toThrow();
		} finally {
			presence.destroy();
			breaker.destroy();
		}
	});

	it.each(['success', 'reset'])('ignores a stale probe release called after %s()', async (settle) => {
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 0, probeConcurrency: 1 });
		try {
			breaker.failure(new Error('trip 1'));
			await new Promise((resolve) => setTimeout(resolve, 10));
			expect(breaker.state).toBe('probing');
			const staleRelease = breaker.guard();
			expect(() => breaker.guard()).toThrow(CircuitBrokenError);

			breaker[settle]();
			expect(breaker.state).toBe('healthy');

			breaker.failure(new Error('trip 2'));
			await new Promise((resolve) => setTimeout(resolve, 10));
			expect(breaker.state).toBe('probing');
			const liveRelease = breaker.guard();
			expect(() => breaker.guard()).toThrow(CircuitBrokenError);

			// Stale release from the earlier probing window must not refill this window's budget.
			staleRelease();
			expect(() => breaker.guard()).toThrow(CircuitBrokenError);

			liveRelease();
			expect(() => breaker.guard()).not.toThrow();
		} finally {
			breaker.destroy();
		}
	});

	it('ignores a stale probe release after the key was evicted at MAX_BREAKER_KEYS', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 0, probeConcurrency: 1 });
		try {
			breaker.failure(new Error('trip 1'), 'victim');
			await new Promise((resolve) => setTimeout(resolve, 10));
			expect(breaker.stateOf('victim')).toBe('probing');
			const staleRelease = breaker.guard('victim');
			expect(() => breaker.guard('victim')).toThrow(CircuitBrokenError);

			// Fill the map with other broken keys to evict the oldest keyed entry ('victim').
			for (let i = 0; i < MAX_BREAKER_KEYS; i++) {
				breaker.failure(new Error('evict'), 'evict:' + i);
			}
			expect(breaker.stateOf('victim')).toBe('healthy');

			// Re-break 'victim' into a fresh state record with the same generation number.
			breaker.failure(new Error('trip 2'), 'victim');
			await new Promise((resolve) => setTimeout(resolve, 10));
			expect(breaker.stateOf('victim')).toBe('probing');
			const liveRelease = breaker.guard('victim');
			expect(() => breaker.guard('victim')).toThrow(CircuitBrokenError);

			staleRelease();
			expect(() => breaker.guard('victim')).toThrow(CircuitBrokenError);

			liveRelease();
			expect(() => breaker.guard('victim')).not.toThrow();
		} finally {
			breaker.destroy();
		}
	});
});

describe('tryBehind', () => {
	it.each(['healthy', undefined])('gives every admission of a custom guard that counts back (state %s)', async (state) => {
		let held = 0;
		const counted = [], settle = (name) => () => { counted.push(name); held--; };
		const breaker = {
			state, success: settle('success'), failure: settle('failure'),
			guard() {
				held++;
				let open = true;
				return () => { if (open) held--; open = false; };
			}
		};
		await tryBehind(breaker, async () => 1);
		expect(held).toBe(0);
		await expect(tryBehind(breaker, async () => { throw new Error('refused'); })).rejects.toThrow('refused');
		expect(held).toBe(0);
		// A breaker that does not say it is healthy may have let a probe through.
		expect(counted).toEqual(state === 'healthy' ? [] : ['success']);
	});
});
