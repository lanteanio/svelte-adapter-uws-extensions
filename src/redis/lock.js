/**
 * Cluster-wide COOPERATIVE locking primitive for svelte-adapter-uws.
 *
 * `withLock(key, fn)` serializes access per key across every instance while
 * every holder stays responsive to its lease. It is a TTL lease with
 * cooperative release, NOT a hard fencing mutex: a holder that stalls past
 * `ttlMs` (GC pause, blocked loop) loses the lease while still running, and a
 * successor can acquire and overlap it. The `AbortSignal` tells such a holder
 * to bail, but is advisory. For strict single-writer correctness across a
 * stall, make the protected resource reject stale writes, or use the
 * task runner (Postgres fence). The internal lease token guards release and
 * heartbeat only; it is not surfaced to `fn`. With `fence: true`, a separate
 * persistent monotonic counter is passed as the callback's second argument.
 * Cooperating holders must use the same Redis client keyPrefix so they share
 * counter history. The client-relative lock-fences: namespace is reserved.
 *
 * Distinct from `redis/fence`: fence is task-runner-specific
 * (one fence per `taskId`, paired with the Postgres state machine);
 * this lock is a general-purpose primitive any user code can grab.
 *
 * Backing primitive: `SET <key> <leaseToken> NX PX <ttlMs>` to acquire,
 * Lua-atomic `if get == leaseToken then del end` to release. While the
 * holder is running, a heartbeat tick refreshes the TTL via Lua-atomic
 * `if get == leaseToken then pexpire end`. If the heartbeat reports
 * "no longer ours" (operator force-takeover, TTL elapsed before our
 * heartbeat could refresh, etc.), the supplied `AbortSignal` fires so
 * the user code can bail.
 *
 * @module svelte-adapter-uws-extensions/redis/lock
 */

import { observeBreaker, sendRegardless } from '../shared/breaker-admission.js';
import { assert } from '../shared/assert.js';
import { isCluster } from '../shared/cluster.js';
import { evalCached } from '../shared/eval-cached.js';
import { isOnline, retryRelease } from '../shared/retry-release.js';
import { keepClientCommandDataOutOfErrors, withoutCommandData } from '../shared/command-errors.js';
import {
	randomBytes,
	randomFloat,
	monotonicNow,
	setTimer,
	clearTimer
} from '../shared/runtime.js';
import {
	LEASE_RENEW_SCRIPT as HEARTBEAT_SCRIPT,
	LEASE_RELEASE_SCRIPT as RELEASE_SCRIPT
} from '../shared/lease-scripts.js';
import { defineOptions, MAX_TIMER_INTERVAL_MS, option, assertWholeExpiry, timerCeiling, wholeExpiry } from '../shared/options.js';
import { synchronous } from '../shared/callbacks.js';

/**
 * @typedef {Object} DistributedLockOptions
 * @property {boolean} [fence=false] - Pass a persistent monotonic fence as the callback's second argument. The sink must atomically reject stale fences.
 * @property {string} [keyPrefix='lock:'] - Prefix prepended (after the client keyPrefix) to every lock key.
 * @property {number} [defaultTtlMs=30000] - Default TTL on a held lock in milliseconds. Heartbeat refreshes this back to the original value before it elapses. Override per call via `withLock(key, fn, { ttlMs })`.
 * @property {number} [retryDelayMs=50] - Sleep between acquire retries when the key is held by another instance.
 * @property {number} [maxWaitMs=5000] - Total time to wait for the key to free up before throwing a `LockAcquireTimeoutError`. Override per call via `withLock(key, fn, { maxWaitMs })`.
 * @property {number} [heartbeatMs] - Maximum heartbeat interval. Defaults to `defaultTtlMs / 3`. The timer also caps the delay at half the usable time left.
 * @property {(key: string) => string} [mapKey] - Map lock key names to bounded label values for cardinality control on the `lock_acquired_total` / `lock_lost_total` / `lock_acquire_timeouts_total` counters. Default: the identifier-free class "all".
 * @property {import('../shared/breaker.js').BreakerObserver} [breaker]
 * @property {import('../prometheus/index.js').MetricsRegistry} [metrics]
 */

const DEFAULT_KEY_PREFIX = 'lock:';
const DEFAULT_TTL_MS = 30_000;
const DEFAULT_RETRY_DELAY_MS = 50;
const DEFAULT_MAX_WAIT_MS = 5000;

export class LockAcquireTimeoutError extends Error {
	constructor(key, waitedMs) {
		super(`lock: failed to acquire "${key}" within ${Math.round(waitedMs)}ms`);
		this.name = 'LockAcquireTimeoutError';
		this.code = 'LOCK_ACQUIRE_TIMEOUT';
		this.key = key;
		this.waitedMs = waitedMs;
	}
}

export class LockLostError extends Error {
	constructor(key) {
		super(`lock: lost ownership of "${key}" (lease ownership changed or TTL elapsed)`);
		this.name = 'LockLostError';
		this.code = 'LOCK_LOST';
		this.key = key;
	}
}

const leaseHeartbeatCeiling = timerCeiling({ scale: 1 / 3 });

const validateOptions = defineOptions({
	factory: 'createDistributedLock',
	label: 'lock',
	types: 'DistributedLockOptions in redis/lock.d.ts'
}, {
	// Joined into every key: a number or an object would be used as its string form.
	keyPrefix: option.string,
	// Sent to Redis as PX / PEXPIRE.
	defaultTtlMs: wholeExpiry(),
	// The retry sleep is this plus up to 25% jitter.
	retryDelayMs: timerCeiling({ scale: 1.25 }),
	maxWaitMs: option.known,
	heartbeatMs: timerCeiling(),
	fence: option.known,
	mapKey: option.known,
	breaker: option.collaborator,
	metrics: option.collaborator
});

/**
 * Create a cluster-wide distributed lock factory.
 *
 * @param {import('./index.js').RedisClient} client
 * @param {DistributedLockOptions} [options]
 *
 * @example
 * ```js
 * import { createDistributedLock } from 'svelte-adapter-uws-extensions/redis/lock';
 *
 * const lock = createDistributedLock(redis, {
 *   defaultTtlMs: 30_000,
 *   maxWaitMs: 5000
 * });
 *
 * await lock.withLock('order-42', async (signal) => {
 *   // serialized cluster-wide. Bail when `signal.aborted` if the heartbeat
 *   // detects we lost ownership mid-flight.
 * });
 * ```
 */
export function createDistributedLock(client, options = {}) {
	keepClientCommandDataOutOfErrors(client);
	options = validateOptions(options ?? {});
	if (!client || !client.redis) {
		throw new Error('lock: client (from createRedisClient) is required');
	}
	const keyPrefix = options.keyPrefix !== undefined ? options.keyPrefix : DEFAULT_KEY_PREFIX;
	const defaultTtlMs = options.defaultTtlMs ?? DEFAULT_TTL_MS;
	if (!Number.isFinite(defaultTtlMs) || defaultTtlMs < 1) {
		throw new Error('lock: defaultTtlMs must be a positive number (ms)');
	}
	const retryDelayMs = options.retryDelayMs ?? DEFAULT_RETRY_DELAY_MS;
	if (!Number.isFinite(retryDelayMs) || retryDelayMs < 0) {
		throw new Error('lock: retryDelayMs must be a non-negative number (ms)');
	}
	const maxWaitMs = options.maxWaitMs ?? DEFAULT_MAX_WAIT_MS;
	if (!Number.isFinite(maxWaitMs) || maxWaitMs < 0) {
		throw new Error('lock: maxWaitMs must be a non-negative number (ms)');
	}
	const heartbeatMs = options.heartbeatMs ?? Math.max(1, Math.floor(defaultTtlMs / 3));
	if (!Number.isFinite(heartbeatMs) || heartbeatMs < 1) {
		throw new Error('lock: heartbeatMs must be a positive number (ms)');
	}
	// Without an explicit heartbeatMs, a third of the lease paces the heartbeat timer.
	if (options.heartbeatMs == null) leaseHeartbeatCeiling('lock: defaultTtlMs', defaultTtlMs);
	if (options.mapKey !== undefined && typeof options.mapKey !== 'function') {
		throw new Error('lock: mapKey must be a function');
	}
	if (options.fence !== undefined && typeof options.fence !== 'boolean') throw new TypeError('lock: fence must be a boolean');
	const mapKey = synchronous(options.mapKey) || (() => 'all');
	const breaker = observeBreaker(options.breaker);
	const redis = client.redis;
	const counterPrefix = client.key('lock-fences:');

	const m = options.metrics;
	const mAcquired = m?.counter('lock_acquired_total', 'Locks acquired by key class', ['key_class']);
	const mWait = m?.histogram('lock_acquire_wait_seconds', 'Time waited from withLock call to successful acquire (seconds)', [],
		[0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10]);
	const mTimeouts = m?.counter('lock_acquire_timeouts_total', 'withLock calls that exceeded maxWaitMs without acquiring', ['key_class']);
	const mLost = m?.counter('lock_lost_total', 'Locks whose lease ownership was lost', ['key_class']);

	function fullKey(key) {
		return client.key(keyPrefix + key);
	}

	// A driver that sends an unanswered SET again can miss NX on its own key.
	const replays = isCluster(redis) || redis.options?.autoResendUnfulfilledCommands === true;

	function release(key, token) {
		return evalCached(redis, RELEASE_SCRIPT, 1, key, token);
	}

	async function abandon(key, token, ttlMs) {
		try { await release(key, token); }
		catch { retryRelease(client, release, key, token, ttlMs); }
	}

	async function withLock(key, fn, callOpts = {}) {
		if (typeof key !== 'string' || key.length === 0) {
			throw new Error('lock.withLock: key must be a non-empty string');
		}
		if (typeof fn !== 'function') {
			throw new Error('lock.withLock: fn must be a function');
		}
		const ttlMs = callOpts.ttlMs ?? defaultTtlMs;
		if (!Number.isFinite(ttlMs) || ttlMs < 1) {
			throw new Error('lock.withLock: ttlMs must be a positive number (ms)');
		}
		assertWholeExpiry('lock.withLock: ttlMs', ttlMs);
		if (!Number.isSafeInteger(ttlMs)) throw new RangeError('lock.withLock: ttlMs must be a safe integer');
		const callMaxWaitMs = callOpts.maxWaitMs ?? maxWaitMs;
		if (!Number.isFinite(callMaxWaitMs) || callMaxWaitMs < 0) {
			throw new Error('lock.withLock: maxWaitMs must be a non-negative number (ms)');
		}
		const useFence = callOpts.fence ?? options.fence ?? false;
		if (typeof useFence !== 'boolean') throw new TypeError('lock.withLock: fence must be a boolean');
		let orderedFence;
		const externalSignal = callOpts.signal;
		if (externalSignal && externalSignal.aborted) {
			throw externalSignal.reason || new Error('lock.withLock: aborted before acquire');
		}

		const fullK = fullKey(key);
		if (fullK.startsWith(counterPrefix)) throw new TypeError('lock: lock-fences: is reserved for monotonic counters');
		const keyClass = mapKey(key);
		const leaseToken = randomBytes(16).toString('hex');

		// Compare-and-delete releases bypass the breaker so a failed operation
		// still frees the lease. They never report a verdict.

		// Acquire loop. Timing uses `monotonicNow()` (a `performance.now()`-backed
		// counter) so a backward NTP step between successive reads cannot make
		// elapsed appear negative (extending the timeout indefinitely) or
		// produce a histogram observation that underflows the bucket boundaries.
		const start = monotonicNow();
		// Redis can count down faster than the holder's monotonic clock.
		// Allow two coarse timer ticks on top of clock drift. Scale the
		// timer allowance from 2 ms at 100 ms to 32 ms at 300 ms so a
		// short lease can still accommodate a slow acquisition.
		const timerSlackMs = Math.min(32, 2 + Math.floor(Math.max(0, ttlMs - 100) * 0.15));
		const driftMs = Math.min(ttlMs / 4, Math.ceil(ttlMs * 0.06) + timerSlackMs);
		const usableMs = ttlMs - driftMs;
		let leaseDeadline = start + usableMs, acknowledgedAt;
		while (true) {
			let result, sent = false;
			try {
				result = await sendRegardless(breaker, () => {
					sent = isOnline(redis);
					return redis.set(fullK, leaseToken, 'NX', 'PX', ttlMs);
				});
				if (result !== 'OK' && replays && await redis.get(fullK) === leaseToken) result = 'OK';
			} catch (err) {
				// Redis may have run the SET although its reply never arrived.
				if (sent && err?.name !== 'ReplyError') retryRelease(client, release, fullK, leaseToken, ttlMs);
				// The refused SET carries the lock key and the lease token.
				throw withoutCommandData(err);
			}
			if (result === 'OK') {
				acknowledgedAt = monotonicNow();
				mWait?.observe((acknowledgedAt - start) / 1000);
				mAcquired?.inc({ key_class: keyClass });
				if (useFence) {
					try {
						const counterKey = counterPrefix + Buffer.from(fullK).toString('base64url');
						const reply = await sendRegardless(breaker, () => redis.incr(counterKey));
						// A client created with `stringNumbers: true` replies with a
						// decimal string; Number() of one past 2^53 is not a safe integer.
						orderedFence = typeof reply === 'string' && /^[1-9]\d*$/.test(reply) ? Number(reply) : reply;
						if (!Number.isSafeInteger(orderedFence) || orderedFence < 1) throw new RangeError('lock: fence counter must be a positive safe integer');
						// A delayed increment may arrive after another holder acquired.
						// Validate ownership AFTER it, then enforce the conservative
						// lease deadline below before exposing the fence to user code.
						// Separate single-key commands also work across Cluster slots.
						if (await sendRegardless(breaker, () => redis.get(fullK)) !== leaseToken) throw new LockLostError(key);
					} catch (error) {
						// Our own verdicts are not backend failures.
						if (error instanceof LockLostError) mLost?.inc({ key_class: keyClass });
						await abandon(fullK, leaseToken, ttlMs);
						throw error;
					}
					acknowledgedAt = monotonicNow();
				}
				if (acknowledgedAt >= leaseDeadline) {
					mLost?.inc({ key_class: keyClass });
					await abandon(fullK, leaseToken, ttlMs);
					throw new LockLostError(key);
				}
				break;
			}
			const elapsed = monotonicNow() - start;
			if (elapsed >= callMaxWaitMs) {
				mTimeouts?.inc({ key_class: keyClass });
				throw new LockAcquireTimeoutError(key, elapsed);
			}
			// Jittered backoff: spread N contending callers across the retry
			// window so a single key-handoff does not produce an N-way SET-NX
			// burst on the Redis socket. A uniform float is the right primitive
			// (thundering-herd avoidance, not security-relevant). +/-25% of
			// retryDelayMs preserves the expected wait while smearing actual
			// delays over [0.75x, 1.25x] of the configured base.
			const jitter = (randomFloat() - 0.5) * 0.5 * retryDelayMs;
			const delay = Math.max(0, Math.min(retryDelayMs + jitter, callMaxWaitMs - elapsed));
			await sleepWithAbort(delay, externalSignal);
			leaseDeadline = monotonicNow() + usableMs;
		}

		// Held: start heartbeat, run user fn under combined signal, release.
		const controller = new AbortController();
		const onExternalAbort = externalSignal ? () => controller.abort(externalSignal.reason) : null;
		if (externalSignal) {
			if (externalSignal.aborted) controller.abort(externalSignal.reason);
			else externalSignal.addEventListener('abort', onExternalAbort, { once: true });
		}

		let lost = false;
		let stopped = false;
		let settledAt;
		let lostError;
		// One timer watches the deadline during a refresh. Schedule the
		// next renewal once we know how much confirmed time remains.
		let inFlight = null, finishWaiter, heartbeatTimer;
		function armTimer(delay) {
			heartbeatTimer = setTimer(heartbeatDue, delay);
			if (heartbeatTimer.unref) heartbeatTimer.unref();
		}
		function scheduleRenewal(remaining) {
			// Leave at least half the usable time for the reply, subject
			// to the timer's one millisecond minimum.
			armTimer(Math.max(1, Math.min(heartbeatMs, Math.floor(remaining / 2))));
		}
		async function heartbeatTick() {
			try {
				if (lost || stopped) return;
				const sentAt = monotonicNow();
				// Renewal, like release, belongs to an already admitted lock.
				// Another store's outage must not interrupt this callback's lease.
				const r = await evalCached(redis, HEARTBEAT_SCRIPT, 1, fullK, leaseToken, ttlMs);
				if (lost || (stopped && !finishWaiter)) return;
				if (Number(r) !== 1 || (settledAt ?? monotonicNow()) >= leaseDeadline) {
					lost = true;
					lostError = new LockLostError(key);
					mLost?.inc({ key_class: keyClass });
					controller.abort(lostError);
				} else leaseDeadline = sentAt + usableMs;
			} catch (err) {
				// An error does not extend the deadline. A later refresh may still
				// recover within it; the deadline-capped timer detects expiry.
			} finally {
				inFlight = null;
				finishWaiter?.();
				finishWaiter = undefined;
				if (!lost && !stopped) {
					clearTimer(heartbeatTimer);
					const remaining = leaseDeadline - monotonicNow();
					if (remaining <= 0) heartbeatDue();
					else scheduleRenewal(remaining);
				}
			}
		}
		function heartbeatDue() {
			if (lost) return;
			// Once the callback has finished, keep listening for a pending
			// ownership verdict through the full TTL. No new renewal is sent.
			const deadline = stopped ? leaseDeadline + driftMs : leaseDeadline;
			const remaining = deadline - monotonicNow();
			if (remaining <= 0) {
				if (!stopped) {
					lost = true;
					lostError = new LockLostError(key);
					mLost?.inc({ key_class: keyClass });
					controller.abort(lostError);
				}
				finishWaiter?.();
				finishWaiter = undefined;
			} else {
				if (!stopped && !inFlight) inFlight = Promise.resolve().then(heartbeatTick).catch(() => {});
				armTimer(Math.min(MAX_TIMER_INTERVAL_MS, remaining));
			}
		}
		scheduleRenewal(leaseDeadline - acknowledgedAt);

		let result;
		try {
			result = await (useFence ? fn(controller.signal, orderedFence) : fn(controller.signal));
		} finally {
			settledAt = monotonicNow();
			stopped = true;
			// Keep deadline observation alive while an admitted refresh settles.
			// Expiry releases this wait even if the transport never replies.
			const inTime = settledAt < leaseDeadline;
			if (inFlight && !lost && inTime) await new Promise(resolve => { finishWaiter = resolve; });
			clearTimer(heartbeatTimer);
			if (externalSignal) externalSignal.removeEventListener('abort', onExternalAbort);
			// A loss verdict always calls controller.abort(...). The signal must
			// always be aborted by the time we observe `lost`. The reverse
			// is not true: an external signal may have aborted the
			// controller without lostLock firing. No context: the lock key is the
			// application's, and it can embed a user or an order id.
			assert(!lost || controller.signal.aborted, 'lock.heartbeat.signal-aborted-iff-lost');
			if (lost) {
				// A renewal whose reply went missing may have kept the key alive.
				retryRelease(client, release, fullK, leaseToken, ttlMs);
			} else if (inFlight && inTime) {
				// The callback completed inside its lease, but its refresh never
				// replied. Release best-effort without delaying completed work.
				void abandon(fullK, leaseToken, ttlMs);
			} else {
				try {
					const released = await release(fullK, leaseToken);
					// Only the full TTL can explain a missing key by natural
					// expiry. Starting the drift margin is no proof of expiry.
					if (Number(released) !== 1 && (settledAt >= leaseDeadline || monotonicNow() < leaseDeadline + driftMs)) {
						lost = true;
						lostError = new LockLostError(key);
						mLost?.inc({ key_class: keyClass });
						controller.abort(lostError);
					}
				} catch (err) {
					retryRelease(client, release, fullK, leaseToken, ttlMs);
					// Cleanup latency cannot invalidate work completed inside the lease.
					if (settledAt >= leaseDeadline) {
						lost = true;
						lostError = new LockLostError(key);
						mLost?.inc({ key_class: keyClass });
						controller.abort(lostError);
					}
				}
			}
		}
		if (lost) throw lostError;
		return result;
	}

	return { withLock };
}

function sleepWithAbort(ms, signal) {
	if (ms <= 0) return Promise.resolve();
	return new Promise((resolve, reject) => {
		const t = setTimer(() => {
			if (signal) signal.removeEventListener('abort', onAbort);
			resolve();
		}, ms);
		if (t.unref) t.unref();
		const onAbort = () => {
			clearTimer(t);
			reject(signal.reason || new Error('lock: aborted while waiting'));
		};
		if (signal) {
			if (signal.aborted) {
				clearTimer(t);
				reject(signal.reason || new Error('lock: aborted while waiting'));
				return;
			}
			signal.addEventListener('abort', onAbort, { once: true });
		}
	});
}
