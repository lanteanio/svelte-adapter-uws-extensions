/**
 * Cluster-wide leader election via Redis lease.
 *
 * One worker across the cluster holds the lease at any moment; the
 * synchronous `isLeader()` getter is microsecond-cost and cached. Use
 * for cluster-wide singletons (cron schedulers, periodic cleanup,
 * health probes that should run from one place) where firing N times
 * across N workers would be wrong.
 *
 * Backing primitive: `SET <key> <instanceId> NX PX <leaseMs>` to acquire,
 * Lua-atomic compare-and-pexpire to renew, Lua-atomic compare-and-delete
 * to release. The compare-on-mutate guard means a stale renewal from a
 * worker that already lost leadership cannot extend somebody else's
 * lease, and a release call from one worker cannot delete somebody
 * else's lease.
 *
 * Failure model: fail-closed. A renewal that throws (Redis disconnect
 * or network partition) drops `_isLeader` to false and surfaces
 * via `onError`; the renewal interval keeps ticking so leadership can
 * recover when Redis recovers. Errors never escape the interval - a
 * losing-Redis event must not crash the worker. Across the cluster, a
 * partitioned Redis means the lease expires server-side and no worker
 * holds leadership until the partition heals - jobs miss ticks rather
 * than double-fire.
 *
 * GC pause caveat: a long stop-the-world pause on the leader can cause
 * brief overlap with a freshly-elected successor. Recommend job
 * idempotency at the consumer; this primitive does not provide fencing
 * tokens (consumer sinks for cron-style work rarely have the
 * machinery to consume them anyway).
 *
 * @module svelte-adapter-uws-extensions/redis/leader
 */

import { withBreaker } from '../shared/breaker.js';
import { registerClusterHealth } from '../shared/cluster-dashboard.js';
import { randomBytes, monotonicNow, setIntervalTimer, clearIntervalTimer } from '../shared/runtime.js';
import { evalCached } from '../shared/eval-cached.js';
import { LEASE_RENEW_SCRIPT, LEASE_RELEASE_SCRIPT } from '../shared/lease-scripts.js';
import { emitRegisteredFailure } from '../shared/diagnostic.js';
import { keepClientCommandDataOutOfErrors, withoutCommandData } from '../shared/command-errors.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { defineOptions, option, timerCeiling, wholeExpiry } from '../shared/options.js';

const DEFAULT_KEY = 'leader';
const DEFAULT_LEASE_MS = 30_000;

/**
 * @typedef {Object} LeaderOptions
 * @property {string} [key='leader'] - Redis key for the lease (prefixed by the client's keyPrefix).
 * @property {string} [instanceId] - This worker's identity. Default: `randomBytes(8).toString('hex')`. Override only if you want a stable identity for diagnostics; correctness does not depend on it.
 * @property {number} [leaseMs=30000] - TTL on the lease in milliseconds. Worst-case window between leader death and successor takeover.
 * @property {number} [renewMs] - Renewal interval in milliseconds. Must be `< leaseMs`. Default: `leaseMs / 3`. Also the interval at which non-leaders attempt fresh acquire.
 * @property {(err: Error) => void} [onError] - Called on every Redis failure (renewal, fresh acquire, release). Use for structured logging. Errors never escape the renewal interval regardless.
 * @property {(key: string) => string} [mapKey] - Map the lease key to a bounded label value for cardinality control on the four leader counters. Default: the identifier-free class "all".
 * @property {import('../shared/breaker.js').CircuitBreaker} [breaker]
 * @property {import('../prometheus/index.js').MetricsRegistry} [metrics]
 */

/**
 * @typedef {Object} Leader
 * @property {() => boolean} isLeader - Synchronous cached check. Microsecond-cost. Call at the top of every cron tick / scheduled job.
 * @property {() => Promise<string | null>} currentLeader - Single-GET diagnostic read of the current owner's instanceId. Returns null if unowned or on Redis failure.
 * @property {() => Promise<void>} stop - Stop the renewal interval and best-effort release the lease via compare-and-delete so a sibling can take over within `renewMs` instead of `leaseMs`. Idempotent. Never throws.
 * @property {string} instanceId - This worker's identity (provided or generated).
 * @property {string} key - The fully-prefixed lease key (useful for diagnostics).
 */

const leaseRenewCeiling = timerCeiling({ scale: 1 / 3 });

const validateOptions = defineOptions({
	factory: 'createLeader',
	label: 'leader',
	types: 'LeaderOptions in redis/leader.d.ts'
}, {
	key: option.string,
	instanceId: option.string,
	// Sent to Redis as PX / PEXPIRE.
	leaseMs: wholeExpiry(),
	renewMs: timerCeiling(),
	onError: option.known,
	mapKey: option.known,
	breaker: option.collaborator,
	metrics: option.collaborator
});

/**
 * Create a cluster-wide leader-election primitive.
 *
 * @param {import('./index.js').RedisClient} client
 * @param {LeaderOptions} [options]
 * @returns {Leader}
 *
 * @example
 * ```js
 * import { createLeader } from 'svelte-adapter-uws-extensions/redis/leader';
 * import { configureCron } from 'svelte-realtime/server';
 *
 * const leader = createLeader(redis);
 * configureCron({ leader: leader.isLeader });
 *
 * // On clean shutdown, release the lease so a sibling takes over fast.
 * export async function shutdown() {
 *   await leader.stop();
 * }
 * ```
 */
export function createLeader(client, options = {}) {
	keepClientCommandDataOutOfErrors(client);
	options = validateOptions(options);
	if (!client || !client.redis) {
		throw new Error('leader: client (from createRedisClient) is required');
	}
	const key = options.key !== undefined ? options.key : DEFAULT_KEY;
	if (key.length === 0) {
		throw new Error('leader: key must be a non-empty string');
	}
	const instanceId = options.instanceId !== undefined
		? options.instanceId
		: randomBytes(8).toString('hex');
	if (instanceId.length === 0) {
		throw new Error('leader: instanceId must be a non-empty string');
	}
	const leaseMs = options.leaseMs ?? DEFAULT_LEASE_MS;
	if (!Number.isFinite(leaseMs) || leaseMs < 1) {
		throw new Error('leader: leaseMs must be a positive number (ms)');
	}
	const renewMs = options.renewMs ?? Math.max(1, Math.floor(leaseMs / 3));
	if (!Number.isFinite(renewMs) || renewMs < 1) {
		throw new Error('leader: renewMs must be a positive number (ms)');
	}
	if (renewMs >= leaseMs) {
		throw new Error('leader: renewMs must be < leaseMs (otherwise the lease can expire between renewals)');
	}
	// Without an explicit renewMs, a third of the lease paces the renewal timer.
	if (options.renewMs == null) leaseRenewCeiling('leader: leaseMs', leaseMs);
	if (options.onError !== undefined && typeof options.onError !== 'function') {
		throw new Error('leader: onError must be a function');
	}
	if (options.mapKey !== undefined && typeof options.mapKey !== 'function') {
		throw new Error('leader: mapKey must be a function');
	}

	const onError = options.onError;
	const mapKey = options.mapKey || (() => 'all');
	const breaker = options.breaker;
	const redis = client.redis;
	const fullKey = client.key(key);
	const keyClass = mapKey(key);

	const m = options.metrics;
	const mAcquired = m?.counter('leader_acquired_total', 'Leader acquisitions by key class', ['key_class']);
	const mLost = m?.counter('leader_lost_total', 'Leader losses by key class', ['key_class']);
	const mRenewals = m?.counter('leader_renewals_total', 'Successful renewals by key class', ['key_class']);
	const mRenewalFailures = m?.counter('leader_renewal_failures_total', 'Renewal calls that threw or returned 0 by key class', ['key_class']);

	let _isLeader = false;
	let leaseDeadline = 0;
	let stopped = false;
	let stopPromise = null;
	let timer = null;
	let inFlight = null;
	const isLeader = () => !stopped && _isLeader && monotonicNow() < leaseDeadline;
	const stopDashboard = registerClusterHealth('leader', () => ({ backend: 'redis', isLeader: isLeader() }));

	function reportError(err, operation) {
		mRenewalFailures?.inc({ key_class: keyClass });
		if (onError) {
			try { onError(withoutCommandData(err)); } catch { /* swallow listener errors */ }
		}
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.LEADER_TICK, { error: err, attributes: { operation, keyClass } });
	}

	async function tick() {
		if (stopped) return;
		if (_isLeader && monotonicNow() >= leaseDeadline) {
			_isLeader = false;
			leaseDeadline = 0;
			mLost?.inc({ key_class: keyClass });
		}
		// Captured before the await: a failure clears _isLeader, and the report
		// names the step that failed, not the state after it.
		const operation = _isLeader ? 'renew' : 'acquire';
		const sentAt = monotonicNow();
		try {
			if (_isLeader) {
				// Another store can open the shared breaker while this lease is
				// healthy. Keep renewing without settling another caller's probe.
				const r = await evalCached(redis, LEASE_RENEW_SCRIPT, 1, fullKey, instanceId, leaseMs);
				const deadline = sentAt + leaseMs;
				if (Number(r) === 1) {
					if (stopped) {
						// Clean stop raced with an in-flight renew that succeeded on Redis:
						// keep _isLeader true (with isLeader() false via !stopped) so stop()
						// releases the freshly extended lease without emitting leader_lost_total.
						leaseDeadline = 0;
					} else if (monotonicNow() < deadline) {
						leaseDeadline = deadline;
						mRenewals?.inc({ key_class: keyClass });
					} else {
						// Reply arrived after the monotonic lease deadline had elapsed.
						_isLeader = false;
						leaseDeadline = 0;
						mLost?.inc({ key_class: keyClass });
					}
				} else {
					// Lease vanished or was taken over by another worker.
					_isLeader = false;
					leaseDeadline = 0;
					if (!stopped) mLost?.inc({ key_class: keyClass });
				}
			} else {
				const r = await withBreaker(breaker, () => redis.set(fullKey, instanceId, 'NX', 'PX', leaseMs));
				const deadline = sentAt + leaseMs;
				if (r === 'OK') {
					if (stopped) {
						// Clean stop raced with an in-flight acquire that succeeded on Redis:
						// mark _isLeader so stop() runs LEASE_RELEASE_SCRIPT instead of
						// orphaning the lease for leaseMs. isLeader() stays false via !stopped.
						_isLeader = true;
						leaseDeadline = 0;
					} else if (monotonicNow() < deadline) {
						_isLeader = true;
						leaseDeadline = deadline;
						mAcquired?.inc({ key_class: keyClass });
					}
				}
			}
		} catch (err) {
			if (_isLeader) {
				_isLeader = false;
				leaseDeadline = 0;
				if (!stopped) mLost?.inc({ key_class: keyClass });
			}
			reportError(err, operation);
		}
	}

	function startTick() {
		if (stopped || inFlight !== null) return;
		const p = tick().catch(() => {}).finally(() => {
			if (inFlight === p) inFlight = null;
		});
		inFlight = p;
	}

	// Fire the first attempt immediately so leadership can be claimed
	// within one Redis round-trip of construction.
	startTick();

	timer = setIntervalTimer(startTick, renewMs);
	if (timer.unref) timer.unref();

	async function currentLeader() {
		try {
			const v = await withBreaker(breaker, () => redis.get(fullKey));
			return v;
		} catch (err) {
			if (onError) {
				try { onError(withoutCommandData(err)); } catch { /* swallow */ }
			}
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.LEADER_READ_CURRENT, { error: err, attributes: { keyClass } });
			return null;
		}
	}

	function stop() {
		if (stopPromise) return stopPromise;
		stopped = true;
		leaseDeadline = 0;
		stopDashboard();
		if (timer) {
			clearIntervalTimer(timer);
			timer = null;
		}
		stopPromise = (async () => {
			// Wait for any in-flight tick so we don't race with our own
			// renewal landing right as we try to release.
			try { await inFlight; } catch { /* swallow */ }

			if (_isLeader) {
				try {
					// A final compare-and-delete must still free an owned lease
					// during an outage. It reports no shared breaker verdict.
					await evalCached(redis, LEASE_RELEASE_SCRIPT, 1, fullKey, instanceId);
				} catch (err) {
					// Best-effort: a release failure leaves the key in place
					// until its TTL elapses. The compare-and-delete shape means
					// we never accidentally release someone else's lease.
					emitRegisteredFailure(EXTENSIONS_ERROR_IDS.LEADER_RELEASE, { error: err, attributes: { keyClass } });
				}
				_isLeader = false;
				leaseDeadline = 0;
			}
		})();
		return stopPromise;
	}

	return {
		isLeader,
		currentLeader,
		stop,
		instanceId,
		key: fullKey
	};
}
