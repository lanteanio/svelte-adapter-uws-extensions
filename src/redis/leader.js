/**
 * Cluster-wide leader election via Redis lease.
 *
 * One worker across the cluster holds the lease at any moment; the
 * synchronous `isLeader()` getter is microsecond-cost and cached. Use
 * for cluster-wide singletons (cron schedulers, periodic cleanup,
 * health probes that should run from one place) where firing N times
 * across N workers would be wrong.
 *
 * Backing primitive: SET NX or an owner-aware script to acquire,
 * Lua-atomic compare-and-pexpire to renew, Lua-atomic compare-and-delete
 * to release. The compare-on-mutate guard means a stale renewal from a
 * worker that already lost leadership cannot extend somebody else's
 * lease, and a release call from one worker cannot delete somebody
 * else's lease.
 *
 * Failure model: fail-closed. A renewal that throws (Redis disconnect
 * or network partition) drops `_isLeader` to false and surfaces
 * via `onError`; the renewal interval keeps ticking. The next tick extends
 * the lease again if it is still this worker's, so one lost renewal costs at
 * most one renewal interval. Errors never escape the interval - a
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

import { observeBreaker, sendRegardless } from '../shared/breaker-admission.js';
import { registerClusterHealth } from '../shared/cluster-dashboard.js';
import { randomBytes, monotonicNow, setIntervalTimer, clearIntervalTimer } from '../shared/runtime.js';
import { evalCached } from '../shared/eval-cached.js';
import { LEASE_ACQUIRE_SCRIPT, LEASE_RENEW_SCRIPT, LEASE_RELEASE_SCRIPT } from '../shared/lease-scripts.js';
import { emitRegisteredFailure } from '../shared/diagnostic.js';
import { keepClientCommandDataOutOfErrors, withoutCommandData } from '../shared/command-errors.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { defineOptions, option, timerCeiling, wholeExpiry } from '../shared/options.js';

const DEFAULT_KEY = 'leader';
const DEFAULT_LEASE_MS = 30_000;
// Random bytes and a sequence, appended to a supplied instanceId in the lease
// value. The sequence keeps electors apart under a repeated random source.
const OWNER_TOKEN = /:[0-9a-f]{32}-[1-9][0-9]*$/;
let ownerSequence = 0;

/**
 * @typedef {Object} LeaderOptions
 * @property {string} [key='leader'] - Redis key for the lease (prefixed by the client's keyPrefix).
 * @property {string} [instanceId] - This worker's identity. Default: `randomBytes(8).toString('hex')`. Override only if you want a stable identity for diagnostics; correctness does not depend on it.
 * @property {number} [leaseMs=30000] - TTL on the lease in milliseconds. Worst-case window between leader death and successor takeover.
 * @property {number} [renewMs] - Renewal interval in milliseconds. Must be `< leaseMs`. Default: `leaseMs / 3`. Also the interval at which non-leaders attempt fresh acquire.
 * @property {(err: Error) => void} [onError] - Called on every Redis failure (renewal, fresh acquire, release). Use for structured logging. Errors never escape the renewal interval regardless.
 * @property {(key: string) => string} [mapKey] - Map the lease key to a bounded label value for cardinality control on the four leader counters. Default: the identifier-free class "all".
 * @property {import('../shared/breaker.js').BreakerObserver} [breaker]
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
		: Buffer.from(randomBytes(8)).toString('hex');
	if (instanceId.length === 0) {
		throw new Error('leader: instanceId must be a non-empty string');
	}
	// A diagnostic id can be shared by every worker on a host. Only this
	// elector may reclaim an unanswered acquire, renew or release its key.
	const owner = options.instanceId === undefined
		? instanceId
		: instanceId + ':' + Buffer.from(randomBytes(16)).toString('hex') + '-' + ++ownerSequence;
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
	const breaker = observeBreaker(options.breaker);
	const redis = client.redis;
	const fullKey = client.key(key);
	const keyClass = mapKey(key);

	const m = options.metrics;
	const mAcquired = m?.counter('leader_acquired_total', 'Leader acquisitions by key class', ['key_class']);
	const mLost = m?.counter('leader_lost_total', 'Leader losses by key class', ['key_class']);
	const mRenewals = m?.counter('leader_renewals_total', 'Successful renewals by key class', ['key_class']);
	const mRenewalFailures = m?.counter('leader_renewal_failures_total', 'Renewal calls that threw or returned 0 by key class', ['key_class']);

	let _isLeader = false;
	// True once this worker has attempted to write or extend the lease key and
	// has not yet observed a confirmed non-error miss. Drives owner-aware
	// re-acquire (preventing self-lockout against our own unexpired key) and
	// ensures stop() still runs compare-and-delete even after _isLeader flipped
	// false on a transient error or late reply.
	let mayHoldLease = false;
	let leaseDeadline = 0;
	// Until this deadline an unanswered renewal may have left our key
	// live. Check ownership before attempting a fresh claim.
	let reclaimUntil = 0;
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

	function dropLeadership(mayStillHold = false) {
		if (_isLeader) {
			_isLeader = false;
			if (!stopped) mLost?.inc({ key_class: keyClass });
		}
		if (mayStillHold && !stopped) reclaimUntil = Math.max(reclaimUntil, monotonicNow() + leaseMs);
	}

	// The compare-and-extend script. Another store can open the shared breaker
	// while this lease is healthy, so it takes no admission and settles nobody
	// else's probe.
	async function extendOwnLease() {
		return Number(await evalCached(redis, LEASE_RENEW_SCRIPT, 1, fullKey, owner, leaseMs)) === 1;
	}

	async function acquireLease(reclaiming) {
		// A client can replay the very first command after a lost reply.
		// Compare the unique owner, never the diagnostic label.
		const ownerAware = mayHoldLease || options.instanceId !== undefined;
		const acquire = () => {
			mayHoldLease = true;
			return ownerAware
				? evalCached(redis, LEASE_ACQUIRE_SCRIPT, 1, fullKey, owner, leaseMs)
				: redis.set(fullKey, owner, 'NX', 'PX', leaseMs);
		};
		const reply = reclaiming ? await acquire() : await sendRegardless(breaker, acquire);
		return ownerAware ? Number(reply) === 1 : reply === 'OK';
	}

	async function tick() {
		if (stopped) return;
		let sentAt = monotonicNow();
		// The last confirmed lease outlives a failed renewal. Until it ends the
		// key can only be ours, and SET NX would lose against our own key.
		const ownLease = sentAt < leaseDeadline;
		if (!ownLease) dropLeadership();
		const reclaiming = sentAt < reclaimUntil;
		let step = ownLease || reclaiming ? 'renew' : 'acquire';
		try {
			let held = false;
			if (ownLease || reclaiming) {
				held = await extendOwnLease();
				if (!held) {
					// Lease vanished or was taken over by another worker.
					leaseDeadline = 0;
					mayHoldLease = false;
					if (_isLeader || stopped) {
						reclaimUntil = 0;
						dropLeadership();
						return;
					}
					// An earlier renewal failed or arrived late: claim a vanished key now.
					step = 'acquire';
					sentAt = monotonicNow();
				}
			}
			if (!held) {
				held = await acquireLease(reclaiming);
				if (!held) {
					// Confirmed non-error miss: another worker holds the key.
					mayHoldLease = false;
					if (reclaiming) reclaimUntil = 0;
					return;
				}
			}
			const deadline = sentAt + leaseMs;
			if (stopped) {
				// Clean stop raced with an in-flight renew or acquire that succeeded
				// on Redis: keep _isLeader true (with isLeader() false via !stopped)
				// so stop() releases the lease instead of orphaning it for leaseMs.
				_isLeader = true;
				leaseDeadline = 0;
				reclaimUntil = 0;
			} else if (monotonicNow() >= deadline) {
				// Reply arrived after the monotonic lease deadline had elapsed.
				// Redis just extended or created our key, so the next tick may
				// extend it without waiting for the breaker.
				leaseDeadline = 0;
				dropLeadership(true);
			} else {
				leaseDeadline = deadline;
				reclaimUntil = 0;
				if (_isLeader) mRenewals?.inc({ key_class: keyClass });
				else {
					_isLeader = true;
					mAcquired?.inc({ key_class: keyClass });
				}
			}
		} catch (err) {
			// Only an unanswered renewal of a confirmed lease may have extended
			// our key on Redis; repeated failures must not extend reclaimUntil.
			leaseDeadline = 0;
			dropLeadership(ownLease && step === 'renew');
			reportError(err, step);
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
			const v = await sendRegardless(breaker, () => redis.get(fullKey));
			return v && v.replace(OWNER_TOKEN, '');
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
		reclaimUntil = 0;
		stopDashboard();
		if (timer) {
			clearIntervalTimer(timer);
			timer = null;
		}
		stopPromise = (async () => {
			// Wait for any in-flight tick so we don't race with our own
			// renewal landing right as we try to release.
			try { await inFlight; } catch { /* swallow */ }

			if (_isLeader || mayHoldLease) {
				try {
					// A final compare-and-delete must still free an owned lease
					// during an outage. It reports no shared breaker verdict.
					await evalCached(redis, LEASE_RELEASE_SCRIPT, 1, fullKey, owner);
				} catch (err) {
					// Best-effort: a release failure leaves the key in place
					// until its TTL elapses. The compare-and-delete shape means
					// we never accidentally release someone else's lease.
					emitRegisteredFailure(EXTENSIONS_ERROR_IDS.LEADER_RELEASE, { error: err, attributes: { keyClass } });
				}
				_isLeader = false;
				mayHoldLease = false;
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
