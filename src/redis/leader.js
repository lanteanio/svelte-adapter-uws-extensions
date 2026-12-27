/**
 * Cluster-wide leader election via Redis lease.
 *
 * At most one worker across the cluster holds the lease for as long as Redis
 * keeps the lease key (persistence on, no eviction of it); the
 * synchronous `isLeader()` getter is microsecond-cost and cached. Use
 * for cluster-wide singletons (cron schedulers, periodic cleanup,
 * health probes that should run from one place) where firing N times
 * across N workers would be wrong.
 *
 * Backing primitive: an owner-aware script to acquire, Lua-atomic
 * compare-and-pexpire to renew, Lua-atomic compare-and-mark to release. The
 * compare-on-mutate guard means a stale renewal from a worker that already
 * lost leadership cannot extend somebody else's lease, and a release call
 * from one worker cannot touch somebody else's lease.
 *
 * Lost keys: `isLeader()` answers from a cached deadline, so a leader whose
 * key vanished keeps leading until its next renewal. A follower remembers the
 * TTL it last saw on the holder's key. If it then takes a missing key that
 * should still be there, it keeps the lease but waits `leaseMs` before it
 * leads. `stop()` leaves a release marker behind, which a follower takes over
 * without that wait.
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
 * Overlap caveats: a worker that starts after the key was lost never saw the
 * previous holder and leads at once, and a long stop-the-world pause between
 * the `isLeader()` check and the work can overlap a successor. Recommend job
 * idempotency at the consumer; this primitive does not provide fencing
 * tokens (consumer sinks for cron-style work rarely have the
 * machinery to consume them anyway).
 *
 * @module svelte-adapter-uws-extensions/redis/leader
 */

import { observeBreaker, sendRegardless } from '../shared/breaker-admission.js';
import { registerClusterHealth } from '../shared/cluster-dashboard.js';
import { randomBytes, monotonicNow, setIntervalTimer, clearIntervalTimer, setTimer, clearTimer } from '../shared/runtime.js';
import { evalCached } from '../shared/eval-cached.js';
import { beforeQuit } from '../shared/redis-lifecycle.js';
import { LEASE_RENEW_SCRIPT } from '../shared/lease-scripts.js';
import { emitRegisteredFailure } from '../shared/diagnostic.js';
import { keepClientCommandDataOutOfErrors, reportCommandError } from '../shared/command-errors.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { defineOptions, option, timerCeiling, wholeExpiry } from '../shared/options.js';
import { synchronous } from '../shared/callbacks.js';
import { DEADLINE_EXCEEDED, raceDeadline } from './_relay-queue.js';

const DEFAULT_KEY = 'leader';
const DEFAULT_LEASE_MS = 30_000;
// Random bytes and a sequence, appended to a supplied instanceId in the lease
// value. The sequence keeps electors apart under a repeated random source.
const OWNER_TOKEN = /:[0-9a-f]{32}-[1-9][0-9]*$/;
let ownerSequence = 0;

// Claims a missing or released key, or extends our own. Returns { outcome, ttl }:
// 0 = held by another worker, with its remaining TTL
// 1 = the key was missing, or already ours from an unanswered attempt
// 2 = taken over from a worker that stopped
// 3 = that worker also recorded the jobs it started
const ACQUIRE_SCRIPT = `
-- LEADER_ACQUIRE
local v = redis.call('GET', KEYS[1])
if v and v ~= '' and v ~= 'cron' and v ~= ARGV[1] then
  return {0, redis.call('PTTL', KEYS[1])}
end
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
return {v == 'cron' and 3 or v == '' and 2 or 1, 0}
`;

// Neither release marker can be an owner token. A single write ties the
// status of the jobs to this release, even across several rapid restarts.
const RELEASE_SCRIPT = `
-- LEADER_RELEASE
if redis.call('GET', KEYS[1]) == ARGV[1] then
  redis.call('SET', KEYS[1], ARGV[3], 'PX', ARGV[2])
  return 1
end
return 0
`;

// svelte-realtime looks for this on the function it gets as `leader`:
// - claim(job, slotAt, late) resolves with whether to run the job that is due
//   for the minute or second beginning at slotAt, an epoch in milliseconds.
//   late is for a job that came due while this worker did not lead.
// - onLead is called when this worker begins to lead, but not when it first waits
//   for a crashed leader. A missed job is not made up for then.
const CRON_SLOTS = Symbol.for('svelte-realtime.cron-slots.v1');
// Covers the minute of a job on servers whose clocks are a minute apart.
const CLAIM_MS = 120_000;
// A job starts without an answer after this long. It is less than a second, so
// a job that runs every second does not skip any while Redis is away.
const CLAIM_WAIT_MS = 500;

// Stores the slot a job starts for, with its owner. Answers 0 when the job was
// started for this slot or a later one, and 1 again to its own repeated claim.
const CLAIM_SCRIPT = `
-- LEADER_CLAIM
local mine = ARGV[1] .. ' ' .. ARGV[2]
local last = redis.call('GET', KEYS[1])
if last and last ~= mine and tonumber(string.match(last, '^%d+')) >= tonumber(ARGV[1]) then
  return 0
end
redis.call('SET', KEYS[1], mine, 'PX', ARGV[3])
return 1
`;

/**
 * @typedef {Object} LeaderOptions
 * @property {string} [key='leader'] - Redis key for the lease (prefixed by the client's keyPrefix).
 * @property {string} [instanceId] - This worker's identity. Default: `randomBytes(8).toString('hex')`. Override only if you want a stable identity for diagnostics; correctness does not depend on it.
 * @property {number} [leaseMs=30000] - TTL on the lease in milliseconds. After a crash no worker leads for up to `leaseMs + renewMs`.
 * @property {number} [renewMs] - Renewal interval in milliseconds. Must be `< leaseMs`. Default: `leaseMs / 3`. Non-leaders attempt a fresh acquire at least this often.
 * @property {(err: Error) => void} [onError] - Called on every Redis failure (renewal, fresh acquire, release). Use for structured logging. Errors never escape the renewal interval regardless.
 * @property {(key: string) => string} [mapKey] - Map the lease key to a bounded label value for cardinality control on the four leader counters. Default: the identifier-free class "all".
 * @property {import('../shared/breaker.js').BreakerObserver} [breaker]
 * @property {import('../prometheus/index.js').MetricsRegistry} [metrics]
 */

/**
 * @typedef {Object} Leader
 * @property {() => boolean} isLeader - Synchronous cached check. Microsecond-cost. Call at the top of every cron tick / scheduled job.
 * @property {() => Promise<string | null>} currentLeader - Single-GET diagnostic read of the current owner's instanceId. Returns null if unowned or on Redis failure.
 * @property {() => Promise<void>} stop - Stop the renewal interval and best-effort release the lease so a sibling can take over within `renewMs`. The `quit()` of the client calls it as well. Idempotent. Never throws.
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
 * // redis.quit(), which runs on `sveltekit:shutdown`, releases the lease.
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

	const mapKey = synchronous(options.mapKey) || (() => 'all');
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
	// has not yet observed a confirmed non-error miss. Ensures stop() still
	// releases even after _isLeader flipped false on a transient error or late
	// reply.
	let mayHoldLease = false;
	let leaseDeadline = 0;
	// The last look at another worker's lease: its TTL then, and when that ends.
	// Without one, seenUntil is 0. A lease in its last millisecond has TTL 0.
	let seenTtl = 0;
	let seenUntil = 0;
	// A Redis clock that runs faster than the holder's ends the lease before the
	// holder's own deadline. Its successor leaves that much time.
	const driftMs = Math.min(renewMs, Math.ceil(leaseMs * 0.06));
	// A holder that renews on time never shows less than leaseMs - renewMs. One
	// this far behind has stopped, unless its renewal lands in what is left.
	const overdueTtl = Math.min(driftMs, (leaseMs - renewMs) / 2);
	// The end of this worker's own last lease, 0 before the first.
	let ledUntil = 0;
	// This worker does not lead before then, even while it holds the lease.
	let leadFrom = 0;
	// Delay to the next look when renewMs would be too late for one.
	let nextLook = renewMs;
	let lookTimer = null;
	// Until this deadline an unanswered renewal may have left our key
	// live. Check ownership before attempting a fresh claim.
	let reclaimUntil = 0;
	let stopped = false;
	let stopPromise = null;
	let timer = null;
	let inFlight = null;
	const isLeader = () => {
		if (stopped || !_isLeader) return false;
		const now = monotonicNow();
		return now < leaseDeadline && now >= leadFrom;
	};
	// The scheduler installs its callback from outside the bundle. Keep the
	// binding mutable even when the bundler sees no assignment to onLead.
	let onLead = null;
	Object.defineProperty(isLeader, CRON_SLOTS, { value: {
		claim,
		get onLead() { return onLead; },
		set onLead(callback) { onLead = callback; }
	} });
	let canCatchUp = false;
	// Until then a successor cannot tell every job that ran from one that did not.
	let unclaimedUntil = 0;
	let claimFailing = false;
	const stopDashboard = registerClusterHealth('leader', () => ({ backend: 'redis', isLeader: isLeader() }));

	function reportError(err, operation) {
		mRenewalFailures?.inc({ key_class: keyClass });
		reportCommandError(options, err);
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.LEADER_TICK, { error: err, attributes: { operation, keyClass } });
	}

	function dropLeadership(mayStillHold = false) {
		if (_isLeader) {
			_isLeader = false;
			if (!stopped) mLost?.inc({ key_class: keyClass });
		}
		if (mayStillHold && !stopped) reclaimUntil = Math.max(reclaimUntil, monotonicNow() + leaseMs);
	}

	async function answered(sent) {
		let reply = await raceDeadline(sent, CLAIM_WAIT_MS);
		// It may have arrived while the application kept the event loop busy.
		if (reply === DEADLINE_EXCEEDED) reply = await raceDeadline(sent, 1);
		if (reply === DEADLINE_EXCEEDED) throw new Error('leader: Redis did not answer the claim of a cron job within ' + CLAIM_WAIT_MS + ' ms');
		return reply;
	}

	async function claim(job, slotAt, late) {
		try {
			// Only a leader that stopped cleanly has claimed all it ran. One that
			// crashed, or an older version, may have run the job without a trace.
			if (late && !canCatchUp) return false;
			const reply = await answered(sendRegardless(breaker, () =>
				evalCached(redis, CLAIM_SCRIPT, 1, client.key(key + ':cron:' + job), slotAt, owner, CLAIM_MS)));
			claimFailing = false;
			return Number(reply) === 1;
		} catch (err) {
			reportCommandError(options, err);
			if (!claimFailing) emitRegisteredFailure(EXTENSIONS_ERROR_IDS.LEADER_CLAIM, { error: err, attributes: { keyClass, late } });
			claimFailing = true;
			if (late) return false;
			unclaimedUntil = monotonicNow() + 60_000;
			return true;
		}
	}

	// The compare-and-extend script. Another store can open the shared breaker
	// while this lease is healthy, so it takes no admission and settles nobody
	// else's probe.
	async function extendOwnLease() {
		return Number(await evalCached(redis, LEASE_RENEW_SCRIPT, 1, fullKey, owner, leaseMs)) === 1;
	}

	// The owner is unique, so an attempt whose reply was lost, or one the
	// client sent again, finds its own value instead of locking itself out.
	async function acquireLease(reclaiming, sentAt) {
		const acquire = () => {
			mayHoldLease = true;
			return evalCached(redis, ACQUIRE_SCRIPT, 1, fullKey, owner, leaseMs);
		};
		const reply = reclaiming ? await acquire() : await sendRegardless(breaker, acquire);
		const outcome = Number(reply[0]);
		canCatchUp = outcome === 3;
		if (outcome === 0) {
			const ttl = Number(reply[1]);
			seenTtl = ttl < 0 ? leaseMs : ttl;
			seenUntil = sentAt + seenTtl;
			// Look again while the key must still be there, so that the last look
			// before a crashed holder's lease ends shows an overdue renewal.
			nextLook = Math.min(renewMs, Math.max(1, seenTtl / 2));
			return false;
		}
		const now = monotonicNow();
		// Another worker may lead still when this one has seen its lease, or when
		// our own lease ended and nobody told us what came after it.
		if (outcome === 1 && (seenUntil > 0 || (ledUntil > 0 && now >= ledUntil))) {
			// After a look that came too early or too late, or none, the holder may
			// have renewed since, or a successor may have led and lost the key.
			const lost = now < seenUntil || now >= seenUntil + driftMs || seenTtl > overdueTtl;
			leadFrom = lost ? now + leaseMs : seenUntil + driftMs;
		}
		seenTtl = seenUntil = 0;
		return true;
	}

	async function tick() {
		if (stopped) return;
		nextLook = renewMs;
		let sentAt = monotonicNow();
		// The last confirmed lease outlives a failed renewal. Until it ends the
		// key can only be ours.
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
					dropLeadership();
					if (stopped) return;
					// Claim a vanished key now, or see how long the new holder has it.
					step = 'acquire';
					sentAt = monotonicNow();
				}
			}
			if (!held) {
				held = await acquireLease(ownLease || reclaiming, sentAt);
				if (!held) {
					// Confirmed non-error miss: another worker holds the key.
					mayHoldLease = false;
					reclaimUntil = 0;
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
				leaseDeadline = ledUntil = deadline;
				reclaimUntil = 0;
				if (_isLeader) mRenewals?.inc({ key_class: keyClass });
				else {
					_isLeader = true;
					mAcquired?.inc({ key_class: keyClass });
					if (isLeader()) onLead?.();
				}
			}
		} catch (err) {
			// Only an unanswered renewal of a confirmed lease may have extended
			// our key on Redis; repeated failures must not extend reclaimUntil.
			leaseDeadline = 0;
			// After an unanswered claim our value in the key no longer proves
			// that nobody else led in between.
			if (step === 'acquire') reclaimUntil = 0;
			dropLeadership(ownLease && step === 'renew');
			reportError(err, step);
		}
	}

	function startTick() {
		if (stopped || inFlight !== null) return;
		clearTimer(lookTimer);
		const p = tick().catch(() => {}).finally(() => {
			if (inFlight === p) inFlight = null;
			if (stopped || nextLook >= renewMs) return;
			lookTimer = setTimer(startTick, nextLook);
			if (lookTimer.unref) lookTimer.unref();
		});
		inFlight = p;
	}

	// Fire the first attempt immediately so leadership can be claimed
	// within one Redis round-trip of construction.
	startTick();

	timer = setIntervalTimer(startTick, renewMs);
	if (timer.unref) timer.unref();
	const forget = beforeQuit(redis, stop);

	async function currentLeader() {
		try {
			const v = await sendRegardless(breaker, () => redis.get(fullKey));
			return v && v !== 'cron' ? v.replace(OWNER_TOKEN, '') : null;
		} catch (err) {
			reportCommandError(options, err);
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
		clearTimer(lookTimer);
		if (timer) {
			clearIntervalTimer(timer);
			timer = null;
		}
		stopPromise = (async () => {
			// Wait for any in-flight tick so we don't race with our own
			// renewal landing right as we try to release.
			try { await inFlight; } catch { /* swallow */ }

			// While an earlier holder may still lead, our key has to run out: a
			// released one would let any worker lead at once.
			const now = monotonicNow();
			const waiting = now < leadFrom || seenUntil > 0 || (ledUntil > 0 && now >= ledUntil);
			if ((_isLeader || mayHoldLease) && !waiting) {
				const marker = onLead && now >= unclaimedUntil ? 'cron' : '';
				try {
					// A final release must still free an owned lease during an
					// outage. It reports no shared breaker verdict.
					await evalCached(redis, RELEASE_SCRIPT, 1, fullKey, owner, leaseMs, marker);
				} catch (err) {
					// Best-effort: a release failure leaves the key in place
					// until its TTL elapses. The compare guard means we never
					// accidentally release someone else's lease.
					emitRegisteredFailure(EXTENSIONS_ERROR_IDS.LEADER_RELEASE, { error: err, attributes: { keyClass } });
				}
				_isLeader = false;
				mayHoldLease = false;
				leaseDeadline = 0;
			}
			forget();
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
