/**
 * Per-IP fixed-window upgrade limit for svelte-adapter-uws.
 *
 * The adapter already ships an in-process per-IP sliding-window limiter on the
 * WebSocket upgrade path (the correct zero-config default, which stays). This
 * module adds what an in-process limiter cannot: CLUSTER-WIDE per-IP accounting
 * (an attacker spread across N workers is one IP, not N independent buckets) and
 * POSTURE-driven budgets (the same IP gets a tighter bucket when the server is
 * under pressure). It is wired inside the app's `upgrade` hook and returns a
 * boolean the adapter already maps to a clean rejection.
 *
 * The budget for a request is selected by a posture string the caller passes in
 * (`'normal'` / `'elevated'` / `'siege'`, or any custom posture name that maps to
 * a configured override). The posture is a plain argument, so this module is
 * independent of any adapter `platform.protection` surface - the caller forwards
 * whatever live posture it has.
 *
 * The Redis variant is a thin caller of the same atomic fixed-window script the
 * application rate limiter ships (the shared `CONSUME_SCRIPT`), so there is no
 * new Lua and no new race surface. A Redis outage fails OPEN (admits)
 * through the shared circuit breaker, so a backend blip never locks out every
 * client. The local variant is a pure in-process bucket with a hard size cap and
 * LRU eviction of entries with tokens left. Bans and spent windows stay protected.
 *
 * @module svelte-adapter-uws-extensions/redis/upgrade-bucket
 */

import { keepClientCommandDataOutOfErrors } from '../shared/command-errors.js';
import { CONSUME_SCRIPT } from './token-bucket-script.js';
import { evalCached } from '../shared/eval-cached.js';
import { escapeScanLiteral, scanAndUnlink } from '../shared/redis-scan.js';
import { withBreaker } from '../shared/breaker.js';
import { monotonicNow } from '../shared/runtime.js';
import { createEmergencyScaleReader } from './emergency-scale.js';
import { defineOptions, option } from '../shared/options.js';
import { clientBucketKey } from '../shared/client-ip.js';

/** Refill interval for a per-minute budget, in milliseconds. */
const MINUTE_MS = 60000;

/** Default ceiling on the local fallback's IP map before LRU eviction kicks in. */
const DEFAULT_MAX_LOCAL_ENTRIES = 100000;

/**
 * @typedef {Object} UpgradeBudget
 * @property {number} perMinute - Upgrades permitted per IP per minute in this posture.
 * @property {number} [blockDuration] - Auto-ban duration in ms once the budget is spent. 0 = no ban.
 */

/**
 * @typedef {Object} UpgradeBucketOptions
 * @property {number} perMinute - Default budget when posture is 'normal'. Must be a positive integer.
 * @property {number} [blockDuration=0] - Default auto-ban duration in ms once a budget is spent. 0 = no ban.
 * @property {UpgradeBudget} [elevated] - Budget override for the 'elevated' posture. Inherits 'normal' when omitted.
 * @property {UpgradeBudget} [siege] - Budget override for the 'siege' posture. Inherits 'elevated' when omitted.
 * @property {import('../shared/breaker.js').CircuitBreaker} [breaker] - Fail-open circuit breaker for the Redis call.
 * @property {import('../prometheus/index.js').MetricsRegistry} [metrics] - Prometheus metrics registry.
 */

/**
 * @typedef {Object} UpgradeBucket
 * @property {(ip: string, posture?: string) => Promise<boolean>} admit - True to admit, false to reject.
 * @property {(ip: string) => Promise<void>} reset - Clear the bucket for one IP.
 * @property {() => Promise<void>} clear - Reset all per-IP state.
 */

/**
 * Validate the base budget plus its per-posture overrides, returning a resolver
 * that maps a posture string to the effective `{ perMinute, blockDuration }`.
 *
 * Posture inheritance walks from looser to tighter: an omitted `elevated`
 * inherits `normal`; an omitted `siege` inherits the resolved `elevated`. An
 * unknown posture string resolves to the `normal` budget, so a caller forwarding
 * an unexpected posture degrades to the loosest gate rather than throwing on the
 * upgrade hot path.
 *
 * @param {UpgradeBucketOptions} options
 * @param {string} label - Module name used in thrown-error prefixes.
 */
function buildBudgets(options, label) {
	if (!options || typeof options !== 'object') {
		throw new Error(label + ': options object is required');
	}

	const baseBlock = options.blockDuration ?? 0;

	function validateBudget(b, where) {
		if (!Number.isInteger(b.perMinute) || b.perMinute <= 0) {
			throw new Error(label + ': ' + where + ' perMinute must be a positive integer');
		}
		const block = b.blockDuration ?? baseBlock;
		if (typeof block !== 'number' || !Number.isFinite(block) || block < 0) {
			throw new Error(label + ': ' + where + ' blockDuration must be a non-negative number');
		}
		return { perMinute: b.perMinute, blockDuration: block };
	}

	if (typeof baseBlock !== 'number' || !Number.isFinite(baseBlock) || baseBlock < 0) {
		throw new Error(label + ': blockDuration must be a non-negative number');
	}

	const normal = validateBudget({ perMinute: options.perMinute, blockDuration: baseBlock }, 'normal');

	let elevated = normal;
	if (options.elevated !== undefined) {
		if (!options.elevated || typeof options.elevated !== 'object') {
			throw new Error(label + ': elevated must be a budget object');
		}
		elevated = validateBudget(options.elevated, 'elevated');
	}

	let siege = elevated;
	if (options.siege !== undefined) {
		if (!options.siege || typeof options.siege !== 'object') {
			throw new Error(label + ': siege must be a budget object');
		}
		siege = validateBudget(options.siege, 'siege');
	}

	return function resolve(posture) {
		if (posture === 'siege') return siege;
		if (posture === 'elevated') return elevated;
		return normal;
	};
}

const validateOptions = defineOptions({
	factory: 'createUpgradeBucket',
	label: 'redis upgrade-bucket',
	types: 'UpgradeBucketOptions in redis/upgrade-bucket.d.ts'
}, {
	perMinute: option.known,
	blockDuration: option.known,
	elevated: option.known,
	siege: option.known,
	emergency: option.known,
	breaker: option.collaborator,
	metrics: option.collaborator
});

/**
 * Create a Redis-backed per-IP upgrade-admission bucket.
 *
 * @param {import('./index.js').RedisClient} client
 * @param {UpgradeBucketOptions} options
 * @returns {UpgradeBucket}
 *
 * @example
 * ```js
 * import { createUpgradeBucket } from 'svelte-adapter-uws-extensions/redis/upgrade-bucket';
 *
 * const bucket = createUpgradeBucket(redis, {
 *   perMinute: 60,
 *   elevated: { perMinute: 20 },
 *   siege: { perMinute: 5 }
 * });
 *
 * let platform;
 *
 * export function init(ctx) {
 *   platform = ctx.platform;
 * }
 *
 * export async function upgrade({ remoteAddress }) {
 *   if (!(await bucket.admit(remoteAddress, platform?.protection))) return false;
 *   // ... normal auth / session work ...
 *   return {};
 * }
 * ```
 */
export function createUpgradeBucket(client, options) {
	keepClientCommandDataOutOfErrors(client);
	options = validateOptions(options);
	const resolve = buildBudgets(options, 'redis upgrade-bucket');

	const redis = client.redis;

	// The fleet-wide emergency factor also scales upgrade admission: an
	// incident clamp that tightens every application limiter but leaves the
	// front door wide open would be half a defense. Same cached reader, same
	// effective-budget math, neutral when the key is absent.
	const emergencyScale = createEmergencyScaleReader(client, options.emergency);

	// Version prefix isolates Lua-script key spaces across deploys, matching the
	// application rate limiter so a rolling change never reads a stale layout.
	const SCRIPT_VERSION = 'v1';

	const b = options.breaker;
	const m = options.metrics;
	const mAdmitted = m?.counter('upgrade_bucket_admitted_total', 'Upgrades admitted by the per-IP bucket');
	const mRejected = m?.counter('upgrade_bucket_rejected_total', 'Upgrades rejected by the per-IP bucket');
	const mFailOpen = m?.counter('upgrade_bucket_fail_open_total', 'Upgrades admitted because the Redis bucket was unavailable');

	function bucketKey(ip) {
		return client.key(SCRIPT_VERSION + ':upgrade-bucket:' + ip);
	}

	return {
		async admit(ip, posture) {
			const key = clientBucketKey(String(ip == null ? 'unknown' : ip));
			const budget = resolve(posture);

			let result;
			try {
				result = await withBreaker(b, () =>
					evalCached(redis,
						CONSUME_SCRIPT,
						1,
						bucketKey(key),
						budget.perMinute,
						MINUTE_MS,
						1,
						budget.blockDuration,
						emergencyScale.current()
					)
				);
			} catch {
				// Fail open: a Redis outage (or an open breaker) must never lock out
				// every client. Admit and let the adapter's in-process per-IP limiter
				// remain the floor.
				mFailOpen?.inc();
				return true;
			}

			const allowed = result[0] === 1;
			if (allowed) {
				mAdmitted?.inc();
			} else {
				mRejected?.inc();
			}
			return allowed;
		},

		async reset(ip) {
			const key = clientBucketKey(String(ip == null ? 'unknown' : ip));
			try {
				await withBreaker(b, () => redis.del(bucketKey(key)));
			} catch {
				// Best-effort administrative reset; a backend blip must not throw at
				// the caller. The bucket self-expires via the script's TTL regardless.
			}
		},

		async clear() {
			const pattern = escapeScanLiteral(bucketKey('')) + '*';
			await withBreaker(b, () => scanAndUnlink(redis, pattern));
		}
	};
}

const validateLocalOptions = defineOptions({
	factory: 'createLocalUpgradeBucket',
	label: 'local upgrade-bucket',
	types: 'LocalUpgradeBucketOptions in redis/upgrade-bucket.d.ts'
}, {
	perMinute: option.known,
	blockDuration: option.known,
	elevated: option.known,
	siege: option.known,
	maxEntries: option.known,
	// Declared through the shared options type; the local bucket has no
	// Redis to scale or guard, so these are accepted and unused.
	emergency: option.known,
	breaker: option.known,
	metrics: option.collaborator
});

/**
 * Create a local (no-Redis) per-IP upgrade-admission bucket.
 *
 * An in-process fixed-window counter with the same posture-keyed budgets, backed by a
 * `Map<ip, entry>` with a hard size cap (default 100000). LRU eviction applies only
 * to entries with tokens left. If all slots are spent or banned, new IPs are
 * refused until a window or ban expires. With a budget of one, a burst of
 * distinct IPs can fill every slot for up to 60 seconds.
 * For deployments without Redis, or as the in-process floor beneath the Redis
 * bucket.
 *
 * @param {UpgradeBucketOptions & { maxEntries?: number }} options
 * @returns {UpgradeBucket}
 */
export function createLocalUpgradeBucket(options) {
	options = validateLocalOptions(options);
	const resolve = buildBudgets(options, 'local upgrade-bucket');

	const maxEntries = options.maxEntries ?? DEFAULT_MAX_LOCAL_ENTRIES;
	if (!Number.isInteger(maxEntries) || maxEntries <= 0) {
		throw new Error('local upgrade-bucket: maxEntries must be a positive integer');
	}

	const m = options.metrics;
	const mAdmitted = m?.counter('upgrade_bucket_admitted_total', 'Upgrades admitted by the per-IP bucket');
	const mRejected = m?.counter('upgrade_bucket_rejected_total', 'Upgrades rejected by the per-IP bucket');
	const mCapacity = m?.counter('upgrade_bucket_capacity_rejected_total', 'Upgrades rejected because the local bucket had no eligible slot');
	const mEvicted = m?.counter('upgrade_bucket_evicted_total', 'IP entries evicted from the local bucket by the size cap');

	const entries = new Map();
	// Every entry is in one of two linked lists. Only those with tokens left
	// take part in ordinary LRU eviction; spent and banned ones are protected.
	// Each sentinel's next link points to the entry that moved least recently.
	// Not Maps: taking the first key of a Map walks over every deleted one.
	const available = {};
	const spent = {};
	available.next = available.prev = available;
	spent.next = spent.prev = spent;

	function unlink(e) {
		e.prev.next = e.next;
		e.next.prev = e.prev;
		e.prev = e.next = null;
	}

	function moveToEnd(list, e) {
		if (list.prev === e) return;
		if (e.next) unlink(e);
		e.prev = list.prev;
		e.next = list;
		list.prev.next = e;
		list.prev = e;
	}

	function makeRoom() {
		if (entries.size < maxEntries) return true;
		const oldest = available.next;
		if (oldest !== available) {
			unlink(oldest);
			entries.delete(oldest.key);
			mEvicted?.inc();
			return true;
		}
		// Expiries are lazy. Rotate each still-protected entry to the back
		// so repeated admissions make progress with bounded work per call.
		const mono = monotonicNow();
		const probes = Math.min(16, entries.size);
		for (let i = 0; i < probes; i++) {
			const entry = spent.next;
			if (entry.resetAt <= mono && entry.bannedUntil <= mono) {
				unlink(entry);
				entries.delete(entry.key);
				mEvicted?.inc();
				return true;
			}
			moveToEnd(spent, entry);
		}
		return false;
	}

	return {
		async admit(ip, posture) {
			const key = clientBucketKey(String(ip == null ? 'unknown' : ip));
			const budget = resolve(posture);
			let e = entries.get(key);
			if (!e) {
				if (!makeRoom()) {
					mRejected?.inc();
					mCapacity?.inc();
					return false;
				}
				e = { key, tokens: 0, resetAt: 0, bannedUntil: 0, prev: null, next: null };
				entries.set(key, e);
			}

			// A ban can outlast the refill window. Both measure local elapsed time.
			const nowTs = monotonicNow();
			if (e.bannedUntil !== 0) {
				if (e.bannedUntil > nowTs) {
					mRejected?.inc();
					return false;
				}
				e.bannedUntil = 0;
			}

			// Lazily initialize / refill on a fresh interval.
			if (e.resetAt === 0 || e.resetAt <= nowTs) {
				e.tokens = budget.perMinute;
				e.resetAt = nowTs + MINUTE_MS;
			} else if (e.tokens > budget.perMinute) {
				e.tokens = budget.perMinute;
			}

			if (e.tokens >= 1) {
				e.tokens -= 1;
				moveToEnd(e.tokens === 0 ? spent : available, e);
				mAdmitted?.inc();
				return true;
			}

			if (budget.blockDuration > 0) {
				e.bannedUntil = nowTs + budget.blockDuration;
			}
			mRejected?.inc();
			return false;
		},

		async reset(ip) {
			const key = clientBucketKey(String(ip == null ? 'unknown' : ip));
			const e = entries.get(key);
			if (e?.next) unlink(e);
			entries.delete(key);
		},

		async clear() {
			entries.clear();
			available.next = available.prev = available;
			spent.next = spent.prev = spent;
		}
	};
}
