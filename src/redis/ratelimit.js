/**
 * Redis-backed rate limiter for svelte-adapter-uws.
 *
 * Extends the core createRateLimit API with explicit keys and stores state
 * in Redis so rate limits are enforced across all server instances.
 *
 * Uses a Lua script for atomic token consumption to avoid race conditions.
 * The Lua script runs entirely on the Redis server, so there is exactly
 * one roundtrip per consume() call.
 *
 * @module svelte-adapter-uws-extensions/redis/ratelimit
 */

import connection from '#adapter-module/connection';
const { attribution } = connection;
import { escapeScanLiteral, scanAndUnlink } from '../shared/redis-scan.js';
import { evalCached } from '../shared/eval-cached.js';
import { withBreaker } from '../shared/breaker.js';
import { clientBucketKey, isPrivateOrLoopbackAddress, isAddressHeaderConfigured } from '../shared/client-ip.js';
import { monotonicNow, randomBytes } from '../shared/runtime.js';
import {
	CONSUME_SCRIPT,
	PEEK_SCRIPT,
	SLIDING_SCRIPT,
	SLIDING_PEEK_SCRIPT,
	GCRA_SCRIPT,
	GCRA_PEEK_SCRIPT
} from './token-bucket-script.js';
import { createEmergencyScaleReader, createEmergencyScaleOps } from './emergency-scale.js';
import { emitRegisteredFailure } from '../shared/diagnostic.js';
import { keepClientCommandDataOutOfErrors, withoutCommandData } from '../shared/command-errors.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { assertPositiveInteger, defineOptions, inMemoryOnlyOption, option } from '../shared/options.js';
import {
	customKeyPrincipal,
	assertAdminKeyGiven,
	validateBanDuration,
	clearBan, writeBan
} from './_ratelimit-key.js';
import { createFloorBuckets } from './_ratelimit-floor.js';
import { synchronous } from '../shared/callbacks.js';

export { createEmergencyScaleOps as createRateLimitEmergency } from './emergency-scale.js';
export { createCompositeRateLimit } from './composite-ratelimit.js';

// Upper bound on in-process floor buckets so a keyed flood during an outage
// cannot exhaust memory; least-recently-touched unbanned entries go first.
const FLOOR_MAX_ENTRIES = 10000;

/**
 * @typedef {Object} FloorBucket
 * @property {(key: string, cost: number) => ConsumeResult} consume - Spend on
 *   the in-process bucket (mutates state).
 * @property {(key: string, cost: number) => ConsumeResult} peek - Report the
 *   verdict a consume would return without mutating, initializing, or touching
 *   any bucket (the read-only floor path for `peek()` during a store outage).
 */

/**
 * In-process fixed-window bucket mirroring CONSUME_SCRIPT's semantics (init at
 * full, ban check, interval refill, consume, ban-on-exhaust) so a verdict
 * decided on the floor matches what Redis would have said for a single
 * instance. State is per process: while degraded, N instances allow up to N
 * times the configured budget in the worst case, which is the deliberate trade
 * against denying everything (fail closed) or counting nothing (fail open).
 *
 * @param {number} maxPoints
 * @param {number} interval
 * @param {number} blockDuration
 * @param {(() => number) | null} [getScale] - emergency scale source (the
 *   limiter's cached reader), so an incident clamp keeps applying on the
 *   floor path while the store is unreachable. Same effective-budget math as
 *   the Lua: max(1, floor(maxPoints * scale)) with a mid-window clamp.
 * @returns {FloorBucket}
 */
function createWindowFloor(maxPoints, interval, blockDuration, getScale) {
	const buckets = /** @type {ReturnType<typeof createFloorBuckets<{ points: number, resetAt: number, bannedUntil: number }>>} */ (createFloorBuckets(FLOOR_MAX_ENTRIES));
	function effMaxNow() {
		const scale = getScale ? getScale() : 1;
		return scale > 0 && scale !== 1 ? Math.max(1, Math.floor(maxPoints * scale)) : maxPoints;
	}
	return {
		consume(key, cost) {
			const nowMs = monotonicNow();
			const effMax = effMaxNow();
			let entry = buckets.get(key);
			if (entry === undefined) {
				const wait = buckets.retryMs(nowMs);
				if (wait > 0) return { allowed: false, remaining: 0, resetMs: wait };
				entry = { points: effMax, resetAt: nowMs + interval, bannedUntil: 0 };
			}
			buckets.touch(key, entry, nowMs);
			if (entry.bannedUntil > nowMs) {
				return { allowed: false, remaining: 0, resetMs: entry.bannedUntil - nowMs };
			}
			if (entry.resetAt <= nowMs) {
				entry.points = effMax;
				entry.resetAt = nowMs + interval;
			}
			if (entry.points > effMax) {
				entry.points = effMax;
			}
			if (entry.points >= cost) {
				entry.points -= cost;
				return { allowed: true, remaining: entry.points, resetMs: entry.resetAt - nowMs };
			}
			if (blockDuration > 0) {
				entry.bannedUntil = nowMs + blockDuration;
				buckets.protect(key, entry);
				return { allowed: false, remaining: 0, resetMs: blockDuration };
			}
			return { allowed: false, remaining: Math.max(0, entry.points), resetMs: entry.resetAt - nowMs };
		},
		peek(key, cost) {
			const nowMs = monotonicNow();
			const effMax = effMaxNow();
			const stored = buckets.get(key);
			let points, resetAt, bannedUntil;
			if (stored === undefined) {
				const wait = buckets.retryMs(nowMs);
				if (wait > 0) return { allowed: false, remaining: 0, resetMs: wait };
				points = effMax; resetAt = nowMs + interval; bannedUntil = 0;
			} else {
				points = stored.points; resetAt = stored.resetAt; bannedUntil = stored.bannedUntil;
			}
			if (bannedUntil > nowMs) {
				return { allowed: false, remaining: 0, resetMs: bannedUntil - nowMs };
			}
			if (resetAt <= nowMs) {
				points = effMax; resetAt = nowMs + interval;
			}
			if (points > effMax) points = effMax;
			if (points >= cost) {
				return { allowed: true, remaining: points - cost, resetMs: resetAt - nowMs };
			}
			if (blockDuration > 0) {
				return { allowed: false, remaining: 0, resetMs: blockDuration };
			}
			return { allowed: false, remaining: Math.max(0, points), resetMs: resetAt - nowMs };
		}
	};
}

/**
 * In-process sliding-window-counter floor mirroring SLIDING_SCRIPT. Same
 * effective-budget math and window roll as the Lua, evaluated on the exact
 * monotonic clock.
 *
 * @param {number} maxPoints
 * @param {number} interval
 * @param {number} blockDuration
 * @param {(() => number) | null} [getScale]
 * @returns {FloorBucket}
 */
function createSlidingFloor(maxPoints, interval, blockDuration, getScale) {
	const buckets = /** @type {ReturnType<typeof createFloorBuckets<{ curr: number, prev: number, windowStart: number, bannedUntil: number }>>} */ (createFloorBuckets(FLOOR_MAX_ENTRIES));
	function effMaxNow() {
		const scale = getScale ? getScale() : 1;
		return scale > 0 && scale !== 1 ? Math.max(1, Math.floor(maxPoints * scale)) : maxPoints;
	}
	return {
		consume(key, cost) {
			const nowMs = monotonicNow();
			const effMax = effMaxNow();
			const stored = buckets.get(key);
			let curr, prev, windowStart, bannedUntil;
			if (stored === undefined) {
				const wait = buckets.retryMs(nowMs);
				if (wait > 0) return { allowed: false, remaining: 0, resetMs: wait };
				curr = 0; prev = 0; windowStart = nowMs - (nowMs % interval); bannedUntil = 0;
			} else {
				curr = stored.curr; prev = stored.prev; windowStart = stored.windowStart; bannedUntil = stored.bannedUntil;
			}
			const entry = { curr, prev, windowStart, bannedUntil };
			buckets.touch(key, entry, nowMs);
			if (bannedUntil > nowMs) {
				return { allowed: false, remaining: 0, resetMs: bannedUntil - nowMs };
			}
			const winStartNow = nowMs - (nowMs % interval);
			const elapsed = winStartNow - windowStart;
			if (elapsed >= interval * 2) { prev = 0; curr = 0; windowStart = winStartNow; }
			else if (elapsed >= interval) { prev = curr; curr = 0; windowStart = winStartNow; }
			if (curr > effMax) curr = effMax;
			const into = nowMs - windowStart;
			let prevWeight = (interval - into) / interval;
			if (prevWeight < 0) prevWeight = 0;
			if (prevWeight > 1) prevWeight = 1;
			const weighted = curr + prev * prevWeight;
			const resetMs = windowStart + interval - nowMs;
			if (weighted + cost <= effMax) {
				curr = curr + cost;
				entry.curr = curr; entry.prev = prev; entry.windowStart = windowStart; entry.bannedUntil = bannedUntil;
				return { allowed: true, remaining: Math.max(0, Math.floor(effMax - weighted - cost)), resetMs };
			}
			if (blockDuration > 0) {
				bannedUntil = nowMs + blockDuration;
				entry.curr = curr; entry.prev = prev; entry.windowStart = windowStart; entry.bannedUntil = bannedUntil;
				buckets.protect(key, entry);
				return { allowed: false, remaining: 0, resetMs: blockDuration };
			}
			entry.curr = curr; entry.prev = prev; entry.windowStart = windowStart; entry.bannedUntil = bannedUntil;
			return { allowed: false, remaining: Math.max(0, Math.floor(effMax - weighted)), resetMs };
		},
		peek(key, cost) {
			const nowMs = monotonicNow();
			const effMax = effMaxNow();
			const stored = buckets.get(key);
			let curr, prev, windowStart, bannedUntil;
			if (stored === undefined) {
				const wait = buckets.retryMs(nowMs);
				if (wait > 0) return { allowed: false, remaining: 0, resetMs: wait };
				curr = 0; prev = 0; windowStart = nowMs - (nowMs % interval); bannedUntil = 0;
			} else {
				curr = stored.curr; prev = stored.prev; windowStart = stored.windowStart; bannedUntil = stored.bannedUntil;
			}
			if (bannedUntil > nowMs) {
				return { allowed: false, remaining: 0, resetMs: bannedUntil - nowMs };
			}
			const winStartNow = nowMs - (nowMs % interval);
			const elapsed = winStartNow - windowStart;
			if (elapsed >= interval * 2) { prev = 0; curr = 0; windowStart = winStartNow; }
			else if (elapsed >= interval) { prev = curr; curr = 0; windowStart = winStartNow; }
			if (curr > effMax) curr = effMax;
			const into = nowMs - windowStart;
			let prevWeight = (interval - into) / interval;
			if (prevWeight < 0) prevWeight = 0;
			if (prevWeight > 1) prevWeight = 1;
			const weighted = curr + prev * prevWeight;
			const resetMs = windowStart + interval - nowMs;
			if (weighted + cost <= effMax) {
				return { allowed: true, remaining: Math.max(0, Math.floor(effMax - weighted - cost)), resetMs };
			}
			if (blockDuration > 0) {
				return { allowed: false, remaining: 0, resetMs: blockDuration };
			}
			return { allowed: false, remaining: Math.max(0, Math.floor(effMax - weighted)), resetMs };
		}
	};
}

/**
 * In-process GCRA / leaky-bucket floor mirroring GCRA_SCRIPT. The emission
 * interval is recomputed from the scaled budget each check, so a tightened
 * emergency clamp applies immediately with no stored-points clamp.
 *
 * @param {number} maxPoints
 * @param {number} interval
 * @param {number} blockDuration
 * @param {(() => number) | null} [getScale]
 * @returns {FloorBucket}
 */
function createGcraFloor(maxPoints, interval, blockDuration, getScale) {
	const buckets = /** @type {ReturnType<typeof createFloorBuckets<{ tat: number, bannedUntil: number }>>} */ (createFloorBuckets(FLOOR_MAX_ENTRIES));
	function effMaxNow() {
		const scale = getScale ? getScale() : 1;
		return scale > 0 && scale !== 1 ? Math.max(1, Math.floor(maxPoints * scale)) : maxPoints;
	}
	return {
		consume(key, cost) {
			const nowMs = monotonicNow();
			const effMax = effMaxNow();
			const emission = interval / effMax;
			const burst = interval;
			const stored = buckets.get(key);
			if (stored === undefined) {
				const wait = buckets.retryMs(nowMs);
				if (wait > 0) return { allowed: false, remaining: 0, resetMs: wait };
			}
			const tat = stored === undefined ? null : stored.tat;
			let bannedUntil = stored === undefined ? 0 : stored.bannedUntil;
			const entry = { tat: tat === null ? nowMs : tat, bannedUntil };
			buckets.touch(key, entry, nowMs);
			if (bannedUntil > nowMs) {
				return { allowed: false, remaining: 0, resetMs: bannedUntil - nowMs };
			}
			const tatEff = (tat === null || tat <= nowMs) ? nowMs : tat;
			const newTat = tatEff + emission * cost;
			const allowAt = newTat - burst;
			if (nowMs >= allowAt) {
				entry.tat = newTat; entry.bannedUntil = bannedUntil;
				return { allowed: true, remaining: Math.max(0, Math.floor((nowMs - allowAt) / emission)), resetMs: Math.floor(newTat - nowMs) };
			}
			if (blockDuration > 0) {
				bannedUntil = nowMs + blockDuration;
				entry.tat = tatEff; entry.bannedUntil = bannedUntil;
				buckets.protect(key, entry);
				return { allowed: false, remaining: 0, resetMs: blockDuration };
			}
			entry.tat = tatEff; entry.bannedUntil = bannedUntil;
			return { allowed: false, remaining: Math.max(0, Math.floor((nowMs - (tatEff - burst)) / emission)), resetMs: Math.ceil(allowAt - nowMs) };
		},
		peek(key, cost) {
			const nowMs = monotonicNow();
			const effMax = effMaxNow();
			const emission = interval / effMax;
			const burst = interval;
			const stored = buckets.get(key);
			if (stored === undefined) {
				const wait = buckets.retryMs(nowMs);
				if (wait > 0) return { allowed: false, remaining: 0, resetMs: wait };
			}
			const tat = stored === undefined ? null : stored.tat;
			const bannedUntil = stored === undefined ? 0 : stored.bannedUntil;
			if (bannedUntil > nowMs) {
				return { allowed: false, remaining: 0, resetMs: bannedUntil - nowMs };
			}
			const tatEff = (tat === null || tat <= nowMs) ? nowMs : tat;
			const newTat = tatEff + emission * cost;
			const allowAt = newTat - burst;
			if (nowMs >= allowAt) {
				return { allowed: true, remaining: Math.max(0, Math.floor((nowMs - allowAt) / emission)), resetMs: Math.floor(newTat - nowMs) };
			}
			if (blockDuration > 0) {
				return { allowed: false, remaining: 0, resetMs: blockDuration };
			}
			return { allowed: false, remaining: Math.max(0, Math.floor((nowMs - (tatEff - burst)) / emission)), resetMs: Math.ceil(allowAt - nowMs) };
		}
	};
}

// The old name for a bucket can also hold the fleet-wide factor.
const ERASE_LEGACY_BUCKET = `
if redis.call('TYPE', KEYS[1]).ok == 'hash' then return redis.call('DEL', KEYS[1]) end
return 0
`;

// Per refill mode: the consume + peek Lua and the in-process floor factory. The
// key infix keeps each mode in its own key space so switching modes never reads
// a foreign-layout hash. Each budget layout also has its own version prefix.
const REFILL_MODES = {
	window: { consume: CONSUME_SCRIPT, peek: PEEK_SCRIPT, infix: 'ratelimit:', floor: createWindowFloor },
	sliding: { consume: SLIDING_SCRIPT, peek: SLIDING_PEEK_SCRIPT, infix: 'ratelimits:', floor: createSlidingFloor },
	gcra: { consume: GCRA_SCRIPT, peek: GCRA_PEEK_SCRIPT, infix: 'ratelimitg:', floor: createGcraFloor }
};

/**
 * @typedef {Object} RedisRateLimitOptions
 * @property {number} points - Tokens available per interval. Must be a positive integer.
 * @property {number} interval - Refill interval in milliseconds. Must be positive.
 * @property {number} [blockDuration=0] - Auto-ban duration in ms when exhausted. 0 = no ban.
 * @property {'ip' | 'connection' | ((ws: any) => import('./ratelimit.js').RateLimitKey)} [keyBy='ip'] - Key extraction mode.
 *   In 'ip' mode (the default) the bucket key is `userData.remoteAddress`, which the adapter
 *   resolves from ADDRESS_HEADER / XFF_DEPTH. Behind an address-rewriting proxy (docker
 *   userland-proxy, an L4 load balancer, a non-XFF proxy) with ADDRESS_HEADER unset, every
 *   client arrives as the same gateway address and the per-IP bucket collapses into one shared
 *   global bucket. Set ADDRESS_HEADER (and XFF_DEPTH) so the real client IP is resolved, or pass
 *   an explicit keyBy. The limiter logs a one-shot warning the first time it denies on a
 *   loopback/private key while ADDRESS_HEADER is unset (the signature of that collapse).
 *   In 'connection' mode each WebSocket object gets its own bucket, scoped to the process that
 *   owns the socket: the key carries an identity drawn once per limiter, so a connection never
 *   shares an allowance or a ban with a connection of another instance, worker or limiter.
 * @property {(ws: any) => (string | null | undefined)} [tenant] - Optional per-connection
 *   tenant resolver. When set, the bucket key is scoped by the returned tenant id, so two
 *   tenants sharing an IP / connection / custom key get independent buckets and a tenant's
 *   admin ops (`reset` / `ban` / `unban` / `clear`) touch only that tenant. Return
 *   null/undefined for an unscoped connection. When omitted, reads the adapter's frozen
 *   connection attribution. With neither, the connection uses the unscoped `null` tenant.
 *   The bucket key is a JSON `[tenantId, key]` tuple, so it stays unambiguous whatever
 *   the key holds, an IPv6 address or a NUL included.
 * @property {'principal' | 'tenant'} [budget='principal'] - Per-principal allowance by
 *   default; 'tenant' shares one allowance across every principal of that tenant and
 *   requires a non-empty tenant id. reset/ban/unban use their tenant argument and ignore
 *   the key argument in that mode. Separate key spaces keep the budget modes isolated.
 * @property {boolean | { points?: number, interval?: number }} [localFloorOnStorageFailure=false] -
 *   Opt-in degraded mode for `consume()`: when Redis is unreachable (or the breaker is open),
 *   use an in-process rate limiter with the same semantics instead of rejecting the
 *   promise. `true` reuses the configured points/interval; the object form sets a tighter
 *   per-instance budget (e.g. `points / instanceCount` keeps the fleet-wide allowance
 *   roughly constant while degraded). Floor state is per process and per instance, so N
 *   instances allow up to N times the floor budget in the worst case; it never leaks back
 *   into Redis. Admin ops that access storage still reject while the store is down
 *   - only the request-path verdict
 *   degrades. Off (today's reject-to-caller behavior) unless set.
 * @property {'window' | 'sliding' | 'gcra'} [refill='window'] - Refill algorithm.
 *   'window' (default) is the fixed-window counter;
 *   it admits up to ~2x points across a window edge (the whole bucket refills at once).
 *   'sliding' is a sliding-window-counter and 'gcra' is a leaky-bucket/GCRA - both remove
 *   that boundary burst. Each mode uses its own key space, so switching modes never reads a
 *   foreign-layout bucket.
 */

/**
 * @typedef {Object} ConsumeResult
 * @property {boolean} allowed
 * @property {number} remaining
 * @property {number} resetMs
 */

/**
 * @typedef {Object} RedisRateLimiter
 * @property {(ws: any, cost?: number) => Promise<ConsumeResult>} consume
 * @property {(ws: any, cost?: number) => Promise<ConsumeResult>} peek - Read-only: the verdict
 *   a consume(ws, cost) WOULD return, without spending, initializing the bucket, or moving the
 *   allowed/denied counters.
 * @property {(key: string, cost?: number, tenant?: string | null) => Promise<ConsumeResult>} consumeKey
 * @property {(key: string, cost?: number, tenant?: string | null) => Promise<ConsumeResult>} peekKey
 * @property {(key: import('./ratelimit.js').RateLimitAdminKey, tenant?: string | null) => Promise<void>} reset
 * @property {(key: import('./ratelimit.js').RateLimitAdminKey, duration?: number, tenant?: string | null) => Promise<void>} ban
 * @property {(key: import('./ratelimit.js').RateLimitAdminKey, tenant?: string | null) => Promise<void>} unban
 * @property {(tenant?: string | null) => Promise<void>} clear
 */

const validateOptions = defineOptions({
	factory: 'createRateLimit',
	label: 'redis ratelimit',
	types: 'RedisRateLimitOptions in redis/ratelimit.d.ts'
}, {
	points: option.known,
	interval: option.known,
	maxBuckets: inMemoryOnlyOption('Redis bucket retention follows key expiry and the configured server eviction policy.', assertPositiveInteger),
	evictionSample: inMemoryOnlyOption('Redis selects evictions at the server.', assertPositiveInteger),
	onEvict: inMemoryOnlyOption('This Redis limiter has no authoritative callback for server eviction.', option.function),
	blockDuration: option.known,
	keyBy: option.known,
	tenant: option.known,
	budget: option.known,
	refill: option.known,
	localFloorOnStorageFailure: option.known,
	emergency: option.known,
	breaker: option.collaborator,
	metrics: option.collaborator
});

/**
 * Create a Redis-backed rate limiter.
 *
 * @param {import('./index.js').RedisClient} client
 * @param {RedisRateLimitOptions} options
 * @returns {RedisRateLimiter}
 */
export function createRateLimit(client, options) {
	keepClientCommandDataOutOfErrors(client);
	if (!options || typeof options !== 'object') {
		throw new Error('redis ratelimit: options object is required');
	}
	options = validateOptions(options);

	const { points, interval, blockDuration = 0, budget = 'principal' } = options;
	const keyBy = synchronous(options.keyBy ?? 'ip');
	const tenant = synchronous(options.tenant);

	if (!Number.isInteger(points) || points <= 0) {
		throw new Error('redis ratelimit: points must be a positive integer');
	}
	if (typeof interval !== 'number' || !Number.isFinite(interval) || interval <= 0) {
		throw new Error('redis ratelimit: interval must be a positive number');
	}
	if (typeof blockDuration !== 'number' || !Number.isFinite(blockDuration) || blockDuration < 0) {
		throw new Error('redis ratelimit: blockDuration must be a non-negative number');
	}
	if (keyBy !== 'ip' && keyBy !== 'connection' && typeof keyBy !== 'function') {
		throw new Error("redis ratelimit: keyBy must be 'ip', 'connection', or a function");
	}
	if (tenant !== undefined && typeof tenant !== 'function') {
		throw new Error('redis ratelimit: tenant must be a function (ws) => id | null');
	}
	if (budget !== 'principal' && budget !== 'tenant') {
		throw new Error("redis ratelimit: budget must be 'principal' or 'tenant'");
	}

	const refill = options.refill ?? 'window';
	if (!Object.prototype.hasOwnProperty.call(REFILL_MODES, refill)) {
		throw new Error("redis ratelimit: refill must be 'window', 'sliding', or 'gcra'");
	}
	const mode = REFILL_MODES[refill];

	const floorOpt = options.localFloorOnStorageFailure;
	let floor = null;
	if (floorOpt !== undefined && floorOpt !== false) {
		if (floorOpt !== true && (typeof floorOpt !== 'object' || floorOpt === null)) {
			throw new Error('redis ratelimit: localFloorOnStorageFailure must be a boolean or { points?, interval? }');
		}
		const floorPoints = floorOpt === true ? points : (floorOpt.points ?? points);
		const floorInterval = floorOpt === true ? interval : (floorOpt.interval ?? interval);
		if (!Number.isInteger(floorPoints) || floorPoints <= 0) {
			throw new Error('redis ratelimit: localFloorOnStorageFailure.points must be a positive integer');
		}
		if (typeof floorInterval !== 'number' || !Number.isFinite(floorInterval) || floorInterval <= 0) {
			throw new Error('redis ratelimit: localFloorOnStorageFailure.interval must be a positive number');
		}
		// The floor mirrors the selected refill algorithm so a degraded verdict
		// matches what Redis would have said in the same mode.
		floor = mode.floor(floorPoints, floorInterval, blockDuration, () => emergencyScale.current());
	}
	let warnedStorageFloor = false;

	const redis = client.redis;

	// The fleet-wide emergency factor: read through a lazily-refreshed cache
	// (at most one background GET per refresh window, never per check) and
	// applied inside the consume script as an effective-budget argument. The
	// same cached value feeds the floor path above, so a clamp survives a
	// store outage. Neutral (1) when the key is absent - zero-config.
	const emergencyScale = createEmergencyScaleReader(client, options.emergency);

	// Version prefix for Redis keys. Different script versions use different
	// key spaces so rolling deployments with algorithm changes don't produce
	// inconsistent rate limiting. Old-version keys expire naturally via TTL.
	const SCRIPT_VERSION = budget === 'principal' ? 'v2' : 'v1';
	// A shared tenant allowance must not collide with an unscoped principal
	// whose key happens to equal the tenant id. Keep both budget layouts apart.
	// The limits are part of the key too: a bucket holds one balance and one
	// window end, so limiters with different limits would refill each other.
	// The same limiter on another server or on HTTP has equal limits and still
	// shares its buckets.
	const previousPrefix = SCRIPT_VERSION + ':' + (budget === 'tenant'
		? mode.infix.slice(0, -1) + '-tenant:' : mode.infix);
	const bucketPrefix = previousPrefix + points + '/' + interval + '/' + blockDuration + ':';

	// The adapter freezes attribution before the open hook. Cache both the
	// attributed and unattributed answers to avoid a second native read per call.
	const tenantIds = new WeakMap();
	function resolveTenant(ws) {
		if (tenant) return tenant(ws);
		let id = tenantIds.get(ws);
		if (id === undefined) {
			const raw = attribution(ws)?.tenantId;
			id = typeof raw === 'string' ? raw : null;
			if ((typeof ws === 'object' && ws !== null) || typeof ws === 'function') tenantIds.set(ws, id);
		}
		return id;
	}

	const b = options.breaker;
	const m = options.metrics;
	// Tenant isolation must not implicitly export the tenant's identifier.
	// Explicit tenant budgets and resolvers use the bounded identifier mapper.
	// Default principal metrics retain their unlabeled series.
	const labelTenants = typeof tenant === 'function' || budget === 'tenant';
	const mapTenant = m?.mapTopic || (() => 'all');
	const tlabels = labelTenants ? ['tenant_id'] : undefined;
	const mAllowed = m?.counter('ratelimit_allowed_total', 'Requests allowed', tlabels);
	const mDenied = m?.counter('ratelimit_denied_total', 'Requests denied', tlabels);
	const mBans = m?.counter('ratelimit_bans_total', 'Bans applied', tlabels);
	const mFloor = floor !== null
		? m?.counter('ratelimit_storage_fallbacks_total', 'Rate-limit verdicts decided by the in-process floor while the store was unreachable')
		: undefined;

	// Per-connection keying uses a WeakMap to avoid leaks. The counter starts
	// at 0 in every limiter and every process, so the synthetic key also
	// carries an identity drawn once for this limiter: connection N here and
	// connection N of another instance, worker or limiter on the same Redis
	// are different buckets, and a ban on one never lands on the other.
	const connMode = budget === 'principal' && keyBy === 'connection';
	const connKeyPrefix = connMode ? '__conn:' + randomBytes(8).toString('hex') + ':' : '';
	/** @type {WeakMap<object, { key: string, tenantId: any, bucket: string }>} */
	const connections = new WeakMap();
	let connCounter = 0;

	function connectionOf(ws) {
		let conn = connections.get(ws);
		if (conn === undefined) {
			conn = { key: connKeyPrefix + (++connCounter), tenantId: undefined, bucket: '' };
			connections.set(ws, conn);
		}
		return conn;
	}

	// One-shot proxy-collapse diagnostic. In the default 'ip' mode the bucket key
	// is the resolved remote address; behind an address-rewriting proxy with no
	// ADDRESS_HEADER configured, every client collapses onto the gateway address
	// and this per-IP limiter quietly becomes one shared global bucket. The first
	// time we deny on a loopback/private key with no proxy header set (the
	// signature of that collapse) we warn once. Read the env once here - it is
	// fixed before the server starts. Purely diagnostic; never changes a verdict.
	const ipMode = budget === 'principal' && keyBy === 'ip';
	const addressHeaderSet = isAddressHeaderConfigured();
	let warnedProxyCollapse = false;

	function maybeWarnProxyCollapse(key) {
		if (warnedProxyCollapse || !ipMode || addressHeaderSet) return;
		if (!isPrivateOrLoopbackAddress(key)) return;
		warnedProxyCollapse = true;
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.RATELIMIT_PROXY_COLLAPSE, {
			attributes: {
				keyBy: 'ip',
				addressClass: 'private-or-loopback',
				addressValue: 'omitted',
				addressHeaderConfigured: false,
				action: 'Configure ADDRESS_HEADER and XFF_DEPTH, or pass an explicit keyBy resolver.',
				suppression: 'once-per-limiter'
			}
		});
	}

	/**
	 * Resolve the rate limit key for a WebSocket connection.
	 *
	 * In 'ip' mode (default), uses `userData.remoteAddress` which the core
	 * adapter v0.4.0+ resolves via ADDRESS_HEADER/XFF_DEPTH - so this is
	 * the real client IP when behind a proxy, not the raw socket address.
	 * Falls back to `ip`, `address`, then 'unknown'. An IPv6 address counts as
	 * its network (see clientBucketKey).
	 */
	function resolveKey(ws) {
		if (typeof keyBy === 'function') {
			const k = keyBy(ws);
			return typeof k === 'string' ? k : customKeyPrincipal(k, 'redis ratelimit: keyBy must return');
		}
		const ud = typeof ws.getUserData === 'function' ? ws.getUserData() : null;
		if (ud) {
			return clientBucketKey(String(ud.remoteAddress || ud.ip || ud.address || 'unknown'));
		}
		return 'unknown';
	}

	function normalizePrincipalTenant(tenantId, source = 'from the `tenant` option or the attribution') {
		if (tenantId == null || tenantId === '') return null;
		if (typeof tenantId !== 'string') {
			throw new TypeError(`redis ratelimit: the tenant id ${source} must be a string without NUL, or none - got a value of type ${typeof tenantId}`);
		}
		if (tenantId.indexOf('\0') !== -1) {
			throw new Error('ratelimit: tenant id must not contain a NUL byte (it is the bucket-key delimiter)');
		}
		return tenantId;
	}

	// A string or null occupies the second tuple slot. The former no-key
	// sentinel is the sole exception: wrap that literal so its bucket never
	// reads state written for keyless callers by older workers.
	function principalBucketKey(scope, principal, prefix = bucketPrefix) {
		const stored = principal === '\0no-key' ? [principal] : principal;
		return client.key(prefix + JSON.stringify([scope, stored]));
	}

	function tenantBucketKey(scope) {
		// UTF-8 replaces unpaired surrogates with U+FFFD. NUL is forbidden
		// in tenant IDs, so no existing raw ID can equal this escaped form.
		const suffix = scope.isWellFormed() ? scope : '\0' + JSON.stringify(scope);
		return client.key(bucketPrefix + suffix);
	}

	function bucketKey(principal, tenantId) {
		const scope = normalizePrincipalTenant(tenantId);
		if (budget === 'tenant') {
			if (scope === null) {
				throw new Error(
					"redis ratelimit: budget 'tenant' needs a tenant id for every connection, and this one has none. " +
					'Set the `tenant` option, or export `attribution(user)` (returning a tenantId) from the ' +
					"WebSocket handler module so the adapter attributes the connection at open. Without either, " +
					"the config can only describe one global bucket, which budget 'tenant' does not mean."
				);
			}
			return tenantBucketKey(scope);
		}
		return principalBucketKey(scope, principal);
	}

	function explicitBucketKey(key, tenantId, op) {
		const scope = normalizePrincipalTenant(tenantId, 'passed to ' + op);
		if (budget === 'tenant') {
			if (scope === null) {
				throw new Error(
					"redis ratelimit: budget 'tenant' keeps one bucket per tenant, so explicit calls " +
					'address it by the tenantId argument (the key argument is not read in this mode). ' +
					'Pass the tenant id to name the bucket to act on.'
				);
			}
			return tenantBucketKey(scope);
		}
		// With keyBy 'ip' an address names the bucket its client is charged to.
		const principal = typeof key === 'string'
			? (keyBy === 'ip' ? clientBucketKey(key) : key)
			: customKeyPrincipal(key, `redis ratelimit: ${op} takes a key that is`);
		return principalBucketKey(scope, principal);
	}

	// A connection's synthetic key never changes and its tenant rarely does, so
	// its Redis key is built once and reused while the tenant answer stays the
	// same, instead of being serialized on every call.
	function connectionBucketKey(conn, tenantId) {
		const scope = normalizePrincipalTenant(tenantId);
		if (conn.bucket === '' || conn.tenantId !== scope) {
			// A string returned by keyBy can never occupy this tuple slot.
			conn.bucket = client.key(bucketPrefix + JSON.stringify([scope, [conn.key]]));
			conn.tenantId = scope;
		}
		return conn.bucket;
	}

	// Resolve identity and validate arguments before entering the storage
	// fallback. An explicit key never invokes the socket resolvers.
	async function check(input, cost, spend, keyMethod = '', tenantId = undefined) {
		if (typeof cost !== 'number' || !Number.isInteger(cost) || cost < 1) {
			throw new Error('redis ratelimit: cost must be a positive integer');
		}
		let key, bk;
		if (keyMethod) {
			if (budget === 'principal' && (typeof input !== 'string' || input.length === 0)) {
				throw new TypeError('redis ratelimit: ' + keyMethod + ' needs a non-empty string key');
			}
			key = budget === 'tenant' ? '' : input;
			bk = explicitBucketKey(key, tenantId, keyMethod);
		} else if (connMode) {
			const conn = connectionOf(input);
			key = conn.key;
			tenantId = resolveTenant(input);
			bk = connectionBucketKey(conn, tenantId);
		} else {
			key = budget === 'tenant' ? '' : resolveKey(input);
			tenantId = resolveTenant(input);
			bk = bucketKey(key, tenantId);
		}

		let verdict;
		try {
			const result = await withBreaker(b, () =>
				evalCached(redis, spend ? mode.consume : mode.peek, 1, bk, points, interval, cost, blockDuration, emergencyScale.current())
			);
			verdict = { allowed: result[0] === 1, remaining: result[1], resetMs: result[2] };
		} catch (err) {
			// The refused script call carries the bucket key, which names the client.
			if (floor === null) throw withoutCommandData(err);
			if (!spend) return floor.peek(bk, cost);
			mFloor?.inc();
			if (!warnedStorageFloor) {
				warnedStorageFloor = true;
				// The key embeds the client identity; cut it should the error repeat it.
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.RATELIMIT_STORE_FLOOR, { error: err, redact: key === null ? [bk] : [bk, key] });
			}
			verdict = floor.consume(bk, cost);
		}

		if (!spend) return verdict;
		const labels = labelTenants ? { tenant_id: mapTenant(tenantId || '') } : undefined;
		if (verdict.allowed) {
			mAllowed?.inc(labels);
		} else {
			mDenied?.inc(labels);
			if (!keyMethod) maybeWarnProxyCollapse(key);
		}
		return verdict;
	}

	return {
		consume(ws, cost = 1) {
			return check(ws, cost, true);
		},

		peek(ws, cost = 1) {
			return check(ws, cost, false);
		},

		consumeKey(key, cost = 1, tenantId) {
			return check(key, cost, true, 'consumeKey', tenantId);
		},

		peekKey(key, cost = 1, tenantId) {
			return check(key, cost, false, 'peekKey', tenantId);
		},

		async reset(key, tenantId) {
			if (arguments.length > 2) {
				throw new TypeError('redis ratelimit: reset takes at most 2 arguments (key, tenantId)');
			}
			if (budget !== 'tenant') assertAdminKeyGiven('redis ratelimit', 'reset', key);
			const bk = explicitBucketKey(key, tenantId, 'reset');
			await withBreaker(b, () => redis.del(bk));
		},

		/**
		 * Right-to-erasure (`live.forget`): clear a user's rate-limit bucket. Only
		 * meaningful when the configured `keyBy` resolves to the userId (then the
		 * bucket key IS the userId). Erasure matches the key literally, so
		 * register only limiters keyed by user ID.
		 * @param {string | null} tenantId
		 * @param {string} userId
		 * @returns {Promise<number>} buckets removed across versions
		 */
		async purgeUser(tenantId, userId) {
			const scope = normalizePrincipalTenant(tenantId, 'passed to purgeUser');
			// A tenant aggregate contains no user-owned state; erasing a user
			// must not restore the allowance for every other principal.
			if (budget === 'tenant') return 0;
			if (typeof userId !== 'string' || userId.length === 0) return 0;
			// Before limits became part of the key the same tenant and user
			// shared one bucket per refill mode. Delete separately on Cluster.
			const legacy = client.key('v1:ratelimit:' + userId);
			const removed = await withBreaker(b, async () =>
				await redis.del(principalBucketKey(scope, userId)) +
				await redis.del(principalBucketKey(scope, userId, previousPrefix)) +
				(userId === 'emergency' ? await evalCached(redis, ERASE_LEGACY_BUCKET, 1, legacy) : await redis.del(legacy)));
			return typeof removed === 'number' && removed > 0 ? removed : 0;
		},

		async ban(key, duration, tenantId) {
			if (arguments.length > 3) {
				throw new TypeError('redis ratelimit: ban takes at most 3 arguments (key, duration, tenantId)');
			}
			if (budget !== 'tenant') assertAdminKeyGiven('redis ratelimit', 'ban', key);
			const dur = validateBanDuration(duration, blockDuration || 60000, 'redis ratelimit');
			const bk = explicitBucketKey(key, tenantId, 'ban');
			await writeBan(redis, b, bk, dur, 'redis ratelimit', refill);
			mBans?.inc(labelTenants ? { tenant_id: mapTenant(tenantId || '') } : undefined);
		},

		async unban(key, tenantId) {
			if (arguments.length > 2) {
				throw new TypeError('redis ratelimit: unban takes at most 2 arguments (key, tenantId)');
			}
			if (budget !== 'tenant') assertAdminKeyGiven('redis ratelimit', 'unban', key);
			const bk = explicitBucketKey(key, tenantId, 'unban');
			await clearBan(redis, b, bk);
		},

		// With no argument, clear this limiter's buckets across all scopes.
		// A tenant selects only its tuple prefix in principal mode.
		async clear(tenantId) {
			if (arguments.length > 1) {
				throw new TypeError('redis ratelimit: clear takes at most 1 argument (tenantId)');
			}
			if (tenantId === '') {
				throw new TypeError('redis ratelimit: clear needs a non-empty tenant id, or none to clear everything');
			}
			const scope = normalizePrincipalTenant(tenantId, 'passed to clear');
			if (budget === 'tenant' && scope !== null) {
				const bk = tenantBucketKey(scope);
				await withBreaker(b, () => redis.del(bk));
				return;
			}
			if (scope !== null && /[*?[\]\\]/.test(scope)) {
				throw new Error('redis ratelimit: clear tenant id must not contain glob metacharacters (* ? [ ] \\)');
			}
			// JSON quoting can add backslashes even when the tenant itself has
			// no glob metacharacters. Escape the entire encoded literal prefix.
			const prefix = scope === null ? '' : JSON.stringify([scope]).slice(0, -1) + ',';
			const pattern = escapeScanLiteral(client.key(bucketPrefix + prefix)) + '*';
			await withBreaker(b, () => scanAndUnlink(redis, pattern));
		},

		// Operator surface for the fleet-wide emergency factor. `set(0.2)`
		// tightens every limiter sharing this Redis to 20% of its configured
		// budget within the readers' refresh window (~1s); `set` applies a
		// one-hour TTL by default so a forgotten incident clamp expires on its
		// own. Shared across every limiter instance on the same client - any
		// instance (or the standalone createRateLimitEmergency export) can
		// flip it.
		emergency: createEmergencyScaleOps(client)
	};
}
