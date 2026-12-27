import type { WebSocket } from '#adapter';

import type { RedisClient, RedisClusterClient } from './index.js';
import type { MetricsRegistry } from '../prometheus/index.js';
import type { CircuitBreaker } from '../shared/breaker.js';

/**
 * Refill algorithm for a rate limiter.
 *
 * - `'window'` (default) - fixed-window counter. The whole bucket refills at
 *   once at the window edge, so it admits up to ~2x `points` across an edge
 *   (the classic fixed-window boundary burst: a full budget just before the
 *   edge plus a full budget just after). Choose a smooth mode below when that
 *   burst matters.
 * - `'sliding'` - sliding-window-counter: weights the previous window by its
 *   remaining overlap, so admission does not jump at the edge.
 * - `'gcra'` - leaky-bucket / GCRA: meters a smooth emission of one token every
 *   `interval / points` ms, tolerating a burst of up to `points`. No window
 *   edge, so no boundary burst.
 *
 * Each mode uses its own Redis key space, so switching modes never reads a
 * foreign-layout bucket.
 */
export type RefillMode = 'window' | 'sliding' | 'gcra';

/**
 * What a custom `keyBy` function may return. `null` and `undefined` both put the
 * call in the injective no-key bucket, separate from every string including
 * `'null'`, `'undefined'`, `'\0'` and `'\0no-key'`.
 */
export type RateLimitKey = string | number | bigint | boolean | null | undefined;

/**
 * The key an admin call addresses. `null` names the shared no-key bucket;
 * `undefined` is refused with a `TypeError` (outside `budget: 'tenant'`, where
 * the key is not read). Pass `keyBy(ws) ?? null` to act on a `keyBy` result.
 */
export type RateLimitAdminKey = string | number | bigint | boolean | null;

/**
 * A limiter keeps its buckets under its own `points`, `interval` and
 * `blockDuration`. Limiters on one client share allowances, bans, `reset` and
 * `clear` only when all three are equal.
 */
export interface RedisRateLimitOptions {
	/** In-memory-only bucket limit. Redis ignores a positive integer and warns once. Invalid values throw at construction. */
	maxBuckets?: number;
	/** In-memory-only eviction sample. Redis ignores a positive integer and warns once. Invalid values throw at construction. */
	evictionSample?: number;
	/** In-memory-only eviction notification. Redis ignores the callback and warns once. Invalid values throw at construction. */
	onEvict?: (evicted: { key: string; banned: boolean }) => void;
	/** Tokens available per interval. Must be a positive integer. */
	points: number;
	/** Refill interval in milliseconds. Must be positive. */
	interval: number;
	/** Auto-ban duration in ms when exhausted. 0 = no ban. @default 0 */
	blockDuration?: number;
	/**
	 * Key extraction mode. @default 'ip'
	 *
	 * In 'ip' mode (the default) the bucket key is `userData.remoteAddress`, which the adapter
	 * resolves from ADDRESS_HEADER / XFF_DEPTH. Behind an address-rewriting proxy (docker
	 * userland-proxy, an L4 load balancer, a non-XFF proxy) with ADDRESS_HEADER unset, every
	 * client arrives as the same gateway address and the per-IP bucket collapses into one shared
	 * global bucket. Set ADDRESS_HEADER (and XFF_DEPTH) so the real client IP is resolved, or pass
	 * an explicit keyBy. The limiter logs a one-shot warning the first time it denies on a
	 * loopback/private key while ADDRESS_HEADER is unset.
	 *
	 * An IPv6 address counts as its /64 network (6to4: /48), as in the adapter's built-in limits.
	 * `consumeKey`, `peekKey`, `reset`, `ban` and `unban` apply the same rule to a key that is an
	 * address. Keys of a `keyBy` function are used as they are.
	 *
	 * In 'connection' mode each WebSocket object gets its own bucket, as in the in-memory limiter,
	 * and the bucket is scoped to the process that owns the socket. Its Redis key carries an
	 * identity drawn once per `createRateLimit` call, so a connection never shares an allowance or
	 * a `blockDuration` ban with a connection of another instance, another worker or another
	 * limiter, whatever number each of them gave it. The key is internal: `reset`, `ban` and
	 * `unban` take a key the app names and do not address a connection bucket, `clear()` removes
	 * connection buckets with the rest, and the bucket of a closed connection or an exited process
	 * expires on its own.
	 *
	 * A function's result is keyed as the in-memory limiter keys it: a number by its string
	 * form, so `42` and `'42'` share a bucket, and `undefined` and `null` in one no-key bucket
	 * kept apart from the strings `'undefined'` and `'null'`. An object, function or symbol
	 * result makes `consume()` and `peek()` reject; join the parts into one string yourself.
	 */
	keyBy?: 'ip' | 'connection' | ((ws: WebSocket<any>) => RateLimitKey);
	/**
	 * Optional per-connection tenant resolver. When set, the bucket key is scoped by
	 * the returned tenant id using the version-2 JSON tuple `[tenantId, key]`, with
	 * `null` for an unscoped connection and `null` in the key slot for the shared
	 * no-key bucket, so two tenants sharing a custom key get independent buckets and
	 * no string key can collide with the no-key bucket. Return null, undefined or an
	 * empty string for an unscoped connection; any other value must be a string
	 * without NUL. When omitted, reads the adapter's frozen connection attribution;
	 * an unattributed connection stays in the unscoped principal key space.
	 */
	tenant?: (ws: WebSocket<any>) => string | null | undefined;
	/**
	 * Per-principal allowance by default, matching the adapter's limiter. 'tenant'
	 * shares one allowance across all principals of a tenant; consume/peek require
	 * a non-empty tenant id from the resolver or adapter attribution. reset/ban/unban
	 * select the tenant's aggregate by their tenant argument and ignore their key.
	 * Budget modes use separate Redis key spaces; clear only affects this limiter.
	 * @default 'principal'
	 */
	budget?: 'principal' | 'tenant';
	/**
	 * Opt-in degraded mode for socket and explicit-key checks: when Redis is unreachable (or the
	 * breaker is open), use an in-process rate limiter with the same
	 * semantics instead of rejecting the promise. `true` reuses the configured
	 * points/interval; the object form sets a tighter per-instance budget
	 * (e.g. `points / instanceCount` keeps the fleet-wide allowance roughly
	 * constant while degraded). Floor state is per process, so N instances
	 * allow up to N times the floor budget in the worst case. Active floor bans
	 * keep their slots. If bans fill the floor, new keys wait for one to expire.
	 * Admin ops that
	 * access storage still reject while the store is down - only the
	 * request-path verdict degrades. When a
	 * metrics registry is configured, floor-decided verdicts count in
	 * `ratelimit_storage_fallbacks_total`. @default false
	 */
	localFloorOnStorageFailure?: boolean | { points?: number; interval?: number };
	/**
	 * Refill algorithm. @default 'window'
	 *
	 * `'window'` is the fixed-window counter;
	 * it admits up to ~2x `points` across a window edge because the whole bucket
	 * refills at once. `'sliding'` (sliding-window-counter) and `'gcra'`
	 * (leaky-bucket / GCRA) remove that boundary burst. See {@link RefillMode}.
	 */
	refill?: RefillMode;
	/**
	 * Tuning for the fleet-wide emergency scale reader. The factor is read
	 * through a lazily-refreshed cache (at most one background GET per
	 * `refreshMs` window, never per check); lower values propagate an
	 * incident clamp faster at the cost of more reads. @default { refreshMs: 1000 }
	 */
	emergency?: { refreshMs?: number };
	/** Prometheus metrics registry. */
	metrics?: MetricsRegistry;
	/** Circuit breaker instance. */
	breaker?: CircuitBreaker;
}

export interface ConsumeResult {
	/** Whether the request was permitted. */
	allowed: boolean;
	/** Tokens left in the bucket (0 if banned or exhausted). */
	remaining: number;
	/** Milliseconds until the bucket refills or the ban expires. */
	resetMs: number;
}

/**
 * Operator surface for the fleet-wide emergency scale: one shared Redis key
 * holding a factor applied to every limiter's budget at check time. `0.2`
 * tightens every limit sharing the Redis to 20% of its configured points
 * within the readers' refresh window (~1s); `2` doubles them; clearing (or
 * TTL expiry) restores neutral. The same factor keeps applying on the
 * in-process floor paths while the store is unreachable.
 */
export interface RateLimitEmergency {
	/**
	 * Apply a factor fleet-wide. Applies a one-hour TTL by default so a
	 * forgotten incident clamp expires on its own; pass `{ ttlMs: 0 }` for a
	 * persistent factor.
	 */
	set(scale: number, opts?: { ttlMs?: number }): Promise<void>;
	/** Restore the neutral factor. */
	clear(): Promise<void>;
	/** Read the currently stored factor (1 when unset). */
	get(): Promise<number>;
}

export interface RedisRateLimiter {
	/** Attempt to consume tokens. */
	consume(ws: WebSocket<any>, cost?: number): Promise<ConsumeResult>;
	/**
	 * Read-only: the verdict a `consume(ws, cost)` WOULD return right now,
	 * without spending, initializing the bucket, starting `blockDuration`, or
	 * moving `ratelimit_allowed_total` / `ratelimit_denied_total`.
	 *
	 * For a "spend only on failure" gate, `consume` when a request fails and
	 * also when `peek` denies, which starts `blockDuration`. Requests that
	 * arrive together all pass `peek` before the first failure is charged;
	 * `consume` up front when that matters.
	 */
	peek(ws: WebSocket<any>, cost?: number): Promise<ConsumeResult>;
	/**
	 * Spend from the same bucket as a socket with this principal and tenant.
	 * Bypasses socket resolvers. Supply a non-empty string key. In tenant
	 * budget mode the key is ignored and the tenant argument is required.
	 */
	consumeKey(key: string, cost?: number, tenant?: string | null): Promise<ConsumeResult>;
	/** Like consumeKey, without spending, creating a bucket or recording a verdict. */
	peekKey(key: string, cost?: number, tenant?: string | null): Promise<ConsumeResult>;
	/**
	 * Clear the bucket for a key (optionally scoped to a tenant). Pass `null` to address
	 * the shared no-key bucket; outside `budget: 'tenant'`, `undefined` rejects with a
	 * `TypeError` and objects, functions or symbols reject with an `Error`. Extra arguments
	 * reject with a `TypeError`.
	 */
	reset(key: RateLimitAdminKey, tenant?: string | null): Promise<void>;
	/**
	 * Clear a user's current and earlier buckets and return the number
	 * removed across versions. Register only limiters keyed by user ID.
	 * The match is literal, even for an IP address with the same spelling.
	 * In tenant-budget mode there is no user-owned bucket;
	 * returns 0 without resetting the shared allowance.
	 */
	purgeUser(tenantId: string | null, userId: string): Promise<number>;
	/**
	 * Manually ban a key (optionally scoped to a tenant). Uses `duration` in ms, or falls
	 * back to `blockDuration`, or defaults to 60 000 ms when `duration` is omitted or
	 * `undefined` (pass `undefined` before `tenant` to use the default duration for a
	 * tenant-scoped ban). When provided, `duration` must be a positive finite number whose
	 * expiry stays within `Number.MAX_SAFE_INTEGER`: non-numbers (including `null` and
	 * strings) reject with a `TypeError` naming only the value kind; `0`, negative numbers,
	 * `NaN`, `Infinity`, and safe-timestamp overflows reject with a `RangeError`. Extra
	 * arguments beyond `(key, duration, tenant)` reject with a `TypeError`. The key follows
	 * the same rules as `reset`: `null` addresses the shared no-key bucket.
	 * Redis validates the deadline on its own clock. When storage is unavailable or
	 * the breaker refuses the call, a deadline that requires this check may instead
	 * reject with the storage or breaker error.
	 * A ban leaves the allowance alone: afterwards a key has what it would have had
	 * without the ban, and a key the limiter has not seen starts with a full allowance.
	 */
	ban(key: RateLimitAdminKey, duration?: number, tenant?: string | null): Promise<void>;
	/**
	 * Remove a ban (optionally scoped to a tenant). The key follows the same rules as
	 * `reset`: `null` addresses the shared no-key bucket, and extra arguments reject with
	 * a `TypeError`.
	 */
	unban(key: RateLimitAdminKey, tenant?: string | null): Promise<void>;
	/** Reset the buckets of this limiter, or only one tenant's when a tenant id is given. */
	clear(tenant?: string | null): Promise<void>;
	/** The fleet-wide emergency scale surface (shared across every limiter on this client). */
	emergency: RateLimitEmergency;
}

/**
 * Create a Redis-backed rate limiter using atomic Lua scripts.
 */
export function createRateLimit(client: RedisClient | RedisClusterClient, options: RedisRateLimitOptions): RedisRateLimiter;

/**
 * Standalone emergency-scale surface for ops scripts that have a Redis
 * client but no limiter instance. Flips the same shared key every limiter
 * reads.
 */
export function createRateLimitEmergency(client: RedisClient | RedisClusterClient): RateLimitEmergency;

/**
 * One dimension of a composite rate limit. Its buckets are kept under its name
 * and its limits, so limiters that name a dimension alike but limit it
 * differently count separately.
 */
export interface CompositeDimension {
	/** Budget per interval for this dimension. Positive integer. */
	points: number;
	/** Refill interval in milliseconds. Positive. */
	interval: number;
	/** Auto-ban duration (ms) when this dimension trips. 0 = no ban. @default 0 */
	blockDuration?: number;
	/**
	 * Key extraction for this dimension. REQUIRED: each dimension must count
	 * along its own axis (account, endpoint, action, ...), so there is no
	 * shared default to silently collapse the composite into one budget.
	 *
	 * A `'connection'` bucket is scoped to the process that owns the socket,
	 * as in `createRateLimit`: its key carries an identity drawn once per
	 * `createCompositeRateLimit` call, so it is never shared with a
	 * connection of another instance, worker or limiter.
	 *
	 * A function's result is keyed as `createRateLimit` keys it: a number by
	 * its string form, so `42` and `'42'` share a bucket, and `undefined` and
	 * `null` in one no-key bucket of the dimension, kept apart from the
	 * strings `'undefined'` and `'null'`. An object, function or symbol result
	 * makes `consume()` and `peek()` reject; join the parts into one string
	 * yourself.
	 */
	keyBy: 'ip' | 'connection' | ((ws: WebSocket<any>) => RateLimitKey);
}

export interface CompositeConsumeResult {
	/** Whether the request was permitted (all dimensions had budget). */
	allowed: boolean;
	/** The dimension that denied (declaration order decides when several would), or null. */
	tripped: string | null;
	/** Post-verdict remaining points per dimension. */
	remaining: Record<string, number>;
	/** Retry-after of the tripped dimension on deny; the soonest refill across dimensions on allow. */
	resetMs: number;
}

export interface CompositeRateLimitOptions {
	/**
	 * The dimensions consulted per check (2 to 8), most-strict-wins: a request
	 * is admitted only when EVERY dimension has budget, and consumes from all
	 * of them atomically or from none.
	 */
	dimensions: Record<string, CompositeDimension>;
	/**
	 * Optional per-connection tenant resolver; scopes every dimension's keys.
	 * Return null, undefined or an empty string for an unscoped connection;
	 * any other value must be a string without NUL or braces.
	 */
	tenant?: (ws: WebSocket<any>) => string | null | undefined;
	/**
	 * Opt-in degraded mode: when the store is unreachable, decide on
	 * in-process buckets mirroring each dimension's own budget with the same
	 * all-or-nothing semantics. Boolean only. @default false
	 */
	localFloorOnStorageFailure?: boolean;
	/** Tuning for the fleet-wide emergency scale reader. @default { refreshMs: 1000 } */
	emergency?: { refreshMs?: number };
	/** Prometheus metrics registry. */
	metrics?: MetricsRegistry;
	/** Circuit breaker instance. */
	breaker?: CircuitBreaker;
}

export interface CompositeRateLimiter {
	/** Consult every dimension atomically; consume from all or none. */
	consume(ws: WebSocket<any>, cost?: number): Promise<CompositeConsumeResult>;
	/**
	 * Read-only multi-dimension check: the verdict a `consume(ws, cost)` WOULD
	 * return without writing to any dimension bucket and without moving any
	 * counter. Same result shape as `consume`; the tripped dimension is reported
	 * without consuming.
	 */
	peek(ws: WebSocket<any>, cost?: number): Promise<CompositeConsumeResult>;
	/**
	 * Clear one dimension bucket. Pass `null` to address the dimension's shared no-key
	 * bucket; `undefined` rejects with a `TypeError` and objects, functions or symbols
	 * reject with an `Error`. Extra arguments reject with a `TypeError`.
	 */
	reset(dimension: string, key: RateLimitAdminKey, tenant?: string | null): Promise<void>;
	/**
	 * Ban one key on one dimension (optionally scoped to a tenant). Uses `duration` in ms,
	 * or falls back to the dimension's `blockDuration`, or defaults to 60 000 ms when
	 * `duration` is omitted or `undefined`. When provided, `duration` must be a positive
	 * finite number whose expiry stays within `Number.MAX_SAFE_INTEGER`: non-numbers
	 * (including `null` and strings) reject with a `TypeError` naming only the value kind;
	 * `0`, negative numbers, `NaN`, `Infinity`, and safe-timestamp overflows reject with a
	 * `RangeError`. Extra arguments beyond `(dimension, key, duration, tenant)` reject with
	 * a `TypeError`. The key follows the same rules as `reset`.
	 * Redis validates the deadline on its own clock. When storage is unavailable or
	 * the breaker refuses the call, a deadline that requires this check may instead
	 * reject with the storage or breaker error.
	 * A ban leaves the allowance alone: afterwards a key has what it would have had
	 * without the ban, and a key the limiter has not seen starts with a full allowance.
	 */
	ban(dimension: string, key: RateLimitAdminKey, duration?: number, tenant?: string | null): Promise<void>;
	/**
	 * Lift a ban on one dimension bucket. The key follows the same rules as `reset`:
	 * `null` addresses the dimension's shared no-key bucket, and extra arguments reject
	 * with a `TypeError`.
	 */
	unban(dimension: string, key: RateLimitAdminKey, tenant?: string | null): Promise<void>;
	/** Clear the buckets of this limiter's dimensions, for one tenant or for all of them. */
	clear(tenant?: string | null): Promise<void>;
	/** The fleet-wide emergency scale surface (the same shared key the single-dimension limiter reads). */
	emergency: RateLimitEmergency;
}

/**
 * Create a composite multi-dimension rate limiter: several budgets, one
 * atomic verdict. On Redis Cluster every dimension key for a check shares
 * one hash tag (per tenant), so a tenant's composite buckets concentrate on
 * one shard - the standard trade for atomic multi-scope limiting.
 */
export function createCompositeRateLimit(client: RedisClient | RedisClusterClient, options: CompositeRateLimitOptions): CompositeRateLimiter;
