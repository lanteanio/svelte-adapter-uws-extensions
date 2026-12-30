import type { RedisClient, RedisClusterClient } from './index.js';
import type { MetricsRegistry } from '../prometheus/index.js';
import type { CircuitBreaker } from '../shared/breaker.js';

/** TTL options and per-call result TTLs have a maximum of 2251799813685 seconds. */
export interface RedisIdempotencyOptions {
	/** Prefix prepended (after the client keyPrefix) to every key. @default 'idem:' */
	keyPrefix?: string;
	/** Result cache lifetime in seconds. @default 172800 (48 hours) */
	ttlSeconds?: number;
	/** Pending-slot lifetime in seconds (anti-deadlock for crashed owners). @default 60 */
	acquireTtl?: number;
	/** Prometheus metrics registry. */
	metrics?: MetricsRegistry;
	/** Circuit breaker instance. */
	breaker?: CircuitBreaker;
	/** Cap on the JSON-encoded byte length of a committed result; `commit()` rejects with `IdempotencyResultTooLargeError` past this. `Infinity` disables. @default 262144 (256 KB) */
	maxResultBytes?: number;
}

export interface IdempotencySlotAcquired {
	acquired: true;
	/** Suggested delay before the first and each subsequent renewal, in milliseconds. */
	readonly renewAfterMs: number;
	/** Extend this pending claim. False means it expired, was erased or is no longer pending. */
	renew(): Promise<boolean>;
	/**
	 * Store the result and start the long TTL. After a size or encoding
	 * refusal, a smaller result requires a live claim. Erased or replaced
	 * claims reject with `IdempotencyLeaseLostError`. PostgreSQL can accept
	 * a first commit after expiry if the same pending row still exists.
	 */
	commit(result: unknown): Promise<void>;
	/**
	 * Release the slot so retries may re-execute. Call on error paths. A no-op
	 * (never throws) if the lease was already lost to a successor.
	 */
	abort(): Promise<void>;
}

export interface IdempotencySlotPending {
	acquired: false;
	pending: true;
}

export interface IdempotencySlotResult<T = unknown> {
	acquired: false;
	result: T;
}

export type IdempotencySlot<T = unknown> =
	| IdempotencySlotAcquired
	| IdempotencySlotPending
	| IdempotencySlotResult<T>;

/**
 * Thrown by `commit(result)` when the JSON-encoded result exceeds the
 * store's `maxResultBytes` cap. Cross-backend (Redis + Postgres); catch on
 * `err.code === 'IDEMPOTENCY_RESULT_TOO_LARGE'` regardless of backend.
 */
export class IdempotencyResultTooLargeError extends Error {
	name: 'IdempotencyResultTooLargeError';
	code: 'IDEMPOTENCY_RESULT_TOO_LARGE';
	/** Actual JSON-encoded byte length of the result. */
	bytes: number;
	/** Configured cap. */
	maxBytes: number;
	constructor(bytes: number, maxBytes: number);
}

/**
 * Thrown when an acquisition is revoked before its handle is returned, or by
 * `commit(result)` after its pending lease expired, was erased or was replaced.
 * Cross-backend (Redis + Postgres); catch on
 * `err.code === 'IDEMPOTENCY_LEASE_LOST'` regardless of backend. `abort()`
 * never throws on lease loss - it is a silent no-op.
 */
export class IdempotencyLeaseLostError extends Error {
	name: 'IdempotencyLeaseLostError';
	code: 'IDEMPOTENCY_LEASE_LOST';
	/** The idempotency key whose lease was lost. */
	key: string;
	constructor(key: string);
}

export interface RedisIdempotencyStore {
	/**
	 * Try to claim ownership of a key. Returns one of three slot shapes. The
	 * optional `meta` registers pending ownership for `live.forget` right-to-
	 * erasure (the realtime idempotent wrapper supplies it). Registration errors
	 * reject acquisition; a concurrent erasure can reject with IDEMPOTENCY_LEASE_LOST.
	 * Keys beginning with byuser: are reserved for the erasure index and rejected.
	 * ttlSec overrides the store default. Zero caches nothing: concurrent callers
	 * that also pass zero to this store instance wait for the running owner (at
	 * most acquireTtl) and receive its committed result, or pending when it does
	 * not commit; if the owner's own acquire fails, one waiter acquires the slot
	 * for the others, and a waiter rejects with the error of the second failed
	 * acquire it waits through. A caller on another instance or worker sees
	 * pending and can acquire again once the owner releases the slot. Must be a
	 * non-negative integer.
	 */
	acquire<T = unknown>(key: string, ttlSec?: number, meta?: { user?: string | number | bigint; tenant?: string | null }): Promise<IdempotencySlot<T>>;
	/** Drop a single cached result. Keys beginning with byuser: are reserved and rejected. */
	purge(key: string): Promise<void>;
	/** Revoke pending owners and erase their cached results. `null` is the untenanted scope; `undefined` and an empty string throw a TypeError. Rejects incomplete erasure for retry. */
	purgeUser(tenantId: string | null, userId: string): Promise<number>;
	/** Drop every key under this store's prefix. */
	clear(): Promise<void>;
	/**
	 * Symmetry with the Postgres idempotency store. The Redis backend
	 * has no DDL to run, so this resolves immediately. Provided so
	 * callers can write generic boot code: `await store.ready()`
	 * regardless of which backend is wired.
	 */
	ready(): Promise<void>;
}

/**
 * Create a Redis-backed idempotency store. Caches the outcome of an
 * effectful operation so retries within `ttlSeconds` return the original result
 * rather than re-executing.
 */
export function createIdempotencyStore(
	client: RedisClient | RedisClusterClient,
	options?: RedisIdempotencyOptions
): RedisIdempotencyStore;
