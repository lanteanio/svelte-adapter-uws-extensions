import type { PostgresStoreReadiness, PostgresStoreStatus, PostgresSweepFailure } from './index.js';
import type { PgClient } from './index.js';
import type { MetricsRegistry } from '../prometheus/index.js';
import type { CircuitBreaker } from '../shared/breaker.js';
import type { IdempotencySlot } from '../redis/idempotency.js';

export interface PgIdempotencyOptions {
	/** Table name. Must match `[a-zA-Z_][a-zA-Z0-9_]*`. @default 'svti_idempotency' */
	table?: string;
	/** Result cache lifetime in seconds (positive integer at most 2251799813685). @default 172800 (48 hours) */
	ttlSeconds?: number;
	/** Pending-slot lifetime in seconds (anti-deadlock for crashed owners; positive integer at most 2251799813685). @default 60 */
	acquireTtl?: number;
	/** Apply the versioned schema migrations automatically through a session-capable connection; false only validates the schema read-only on ready(). @default true */
	autoMigrate?: boolean;
	/** Maximum jitter delay between bounded maintenance passes, in ms. 0 disables; integer up to 2147483647. @default 60000 */
	cleanupInterval?: number;
	/** Prometheus metrics registry. */
	metrics?: MetricsRegistry;
	/** Circuit breaker instance. */
	breaker?: CircuitBreaker;
	/** Cap on the JSON-encoded byte length of a committed result; `commit()` rejects with `IdempotencyResultTooLargeError` past this. `Infinity` disables. @default 262144 (256 KB) */
	maxResultBytes?: number;
}

export interface PgIdempotencyStore extends PostgresStoreReadiness {
	recheck(): Promise<PostgresStoreStatus>;
	/**
	 * Try to claim ownership of an idempotency key. Returns one of three slot
	 * shapes. The optional `meta` records the committing user (denormalized into
	 * user_id/tenant_id columns) for `live.forget` right-to-erasure.
	 */
	/** ttlSec overrides the store default. Zero caches nothing: concurrent callers that also pass zero to this store instance wait for the running owner (at most acquireTtl) and receive its committed result, or pending when it does not commit; if the owner's own acquire fails, one waiter acquires the slot for the others, and a waiter rejects with the error of the second failed acquire it waits through. A caller on another instance or worker sees pending and can acquire again once the owner releases the slot. Must be a non-negative integer at most 2251799813685. */
	acquire<T = unknown>(idempotencyKey: string, ttlSec?: number, meta?: { user?: string | number | bigint; tenant?: string | null }): Promise<IdempotencySlot<T>>;
	/** Drop a single cached result. */
	purge(idempotencyKey: string): Promise<void>;
	/** Delete every row acquired with this user and tenant. `null` is the untenanted scope; `undefined` and an empty string throw a TypeError. */
	purgeUser(tenantId: string | null, userId: string): Promise<number>;
	/** Drop every row in the store's table. */
	clear(): Promise<void>;
	/** Await automatic migration, or read-only schema validation with autoMigrate: false. */
	ready(): Promise<void>;
	/** Latest cleanup failure while its sweep is failing. A successful pass removes the entry. */
	sweepFailures(): Partial<Record<'cleanup', PostgresSweepFailure>>;
	/** Stop the cleanup timer (call on shutdown if not relying on autoShutdown). */
	destroy(): void;
}

/**
 * Create a Postgres-backed idempotency store. Same contract as the Redis
 * backend, durable on disk.
 */
export function createIdempotencyStore(
	client: PgClient,
	options?: PgIdempotencyOptions
): PgIdempotencyStore;

/**
 * Re-exported cross-backend errors:
 * - `IdempotencyResultTooLargeError` - `commit(result)` rejects when the
 *   JSON-encoded result exceeds `maxResultBytes`
 *   (`err.code === 'IDEMPOTENCY_RESULT_TOO_LARGE'`).
 * - `IdempotencyLeaseLostError` - `commit(result)` rejects when the owner's
 *   `acquireTtl` expired and a successor re-acquired the key first
 *   (`err.code === 'IDEMPOTENCY_LEASE_LOST'`).
 * Both are identical across the Redis and Postgres backends.
 */
export { IdempotencyResultTooLargeError, IdempotencyLeaseLostError } from '../redis/idempotency.js';
