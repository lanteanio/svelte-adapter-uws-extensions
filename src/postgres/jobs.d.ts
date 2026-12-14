import type { PostgresStoreReadiness, PostgresStoreStatus } from './index.js';
import type { PgClient } from './index.js';
import type { MetricsRegistry } from '../prometheus/index.js';
import type { CircuitBreaker } from '../shared/breaker.js';
import type { TraceContext, TracePlatform } from '../shared/trace-context.js';

export type JobTracePlatform = TracePlatform;

export interface JobQueueOptions {
	/** Table name. @default 'svti_jobs' */
	table?: string;
	/** Apply the versioned schema migrations automatically through a session-capable connection; false only validates the schema read-only on ready(). @default true */
	autoMigrate?: boolean;
	/**
	 * Default ms a claim is held before another worker can re-claim
	 * the job (positive number at most 315360000000). Per-call override via
	 * `claim(queue, { visibilityTimeoutMs })`.
	 * @default 30000
	 */
	visibilityTimeout?: number;
	/** Maximum UTF-8 bytes of one JSON payload. @default 262144 */
	maxPayloadBytes?: number;
	/** Maximum claims per newly enqueued row. Exhausted rows stay in PostgreSQL. @default 10 */
	maxAttempts?: number;
	/**
	 * Map queue names to bounded Prometheus label values for `jobs_*_total{queue}`.
	 * Defaults to the raw queue name (identity) so static queues keep their exact labels.
	 * Throwing or non-string/empty returns fall back to `'other'`.
	 */
	mapQueue?: (queue: string) => string;
	/** Prometheus metrics registry. */
	metrics?: MetricsRegistry;
	/** Circuit breaker instance. */
	breaker?: CircuitBreaker;
}

/**
 * Ownership of one claimed job: the id and the token its claim wrote. A job
 * returned by `claim()` is one; pass it to `complete`, `fail` and `extend`.
 */
export interface JobClaim {
	id: JobIdInput;
	/** Opaque token of this claim. Every claim of the row writes a new one. */
	claimToken: string;
}

export interface Job extends JobClaim {
	id: string | number;
	queue: string;
	payload: unknown;
	/**
	 * The originating request id captured at enqueue() time. Persists on
	 * the row so the handler can correlate logs back to the originating
	 * request. `null` when the job was enqueued outside a request context.
	 */
	requestId: string | null;
	/** Restored W3C context captured when the job was enqueued. */
	traceContext: TraceContext | null;
	attempts: number;
	created_at: Date;
}

export interface ClaimOptions {
	/**
	 * Max number of jobs to return. Bounded at 1000 - the same handle limit
	 * `complete` / `fail` / `extend` enforce, so a larger batch could only
	 * expire and be redelivered. Values above it throw.
	 * @default 1
	 */
	batchSize?: number;
	/** Override the default visibility timeout (positive number in ms, at most 315360000000). */
	visibilityTimeoutMs?: number;
}

export interface EnqueueOptions {
	/**
	 * Request id to persist on the row so the worker can correlate logs
	 * back to the originating request. Takes precedence over
	 * `platform.requestId` when both are provided.
	 */
	requestId?: string;
	/**
	 * Explicit W3C context to persist, for instance a claimed job's
	 * `traceContext` when a worker enqueues follow-up work. `null` (or an
	 * invalid context) opts this job out of tracing: nothing is persisted and
	 * no producer operation runs.
	 */
	traceContext?: TraceContext | null;
	/**
	 * Convenience for callers inside a request handler: when `platform` is
	 * passed, `platform.requestId` is captured automatically, and its live
	 * trace context is persisted unless `traceContext` is given.
	 */
	platform?: JobTracePlatform;
}

/** Exact job-id input. Numbers must be safe integers; use string/bigint above 2^53. */
export type JobIdInput = string | number | bigint;

export interface JobQueue extends PostgresStoreReadiness {
	recheck(): Promise<PostgresStoreStatus>;
	/** Insert a job; returns the job id. */
	enqueue(queue: string, payload: unknown, opts?: EnqueueOptions): Promise<string | number>;

	/**
	 * Atomically claim up to `batchSize` jobs from the named queue
	 * via `SELECT ... FOR UPDATE SKIP LOCKED`. Increments `attempts`
	 * and writes a new `claimToken` on each claimed row. Concurrent
	 * claimers see disjoint subsets.
	 */
	claim(queue: string, opts?: ClaimOptions): Promise<Job[]>;

	/**
	 * Delete the claimed job(s). Use after successful processing.
	 * Resolves the number of rows deleted: a handle whose job was
	 * released or claimed again since changes nothing. Bare ids throw.
	 */
	complete(claimOrClaims: JobClaim | JobClaim[]): Promise<number>;

	/**
	 * Release the claim so another worker can re-claim. Use after a
	 * recoverable processing failure when the caller wants the job
	 * to retry. Resolves the number of rows released; a handle whose
	 * job was released or claimed again since changes nothing.
	 */
	fail(claimOrClaims: JobClaim | JobClaim[]): Promise<number>;

	/**
	 * Give jobs that need more time a visibility deadline `additionalMs`
	 * past the later of their current deadline and the time the statement
	 * reads the row. Resolves the number of claims extended; each extended
	 * job is held until at least `additionalMs` past the moment the
	 * statement read its row, though a statement that waited longer than
	 * `additionalMs` for another transaction's row lock can resolve with
	 * the new deadline already past. `0` means the job was completed,
	 * released or claimed again since this claim, so work that depends on
	 * holding it should stop.
	 */
	extend(claimOrClaims: JobClaim | JobClaim[], additionalMs: number): Promise<number>;

	/** Count of claimable (unclaimed or visibility-expired, non-exhausted) jobs in `queue`, or across all queues if omitted. */
	pending(queue?: string): Promise<number>;

	/** Delete all jobs in `queue`, or across all queues if omitted. */
	clear(queue?: string): Promise<void>;

	/** Stop background metrics sampling and release claim observation timers. */
	destroy(): void;
}

/**
 * Create a Postgres-backed `SELECT ... FOR UPDATE SKIP LOCKED` job
 * queue. Works on vanilla Postgres 16+; no extensions required.
 *
 * Pairs with `createTaskRunner` as the lighter "ingest event,
 * defer work" producer.
 */
export function createJobQueue(client: PgClient, options?: JobQueueOptions): JobQueue;
