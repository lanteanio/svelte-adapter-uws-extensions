import type { PostgresStoreReadiness, PostgresStoreStatus, PostgresSweepFailure } from './index.js';
import type { PgClient } from './index.js';
import type { MetricsRegistry } from '../prometheus/index.js';
import type { CircuitBreaker } from '../shared/breaker.js';
import type { FenceProvider, TaskFenceProvider } from '../redis/fence.js';
import type { RedisIdempotencyStore } from '../redis/idempotency.js';
import type { PgIdempotencyStore } from './idempotency.js';
import type { TraceContext, TracePlatform } from '../shared/trace-context.js';
import type { ForgetIdentity } from '../shared/forget-identity.js';

export type { ForgetIdentity };

export type TaskTracePlatform = TracePlatform;

export type TaskStatus = 'pending' | 'running' | 'committed' | 'failed';

/**
 * Stored task error. The default `list()` and `onStateChange` views return the
 * name, message, string or finite numeric `code`, and boolean status flags
 * (`truncated`, `unserialisable`). Opting in with `includeStack: true` (on
 * `list()` or on the runner for `onStateChange`) also exposes the stored stack
 * and any saved cause.
 */
export interface TaskError {
	name: string;
	message: string;
	stack?: string;
	code?: unknown;
	/** Present only when `serializeErrorCause: true`. */
	cause?: unknown;
	/**
	 * Set when the error exceeded the payload cap and was reduced to fit.
	 * `stack` and `cause` are dropped and `message` is clipped; past the cap
	 * even then, `message` is replaced with a note that it was discarded.
	 * Failing to record the row at all would leave the task `running` under
	 * a live fence, so the terminal write always succeeds.
	 */
	truncated?: boolean;
	/**
	 * Set when the error could not be JSON-encoded at all - a BigInt or
	 * circular `code`, a throwing accessor. `name`, `message` and a
	 * stringified `code` are preserved where they could be read.
	 */
	unserialisable?: boolean;
}

export interface TaskRow {
	id: string;
	name: string;
	input: unknown;
	status: TaskStatus;
	result: unknown;
	error: TaskError | null;
	attempts: number;
	requestId: string | null;
	/** Restored W3C context captured with the durable task row. */
	traceContext: TraceContext | null;
	createdAt: Date;
	updatedAt: Date;
	fenceExpiresAt: Date;
}

export interface TaskCounts {
	pending: number;
	running: number;
	committed: number;
	failed: number;
	total: number;
}

export interface TaskStateChangeEvent {
	taskId: string;
	name: string;
	/** `null` for the initial insert (the row didn't exist before). */
	oldStatus: 'pending' | 'running' | null;
	newStatus: TaskStatus;
	/** 0 for `pending` rows, 1+ for `running` and terminal. */
	attempt: number;
	requestId: string | null;
	/** Durable context associated with this transition. */
	traceContext: TraceContext | null;
	/** Present when `newStatus === 'committed'`. */
	result?: unknown;
	/** Present when `newStatus === 'failed'`. Returns the summary view by default; set `includeStack: true` on `TaskRunnerOptions` for `stack` and any saved `cause`. */
	error?: TaskError;
}

export interface TaskRunnerOptions<F extends TaskFenceProvider = FenceProvider> {
	/** Table name. Must match `[a-zA-Z_][a-zA-Z0-9_]*`. @default 'svti_tasks' */
	table?: string;
	/** Optional cache for committed run() results. enqueue() does not consult this store. */
	idempotency?: RedisIdempotencyStore | PgIdempotencyStore;
	/** Optional external fence provider (e.g. createRedisFence). Pairs with the Postgres heartbeat for force-takeover detection. */
	fence?: F;
	/**
	 * Local-worker callback fired AFTER each state-machine transition
	 * commits. Use for UI dashboards, metrics, structured logs, webhooks
	 * - anything the runner already knows about that today requires
	 * polling or wiring `postgres/notify`.
	 *
	 * Errors thrown from the callback (or rejected promises) are caught
	 * and logged; they do NOT roll back the state machine. Listeners
	 * never block the runner - async listeners are fired-and-forgotten.
	 *
	 * Cluster-wide fan-out is a separate concern: this callback fires on
	 * the worker that performed the transition. Use `postgres/notify`
	 * if every instance needs to react.
	 *
	 * Fired on:
	 * - `null -> pending` (after `enqueue` inserts the row)
	 * - `null -> running` (after `run` inserts the first attempt)
	 * - `pending -> running` (dispatch sweep claims the row)
	 * - `running -> pending` (runner returns an unstarted dispatch claim)
	 * - `running -> running` (retry rearm or recovery increments `attempt`, returning an unstarted attempt decrements it)
	 * - `running -> committed` (handler succeeded)
	 * - `running -> failed` (handler errored past `retry.maxAttempts`)
	 */
	onStateChange?(event: TaskStateChangeEvent): void | Promise<void>;
	/** Per-attempt fence lifetime in seconds. Heartbeat extends it while the handler is running. @default 60 */
	fenceTtl?: number;
	/** Positive integer milliseconds between coalesced fence heartbeats, below fenceTtl * 1000 and at most 2147483647. Zero uses the default. Slow renewals cannot overlap; a missed safety deadline aborts the handler. @default fenceTtl * 1000 / 3 */
	heartbeatInterval?: number;
	/** ms between recovery sweeps for locally registered names. 0 disables. @default 30000 */
	recoveryInterval?: number;
	/** Max rows reclaimed per sweep. @default 10 */
	recoveryBatchSize?: number;
	/** ms between dispatch sweeps for locally registered names enqueued via enqueue(). 0 disables. @default 5000 */
	dispatchInterval?: number;
	/** Max pending rows claimed per dispatch sweep. @default 10 */
	dispatchBatchSize?: number;
	/** ms between row reads while await() polls for the terminal state. @default 500 */
	awaitPollInterval?: number;
	/** ms after which await() rejects if the task is still not terminal. 0 = no timeout. @default 60000 */
	awaitTimeout?: number;
	/** Maximum jitter delay between bounded maintenance passes, in ms. 0 disables; integer up to 2147483647. @default 3600000 */
	cleanupInterval?: number;
	/** Seconds to keep terminal rows (committed/failed) before deletion. @default 604800 (7 days) */
	rowTtl?: number;
	/** Apply the versioned schema migrations automatically through a session-capable connection; false only validates the schema read-only on ready(). @default true */
	autoMigrate?: boolean;
	/**
	 * Byte ceiling on an encoded task `input` and `result`, and the point at
	 * which a persisted error is truncated to fit.
	 *
	 * Worth setting deliberately, because the two sides fail differently. An
	 * oversized INPUT is refused at `enqueue` / `run`, before anything has
	 * happened. An oversized RESULT is terminal and NOT retried - the result
	 * is deterministic, so a retry would produce the same bytes and the row
	 * would be reclaimed once per fence expiry forever - but by then the
	 * handler has run and its side effects have landed. A task that returns a
	 * report or an export can pass the 256KB default on a large run while an
	 * ordinary run of the same task does not.
	 *
	 * Raise it, or return a reference (an object key, a row id) and keep the
	 * bytes out of the task row.
	 *
	 * The minimum is 80 bytes, which is the smallest terminal error shape;
	 * lower values cannot both record a failed row and honour the ceiling.
	 *
	 * @default 262144 (256KB)
	 */
	maxPayloadBytes?: number;
	/** Maximum queued rows in this table. Defaults to 100000. Infinity disables the limit. */
	maxPending?: number;
	/** Maximum queued rows per trusted tenant, with one shared bucket for unstamped rows. Defaults to Infinity. */
	maxPendingPerTenant?: number;
	/** Maximum queued rows per trusted tenant and user pair. Defaults to Infinity. */
	maxPendingPerUser?: number;
	/** Maximum UTF-8 bytes of pending task inputs. Defaults to 268435456. */
	maxPendingBytes?: number;
	/**
	 * Persist `error.cause` alongside name/message/stack/code on a failed
	 * task. Off by default: handlers routinely attach config-bearing causes
	 * and a stored cause is exposed by `await()`, `list({ includeStack: true })`,
	 * and `onStateChange` when `includeStack: true` is set on the runner.
	 * @default false
	 */
	serializeErrorCause?: boolean;
	/**
	 * Include the stored error `stack` (and any saved `cause` when
	 * `serializeErrorCause: true`) in `onStateChange` failure events. Off by
	 * default so dashboard listeners receive the same summary shape as
	 * `list()` (`name`, `message`, string or finite numeric `code`, and boolean
	 * status flags). Does not change the default for `list()`, which takes its
	 * own per-call `includeStack` option.
	 * @default false
	 */
	includeStack?: boolean;
	/**
	 * Right-to-erasure: extract the enqueuing user's id from a task's input at
	 * insert time into a `user_id` column so `live.forget` can `DELETE WHERE
	 * user_id`. A finite number or bigint counts as its text; `null`,
	 * `undefined` and `''` mean no user. Without it, task rows are not
	 * user-purgeable.
	 */
	forgetUserId?: (input: unknown, name: string) => string | number | bigint | null | undefined;
	/**
	 * Tenant-qualified alternative to `forgetUserId`; configuring both throws.
	 * Returns the exact `{ tenantId, userId }` that owns a task (`tenantId` is
	 * server-trusted: 1 to 64 characters of `[a-zA-Z0-9_.:-]`, or `null` for the
	 * untenanted scope), or `null` / `undefined` for an unattributed task.
	 * Extracted once before the row is inserted and stored as
	 * `identity_version = 1` with `tenant_id` and `user_id`; retries, recovery
	 * and cleanup keep the stamp. A throwing or malformed extractor rejects
	 * `run` / `enqueue` before any row is written.
	 *
	 * Pending tasks are dispatched fairly across tenants: each sweep takes the
	 * oldest row of every tenant with pending work before a second row of any
	 * tenant. Rows written without this option form one further scope.
	 */
	forgetIdentity?: (input: unknown, name: string) => ForgetIdentity | null | undefined;
	/** Prometheus metrics registry. */
	metrics?: MetricsRegistry;
	/**
	 * Map task names to bounded Prometheus label values for `tasks_*_total{name}`.
	 * Defaults to the raw task name (identity) so registered tasks and producer-only
	 * web tiers keep their exact labels. Throwing or non-string/empty returns fall
	 * back to `'other'`.
	 */
	mapTask?: (name: string) => string;
	/** Circuit breaker instance. */
	breaker?: CircuitBreaker;
	/**
	 * Default structural adapter Platform surface for background dispatch,
	 * recovery spans, and request/trace context fallback.
	 */
	platform?: TaskTracePlatform;
}

export interface TaskHandlerContext<TInput = unknown> {
	/** The input passed to run(). */
	input: TInput;
	/** Stable retry key. Forward to external services so they de-duplicate too. */
	idempotencyKey: string | undefined;
	/**
	 * The originating request id captured at run() / enqueue() time. Persists
	 * on the row so a handler running on a different worker thread or
	 * instance (recovery sweep, dispatch claim) can correlate logs back to
	 * the originating WS / HTTP request. `null` when the task was started
	 * outside a request context (cron, direct invocation, recovery without
	 * an upstream).
	 */
	requestId: string | null;
	/** Restored context active for this handler attempt. */
	traceContext: TraceContext | null;
	/** This attempt's fence UUID. Read-only. */
	fence: string;
	/** Aborts when the fence is lost (recovery loop took over mid-run). */
	signal: AbortSignal;
	/** 1-based attempt counter. */
	attempt: number;
}

export interface TaskRetryPolicy {
	/** Total attempts including the first try. Must be >= 1. */
	maxAttempts: number;
	/** ms to wait before the next attempt. @default exponential 2^(attempt-1) capped at 60s */
	backoff?: (attempt: number, err: unknown) => number;
	/** Predicate; return false to skip retries for a given error. */
	on?: (err: unknown) => boolean;
}

/**
 * Run the handler in a worker thread instead of the main thread.
 *
 * The handler must live in a separate file whose default export is the
 * handler function. The worker file boots its own database/Redis clients
 * since native connection pools cannot be shared across threads. Use this
 * for CPU-bound work (image resize, hashing, large JSON.parse) that would
 * otherwise block the event loop.
 */
export interface TaskWorkerOption {
	/**
	 * A file: URL or its file:// href. Default-export the handler from that file.
	 * A server build does not include the file. `pathToFileURL('workers/resize.js')`
	 * names it from the working directory, in development and in production.
	 */
	path: URL | string;
	/** Internally bounded to size + 256 admitted jobs and 8 MiB of input reservations (or maxPayloadBytes if larger); queued execution expires after 30 seconds. */
	pool?: {
		/** Max worker threads spawned for this task. @default 1 */
		size?: number;
		/** ms after which an idle worker is terminated. @default 30000 (0 keeps workers forever) */
		idleTimeout?: number;
	};
}

export interface TaskRegistrationOptions {
	retry?: TaskRetryPolicy;
	/**
	 * Run the handler in a worker thread. When provided, the `handler`
	 * argument to `register` must be null/undefined (the actual handler
	 * lives in the worker file).
	 *
	 * Shorthand: pass a URL or string directly instead of `{ path }`.
	 */
	worker?: URL | string | TaskWorkerOption;
}

/** A durable enqueue receipt. */
export interface TaskEnqueueReceipt {
	taskId: string;
	/** Database epoch milliseconds after which the receipt no longer deduplicates. */
	dedupExpiresAt: number;
}

export interface TaskEnqueueOnceOptions<TInput = unknown> extends TaskRunOptions<TInput> {
	/** Trusted server-side tenant; null is the untenanted scope, distinct from every string. */
	tenantId: string | null;
	/** Non-empty, at most 256 characters. */
	idempotencyKey: string;
	/** Receipt lifetime from its first insertion, a positive integer of at most 30 days. @default 86400000 */
	dedupTtlMs?: number;
}

export interface TaskEnqueueReceiptQuery {
	tenantId: string | null;
	idempotencyKey: string;
}

export interface TaskRunOptions<TInput = unknown> {
	/** JSON-serialisable input. Defaults to null. */
	input?: TInput;
	/** run() uses this for result caching when an idempotency store is configured.
	 * enqueue() persists and forwards it to the handler without deduplicating submissions. */
	idempotencyKey?: string;
	/**
	 * Request id to persist on the task row, exposed to the handler as
	 * `ctx.requestId`. Takes precedence over `platform.requestId` when both
	 * are provided.
	 */
	requestId?: string;
	/**
	 * Explicit W3C context to persist and run under. `null` (or an invalid
	 * context) opts the call out of tracing: nothing is persisted and no
	 * producer or consumer operation runs.
	 */
	traceContext?: TraceContext | null;
	/**
	 * Convenience for callers inside a request handler: when `platform` is
	 * passed, `platform.requestId` is captured automatically, and its live
	 * trace context is used unless `traceContext` is given. Pass the
	 * `event.platform` from your SvelteKit handler. The request id is
	 * ignored if `requestId` is also set.
	 */
	platform?: TaskTracePlatform;
}

export interface TaskAwaitOptions {
	/** Override the runner-level awaitPollInterval (ms). */
	pollInterval?: number;
	/** Override the runner-level awaitTimeout (ms). 0 = no timeout. */
	timeout?: number;
}

export interface TaskRunner extends PostgresStoreReadiness {
	recheck(): Promise<PostgresStoreStatus>;
	/** Latest failure for each affected sweep. A complete successful pass removes its entry. */
	sweepFailures(): Partial<Record<'dispatch' | 'recovery' | 'cleanup', PostgresSweepFailure>>;
	/**
	 * Register a task handler. Throws if the name is taken or invalid.
	 *
	 * Default execution: the handler runs in the current process and
	 * shares its scope (database clients, in-memory state). Pass
	 * `options.worker` to run the handler in a worker thread; the handler
	 * argument must then be null/undefined and the actual handler lives
	 * in the worker file.
	 */
	register<TInput = unknown, TResult = unknown>(
		name: string,
		handler: ((ctx: TaskHandlerContext<TInput>) => Promise<TResult>) | null | undefined,
		options?: TaskRegistrationOptions
	): void;

	/**
	 * Run a registered task inline. Awaits the handler's result. The
	 * current process is the worker; if it dies the recovery sweep on
	 * a live instance with that handler registered reclaims the row and re-drives it.
	 *
	 * Rejects with `code: 'TASK_NOT_FOUND'`, `taskId` and `taskName` when the
	 * row was deleted in the meantime, for example by `purgeUser()`. The
	 * outcome is discarded, and the handler may already have done its work.
	 */
	run<TResult = unknown>(name: string, options: TaskRunOptions): Promise<TResult>;

	/**
	 * Enqueue a task without running it inline. Returns the taskId. The
	 * dispatch sweep on an instance with that name registered picks up the
	 * row and runs the handler in the background. Pair with `await(taskId)` to block on
	 * completion, or fire-and-forget for jobs whose result no caller is
	 * waiting on. Every call inserts a fresh row and returns a new taskId, even
	 * when idempotencyKey repeats or an idempotency store is configured. The
	 * key is persisted and forwarded to the handler for downstream use only.
	 * A lost insert reply can leave an unknown outcome; retrying may duplicate work.
	 */
	enqueue(name: string, options: TaskRunOptions): Promise<string>;

	/**
	 * Enqueue at most one task per tenant, task name and idempotency key while
	 * its receipt is live. One statement inserts the pending task row and its
	 * receipt, or neither. A retry with the same input bytes and erasure owner
	 * returns the original receipt, whose expiry it never extends; different
	 * input or owner rejects with `TaskEnqueueConflictError`. An expired
	 * receipt is replaced by a new task. A lost reply that the primary cannot
	 * settle rejects with `TaskEnqueueOutcomeUnknownError`: retry the same
	 * submission or look up its receipt. The handler still receives the key
	 * and may run more than once; this deduplicates submissions, not effects.
	 */
	enqueueOnce(name: string, options: TaskEnqueueOnceOptions): Promise<TaskEnqueueReceipt>;

	/** Cluster-wide queue depth, retained input bytes and age of the oldest pending task in seconds. */
	pendingStats(): Promise<{ pending: number; inputBytes: number; oldestAgeSeconds: number }>;

	/**
	 * Read the live receipt for a tenant, task name and idempotency key from
	 * the primary. Resolves null when none is visible, including after expiry
	 * or erasure; null does not rule out a submission still in flight.
	 */
	lookupEnqueueReceipt(name: string, query: TaskEnqueueReceiptQuery): Promise<TaskEnqueueReceipt | null>;

	/**
	 * Block until the given task reaches a terminal status. Returns the
	 * committed result, throws the stored error, or rejects with a
	 * timeout error if the task is still pending/running past the
	 * configured awaitTimeout (`TASK_AWAIT_TIMEOUT`). A missing row throws
	 * `TASK_NOT_FOUND`; both errors retain the name `Error`. While the client
	 * is at its `maxInFlight` limit the wait goes on; a timeout then has the
	 * refusal as its `cause`.
	 */
	await<TResult = unknown>(taskId: string, options?: TaskAwaitOptions): Promise<TResult>;

	/** Await automatic migration, or read-only schema validation with autoMigrate: false. */
	ready(): Promise<void>;

	/**
	 * List recent rows. Filters compose with AND. Newest first by
	 * `created_at`. Default `limit` is 50, max 1000.
	 *
	 * Returns rows shaped for the public API (camelCase keys, `Date`
	 * instances, parsed JSON, `error` as the JSON-safe shape from
	 * `TaskError`). The internal `fence` UUID is intentionally
	 * excluded - it has no caller value and exposing it invites misuse.
	 */
	list(options?: {
		/** Include the complete stored error, including stack and any saved cause, for an operator view. Default false. */
		includeStack?: boolean;
		name?: string;
		status?: TaskStatus;
		limit?: number;
		offset?: number;
	}): Promise<TaskRow[]>;

	/**
	 * Status counts grouped by status, optionally filtered by `name`.
	 * Always returns the full bucket set (`pending`, `running`,
	 * `committed`, `failed`, `total`) even when one or more buckets is
	 * zero, so callers don't have to normalise.
	 */
	counts(options?: { name?: string }): Promise<TaskCounts>;

	/**
	 * Right-to-erasure: delete every task row and receipt stamped with
	 * a user's id (needs `forgetUserId` or `forgetIdentity`; resolves 0 without
	 * either), resolving how many of both it removed.
	 *
	 * With `forgetIdentity`, deletes exactly the rows stamped
	 * `(tenantId, userId)`, `null` being only the untenanted scope; an invalid
	 * `tenantId` throws. While rows or receipts written without an identity stamp remain
	 * that carry this raw user id or no user id, it rejects with
	 * `code: 'ERASURE_INCOMPLETE'`, `legacyResidue: true` and the committed
	 * `removed` count: their tenant is unknown, so they are kept.
	 * With `forgetUserId`, `tenantId` does not scope the delete, and rows
	 * stamped by `forgetIdentity` are left alone.
	 */
	purgeUser(tenantId: string | null, userId: string): Promise<number>;

	/**
	 * Take a running task away from its worker. The current attempt loses
	 * the row at once: it can no longer renew, retry, commit or fail it.
	 * Its next heartbeat aborts the handler's `AbortSignal`. The next
	 * recovery sweep of a live instance with that handler registered runs
	 * the task again, possibly before the old handler has stopped.
	 *
	 * Returns `true` if the task was running, `false` otherwise.
	 *
	 * Use case: "drain this instance" - kick its in-flight tasks off
	 * so the recovery sweep on a healthy instance picks them up faster
	 * than waiting for the Postgres fence deadline.
	 */
	takeover(taskId: string): Promise<boolean>;

	/**
	 * Stop recovery, dispatch, cleanup and background metrics sampling.
	 * Unstarted sweep claims return to the queue; await the client's `end()` to let them finish.
	 */
	destroy(): void;
}

/**
 * Thrown by run() for a pending slot, a lost lease or a reserved task.
 * Retry after a backoff or return HTTP 409. A receipt with unknown cache
 * origin or publication outcome can block misses until erasure or rowTtl expiry.
 */
export class TaskInFlightError extends Error {
	readonly code: 'TASK_IN_FLIGHT';
	idempotencyKey: string;
}

/**
 * Thrown by run() when no handler is registered for the given name.
 * Dispatch and recovery skip unknown names before claiming; the handler
 * may live on a different deployment.
 */
export class UnknownTaskError extends Error {
	readonly code: 'UNKNOWN_TASK';
	taskName: string;
}

/**
 * Thrown by `run()` when this worker lost its fence before it could record an
 * outcome. Either another worker superseded it and the canonical result did
 * not become durable within `awaitTimeout`, or no renewal was confirmed in
 * time; `cause` then holds what the local attempt ended with. That is no
 * failed task: another worker owns it, or recovery runs it again. Retry (or
 * `await(taskId)`) to read the canonical outcome once it lands. Catch on
 * `err.code === 'TASK_FENCE_LOST'`.
 */
export class TaskFenceLostError extends Error {
	name: 'TaskFenceLostError';
	code: 'TASK_FENCE_LOST';
	taskId: string;
	taskName: string;
	cause?: unknown;
}

export type TaskEnqueueCapacityLimit = 'maxPending' | 'maxPendingPerTenant' | 'maxPendingPerUser' | 'maxPendingBytes';
export class TaskEnqueueCapacityError extends Error {
	constructor(limit: TaskEnqueueCapacityLimit);
	name: 'TaskEnqueueCapacityError';
	code: 'TASK_ENQUEUE_CAPACITY';
	limit: TaskEnqueueCapacityLimit;
}

/**
 * Thrown by `enqueueOnce()` when a live receipt for the same tenant, task
 * name and key holds different input bytes or a different erasure owner.
 * Nothing was inserted.
 */
export class TaskEnqueueConflictError extends Error {
	name: 'TaskEnqueueConflictError';
	code: 'TASK_ENQUEUE_CONFLICT';
	tenantId: string | null;
	taskName: string;
	idempotencyKey: string;
}

/**
 * Thrown by `enqueueOnce()` when its reply was lost and the primary could not
 * establish whether it committed. Carries no task id. Retry the same
 * submission with the same key, or call `lookupEnqueueReceipt()`.
 */
export class TaskEnqueueOutcomeUnknownError extends Error {
	name: 'TaskEnqueueOutcomeUnknownError';
	code: 'TASK_ENQUEUE_OUTCOME_UNKNOWN';
	tenantId: string | null;
	taskName: string;
	idempotencyKey: string;
}

/**
 * Thrown by `enqueueOnce()` when every attempt found the receipt for its key
 * live at insert time and gone or expired when read back. Nothing was
 * inserted; retry the same submission.
 */
export class TaskEnqueueUnsettledError extends Error {
	name: 'TaskEnqueueUnsettledError';
	code: 'TASK_ENQUEUE_UNSETTLED';
	tenantId: string | null;
	taskName: string;
	idempotencyKey: string;
}

/**
 * Create a Postgres-backed durable task runner.
 */
export function createTaskRunner(client: PgClient, options?: TaskRunnerOptions<TaskFenceProvider>): TaskRunner;
