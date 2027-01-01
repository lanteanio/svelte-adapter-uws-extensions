/**
 * Postgres-backed durable task runner.
 *
 * Wraps an effectful operation in a state machine that survives process
 * crashes and naturally fans across cluster instances. Three guarantees:
 *
 *   1. run() caller-retry idempotency: a stable `idempotencyKey` paired with an
 *      idempotency store ensures retries from the original caller return
 *      the cached result rather than re-executing. enqueue() always inserts a
 *      new row; its key is persisted and forwarded to the handler only.
 *      enqueueOnce() inserts at most one row per tenant, name and key while
 *      its receipt (the companion `<table>_receipts` row) is live.
 *   2. Worker-crash recovery: every attempt holds a fence (UUID + expiry).
 *      The conditional commit `UPDATE ... WHERE fence = $current` is
 *      atomic, so a stuck attempt that comes back from the dead cannot
 *      overwrite a completed attempt's result. A periodic recovery sweep
 *      reclaims rows whose fence has expired and re-drives the handler.
 *   3. External-service idempotency: the `idempotencyKey` is passed
 *      through to the handler, who forwards it to the downstream API
 *      so the side-effect target de-duplicates across retries too.
 *
 * Schema (migrated automatically unless autoMigrate is false):
 *
 *   svti_tasks (
 *     svti_tasks_id        UUID         PRIMARY KEY,
 *     name                 TEXT         NOT NULL,
 *     input                JSONB,
 *     svti_idempotency_key TEXT,
 *     status               TEXT         NOT NULL,  - 'running' | 'committed' | 'failed'
 *     result               JSONB,
 *     error                JSONB,
 *     fence                UUID         NOT NULL,
 *     fence_expires_at     TIMESTAMPTZ  NOT NULL,
 *     attempts             INT          NOT NULL DEFAULT 1,
 *     created_at           TIMESTAMPTZ  NOT NULL DEFAULT now(),
 *     updated_at           TIMESTAMPTZ  NOT NULL DEFAULT now()
 *   )
 *
 * The fence and execution-context paths are factored behind seams so
 * a Redis fence provider (`createRedisFence` from the redis entry) or a
 * worker-thread execution context can be swapped in without touching
 * the state machine.
 *
 * @module svelte-adapter-uws-extensions/postgres/tasks
 */

import { createHash } from 'node:crypto';
import { PG_CLOSE_WAIT_MS, assertPgOpen, holdPgClose, onPgShutdown } from './_client-lifecycle.js';
import {
	randomUuid,
	monotonicNow,
	setTimer,
	clearTimer,
	setIntervalTimer,
	clearIntervalTimer
} from '../shared/runtime.js';
import { acquireTaskSlot } from '../shared/task-slot.js';
import { operationError } from '../shared/errors.js';
import {
	TaskInFlightError,
	UnknownTaskError,
	TaskFenceLostError,
	TaskEnqueueCapacityError,
	TaskEnqueueConflictError,
	TaskEnqueueOutcomeUnknownError,
	TaskEnqueueUnsettledError,
	deserialiseError
} from './_tasks-errors.js';
import { scheduleCleanup, sweepFailureCode, sweepFailureSnapshot } from './_cleanup.js';
import { startTaskHeartbeat } from './_tasks-heartbeat.js';
import { createWorkerPool, WorkerShutdownError } from './_tasks-worker-pool.js';
import { DEFAULT_TASK_CAPACITY } from './_task-capacity.js';
import { decodeErrorJsonb, decodeJsonb } from './_jsonb.js';
import { createTaskSql, encodeTaskError, encodeTaskPayload, MIN_TASK_PAYLOAD_BYTES, receiptInput } from './_tasks-sql.js';
import { withBreaker, pgFailure } from './_breaker.js';
import { pastLimit, refusedBeforeAdmission, rejectedStatement } from './_pool-operations.js';
import { admittedBreaker, guardBreaker } from '../shared/breaker-admission.js';
import { assertSafeTableName } from '../shared/pg-migrate.js';
import { MAX_TASK_HANDLERS, MAX_STORE_PAYLOAD_BYTES } from '../shared/caps.js';
import { emitRegisteredFailure } from '../shared/diagnostic.js';
import { readIdentity, purgeIdentity, legacyResidueError, unreadableErasure, isTenantId, userIdExtractor } from '../shared/forget-identity.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import {
	POSTGRES_TRACE_ATTRIBUTES,
	carriedTraceContext,
	explicitTraceContext,
	liveTraceContext,
	runTraceOperation,
	withTraceContext
} from '../shared/trace-context.js';
import { safeLabelMapper } from '../shared/metric-labels.js';
import { defineOptions, describeValue, option, timerCeiling } from '../shared/options.js';
import { createBackgroundMetrics } from '../shared/background-metrics.js';
import { samplePgBackgroundQueue } from '../shared/background-queue.js';
import { synchronous } from '../shared/callbacks.js';

export { TaskInFlightError, UnknownTaskError, TaskFenceLostError, TaskEnqueueCapacityError, TaskEnqueueConflictError, TaskEnqueueOutcomeUnknownError, TaskEnqueueUnsettledError };

// Private control flow: a lost lease is not a terminal handler outcome.
class AbandonedTaskAttempt {
	constructor(error) { this.error = error; }
}


/**
 * @typedef {Object} TaskStateChangeEvent
 * @property {string} taskId
 * @property {string} name
 * @property {'pending' | 'running' | null} oldStatus - `null` for the initial insert (row didn't exist before).
 * @property {'pending' | 'running' | 'committed' | 'failed'} newStatus
 * @property {number} attempt - 0 for `pending` rows, 1+ for `running` and terminal.
 * @property {string | null} requestId
 * @property {{traceparent: string, tracestate?: string} | null} traceContext
 * @property {unknown} [result] - Present when `newStatus === 'committed'`.
 * @property {unknown} [error] - Present when `newStatus === 'failed'`. Default summary carries `{ name, message, code?, truncated?, unserialisable? }` (string or finite numeric `code`, no `stack` or `cause`); set `includeStack: true` on the runner for the stored diagnostic stack and saved cause.
 */

/**
 * @typedef {Object} TaskRunnerOptions
 * @property {string} [table='svti_tasks'] - Table name. Must match `[a-zA-Z_][a-zA-Z0-9_]*`.
 * @property {import('../redis/idempotency.js').RedisIdempotencyStore | import('./idempotency.js').PgIdempotencyStore} [idempotency] - Optional cache for committed run() results; enqueue() does not consult it.
 * @property {import('../redis/fence.js').RedisFenceProvider} [fence] - Optional external fence provider (e.g. `createRedisFence`). When set, the runner pairs Postgres heartbeats with the provider's heartbeat so a force-takeover via the external store is detected immediately.
 * @property {number} [fenceTtl=60] - Per-attempt fence lifetime in seconds. Heartbeat extends it while the handler is running.
 * @property {number} [heartbeatInterval] - Positive integer ms between coalesced fence heartbeats, below the fence lifetime. Zero uses the default, fenceTtl * 1000 / 3.
 * @property {number} [recoveryInterval=30000] - ms between recovery sweeps for locally registered names. 0 disables.
 * @property {number} [recoveryBatchSize=10] - Max rows reclaimed per sweep.
 * @property {number} [dispatchInterval=5000] - ms between dispatch sweeps (claim pending rows for locally registered names). 0 disables.
 * @property {number} [dispatchBatchSize=10] - Max pending rows claimed per sweep.
 * @property {number} [maxPending=100000] - Maximum pending tasks per table.
 * @property {number} [maxPendingPerTenant=Infinity] - Maximum pending tasks per trusted tenant or unstamped scope.
 * @property {number} [maxPendingPerUser=Infinity] - Maximum pending tasks per trusted tenant and user.
 * @property {number} [maxPendingBytes=268435456] - Maximum UTF-8 bytes held by pending inputs.
 * @property {number} [awaitPollInterval=500] - ms between row reads while awaiting a task's terminal state.
 * @property {number} [awaitTimeout=60000] - ms after which await() rejects if the task is still not terminal. 0 = no timeout.
 * @property {number} [cleanupInterval=3600000] - Maximum jitter delay between bounded maintenance passes (ms). 0 disables.
 * @property {number} [rowTtl=604800] - Seconds to keep terminal rows (committed/failed) before deletion. Default 7 days.
 * @property {boolean} [autoMigrate=true] - Apply the versioned schema migrations automatically through a session-capable connection; false only validates the schema read-only on ready().
 * @property {(event: TaskStateChangeEvent) => void | Promise<void>} [onStateChange] - Local-worker callback fired AFTER each state-machine transition commits. The runner owns every transition; this callback is the in-process observer for UIs / metrics / logs without standing up `postgres/notify`. Errors thrown from the callback (or rejected promises) are caught and logged; they do NOT roll back the state machine. Cluster-wide fan-out is a separate concern - still wants `postgres/notify`.
 * @property {boolean} [serializeErrorCause=false] - Persist `error.cause` alongside name/message/stack/code on a failed task.
 * @property {boolean} [includeStack=false] - Include stored error `stack` (and saved `cause` when `serializeErrorCause: true`) on `onStateChange` failure events. Off by default so dashboard listeners do not publish diagnostic stacks.
 * @property {(input: unknown, name: string) => string | number | bigint | null | undefined} [forgetUserId] - Right-to-erasure user id extractor persisted at insert time.
 * @property {(input: unknown, name: string) => { tenantId: string | null, userId: string | number | bigint } | null | undefined} [forgetIdentity] - Tenant-qualified right-to-erasure extractor; configuring both `forgetUserId` and `forgetIdentity` throws.
 * @property {import('../shared/breaker.js').CircuitBreaker} [breaker] - Optional circuit breaker.
 * @property {any} [metrics] - Optional Prometheus metrics registry.
 * @property {(name: string) => string} [mapTask] - Optional Prometheus label mapper for task names; defaults to identity.
 * @property {object} [platform] - Default structural Platform trace surface for background dispatch and recovery.
 */

/**
 * @typedef {Object} TaskHandlerContext
 * @property {unknown} input - The input passed to run().
 * @property {string|undefined} idempotencyKey - Stable retry key, typically forwarded to external services.
 * @property {string} fence - This attempt's fence UUID. Read-only.
 * @property {AbortSignal} signal - Aborts when the fence is lost (recovery loop took over).
 * @property {number} attempt - 1-based attempt counter.
 * @property {{traceparent: string, tracestate?: string} | null} traceContext - Restored context for this attempt.
 */

/**
 * @typedef {Object} TaskRetryPolicy
 * @property {number} maxAttempts - Total attempts including the first try. >= 1.
 * @property {(attempt: number, err: unknown) => number} [backoff] - ms to wait before the next attempt.
 * @property {(err: unknown) => boolean} [on] - Predicate; return false to skip retries for this error.
 */

/**
 * @typedef {Object} TaskRegistration
 * @property {(ctx: TaskHandlerContext) => Promise<unknown>} handler
 * @property {TaskRetryPolicy} [retry]
 */

/**
 * @typedef {Object} TaskRunOptions
 * @property {unknown} [input] - JSON-serialisable input. Defaults to null.
 * @property {string} [idempotencyKey] - run() result-cache key when a store is configured; enqueue() stores and forwards it without deduplicating rows.
 * @property {{traceparent: string, tracestate?: string} | null} [traceContext] - Explicit context; null (or invalid) opts the call out of tracing.
 * @property {object} [platform] - Structural Platform request/tracing surface.
 */

/**
 * @typedef {Object} TaskRunner
 * @property {(name: string, handler: (ctx: TaskHandlerContext) => Promise<unknown>, options?: { retry?: TaskRetryPolicy }) => void} register
 * @property {(name: string, options: TaskRunOptions) => Promise<unknown>} run
 * @property {() => void} destroy - Stop recovery and cleanup timers.
 */

const NAME_PATTERN = /^[a-zA-Z][a-zA-Z0-9_-]*$/;
const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const DEFAULT_DEDUP_TTL_MS = 24 * 3600 * 1000;
const MAX_DEDUP_TTL_MS = 30 * 24 * 3600 * 1000;
// Rounds of insert-or-read before enqueueOnce gives up. A round repeats only
// when the live receipt that blocked the insert expired or was erased before
// it could be read, so a second round normally settles it.
const RECEIPT_ROUNDS = 3;

// The receipt scope of one tenant, task name and idempotency key. The JSON
// array keeps null distinct from every string and has no delimiter to forge.
function receiptScope(name, query, label) {
	if (typeof name !== 'string' || !NAME_PATTERN.test(name)) {
		throw new Error(`postgres tasks: invalid task name "${name}"`);
	}
	if (!query || typeof query !== 'object') {
		throw new TypeError(`postgres tasks: ${label} requires an options object with tenantId and idempotencyKey`);
	}
	if (!Object.hasOwn(query, 'tenantId') || !isTenantId(query.tenantId)) {
		throw new TypeError(`postgres tasks: ${label} tenantId must be null (the untenanted scope) or 1-64 characters of [a-zA-Z0-9_.:-]`);
	}
	const key = query.idempotencyKey;
	if (typeof key !== 'string' || key.length === 0) {
		throw new Error(`postgres tasks: ${label} idempotencyKey must be a non-empty string`);
	}
	if (key.length > 256) {
		throw new Error(`postgres tasks: ${label} idempotencyKey must be at most 256 characters`);
	}
	return { tenantId: query.tenantId, key, scope: JSON.stringify([query.tenantId, name, key]) };
}

// True when a failed receipt statement certainly changed nothing: PostgreSQL
// reported an ordinary statement error (which rolls the statement back), or
// the call was refused locally before reaching the server. A lost reply,
// client deadline or broken connection leaves the commit undecided.
function definiteFailure(error) {
	const code = error?.code;
	if (code === 'PG_CAPACITY_EXCEEDED' || code === 'CIRCUIT_BROKEN') return true;
	return rejectedStatement(error);
}

function sameSubmission(row, encodedInput, stamp) {
	return row.input === receiptInput(encodedInput)
		&& (row.identity_version ?? null) === stamp.version
		&& (row.tenant_id ?? null) === stamp.tenantId
		&& (row.user_id ?? null) === stamp.userId;
}

const receiptOf = (row) => ({ taskId: row.id, dedupExpiresAt: Number(row.expires) });

function defaultBackoff(attempt) {
	return Math.min(1000 * 2 ** (attempt - 1), 60000);
}

function delay(ms, ...signals) {
	return new Promise((resolve, reject) => {
		for (const signal of signals) {
			if (signal?.aborted) {
				reject(signal.reason ?? operationError('OPERATION_ABORTED', 'aborted'));
				return;
			}
		}
		let settled = false;
		let timer;
		const cleanup = () => {
			if (timer !== undefined) {
				clearTimer(timer);
				timer = undefined;
			}
			for (const signal of signals) signal?.removeEventListener('abort', onAbort);
		};
		const onAbort = (event) => {
			if (settled) return;
			settled = true;
			cleanup();
			reject(event.target.reason ?? operationError('OPERATION_ABORTED', 'aborted'));
		};
		for (const signal of signals) signal?.addEventListener('abort', onAbort, { once: true });
		timer = setTimer(() => {
			if (settled) return;
			settled = true;
			cleanup();
			resolve();
		}, ms);
	});
}

const validateOptions = defineOptions({
	factory: 'createTaskRunner',
	label: 'postgres tasks',
	types: 'TaskRunnerOptions in postgres/tasks.d.ts'
}, {
	table: option.known,
	idempotency: option.collaborator,
	fence: option.known,
	fenceTtl: option.known,
	heartbeatInterval: option.known,
	// These four feed setInterval / setTimeout directly.
	recoveryInterval: timerCeiling(),
	recoveryBatchSize: option.known,
	dispatchInterval: timerCeiling(),
	dispatchBatchSize: option.known,
	awaitPollInterval: timerCeiling(),
	awaitTimeout: option.known,
	cleanupInterval: timerCeiling(),
	rowTtl: option.known,
	autoMigrate: option.boolean,
	maxPayloadBytes: option.known,
	maxPending: option.known,
	maxPendingPerTenant: option.known,
	maxPendingPerUser: option.known,
	maxPendingBytes: option.known,
	serializeErrorCause: option.boolean,
	includeStack: option.boolean,
	forgetUserId: option.known,
	forgetIdentity: option.known,
	onStateChange: option.known,
	mapTask: option.function,
	platform: option.collaborator,
	breaker: option.collaborator,
	metrics: option.collaborator
});

/**
 * Create a Postgres-backed task runner.
 *
 * @param {import('./index.js').PgClient} client
 * @param {TaskRunnerOptions} [options]
 * @returns {TaskRunner}
 */
export function createTaskRunner(client, options = {}) {
	options = validateOptions(options);
	const capacity = { ...DEFAULT_TASK_CAPACITY };
	for (const name of Object.keys(capacity)) {
		const limit = options[name] === undefined ? capacity[name] : options[name];
		if (limit !== Infinity && (!Number.isSafeInteger(limit) || limit < 1)) {
			throw new RangeError(`postgres tasks: ${name} must be a positive safe integer or Infinity, got ${describeValue(limit)}`);
		}
		capacity[name] = limit;
	}
	if (options.fenceTtl !== undefined) {
		if (typeof options.fenceTtl !== 'number' || options.fenceTtl < 1 || !Number.isInteger(options.fenceTtl)) {
			throw new Error(`postgres tasks: fenceTtl must be a positive integer, got ${describeValue(options.fenceTtl)}`);
		}
	}
	if (options.recoveryInterval !== undefined) {
		if (typeof options.recoveryInterval !== 'number' || options.recoveryInterval < 0 || !Number.isInteger(options.recoveryInterval)) {
			throw new Error(`postgres tasks: recoveryInterval must be a non-negative integer, got ${describeValue(options.recoveryInterval)}`);
		}
	}
	if (options.recoveryBatchSize !== undefined) {
		if (typeof options.recoveryBatchSize !== 'number' || options.recoveryBatchSize < 1 || !Number.isInteger(options.recoveryBatchSize)) {
			throw new Error(`postgres tasks: recoveryBatchSize must be a positive integer, got ${describeValue(options.recoveryBatchSize)}`);
		}
	}
	if (options.dispatchInterval !== undefined) {
		if (typeof options.dispatchInterval !== 'number' || options.dispatchInterval < 0 || !Number.isInteger(options.dispatchInterval)) {
			throw new Error(`postgres tasks: dispatchInterval must be a non-negative integer, got ${describeValue(options.dispatchInterval)}`);
		}
	}
	if (options.dispatchBatchSize !== undefined) {
		if (typeof options.dispatchBatchSize !== 'number' || options.dispatchBatchSize < 1 || !Number.isInteger(options.dispatchBatchSize)) {
			throw new Error(`postgres tasks: dispatchBatchSize must be a positive integer, got ${describeValue(options.dispatchBatchSize)}`);
		}
	}
	if (options.awaitPollInterval !== undefined) {
		if (typeof options.awaitPollInterval !== 'number' || options.awaitPollInterval < 1 || !Number.isInteger(options.awaitPollInterval)) {
			throw new Error(`postgres tasks: awaitPollInterval must be a positive integer, got ${describeValue(options.awaitPollInterval)}`);
		}
	}
	if (options.awaitTimeout !== undefined) {
		if (typeof options.awaitTimeout !== 'number' || options.awaitTimeout < 0 || !Number.isInteger(options.awaitTimeout)) {
			throw new Error(`postgres tasks: awaitTimeout must be a non-negative integer, got ${describeValue(options.awaitTimeout)}`);
		}
	}
	if (options.cleanupInterval !== undefined) {
		if (typeof options.cleanupInterval !== 'number' || options.cleanupInterval < 0 || !Number.isInteger(options.cleanupInterval)) {
			throw new Error(`postgres tasks: cleanupInterval must be a non-negative integer, got ${describeValue(options.cleanupInterval)}`);
		}
	}
	if (options.rowTtl !== undefined) {
		if (typeof options.rowTtl !== 'number' || options.rowTtl < 1 || !Number.isInteger(options.rowTtl)) {
			throw new Error(`postgres tasks: rowTtl must be a positive integer, got ${describeValue(options.rowTtl)}`);
		}
	}
	// Number.isInteger for the reason `parseReplayOptions` uses it: NaN is a
	// number and `NaN < 1` is false, so a typeof-only guard would accept it
	// and then make every `bytes > cap` comparison false - silently removing
	// the bound this option configures.
	if (options.maxPayloadBytes !== undefined) {
		if (!Number.isInteger(options.maxPayloadBytes) || options.maxPayloadBytes < 1) {
			throw new Error(`postgres tasks: maxPayloadBytes must be a positive integer (bytes), got ${describeValue(options.maxPayloadBytes)}`);
		}
		if (options.maxPayloadBytes < MIN_TASK_PAYLOAD_BYTES) {
			throw new Error(
				'postgres tasks: maxPayloadBytes must be at least ' + MIN_TASK_PAYLOAD_BYTES +
				' bytes (the smallest terminal error shape)'
			);
		}
	}

	const rawTable = options.table || 'svti_tasks';
	assertSafeTableName(rawTable, 'postgres tasks');
	const table = rawTable.toLowerCase();

	const fenceTtl = options.fenceTtl || 60;
	const heartbeatInterval = (options.heartbeatInterval === 0 ? undefined : options.heartbeatInterval) ?? Math.min(2147483647, Math.max(1, Math.floor(fenceTtl * 1000 / 3)));
	if (!Number.isSafeInteger(heartbeatInterval) || heartbeatInterval < 1 || heartbeatInterval > 2147483647 || heartbeatInterval >= fenceTtl * 1000) {
		throw new TypeError('postgres tasks: heartbeatInterval must be a positive integer below fenceTtl in milliseconds');
	}
	const recoveryInterval = options.recoveryInterval !== undefined ? options.recoveryInterval : 30000;
	const recoveryBatchSize = options.recoveryBatchSize || 10;
	const dispatchInterval = options.dispatchInterval !== undefined ? options.dispatchInterval : 5000;
	const dispatchBatchSize = options.dispatchBatchSize || 10;
	const awaitPollInterval = options.awaitPollInterval !== undefined ? options.awaitPollInterval : 500;
	const awaitTimeout = options.awaitTimeout !== undefined ? options.awaitTimeout : 60000;
	const cleanupInterval = options.cleanupInterval !== undefined ? options.cleanupInterval : 3600000;
	const rowTtl = options.rowTtl || 7 * 24 * 3600;
	// `??`, not `||`: the guard above already refused 0, and `||` would map a
	// legitimately configured small bound onto the default.
	const maxPayloadBytes = options.maxPayloadBytes ?? MAX_STORE_PAYLOAD_BYTES;
	const autoMigrate = options.autoMigrate !== false;
	if (options.forgetUserId !== undefined && typeof options.forgetUserId !== 'function') {
		throw new Error('postgres tasks: forgetUserId must be a function (input, name) => userId');
	}
	// Right-to-erasure: a task input may carry the enqueuing user's PII. When set,
	// this extracts the owning userId at insert time into a user_id column so
	// `live.forget` can drop the user's task rows. Unset => not user-purgeable.
	const forgetUserId = userIdExtractor('postgres tasks', options.forgetUserId);
	// Tenant-qualified alternative: the identity is extracted once per accepted
	// insert and stamped as identity_version 1 with tenant_id and user_id. A
	// throwing or malformed extractor rejects the run or enqueue.
	const forgetIdentity = synchronous(options.forgetIdentity);
	if (forgetIdentity !== undefined && typeof forgetIdentity !== 'function') {
		throw new Error('postgres tasks: forgetIdentity must be a function (input, name) => { tenantId, userId }');
	}
	if (forgetUserId !== undefined && forgetIdentity !== undefined) {
		throw new Error('postgres tasks: forgetUserId and forgetIdentity are mutually exclusive');
	}
	const qualified = forgetIdentity !== undefined;
	const UNSTAMPED = Object.freeze({ version: null, tenantId: null, userId: null });
	const _taskStamp = (input, name) => {
		if (qualified) {
			const identity = readIdentity(forgetIdentity(input, name), 'postgres tasks: forgetIdentity');
			return identity === null
				? { version: 1, tenantId: null, userId: null }
				: { version: 1, tenantId: identity.tenantId, userId: identity.userId };
		}
		if (!forgetUserId) return UNSTAMPED;
		try {
			const userId = forgetUserId(input, name);
			return userId === null ? UNSTAMPED : { version: null, tenantId: null, userId };
		} catch { return UNSTAMPED; }
	};
	const idempotency = options.idempotency || null;
	const fenceProvider = options.fence || null;
	if (fenceProvider !== null) {
		if (typeof fenceProvider !== 'object' ||
			typeof fenceProvider.acquire !== 'function' ||
			typeof fenceProvider.heartbeat !== 'function' ||
			typeof fenceProvider.release !== 'function') {
			throw new Error('postgres tasks: fence must implement acquire, heartbeat, and release');
		}
	}
	if (options.onStateChange !== undefined && typeof options.onStateChange !== 'function') {
		throw new Error('postgres tasks: onStateChange must be a function');
	}
	const onStateChange = options.onStateChange || null;
	const defaultTracePlatform = options.platform ?? null;

	// The trace surface and parent context for one run()/enqueue() call. An
	// explicit null (or invalid) traceContext opts the call out of tracing:
	// no Platform, so no producer or consumer operation, which under a
	// provider would otherwise parent itself on the request's active context.
	function producerTrace(runOptions) {
		const explicit = explicitTraceContext(runOptions);
		if (explicit === null) return { tracePlatform: null, traceContext: null };
		const tracePlatform = runOptions.platform ?? defaultTracePlatform;
		return { tracePlatform, traceContext: explicit ?? liveTraceContext(tracePlatform) };
	}

	const b = options.breaker;
	const m = options.metrics;
	if (m) assertPgOpen(client);
	const mRunStart = m?.counter('tasks_started_total', 'Tasks started', ['name']);
	const mRunCommit = m?.counter('tasks_committed_total', 'Tasks committed', ['name']);
	const mRunFail = m?.counter('tasks_failed_total', 'Tasks failed', ['name']);
	const mRetry = m?.counter('tasks_retried_total', 'Task retries', ['name']);
	const mRecovered = m?.counter('tasks_recovered_total', 'Tasks reclaimed by recovery sweep', ['name']);
	const mDispatched = m?.counter('tasks_dispatched_total', 'Pending tasks claimed by dispatch sweep', ['name']);
	const mCapacityRejected = m?.counter('tasks_enqueue_capacity_rejections_total', 'Task submissions refused by pending capacity', ['limit']);
	const capacityLabels = m && new Map(Object.keys(DEFAULT_TASK_CAPACITY).map(limit => [limit, Object.freeze({ limit })]));
	function rejectCapacity(limit) {
		mCapacityRejected?.inc(capacityLabels.get(limit) ?? { limit });
		background?.rejected();
		throw new TaskEnqueueCapacityError(limit);
	}
	const mEnqueued = m?.counter('tasks_enqueued_total', 'Tasks enqueued', ['name']);
	const mFenceLost = m?.counter('tasks_fence_lost_total', 'Attempts whose fence was taken over mid-run', ['name']);
	const mIdemHit = m?.counter('tasks_idempotency_hits_total', 'Cached results returned without running');
	let background = null;
	const pendingInputBytes = m?.gauge('tasks_pending_input_bytes', 'UTF-8 input bytes retained by pending tasks');
	let lastReportedBytes = 0;
	function reportPendingBytes(snapshot) {
		const bytes = Number(snapshot?.input_bytes ?? 0);
		// Each sampler contributes only its own table while it owns the lease.
		// Releasing that contribution preserves other tables on this registry.
		pendingInputBytes.inc(undefined, bytes - lastReportedBytes);
		lastReportedBytes = bytes;
	}

	/** @type {Map<string, TaskRegistration>} */
	const handlers = new Map();
	const mapTask = safeLabelMapper(options.mapTask);
	function taskLabels(name) {
		return { name: handlers.get(name)?.label ?? mapTask(name) };
	}
	let recoveryTimer = null;
	let dispatchTimer = null;
	let destroyed = false;
	const destroyController = new AbortController();
	let clientClosing = false;
	let offShutdown = () => {};

	// Sweeps and claims with database work of their own left to do: a claim not
	// yet handed to its handler, a return, or an outcome to record. A running
	// inline handler is not listed. Closing the client waits for this set.
	const unsettled = new Set();
	let releaseClose = null;
	function holdClose() {
		if (!destroyed || releaseClose || unsettled.size === 0) return;
		holdPgClose(client, new Promise(resolve => { releaseClose = resolve; }));
	}
	function trackWork(work) {
		unsettled.add(work);
		holdClose();
	}
	function settleWork(work) {
		unsettled.delete(work);
		if (unsettled.size > 0 || !releaseClose) return;
		releaseClose();
		releaseClose = null;
	}

	// Gates `cause` on BOTH surfaces that re-serve a handler error: the
	// persisted row and the state-change event. A cause routinely carries
	// connection config, so withholding it from the row while handing it to
	// every listener would defeat the opt-in.
	const serializeErrorCause = options.serializeErrorCause === true;
	const includeStack = options.includeStack === true;
	function eventError(encodedError) {
		const stored = JSON.parse(encodedError);
		return includeStack ? stored : summarizeTaskError(stored);
	}

	const sql = createTaskSql({ client, table, fenceTtl, rowTtl, autoMigrate, serializeErrorCause, maxPayloadBytes, capacity });


	/**
	 * Centralized state-change emitter. Errors thrown from the listener
	 * (sync or via promise rejection) are caught and logged so a buggy
	 * observer cannot break the state machine. Listeners run on the same
	 * tick as the SQL commit but are awaited fire-and-forget; the runner
	 * never blocks on the listener.
	 *
	 * @param {import('./tasks.js').TaskStateChangeEvent} event
	 */
	function fireStateChange(event) {
		if (!onStateChange) return;
		try {
			const result = onStateChange(event);
			if (result && typeof result.then === 'function') {
				result.catch((err) => {
					emitRegisteredFailure(EXTENSIONS_ERROR_IDS.POSTGRES_TASKS_STATE_LISTENER, { error: err, attributes: { outcome: 'rejected' } });
				});
			}
		} catch (err) {
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.POSTGRES_TASKS_STATE_LISTENER, { error: err, attributes: { outcome: 'threw' } });
		}
	}

	function startAttemptLease(name, taskId, fence, leaseStarted) {
		const controller = new AbortController();
		let lost = false;
		const heartbeat = startTaskHeartbeat({
			interval: heartbeatInterval,
			ttlMs: fenceTtl * 1000,
			started: leaseStarted,
			async renew(valid, remaining) {
				if (fenceProvider) {
					const externalOk = await fenceProvider.heartbeat(taskId, fence, fenceTtl);
					if (!externalOk || !valid()) return false;
				}
				return sql.heartbeatFence(taskId, fence, remaining());
			},
			onLost() {
				lost = true;
				mFenceLost?.inc(taskLabels(name));
				controller.abort(new Error('fence lost'));
			}
		});
		return {
			controller,
			heartbeat,
			isLost() { return lost || !heartbeat.valid(); },
			stop() {
				heartbeat.stop();
				if (!controller.signal.aborted) controller.abort();
			}
		};
	}

	const retiredBeforeStart = Symbol('retired before task execution');
	async function executeAttempt(name, input, idempotencyKey, fence, attempt, requestId, traceContext, tracePlatform, workerPermit, lease, claim) {
		const reg = handlers.get(name);
		if (!reg) throw new UnknownTaskError(name);

		const attemptController = new AbortController();
		const forwardAbort = () => {
			if (!attemptController.signal.aborted) {
				attemptController.abort(lease.controller.signal.reason);
			}
		};
		if (lease.controller.signal.aborted) forwardAbort();
		else lease.controller.signal.addEventListener('abort', forwardAbort, { once: true });

		let metricsStarted;
		let metricsResult = 'error';
		try {
			if (lease.isLost()) throw lease.controller.signal.reason;
			metricsStarted = background?.start();
			const result = await runTraceOperation(tracePlatform, 'postgres.tasks.execute', 'consumer', traceContext, POSTGRES_TRACE_ATTRIBUTES, async (currentTraceContext) => {
				// Shutdown can also race the external fence or tracing callback.
				if (claim && destroyed) throw retiredBeforeStart;
				// destroy() cannot stop an inline handler, so closing the client
				// must not wait for it. It does settle every worker job.
				const inline = claim && !reg.pool;
				if (inline) settleWork(claim);
				try {
					return await reg.executor({
						input,
						idempotencyKey,
						requestId: requestId ?? null,
						traceContext: currentTraceContext,
						fence,
						signal: attemptController.signal,
						attempt
					}, workerPermit);
				} finally { if (inline) trackWork(claim); }
			});
			if (fenceProvider) await lease.heartbeat.finish();
			if (lease.isLost()) throw lease.controller.signal.reason;
			metricsResult = 'ok';
			return result;
		} catch (reason) {
			// `reject()` without a reason is a failure too, and callers get an Error.
			const error = reason ?? new Error(`The handler of task ${JSON.stringify(name)} rejected without a reason`);
			// Preserve the caller's original error, but do not fail or rearm a row
			// after ownership confidence was lost. Recovery owns its next attempt.
			if (claim && error instanceof WorkerShutdownError) {
				if (!error.started) throw retiredBeforeStart;
				// A terminated handler may already have performed side effects.
				// Leave its attempt fenced for the regular recovery sweep.
				throw new AbandonedTaskAttempt(error);
			}
			// The closing client interrupted a run() the application did not
			// retire itself. Its row stays recoverable, not failed.
			if (clientClosing && error instanceof WorkerShutdownError) throw new AbandonedTaskAttempt(error);
			if (error !== retiredBeforeStart && lease.isLost()) throw new AbandonedTaskAttempt(error);
			throw error;
		} finally {
			background?.finish(metricsStarted, metricsResult);
			lease.controller.signal.removeEventListener('abort', forwardAbort);
			if (!attemptController.signal.aborted) attemptController.abort();
		}
	}

	// Fence-out canonical readback. When our fence was superseded (commit/fail
	// affected zero rows) the durable row belongs to the winning worker, so the
	// only correct result to report is whatever that worker commits - never our
	// stale local attempt. Reads the row; if terminal, returns { result } or
	// throws the canonical error. When `poll` is true (a foreground run() caller
	// that must report a value) it polls until terminal, bounded by awaitTimeout,
	// then throws TaskFenceLostError. A deleted row ends the wait at once with
	// TASK_NOT_FOUND. When `poll` is false (a background
	// dispatch/recovery caller whose result is discarded) it reads once and
	// returns null if the row is not yet terminal - no polling, so a fenced-out
	// background worker never piles readback load onto the winner during a
	// fence-expiry storm.
	async function readCanonicalTerminal(taskId, name, poll, { abandonedFence, row } = {}) {
		const start = monotonicNow();
		while (true) {
			try {
				// A zero-row outcome write already read the current fence. This
				// call was admitted when the task started and reads one row at a time.
				if (row === undefined) row = await sql.readRow(taskId, pastLimit);
			} catch (error) {
				// Without an authoritative read after abandonment, the caller
				// reports the attempt's own error, not the read failure.
				if (abandonedFence !== undefined) return null;
				throw error;
			}
			if (!row) {
				// Deleted, for example with the data of its user. Nobody will
				// write this row again, so there is nothing to wait for.
				if (!poll) return null;
				const error = operationError('TASK_NOT_FOUND', `postgres tasks: task "${taskId}" (${name}) was deleted during run(), and its outcome was discarded`);
				throw Object.assign(error, { taskId, taskName: name });
			}
			if (row.status === 'committed') {
				mRunCommit?.inc(taskLabels(name));
				return { result: decodeJsonb(row.result) };
			}
			if (row.status === 'failed') {
				mRunFail?.inc(taskLabels(name));
				throw deserialiseError(decodeErrorJsonb(row.error));
			}
			// A confidence lapse leaves our own running row for recovery. Only a
			// successor's fence needs canonical polling on this abandonment path.
			if (abandonedFence !== undefined && row.fence === abandonedFence) return null;
			// Not terminal (pending / running under the new fence).
			if (!poll) return null;
			if (awaitTimeout > 0 && monotonicNow() - start >= awaitTimeout) {
				throw new TaskFenceLostError(taskId, name, row.status);
			}
			const remaining = awaitTimeout > 0 ? Math.max(1, awaitTimeout - (monotonicNow() - start)) : awaitPollInterval;
			await delay(Math.min(awaitPollInterval, remaining), destroyController.signal);
			row = undefined;
		}
	}

	function fireClaimChange(row, oldStatus, newStatus) {
		fireStateChange({
			taskId: row.id, name: row.name, oldStatus, newStatus,
			attempt: row.attempts, requestId: row.request_id ?? null,
			traceContext: carriedTraceContext(row)
		});
	}

	// Several pending acquisitions can settle together during shutdown. Share
	// one pool slot across their returns and the untouched tail of any sweep.
	let returning = Promise.resolve();
	async function returnClaims(rows, status) {
		const released = returning.then(() => sql.releaseClaims(rows, status, destroyed && PG_CLOSE_WAIT_MS));
		returning = released.catch(() => {}); // A failed return must not block later ones.
		const updated = await released;
		if (onStateChange) for (const row of updated) fireClaimChange(row, 'running', status);
	}

	async function retireAttempt(taskId, fence, status) {
		try {
			await returnClaims([{ id: taskId, fence }], status);
		} catch (error) {
			reportSweepFailure(status === 'pending' ? 'dispatch' : 'recovery', error);
		} finally {
			if (fenceProvider) {
				try { await fenceProvider.release(taskId, fence); } catch { /* best-effort */ }
			}
		}
	}

	async function runRegisteredTask(name, input, idempotencyKey, taskId, startingAttempt, startingFence, requestId, traceContext, tracePlatform, awaitCanonical = false, initialEncodedInput, workerPermit, claim, stamp = UNSTAMPED, receipt, startingFenceSeq) {
		try {
			const reg = handlers.get(name);
			if (!reg) throw new UnknownTaskError(name);

			let attempt = startingAttempt;
			let fence = startingFence;
			let fenceSeq = startingFenceSeq;
			let lastError;

			while (true) {
				let result;
				let handlerError;
				let firedTransitionThisIter = null; // 'insert' | 'rearm' | null
				let rearmLost = false;
				let priorRun;
				const leaseStarted = attempt === startingAttempt && claim ? claim.started : monotonicNow();
				const returnStatus = attempt === startingAttempt ? claim?.status : 'running';

				if (fence === null || fence === undefined || attempt > startingAttempt) {
					const acquirePostgres = async (transactionScope) => {
						if (fence === null || fence === undefined) {
							// Entry path from run(): row does not exist yet.
							fence = randomUuid();
							priorRun = await runTraceOperation(tracePlatform, 'postgres.tasks.enqueue', 'producer', traceContext, POSTGRES_TRACE_ATTRIBUTES, (currentTraceContext) => {
								traceContext = currentTraceContext;
								return sql.insertAttempt(
									taskId,
									name,
									initialEncodedInput,
									idempotencyKey,
									fence,
									requestId,
									stamp,
									traceContext,
									receipt,
									transactionScope
								);
							});
							if (priorRun) return;
							if (receipt) receipt.started = true;
							fenceSeq = 1;
							firedTransitionThisIter = 'insert';
						} else {
							// Retry within the loop: rotate the fence and rearm the existing
							// row, but ONLY if we still hold it. A worker whose fence was
							// taken over mid-handler must not re-steal the row back from its
							// successor - the fence-guarded rearm matches zero rows and we
							// stop rather than re-acquire.
							const priorFence = fence;
							const nextFence = randomUuid();
							const rearmed = await sql.rearmAttempt(taskId, priorFence, nextFence, attempt);
							if (!rearmed) {
								rearmLost = true;
								return;
							}
							fence = nextFence;
							if (fenceSeq !== undefined) fenceSeq += 1;
							firedTransitionThisIter = 'rearm';
						}
					};
					await withBreaker(b, acquirePostgres);
				}
				// else: dispatch/recovery first iteration uses the fence assigned by the
				// claim CTE; no Postgres row mutation needed (the dispatch/recovery sweep
				// already fired the state-change event).

				if (priorRun) {
					if (priorRun.status === 'unverified') throw priorRun.error;
					if (priorRun.status === 'running') throw new TaskInFlightError(idempotencyKey);
					receipt.taskId = priorRun.id;
					return decodeJsonb(priorRun.result);
				}
				if (rearmLost) {
					// The fence was taken over before this retry could rearm; the
					// successor owns the row. Report its canonical outcome instead of
					// re-running the handler (a foreground caller polls; a background
					// dispatch/recovery caller discards the result).
					const canonical = await readCanonicalTerminal(taskId, name, awaitCanonical);
					if (canonical) return canonical.result;
					return result;
				}

				if (firedTransitionThisIter === 'insert') {
					fireStateChange({ taskId, name, oldStatus: null, newStatus: 'running', attempt, requestId: requestId ?? null, traceContext });
				} else if (firedTransitionThisIter === 'rearm') {
					fireStateChange({ taskId, name, oldStatus: 'running', newStatus: 'running', attempt, requestId: requestId ?? null, traceContext });
				}

				if (claim && destroyed) return await retireAttempt(taskId, fence, returnStatus);

				// External fence acquisition runs outside the Postgres circuit breaker
				// so an external fence outage never trips the Postgres breaker or
				// strands an already-inserted or claimed task row.
				if (fenceProvider) {
					let acquired;
					try {
						acquired = fenceSeq !== undefined
							? await fenceProvider.acquire(taskId, fence, fenceTtl, fenceSeq)
							: await fenceProvider.acquire(taskId, fence, fenceTtl);
					} catch (error) {
						if (claim && destroyed) return await retireAttempt(taskId, fence, returnStatus);
						if (claim) {
							await retireAttempt(taskId, fence, returnStatus);
							throw error;
						}
						const encodedError = encodeTaskError(error, serializeErrorCause, maxPayloadBytes);
						let outcome;
						try {
							outcome = await recordOutcome(name, taskId, fence, () => sql.failRow(taskId, fence, error, encodedError));
						} catch {
							// Best-effort cleanup: never mask the external fence error.
						}
						if (outcome?.recorded) {
							if (onStateChange) fireStateChange({ taskId, name, oldStatus: 'running', newStatus: 'failed', attempt, requestId: requestId ?? null, traceContext, error: eventError(encodedError) });
							mRunFail?.inc(taskLabels(name));
						}
						throw error;
					}
					if (acquired === false) {
						// Stale generation rejected by the external fence store: a newer
						// worker already owns this task. Skip handler execution and read
						// the canonical outcome from Postgres.
						if (clientClosing || (claim && destroyed)) return;
						const canonical = await readCanonicalTerminal(taskId, name, awaitCanonical);
						if (canonical) return canonical.result;
						return result;
					}
				}

				// A stalled acquire can outlive the local lease. The conditional
				// UPDATE, not the clock, decides whether we can still return it.
				if (claim && destroyed) return await retireAttempt(taskId, fence, returnStatus);
				mRunStart?.inc(taskLabels(name));

				const lease = startAttemptLease(name, taskId, fence, leaseStarted);
				try {
					try {
						result = await executeAttempt(name, input, idempotencyKey, fence, attempt, requestId, traceContext, tracePlatform, workerPermit, lease, claim);
					} catch (err) {
						if (err === retiredBeforeStart) {
							lease.stop();
							return await retireAttempt(taskId, fence, returnStatus);
						}
						if (err instanceof AbandonedTaskAttempt) {
							lease.stop();
							// Nobody reads the outcome of a claim this runner gave up,
							// and a pool that has ended would only delay the rejection.
							const canonical = clientClosing || (claim && destroyed) ? null : await readCanonicalTerminal(taskId, name, awaitCanonical, { abandonedFence: fence });
							if (canonical) return canonical.result;
							if (!awaitCanonical || err.error instanceof WorkerShutdownError) throw err.error;
							throw new TaskFenceLostError(taskId, name, 'running', { cause: err.error });
						}
						handlerError = err;
					}

					if (handlerError === undefined) {
						lease.stop();
						// A result past the payload cap is a TERMINAL outcome, not a
						// crash. The encode happens inside commitRow's parameter list,
						// so letting it throw from there escapes this function with the
						// row still `running` under a live fence: the recovery sweep
						// reclaims the expired fence and re-runs the handler, which
						// produces the same oversized result, forever. Retrying cannot
						// help - the result is deterministic - so the row is failed
						// outright rather than routed through the retry ladder.
						let encodeError;
						let encodedResult;
						try {
							encodedResult = encodeTaskPayload(result === undefined ? null : result, 'result', maxPayloadBytes);
						} catch (err) {
							encodeError = err;
						}
						if (encodeError !== undefined) {
							const encodedError = encodeTaskError(encodeError, serializeErrorCause, maxPayloadBytes);
							const outcome = await recordOutcome(name, taskId, fence, () => sql.failRow(taskId, fence, encodeError, encodedError));
							if (fenceProvider) {
								try { await fenceProvider.release(taskId, fence); } catch { /* best-effort */ }
							}
							if (!outcome.recorded) {
								// Fence lost before we could record it; the winning
								// worker owns the canonical outcome.
								const canonical = await readCanonicalTerminal(taskId, name, awaitCanonical, outcome);
								if (canonical) return canonical.result;
								throw encodeError;
							}
							if (onStateChange) fireStateChange({ taskId, name, oldStatus: 'running', newStatus: 'failed', attempt, requestId: requestId ?? null, traceContext, error: eventError(encodedError) });
							mRunFail?.inc(taskLabels(name));
							throw encodeError;
						}
						const outcome = await recordOutcome(name, taskId, fence, () => receipt?.commitTask
							? receipt.commitTask(taskId, fence, encodedResult)
							: sql.commitRow(taskId, fence, encodedResult));
						if (outcome.recorded && fenceProvider) {
							try { await fenceProvider.release(taskId, fence); } catch { /* best-effort */ }
						}
						if (!outcome.recorded) {
							// Our fence was lost; another worker took over. The canonical
							// outcome is whatever that worker commits - never the result we
							// just produced (it may differ from the durable row, and via the
							// idempotency store it would be cached).
							const canonical = await readCanonicalTerminal(taskId, name, awaitCanonical, outcome);
							if (canonical) return canonical.result;
							// Background caller only (poll === false): the row is still
							// running under the new fence and this result is discarded, so
							// there is nothing more to do. No state-change fires here - the
							// canonical writer fires on its commit.
							return result;
						}
						// Cache the same value that reached PostgreSQL even if an observer
						// mutates the handler result or its toJSON changes between calls.
						if (receipt) receipt.encodedResult = encodedResult;
						fireStateChange({ taskId, name, oldStatus: 'running', newStatus: 'committed', attempt, requestId: requestId ?? null, traceContext, result });
						mRunCommit?.inc(taskLabels(name));
						return result;
					}

					lastError = handlerError;

					const retry = reg.retry;
					const canRetry =
						retry &&
						attempt < retry.maxAttempts &&
						(typeof retry.on !== 'function' || synchronous(retry.on).call(retry, handlerError) !== false);

					if (!canRetry) {
						lease.stop();
						const encodedError = encodeTaskError(handlerError, serializeErrorCause, maxPayloadBytes);
						const outcome = await recordOutcome(name, taskId, fence, () => sql.failRow(taskId, fence, handlerError, encodedError));
						if (fenceProvider) {
							try { await fenceProvider.release(taskId, fence); } catch { /* best-effort */ }
						}
						if (!outcome.recorded) {
							// Our fence was lost before we could record the failure; another
							// worker owns the row and its canonical outcome may even be a
							// success. Report that, never our stale local error.
							const canonical = await readCanonicalTerminal(taskId, name, awaitCanonical, outcome);
							if (canonical) return canonical.result;
							// Background caller only: outcome not yet terminal; discarded.
							return result;
						}
						if (retry && attempt >= retry.maxAttempts) background?.exhausted();
						if (onStateChange) fireStateChange({ taskId, name, oldStatus: 'running', newStatus: 'failed', attempt, requestId: requestId ?? null, traceContext, error: eventError(encodedError) });
						mRunFail?.inc(taskLabels(name));
						throw handlerError;
					}

					if (destroyed) {
						throw operationError('TASK_RUNNER_DESTROYED', 'task runner destroyed');
					}
					mRetry?.inc(taskLabels(name));
					const backoff = synchronous(retry.backoff) || defaultBackoff;
					const ms = backoff(attempt, handlerError);
					if (destroyed) {
						throw operationError('TASK_RUNNER_DESTROYED', 'task runner destroyed');
					}
					if (ms > 0) {
						try {
							await delay(ms, lease.controller.signal, destroyController.signal);
						} catch {
							// Woke early from fence loss or destroy; classified below.
						}
					}
					if (destroyed) {
						throw operationError('TASK_RUNNER_DESTROYED', 'task runner destroyed');
					}
					if (fenceProvider && !lease.isLost()) {
						const stopOnDestroy = () => lease.stop();
						destroyController.signal.addEventListener('abort', stopOnDestroy, { once: true });
						try {
							await lease.heartbeat.finish();
						} finally {
							destroyController.signal.removeEventListener('abort', stopOnDestroy);
						}
					}
					if (destroyed) {
						throw operationError('TASK_RUNNER_DESTROYED', 'task runner destroyed');
					}
					if (lease.isLost()) {
						lease.stop();
						const canonical = await readCanonicalTerminal(taskId, name, awaitCanonical, { abandonedFence: fence });
						if (canonical) return canonical.result;
						throw awaitCanonical ? new TaskFenceLostError(taskId, name, 'running', { cause: handlerError }) : handlerError;
					}
					attempt += 1;
				} finally {
					lease.stop();
				}
			}
		} finally {
			workerPermit?.release();
			if (claim) settleWork(claim);
			if (workerPermit) {
				if (claim?.status !== 'running') resumeWorkers('recovery');
				if (claim?.status !== 'pending') resumeWorkers('dispatch');
			}
		}
	}

	// A rejected terminal write can leave completed work eligible for
	// recovery. Report once per task name until an outcome actually lands.
	// PostgreSQL error messages and details can quote the submitted value.
	const failedOutcomes = new Set();
	async function recordOutcome(name, taskId, fence, write) {
		let suppressed = false;
		try {
			if (await write()) {
				failedOutcomes.delete(name);
				return { recorded: true };
			}
			// A BEFORE UPDATE trigger can return NULL without raising an
			// error. Only our own still-running fence proves suppression.
			const row = await sql.readRow(taskId, pastLimit);
			if (row?.status !== 'running' || row.fence !== fence) return { recorded: false, row };
			suppressed = true;
			throw operationError('TASK_OUTCOME_NOT_RECORDED', 'postgres tasks: outcome update affected no rows but this attempt still owns the running task. Check table triggers and update policies.');
		} catch (error) {
			if (!failedOutcomes.has(name)) {
				failedOutcomes.add(name);
				let sqlState = sweepFailureCode(error);
				if (!sqlState) {
					// The driver can wrap a server cancellation in a timeout.
					try { sqlState = sweepFailureCode(Object.getOwnPropertyDescriptor(error, 'cause')?.value); }
					catch { /* Uninspectable rejection. */ }
				}
				const attributes = { task: name, sqlState };
				if (suppressed) attributes.suppressed = true;
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.POSTGRES_TASKS_OUTCOME, { attributes });
			}
			throw error;
		}
	}

	// A sweep that throws is otherwise visible only as a breaker failure, and
	// with no breaker not at all: a table managed with autoMigrate: false that
	// lacks a column this release reads would stop dispatch on every tick with
	// nothing in the log. One report per failure streak per sweep; a success
	// re-arms it.
	const failedSweeps = {};
	function reportSweepFailure(sweep, err) {
		const alreadyReported = Object.hasOwn(failedSweeps, sweep);
		failedSweeps[sweep] = sweepFailureCode(err);
		if (alreadyReported) return;
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.POSTGRES_TASKS_SWEEP, { error: err, attributes: { sweep } });
	}

	// A sweep can reserve the last thread before learning that its query is
	// empty. Keep one missed turn per sweep, for the blocked workers only.
	// Inline handlers and spare threads continue to run independently.
	const waiting = new Map();
	function resumeWorkers(sweep) {
		const turn = waiting.get(sweep);
		if (!turn) return;
		const ready = new Set();
		for (const name of turn.names) {
			if (handlers.get(name).pool.threadCapacity(maxPayloadBytes)) ready.add(name);
		}
		if (ready.size) turn.tick(turn, ready);
	}

	async function claimWithCapacity(method, limit, admission, only, missed) {
		const current = () => !destroyed && (!b || (!!admission.release && admittedBreaker(b, admission.release) !== undefined));
		if (!current()) return;
		const dispatch = method === 'claimPending';
		async function claimRows(count, eligible) {
			if (!current()) return;
			const started = monotonicNow();
			const status = dispatch ? 'pending' : 'running';
			const rows = await sql[method](count, eligible, destroyController.signal);
			missed.remaining -= rows.length;
			if (b && current()) {
				b.success();
				// A verdict ends its admission. Without a new one, the sweep that
				// closes the circuit would return the rows it has just claimed.
				admission.release = undefined;
				try { admission.release = guardBreaker(b); } catch { /* open again */ }
			}
			if (onStateChange) for (const row of rows) fireClaimChange(row, status, 'running');
			for (let i = 0; i < rows.length; i++) {
				const row = rows[i];
				// Launching a handler would take a fresh admission. If the
				// sweep lost its own, leave these rows for a live sweep.
				if (!current()) {
					await returnClaims(rows.slice(i), status);
					return;
				}
				if (dispatch) mDispatched?.inc(taskLabels(row.name));
				else mRecovered?.inc(taskLabels(row.name));
				const claim = { started, status };
				trackWork(claim);
				runRegisteredTask(
					row.name, decodeJsonb(row.input), row.idempotency_key, row.id, row.attempts, row.fence,
					row.request_id, carriedTraceContext(row), defaultTracePlatform, false, undefined,
					reserved.get(row.name)?.pop(), claim, UNSTAMPED, undefined,
					row.fence_seq != null ? Number(row.fence_seq) : undefined
				).catch(() => {
					// Terminal writes report their own failures.
				});
			}
		}

		const names = [], inlineNames = [];
		const pools = new Map();
		let batchLimit = limit;
		for (const [name, reg] of handlers) {
			if (only && !only.has(name)) continue;
			if (!reg.pool) { names.push(name); inlineNames.push(name); continue; }
			const available = reg.pool.threadCapacity(maxPayloadBytes);
			if (available === 0) {
				if (reg.reserving) reg.nextClaim = method;
				missed.names.add(name);
				continue;
			}
			// A full inline batch or an earlier free pool can consume the retry.
			// Give the skipped sweep first choice of this thread once.
			const next = reg.nextClaim;
			reg.nextClaim = null;
			if (next && next !== method) {
				missed.names.add(name);
				continue;
			}
			names.push(name);
			pools.set(name, reg);
			batchLimit = Math.min(batchLimit, available);
		}
		if (names.length === 0) return;
		const reserved = new Map();
		try {
			// Reserve before SQL awaits: dispatch, recovery and inline callers
			// share input permits. Sweeps also retain an immediately usable thread
			// through the claim and retries instead of entering the timed queue.
			for (const [name, reg] of pools) {
				const permits = [];
				reserved.set(name, permits);
				reg.reserving = method;
				for (let i = 0; i < batchLimit; i++) permits.push(reg.pool.reserveThread(maxPayloadBytes));
			}
			await claimRows(batchLimit, names);
		} finally {
			for (const [name, permits] of reserved) {
				const reg = pools.get(name);
				if (reg.reserving === method) reg.reserving = null;
				for (const permit of permits) permit.release();
			}
		}
		// A nearly full worker pool must not shrink the inline handlers' sweep.
		// Fill its remaining budget after the mixed FIFO claim has been started.
		if (inlineNames.length && batchLimit < limit) {
			await claimRows(limit - batchLimit, inlineNames);
		}
		delete failedSweeps[method === 'claimPending' ? 'dispatch' : 'recovery'];
	}
	function claimSweep(sweep, method, limit) {
		let running = false;
		const tick = async (retry, ready) => {
			try {
				await withTraceContext(defaultTracePlatform, null, async () => {
					if (running || destroyed || handlers.size === 0) return;
					const admission = {};
					// Skip this tick while the circuit is broken or somebody else
					// probes it. Otherwise the sweep may be the probe that closes it.
					try { admission.release = guardBreaker(b); } catch { return; }
					running = true;
					waiting.delete(sweep);
					trackWork(sweep);
					try {
						await sql.ensureTable();
						// Keep one budget across all releases. Only consume the turns
						// of pools we can actually query on this pass.
						const missed = retry ?? { tick, names: new Set(), remaining: limit };
						if (ready) for (const name of ready) missed.names.delete(name);
						await claimWithCapacity(method, missed.remaining, admission, ready, missed);
						if (!destroyed && missed.names.size && missed.remaining > 0) waiting.set(sweep, missed);
					} catch (error) {
						// Destroying the runner can interrupt the query. That says
						// nothing about the database. A refused statement or schema
						// fails on every sweep alike, so as a probe it would keep the
						// circuit open for all others that share it.
						const refused = b?.isHealthy === false
							&& (sql.schema.status().state === 'failed' || /^42/.test(sweepFailureCode(error)));
						if (!destroyed && !refused && admission.release) {
							pgFailure(b, error, admission.release);
							admission.release = undefined;
						}
						reportSweepFailure(sweep, error);
					} finally {
						// A sweep without a verdict must not keep the probe.
						admission.release?.();
						running = false;
						settleWork(sweep);
						resumeWorkers(sweep === 'dispatch' ? 'recovery' : 'dispatch');
						// The other sweep gets first choice, but it may have spent its
						// budget inline. Use any idle threads with our remaining budget.
						resumeWorkers(sweep);
					}
				});
			} catch (error) {
				reportSweepFailure(sweep, error);
			}
		};
		return () => tick();
	}

	// Cleanup passes are single-flight. Keep their admission through checkout,
	// work and commit, just as a claim sweep does through its last query.
	let cleanupAdmission;
	const cleanup = scheduleCleanup({
		client, table, kind: 'tasks', interval: cleanupInterval, metrics: m,
		healthy: () => !destroyed && (!b || b.isHealthy),
		ready() { cleanupAdmission = guardBreaker(b); return sql.ensureTable(); },
		success() { admittedBreaker(b, cleanupAdmission)?.success(); delete failedSweeps.cleanup; },
		failure(error) { pgFailure(b, error, cleanupAdmission); reportSweepFailure('cleanup', error); },
		async work(budget) {
			while (budget.available) {
				const limit = budget.limit;
				const count = await sql.deleteOldTerminal(budget, limit);
				if (count < limit) break;
			}
			// An enqueue receipt can outlive its task. A running task can
			// outlive its receipt deadline.
			while (budget.available) {
				const limit = budget.limit;
				const count = await sql.deleteExpiredReceipts(budget, limit);
				if (count < limit) break;
			}
		}
	});

	let backgroundQueue = null;
	if (m) {
		try {
			background = createBackgroundMetrics(m, 'task');
			backgroundQueue = samplePgBackgroundQueue(client, table,
				`SELECT records AS queued, input_bytes,
				        (SELECT extract(epoch from min(created_at)) * 1000 FROM ${table} WHERE status = 'pending') AS oldest,
				        extract(epoch from clock_timestamp()) * 1000 AS observed
				   FROM ${table}_pending WHERE scope = 'g'`, sql.ensureTable, background, reportPendingBytes);
		} catch (error) {
			cleanup.stop();
			throw error;
		}
	}

	if (autoMigrate) sql.schema.ready().catch(() => {});

	if (recoveryInterval > 0) {
		recoveryTimer = setIntervalTimer(claimSweep('recovery', 'reclaimStuck', recoveryBatchSize), recoveryInterval);
		if (recoveryTimer.unref) recoveryTimer.unref();
	}
	if (dispatchInterval > 0) {
		dispatchTimer = setIntervalTimer(claimSweep('dispatch', 'claimPending', dispatchBatchSize), dispatchInterval);
		if (dispatchTimer.unref) dispatchTimer.unref();
	}

	function destroy() {
		destroyed = true;
		waiting.clear();
		offShutdown();
		holdClose();
		if (!destroyController.signal.aborted) {
			destroyController.abort(operationError('TASK_RUNNER_DESTROYED', 'task runner destroyed'));
		}
		if (recoveryTimer) {
			clearIntervalTimer(recoveryTimer);
			recoveryTimer = null;
		}
		if (dispatchTimer) {
			clearIntervalTimer(dispatchTimer);
			dispatchTimer = null;
		}
		cleanup.stop();
		backgroundQueue?.stop();
		background?.stop();
		for (const reg of handlers.values()) {
			if (reg.pool) reg.pool.destroy();
		}
	}

	// Only a runner that claims rows has to stop before its client closes.
	if (recoveryInterval > 0 || dispatchInterval > 0) {
		try {
			offShutdown = onPgShutdown(client, () => {
				if (destroyed) return;
				clientClosing = true;
				destroy();
			});
		} catch {
			// The client is already closing. Do not claim rows it cannot return.
			clearIntervalTimer(recoveryTimer);
			clearIntervalTimer(dispatchTimer);
			recoveryTimer = dispatchTimer = null;
		}
	}

	return {
		register(name, handler, registrationOptions = {}) {
			if (typeof name !== 'string' || !NAME_PATTERN.test(name)) {
				throw new Error(`postgres tasks: invalid task name "${name}"`);
			}
			if (handlers.has(name)) {
				throw new Error(`postgres tasks: task "${name}" is already registered`);
			}
			if (handlers.size >= MAX_TASK_HANDLERS) {
				throw new Error(
					`postgres tasks: registered task count exceeded ${MAX_TASK_HANDLERS} ` +
					`-- registration is bootstrap-time, this number is already pathological`
				);
			}

			const workerOption = registrationOptions.worker;
			if (workerOption !== undefined) {
				if (handler !== null && handler !== undefined) {
					throw new Error(`postgres tasks: handler for "${name}" must be null/undefined when worker is provided (the handler lives in the worker file)`);
				}
				const path = workerOption instanceof URL || typeof workerOption === 'string'
					? workerOption
					: workerOption.path;
				if (!(path instanceof URL) && typeof path !== 'string') {
					throw new Error(`postgres tasks: worker.path for "${name}" must be a URL or string`);
				}
			} else {
				if (typeof handler !== 'function') {
					throw new Error(`postgres tasks: handler for "${name}" must be a function`);
				}
			}

			const retry = registrationOptions.retry;
			if (retry !== undefined) {
				if (!retry || typeof retry !== 'object') {
					throw new Error(`postgres tasks: retry must be an object`);
				}
				if (!Number.isInteger(retry.maxAttempts) || retry.maxAttempts < 1) {
					throw new Error(`postgres tasks: retry.maxAttempts must be a positive integer`);
				}
				if (retry.backoff !== undefined && typeof retry.backoff !== 'function') {
					throw new Error(`postgres tasks: retry.backoff must be a function`);
				}
				if (retry.on !== undefined && typeof retry.on !== 'function') {
					throw new Error(`postgres tasks: retry.on must be a function`);
				}
			}

			let executor;
			let pool = null;
			if (workerOption !== undefined) {
				const normalised = workerOption instanceof URL || typeof workerOption === 'string'
					? { path: workerOption }
					: workerOption;
				pool = createWorkerPool(normalised, name, { metrics: m, maxPayloadBytes });
				executor = (ctx, permit) => pool.run(ctx, permit);
			} else {
				executor = (ctx) => handler(ctx);
			}

			handlers.set(name, { executor, retry, pool, reserving: null, nextClaim: null, label: m ? mapTask(name) : null });
		},

		async run(name, runOptions = {}) {
			if (typeof name !== 'string' || !NAME_PATTERN.test(name)) {
				throw new Error(`postgres tasks: invalid task name "${name}"`);
			}
			if (!handlers.has(name)) {
				throw new UnknownTaskError(name);
			}
			const input = runOptions.input ?? null;
			// Validate at the CALLER boundary, before any storage interaction:
			// raised from inside the SQL helpers the same throw arrives
			// wrapped as a transient storage failure, and callers retry a
			// payload that can never fit.
			//
			// Keep these exact bytes for the INSERT. Stringifying a second time
			// is not merely redundant: a stateful toJSON can return a small
			// value here and an oversized one inside withBreaker, defeating the
			// caller-boundary classification this check exists to provide.
			const encodedInput = encodeTaskPayload(input, 'input', maxPayloadBytes);
			const idempotencyKey = runOptions.idempotencyKey;
			if (idempotencyKey !== undefined && (typeof idempotencyKey !== 'string' || idempotencyKey.length === 0)) {
				throw new Error(`postgres tasks: idempotencyKey must be a non-empty string`);
			}
			if (idempotencyKey !== undefined && idempotencyKey.length > 256) {
				throw new Error('postgres tasks: idempotencyKey must be at most 256 characters');
			}
			const { tracePlatform, traceContext } = producerTrace(runOptions);
			const requestId = resolveRequestId(runOptions, runOptions.platform ?? defaultTracePlatform);
			const stamp = _taskStamp(input, name);

			await sql.ensureTable();

			if (idempotency && idempotencyKey) {
				// Namespace by task name so the same user-supplied
				// idempotencyKey across different tasks lands in
				// different slots.
				const cacheKey = 'task:' + name + ':' + idempotencyKey;
				const acquireMeta = stamp.userId !== null
					? { user: stamp.userId, tenant: stamp.tenantId }
					: undefined;
				const { slot, lease } = await acquireTaskSlot(cacheKey, client, b, () => acquireMeta !== undefined
					? idempotency.acquire(cacheKey, undefined, acquireMeta)
					: idempotency.acquire(cacheKey), pgFailure);
				if (slot.acquired) {
					let result;
					// Use the cache namespace and actual owner. Switching identity
					// extractors need not change an untenanted user's retry key.
					const digest = parts => createHash('sha256').update(JSON.stringify(parts)).digest('hex');
					const scope = digest([lease?.namespace, name, idempotencyKey, stamp.tenantId, stamp.userId]);
					// Older receipts lack a cache namespace. They can still block
					// duplicate work, but cannot safely supply a result.
					const versions = stamp.tenantId === null ? [null, 1] : [1];
					const legacy = versions.map(v => digest([name, idempotencyKey, v, stamp.tenantId, stamp.userId]));
					const receipt = { scope, legacy, taskId: randomUuid(), lease };
					try {
						const publishRun = statement => sql.publishRun(statement, receipt);
						if (lease?.table) lease.commitResult = publishRun;
						const commitTask = async (taskId, fence, encodedResult) => {
							receipt.taskCommit = { fence, encodedResult };
							try {
								await slot.commit(JSON.parse(encodedResult));
								receipt.taskCommit = undefined;
								return receipt.taskCommitted === true;
							} catch (error) {
								if (receipt.inlineResult) {
									receipt.taskCommit = undefined;
									if (!receipt.taskCommitted) return false;
									receipt.cacheError = error;
									return true;
								}
								receipt.taskCommit = undefined;
								if (receipt.inlineStarted) {
									receipt.inlineStarted = false;
									// The combined statement changed nothing. Commit the task
									// separately, then let cacheRun use the original protocol.
									if (!definiteFailure(error)) throw error;
									return sql.commitRow(taskId, fence, encodedResult);
								}
								// Cache validation or admission failed before any SQL. Preserve
								// the durable task result and report the cache failure later.
								const committed = await sql.commitRow(taskId, fence, encodedResult);
								if (committed) receipt.cacheError = error;
								return committed;
							}
						};
						if (lease?.inline) receipt.commitTask = commitTask;
						result = await runWithoutCache(name, input, encodedInput, idempotencyKey, requestId, traceContext, tracePlatform, stamp, receipt);
					} catch (err) {
						// A lost commit reply is not a confirmed failure. Only
						// release a pointer whose task is durably failed.
						try {
							if (receipt.started && b?.isHealthy !== false) await sql.clearRun(scope, receipt.taskId, true);
						} catch { /* best-effort */ }
						try {
							await slot.abort();
						} catch {
							// Best-effort: never mask the original task failure.
						}
						throw err;
					}
					// The task has already durably committed; never abort the slot if
					// caching the result fails, or a retry would re-run side effects.
					try {
						const value = receipt.encodedResult === undefined ? result : JSON.parse(receipt.encodedResult);
						if (await sql.cacheRun(slot, receipt, value)) return result;
					} catch {
						// A rejected cache write must not tell the caller to repeat
						// committed work. Keep a database fallback across slot expiry.
						let recorded = false;
						let uncertain = false;
						try {
							const current = await withBreaker(b, () => sql.readReceipt(scope));
							recorded = current?.id === receipt.taskId && current.expires !== '0';
							uncertain = recorded && current.input === 'publishing';
						} catch { /* The durable result remains the caller's answer. */ }
						emitRegisteredFailure(EXTENSIONS_ERROR_IDS.POSTGRES_TASKS_RESULT_CACHE, { attributes: uncertain ? { operation: 'confirm' } : { recorded } });
						return result;
					}
					// The cache now controls expiry and explicit invalidation.
					try { await withBreaker(b, () => sql.clearRun(scope, receipt.taskId, false)); }
					catch {
						emitRegisteredFailure(EXTENSIONS_ERROR_IDS.POSTGRES_TASKS_RESULT_CACHE, { attributes: { operation: 'release' } });
					}
					return result;
				}
				if (slot.pending) {
					throw new TaskInFlightError(idempotencyKey);
				}
				mIdemHit?.inc();
				return slot.result;
			}

			return runWithoutCache(name, input, encodedInput, idempotencyKey, requestId, traceContext, tracePlatform, stamp);
		},

		async enqueue(name, runOptions = {}) {
			if (typeof name !== 'string' || !NAME_PATTERN.test(name)) {
				throw new Error(`postgres tasks: invalid task name "${name}"`);
			}
			const input = runOptions.input ?? null;
			// Validate at the CALLER boundary, before any storage interaction:
			// raised from inside the SQL helpers the same throw arrives
			// wrapped as a transient storage failure, and callers retry a
			// payload that can never fit.
			//
			// Keep these exact bytes for the INSERT. Stringifying a second time
			// is not merely redundant: a stateful toJSON can return a small
			// value here and an oversized one inside withBreaker, defeating the
			// caller-boundary classification this check exists to provide.
			const encodedInput = encodeTaskPayload(input, 'input', maxPayloadBytes);
			const idempotencyKey = runOptions.idempotencyKey;
			if (idempotencyKey !== undefined && (typeof idempotencyKey !== 'string' || idempotencyKey.length === 0)) {
				throw new Error(`postgres tasks: idempotencyKey must be a non-empty string`);
			}
			if (idempotencyKey !== undefined && idempotencyKey.length > 256) {
				throw new Error('postgres tasks: idempotencyKey must be at most 256 characters');
			}
			const producer = producerTrace(runOptions);
			const tracePlatform = producer.tracePlatform;
			let traceContext = producer.traceContext;
			const requestId = resolveRequestId(runOptions, runOptions.platform ?? defaultTracePlatform);
			const stamp = _taskStamp(input, name);

			await sql.ensureTable();

			const taskId = randomUuid();
			const refused = await runTraceOperation(tracePlatform, 'postgres.tasks.enqueue', 'producer', traceContext, POSTGRES_TRACE_ATTRIBUTES, (currentTraceContext) => {
				traceContext = currentTraceContext;
				return withBreaker(b, transactionScope => sql.insertPending(
					taskId,
					name,
					encodedInput,
					idempotencyKey,
					requestId,
					stamp,
					traceContext,
					transactionScope
				));
			});
			if (refused) rejectCapacity(refused);
			fireStateChange({
				taskId,
				name,
				oldStatus: null,
				newStatus: 'pending',
				attempt: 0,
				requestId: requestId ?? null,
				traceContext
			});
			mEnqueued?.inc(taskLabels(name));
			return taskId;
		},

		async enqueueOnce(name, onceOptions) {
			const { tenantId, key, scope } = receiptScope(name, onceOptions, 'enqueueOnce');
			const ttlMs = onceOptions.dedupTtlMs ?? DEFAULT_DEDUP_TTL_MS;
			if (!Number.isInteger(ttlMs) || ttlMs < 1 || ttlMs > MAX_DEDUP_TTL_MS) {
				throw new Error(`postgres tasks: enqueueOnce dedupTtlMs must be a positive integer of at most ${MAX_DEDUP_TTL_MS} (30 days), got ${describeValue(ttlMs)}`);
			}
			// Encoded once: these exact bytes are both the task input and the
			// receipt's identity, so a stateful toJSON cannot make them differ.
			const input = onceOptions.input ?? null;
			const encodedInput = encodeTaskPayload(input, 'input', maxPayloadBytes);
			const stamp = _taskStamp(input, name);
			if (stamp.version === 1 && stamp.userId !== null && stamp.tenantId !== tenantId) {
				throw new TypeError('postgres tasks: enqueueOnce forgetIdentity returned an owner in another tenant than tenantId');
			}
			const producer = producerTrace(onceOptions);
			const tracePlatform = producer.tracePlatform;
			let traceContext = producer.traceContext;
			const requestId = resolveRequestId(onceOptions, onceOptions.platform ?? defaultTracePlatform);

			await sql.ensureTable();

			const inserted = (receipt) => {
				fireStateChange({ taskId: receipt.taskId, name, oldStatus: null, newStatus: 'pending', attempt: 0, requestId: requestId ?? null, traceContext });
				mEnqueued?.inc(taskLabels(name));
				return receipt;
			};
			for (let round = 0; round < RECEIPT_ROUNDS; round++) {
				const taskId = randomUuid();
				let receipt;
				try {
					receipt = await runTraceOperation(tracePlatform, 'postgres.tasks.enqueue', 'producer', traceContext, POSTGRES_TRACE_ATTRIBUTES, (currentTraceContext) => {
						traceContext = currentTraceContext;
						return withBreaker(b, transactionScope => sql.admit(scope, taskId, name, encodedInput, key, requestId, stamp, traceContext, ttlMs, transactionScope));
					});
				} catch (error) {
					if (definiteFailure(error)) throw error;
					// The reply was lost: only the primary's mapping can say what
					// happened. Our own task id there proves the commit; an equal
					// submission's receipt is equally valid; anything else, or no
					// answer, leaves the outcome open.
					let row = null;
					try { row = await sql.readReceipt(scope); } catch { /* unanswered: unknown */ }
					if (row && row.id === taskId) return inserted(receiptOf(row));
					if (row?.live && sameSubmission(row, encodedInput, stamp)) return receiptOf(row);
					throw new TaskEnqueueOutcomeUnknownError(tenantId, name, key, error);
				}
				if (receipt?.refused) rejectCapacity(receipt.refused);
				if (receipt?.matched === false) throw new TaskEnqueueConflictError(tenantId, name, key);
				if (receipt) return receipt.matched ? receiptOf(receipt) : inserted(receiptOf(receipt));
				// Another writer won the scope between the check and the upsert.
				const row = await withBreaker(b, () => sql.readReceipt(scope));
				if (row?.live) {
					if (sameSubmission(row, encodedInput, stamp)) return receiptOf(row);
					throw new TaskEnqueueConflictError(tenantId, name, key);
				}
			}
			throw new TaskEnqueueUnsettledError(tenantId, name, key);
		},

		async lookupEnqueueReceipt(name, query) {
			const { scope } = receiptScope(name, query, 'lookupEnqueueReceipt');
			await sql.ensureTable();
			const row = await withBreaker(b, () => sql.readReceipt(scope));
			return row?.live ? receiptOf(row) : null;
		},

		async await(taskId, awaitOptions = {}) {
			if (typeof taskId !== 'string' || taskId.length === 0) {
				throw new Error('postgres tasks: taskId must be a non-empty string');
			}
			if (!UUID_PATTERN.test(taskId)) {
				throw new Error('postgres tasks: taskId must be a valid UUID');
			}
			const pollInterval = awaitOptions.pollInterval !== undefined ? awaitOptions.pollInterval : awaitPollInterval;
			const timeout = awaitOptions.timeout !== undefined ? awaitOptions.timeout : awaitTimeout;
			if (!Number.isInteger(pollInterval) || pollInterval < 1) {
				throw new Error('postgres tasks: awaitPollInterval must be a positive integer');
			}
			if (!Number.isInteger(timeout) || timeout < 0) {
				throw new Error('postgres tasks: awaitTimeout must be a non-negative integer');
			}

			const start = monotonicNow();
			let status = 'unknown';
			while (true) {
				/** @type {any} */
				let row, refused;
				try {
					await sql.ensureTable();
					row = await withBreaker(b, () => sql.readRow(taskId));
				} catch (error) {
					// A query the full client refused says nothing about the task. Any
					// number of callers can wait here, so none passes the limit.
					if (!refusedBeforeAdmission(error)) throw error;
					refused = error;
				}
				if (!refused) {
					if (!row) {
						const error = new Error(`postgres tasks: task "${taskId}" not found`);
						error.code = 'TASK_NOT_FOUND';
						throw error;
					}
					if (row.status === 'committed') return decodeJsonb(row.result);
					if (row.status === 'failed') throw deserialiseError(decodeErrorJsonb(row.error));
					status = row.status;
				}

				if (timeout > 0 && monotonicNow() - start >= timeout) {
					const error = new Error(`postgres tasks: await timeout for task "${taskId}" (waited ${timeout}ms, status=${status})`, refused && { cause: refused });
					error.code = 'TASK_AWAIT_TIMEOUT';
					throw error;
				}

				const remainingTimeout = timeout > 0 ? Math.max(1, timeout - (monotonicNow() - start)) : pollInterval;
				await delay(Math.min(pollInterval, remainingTimeout), destroyController.signal);
			}
		},

		ready: sql.schema.ready,
		status: sql.schema.status,
		recheck: sql.schema.recheck,
		sweepFailures: () => sweepFailureSnapshot(failedSweeps),

		async list(listOptions = {}) {
			const includeStack = listOptions.includeStack;
			if (includeStack !== undefined && typeof includeStack !== 'boolean') {
				throw new Error('postgres tasks: list.includeStack must be a boolean');
			}
			const filterName = listOptions.name;
			if (filterName !== undefined && (typeof filterName !== 'string' || filterName.length === 0)) {
				throw new Error('postgres tasks: list.name must be a non-empty string');
			}
			const filterStatus = listOptions.status;
			if (filterStatus !== undefined && filterStatus !== 'pending' && filterStatus !== 'running' && filterStatus !== 'committed' && filterStatus !== 'failed') {
				throw new Error('postgres tasks: list.status must be one of pending|running|committed|failed');
			}
			const limit = listOptions.limit !== undefined ? listOptions.limit : 50;
			if (!Number.isInteger(limit) || limit < 1 || limit > 1000) {
				throw new Error('postgres tasks: list.limit must be an integer in [1, 1000]');
			}
			const offset = listOptions.offset !== undefined ? listOptions.offset : 0;
			if (!Number.isInteger(offset) || offset < 0) {
				throw new Error('postgres tasks: list.offset must be a non-negative integer');
			}
			await sql.ensureTable();
			const rows = await withBreaker(b, () => sql.listRows({
				name: filterName ?? null,
				status: filterStatus ?? null,
				limit,
				offset
			}));
			return rows.map(row => shapeTaskRow(row, includeStack === true));
		},

		async pendingStats() {
			await sql.ensureTable();
			return withBreaker(b, () => sql.pendingStats());
		},

		async counts(countOptions = {}) {
			const filterName = countOptions.name;
			if (filterName !== undefined && (typeof filterName !== 'string' || filterName.length === 0)) {
				throw new Error('postgres tasks: counts.name must be a non-empty string');
			}
			await sql.ensureTable();
			return withBreaker(b, () => sql.countByStatus({ name: filterName ?? null }));
		},

		/**
		 * Right-to-erasure (`live.forget`): delete every task row and
		 * receipt stamped with this user's id (requires a `forgetUserId` or
		 * `forgetIdentity` extractor; a no-op otherwise).
		 *
		 * With `forgetIdentity` the purge deletes exactly the rows stamped with
		 * `(tenantId, userId)`, null being only the untenanted scope, and rejects
		 * with `code: 'ERASURE_INCOMPLETE'` and `legacyResidue: true` while rows
		 * without a qualified stamp remain that carry this raw user id or no user
		 * id at all: their tenant is unknown, so they are kept and reported.
		 *
		 * With `forgetUserId`, `tenantId` does NOT scope this store, and is accepted only so the
		 * method matches the uniform purge contract. Tenancy is carried on wire
		 * topics (`@t/<tenantId>/<topic>`) and a task is keyed by NAME, not by
		 * topic, so a task row carries no tenant dimension to filter on. The
		 * erasure therefore spans tenants: pass a tenant-qualified value from
		 * `forgetUserId` if a deployment needs task rows partitioned. Stated
		 * here rather than implied, because the sibling stores DO scope and a
		 * silent difference between them is what made one tenant's erasure
		 * reach another's data.
		 *
		 * @param {string | null} tenantId - The exact scope with forgetIdentity; ignored with forgetUserId.
		 * @param {string} userId
		 * @returns {Promise<number>} task rows and receipts removed
		 */
		async purgeUser(tenantId, userId) {
			if ((!forgetUserId && !qualified) || typeof userId !== 'string' || userId.length === 0) return 0;
			if (qualified) {
				const identity = purgeIdentity(tenantId, userId, 'postgres tasks: purgeUser');
				await sql.ensureTable();
				const { removed, residue } = await withBreaker(b, transactionScope => sql.deleteByIdentity(identity, transactionScope));
				if (residue) throw legacyResidueError('ERASURE_INCOMPLETE', 'postgres tasks: rows written without forgetIdentity name no tenant and may hold this user', removed);
				return removed;
			}
			await sql.ensureTable();
			const { removed, unread } = await withBreaker(b, transactionScope => sql.deleteByUser(userId, forgetUserId, transactionScope));
			// A raw user id is global. The composed store's tenant-specific
			// purge cannot reach slots written without a tenant.
			if (tenantId != null && idempotency?.purgeUser) await idempotency.purgeUser(null, userId);
			if (unread.count) throw unreadableErasure('postgres tasks', table, 'svti_tasks_id', unread, removed);
			return removed;
		},

		async takeover(taskId) {
			if (typeof taskId !== 'string' || taskId.length === 0) {
				throw new Error('postgres tasks: taskId must be a non-empty string');
			}
			if (!UUID_PATTERN.test(taskId)) return false;
			await sql.ensureTable();
			const expiredFence = await withBreaker(b, () => sql.expireFence(taskId));
			if (!expiredFence) return false;
			// Best-effort: the row no longer carries this fence, so the next
			// heartbeat of the old attempt fails with or without the mirror key.
			if (fenceProvider) {
				try { await fenceProvider.release(taskId, expiredFence); } catch { /* best-effort */ }
			}
			return true;
		},

		destroy
	};

	function runWithoutCache(name, input, encodedInput, idempotencyKey, requestId, traceContext, tracePlatform, stamp, receipt) {
		// Foreground caller: must report the CANONICAL outcome (and the idempotency
		// store caches whatever this returns), so poll the durable row on a lost
		// fence rather than surfacing the stale local attempt.
		const pool = handlers.get(name).pool;
		const permit = pool?.reserve(Buffer.byteLength(encodedInput));
		try {
			// Worker queues retain the bounded JSON snapshot that was persisted,
			// not a caller-owned object that may grow or change while waiting.
			const workerInput = pool ? JSON.parse(encodedInput) : input;
			return runRegisteredTask(name, workerInput, idempotencyKey, receipt?.taskId ?? randomUuid(), 1, null, requestId, traceContext, tracePlatform, true, encodedInput, permit, undefined, stamp, receipt, 1);
		} catch (error) { permit?.release(); throw error; }
	}
}

/**
 * Shape a row from listRows() (raw SQL row) into the public `TaskRow`
 * shape: camelCase keys, Date instances for timestamps, parsed error.
 * Internal `fence` column is intentionally excluded (it's a UUID with no
 * caller value and surfacing it invites misuse).
 */
function summarizeTaskError(stored) {
	if (!stored || typeof stored !== 'object') return stored;
	const error = {
		name: typeof stored.name === 'string' ? stored.name : 'Error',
		message: typeof stored.message === 'string' ? stored.message : ''
	};
	if (typeof stored.code === 'string' || Number.isFinite(stored.code)) error.code = stored.code;
	if (stored.truncated === true) error.truncated = true;
	if (stored.unserialisable === true) error.unserialisable = true;
	return error;
}

function shapeTaskRow(row, includeStack) {
	const stored = decodeErrorJsonb(row.error) ?? null;
	const error = stored !== null && !includeStack ? summarizeTaskError(stored) : stored;
	return {
		id: row.id,
		name: row.name,
		input: decodeJsonb(row.input),
		status: row.status,
		result: decodeJsonb(row.result),
		error,
		attempts: row.attempts,
		requestId: row.request_id ?? null,
		traceContext: carriedTraceContext(row),
		createdAt: row.created_at,
		updatedAt: row.updated_at,
		fenceExpiresAt: row.fence_expires_at
	};
}

// Resolve a request id from run / enqueue options. Explicit `requestId`
// takes precedence over the platform-extracted one so callers can override
// when running outside an HTTP/WS request context (cron, background sweep).
function resolveRequestId(opts, platform) {
	if (typeof opts.requestId === 'string' && opts.requestId.length > 0) {
		return opts.requestId;
	}
	const fromPlatform = platform && platform.requestId;
	if (typeof fromPlatform === 'string' && fromPlatform.length > 0) {
		return fromPlatform;
	}
	return null;
}
