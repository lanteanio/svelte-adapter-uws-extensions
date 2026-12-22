/**
 * Internal task-runner errors and structured serialisation helpers.
 *
 * `TaskInFlightError` and `UnknownTaskError` are re-exported from `./tasks.js`
 * as part of the public API; consumers should import them from there.
 *
 * @module svelte-adapter-uws-extensions/postgres/_tasks-errors
 */

import { sanitizeErrorText } from '../shared/diagnostic.js';

const MAX_TASK_ERROR_NAME_CHARS = 256;
const MAX_TASK_ERROR_MESSAGE_CHARS = 2048;
const MAX_TASK_ERROR_STACK_CHARS = 8192;
const MAX_TASK_ERROR_CAUSE_DEPTH = 4;

/**
 * Sanitize error text before capping length so credentials spanning the cutoff
 * are masked completely rather than leaving partial secret fragments behind.
 *
 * @param {string} value
 * @param {number} maxChars
 * @returns {string}
 */
function boundSanitizedText(value, maxChars) {
	const cleaned = sanitizeErrorText(value);
	return cleaned.length > maxChars ? cleaned.slice(0, maxChars) : cleaned;
}

/**
 * Thrown on lost slot ownership or while a receipt blocks a new attempt.
 * The caller may retry after a backoff.
 */
export class TaskInFlightError extends Error {
	constructor(idempotencyKey) {
		super(`task in flight for idempotency key "${idempotencyKey}"`);
		this.name = 'TaskInFlightError';
		this.code = 'TASK_IN_FLIGHT';
		this.idempotencyKey = idempotencyKey;
	}
}

/**
 * Thrown when run() is called for an unregistered task name. The recovery
 * loop logs but does not throw on unknown names (the handler may live on a
 * different deployment).
 */
export class UnknownTaskError extends Error {
	constructor(name) {
		super(`no handler registered for task "${name}"`);
		this.name = 'UnknownTaskError';
		this.code = 'UNKNOWN_TASK';
		this.taskName = name;
	}
}

/**
 * Thrown by `run()` when this worker lost its fence before it could record an
 * outcome. Either another worker superseded it and the canonical result did
 * not become durable within `awaitTimeout`, or no renewal was confirmed in
 * time; `cause` then holds what the local attempt ended with. That is no failed
 * task: another worker owns it, or recovery runs it again. This caller cannot
 * report a canonical value, so it throws rather than returning its own stale
 * local attempt (which could differ from the durable row and, via the
 * idempotency store, be cached). Retry, or `await(taskId)`, to read the
 * canonical outcome once it lands.
 *
 * Stable contract: `err.code === 'TASK_FENCE_LOST'`.
 */
export class TaskFenceLostError extends Error {
	constructor(taskId, taskName, lastStatus, options) {
		super(options
			? `task "${taskId}" (${taskName}) could not renew its fence, and its outcome is not known yet`
			: `task "${taskId}" (${taskName}) was fenced out by another worker and its canonical outcome did not become terminal within awaitTimeout (last status="${lastStatus}")`, options);
		this.name = 'TaskFenceLostError';
		this.code = 'TASK_FENCE_LOST';
		this.taskId = taskId;
		this.taskName = taskName;
	}
}

/** A configured table, tenant, principal or input byte limit refused a new pending task. */
export class TaskEnqueueCapacityError extends Error {
	constructor(limit) {
		super(`postgres tasks: pending queue capacity reached (${limit})`);
		this.name = 'TaskEnqueueCapacityError';
		this.code = 'TASK_ENQUEUE_CAPACITY';
		this.limit = limit;
	}
}

/**
 * Thrown by `enqueueOnce()` when a live receipt for the same tenant, task
 * name and idempotency key maps different input bytes or a different erasure
 * owner. Nothing was inserted and no handler runs for this call.
 *
 * Stable contract: `err.code === 'TASK_ENQUEUE_CONFLICT'`.
 */
export class TaskEnqueueConflictError extends Error {
	constructor(tenantId, taskName, idempotencyKey) {
		super(`a live enqueue receipt for task "${taskName}" and this idempotency key holds different input or a different owner`);
		this.name = 'TaskEnqueueConflictError';
		this.code = 'TASK_ENQUEUE_CONFLICT';
		this.tenantId = tenantId;
		this.taskName = taskName;
		this.idempotencyKey = idempotencyKey;
	}
}

/**
 * Thrown by `enqueueOnce()` when the reply to its insert was lost and the
 * authoritative read could not establish whether it committed. The task may
 * exist. Recover with `lookupEnqueueReceipt()` or retry the same submission
 * with the same key; never substitute a new key.
 *
 * Stable contract: `err.code === 'TASK_ENQUEUE_OUTCOME_UNKNOWN'`.
 */
export class TaskEnqueueOutcomeUnknownError extends Error {
	constructor(tenantId, taskName, idempotencyKey, cause) {
		super(`the outcome of enqueueOnce for task "${taskName}" is unknown; retry the same submission or look up its receipt`, { cause });
		this.name = 'TaskEnqueueOutcomeUnknownError';
		this.code = 'TASK_ENQUEUE_OUTCOME_UNKNOWN';
		this.tenantId = tenantId;
		this.taskName = taskName;
		this.idempotencyKey = idempotencyKey;
	}
}

/**
 * Thrown by `enqueueOnce()` when every attempt found the receipt for its key
 * live at insert time and gone or expired by the time it was read. Each
 * attempt inserted nothing, so retrying the same submission is safe.
 *
 * Stable contract: `err.code === 'TASK_ENQUEUE_UNSETTLED'`.
 */
export class TaskEnqueueUnsettledError extends Error {
	constructor(tenantId, taskName, idempotencyKey) {
		super(`enqueueOnce for task "${taskName}" found its receipt replaced or expiring on every attempt and inserted nothing; retry the same submission`);
		this.name = 'TaskEnqueueUnsettledError';
		this.code = 'TASK_ENQUEUE_UNSETTLED';
		this.tenantId = tenantId;
		this.taskName = taskName;
		this.idempotencyKey = idempotencyKey;
	}
}

/**
 * Convert an Error (or anything else) into a JSON-safe shape for storage
 * in the tasks table or transport across a worker-thread boundary.
 *
 * @param {unknown} err
 * @returns {{ name: string, message: string, stack?: string, code?: unknown, cause?: unknown }}
 */
export function serialiseError(err, opts, depth = 0) {
	let truncated = false;
	const bound = (value, maxChars) => {
		const cleaned = sanitizeErrorText(value);
		if (cleaned.length > maxChars) {
			truncated = true;
			return cleaned.slice(0, maxChars);
		}
		return cleaned;
	};
	if (!err || typeof err !== 'object') {
		const out = { message: bound(String(err), MAX_TASK_ERROR_MESSAGE_CHARS), name: 'Error' };
		if (truncated) out.truncated = true;
		return out;
	}
	const rawName = err.name || 'Error';
	const rawMessage = err.message || String(err);
	/** @type {Record<string, any>} */
	const out = {
		name: typeof rawName === 'string' ? bound(rawName, MAX_TASK_ERROR_NAME_CHARS) : rawName,
		message: typeof rawMessage === 'string' ? bound(rawMessage, MAX_TASK_ERROR_MESSAGE_CHARS) : rawMessage
	};
	const stack = err.stack;
	if (stack) {
		out.stack = typeof stack === 'string' ? bound(stack, MAX_TASK_ERROR_STACK_CHARS) : stack;
	}
	const MAX_CAUSE_ENTRIES = 64;
	/**
	 * Recursively sanitize and bound non-Error `cause` payloads while preserving
	 * plain-object/array structure. Unserializable values (BigInt, cycles, throwing
	 * getters/toJSON) are allowed to propagate or be flagged so callers never
	 * persist raw credentials or unbounded blobs.
	 */
	const sanitizeCause = (value, currentDepth, seen) => {
		if (value instanceof Error) return serialiseError(value, opts, currentDepth);
		if (typeof value === 'string') return bound(value, MAX_TASK_ERROR_MESSAGE_CHARS);
		if (value === null || typeof value === 'boolean' || typeof value === 'number') return value;
		if (typeof value === 'bigint') {
			throw new TypeError('Do not know how to serialize a BigInt');
		}
		if (typeof value !== 'object') return value;
		if (seen.has(value)) {
			// Preserve circular-cause rejection semantics for encodeTaskError.
			throw new TypeError('Converting circular structure to JSON');
		}
		if (currentDepth >= MAX_TASK_ERROR_CAUSE_DEPTH) {
			truncated = true;
			return '[Truncated]';
		}
		seen.add(value);
		try {
			if (typeof value.toJSON === 'function') {
				const jsonVal = value.toJSON();
				if (jsonVal !== value) return sanitizeCause(jsonVal, currentDepth + 1, seen);
			}
			if (Array.isArray(value)) {
				const len = Math.min(value.length, MAX_CAUSE_ENTRIES);
				if (value.length > MAX_CAUSE_ENTRIES) truncated = true;
				const arr = new Array(len);
				for (let i = 0; i < len; i++) {
					arr[i] = sanitizeCause(value[i], currentDepth + 1, seen);
				}
				return arr;
			}
			const keys = Object.keys(value);
			const len = Math.min(keys.length, MAX_CAUSE_ENTRIES);
			if (keys.length > MAX_CAUSE_ENTRIES) truncated = true;
			/** @type {Record<string, any>} */
			const obj = {};
			for (let i = 0; i < len; i++) {
				const k = keys[i];
				const safeKey = bound(k, MAX_TASK_ERROR_NAME_CHARS);
				Object.defineProperty(obj, safeKey, {
					value: sanitizeCause(value[k], currentDepth + 1, seen),
					enumerable: true,
					configurable: true,
					writable: true
				});
			}
			return obj;
		} finally {
			seen.delete(value);
		}
	};
	// cause is opt-in: handlers routinely attach config-bearing
	// causes (connection errors carry DSNs/credentials) and the persisted
	// row is re-served to dashboards via await()/list().
	if (opts && opts.includeCause === true) {
		const cause = err.cause;
		if (cause !== undefined) {
			if (depth < MAX_TASK_ERROR_CAUSE_DEPTH) {
				try {
					out.cause = sanitizeCause(cause, depth + 1, new Set());
				} catch { /* skip un-serialisable cause */ }
			} else {
				truncated = true;
			}
		}
	}
	const code = err.code;
	if (code !== undefined) {
		out.code = typeof code === 'string' ? bound(code, MAX_TASK_ERROR_NAME_CHARS) : code;
	}
	if (truncated) out.truncated = true;
	return out;
}

/**
 * Read one property once, and only accept it if it is already a string.
 *
 * Reading twice - a `typeof` check and then a `.slice()` - is not the same
 * as reading once: an accessor is free to return a string to the check and
 * an object with its own `slice` to the use, which puts an arbitrary value
 * back into a shape whose whole purpose is that it cannot fail to encode.
 *
 * @param {any} obj
 * @param {string} key
 * @param {number} max
 * @returns {string | undefined}
 */
function readString(obj, key, max) {
	let raw;
	try { raw = obj[key]; } catch { return undefined; }
	if (typeof raw !== 'string') return undefined;
	return boundSanitizedText(raw, max);
}

/**
 * Last-resort shape for an error that cannot be serialised at all.
 * Every field is a primitive read once and coerced, so the result is
 * always JSON-encodable.
 *
 * @param {unknown} err
 * @returns {Record<string, any>}
 */
export function unserialisableErrorShape(err) {
	/** @type {Record<string, any>} */
	const out = { name: 'Error', message: 'error could not be serialised', unserialisable: true };
	if (err && typeof err === 'object') {
		const name = readString(err, 'name', 256);
		if (name !== undefined) out.name = name;
		const message = readString(err, 'message', 2048);
		if (message !== undefined) out.message = message;
		let code;
		try { code = /** @type {any} */ (err).code; } catch { code = undefined; }
		const t = typeof code;
		if (t === 'string') out.code = boundSanitizedText(code, MAX_TASK_ERROR_NAME_CHARS);
		else if (t === 'number' || t === 'boolean') out.code = code;
		else if (t === 'bigint') out.code = String(code);
	}
	return out;
}

/**
 * Total wrapper around `serialiseError`: never throws, for any input.
 *
 * `serialiseError` reads `name`, `message`, `stack`, `code` and `cause`
 * straight off the error, and any of those can be an accessor that throws -
 * a source-map or APM hook installing its own `stack` getter is the ordinary
 * way it happens. BOTH surfaces that re-serve a handler error go through
 * here, because a throw on either one is silent: on the persistence path it
 * strands the row, and on the event path it skips the terminal transition
 * and the failure counter while replacing the caller's error with the
 * getter's.
 *
 * @param {unknown} err
 * @param {{ includeCause?: boolean }} [opts]
 * @returns {Record<string, any>}
 */
export function serialiseErrorSafe(err, opts) {
	let out;
	try {
		out = serialiseError(err, opts);
	} catch {
		return unserialisableErrorShape(err);
	}
	// Not throwing is not enough. `serialiseError` can SUCCEED and still hand
	// back an object JSON cannot encode - `code` is copied verbatim, and so is
	// a non-Error `cause` when opted in - and every consumer of this shape
	// encodes it: the row stringifies it, and a listener that JSON-logs the
	// state-change event throws inside a callback whose errors are swallowed,
	// so the failure event vanishes with only "listener threw" in its place.
	try {
		JSON.stringify(out);
	} catch {
		return unserialisableErrorShape(err);
	}
	return out;
}

/**
 * Serialise for the in-process worker_threads transport.
 *
 * This is a different problem from the persisted row. Nothing here is
 * stored or re-served to a dashboard, so the reason `cause` is withheld on
 * the persistence path does not apply: dropping it across the thread
 * boundary only breaks the caller's own `retry.on(err => err.cause...)`
 * predicate, and does so silently, on the one code path where the runner's
 * `serializeErrorCause` option cannot reach.
 *
 * Every field is made structured-clone-safe, not just `cause`. A handler can
 * attach anything anywhere, and an uncloneable value makes `postMessage`
 * throw inside the harness - turning a task failure into a LOST REPLY, which
 * the pool can only resolve by timing out. `code` is copied verbatim by
 * `serialiseError` and is just as able to hold a function or a symbol as
 * `cause` is, and reading the error at all can throw, so the whole build goes
 * through the total path first.
 *
 * @param {unknown} err
 * @returns {{ name: string, message: string, stack?: string, code?: unknown, cause?: unknown }}
 */
export function serialiseErrorForTransport(err) {
	const out = serialiseErrorSafe(err, { includeCause: true });
	// Checked as a WHOLE, not field by field. `name`, `message` and `stack`
	// are copied verbatim by `serialiseError` and are just as able to hold an
	// object as `code` and `cause` are - and an object carrying a `toJSON`
	// passes a JSON round-trip while still failing structuredClone. Any single
	// survivor makes `postMessage` throw INSIDE the harness, which never
	// surfaces as a task failure: it loses the reply, and the pool can only
	// resolve that by timing out.
	if (isCloneable(out)) return out;

	/** @type {Record<string, any>} */
	const repaired = { name: forceString(out.name, 'Error'), message: forceString(out.message, '') };
	if (typeof out.stack === 'string') repaired.stack = out.stack;
	for (const key of ['code', 'cause']) {
		const v = out[key];
		if (v === undefined) continue;
		if (isCloneable(v)) { repaired[key] = v; continue; }
		let coerced;
		try { coerced = JSON.parse(JSON.stringify(v)); } catch { coerced = undefined; }
		if (coerced !== undefined && isCloneable(coerced)) { repaired[key] = coerced; continue; }
		// Keep an identifying trace of a `code`; a `cause` has no compact
		// stand-in worth inventing.
		if (key === 'code') {
			const s = forceString(v, '');
			if (s) repaired.code = s.slice(0, 256);
		}
	}
	return isCloneable(repaired)
		? repaired
		: { name: 'Error', message: 'error could not be transported across the worker boundary' };
}

/**
 * @param {unknown} v
 * @returns {boolean}
 */
function isCloneable(v) {
	try { structuredClone(v); return true; } catch { return false; }
}

/**
 * @param {unknown} v
 * @param {string} fallback
 * @returns {string}
 */
function forceString(v, fallback) {
	if (typeof v === 'string') return v;
	if (v === undefined || v === null) return fallback;
	try { return String(v); } catch { return fallback; }
}

/**
 * Reverse of `serialiseError`. Reconstructs an Error from the stored shape.
 *
 * @param {unknown} payload
 * @returns {Error}
 */
export function deserialiseError(payload) {
	if (!payload || typeof payload !== 'object') {
		return new Error(String(payload));
	}
	const err = new Error(payload.message);
	err.name = payload.name || 'Error';
	if (payload.stack) err.stack = payload.stack;
	if (payload.cause !== undefined) err.cause = payload.cause;
	if (payload.code !== undefined) err.code = payload.code;
	return err;
}
