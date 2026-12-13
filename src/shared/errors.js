import { types as utilTypes } from 'node:util';

const WS_CLOSED_BRAND = Symbol.for('lantean.error.ws-closed.v1');
const SUBSCRIBE_DENIED_BRAND = Symbol.for('lantean.error.subscribe-denied.v1');

/**
 * Brand check for a class's own `instanceof`, so the same error thrown by the
 * adapter matches. A subclass keeps the ordinary prototype check.
 * @param {Function} self
 * @param {Function} base
 * @param {symbol} brand
 * @param {unknown} value
 */
export function brandedInstance(self, base, brand, value) {
	if (self !== base) return Function.prototype[Symbol.hasInstance].call(self, value);
	if (value === null || typeof value !== 'object' || /** @type {any} */ (value)[brand] !== true) return false;
	return typeof Error.isError === 'function' ? Error.isError(value) : utilTypes.isNativeError(value);
}

/**
 * Thrown when a connection to an external service (Redis, Postgres) fails.
 */
export class ConnectionError extends Error {
	/**
	 * @param {string} service - e.g. 'redis', 'postgres'
	 * @param {string} detail
	 * @param {Error} [cause]
	 */
	constructor(service, detail, cause) {
		super(`${service}: ${detail}`);
		this.name = 'ConnectionError';
		this.code = 'CONNECTION_FAILED';
		this.service = service;
		if (cause) this.cause = cause;
	}
}

const NETWORK_FAILURES = new Set([
	'ENOTFOUND', 'EAI_AGAIN', 'ECONNREFUSED', 'ECONNRESET', 'ECONNABORTED',
	'EPIPE', 'ENETUNREACH', 'EHOSTUNREACH', 'EHOSTDOWN', 'ENETDOWN'
]);

export function isNetworkFailure(code) {
	return NETWORK_FAILURES.has(code);
}

/**
 * Thrown when an operation times out.
 */
export class TimeoutError extends Error {
	/**
	 * @param {string} service
	 * @param {string} operation
	 * @param {number | undefined} ms - Some drivers report only which deadline expired.
	 * @param {Error} [cause]
	 */
	constructor(service, operation, ms, cause) {
		super(`${service}: ${operation} timed out` + (ms === undefined ? '' : ` after ${ms}ms`));
		this.name = 'TimeoutError';
		this.code = 'OPERATION_TIMEOUT';
		this.service = service;
		if (ms !== undefined) this.ms = ms;
		if (cause) this.cause = cause;
	}
}

/**
 * Thrown when an idempotency-store `commit(result)` is called with a
 * payload whose JSON-encoded byte length exceeds the store's
 * `maxResultBytes` cap. Cross-backend (Redis + Postgres) so consumer
 * code can pattern-match on `err.code === 'IDEMPOTENCY_RESULT_TOO_LARGE'`
 * regardless of which backend they wired.
 *
 * The cap defaults to 256 KB - the operational shape Redis pubsub /
 * Postgres NOTIFY and the cluster bus can absorb without becoming
 * meta-stable. Operators with legitimately larger payloads opt up via
 * the `maxResultBytes` option at store construction.
 */
export class IdempotencyResultTooLargeError extends Error {
	/**
	 * @param {number} bytes - Actual JSON-encoded byte length of the result.
	 * @param {number} maxBytes - Configured cap.
	 */
	constructor(bytes, maxBytes) {
		super(`idempotency: result payload ${bytes} bytes exceeds maxResultBytes ${maxBytes}`);
		this.name = 'IdempotencyResultTooLargeError';
		this.code = 'IDEMPOTENCY_RESULT_TOO_LARGE';
		this.bytes = bytes;
		this.maxBytes = maxBytes;
	}
}

/**
 * Thrown by an idempotency-store `commit(result)` when the caller no longer
 * owns the pending slot: its `acquireTtl` expired and a successor re-acquired
 * the key before this owner committed. Committing would overwrite the
 * successor's slot, so the store refuses and throws instead of corrupting it.
 *
 * Cross-backend (Redis + Postgres) so consumer code can pattern-match on
 * `err.code === 'IDEMPOTENCY_LEASE_LOST'` regardless of which backend they
 * wired. A handler that finishes within `acquireTtl` (the common case) never
 * triggers it. `abort()` does NOT throw on lease loss - there is nothing of
 * this owner's left to release - it is a silent no-op.
 */
export class IdempotencyLeaseLostError extends Error {
	/**
	 * @param {string} key - The idempotency key whose lease was lost.
	 */
	constructor(key) {
		super(`idempotency: lease lost for key "${key}"; the pending slot expired and was re-acquired before commit`);
		this.name = 'IdempotencyLeaseLostError';
		this.code = 'IDEMPOTENCY_LEASE_LOST';
		this.key = key;
	}
}

/**
 * Thrown by RPC-shaped operations (`presence.join`, `cursor.attach`) when the
 * caller's websocket closes during an async gap before the operation could
 * commit, OR the websocket was already gone by the time the operation
 * resumed from one of its awaits. Server-side state is fully rolled back
 * before the throw so the caller does not need to compensate.
 *
 * Stable contract: `err.code === 'WS_CLOSED'`. Catch on the code, not the
 * class - future RPC-shaped operations that hit the same pattern throw the
 * same code. The `operation` field carries the dotted path (e.g.
 * `'presence.join'`) for operators that want to bucket by feature without
 * parsing the message.
 *
 * Pattern in callers:
 *
 * ```js
 * try {
 *   await presence.join(ws, topic, platform);
 * } catch (err) {
 *   if (err.code === 'WS_CLOSED') return; // ws already gone, no compensation needed
 *   throw err;
 * }
 * ```
 */
export class WsClosedError extends Error {
	/**
	 * @param {string} operation - Dotted operation path, e.g. `'presence.join'`.
	 * @param {string} topic
	 */
	constructor(operation, topic) {
		super(operation === 'cursor.attach'
			? `${operation}: websocket closed before the subscription landed`
			: `${operation}: websocket closed during async gap (topic="${topic}"); rolled back`);
		this.name = 'WsClosedError';
		this.code = 'WS_CLOSED';
		Object.defineProperty(this, WS_CLOSED_BRAND, { value: true });
		this.operation = operation;
		this.topic = topic;
	}

	/** @param {unknown} value */
	static [Symbol.hasInstance](value) {
		return brandedInstance(this, WsClosedError, WS_CLOSED_BRAND, value);
	}
}

/**
 * Thrown by RPC-shaped operations (`presence.join`, `cursor.attach`) when the
 * platform refuses the connection's access to the underlying topic - either
 * `platform.checkSubscribe` returned a denial reason, or the platform cannot
 * authorize at all (no `checkSubscribe`), which is refused rather than waved
 * through. No membership is granted and nothing is emitted, so the caller
 * has nothing to compensate.
 *
 * Stable contract: `err.code === 'SUBSCRIBE_DENIED'`. Catch on the code, not
 * the class. `err.reason` carries the platform's denial reason (or
 * `'FORBIDDEN'` when the platform could not authorize), which is the same
 * string a wire-subscribe denial would report.
 *
 * Pattern in callers:
 *
 * ```js
 * try {
 *   await cursors.attach(ws, topic, platform);
 * } catch (err) {
 *   if (err.code === 'SUBSCRIBE_DENIED') return rpcError(err.reason);
 *   throw err;
 * }
 * ```
 */
export class SubscribeDeniedError extends Error {
	/**
	 * @param {string} operation - Dotted operation path, e.g. `'cursor.attach'`.
	 * @param {string} topic
	 * @param {string} reason - Denial reason, e.g. `'FORBIDDEN'`.
	 */
	constructor(operation, topic, reason) {
		super(`${operation}: subscribe denied for topic="${topic}" (${reason})`);
		this.name = 'SubscribeDeniedError';
		this.code = 'SUBSCRIBE_DENIED';
		Object.defineProperty(this, SUBSCRIBE_DENIED_BRAND, { value: true });
		this.operation = operation;
		this.topic = topic;
		this.reason = reason;
	}

	/** @param {unknown} value */
	static [Symbol.hasInstance](value) {
		return brandedInstance(this, SubscribeDeniedError, SUBSCRIBE_DENIED_BRAND, value);
	}
}

/** An error name or code that is safe to print: an identifier of ordinary length. */
const ERROR_LABEL = /^[A-Za-z_$][\w$]{0,63}$/;

/**
 * A stand-in for an error any text of which may repeat a credential, such as
 * the URL parser's refusal of a connection string: its `input` is the whole
 * string, and a password holding an unencoded `#`, `/` or `?` leaves no
 * userinfo a mask could find. Keeps the name and the code and nothing else;
 * the message is the code (or the name), and the stack starts here. Internal
 * only.
 *
 * @param {unknown} error
 * @returns {Error & { code?: string }}
 */
export function nameAndCodeOnly(error) {
	let name;
	let code;
	try { name = /** @type {any} */ (error)?.name; } catch { /* unreadable */ }
	try { code = /** @type {any} */ (error)?.code; } catch { /* unreadable */ }
	if (typeof name !== 'string' || !ERROR_LABEL.test(name)) name = 'Error';
	if (typeof code !== 'string' || !ERROR_LABEL.test(code)) code = undefined;
	const standIn = /** @type {Error & { code?: string }} */ (new Error(code ?? name));
	Object.defineProperty(standIn, 'name', { value: name, writable: true, enumerable: false, configurable: true });
	if (code !== undefined) standIn.code = code;
	return standIn;
}

/** Add a stable code without changing the existing error class. Internal only.
 * @param {string} code
 * @param {string} message
 * @param {ErrorConstructor} [ErrorType]
 * @returns {Error & { code: string }}
 */
export function operationError(code, message, ErrorType = Error) {
	return Object.assign(new ErrorType(message), { code });
}
