/**
 * How the Redis rate limiters key what a custom `keyBy` returns. The
 * single-dimension and the composite limiter share it, so one result is keyed
 * the same way by both.
 *
 * Internal - not a package export.
 *
 * @module svelte-adapter-uws-extensions/redis/_ratelimit-key
 */

import { describeKind } from '../shared/options.js';
import { wallEpoch } from '../shared/runtime.js';

/**
 * Validate an explicit `ban()` duration before touching Redis or the breaker,
 * matching the adapter's in-memory rate limiter: non-numbers (including `null`
 * and misordered string tenant ids) throw a `TypeError` naming only the value
 * kind; non-finite, non-positive, or safe-timestamp-overflowing numbers throw a
 * `RangeError`.
 *
 * @param {unknown} duration
 * @param {number} defaultDuration
 * @param {string} surface
 * @returns {number}
 */
export function validateBanDuration(duration, defaultDuration, surface) {
	if (duration !== undefined) {
		if (typeof duration !== 'number') {
			throw new TypeError(
				`${surface}: ban duration must be a positive finite number ` +
				`(pass undefined before tenantId to use the default) - got ${describeKind(duration)}`
			);
		}
		if (!Number.isFinite(duration) || duration <= 0) {
			throw new RangeError(`${surface}: ban duration must be a positive finite number`);
		}
		if (duration > Number.MAX_SAFE_INTEGER) {
			throw new RangeError(`${surface}: ban duration exceeds the safe timestamp range`);
		}
	}
	return duration === undefined ? defaultDuration : /** @type {number} */ (duration);
}

/**
 * Confirm that `wallEpoch() + dur` and the PEXPIRE margin `Math.ceil(dur + 60000)`
 * stay inside the exact IEEE-754 safe integer range.
 *
 * @param {number} dur
 * @param {string} surface
 */
export function assertBanSafeTimestamp(dur, surface) {
	const epoch = wallEpoch();
	if (
		!Number.isFinite(epoch + dur) ||
		epoch + dur > Number.MAX_SAFE_INTEGER ||
		!Number.isFinite(dur + 60000) ||
		Math.ceil(dur + 60000) > Number.MAX_SAFE_INTEGER
	) {
		throw new RangeError(`${surface}: ban duration exceeds the safe timestamp range`);
	}
}

/**
 * Escaped bucket name every `undefined` or `null` keyBy result shares in the
 * composite limiter - a lone NUL, matching the adapter's in-memory limiter.
 */
export const NO_KEY_ESCAPED = '\u0000';

/**
 * Prefix any string starting with NUL with two NULs so no raw string key
 * (including `'\0'` or `'\0no-key'`) can collide with {@link NO_KEY_ESCAPED}
 * or internal connection keys.
 * @param {string} raw
 * @returns {string}
 */
export function escapeKey(raw) {
	return raw.charCodeAt(0) === 0 ? '\u0000\u0000' + raw : raw;
}

/**
 * Encode a normalized principal (`string | null`) into the injective NUL-escaped
 * string form used by the composite limiter.
 * @param {string | null} principal
 * @returns {string}
 */
export function encodeEscapedKey(principal) {
	return principal === null ? NO_KEY_ESCAPED : escapeKey(principal);
}

/**
 * Normalize a custom `keyBy` result or admin key into `string | null`, matching
 * the adapter's in-memory limiter. A number, bigint or boolean is keyed by its
 * string form, so `42` and `'42'` share a bucket; `undefined` and `null` map to
 * `null` (the shared no-key bucket, kept apart from every string including
 * `'undefined'`, `'null'`, `'\0'` and `'\0no-key'`). An object, function or
 * symbol is refused by kind without echoing the value.
 * @param {unknown} key
 * @param {string} [surface] - how the refusal names the caller
 * @returns {string | null}
 */
export function customKeyPrincipal(key, surface = 'redis ratelimit: keyBy must return') {
	if (key === undefined || key === null) return null;
	if (typeof key === 'string') return key;
	if (typeof key !== 'object' && typeof key !== 'function' && typeof key !== 'symbol') return String(key);
	throw new Error(
		`${surface} a string (or a number) - got ${describeKind(key)}. ` +
		'Join the parts into one string yourself, e.g. `${user}:${ip}`.'
	);
}

/**
 * Refuse an admin call without a key (`undefined`, given or omitted). That is
 * almost always a missing field; callers address the shared no-key bucket with
 * an explicit `null` instead.
 * @param {string} surface
 * @param {string} op
 * @param {unknown} key
 */
export function assertAdminKeyGiven(surface, op, key) {
	if (key === undefined) {
		throw new TypeError(
			`${surface}: ${op} got no key (undefined), which is usually a missing field. ` +
			'Pass null to address the bucket every caller without a key shares; ' +
			'to act on a keyBy result, pass keyBy(ws) ?? null.'
		);
	}
}
