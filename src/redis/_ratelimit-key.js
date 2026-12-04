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
 * The one bucket every `undefined` or `null` keyBy result shares - a caller
 * with no key, such as an anonymous user keyed by user id. Kept apart from the
 * strings `'undefined'` and `'null'`, which are ordinary keys.
 */
const NO_KEY_BUCKET = '\0no-key';

/**
 * The bucket key for a custom keyBy result that is not a string, as the
 * adapter's in-memory limiter keys it. A number, bigint or boolean is keyed by
 * its string form, so `42` and `'42'` share a bucket; `undefined` and `null`
 * share one bucket of their own. An object, a function or a symbol is refused:
 * its string form would put every such caller in one shared bucket. The
 * refusal names the kind of result and never the result: a keyBy that returns
 * the connection's user data would otherwise put that data in an error on
 * every message.
 * @param {unknown} key
 * @param {string} [surface] - how the refusal names the keyBy that returned it
 * @returns {string}
 */
export function customKeyString(key, surface = 'redis ratelimit: keyBy') {
	if (key === undefined || key === null) return NO_KEY_BUCKET;
	if (typeof key !== 'object' && typeof key !== 'function' && typeof key !== 'symbol') return String(key);
	throw new Error(
		`${surface} must return a string (or a number) - got ${describeKind(key)}. ` +
		'Join the parts into one string yourself, e.g. `${user}:${ip}`.'
	);
}
