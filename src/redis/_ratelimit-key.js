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
