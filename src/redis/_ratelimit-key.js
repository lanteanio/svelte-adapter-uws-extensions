/**
 * How the Redis rate limiters key what a custom `keyBy` returns. The
 * single-dimension and the composite limiter share it, so one result is keyed
 * the same way by both.
 *
 * Internal - not a package export.
 *
 * @module svelte-adapter-uws-extensions/redis/_ratelimit-key
 */

import { wallEpoch } from '../shared/runtime.js';
import { describeKind } from '../shared/options.js';
import { evalCached } from '../shared/eval-cached.js';
import { withBreaker } from '../shared/breaker.js';

function banDurationKind(value) {
	if (value === null) return 'null';
	if (value === undefined) return 'undefined';
	const kind = typeof value;
	return kind === 'object' ? 'an object' : 'a ' + kind;
}

const BAN_SCRIPT = `
local key = KEYS[1]
local duration = tonumber(ARGV[1])
local defaultPoints = tonumber(ARGV[2])
local defaultInterval = tonumber(ARGV[3])
if duration == nil or defaultPoints == nil or defaultInterval == nil then
  return redis.error_reply('BAN: duration/defaultPoints/defaultInterval must be numeric')
end

local rtime = redis.call('TIME')
local now = tonumber(rtime[1]) * 1000 + math.floor(tonumber(rtime[2]) / 1000)
local ttl = math.ceil(duration + 60000)
if duration > 9007199254740991 - now or ttl > 9007199254740991 then
  return 0
end

local vals = redis.call('hmget', key, 'points', 'resetAt')
local pts = vals[1] or defaultPoints
local rst = vals[2] or (now + defaultInterval)

redis.call('hset', key, 'points', pts, 'resetAt', rst, 'bannedUntil', now + duration)
redis.call('pexpire', key, ttl)
return 1
`;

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
				`(pass undefined before tenantId to use the default) - got ${banDurationKind(duration)}`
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
function assertBanSafeTimestamp(dur, surface) {
	const epoch = wallEpoch();
	if (
		dur > Number.MAX_SAFE_INTEGER - epoch ||
		Math.ceil(dur + 60000) > Number.MAX_SAFE_INTEGER
	) {
		throw new RangeError(`${surface}: ban duration exceeds the safe timestamp range`);
	}
}

/** Set a ban using the same Redis clock reading for validation and storage. */
export async function writeBan(redis, breaker, key, duration, points, interval, surface) {
	assertBanSafeTimestamp(duration, surface);
	const result = await withBreaker(breaker, () => evalCached(redis, BAN_SCRIPT, 1, key, duration, points, interval));
	if (result === 0) throw new RangeError(`${surface}: ban duration exceeds the safe timestamp range`);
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
