/** Keep a status notice bounded independently of the enclosing bus frame. */
const MAX_NOTICE_BYTES = 2048;
const MAX_MESSAGE_KEY_BYTES = 128;
const MAX_MESSAGE_PARAMS = 64;
const MAX_MESSAGE_PARAM_STRING_BYTES = 1024;
const MAX_MESSAGE_PARAMS_BYTES = 4096;
const MAX_AFFECTED_ITEMS = 256;
const MAX_AFFECTED_ITEM_BYTES = 256;
const MAX_UNKNOWN_FIELDS = 32;
const MAX_UNKNOWN_KEY_BYTES = 128;
const MAX_UNKNOWN_STRING_BYTES = 1024;
const MAX_UNKNOWN_BYTES = 4096;
const MAX_UNKNOWN_DEPTH = 4;
const MAX_UNKNOWN_NODES = 128;
const BLOCKED_KEYS = new Set(['__proto__', 'constructor', 'prototype']);
const KNOWN_ENVELOPE_FIELDS = new Set([
	'streams', 'rpcs', 'retryAfterMs', 'bannerCopy',
	'messageKey', 'messageParams', 'refetch', 'clearCache'
]);

function isMessageKey(value) {
	return typeof value === 'string' && !BLOCKED_KEYS.has(value) && /^[A-Za-z0-9_.-]+$/.test(value) && Buffer.byteLength(value, 'utf8') <= MAX_MESSAGE_KEY_BYTES;
}

function isStringArray(value, max, maxItemBytes) {
	if (!Array.isArray(value) || value.length > max) return false;
	for (let i = 0; i < value.length; i++) {
		if (!Object.hasOwn(value, i) || typeof value[i] !== 'string') return false;
		if (Buffer.byteLength(value[i], 'utf8') > maxItemBytes) return false;
	}
	return true;
}

function isSafeUnknownValue(value, depth, budget) {
	if (++budget.n > MAX_UNKNOWN_NODES) return false;
	if (value === null || typeof value === 'boolean') return true;
	if (typeof value === 'number') return Number.isFinite(value);
	if (typeof value === 'string') return Buffer.byteLength(value, 'utf8') <= MAX_UNKNOWN_STRING_BYTES;
	if (typeof value !== 'object' || depth >= MAX_UNKNOWN_DEPTH) return false;
	if (Array.isArray(value)) {
		if (value.length > MAX_UNKNOWN_NODES) return false;
		for (let i = 0; i < value.length; i++) {
			if (!Object.hasOwn(value, i) || !isSafeUnknownValue(value[i], depth + 1, budget)) return false;
		}
		return true;
	}
	const proto = Object.getPrototypeOf(value);
	if (proto !== Object.prototype && proto !== null) return false;
	const entries = Object.entries(value);
	if (entries.length > MAX_UNKNOWN_NODES) return false;
	for (const [k, v] of entries) {
		if (BLOCKED_KEYS.has(k) || Buffer.byteLength(k, 'utf8') > MAX_UNKNOWN_KEY_BYTES) return false;
		if (!isSafeUnknownValue(v, depth + 1, budget)) return false;
	}
	return true;
}

function validateUnknownFields(env) {
	const unknown = Object.create(null);
	let count = 0;
	const budget = { n: 0 };
	for (const key of Object.keys(env)) {
		if (KNOWN_ENVELOPE_FIELDS.has(key)) continue;
		if (BLOCKED_KEYS.has(key) || Buffer.byteLength(key, 'utf8') > MAX_UNKNOWN_KEY_BYTES) return false;
		if (++count > MAX_UNKNOWN_FIELDS) return false;
		const val = env[key];
		if (!isSafeUnknownValue(val, 0, budget)) return false;
		unknown[key] = val;
	}
	if (count === 0) return true;
	return Buffer.byteLength(JSON.stringify(unknown), 'utf8') <= MAX_UNKNOWN_BYTES;
}

function validateMessageParams(params, label) {
	const error = () => new Error('degradation policy: ' + label + '.messageParams must be a plain object with at most 64 entries, safe keys, scalar values, strings of at most 1024 UTF-8 bytes, and at most 4096 serialized UTF-8 bytes');
	if (!params || typeof params !== 'object' || Array.isArray(params)) throw error();
	const prototype = Object.getPrototypeOf(params);
	if (prototype !== Object.prototype && prototype !== null) throw error();
	const entries = Object.entries(params);
	if (entries.length > MAX_MESSAGE_PARAMS) throw error();
	for (const [key, value] of entries) {
		if (!isMessageKey(key)) throw error();
		if (value !== null && typeof value !== 'string' && typeof value !== 'boolean' && !(typeof value === 'number' && Number.isFinite(value))) throw error();
		if (typeof value === 'string' && Buffer.byteLength(value, 'utf8') > MAX_MESSAGE_PARAM_STRING_BYTES) throw error();
	}
	if (Buffer.byteLength(JSON.stringify(params), 'utf8') > MAX_MESSAGE_PARAMS_BYTES) throw error();
}

/**
 * Validate a mitigation / recovery envelope. All fields optional; unknown fields are
 * passed through untouched (the client interprets them).
 * @param {any} env
 * @param {string} label
 * @returns {any}
 */
export function validatePolicyEnvelope(env, label) {
	if (env == null) return null;
	if (typeof env !== 'object' || Array.isArray(env)) throw new Error('degradation policy: ' + label + ' must be an object or null');
	for (const key of BLOCKED_KEYS) {
		if (Object.hasOwn(env, key)) throw new Error('degradation policy: ' + label + ' must not contain prototype key "' + key + '"');
	}
	if (env.streams !== undefined && !isStringArray(env.streams, MAX_AFFECTED_ITEMS, MAX_AFFECTED_ITEM_BYTES)) {
		throw new Error('degradation policy: ' + label + '.streams must be an array of topic strings (at most ' + MAX_AFFECTED_ITEMS + ', each at most ' + MAX_AFFECTED_ITEM_BYTES + ' UTF-8 bytes)');
	}
	if (env.rpcs !== undefined && !isStringArray(env.rpcs, MAX_AFFECTED_ITEMS, MAX_AFFECTED_ITEM_BYTES)) {
		throw new Error('degradation policy: ' + label + '.rpcs must be an array of path strings (at most ' + MAX_AFFECTED_ITEMS + ', each at most ' + MAX_AFFECTED_ITEM_BYTES + ' UTF-8 bytes)');
	}
	if (env.retryAfterMs !== undefined && (typeof env.retryAfterMs !== 'number' || !Number.isFinite(env.retryAfterMs) || env.retryAfterMs < 0)) {
		throw new Error('degradation policy: ' + label + '.retryAfterMs must be a non-negative number');
	}
	const notice = env.bannerCopy;
	// The same code point must be a letter/number and non-ignorable: a blank
	// symbol beside a default-ignorable letter filler is still not notice text.
	if (notice !== undefined && (typeof notice !== 'string' || Buffer.byteLength(notice, 'utf8') > MAX_NOTICE_BYTES || !notice.isWellFormed() || !/(?!\p{Default_Ignorable_Code_Point})[\p{L}\p{N}]/u.test(notice) || /(?![\u200c\u200d])[\p{Cc}\p{Cf}\p{Zl}\p{Zp}]/u.test(notice))) {
		throw new Error('degradation policy: ' + label + '.bannerCopy must be well-formed plain text containing a non-ignorable letter or number, at most 2048 UTF-8 bytes, without control characters or line breaks');
	}
	if (env.messageKey !== undefined && !isMessageKey(env.messageKey)) {
		throw new Error('degradation policy: ' + label + '.messageKey must contain only ASCII letters, digits, dot, underscore, or hyphen, not be a prototype key, and be at most 128 UTF-8 bytes');
	}
	if (env.messageParams !== undefined) validateMessageParams(env.messageParams, label);
	if (env.refetch !== undefined && typeof env.refetch !== 'boolean') throw new Error('degradation policy: ' + label + '.refetch must be a boolean');
	if (env.clearCache !== undefined && typeof env.clearCache !== 'boolean') throw new Error('degradation policy: ' + label + '.clearCache must be a boolean');
	return env;
}


/**
 * The bus-owned control topic carries the producer's two health events.
 * A valid shape is not proof of origin: Redis publishers remain trusted.
 * @param {unknown} event
 * @param {any} data
 * @returns {boolean}
 */
export function isHealthEvent(event, data) {
	if (event !== 'degraded' && event !== 'recovered') return false;
	if (data === null || typeof data !== 'object' || Array.isArray(data)) return false;
	const dataProto = Object.getPrototypeOf(data);
	if (dataProto !== Object.prototype && dataProto !== null) return false;
	if (!Object.hasOwn(data, 'at') || typeof data.at !== 'number' || !Number.isFinite(data.at) || data.at < 0) return false;
	const detail = event === 'degraded' ? 'mitigation' : 'recovery';
	if (Object.keys(data).some(key => key !== 'at' && key !== detail)) return false;
	const value = Object.hasOwn(data, detail) ? data[detail] : undefined;
	try {
		validatePolicyEnvelope(value, detail);
		if (value != null) {
			const valueProto = Object.getPrototypeOf(value);
			if (valueProto !== Object.prototype && valueProto !== null) return false;
			if (!validateUnknownFields(value)) return false;
		}
		return true;
	} catch {
		return false;
	}
}
