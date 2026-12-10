/** Keep a status notice bounded independently of the enclosing bus frame. */
const MAX_NOTICE_BYTES = 2048;
const MAX_MESSAGE_KEY_BYTES = 128;
const MAX_MESSAGE_PARAMS = 64;
const MAX_MESSAGE_PARAM_STRING_BYTES = 1024;
const MAX_MESSAGE_PARAMS_BYTES = 4096;
const MAX_AFFECTED_ITEMS = 256;
// Counted in UTF-16 code units like the adapter's topic rule (at most 256), so
// every topic the adapter accepts fits, whatever its UTF-8 length.
const MAX_AFFECTED_ITEM_UNITS = 256;
const BLOCKED_KEYS = new Set(['__proto__', 'constructor', 'prototype']);

function isMessageKey(value) {
	return typeof value === 'string' && !BLOCKED_KEYS.has(value) && /^[A-Za-z0-9_.-]+$/.test(value) && Buffer.byteLength(value, 'utf8') <= MAX_MESSAGE_KEY_BYTES;
}

function isStringArray(value, max, maxItemUnits) {
	if (!Array.isArray(value) || value.length > max) return false;
	for (let i = 0; i < value.length; i++) {
		if (!Object.hasOwn(value, i) || typeof value[i] !== 'string' || value[i].length > maxItemUnits) return false;
	}
	return true;
}

/**
 * Parse the envelope back from the JSON every peer and client receives.
 * JSON.stringify throws on a cycle or a BigInt, and the replacer sees each key
 * at every depth after any toJSON, so a frame built from an accepted envelope
 * never makes a parser create a prototype key.
 * @param {object} env
 * @param {string} label
 * @returns {unknown}
 */
function serializedEnvelope(env, label) {
	/** @type {string | undefined} */
	let blocked;
	let json;
	try {
		json = JSON.stringify(env, (key, value) => {
			if (blocked === undefined && BLOCKED_KEYS.has(key)) blocked = key;
			return value;
		});
	} catch {
		throw new Error('degradation policy: ' + label + ' must be JSON-serializable, without cycles or BigInt values');
	}
	if (blocked !== undefined) throw new Error('degradation policy: ' + label + ' must not contain prototype key "' + blocked + '" at any depth');
	return json === undefined ? undefined : JSON.parse(json);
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
 * Check the known fields of one envelope value.
 * @param {any} env
 * @param {string} label
 */
function checkEnvelope(env, label) {
	if (typeof env !== 'object' || Array.isArray(env)) throw new Error('degradation policy: ' + label + ' must be an object or null');
	for (const key of BLOCKED_KEYS) {
		if (Object.hasOwn(env, key)) throw new Error('degradation policy: ' + label + ' must not contain prototype key "' + key + '"');
	}
	if (env.streams !== undefined && !isStringArray(env.streams, MAX_AFFECTED_ITEMS, MAX_AFFECTED_ITEM_UNITS)) {
		throw new Error('degradation policy: ' + label + '.streams must be an array of topic strings (at most ' + MAX_AFFECTED_ITEMS + ', each at most ' + MAX_AFFECTED_ITEM_UNITS + ' UTF-16 code units)');
	}
	if (env.rpcs !== undefined && !isStringArray(env.rpcs, MAX_AFFECTED_ITEMS, MAX_AFFECTED_ITEM_UNITS)) {
		throw new Error('degradation policy: ' + label + '.rpcs must be an array of path strings (at most ' + MAX_AFFECTED_ITEMS + ', each at most ' + MAX_AFFECTED_ITEM_UNITS + ' UTF-16 code units)');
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
}

/**
 * Validate a mitigation / recovery envelope. All fields optional; other fields
 * pass through untouched (the client interprets them). The policy factory and
 * every receiving bus run this one function, and it checks the envelope as a
 * peer parses it from the frame as well as the value itself, so a peer of the
 * same version accepts every envelope its sender accepted.
 * @param {any} env
 * @param {string} label
 * @returns {any}
 */
export function validatePolicyEnvelope(env, label) {
	if (env == null) return null;
	checkEnvelope(env, label);
	const serialized = serializedEnvelope(env, label);
	if (serialized != null) {
		if (typeof serialized !== 'object' || Array.isArray(serialized)) {
			throw new Error('degradation policy: ' + label + ' must serialize to a JSON object or null');
		}
		checkEnvelope(serialized, label);
	}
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
		return true;
	} catch {
		return false;
	}
}
