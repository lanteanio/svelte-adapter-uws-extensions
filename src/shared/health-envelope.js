/** Keep a status notice bounded independently of the enclosing bus frame. */
const MAX_MESSAGE_KEY_BYTES = 128;
const MAX_MESSAGE_PARAMS = 64;
const MAX_MESSAGE_PARAM_STRING_BYTES = 1024;
const MAX_MESSAGE_PARAMS_BYTES = 4096;
const MAX_AFFECTED_ITEMS = 256;
// Counted in UTF-16 code units like the adapter's topic rule (at most 256), so
// every topic the adapter accepts fits, whatever its UTF-8 length.
const MAX_AFFECTED_ITEM_UNITS = 256;
const BLOCKED_KEYS = new Set(['__proto__', 'constructor', 'prototype']);

// Only our own validation errors can supply a field name. Never inspect a
// callback's thrown value, even if it looks like one of these errors.
// The policy and its announcer may come from separate bundles or reloads.
const POLICY_FIELDS = Symbol.for('svelte-adapter-uws-extensions.policy-fields.v1');
const refusedFields = globalThis[POLICY_FIELDS] ??= new WeakMap();
// Track only the checked copies. A caller may reuse and correct its object.
const COPY_OMITTED = Symbol.for('svelte-adapter-uws-extensions.policy-copy-omitted.v1');
const omittedCopy = globalThis[COPY_OMITTED] ??= new WeakSet();

export function omittedBannerCopy(detail) {
	return omittedCopy.has(detail);
}

function invalid(field, message) {
	const error = new Error(message);
	refusedFields.set(error, field);
	return error;
}

export function refusedPolicyField(error) {
	return refusedFields.get(error);
}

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
 * @param {{ omitted: boolean } | null} copyState
 * @returns {unknown}
 */
function serializedEnvelope(env, label, copyState) {
	/** @type {string | undefined} */
	let blocked;
	let json;
	try {
		let root = true;
		json = JSON.stringify(env, (key, value) => {
			// The first value includes any toJSON result. Remove only the
			// retired top-level field, without reading its getter or changing
			// a frozen object. Nested application keys retain their meaning.
			if (root) {
				root = false;
				if (copyState && value && typeof value === 'object' && !Array.isArray(value) && Object.hasOwn(value, 'bannerCopy')) {
					copyState.omitted = true;
					const kept = Object.create(null);
					for (const name of Object.keys(value)) if (name !== 'bannerCopy') kept[name] = value[name];
					return kept;
				}
			}
			if (blocked === undefined && BLOCKED_KEYS.has(key)) blocked = key;
			return value;
		});
	} catch {
		throw invalid('envelope', 'degradation policy: ' + label + ' must be JSON-serializable, without cycles or BigInt values');
	}
	if (blocked !== undefined) throw invalid('envelope', 'degradation policy: ' + label + ' must not contain prototype key "' + blocked + '" at any depth');
	return json === undefined ? undefined : JSON.parse(json);
}

function validateMessageParams(params, label) {
	const error = () => invalid('messageParams', 'degradation policy: ' + label + '.messageParams must be a plain object with at most 64 entries, safe keys, scalar values, strings of at most 1024 UTF-8 bytes, and at most 4096 serialized UTF-8 bytes');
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
 * @param {boolean} [dynamic]
 */
function checkEnvelope(env, label, dynamic = false) {
	if (typeof env !== 'object' || Array.isArray(env)) throw invalid('envelope', 'degradation policy: ' + label + ' must be an object or null');
	for (const key of BLOCKED_KEYS) {
		if (Object.hasOwn(env, key)) throw invalid('envelope', 'degradation policy: ' + label + ' must not contain prototype key "' + key + '"');
	}
	if (env.streams !== undefined && !isStringArray(env.streams, MAX_AFFECTED_ITEMS, MAX_AFFECTED_ITEM_UNITS)) {
		throw invalid('streams', 'degradation policy: ' + label + '.streams must be an array of topic strings (at most ' + MAX_AFFECTED_ITEMS + ', each at most ' + MAX_AFFECTED_ITEM_UNITS + ' UTF-16 code units)');
	}
	if (env.rpcs !== undefined && !isStringArray(env.rpcs, MAX_AFFECTED_ITEMS, MAX_AFFECTED_ITEM_UNITS)) {
		throw invalid('rpcs', 'degradation policy: ' + label + '.rpcs must be an array of path strings (at most ' + MAX_AFFECTED_ITEMS + ', each at most ' + MAX_AFFECTED_ITEM_UNITS + ' UTF-16 code units)');
	}
	if (env.retryAfterMs !== undefined && (typeof env.retryAfterMs !== 'number' || !Number.isFinite(env.retryAfterMs) || env.retryAfterMs < 0)) {
		throw invalid('retryAfterMs', 'degradation policy: ' + label + '.retryAfterMs must be a non-negative number');
	}
	if (!dynamic && Object.hasOwn(env, 'bannerCopy')) {
		throw invalid('bannerCopy', 'degradation policy: ' + label + '.bannerCopy is not supported. Supply messageKey and messageParams and render the notice in the application.');
	}
	if (env.messageKey !== undefined && !isMessageKey(env.messageKey)) {
		throw invalid('messageKey', 'degradation policy: ' + label + '.messageKey must contain only ASCII letters, digits, dot, underscore, or hyphen, not be a prototype key, and be at most 128 UTF-8 bytes');
	}
	if (env.messageParams !== undefined) validateMessageParams(env.messageParams, label);
	if (env.refetch !== undefined && typeof env.refetch !== 'boolean') throw invalid('refetch', 'degradation policy: ' + label + '.refetch must be a boolean');
	if (env.clearCache !== undefined && typeof env.clearCache !== 'boolean') throw invalid('clearCache', 'degradation policy: ' + label + '.clearCache must be a boolean');
}

/**
 * Validate a mitigation / recovery envelope. All fields optional; other fields
 * pass through untouched (the client interprets them). The policy factory and
 * every receiving bus run this one function, and it checks the envelope as a
 * peer parses it from the frame as well as the value itself, so a peer of the
 * same version accepts every envelope its sender accepted.
 * @param {any} env
 * @param {string} label
 * @param {boolean} [dynamic]
 * @returns {any}
 */
export function validatePolicyEnvelope(env, label, dynamic = false) {
	const snapshot = snapshotPolicyEnvelope(env, label, dynamic);
	// Preserve the callback's original value unless it needs sanitizing.
	if (dynamic && (omittedCopy.has(snapshot) || (env != null && Object.hasOwn(env, 'bannerCopy')))) return snapshot;
	return env ?? null;
}

/**
 * Capture the checked wire value once. A callback can reuse its object while
 * the bus is waiting to announce a recovery.
 * @param {any} env
 * @param {string} label
 * @param {boolean} [dynamic] Allow a callback to omit the retired display field.
 * @returns {any}
 */
export function snapshotPolicyEnvelope(env, label, dynamic = false) {
	if (env == null) return null;
	checkEnvelope(env, label, dynamic);
	const copyState = dynamic ? { omitted: Object.hasOwn(env, 'bannerCopy') || omittedCopy.has(env) } : null;
	const serialized = serializedEnvelope(env, label, copyState);
	if (serialized != null) {
		if (typeof serialized !== 'object' || Array.isArray(serialized)) {
			throw invalid('envelope', 'degradation policy: ' + label + ' must serialize to a JSON object or null');
		}
		checkEnvelope(serialized, label);
		if (copyState?.omitted) omittedCopy.add(serialized);
	}
	return serialized ?? null;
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
