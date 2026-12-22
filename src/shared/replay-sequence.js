import { StoredPublishOptions } from './sequence-authority.js';

// Public spellings match the adapter replay server's caller-numbered contract.
export const features = Object.freeze({ callerSeq: true });
const PLATFORM_PUBLISH_KEYS = new Set(['relay', 'compress', 'jitterMs']);

/** Describe a rejected value without reading its contents or invoking application code.
 * @param {unknown} value
 */
function describeKind(value) {
	if (value === null) return 'null';
	if (value === undefined) return 'undefined';
	const kind = typeof value;
	return kind === 'object' ? 'an object' : 'a ' + kind;
}

export function throwUncarryableSeq(value) {
	throw new TypeError(
		`seq ${typeof value === 'bigint' ? `${value}n` : value} exceeds the wire's safe-integer range ` +
		`(at most 9007199254740991): the seq space is IEEE-754 double, which stops having a neighbour at ` +
		`distance one above that, so ids a caller means to be different collapse onto a single value. ` +
		`Because watermarks advance on a strict greater-than, the second frame then fails to advance the ` +
		`client's watermark and resume dedup goes ambiguous with nothing on the wire to notice by. Keep ` +
		`the wide id in the event data and give seq an authority inside the range, or offset it by a ` +
		`per-topic base; do not truncate, which destroys the ordering seq exists for`
	);
}

export function publishSeq(options) {
	if (options == null) return undefined;
	// A plain object only: a Map, an array or a class whose seq is a
	// prototype accessor would hide its seq from the own-key read below and
	// number the topic from the counter without a word.
	const proto = typeof options === 'object' && options !== null ? Object.getPrototypeOf(options) : undefined;
	if (proto !== Object.prototype && proto !== null) {
		throw new TypeError('replay: publish options must be a plain object such as { seq }, or omitted; received ' + describeKind(options));
	}
	const bag = /** @type {Record<PropertyKey, unknown>} */ (options);
	const keys = Reflect.ownKeys(bag);
	for (let i = 0; i < keys.length; i++) {
		const key = keys[i];
		if (key === 'seq') continue;
		// Options spread from request data would carry request-chosen key
		// names, so only the platform's own publish options, the likely
		// mix-up, are named.
		const shown = typeof key === 'string' && PLATFORM_PUBLISH_KEYS.has(key) ? ' "' + key + '" (a platform.publish option)' : '';
		throw new TypeError('replay: publish options accept only seq; received an unknown option' + shown);
	}
	const value = Object.hasOwn(bag, 'seq') ? bag.seq : undefined;
	if (value === undefined) return undefined;
	if ((typeof value === 'number' && Number.isInteger(value) && value >= 1) ||
		(typeof value === 'bigint' && value >= 1n)) {
		const seq = Number(value);
		if (!Number.isSafeInteger(seq)) throwUncarryableSeq(value);
		return seq;
	}
	throw new TypeError(
		'replay: publish seq must be a positive integer number or bigint (the caller\'s own sequence), ' +
		'or omitted to number the topic from the buffer\'s counter; received ' + describeKind(value)
	);
}

function modeRefusal(current, given) {
	const err = new Error(given === undefined
		? `replay: this topic is numbered by the caller (current seq ${current}), so a publish without a seq is refused; ` +
			`pass a { seq } above ${current}, or publish counter-numbered events under another topic name`
		: `replay: this topic is numbered by the buffer's counter (current seq ${current}), so caller seq ${given} is refused; ` +
			'publish without { seq }, or publish your own numbering under another topic name');
	/** @type {any} */ (err).code = 'REPLAY_SEQ_MODE';
	return err;
}

function notIncreasing(current, given) {
	const err = new RangeError(
		`replay: seq ${given} is not above this topic's current seq ${current}; ` +
		'a caller seq must increase strictly, so nothing was stored or sent'
	);
	/** @type {any} */ (err).code = 'REPLAY_SEQ_NOT_INCREASING';
	return err;
}

export function assertPublishNames(topic, event) {
	if (typeof topic !== 'string' || typeof event !== 'string') {
		throw new TypeError('replay: publish topic and event must be strings');
	}
}

/** Storage returns the current sequence it checked under its topic lock. */
export function publishedSeq(reply, given) {
	if (Array.isArray(reply)) {
		const [kind, current] = reply;
		if (kind === 'mode') throw modeRefusal(Number(current), given);
		if (kind === 'order') throw notIncreasing(Number(current), given);
		return Number(kind);
	}
	return Number(reply);
}

// The generation must come from the write that allocated this sequence. A
// later lookup can already see a reset or another writer's new generation.
export function numberedReplayOptions(seq, epoch) {
	return epoch == null ? { seq } : new StoredPublishOptions(seq, Number(epoch));
}
