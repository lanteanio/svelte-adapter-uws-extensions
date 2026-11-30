import { describeValue } from './options.js';

/** The largest unsigned 128-bit integer; issuance refuses past it. */
export const MAX_SEQUENCE = '340282366920938463463374607431768211455';

const NAMESPACE_PATTERN = /^[A-Za-z0-9_-]{1,128}$/;
const SEQUENCE_PATTERN = /^(0|[1-9][0-9]{0,38})$/;

/** Longest topic accepted, in UTF-16 units; a mark per topic is kept forever. */
const MAX_TOPIC_LENGTH = 1024;

export const DEFAULT_MAX_TOPICS = 100_000;

/**
 * @param {string} code
 * @param {string} message
 * @param {unknown} [cause]
 */
export function storeError(code, message, cause) {
	const error = new Error('aggregate generation store: ' + message, cause === undefined ? undefined : { cause });
	/** @type {any} */ (error).code = code;
	return error;
}

export function checkNamespace(namespace) {
	if (typeof namespace !== 'string' || !NAMESPACE_PATTERN.test(namespace)) {
		throw new Error('aggregate generation store: namespace must be 1-128 ASCII letters, digits, underscores or hyphens, got ' + describeValue(namespace));
	}
	return namespace;
}

/** @param {unknown} topic */
export function checkTopic(topic) {
	if (typeof topic !== 'string' || topic.length === 0 || topic.length > MAX_TOPIC_LENGTH) {
		throw new TypeError('aggregate generation store: topic must be a non-empty string of at most ' + MAX_TOPIC_LENGTH + ' characters');
	}
}

export function issuedSequence(namespace, erasure) {
	if (erasure === null || typeof erasure !== 'object') throw storeError('INVALID', 'the erasure token must be an object');
	const { namespace: tokenNamespace, sequence } = erasure;
	if (tokenNamespace !== namespace) throw storeError('NAMESPACE', 'the erasure token belongs to another namespace');
	if (typeof sequence !== 'string' || !SEQUENCE_PATTERN.test(sequence) || sequence === '0'
		|| (sequence.length === MAX_SEQUENCE.length && sequence > MAX_SEQUENCE)) {
		throw storeError('INVALID', 'the erasure sequence must be a canonical decimal between 1 and 2^128-1');
	}
	return sequence;
}
