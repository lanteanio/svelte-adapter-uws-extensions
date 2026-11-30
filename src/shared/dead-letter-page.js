import { createHash } from 'node:crypto';

// Durable cursors bind one exact topic and logical store to an exclusive
// (failedAt, id) boundary. Keep database integers as decimal strings.
function invalid(message) {
	return Object.assign(new TypeError('dead-letter page: ' + message), { code: 'INVALID_REQUEST' });
}

export function pageRequest(options = {}) {
	if (options === null || typeof options !== 'object' || Array.isArray(options)) throw invalid('expected an options object');
	const { topic, limit = 100, maxBytes = 1048576, after = null } = options;
	if (topic !== undefined && typeof topic !== 'string') throw invalid('topic must be a string');
	if (!Number.isInteger(limit) || limit < 1 || limit > 1000) throw invalid('limit must be an integer from 1 to 1000');
	if (!Number.isInteger(maxBytes) || maxBytes < 1 || maxBytes > 67108864) throw invalid('maxBytes must be an integer from 1 to 67108864');
	if (after !== null && (typeof after !== 'string' || after.length > 220)) throw invalid('invalid continuation');
	return { topic, limit, maxBytes, after };
}

function topicIdentity(topic) {
	return createHash('sha256').update(JSON.stringify(topic ?? null)).digest('base64url');
}

export function encodeBoundary(store, topic, failedAt, id) {
	return Buffer.from(JSON.stringify([1, store, topicIdentity(topic), String(failedAt), String(id)])).toString('base64url');
}

function bigintTimestamp(value) {
	return /^(0|-?[1-9][0-9]{0,18})$/.test(value) && BigInt(value) >= -9223372036854775808n && BigInt(value) <= 9223372036854775807n;
}

export function decodeBoundary(after, store, topic, validTime = bigintTimestamp) {
	if (after === null) return null;
	try {
		const value = JSON.parse(Buffer.from(after, 'base64url').toString('utf8'));
		if (!Array.isArray(value) || value.length !== 5) throw Error();
		const [version, namespace, filter, failedAt, id] = value;
		const positiveId = /^[1-9][0-9]{0,18}$/;
		if (version !== 1 || namespace !== store || filter !== topicIdentity(topic)
			|| typeof failedAt !== 'string' || !validTime(failedAt)
			|| typeof id !== 'string' || !positiveId.test(id) || BigInt(id) > 9223372036854775807n
			|| encodeBoundary(store, topic, failedAt, id) !== after) throw Error();
		return { failedAt, id };
	} catch {
		throw invalid('invalid continuation for this store and topic');
	}
}

/** Pick metadata before fetching payloads. An opaque legacy size fills one page. */
export function selectPage(candidates, limit, maxBytes) {
	let remaining = maxBytes;
	let count = 0;
	for (const candidate of candidates) {
		const charge = candidate.bytes == null ? Infinity : Number(candidate.bytes);
		if (charge > remaining) {
			if (count === 0) count++;
			return { selected: candidates.slice(0, count), continues: true };
		}
		remaining -= charge;
		count++;
	}
	return { selected: candidates, continues: count === limit };
}
