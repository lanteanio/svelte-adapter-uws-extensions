const receiptInputs = new WeakMap();
// Most apps never ask for a receipt. Their publishes skip the lookup.
let receiptsUsed = false;

export function originalReceiptData(data) {
	return receiptInputs.get(data)?.original ?? data;
}

// Preserve the first JSON projection. The platform may evaluate it before
// reporting a commit, or the relay may need it first on a deferred publish.
export function receiptData(data) {
	if (data === null || (typeof data !== 'object' && typeof data !== 'function')) return data;
	if (receiptInputs.has(data)) return data;
	const entry = { original: data, captured: false, json: undefined };
	let value;
	const body = {
		toJSON() {
			const json = capture(entry);
			if (json !== undefined && value === undefined) value = JSON.parse(json);
			return value;
		}
	};
	receiptInputs.set(body, entry);
	receiptsUsed = true;
	return body;
}

function capture(entry) {
	if (!entry.captured) {
		entry.json = JSON.stringify(entry.original);
		entry.captured = true;
	}
	return entry.json;
}

export function receiptJson(data) {
	if (!receiptsUsed) return undefined;
	const entry = receiptInputs.get(data);
	return entry ? capture(entry) : undefined;
}

// Testing recorders expose the logical JSON payload that was serialized.
export function recordedReceiptData(data) {
	return receiptInputs.has(data) ? data.toJSON() : data;
}
