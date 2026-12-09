const receiptInputs = new WeakMap();

export function originalReceiptData(data) {
	return receiptInputs.get(data) ?? data;
}

// The adapter first serializes plain publications after admission (or when
// deferring inside delivery authorization). Memoize the JSON projection at
// that same point, so refusal does not execute application serialization.
export function receiptData(data) {
	if (data === null || typeof data !== 'object') return data;
	let captured = false;
	let value;
	const body = {
		toJSON() {
			if (!captured) {
				const json = JSON.stringify(data);
				value = json === undefined ? undefined : JSON.parse(json);
				captured = true;
			}
			return value;
		}
	};
	receiptInputs.set(body, data);
	return body;
}

// Testing recorders expose the logical JSON payload that was serialized.
export function recordedReceiptData(data) {
	return receiptInputs.has(data) ? data.toJSON() : data;
}
