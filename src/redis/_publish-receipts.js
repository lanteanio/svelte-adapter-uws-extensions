import { relayedBatchLocally } from '../shared/sequence-authority.js';
import { originalReceiptData, receiptData } from '../shared/receipt-data.js';

export { receiptData };

const receiptCodecs = new WeakMap();

// Leave application codecs the original input and receiver, even when the
// native JSON cohort and the Redis sibling need a frozen JSON projection.
export function receiptWire(wire) {
	let codec = receiptCodecs.get(wire);
	if (!codec) {
		const encode = (event, data, ...state) => wire.encode(event, originalReceiptData(data), ...state);
		const canEncode = (event, data) => wire.canEncode(event, originalReceiptData(data));
		codec = {
			get capability() { return wire.capability; },
			get schemaVersion() { return wire.schemaVersion; },
			get state() { return wire.state; },
			get shared() { return wire.shared; },
			get encode() { return typeof wire.encode === 'function' ? encode : wire.encode; },
			get canEncode() { return typeof wire.canEncode === 'function' ? canEncode : wire.canEncode; }
		};
		receiptCodecs.set(wire, codec);
	}
	return codec;
}

export function hasBatchReceipts(messages, options) {
	return options?.onCommit !== undefined ||
		(Array.isArray(messages) && messages.some(entry => entry?.options?.onCommit !== undefined));
}

/**
 * When the caller requests a batch commit receipt, enqueue each committed
 * entry before invoking its individual callback. The adapter owns callback
 * validation, refusal, deferral, and the per-entry / call-level report order.
 */
export function relayBatchWithReceipts(platform, messages, options, viaRedis, relay) {
	const local = relayedBatchLocally(messages, viaRedis);
	if (!Array.isArray(local)) return platform.batch(local, options);
	const report = options?.onCommit;
	const entries = local.map((entry, index) => {
		const original = messages[index];
		if (!original || original.options?.relay === false) return entry;
		const callback = entry.options?.onCommit;
		if (callback !== undefined && typeof callback !== 'function') return entry;
		const publication = { ...entry, options: { ...entry.options } };
		publication.data = receiptData(publication.data);
		return {
			...publication,
			options: {
				...publication.options,
				onCommit(receipt) {
					relay(publication);
					callback?.(receipt);
				}
			}
		};
	});
	// The adapter's public receipt carries the caller's original data object.
	const delivery = typeof report === 'function' ? { ...options, onCommit(receipt) {
		const data = originalReceiptData(receipt.data);
		report(data === receipt.data ? receipt : { ...receipt, data });
	} } : options;
	return platform.batch(entries, delivery);
}

// User callbacks run after a local commit. Keep a pre-admitted wire batch
// when a callback throws, while preserving the adapter's aggregate error
// behavior and its own handling of callbacks deferred by delivery policy.
export function deliverAdmittedBatch(platform, local, options, withdraw) {
	const errors = [];
	let inside = true;
	const guard = callback => entry => {
		if (!inside) return callback(entry);
		try { callback(entry); } catch (error) { errors.push(error); }
	};
	try {
		const entries = local.map(entry => typeof entry?.options?.onCommit === 'function'
			? { ...entry, options: { ...entry.options, onCommit: guard(entry.options.onCommit) } }
			: entry);
		const delivery = typeof options?.onCommit === 'function' ? { ...options, onCommit: guard(options.onCommit) } : options;
		platform.publishBatched(entries, delivery);
	} catch (error) {
		withdraw();
		throw error;
	} finally { inside = false; }
	if (errors.length === 1) throw errors[0];
	if (errors.length > 1) throw new AggregateError(errors, 'batch onCommit callbacks failed');
}
