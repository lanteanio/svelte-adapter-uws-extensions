import { redactCause } from './replay-helpers.js';

// Resolve the method before storage. A getter can throw or replace the
// publisher, and the original receiver must survive an asynchronous write.
export function replayPublisher(platform) {
	if (platform == null) throw new TypeError('replay: platform must be an object with a publish() method');
	const publish = platform.publish;
	if (typeof publish !== 'function') throw new TypeError('replay: platform.publish must be a function');
	return publish;
}

export function storageOutcome(error, rejected) {
	return { outcome: rejected ? 'storage-rejected' : 'indeterminate', persisted: rejected ? false : null, broadcasted: false, phase: 'storage', error: redactCause(error) };
}

/** PG ErrorResponse for an aborted single-statement autocommit write. Network errors,
 * shutdown and statement-completion-unknown are intentionally not proof of rejection. */
export function rejectedStatement(error) {
	return error?.severity === 'ERROR' && /^(?:22|23|40|42|53|P0)[A-Z0-9]{3}$/.test(error.code) && error.code !== '40003';
}

export async function reportedFanout(platform, publish, topic, event, data, options, seq, storageError) {
	try {
		const broadcasted = Boolean(await publish.call(platform, topic, event, data, options));
		if (seq === undefined) return { outcome: 'degraded', persisted: false, broadcasted, phase: 'complete', error: redactCause(storageError) };
		return { outcome: 'committed', persisted: true, broadcasted, phase: 'complete', seq };
	} catch (error) {
		if (seq === undefined) return { outcome: 'indeterminate', persisted: false, broadcasted: null, phase: 'fanout', error };
		return { outcome: 'fanout-failed', persisted: true, broadcasted: null, phase: 'fanout', seq, error };
	}
}
