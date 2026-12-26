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

/** Send a stored event, or without `seq` one that was not stored. Everything but `committed` goes to `losses`. */
export async function reportedFanout(losses, platform, publish, topic, event, data, options, seq, storageError, given) {
	let result;
	try {
		const broadcasted = Boolean(await publish.call(platform, topic, event, data, options));
		if (seq !== undefined) return { outcome: 'committed', persisted: true, broadcasted, phase: 'complete', seq };
		result = { outcome: 'degraded', persisted: false, broadcasted, phase: 'complete', error: redactCause(storageError) };
	} catch (error) {
		result = seq === undefined
			? { outcome: 'indeterminate', persisted: false, broadcasted: null, phase: 'fanout', error }
			: { outcome: 'fanout-failed', persisted: true, broadcasted: null, phase: 'fanout', seq, error };
	}
	return losses.report(platform, topic, given, result);
}
