/** Keep the established boolean method and the optional typed companion on one write path. */
export function replayPublishMethods(write) {
	return {
		publish(platform, topic, event, data, options) {
			return write(platform, topic, event, data, options, false);
		},
		publishOutcome(platform, topic, event, data, options) {
			return write(platform, topic, event, data, options, true);
		}
	};
}

export function storageOutcome(error, rejected) {
	return { outcome: rejected ? 'storage-rejected' : 'indeterminate', persisted: rejected ? false : null, broadcasted: false, phase: 'storage', error };
}

/** PG ErrorResponse for an aborted single-statement autocommit write. Network errors,
 * shutdown and statement-completion-unknown are intentionally not proof of rejection. */
export function rejectedStatement(error) {
	return error?.severity === 'ERROR' && /^(?:22|23|40|42|53|P0)[A-Z0-9]{3}$/.test(error.code) && error.code !== '40003';
}

export async function reportedFanout(platform, topic, event, data, options, seq, storageError) {
	try {
		const broadcasted = Boolean(await platform.publish(topic, event, data, options));
		if (seq === undefined) return { outcome: 'degraded', persisted: false, broadcasted, phase: 'complete', error: storageError };
		return { outcome: 'committed', persisted: true, broadcasted, phase: 'complete', seq };
	} catch (error) {
		if (seq === undefined) return { outcome: 'indeterminate', persisted: false, broadcasted: null, phase: 'fanout', error };
		return { outcome: 'fanout-failed', persisted: true, broadcasted: null, phase: 'fanout', seq, error };
	}
}
