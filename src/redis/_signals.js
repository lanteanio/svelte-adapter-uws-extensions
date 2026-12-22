import { createBusValidator } from '../shared/bus-validate.js';
import { MULTI_WORKER_RUNTIME } from '../shared/sequence-authority.js';

/** svelte-realtime calls this method of a bus to learn whether to follow signal topics on it. */
export const FOLLOW_SIGNALS = Symbol.for('svelte-realtime.follow-signals.v1');

const names = createBusValidator({ label: 'signal', allowSystemTopics: true });

/** Whether a frame has the topic of `ctx.signal`, `__signal:<userId>`, and names a bus carries. */
export function isSignal(topic, event) {
	return typeof topic === 'string' && topic.length > 9 && topic.startsWith('__signal:') && names.acceptEnvelope(topic, event);
}

/**
 * How one Redis bus carries signals, the one `__` topic of applications.
 *
 * Other processes get them through Redis. The other workers of this process
 * get them through the adapter's relay as long as `allowSystemTopics` is not
 * true: it needs no subscriber there, so a bus nobody activated, a broken
 * activation or a topic the worker does not follow cost no signal. Those
 * workers read the Redis copy too, so it carries the process id and they drop
 * it. A signal with an authoritative seq cannot take the adapter's relay and
 * is not stamped.
 *
 * @param {boolean | undefined} allowSystemTopics
 */
export function createSignalRouting(allowSystemTopics) {
	const accepted = allowSystemTopics !== false;
	return {
		accepted,
		/** Whether envelopes and batch entries have to go through stamp(). */
		stamps: MULTI_WORKER_RUNTIME && allowSystemTopics !== true,
		/** @param {any} frame @param {unknown} processId */
		stamp(frame, processId) {
			if (typeof frame.s !== 'number' && isSignal(frame.topic, frame.event)) frame.processId = processId;
			return frame;
		},
		/** Whether a received signal is for this worker, whose platform has `processId`. */
		admits(frameProcessId, processId) {
			return accepted && (!MULTI_WORKER_RUNTIME || (typeof processId === 'string' && frameProcessId !== processId));
		}
	};
}
