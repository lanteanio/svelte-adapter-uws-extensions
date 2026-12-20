import { isValidBusTopic } from './bus-validate.js';
import { GAP_EVENT } from './source-gap.js';
import { WS_SUBSCRIPTIONS } from './ws-subscriptions.js';

export const applicationTopic = topic => isValidBusTopic(topic) && !topic.startsWith('__');

/**
 * List the application topics held here, with their subscriber counts.
 * sendTo visits connections synchronously, so only take references there.
 * Callers consume at most one slice per turn. A null checkpoint yields to
 * I/O even when every inspected subscription is a duplicate or internal.
 *
 * @returns {Generator<[string, number] | null>}
 */
export function* localGapTopics(platform, source, capabilities, slice) {
	if (!capabilities.sendTo) return;
	/** @type {Set<string>[]} */
	const sets = [];
	platform.sendTo(userData => {
		const topics = userData?.[WS_SUBSCRIPTIONS];
		if (topics instanceof Set && topics.size > 0) sets.push(topics);
		return false;
	}, source, GAP_EVENT, null);

	if (capabilities.subscribers) {
		const seen = new Set();
		let skipped = 0;
		for (const topics of sets) {
			for (const topic of topics) {
				if (!seen.has(topic)) {
					seen.add(topic);
					if (applicationTopic(topic)) {
						const count = platform.subscribers(topic) | 0;
						if (count > 0) {
							yield [topic, count];
							continue;
						}
					}
				}
				if (++skipped >= slice) { skipped = 0; yield null; }
			}
		}
		return;
	}

	// A custom platform may list connections but have no native counts.
	const held = new Map();
	let inspected = 0;
	for (const topics of sets) {
		for (const topic of topics) {
			if (++inspected > slice) { inspected = 1; yield null; }
			if (applicationTopic(topic)) held.set(topic, (held.get(topic) || 0) + 1);
		}
	}
	yield* held;
}
