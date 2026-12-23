// What a replay store keeps of a topic it dropped past `maxTopics`, or whose
// events expired: the number and the epoch, no event data. The next event goes
// on from there, so pages that missed nothing stay as they are.
import { monotonicNow } from './runtime.js';

/** How long the number and the epoch outlive the events. */
export const DROPPED_TOPIC_SECONDS = 86_400;

/** Dropped topics remembered per store. Past it, the ones dropped first are forgotten. */
export const MAX_DROPPED_TOPICS = 10_000;

/** This many dropped topics with a new event within an hour mean the cap is too small. */
const RETURN_WINDOW_MS = 3_600_000;
const MIN_RETURNS = 10;
const MAX_RETURNS = 100;

/**
 * Call `report` while dropped topics keep getting events: as many as `maxTopics`
 * within an hour, between 10 and 100. A late event or two on a finished topic
 * report nothing.
 *
 * @param {number} maxTopics
 * @param {() => void} report
 */
export function countReturns(maxTopics, report) {
	const enough = Math.min(Math.max(maxTopics, MIN_RETURNS), MAX_RETURNS);
	let returns = 0;
	let windowEnd = -Infinity;
	return () => {
		const at = monotonicNow();
		if (at >= windowEnd) {
			windowEnd = at + RETURN_WINDOW_MS;
			returns = 0;
		}
		if (++returns === enough) report();
	};
}
