// What a replay store does about an event that it did not store, or stored and
// did not send. Such an event takes no number, so neither a page nor a returning
// client can tell that it is missing. The topic gets a new epoch, which makes
// every cursor of it outdated, and its pages are told to load again.
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { emitRegisteredFailure, firstReportInProcess } from './diagnostic.js';
import { clearTimer, monotonicNow, setTimer } from './runtime.js';
import { GAP_EVENT, GAP_HOLD_MS, GAP_MAX_JITTER_MS, GAP_MIN_SPACING_MS, REPLAY_GAP } from './source-gap.js';
import { WRAPPED_PLATFORM, platformWorker } from './topic-generation.js';

// Most topics remembered at a time, unless the store keeps more of them.
const MAX_LOST_TOPICS = 8192;
// The topics that are due start together, a few at a time and without waiting
// for each other: one shard that hangs holds up no topic of another one.
const TURN_MS = 250;
const TOPICS_PER_TURN = 256;
// While the store refuses, a few ask for all, so that the tries leave it to the app.
const TOPICS_PER_REFUSED_TURN = 4;
const RETRY_MAX_MS = 8000;
// Servers that lost events of one topic all try again within this time once the
// store is back. An epoch from before it is never taken for the new one.
const SHARED_EPOCH_MS = RETRY_MAX_MS + 2000;

const NOTICE = Object.freeze({ source: REPLAY_GAP, reason: 'publish-incomplete' });

/**
 * @typedef {object} LostTopic
 * @property {Map<any, any>} platforms - the platforms to tell, by their worker
 * @property {boolean} owed - whether something was lost since the last notice
 * @property {boolean} outdated - whether the topic needs a new epoch
 * @property {number} floor - the highest refused number of the caller
 * @property {number} lostAt
 * @property {number} due
 * @property {number} wait
 * @property {boolean} busy
 */

/**
 * @param {(topic: string, lostMs: number, floor: number) => Promise<number | null>} renew - gives the
 *   topic a new epoch and answers it, or null for a topic without one. The entries and the number stay.
 *   An epoch renewed within the last `lostMs`, by another server, is new enough.
 * @param {{ set: (topic: string, epoch: number) => void }} epochCache
 * @param {number} [maxTopics] of the store
 * @param {number} [maxInFlight] - tries at once, for a store whose tries share one line with everything else
 */
export function createReplayLosses(renew, epochCache, maxTopics = 0, maxInFlight = Infinity) {
	const kept = Math.max(MAX_LOST_TOPICS, maxTopics);
	/** @type {Map<string, LostTopic>} */
	const topics = new Map();
	/** @type {any} */
	let timer = null;
	let stopped = false;
	let refusing = false;
	let trying = 0;

	/** Whether no cursor of the topic may count as complete. A read asks again after its answer. */
	const outdated = (/** @type {string} */ topic) => topics.size > 0 && topics.get(topic)?.outdated === true;

	function arm() {
		if (timer !== null || stopped || topics.size === 0) return;
		timer = setTimer(turn, TURN_MS);
		timer?.unref?.();
	}

	/**
	 * @param {any} platform
	 * @param {string} topic
	 * @param {boolean} stored - a stored event only has to be told
	 * @param {unknown} [given] - the caller's own number of the event
	 */
	function lost(platform, topic, stored, given) {
		if (stopped) return;
		const at = monotonicNow();
		let entry = topics.get(topic);
		if (!entry) {
			if (topics.size >= kept) {
				if (firstReportInProcess(EXTENSIONS_ERROR_IDS.REPLAY_LOST_TOPICS_OVER_CAP)) {
					emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REPLAY_LOST_TOPICS_OVER_CAP, { attributes: { topics: kept } });
				}
				return;
			}
			entry = { platforms: new Map(), owed: false, outdated: false, floor: 0, lostAt: at, due: at + GAP_HOLD_MS, wait: GAP_HOLD_MS, busy: false };
			topics.set(topic, entry);
		}
		entry.owed = true;
		// The platform of a bus reaches the pages of this worker and those of the others.
		const worker = platformWorker(platform);
		if (platform[WRAPPED_PLATFORM] || !entry.platforms.get(worker)?.[WRAPPED_PLATFORM]) entry.platforms.set(worker, platform);
		if (!stored) {
			entry.outdated = true;
			entry.lostAt = at;
			if (Number(given) > entry.floor) entry.floor = Number(given);
		}
		arm();
	}

	function turn() {
		timer = null;
		const at = monotonicNow();
		let left = Math.min(refusing ? TOPICS_PER_REFUSED_TURN : TOPICS_PER_TURN, maxInFlight - trying);
		for (const [topic, entry] of topics) {
			if (left <= 0) break;
			if (entry.busy || entry.due > at) continue;
			if (!entry.owed) { topics.delete(topic); continue; }
			left--;
			trying++;
			void settle(topic, entry).finally(() => { trying--; });
		}
		arm();
	}

	/** @param {string} topic @param {LostTopic} entry */
	async function settle(topic, entry) {
		const { platforms, floor } = entry;
		entry.busy = true;
		entry.owed = false;
		entry.platforms = new Map();
		try {
			if (entry.outdated) {
				const epoch = await renew(topic, Math.min(monotonicNow() - entry.lostAt, SHARED_EPOCH_MS), floor);
				if (stopped) return;
				refusing = false;
				if (epoch !== null) epochCache.set(topic, epoch);
				// An event lost meanwhile may be younger than this epoch.
				if (!entry.owed) { entry.outdated = false; entry.floor = 0; }
			}
		} catch {
			// The store still refuses. Pages told now would load from it in vain.
			for (const [worker, platform] of platforms) if (!entry.platforms.has(worker)) entry.platforms.set(worker, platform);
			entry.owed = true;
			refusing = true;
			// To the end of the line, the next ones may belong to another shard.
			if (topics.delete(topic)) topics.set(topic, entry);
			entry.wait = Math.min(entry.wait * 2, RETRY_MAX_MS);
			entry.due = monotonicNow() + entry.wait;
			entry.busy = false;
			return;
		}
		// The entry stays for the time in which no second notice may follow.
		entry.wait = GAP_HOLD_MS;
		entry.due = monotonicNow() + GAP_MIN_SPACING_MS;
		entry.busy = false;
		for (const platform of platforms.values()) void tell(platform, topic);
	}

	/** @param {any} platform @param {string} topic */
	async function tell(platform, topic) {
		// The consumer of a system topic is a plugin, which cannot act on it.
		if (topic.startsWith('__')) return;
		try { if (typeof platform.publish !== 'function') return; }
		catch { return; }
		try {
			const sent = await platform.publish(topic, GAP_EVENT, NOTICE, { seq: false, jitterMs: GAP_MAX_JITTER_MS });
			// Refused at an egress limit, unless nobody is there. A bus tries again by itself.
			if (sent === false && platform.subscribers?.(topic) > 0) lost(platform, topic, true);
		} catch { lost(platform, topic, true); }
	}

	return {
		outdated,
		lost,
		/**
		 * Look at an outcome other than `committed`.
		 * @template {{ outcome: string, persisted: boolean | null }} T
		 * @param {any} platform @param {string} topic @param {unknown} given - the caller's own number
		 * @param {T} result
		 * @returns {T}
		 */
		report(platform, topic, given, result) {
			lost(platform, topic, result.persisted === true, given);
			return result;
		},
		/**
		 * An event refused before the write.
		 * @template E
		 * @param {any} platform @param {string} topic @param {unknown} given @param {E} error
		 * @returns {E}
		 */
		refuse(platform, topic, given, error) {
			lost(platform, topic, false, given);
			return error;
		},
		/** Answers of the store about the epochs of topics, without those that wait for a new one. */
		epochs: (/** @type {(names: string[]) => Promise<Map<string, number>>} */ currentEpochs) => async (/** @type {string[]} */ names) => {
			const epochs = await currentEpochs(names);
			if (topics.size > 0) for (const topic of names) if (outdated(topic)) epochs.set(topic, -1);
			return epochs;
		},
		stop() {
			stopped = true;
			if (timer !== null) clearTimer(timer);
			topics.clear();
		}
	};
}
