// What a replay store does about an event that it did not store, or stored and
// did not send. Such an event takes no number, so neither a page nor a returning
// client can tell that it is missing. The topic gets a new epoch, which makes
// every cursor of it outdated, and its pages are told to load again.
import { replayPublisher } from './replay-outcome.js';
import { assertPublishNames, publishSeq } from './replay-sequence.js';
import { clearTimer, monotonicNow, setTimer } from './runtime.js';
import { GAP_EVENT, GAP_HOLD_MS, GAP_MAX_JITTER_MS, GAP_MIN_SPACING_MS, REPLAY_GAP } from './source-gap.js';
import { WRAPPED_PLATFORM, platformWorker } from './topic-generation.js';

// Most topics remembered at a time, as many as the buses remember.
const MAX_LOST_TOPICS = 8192;
// The topics that are due start together, a few at a time and without waiting
// for each other: one shard that hangs holds up no topic of another one.
const TURN_MS = 250;
const TOPICS_PER_TURN = 256;
const RETRY_MAX_MS = 8000;
// Servers that lost events of one topic all try again within this time once the
// store is back. An epoch from before it is never taken for the new one.
const SHARED_EPOCH_MS = RETRY_MAX_MS + 2000;

const NOTICE = Object.freeze({ source: REPLAY_GAP, reason: 'publish-incomplete' });

/** A refused number is no loss: the caller learns of it and can send the event itself. */
const REFUSED_NUMBER = new Set(['REPLAY_SEQ_MODE', 'REPLAY_SEQ_NOT_INCREASING']);

/** Whether a publish was refused for its arguments. That is a mistake in the code, and no event of the topic. */
function wrongCall(platform, topic, event, options) {
	try {
		assertPublishNames(topic, event);
		publishSeq(options);
		replayPublisher(platform);
		return false;
	} catch { return true; }
}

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
 */
export function createReplayLosses(renew, epochCache) {
	/** @type {Map<string, LostTopic>} */
	const topics = new Map();
	/** @type {any} */
	let timer = null;
	let stopped = false;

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
			if (topics.size >= MAX_LOST_TOPICS) return;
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
		let started = 0;
		for (const [topic, entry] of topics) {
			if (entry.busy || entry.due > at) continue;
			if (!entry.owed) { topics.delete(topic); continue; }
			void settle(topic, entry);
			if (++started === TOPICS_PER_TURN) break;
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
				if (epoch !== null) epochCache.set(topic, epoch);
				// An event lost meanwhile may be younger than this epoch.
				if (!entry.owed) { entry.outdated = false; entry.floor = 0; }
			}
		} catch {
			// The store still refuses. Pages told now would load from it in vain.
			for (const [worker, platform] of platforms) if (!entry.platforms.has(worker)) entry.platforms.set(worker, platform);
			entry.owed = true;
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
		try { await platform.publish(topic, GAP_EVENT, NOTICE, { seq: false, jitterMs: GAP_MAX_JITTER_MS }); }
		catch { lost(platform, topic, true); }
	}

	/** Look at what a publish answered, beside its caller. */
	function watch(/** @type {Promise<any>} */ writing, platform, /** @type {string[]} */ names, /** @type {() => boolean} */ wrong, given) {
		writing.then(result => {
			const outcome = result?.outcome;
			if (outcome === undefined || outcome === 'committed' || (outcome === 'retention-failed' && result.broadcasted === true)) return;
			lost(platform, names[0], result.persisted === true, given);
		}, error => {
			if (REFUSED_NUMBER.has(error?.code) || wrong()) return;
			for (const topic of new Set(names)) lost(platform, topic, error?.code === 'REPLICATION_TIMEOUT', given);
		});
		return writing;
	}

	return {
		/** Answers of the store about the epochs of topics, without those that wait for a new one. */
		epochs: (/** @type {(names: string[]) => Promise<Map<string, number>>} */ currentEpochs) => async (/** @type {string[]} */ names) => {
			const epochs = await currentEpochs(names);
			if (topics.size > 0) for (const topic of names) if (outdated(topic)) epochs.set(topic, -1);
			return epochs;
		},
		/**
		 * Watch the publishes of a store, and call no cursor of a marked topic complete.
		 * @template {Record<string, any>} T
		 * @param {T} tracker
		 * @returns {T}
		 */
		attach(tracker) {
			const { publish, publishBatch, publishIdempotent, replay, read, since, gap, destroy } = tracker;
			/** @type {any} */
			const guarded = tracker;
			guarded.publish = (platform, topic, event, data, options) =>
				watch(publish(platform, topic, event, data, options), platform, [topic], () => wrongCall(platform, topic, event, options), options?.seq);
			if (publishIdempotent) guarded.publishIdempotent = (platform, topic, event, data, options) =>
				watch(publishIdempotent(platform, topic, event, data, options), platform, [topic],
					() => typeof options?.producerId !== 'string' || typeof options.requestId !== 'string' || wrongCall(platform, topic, event));
			if (publishBatch) guarded.publishBatch = (platform, messages) =>
				watch(publishBatch(platform, messages), platform, Array.isArray(messages) ? messages.map(message => message?.topic) : [],
					() => !Array.isArray(messages) || messages.some(message => wrongCall(platform, message?.topic, message?.event)));
			// No stored epoch is -1, so the store answers as after a reset.
			guarded.replay = (ws, topic, sinceSeq, platform, reqId, epoch, event, preAuthorized) =>
				replay(ws, topic, sinceSeq, platform, reqId, outdated(topic) ? -1 : epoch, event, preAuthorized);
			guarded.read = async (topic, sinceSeq, epoch) => {
				// The store can have read before the new epoch and answer after it.
				const before = outdated(topic);
				const answer = await read(topic, sinceSeq, epoch);
				if (!before && !outdated(topic)) return answer;
				return { ...answer, events: epoch == null ? answer.events : [], complete: false };
			};
			guarded.since = async (topic, sinceSeq, epoch) => {
				const before = epoch != null && outdated(topic);
				const events = await since(topic, sinceSeq, epoch);
				return before || (epoch != null && outdated(topic)) ? null : events;
			};
			guarded.gap = async (topic, lastSeenSeq) => {
				const before = outdated(topic);
				const answer = await gap(topic, lastSeenSeq);
				return before || outdated(topic) ? { truncated: true, missingFrom: lastSeenSeq + 1 } : answer;
			};
			guarded.destroy = () => {
				stopped = true;
				if (timer !== null) clearTimer(timer);
				topics.clear();
				destroy();
			};
			return tracker;
		}
	};
}
