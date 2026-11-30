import { monotonicNow, setTimer, clearTimer } from '../shared/runtime.js';

/**
 * The adapter's reserved event for an external-source delivery gap
 * (its PROTOCOL.md section 4.1): subscribers of the envelope's topic may have
 * missed events, so a receiver drops its resume offsets and loads fresh state.
 */
export const GAP_EVENT = '__realtime.gap';

// A round of notices waits this long for further losses to merge into it, and
// two rounds are at least GAP_MIN_SPACING_MS apart. Every notice makes its
// subscribers reload, so a subscriber that keeps reconnecting, or any number
// of instances reporting the same topic, costs each client one reload per
// topic in that time, and no client stays stale longer than that after
// delivery came back.
export const GAP_HOLD_MS = 1000;
export const GAP_MIN_SPACING_MS = 10000;
// The de-herd window a notice carries: 1 ms per local subscriber of the topic
// up to this, the adapter's own rule for its relay gap marker.
export const GAP_MAX_JITTER_MS = 2000;
// Most topics remembered between two relay attempts, and most topics peers
// can name for one round. A relay queue holds as many envelopes, so one full
// queue can name them all.
export const GAP_MAX_LOST_TOPICS = 8192;
// Topics notified per timer turn, so a round over many topics yields to I/O.
const SLICE = 256;
// A notice the platform refused, and a relay Redis did not take, is tried
// again after these.
const RETRY_FIRST_MS = 1000;
const RETRY_MAX_MS = 30000;
// How often one round offers a refused notice to the platform.
const PUBLISH_ATTEMPTS = 5;

/** @typedef {{ topic: string, subscribers: number | null, data: object, refusals: number }} GapOffer */

const isApplicationTopic = (topic) => typeof topic === 'string' && topic.length > 0
	&& !(topic.charCodeAt(0) === 95 && topic.charCodeAt(1) === 95);

/**
 * Gap notices of one bus.
 *
 * A bus is an external change source for the instance it delivers to: what
 * peers publish reaches this instance's subscribers through Redis only, and
 * nothing lost on the way is replayed. Two losses are observable.
 *
 * This instance missed frames, while its subscriber connection was restoring
 * its channels or while its activation kept failing. Once delivery is back
 * (restoreEnded(), lostInbound()), every application topic `localTopics`
 * names is owed a notice on this instance. Its peers missed nothing.
 *
 * This instance's relay did not reach Redis (lostOutbound(topics)): the queue
 * refused the envelope, its breaker was open, or the publish failed. Its own
 * subscribers were served; the subscribers of those topics on every other
 * instance were not. The topics are remembered, bounded, and `relay` carries
 * one notice per topic to the other instances once Redis takes relays again.
 * A receiving bus hands such a notice to peerLost(topic), which owes that
 * topic a notice there.
 *
 * Whatever is owed goes out in rounds: one notice per topic to this
 * instance's own subscribers, merged over GAP_HOLD_MS and spaced
 * GAP_MIN_SPACING_MS apart, however many losses and peers reported it.
 *
 * Nothing here runs on a publish that is relayed: losses are recorded where a
 * relay is refused or fails, and notices go out from timers.
 *
 * @param {{
 *   source: string,
 *   platform: () => any,
 *   localTopics: (platform: any, everything: boolean) => Iterable<[string, number]>,
 *   relay: (topic: string, data: { source: string, reason: string }, jitterMs: number) => void
 * }} options - `source` identifies the bus in the notice; `platform` is the
 *   platform the bus delivers to, or null while it is not active;
 *   `localTopics` lists the application topics that missed frames here with
 *   their local subscriber counts, or every one the bus delivers when
 *   `everything` is set; `relay` queues a notice for the other instances
 *   without delivering it here, and reports a refusal through lostOutbound().
 */
export function createGapNotices({ source, platform, localTopics, relay }) {
	const reconnected = Object.freeze({ source, reason: 'reconnected' });
	const dropped = Object.freeze({ source, reason: 'relay-dropped' });

	// Bumped by stop(): a round in progress ends at its next step.
	let generation = 0;

	// What the next round owes: the topics that missed frames here, the topics
	// peers named, or every topic once peers named more than can be held.
	let restoring = false;
	let sweepOwed = false;
	/** @type {Set<string>} */
	const reported = new Set();
	let reportedOverflow = false;
	/** @type {GapOffer[]} Distinct refused offers waiting for a replacement round. */
	let carried = [];
	let running = false;
	// The wait before a round, between two of its steps, or before its retry.
	/** @type {any} */
	let roundTimer = null;
	let lastRoundAt = -Infinity;

	const owes = () => sweepOwed || reportedOverflow || reported.size > 0;

	function later(fn, ms) {
		roundTimer = setTimer(() => {
			roundTimer = null;
			fn();
		}, ms);
		roundTimer?.unref?.();
	}

	function scheduleRound() {
		if (!owes() || restoring || running || roundTimer !== null) return;
		const at = monotonicNow();
		const gen = generation;
		later(() => startRound(gen), Math.max(at + GAP_HOLD_MS, lastRoundAt + GAP_MIN_SPACING_MS) - at);
	}

	function startRound(gen) {
		// A restore that began during the wait ends with its own round.
		if (gen !== generation || !owes() || restoring) return;
		const sweep = sweepOwed;
		const everything = reportedOverflow;
		const named = [...reported];
		sweepOwed = false;
		reportedOverflow = false;
		reported.clear();
		const target = platform();
		if (!target) { carried = []; return; }
		running = true;
		lastRoundAt = monotonicNow();
		// One entry per topic: its name, its local subscribers (null when the
		// platform cannot count them) and what the notice says.
		/** @type {GapOffer[]} */
		const entries = [];
		const listed = new Set();
		if (sweep || everything) {
			try {
				for (const [topic, subscribers] of localTopics(target, everything)) {
					listed.add(topic);
					entries.push({ topic, subscribers, data: sweep ? reconnected : dropped, refusals: 0 });
				}
			} catch { /* a platform that cannot be listed gets the named topics only */ }
		}
		const countable = typeof target.subscribers === 'function';
		for (const topic of named) {
			if (listed.has(topic)) continue;
			listed.add(topic);
			entries.push({ topic, subscribers: countable ? 0 : null, data: dropped, refusals: 0 });
		}
		// A new loss on a topic gets one fresh offer. A different topic keeps
		// the notice and remaining attempts its subscribers are still owed.
		for (const entry of carried) if (!listed.has(entry.topic)) entries.push(entry);
		carried = [];
		step({ target, entries, index: 0, attempt: 1, refused: [], countable }, gen);
	}

	/** @param {{ target: any, entries: GapOffer[], index: number, attempt: number, refused: GapOffer[], countable: boolean }} round */
	function step(round, gen) {
		if (gen !== generation) return;
		const { target, entries } = round;
		const end = Math.min(round.index + SLICE, entries.length);
		for (; round.index < end; round.index++) {
			const entry = entries[round.index];
			try {
				let subscribers = entry.subscribers;
				// A topic a peer named, and any topic on a retry, is counted
				// now: only its subscribers at this moment can be told.
				if (round.countable && (subscribers === 0 || entry.refusals > 0)) subscribers = target.subscribers(entry.topic);
				if (subscribers !== null && !(subscribers > 0)) continue;
				const jitterMs = subscribers === null ? GAP_MAX_JITTER_MS : Math.min(GAP_MAX_JITTER_MS, subscribers);
				// This worker's own fan-out, like every frame the bus delivers.
				const delivered = target.publish(entry.topic, GAP_EVENT, entry.data, { relay: false, seq: false, jitterMs });
				// A refused publish reached nobody.
				if (delivered === false && ++entry.refusals < PUBLISH_ATTEMPTS) round.refused.push(entry);
			} catch { /* a topic the platform will not publish is not retried */ }
		}
		if (round.index < entries.length) {
			later(() => step(round, gen), 0);
			return;
		}
		if (round.refused.length > 0 && !owes()) {
			const next = { target, entries: round.refused, index: 0, attempt: round.attempt + 1, refused: [], countable: round.countable };
			later(() => retry(next, gen), Math.min(RETRY_FIRST_MS * 2 ** (round.attempt - 1), RETRY_MAX_MS));
			return;
		}
		carried = round.refused;
		running = false;
		scheduleRound();
	}

	function retry(round, gen) {
		if (gen !== generation) return;
		if (owes()) {
			carried = round.entries;
			running = false;
			scheduleRound();
			return;
		}
		step(round, gen);
	}

	// This instance's relays did not reach Redis.
	/** @type {Set<string>} */
	const lost = new Set();
	/** @type {any} */
	let relayTimer = null;
	let relayWait = 0;

	function relayLost() {
		relayTimer = null;
		const topics = [...lost];
		lost.clear();
		// A notice the queue refuses, or Redis fails, comes back through
		// lostOutbound() and waits twice as long.
		for (let i = 0; i < topics.length; i++) {
			try { relay(topics[i], dropped, GAP_MAX_JITTER_MS); } catch { /* no channel to send this topic on */ }
		}
	}

	return {
		get generation() { return generation; },
		/** The subscriber lost its channels and is restoring them. */
		restoreStarted() {
			restoring = true;
			sweepOwed = true;
		},
		/** The channels are back; does nothing unless a restore was started. */
		restoreEnded() {
			if (!restoring) return;
			restoring = false;
			scheduleRound();
		},
		/** Frames were missed in a window that is already over. */
		lostInbound() {
			sweepOwed = true;
			scheduleRound();
		},
		/**
		 * A peer could not relay this topic. A system topic's consumer is a
		 * plugin, which cannot act on the notice, so it is not owed one.
		 * @param {unknown} topic
		 */
		peerLost(topic) {
			if (!isApplicationTopic(topic)) return;
			if (reported.size < GAP_MAX_LOST_TOPICS) reported.add(/** @type {string} */ (topic));
			else if (!reported.has(/** @type {string} */ (topic))) reportedOverflow = true;
			scheduleRound();
		},
		/**
		 * Relays for these topics did not reach Redis.
		 * @param {string | ReadonlyArray<string | { topic?: unknown }> | null | undefined} topics
		 * @param {number} [submitted] Generation that issued the Redis command.
		 */
		lostOutbound(topics, submitted = generation) {
			if (submitted !== generation) return;
			if (typeof topics === 'string') {
				if (isApplicationTopic(topics) && lost.size < GAP_MAX_LOST_TOPICS) lost.add(topics);
			} else if (Array.isArray(topics)) {
				for (let i = 0; i < topics.length; i++) {
					const entry = topics[i];
					const topic = typeof entry === 'string' ? entry : entry?.topic;
					if (isApplicationTopic(topic) && lost.size < GAP_MAX_LOST_TOPICS) lost.add(topic);
				}
			}
			if (lost.size === 0 || relayTimer !== null) return;
			relayWait = relayWait === 0 ? RETRY_FIRST_MS : Math.min(relayWait * 2, RETRY_MAX_MS);
			relayTimer = setTimer(relayLost, relayWait);
			relayTimer?.unref?.();
		},
		/** A relay reached Redis; with nothing left to send, the next loss waits the first delay again. */
		relayed(submitted = generation) {
			if (submitted === generation && lost.size === 0 && relayTimer === null) relayWait = 0;
		},
		/** The bus is deactivating: drop what is pending and every timer. */
		stop() {
			generation++;
			if (roundTimer !== null) {
				clearTimer(roundTimer);
				roundTimer = null;
			}
			if (relayTimer !== null) {
				clearTimer(relayTimer);
				relayTimer = null;
			}
			restoring = false;
			sweepOwed = false;
			reported.clear();
			carried = [];
			reportedOverflow = false;
			running = false;
			lastRoundAt = -Infinity;
			lost.clear();
			relayWait = 0;
		}
	};
}
