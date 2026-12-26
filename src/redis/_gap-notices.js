import { monotonicNow, setTimer, clearTimer } from '../shared/runtime.js';

import { GAP_EVENT, GAP_HOLD_MS, GAP_MIN_SPACING_MS, GAP_MAX_JITTER_MS, REPLAY_GAP } from '../shared/source-gap.js';
export { GAP_EVENT, GAP_HOLD_MS, GAP_MIN_SPACING_MS, GAP_MAX_JITTER_MS };

// A round waits GAP_HOLD_MS for further losses to merge into it, and
// two rounds are at least GAP_MIN_SPACING_MS apart. Every notice makes its
// subscribers reload, so a subscriber that keeps reconnecting, or any number
// of instances reporting the same topic, costs each client one reload per
// topic in that time, and no client stays stale longer than that after
// delivery came back.

// Most topics remembered between two relay attempts, and most topics peers
// can name for one round. A relay queue holds as many envelopes, so one full
// queue can name them all.
export const GAP_MAX_LOST_TOPICS = 8192;
// Topics notified per timer turn, so a round over many topics yields to I/O.
export const GAP_SLICE = 256;
const SLICE = GAP_SLICE;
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
 * Add every application topic carried by `topics` (a single topic string or
 * an array of strings / `{ topic }` entries) into `out`, bounded by
 * `GAP_MAX_LOST_TOPICS`.
 * @param {string | ReadonlyArray<string | { topic?: unknown }> | null | undefined} topics
 * @param {Set<string>} out
 */
export function collectApplicationTopics(topics, out) {
	if (typeof topics === 'string') {
		if (isApplicationTopic(topics) && out.size < GAP_MAX_LOST_TOPICS) out.add(topics);
	} else if (Array.isArray(topics)) {
		for (let i = 0; i < topics.length; i++) {
			const entry = topics[i];
			const topic = typeof entry === 'string' ? entry : entry?.topic;
			if (isApplicationTopic(topic) && out.size < GAP_MAX_LOST_TOPICS) out.add(topic);
		}
	}
}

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
 * names is owed a notice on this instance. Its peers missed nothing. A bus
 * that started late names the topics connections already held (startedLate()),
 * so nobody who subscribes later is told to reload.
 *
 * This instance's relay did not reach Redis (lostOutbound(topics)): the queue
 * refused the envelope, its breaker was open, or the publish failed. Its own
 * subscribers were served; the subscribers of those topics on every other
 * instance were not. The topics are remembered, bounded, and `relay` carries
 * one notice per topic to the other instances once Redis takes relays again.
 * A receiving bus hands such a notice to peerLost(topic), which owes that
 * topic a notice there. The notice of a replay store on another instance
 * arrives the same way, so several stores that lose events of one topic have
 * its subscribers here load once.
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
 *   localTopics: (platform: any) => Iterable<[string, number] | null>,
 *   relay: (topic: string, data: { source: string, reason: string }, jitterMs: number) => void
 * }} options - `source` identifies the bus in the notice; `platform` is the
 *   platform the bus delivers to, or null while it is not active;
 *   `localTopics` lists the application topics that missed frames here with
 *   their local subscriber counts (and may yield `null` as a slice checkpoint);
 *   `relay` queues a notice for the other instances without delivering it here,
 *   and reports a refusal through lostOutbound().
 */
export function createGapNotices({ source, platform, localTopics, relay }) {
	const reconnected = Object.freeze({ source, reason: 'reconnected' });
	const dropped = Object.freeze({ source, reason: 'relay-dropped' });

	// Bumped by stop(): a round in progress ends at its next step.
	let generation = 0;

	// What the next round owes: the topics that missed frames here, and the
	// bounded set of topics peers named. `restoring` pauses only the inbound
	// reconnect sweep so a stuck resubscribe cannot block peer-named rounds.
	let restoring = false;
	let sweepOwed = false;
	/** @type {Map<string, object>} */
	const reported = new Map();
	/** @type {Set<string>} topics held when the bus started late */
	const late = new Set();
	/** @type {Set<Set<string>> | null} the same of every bus on this worker */
	let waiting = null;
	/** @type {GapOffer[]} Distinct refused offers waiting for a replacement round. */
	let carried = [];
	let running = false;
	// The wait before a round, between two of its steps, or before its retry.
	/** @type {any} */
	let roundTimer = null;
	let lastRoundAt = -Infinity;

	const canSweep = () => sweepOwed && !restoring;
	const owes = () => canSweep() || reported.size > 0 || late.size > 0;

	function forgetLate() {
		waiting?.delete(late);
		late.clear();
	}

	function later(fn, ms) {
		roundTimer = setTimer(() => {
			roundTimer = null;
			fn();
		}, ms);
		roundTimer?.unref?.();
	}

	function scheduleRound() {
		if (!owes() || running || roundTimer !== null) return;
		const at = monotonicNow();
		const gen = generation;
		later(() => startRound(gen), Math.max(at + GAP_HOLD_MS, lastRoundAt + GAP_MIN_SPACING_MS) - at);
	}

	function startRound(gen) {
		if (gen !== generation || !owes()) return;
		const sweep = canSweep();
		const target = platform();
		const named = [];
		if (target && late.size > 0) {
			// This notice covers every bus that waits to send the same one.
			for (const other of waiting) if (other !== late) for (const topic of late) other.delete(topic);
			for (const topic of late) named.push([topic, reconnected]);
		}
		for (const entry of reported) named.push(entry);
		if (sweep) sweepOwed = false;
		forgetLate();
		reported.clear();
		if (!target) { carried = []; return; }
		running = true;
		let topicIter = null;
		if (sweep) {
			try {
				const iterable = localTopics(target);
				if (iterable && typeof iterable[Symbol.iterator] === 'function') {
					topicIter = iterable[Symbol.iterator]();
				}
			} catch { /* a platform that cannot be listed gets the named topics only */ }
		}
		const round = {
			target,
			topicIter,
			listed: new Set(),
			named,
			namedIndex: 0,
			carried,
			carriedIndex: 0,
			attempt: 1,
			refused: [],
			countable: typeof target.subscribers === 'function',
			started: false
		};
		carried = [];
		step(round, gen);
	}

	function deliverOffer(round, entry) {
		try {
			let subscribers = entry.subscribers;
			// A topic a peer named, and any topic on a retry, is counted
			// now: only its subscribers at this moment can be told.
			if (round.countable && (subscribers === 0 || entry.refusals > 0)) subscribers = round.target.subscribers(entry.topic);
			if (subscribers !== null && !(subscribers > 0)) return;
			if (!round.started) {
				round.started = true;
				lastRoundAt = monotonicNow();
			}
			const jitterMs = subscribers === null ? GAP_MAX_JITTER_MS : Math.min(GAP_MAX_JITTER_MS, Math.max(subscribers, round.target.connections || 0));
			// This worker's own fan-out, like every frame the bus delivers.
			const delivered = round.target.publish(entry.topic, GAP_EVENT, entry.data, { relay: false, seq: false, jitterMs });
			// A refused publish reached nobody.
			if (delivered === false && ++entry.refusals < PUBLISH_ATTEMPTS) round.refused.push(entry);
		} catch { /* a topic the platform will not publish is not retried */ }
	}

	/**
	 * @param {{
	 *   target: any,
	 *   topicIter: Iterator<[string, number] | null> | null,
	 *   listed: Set<string>,
	 *   named: [string, object][],
	 *   namedIndex: number,
	 *   carried: GapOffer[],
	 *   carriedIndex: number,
	 *   attempt: number,
	 *   refused: GapOffer[],
	 *   countable: boolean,
	 *   started: boolean
	 * }} round
	 * @param {number} gen
	 */
	function step(round, gen) {
		if (gen !== generation) return;
		let budget = SLICE;
		while (budget > 0 && round.topicIter !== null) {
			let next;
			try { next = round.topicIter.next(); }
			catch { round.topicIter = null; break; }
			if (next.done) { round.topicIter = null; break; }
			if (next.value === null) {
				// Yield checkpoint from a lazy local-topic scan.
				budget = 0;
				break;
			}
			const [topic, subscribers] = next.value;
			if (round.listed.has(topic)) { budget--; continue; }
			round.listed.add(topic);
			deliverOffer(round, { topic, subscribers, data: reconnected, refusals: 0 });
			budget--;
		}
		while (budget > 0 && round.namedIndex < round.named.length) {
			const [topic, data] = round.named[round.namedIndex++];
			if (round.listed.has(topic)) continue;
			round.listed.add(topic);
			deliverOffer(round, { topic, subscribers: round.countable ? 0 : null, data, refusals: 0 });
			budget--;
		}
		while (budget > 0 && round.carriedIndex < round.carried.length) {
			const entry = round.carried[round.carriedIndex++];
			if (round.listed.has(entry.topic)) continue;
			round.listed.add(entry.topic);
			deliverOffer(round, entry);
			budget--;
		}
		if (round.topicIter !== null || round.namedIndex < round.named.length || round.carriedIndex < round.carried.length) {
			later(() => step(round, gen), 0);
			return;
		}
		if (round.refused.length > 0 && !owes()) {
			const next = {
				target: round.target,
				topicIter: null,
				listed: new Set(),
				named: [],
				namedIndex: 0,
				carried: round.refused,
				carriedIndex: 0,
				attempt: round.attempt + 1,
				refused: [],
				countable: round.countable,
				started: true
			};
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
			carried = round.carried;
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
	let flushing = false;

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
		/**
		 * The bus started after connections had subscribed to `topics`. Of the
		 * buses on this worker that wait to say so, the first one tells a topic.
		 * @param {Iterable<string>} topics
		 * @param {Set<Set<string>>} shared - what each of those buses owes
		 */
		startedLate(topics, shared) {
			waiting = shared;
			for (const topic of topics) late.add(topic);
			shared.add(late);
			scheduleRound();
		},
		/** The subscriber lost its channels and is restoring them. */
		restoreStarted() {
			restoring = true;
			sweepOwed = true;
			// The sweep after the restore covers these as well. Sent now,
			// clients would reload while frames still get lost.
			forgetLate();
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
		 * Whether a relayed `__realtime.gap` envelope is a peer bus's own
		 * notice, or one of a peer's replay store. An event of that name with a sequence number is application
		 * data (adapter PROTOCOL.md section 4.1), whatever source it names.
		 * @param {{ s?: unknown, data?: any }} envelope
		 */
		isPeerNotice({ s, data }) {
			return s === false && (data?.source === source || data?.source === REPLAY_GAP)
				&& (data.reason === undefined || typeof data.reason === 'string');
		},
		/**
		 * A peer could not relay this topic. A system topic's consumer is a
		 * plugin, which cannot act on the notice, so it is not owed one.
		 * The first GAP_MAX_LOST_TOPICS distinct peer-named topics count per round.
		 * @param {unknown} topic
		 * @param {any} [data] of the peer's notice
		 */
		peerLost(topic, data) {
			if (!isApplicationTopic(topic)) return;
			if (reported.size < GAP_MAX_LOST_TOPICS) reported.set(/** @type {string} */ (topic), data?.source === REPLAY_GAP ? data : dropped);
			scheduleRound();
		},
		/**
		 * The other instances get this notice, but the platform refused it for the
		 * subscribers here, for example at an egress limit.
		 * @param {unknown} topic
		 * @param {any} data of the notice
		 */
		refused(topic, data) {
			const target = platform();
			if (!isApplicationTopic(topic) || (typeof target?.subscribers === 'function' && !(target.subscribers(topic) > 0))) return;
			if (reported.size < GAP_MAX_LOST_TOPICS) reported.set(/** @type {string} */ (topic), data);
			scheduleRound();
		},
		/**
		 * Relays for these topics did not reach Redis.
		 * @param {string | ReadonlyArray<string | { topic?: unknown }> | null | undefined} topics
		 * @param {number} [submitted] Generation that issued the Redis command.
		 */
		lostOutbound(topics, submitted = generation) {
			if (submitted !== generation || flushing) return;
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
		/**
		 * Best-effort, non-blocking flush of pending outbound gap notices right
		 * before deactivation, without arming any new retry timers.
		 * @param {(topics: string[], data: { source: string, reason: string }, jitterMs: number) => void} [send]
		 */
		flushOutbound(send) {
			if (lost.size === 0) return;
			if (relayTimer !== null) {
				clearTimer(relayTimer);
				relayTimer = null;
			}
			const topics = [...lost];
			lost.clear();
			relayWait = 0;
			flushing = true;
			try {
				if (send) {
					try { send(topics, dropped, GAP_MAX_JITTER_MS); } catch { /* best-effort on deactivation */ }
					return;
				}
				for (let i = 0; i < topics.length; i++) {
					try { relay(topics[i], dropped, GAP_MAX_JITTER_MS); } catch { /* no channel to send this topic on */ }
				}
			} finally {
				flushing = false;
			}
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
			forgetLate();
			carried = [];
			running = false;
			lastRoundAt = -Infinity;
			lost.clear();
			relayWait = 0;
		}
	};
}
