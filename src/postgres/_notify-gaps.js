import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { applicationTopic, localGapTopics } from '../shared/gap-topics.js';
import { emitRegisteredFailure } from '../shared/diagnostic.js';
import { GAP_EVENT, GAP_MIN_SPACING_MS, GAP_MAX_JITTER_MS } from '../shared/source-gap.js';
import { clearImmediateTimer, clearTimer, monotonicNow, setImmediateTimer, setTimer } from '../shared/runtime.js';

const SLICE = 128;
const MAX_ATTEMPTS = 5;
const MAX_CATALOG_BACKOFF_MS = 30000;
const MAX_OBSERVED = 8192;
const SOURCE = 'postgres-notify';
const RELAY = Object.freeze({ seq: false, jitterMs: 1000 });

/** Enumerate this bridge's concrete topics only after delivery resumes. */
export function createNotifyGaps(catalog, advisory, platform, channel, capabilities) {
	if (catalog != null && typeof catalog !== 'function' && !Array.isArray(catalog)) {
		throw new TypeError('notify bridge: gapTopics must be an array of application topics or a function returning one');
	}
	if (Array.isArray(catalog)) {
		if (!catalog.every(applicationTopic)) throw new TypeError('notify bridge: gapTopics must contain valid application topics');
		catalog = catalog.slice();
	}
	const observed = new Set();
	let lastRoundAt = -Infinity;
	let round = null;
	let cancelTimer = null;
	function cancel() {
		round = null;
		cancelTimer?.();
		cancelTimer = null;
	}
	function schedule(job, fn, delay) {
		if (job !== round) return;
		const run = () => {
			cancelTimer = null;
			if (job === round) fn();
		};
		// Yield to I/O between slices without waiting for a full timer tick.
		if (!advisory && delay === 0) {
			const turn = setImmediateTimer(run);
			cancelTimer = () => clearImmediateTimer(turn);
		} else {
			const timer = setTimer(run, delay);
			timer.unref?.();
			cancelTimer = () => clearTimer(timer);
		}
	}
	function backoff(attempt) { return 100 * 2 ** (attempt - 1); }

	function offer(job, topics, start, attempt, refused, length = topics.length) {
		const target = platform();
		if (job !== round || !target) return;
		const end = Math.min(start + SLICE, length);
		for (let i = start; i < end && job === round; i++) {
			const topic = topics[i];
			if (attempt === 1) {
				if (!applicationTopic(topic) || job.seen.has(topic)) continue;
				if (!advisory && !job.seen.size) lastRoundAt = monotonicNow();
				job.seen.add(topic);
			}
			try {
				if (target.publish(topic, GAP_EVENT, job.data, job.options) === false) refused.push(topic);
			} catch { /* a throwing publisher may already have delivered */ }
		}
		if (job !== round) return;
		if (end < length) schedule(job, () => offer(job, topics, end, attempt, refused, length), 0);
		else if (refused.length && attempt < MAX_ATTEMPTS) {
			schedule(job, () => offer(job, refused, 0, attempt + 1, []), backoff(attempt));
		} else round = null;
	}

	// Take a fresh list when the round is due. Connections can change
	// during the wait, and a provider can mutate its input before failing.
	function start(job, attempt) {
		const target = platform();
		if (!target || job !== round) return;
		if (advisory) return load(job, attempt);
		const remaining = lastRoundAt + GAP_MIN_SPACING_MS - monotonicNow();
		if (remaining > 0) return schedule(job, () => start(job, attempt), Math.ceil(remaining));
		const jitterMs = Math.min(GAP_MAX_JITTER_MS, Math.max(1000, target.connections || 0));
		job.options = Object.freeze({ seq: false, relay: false, jitterMs });
		if (Array.isArray(catalog)) return load(job, attempt);

		const topics = [...observed];
		const local = localGapTopics(target, SOURCE, capabilities, SLICE);
		function scan() {
			try {
				for (let i = 0; i < SLICE; i++) {
					const next = local.next();
					if (job !== round) return;
					if (next.done) return load(job, attempt, topics);
					if (next.value === null) break;
					topics.push(next.value[0]);
				}
			} catch {
				// Keep known topics if a custom platform cannot list connections.
				return load(job, attempt, topics);
			}
			schedule(job, scan, 0);
		}
		scan();
	}

	async function load(job, attempt, local) {
		if (job !== round || !platform()) return;
		try {
			let topics = catalog ?? local;
			if (typeof catalog === 'function') topics = advisory ? await catalog() : await catalog(local);
			if (job !== round) return;
			if (!Array.isArray(topics)) throw new TypeError('notify bridge: gapTopics provider must return an array');
			offer(job, topics, 0, 1, []);
		} catch {
			if (job !== round) return;
			if (attempt === MAX_ATTEMPTS) {
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.POSTGRES_NOTIFY_GAP_TOPICS, {
					attributes: { channel, reason: job.data.reason, attempts: attempt }
				});
			}
			const delay = Math.min(backoff(attempt), MAX_CATALOG_BACKOFF_MS);
			schedule(job, () => start(job, attempt + 1), delay);
		}
	}

	return {
		observe(topic) {
			if (catalog || !applicationTopic(topic)) return;
			if (observed.has(topic)) {
				observed.delete(topic);
				observed.add(topic);
				return;
			}
			// A parse callback can produce unbounded topic cardinality. A configured
			// catalog covers cold leaders, remote-only views and larger populations.
			if (observed.size === MAX_OBSERVED) observed.delete(observed.values().next().value);
			observed.add(topic);
		},
		recovered(reason) {
			cancel();
			if (Array.isArray(catalog) && !catalog.length) return;
			const job = { data: Object.freeze({ source: SOURCE, reason }), seen: new Set(), options: RELAY };
			round = job;
			schedule(job, () => start(job, 1), 0);
		},
		cancel,
		clear() { cancel(); observed.clear(); lastRoundAt = -Infinity; }
	};
}
