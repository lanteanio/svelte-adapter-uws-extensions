import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { isValidBusTopic } from '../shared/bus-validate.js';
import { emitRegisteredFailure } from '../shared/diagnostic.js';
import { GAP_EVENT } from '../shared/source-gap.js';
import { clearTimer, setTimer } from '../shared/runtime.js';

const SLICE = 128;
const MAX_ATTEMPTS = 5;
const MAX_CATALOG_BACKOFF_MS = 30000;
const MAX_OBSERVED = 8192;
const LOCAL = Object.freeze({ seq: false, relay: false, jitterMs: 1000 });
const RELAY = Object.freeze({ seq: false, jitterMs: 1000 });
const applicationTopic = topic => isValidBusTopic(topic) && !topic.startsWith('__');

/** Enumerate this bridge's concrete topics only after delivery resumes. */
export function createNotifyGaps(catalog, advisory, platform, channel) {
	if (catalog != null && typeof catalog !== 'function' && !Array.isArray(catalog)) {
		throw new TypeError('notify bridge: gapTopics must be an array of application topics or a function returning one');
	}
	if (Array.isArray(catalog)) {
		if (!catalog.every(applicationTopic)) throw new TypeError('notify bridge: gapTopics must contain valid application topics');
		catalog = catalog.slice();
	}
	const observed = new Set();
	let round = null;
	let timer = null;
	function cancel() {
		round = null;
		if (timer !== null) clearTimer(timer);
		timer = null;
	}
	function schedule(job, fn, delay) {
		if (job !== round) return;
		timer = setTimer(() => {
			timer = null;
			if (job === round) fn();
		}, delay);
		timer.unref?.();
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
				job.seen.add(topic);
			}
			try {
				if (target.publish(topic, GAP_EVENT, job.data, advisory ? RELAY : LOCAL) === false) refused.push(topic);
			} catch { /* a throwing publisher may already have delivered */ }
		}
		if (job !== round) return;
		if (end < length) schedule(job, () => offer(job, topics, end, attempt, refused, length), 0);
		else if (refused.length && attempt < MAX_ATTEMPTS) {
			schedule(job, () => offer(job, refused, 0, attempt + 1, []), backoff(attempt));
		} else round = null;
	}

	async function load(job, attempt) {
		if (!platform()) return;
		try {
			const topics = typeof catalog === 'function' ? await catalog() : catalog ?? job.observed;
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
			schedule(job, () => load(job, attempt + 1), delay);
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
			if (!catalog && !observed.size) return;
			const job = { data: Object.freeze({ source: 'postgres-notify', reason }), seen: new Set(), observed: catalog ? null : [...observed] };
			round = job;
			schedule(job, () => load(job, 1), 0);
		},
		cancel,
		clear() { cancel(); observed.clear(); }
	};
}
