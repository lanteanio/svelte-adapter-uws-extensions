import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { applicationTopic, localGapTopics } from '../shared/gap-topics.js';
import { emitRegisteredFailure } from '../shared/diagnostic.js';
import { countedOn, startsOn } from '../shared/late-start.js';
import { GAP_EVENT, GAP_HOLD_MS, GAP_MIN_SPACING_MS, GAP_MAX_JITTER_MS } from '../shared/source-gap.js';
import { clearImmediateTimer, clearTimer, monotonicNow, setImmediateTimer, setTimer } from '../shared/runtime.js';

const SLICE = 128;
const MAX_ATTEMPTS = 5;
const MAX_CATALOG_BACKOFF_MS = 30000;
const MAX_OBSERVED = 8192;
const MAX_OWED = MAX_OBSERVED * 2;
const SOURCE = 'postgres-notify';
const RELAY = Object.freeze({ seq: false, jitterMs: 1000 });

function remember(set, topic, limit) {
	if (!set.delete(topic) && set.size === limit) set.delete(set.values().next().value);
	set.add(topic);
}

// Only bridges on the same worker platform can cover one another.
const workers = new WeakMap();
function joinWorker(target) {
	let worker = workers.get(target);
	if (!worker) {
		worker = { count: 0, pending: null };
		workers.set(target, worker);
	}
	worker.count++;
	return worker;
}

// Close the group before delivery starts. A later reconnect can have
// missed a change after the client started reloading.
function hold(worker, job, now) {
	if (!job.group) {
		if (!worker || worker.count < 2) return 0;
		if (!worker.pending || worker.pending.until <= now) {
			worker.pending = { until: now + GAP_HOLD_MS, sent: new Set() };
		}
		job.group = worker.pending;
	}
	if (job.group.until > now) return job.group.until - now;
	if (worker.pending === job.group) worker.pending = null;
	return 0;
}

function reloadWindow(target) {
	try {
		const count = target.connections;
		if (Number.isFinite(count)) return Math.min(GAP_MAX_JITTER_MS, Math.max(1000, count));
	} catch { /* A custom platform need only implement publish. */ }
	return 1000;
}

/** Enumerate this bridge's concrete topics only after delivery resumes. */
export function createNotifyGaps(catalog, advisory, platform, channel, capabilities) {
	if (catalog != null && typeof catalog !== 'function' && !Array.isArray(catalog)) {
		throw new TypeError('notify bridge: gapTopics must be an array of application topics or a function returning one');
	}
	if (Array.isArray(catalog)) {
		if (!catalog.every(applicationTopic)) throw new TypeError('notify bridge: gapTopics must contain valid application topics');
		catalog = catalog.slice();
	}
	const trackHistory = !advisory && !Array.isArray(catalog);
	// Local source notices follow the same receive path as NOTIFY. It
	// authorizes recipients without charging a new application publish.
	const method = advisory ? 'publish' : capabilities.receive;
	const observed = new Set();
	const owed = new Set();
	let worker = null;
	let lastRoundAt = -Infinity;
	let round = null;
	let cancelTimer = null;
	// Whether connections could count on this bridge when it was activated, and
	// whether it is listed as running since (see late-start.js).
	let starts = null;
	let ranOn = null;
	let counted = false;
	let up = false;

	function detach() {
		if (worker && --worker.count === 0) worker.pending = null;
		worker = null;
	}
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
			if (attempt === 1 && (!applicationTopic(topic) || job.sent.has(topic) || refused.has(topic))) continue;
			if (!advisory && !job.started) {
				job.started = true;
				lastRoundAt = monotonicNow();
			}
			job.sent.add(topic);
			if (job.group?.sent.has(topic)) continue;
			try {
				if (attempt > 1 && !advisory && capabilities.subscribers && (target.subscribers(topic) | 0) <= 0) continue;
				if (target[method](topic, GAP_EVENT, job.data, job.options) === false) {
					if (advisory || !capabilities.subscribers || (target.subscribers(topic) | 0) > 0) {
						job.sent.delete(topic);
						refused.add(topic);
					}
				} else job.group?.sent.add(topic);
			} catch { /* a throwing publisher may already have delivered */ }
		}
		if (job !== round) return;
		if (end < length) schedule(job, () => offer(job, topics, end, attempt, refused, length), 0);
		else if (refused.size && attempt < MAX_ATTEMPTS) {
			schedule(job, () => offer(job, [...refused], 0, attempt + 1, new Set()), backoff(attempt));
		} else {
			round = null;
			owed.clear();
		}
	}

	// Take a fresh list when the round is due. Connections can change
	// during the wait, and a provider can mutate its input before failing.
	function start(job, attempt) {
		const target = platform();
		if (!target || job !== round) return;
		if (advisory) return load(job, attempt);
		if (!job.started && attempt === 1) {
			const now = monotonicNow();
			const spacing = lastRoundAt + GAP_MIN_SPACING_MS - now;
			const wait = spacing > 0 ? spacing : hold(worker, job, now);
			if (wait > 0) return schedule(job, () => start(job, attempt), Math.ceil(wait));
		}
		job.scanning = true;
		job.options = Object.freeze({ seq: false, relay: false, jitterMs: reloadWindow(target) });
		if (Array.isArray(catalog) && !job.late) return load(job, attempt);

		const topics = [...owed];
		// Whoever subscribed after LISTEN first succeeded missed nothing.
		if (job.late) return load(job, attempt, topics);
		const local = localGapTopics(target, SOURCE, capabilities, SLICE);
		function scan() {
			try {
				for (let i = 0; i < SLICE; i++) {
					const next = local.next();
					if (job !== round) return;
					if (next.done) return load(job, attempt, topics);
					if (next.value === null) break;
					if (!owed.has(next.value[0])) topics.push(next.value[0]);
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
			let topics = local ?? catalog;
			if (typeof catalog === 'function') topics = advisory ? await catalog() : await catalog(local);
			if (job !== round) return;
			if (!Array.isArray(topics)) throw new TypeError('notify bridge: gapTopics provider must return an array');
			// A provider can name topics of its own, as after a lost connection.
			// Nobody missed anything on those after a late start.
			if (job.late) topics = topics.filter((topic) => owed.has(topic));
			job.scanning = false;
			offer(job, topics, 0, 1, new Set());
		} catch {
			if (job !== round) return;
			if (attempt === MAX_ATTEMPTS) {
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.POSTGRES_NOTIFY_GAP_TOPICS, {
					attributes: { channel, reason: job.data.reason, attempts: attempt }
				});
			}
			job.scanning = false;
			const delay = Math.min(backoff(attempt), MAX_CATALOG_BACKOFF_MS);
			schedule(job, () => start(job, attempt + 1), delay);
		}
	}

	function listed(running) {
		if (starts === null || up === running) return;
		up = running;
		if (running) ranOn = starts;
		starts.up += running ? 1 : -1;
	}
	function recovered(reason, late = false) {
		begin({ data: Object.freeze({ source: SOURCE, reason }), sent: new Set(), options: RELAY, late });
	}

	function begin(job) {
		cancel();
		round = job;
		schedule(job, () => start(job, 1), 0);
	}

	return {
		observe(topic) {
			if (!trackHistory || !applicationTopic(topic)) return;
			// Reinsert to refresh recency. A parser can name arbitrarily many topics.
			remember(observed, topic, MAX_OBSERVED);
		},
		recovered(reason) {
			listed(true);
			if (Array.isArray(catalog) && !catalog.length) return;
			// Pin each recovery's history before live traffic can evict it.
			// A further loss interrupts delivery but still owes these topics.
			for (const topic of observed) remember(owed, topic, MAX_OWED);
			recovered(reason);
		},
		/** The bridge begins its activation on `target`. */
		activating(target) {
			listed(false);
			starts = startsOn(target, SOURCE);
			counted = countedOn(target, starts, ranOn);
		},
		/**
		 * The first LISTEN succeeded. Connections that subscribed before it
		 * may have missed notifications on the topics they hold right now.
		 */
		started() {
			listed(true);
			if (!counted) return;
			const fixed = Array.isArray(catalog) ? new Set(catalog) : null;
			if (fixed?.size === 0) return;
			let swept = false;
			try {
				for (const entry of localGapTopics(platform(), SOURCE, capabilities, SLICE)) {
					if (entry === null || fixed && !fixed.has(entry[0])) continue;
					// Too many to keep: read the connections when the round is due.
					if (owed.size === MAX_OWED) { swept = true; break; }
					owed.add(entry[0]);
				}
			} catch { /* a custom platform that cannot list connections */ }
			if (owed.size) recovered('reconnect', !swept);
		},
		retarget(target) {
			detach();
			if (trackHistory && capabilities.sendTo) worker = joinWorker(target);
			// A waiting round already reads the current platform when due.
			// Invalidate an old scan or provider and finish on the new target.
			if (advisory) cancel();
			else if (round) {
				round.group = null;
				if (round.scanning) begin({ ...round, scanning: false });
			}
		},
		cancel,
		stop() { cancel(); detach(); listed(false); },
		clear() { cancel(); detach(); listed(false); observed.clear(); owed.clear(); lastRoundAt = -Infinity; }
	};
}
