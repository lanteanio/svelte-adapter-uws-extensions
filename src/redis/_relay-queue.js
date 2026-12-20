import { collectApplicationTopics } from './_gap-notices.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { emitRegisteredFailure } from '../shared/diagnostic.js';
import { clearImmediateTimer, clearTimer, monotonicNow, setImmediateTimer, setTimer } from '../shared/runtime.js';

const MAX_ENTRIES = 8192;
const MAX_BYTES = 8 * 1024 * 1024;
const CHUNK_ENTRIES = 256;
const CHUNK_BYTES = 1024 * 1024;
export const DEACTIVATE_DRAIN_DEADLINE_MS = 2000;
export const DEACTIVATE_GAP_DEADLINE_MS = 500;
export const DEADLINE_EXCEEDED = Symbol('relay-deactivate-deadline');

/**
 * Race `promise` against a bounded deactivation deadline. Always clears the
 * timer when settled and absorbs late rejections if the deadline wins.
 * @template T
 * @param {Promise<T> | T} promise
 * @param {number} ms
 * @returns {Promise<T | typeof DEADLINE_EXCEEDED>}
 */
export function raceDeadline(promise, ms) {
	const guarded = Promise.resolve(promise);
	guarded.catch(() => {});
	if (ms <= 0) return Promise.resolve(DEADLINE_EXCEEDED);
	let timer = null;
	const timeout = new Promise((resolve) => {
		timer = setTimer(() => resolve(DEADLINE_EXCEEDED), ms);
		timer?.unref?.();
	});
	return Promise.race([guarded, timeout]).finally(() => {
		if (timer !== null) clearTimer(timer);
	});
}

/**
 * Make every `deactivate()` call also wait for the ones before it. The second
 * call finds nothing left to drain, but its caller may close Redis next.
 * @param {() => Promise<void>} stop
 * @returns {() => Promise<void>}
 */
export function joinDeactivations(stop) {
	let running = null;
	return () => {
		const own = stop();
		const earlier = running;
		const all = earlier ? own.finally(() => earlier.catch(() => {})) : own;
		running = all;
		const settled = () => { if (running === all) running = null; };
		all.then(settled, settled);
		return all;
	};
}

// Minimum time between two overload reports from one queue. An episode ends
// when the queue empties, and a bursty publisher can start a new one every few
// milliseconds, so re-arming on the empty queue alone still logs a warning per
// burst. A minute keeps a recurring overload visible in the logs while it
// lasts and bounds it to one line per minute per bus; the episodes folded in
// between are carried as `suppressedEpisodes` on the next report, and every
// refused relay is still counted in the queue_full drop metric.
const OVERLOAD_REPORT_INTERVAL_MS = 60_000;
const registries = new WeakMap();
const collectedQueues = new FinalizationRegistry(({ refs, ref }) => refs.delete(ref));

// FIFO admission includes the submitted chunk until its real promise settles.
// One submission at a time preserves every channel's order through slot routing.
export function createRelayQueue({ submit, dropped, overflow, metrics, prefix, maxEnvelopeBytes = 0, maxPendingMs = 0, expired }) {
	// An idle queue admits one call up to the larger of its byte budget and
	// one envelope at the configured cap, so the retained ceiling stays
	// max(MAX_BYTES, maxEnvelopeBytes) on both admission paths.
	const idleBytes = Math.max(MAX_BYTES, maxEnvelopeBytes);
	const timeEntries = !!metrics || maxPendingMs !== 0;
	let entries = [];
	let head = 0, normalizationHead = 0, retainedBytes = 0, retained = 0;
	let timer = null, expiryTimer = null, flight = null, warned = false;
	let reportedAt = null, suppressedEpisodes = 0, lastExpiryReportAt = null;
	const state = {
		snapshot() {
			normalizeBytes();
			return { queued: entries.length - head, queuedBytes: retainedBytes - (flight?.bytes ?? 0), retained, retainedBytes,
				oldest: flight?.oldest ?? entries[head]?.enqueued ?? null };
		}
	};
	if (metrics) registerQueue(metrics, prefix, state);
	// Three bytes per UTF-16 code unit safely bounds UTF-8 without scanning
	// every small publish. Resolve exact lengths before any byte refusal and
	// at scrape time, including payloads still owned by the submitted chunk.
	function normalizeBytes() {
		for (let i = Math.max(head, normalizationHead); i < entries.length; i++) {
			const entry = entries[i];
			if (entry.exact) continue;
			const bytes = Buffer.byteLength(entry.msg);
			const difference = entry.bytes - bytes;
			entry.bytes = bytes; entry.exact = true;
			retainedBytes -= difference;
		}
		normalizationHead = entries.length;
		if (flight && !flight.normalized) for (const entry of flight.batch) {
			if (entry.exact) continue;
			const bytes = Buffer.byteLength(entry.msg);
			const difference = entry.bytes - bytes;
			entry.bytes = bytes; entry.exact = true;
			flight.bytes -= difference; retainedBytes -= difference;
		}
		if (flight) flight.normalized = true;
	}
	function schedule() {
		if (timer !== null) return;
		if (head === entries.length) return;
		if (flight) { scheduleExpiry(); return; }
		// uWS can run microtasks between socket handlers. Flush after poll
		// to coalesce their publishes into one pipeline. The immediate stays
		// referenced: an idle loop could otherwise sleep on after a timer publish.
		timer = setImmediateTimer(drain);
	}
	function stopExpiry() {
		if (expiryTimer !== null) clearTimer(expiryTimer);
		expiryTimer = null;
	}
	function scheduleExpiry() {
		if (maxPendingMs === 0 || expiryTimer !== null || head === entries.length) return;
		const ms = Math.max(0, entries[head].enqueued + maxPendingMs - monotonicNow());
		expiryTimer = setTimer(() => {
			expiryTimer = null;
			expirePending();
			schedule();
		}, ms);
		expiryTimer?.unref?.();
	}
	function compactPending() {
		if (head === entries.length) { entries.length = 0; head = 0; normalizationHead = 0; }
		else if (head >= MAX_ENTRIES / 2) { entries.splice(0, head); normalizationHead = Math.max(0, normalizationHead - head); head = 0; }
	}
	function expirePending() {
		if (maxPendingMs === 0 || head === entries.length) return;
		const cutoff = monotonicNow() - maxPendingMs;
		if (entries[head].enqueued > cutoff) return;
		const removed = [];
		let messages = 0;
		while (head < entries.length && entries[head].enqueued <= cutoff) {
			const entry = entries[head];
			entries[head++] = undefined;
			removed.push(entry);
			messages += entry.count;
			retained--;
			retainedBytes -= entry.bytes;
		}
		compactPending();
		if (retained === 0) warned = false;
		dropped('expired', removed.length, messages);
		expired?.(removed);
		reportExpiry(cutoff, removed.length, messages);
	}
	function reportExpiry(cutoff, envelopes, messages) {
		if (!metrics && messages && (lastExpiryReportAt === null || cutoff - lastExpiryReportAt >= OVERLOAD_REPORT_INTERVAL_MS)) {
			lastExpiryReportAt = cutoff;
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.RELAY_EXPIRED, {
				attributes: { bus: prefix, envelopes, messages, maxPendingMs }
			});
		}
	}
	function settled(active, failedTopics) {
		if (Array.isArray(failedTopics) && failedTopics.length > 0) active.failedTopics = failedTopics;
		if (flight !== active) return;
		retained -= active.batch.length;
		retainedBytes -= active.bytes;
		flight = null;
		stopExpiry();
		// One burst report per overload episode: only an empty queue re-arms it.
		if (retained === 0) warned = false;
		schedule();
	}
	function drain() {
		timer = null;
		expirePending();
		if (flight || head === entries.length) return;
		let batch, bytes;
		const oldest = entries[head].enqueued;
		// The usual coalesced tick already fits one chunk. Transfer its array
		// directly instead of copying every entry before submission.
		if (head === 0 && entries.length <= CHUNK_ENTRIES && (retainedBytes <= CHUNK_BYTES || entries.length === 1)) {
			batch = entries; bytes = retainedBytes;
			entries = []; normalizationHead = 0;
		} else {
			batch = []; bytes = 0;
			while (head < entries.length && batch.length < CHUNK_ENTRIES) {
				const entry = entries[head];
				if (batch.length && bytes + entry.bytes > CHUNK_BYTES) break;
				batch.push(entry);
				bytes += entry.bytes;
				entries[head++] = undefined;
			}
			compactPending();
		}
		const active = { oldest, batch, bytes, deadline: Infinity, normalized: false, done: null, failedTopics: null };
		flight = active;
		scheduleExpiry();
		try {
			active.done = Promise.resolve(submit(batch, active)).then(
				(outcome) => settled(active, outcome),
				() => settled(active, null)
			);
		} catch {
			settled(active, null);
		}
	}
	// The first refusal of an episode reports it, unless the previous report
	// is younger than the interval; then the episode is only counted.
	function report() {
		warned = true;
		const at = monotonicNow();
		if (reportedAt !== null && at - reportedAt < OVERLOAD_REPORT_INTERVAL_MS) { suppressedEpisodes++; return; }
		reportedAt = at;
		normalizeBytes();
		overflow({ entries: retained, bytes: retainedBytes, maxEntries: MAX_ENTRIES, maxBytes: MAX_BYTES, suppressedEpisodes });
		suppressedEpisodes = 0;
	}
	function enqueue(msg, count, channel, topics, bytes, exact, enqueued = timeEntries ? monotonicNow() : 0) {
		const entry = { msg, count, channel, topics, bytes, exact, enqueued };
		entries.push(entry);
		retained++; retainedBytes += bytes;
		return entry;
	}
	return {
		state,
		reportExpiry,
		drainNow() {
			if (flight || timer === null) return;
			clearImmediateTimer(timer);
			drain();
		},
		push(msg, count, channel, topics) {
			let bytes = msg.length * 3, exact = false;
			if (retained < MAX_ENTRIES && bytes > MAX_BYTES - retainedBytes) {
				normalizeBytes(); bytes = Buffer.byteLength(msg); exact = true;
			}
			// A configured envelope above the normal byte budget occupies the
			// queue alone. Its capacity stays charged until submission settles.
			if (retained === MAX_ENTRIES || (bytes > MAX_BYTES - retainedBytes && retained > 0)) {
				dropped('queue_full', 1, count);
				if (!warned) report();
				return false;
			}
			enqueue(msg, count, channel, topics, bytes, exact);
			if (timer === null) schedule();
			return true;
		},
		// Admit every envelope of one call or none of them, before the caller
		// delivers anything locally. `list` holds [msg, count, channel, topics]
		// groups of four. Returns null without charging anything when the call
		// does not fit, otherwise the call's first queued entry, which
		// withdraw() takes back with the rest of the call if local delivery
		// throws.
		admit(list) {
			const n = list.length / 4;
			if (retained + n > MAX_ENTRIES) return null;
			const room = retained === 0 ? idleBytes : MAX_BYTES - retainedBytes;
			let bytes = 0, exact = false;
			for (let i = 0; i < list.length; i += 4) bytes += list[i].length * 3;
			if (bytes > room) {
				normalizeBytes(); exact = true; bytes = 0;
				for (let i = 0; i < list.length; i += 4) bytes += Buffer.byteLength(list[i]);
				if (bytes > (retained === 0 ? idleBytes : MAX_BYTES - retainedBytes)) return null;
			}
			let first = null;
			// The envelopes of one call are admitted at the same time.
			const enqueued = timeEntries ? monotonicNow() : 0;
			for (let i = 0; i < list.length; i += 4) {
				const msg = list[i];
				const entry = enqueue(msg, list[i + 1], list[i + 2], list[i + 3], exact ? Buffer.byteLength(msg) : msg.length * 3, exact, enqueued);
				if (first === null) first = entry;
			}
			schedule();
			return first;
		},
		// admit() for a call with one envelope, without building a list.
		admitOne(msg, count, channel, topics) {
			if (retained === MAX_ENTRIES) return null;
			let bytes = msg.length * 3, exact = false;
			if (retained > 0 && bytes > MAX_BYTES - retainedBytes) {
				normalizeBytes(); bytes = Buffer.byteLength(msg); exact = true;
				if (bytes > MAX_BYTES - retainedBytes) return null;
			}
			const entry = enqueue(msg, count, channel, topics, bytes, exact);
			schedule();
			return entry;
		},
		// Take back the `n` entries one admission queued from `first` on. They
		// are still queued and contiguous: drains run on a timer, entries are
		// only appended, and a nested call's entries, admitted later, follow
		// them. If a nested deactivate() stole them, mark the run for its drain.
		withdraw(first, n) {
			if (first === null) return;
			const index = entries[entries.length - n] === first ? entries.length - n : entries.indexOf(first, head);
			if (index === -1) { first.withdrawn = n; return; }
			for (let i = index; i < index + n; i++) { retained--; retainedBytes -= entries[i].bytes; }
			entries.splice(index, n);
			if (normalizationHead > index) normalizationHead = Math.max(index, normalizationHead - n);
			if (head === entries.length) {
				entries.length = 0; head = 0; normalizationHead = 0;
				if (timer !== null) { clearImmediateTimer(timer); timer = null; }
				stopExpiry();
			}
			if (retained === 0) warned = false;
		},
		/**
		 * Synchronously extract all queued (not yet in-flight) entries and detach
		 * any in-flight chunk without recording deactivation drops yet, so
		 * `deactivate()` can flip bus state cleanly before draining the snapshot
		 * and a back-to-back `activate()` is never blocked by a prior flight.
		 */
		steal() {
			if (timer !== null) { clearImmediateTimer(timer); timer = null; }
			stopExpiry();
			const stolen = head === entries.length ? [] : (head === 0 ? entries : entries.slice(head));
			flight = null;
			retained = 0;
			retainedBytes = 0;
			entries = []; head = 0; normalizationHead = 0;
			warned = false;
			return stolen;
		},
		// The snapshot belongs to the old activation. Report losses directly
		// to its final gap flush, never to the live queue's hooks.
		async drainSnapshot(stolen, inFlight, lostTopics, relayMetrics, send) {
			const deadline = monotonicNow() + DEACTIVATE_DRAIN_DEADLINE_MS;
			// A sharded submission can still be waiting for a shared Redis slot.
			if (inFlight) inFlight.deadline = deadline;
			// A synchronous publishBatched can deactivate its own bus. Wait for
			// its return (or withdrawal) before sending any reserved envelopes.
			await Promise.resolve();
			if (inFlight) {
				if (!send || await raceDeadline(inFlight.done, deadline - monotonicNow()) === DEADLINE_EXCEEDED) {
					inFlight.deadline = -Infinity;
					send = null;
					for (const entry of inFlight.batch) collectApplicationTopics(entry.topics, lostTopics);
				} else if (inFlight.failedTopics) collectApplicationTopics(inFlight.failedTopics, lostTopics);
			}
			let length = 0;
			for (let i = 0; i < stolen.length;) {
				if (stolen[i].withdrawn) i += stolen[i].withdrawn;
				else stolen[length++] = stolen[i++];
			}
			stolen.length = length;
			let i = 0;
			while (i < length) {
				const now = monotonicNow();
				const cutoff = now - maxPendingMs;
				if (maxPendingMs && stolen[i].enqueued <= cutoff) {
					const start = i;
					let messages = 0;
					while (i < length && stolen[i].enqueued <= cutoff) {
						collectApplicationTopics(stolen[i].topics, lostTopics);
						messages += stolen[i++].count;
					}
					relayMetrics?.dropped('expired', i - start, messages);
					reportExpiry(cutoff, i - start, messages);
					continue;
				}
				if (!send || now >= deadline) break;
				let end = i, bytes = 0;
				while (end < length && end - i < CHUNK_ENTRIES) {
					if (end > i && bytes + stolen[end].bytes > CHUNK_BYTES) break;
					bytes += stolen[end++].bytes;
				}
				const result = await send(stolen.slice(i, end), deadline, lostTopics);
				if (result == null) break; // No available publisher.
				i = end; // The transport counted any failures in this chunk.
				if (result !== true) send = null;
			}
			if (i < length) {
				let messages = 0;
				for (let j = i; j < length; j++) {
					collectApplicationTopics(stolen[j].topics, lostTopics);
					messages += stolen[j].count;
				}
				relayMetrics?.dropped('deactivated', length - i, messages);
			}
		},
		/** Snapshot of the currently in-flight chunk (`{ done, batch, failedTopics }`), or null. */
		inFlight() {
			return flight;
		},
		clear() {
			if (timer !== null) { clearImmediateTimer(timer); timer = null; }
			stopExpiry();
			let messages = 0;
			for (let i = head; i < entries.length; i++) messages += entries[i].count;
			const count = entries.length - head;
			if (count) dropped('deactivated', count, messages);
			retained -= count; retainedBytes = flight?.bytes ?? 0;
			entries.length = 0; head = 0; normalizationHead = 0;
			if (retained === 0) warned = false;
		}
	};
}

function registerQueue(metrics, prefix, state) {
	let registry = registries.get(metrics);
	if (!registry) { registry = new Map(); registries.set(metrics, registry); }
	let refs = registry.get(prefix);
	if (!refs) {
		refs = new Set(); registry.set(prefix, refs);
		installCollector(metrics, prefix, refs);
	}
	const ref = new WeakRef(state);
	refs.add(ref);
	collectedQueues.register(state, { refs, ref });
}

// A separate context keeps the registry from retaining any bus or payload.
function installCollector(metrics, prefix, refs) {
	const depth = metrics.gauge(prefix + '_relay_queue_envelopes', 'Retained Redis relay envelopes', ['state']);
	const bytes = metrics.gauge(prefix + '_relay_queue_bytes', 'Retained Redis relay encoded UTF-8 bytes', ['state']);
	const age = metrics.gauge(prefix + '_relay_oldest_age_seconds', 'Age of the oldest retained Redis relay envelope');
	function snapshot() {
		let queued = 0, queuedBytes = 0, retained = 0, retainedBytes = 0, oldest = null;
		for (const ref of refs) {
			const state = ref.deref();
			if (!state) { refs.delete(ref); continue; }
			const value = state.snapshot();
			queued += value.queued; queuedBytes += value.queuedBytes;
			retained += value.retained; retainedBytes += value.retainedBytes;
			if (value.oldest !== null && (oldest === null || value.oldest < oldest)) oldest = value.oldest;
		}
		depth.set({ state: 'queued' }, queued); depth.set({ state: 'in_flight' }, retained - queued);
		bytes.set({ state: 'queued' }, queuedBytes); bytes.set({ state: 'in_flight' }, retainedBytes - queuedBytes);
		age.set(oldest === null ? 0 : Math.max(0, monotonicNow() - oldest) / 1000);
	}
	depth.collect?.(snapshot); bytes.collect?.(snapshot); age.collect?.(snapshot);
}
