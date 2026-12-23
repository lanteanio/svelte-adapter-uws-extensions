import { ROSTER_LIFETIME } from './renewals.js';
import { ERASE_FIELD, parseSnapshot } from './erase.js';
import { monotonicNow, setTimer, clearTimer } from '../../shared/runtime.js';
import { MAX_CURSOR_UNUSED_ROOMS } from '../../shared/caps.js';
import { EVENTS } from './events.js';

/** Merge persisted cursors with live relay changes and this worker's movers. */
export function createRoster({ topics, instanceId, cursorTtl, snapshotIntervalMs, inUse = () => false, relayed = () => true, revalidate, removeMissing, inputDropped = () => {} }) {
	const live = new Map();
	// Rooms nobody on this worker uses any more, by the time they were left.
	// Following them for one roster lifetime lets a user who reloads the page
	// find the members who sit still: Redis keeps their rows only for the TTL.
	const unused = new Map();
	const provisional = new Map();
	const confirmationMs = Math.max(1, snapshotIntervalMs * 2 || 100);
	let confirmationTimer = null;
	let confirming = false;
	let disposed = false;
	let version = 0;
	let connectionEpoch = 0;
	// When the relay was last lost. Later moves reached this worker without a gap.
	let lostAt = -Infinity;

	function confirmLater(minDelay = 1) {
		if (disposed || confirming || confirmationTimer !== null || provisional.size === 0) return;
		let deadline = Infinity;
		for (const entries of provisional.values()) for (const entry of entries.values()) deadline = Math.min(deadline, entry.deadline);
		confirmationTimer = setTimer(async () => {
			confirmationTimer = null;
			confirming = true;
			let succeeded = false;
			try { succeeded = await revalidate([...provisional.keys()]); }
			catch { inputDropped('delivery_failed', 'catch_up'); }
			finally { confirming = false; confirmLater(succeeded ? 1 : 1000); }
		}, Math.max(minDelay, deadline - monotonicNow()));
		confirmationTimer?.unref?.();
	}

	// Relay overlay entries are stamped and aged on the monotonic clock: only
	// this instance reads them. Persisted entries carry the writer's exact
	// wall-clock stamp and are judged on this instance's exact wall clock.
	// The cached now() steps about once a second, which at a one-second TTL
	// would drop a cursor that moved a few ms earlier.
	const ttlMs = cursorTtl * 1000;
	let timer = null;
	function fresh(entry, current) {
		if (entry.removed && entry.activation) return entry.ts >= current - Math.max(ttlMs, ROSTER_LIFETIME);
		return entry.renew ? entry.confirmedAt >= current - ROSTER_LIFETIME : entry.ts >= current - ttlMs;
	}
	function prune() {
		timer = null;
		const current = monotonicNow();
		for (const [topic, entries] of live) {
			for (const [key, entry] of entries) if (!fresh(entry, current)) entries.delete(key);
			if (entries.size === 0) live.delete(topic);
		}
		for (const [topic, since] of unused) {
			if (since > current - ROSTER_LIFETIME) break;
			forget(topic);
		}
		if (live.size || unused.size) arm();
	}
	/** End the grace of an unused room. Its roster stays if somebody came back. */
	function forget(topic) {
		unused.delete(topic);
		if (!inUse(topic)) drop(topic);
	}
	function drop(topic) {
		if (live.delete(topic)) provisional.delete(topic);
	}
	function release(topic) {
		unused.delete(topic);
		// Without the relay a departure would go unnoticed.
		if (!relayed()) { drop(topic); return; }
		unused.set(topic, monotonicNow());
		if (unused.size > MAX_CURSOR_UNUSED_ROOMS) forget(unused.keys().next().value);
		arm();
	}
	function arm() {
		if (disposed || timer !== null) return;
		timer = setTimer(prune, Math.min(ttlMs, ROSTER_LIFETIME));
		timer?.unref?.();
	}
	function recordOne(item, event, entries, ts, activation) {
		if (!item || typeof item.key !== 'string') return false;
		let entry = entries.get(item.key);
		if (!entry) entries.set(item.key, entry = {});
		if (event === EVENTS.REMOVE) {
			entry.withdrawn = true;
			entry.removed = true;
			if (Number.isSafeInteger(activation) && activation > 0) entry.activation = activation;
			delete entry.user;
			delete entry.data;
		} else if (event === EVENTS.JOIN || event === EVENTS.ROSTER || event === EVENTS.STORED) {
			const joined = Number.isSafeInteger(activation) && activation > 0 ? activation : undefined;
			if (joined && (entry.activation > joined || (entry.withdrawn && entry.activation === joined))) return false;
			if (joined && entry.activation && joined !== entry.activation) delete entry.data;
			entry.confirmedAt = ts;
			entry.confirmationEpoch = connectionEpoch;
			entry.withdrawn = false;
			entry.removed = false;
			entry.user = item.user;
			entry.renew = event === EVENTS.ROSTER || item.renew === true;
			entry.activation = joined;
			if (event === EVENTS.STORED && 'data' in item) {
				entry.data = item.data;
				entry.dataAt = ts;
			}
		} else {
			// A move can arrive after a different worker has erased this key.
			// Only a JOIN can start a new activation after a known removal.
			if (entry.withdrawn) return false;
			entry.removed = false;
			entry.data = item.data;
			entry.dataAt = ts;
		}
		entry.ts = ts;
		entry.version = ++version;
		return true;
	}
	function record(topic, event, payload, activation = undefined) {
		const grouped = event === EVENTS.ROSTER || event === EVENTS.STORED;
		if (event !== EVENTS.JOIN && event !== EVENTS.UPDATE && event !== EVENTS.BULK && event !== EVENTS.REMOVE && !grouped) return payload;
		if (grouped && (!Array.isArray(payload) || payload.length > 64 || !Array.isArray(activation) || payload.length !== activation.length)) return [];
		if (event === EVENTS.BULK && !Array.isArray(payload)) return [];
		let entries = live.get(topic);
		if (!entries) live.set(topic, entries = new Map());
		const ts = monotonicNow();

		arm();
		if (grouped) {
			const renewed = [];
			for (let i = 0; i < payload.length; i++) {
				const item = payload[i], generation = activation[i];
				if (!item || typeof item.key !== 'string' || !Number.isSafeInteger(generation) || generation <= 0) continue;
				// Local viewers already have a mover whose join and position arrived live.
				const known = event === EVENTS.STORED ? entries.get(item.key) : undefined;
				const shown = known?.activation === generation && 'user' in known && 'data' in known;
				if (recordOne(item, event, entries, ts, generation) && !shown) renewed.push(item);
			}
			return renewed;
		}
		if (event !== EVENTS.BULK) return recordOne(payload, event, entries, ts, activation) ? payload : null;

		// Keep the incoming array on the common path. A mixed batch still
		// delivers every valid move even when one key has been withdrawn.
		let accepted = payload;
		for (let i = 0; i < payload.length; i++) {
			const item = payload[i];
			if (recordOne(item, event, entries, ts, undefined)) {
				if (accepted !== payload) accepted.push(item);
			} else {
				if (!item || typeof item.key !== 'string') inputDropped('invalid_envelope', 'relay_receive');
				if (accepted === payload) accepted = payload.slice(0, i);
			}
		}
		return accepted;
	}
	function merge(topic, all, platform, now) {
		const result = new Map();
		const cutoff = now - ttlMs;
		for (const [key, value] of Object.entries(all)) {
			if (key.startsWith(instanceId + ':') || key.startsWith(ERASE_FIELD)) continue;
			try {
				const entry = parseSnapshot(value);
				if (!entry || !Number.isFinite(entry.ts) || !entry.ts) { inputDropped('corrupt_entry', 'snapshot_read'); continue; }
				const renew = entry.renew === true;
				if (entry.ts >= (renew ? now - ROSTER_LIFETIME : cutoff)) {
					result.set(key, { key, user: entry.user, data: entry.ts >= cutoff ? entry.data : undefined, renew, activation: entry.activation });
				}
			} catch { inputDropped('corrupt_entry', 'snapshot_read'); }
		}
		let candidates = provisional.get(topic);
		const current = monotonicNow();
		const liveCutoff = current - ttlMs;
		for (const [key, entry] of live.get(topic) || []) {
			if (!fresh(entry, current)) continue;
			if (result.get(key)?.activation > entry.activation) { candidates?.delete(key); continue; }
			if (entry.removed) { result.delete(key); candidates?.delete(key); continue; }
			if (result.has(key) || (entry.renew && entry.confirmationEpoch === connectionEpoch)) candidates?.delete(key);
			else if ('user' in entry) {
				if (!candidates) provisional.set(topic, candidates = new Map());
				const candidate = candidates.get(key);
				if (candidate?.version === entry.version && candidate.deadline <= current) {
					entry.removed = true;
					entry.ts = current;
					delete entry.user;
					delete entry.data;
					candidates.delete(key);
					removeMissing(topic, key, platform);
					continue;
				}
				if (!candidate || candidate.version !== entry.version) candidates.set(key, { version: entry.version, deadline: current + confirmationMs });
			}
			const merged = { ...result.get(key), key };
			if (entry.activation > merged.activation) delete merged.data;
			if ('user' in entry) { merged.user = entry.user; merged.renew = entry.renew; }
			// A position heard within the TTL and since the last gap is the newest
			// one. Any other goes behind the stored position. Without a stored one
			// a renewed member who sits still keeps it for as long as there is no gap.
			const recent = entry.dataAt >= liveCutoff, unbroken = entry.dataAt > lostAt;
			if ('data' in entry && (merged.data === undefined ? recent || (unbroken && entry.renew) : recent && unbroken)) merged.data = entry.data;
			if ('user' in merged) result.set(key, merged);
		}
		// An overlay may expire while its confirming read is in flight.
		// Its absence still needs to reach clients that saw the earlier join.
		if (candidates) {
			for (const [key, candidate] of candidates) {
				const entry = live.get(topic)?.get(key);
				if (entry && fresh(entry, current)) continue;
				if (!result.has(key) && candidate.deadline <= current) removeMissing(topic, key, platform);
				candidates.delete(key);
			}
			if (candidates.size === 0) provisional.delete(topic);
		}
		confirmLater();
		for (const [key, entry] of topics.get(topic) || []) {
			if (entry.removing) continue;
			result.set(key, { key, user: entry.user, data: entry.data, renew: entry.renew });
		}
		return [...result.values()];
	}
	function clear() {
		live.clear();
		unused.clear();
		provisional.clear();
		if (confirmationTimer !== null) clearTimer(confirmationTimer);
		confirmationTimer = null;
		if (timer !== null) clearTimer(timer);
		timer = null;
	}
	function visitKnown(visit) {
		const current = monotonicNow();
		for (const [topic, entries] of live) for (const [key, entry] of entries) {
			if (!entry.removed && fresh(entry, current) && 'user' in entry) visit(topic, key, entry.user, entry.activation);
		}
	}
	return { record, merge, visitKnown, invalidateConfirmations() { connectionEpoch++; }, relayLost() { lostAt = monotonicNow(); for (const topic of [...unused.keys()]) forget(topic); }, activationOf: (topic, field) => live.get(topic)?.get(field)?.activation, release, forget: drop, follows: topic => unused.has(topic), clear, dispose() { disposed = true; clear(); } };
}
