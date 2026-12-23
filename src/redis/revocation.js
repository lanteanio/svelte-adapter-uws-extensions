import { createHmac } from 'node:crypto';
import revocationPlugin from '#adapter-module/plugins/revocation';
import connection from '#adapter-module/connection';
const { createRevocation: localRevocation, RevocationError } = revocationPlugin;
const { REVOCATION_CLOSE_CODE, REVOCATION_REASONS, upgradeStartedAt } = connection;
import { synchronous } from '../shared/callbacks.js';
import { evalCached } from '../shared/eval-cached.js';
import { keepClientCommandDataOutOfErrors } from '../shared/command-errors.js';
import { holdsOnClose } from '../shared/close-codes.js';
import { emitRegisteredFailure } from '../shared/diagnostic.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { clearTimer, monotonicNow, processMonotonicNow, randomUuid, setTimer } from '../shared/runtime.js';
import { REVOCATIONS } from './_revocation-delivery.js';

const MAX_TIMER = 2147483647;
const MAX_SEQUENCE = Number.MAX_SAFE_INTEGER;
const POLICY = 'policy';
// The client connects again after either of them. Only 1012 may hold presence.
const TRY_AGAIN = 1013, RESTART = 1012;
const FULL_STREAK_MS = 60000;
const NOTHING = Object.freeze({ sequence: 0, at: '', origin: '' });

export { RevocationError };

function validIdentity(value) {
	return typeof value === 'string' && value.length > 0 && value.length <= 256 && Buffer.byteLength(value) <= 256;
}

function integer(value, bound) {
	return Number.isSafeInteger(value) && value >= 1 && value <= bound;
}

/** Durable fan-out of the adapter's worker-local identity revocation. */
export function createRevocation(client, options) {
	const { key, secret, workerId, namespace = 'default', windowMs = 60000, maxRecent = 10000,
		maxEvents = 10000, maxWorkers = 128, pollIntervalMs = 100, maxTracked = 10000,
		holdWindowMs = windowMs, releaseHeld, heldIdentities } = options ?? {};
	if (typeof key !== 'function' || !(secret instanceof Uint8Array) || secret.byteLength < 32 ||
		!validIdentity(workerId) || !validIdentity(namespace) || !integer(windowMs, MAX_TIMER) ||
		!integer(maxRecent, MAX_SEQUENCE) || !integer(maxEvents, 1000000) || !integer(maxWorkers, 65536) ||
		!integer(pollIntervalMs, MAX_TIMER) || !integer(maxTracked, MAX_SEQUENCE) ||
		!integer(holdWindowMs, MAX_TIMER) || (releaseHeld !== undefined && typeof releaseHeld !== 'function') ||
		(heldIdentities !== undefined && (typeof heldIdentities !== 'function' || !releaseHeld))) {
		throw new RevocationError('invalid_options');
	}
	keepClientCommandDataOutOfErrors(client);
	const listHeld = synchronous(heldIdentities);
	const material = Buffer.from(secret);
	const namespaceKey = client.key('revocation:{' + Buffer.from(JSON.stringify(namespace)).toString('base64url') + '}');
	const keys = ['events', 'readers', 'owners', 'configuration'].map(name => namespaceKey + ':' + name);
	// JSON preserves lone surrogates as distinct JS identities. Encoding a raw
	// identity as UTF-8 would collapse them into the same replacement character.
	const digest = (kind, value) => createHmac('sha256', material)
		.update(JSON.stringify(['revocation-v1', client.redis.options?.keyPrefix ?? '', namespaceKey, kind, value])).digest('base64url');
	const worker = digest('worker', workerId), owner = randomUuid();
	const signature = digest('configuration', [windowMs, maxWorkers, maxEvents]);
	const rows = new Map(), enrolled = new Map();
	const recent = new Map(), pending = new Map();
	// A synchronous close hook can remove the last socket before releaseHeld
	// fails. Retain the local identity for that retry. The stream cannot trim
	// unacknowledged records, so at most maxEvents can be outstanding.
	const retries = new Map();
	let scanned = 0;
	let currentRegistry, inOpen, closing;
	// When this process claimed its worker slot. It keeps the time when it
	// registers again, so of two processes the one that came later stays.
	let since = 0, attemptedRegistration = false;
	// The newest entry this worker has read or written. Redis compares it on
	// every call, because a lost entry's number is used again.
	let tip = NOTHING;
	// When a worker last removed all registrations, as far as this one knows.
	let knownLoss = 0, latestLoss = 0;
	let generation = 0, unfinished = false, lossReported = false, lossReason;
	let registeredAt = Infinity, refuseUntimedUntil = 0, fullAt = -Infinity;
	let earliestExpiry = Infinity, refuseUnknownUntil = 0, refuseUnknownAt = 0, pendingOverflow = 0, pendingOverflowAt = 0, acknowledged = 0;
	let admitted = false, registered = false, cold = true, stopped = false, destroyed = false;
	let timer, flight, transportEpoch = 0, previouslyAcknowledged = 0, replayed = 0;
	// `at` is when this worker learned of the revocation. The hook of an upgrade
	// that started later could already see the session was gone. One without the
	// instant, as on an adapter that does not record it, counts as in flight.
	const inFlight = at => !(inOpen.started > at);
	// The hook of an upgrade that is older than the registration may have read a
	// session whose revocation Redis lost before this worker could read it.
	const olderThanRegistration = now => inOpen.started === undefined ? now < refuseUntimedUntil : inFlight(registeredAt);
	function remember(id, reason, until, now, at = processMonotonicNow()) {
		if (until <= now) return;
		const known = recent.get(id);
		if (known) {
			at = Math.max(at, known.at);
			if (known.until > until) { known.at = at; return; }
		}
		if (recent.size >= maxRecent && !recent.has(id) && now >= earliestExpiry) {
			earliestExpiry = Infinity;
			for (const [identity, record] of recent) {
				if (record.until <= now) recent.delete(identity);
				else earliestExpiry = Math.min(earliestExpiry, record.until);
			}
		}
		if (recent.size >= maxRecent && !recent.has(id)) {
			refuseUnknownUntil = Math.max(refuseUnknownUntil, until);
			refuseUnknownAt = Math.max(refuseUnknownAt, at);
			return;
		}
		recent.set(id, { reason, at, until });
		earliestExpiry = Math.min(earliestExpiry, until);
	}
	function release(id, raw = rows.get(id)?.raw) {
		if (!releaseHeld) return;
		try {
			if (raw === undefined && heldIdentities) {
				let visited = 0;
				for (const identity of listHeld()) {
					if (++visited > maxTracked || !validIdentity(identity)) throw new RevocationError('release_failed');
					if (digest('identity', identity) === id) { raw = identity; break; }
				}
			}
			if (raw !== undefined) {
				const result = releaseHeld(raw);
				if (result && typeof result.then === 'function') {
					Promise.resolve(result).catch(() => {});
					throw new RevocationError('release_failed');
				}
			}
		} catch { throw new RevocationError('release_failed'); }
	}

	function postpone(message) {
		inOpen.code = TRY_AGAIN;
		inOpen.denial = message;
		return null;
	}

	// All normal opens share the same adapter registry. Once a registry closes
	// sockets it only handles those existing sockets' lifecycle. New sockets
	// use the Redis-derived fence, including its original deadline, and join
	// the next registry. Replaying a record never renews authorization denial.
	function makeRegistry() {
		return localRevocation({
			windowMs: 1, maxRecent: 1,
			key(data) {
				const raw = key(data);
				if (raw == null) return raw;
				if (raw && typeof raw.then === 'function') { Promise.resolve(raw).catch(() => {}); throw new RevocationError('invalid_identity'); }
				if (!validIdentity(raw)) throw new RevocationError('invalid_identity');
				const id = digest('identity', raw), now = monotonicNow(), pin = pending.get(id), fence = recent.get(id);
				if (pin && inFlight(pin.at)) inOpen.denial = pin.reason;
				else if (fence && now < fence.until && inFlight(fence.at)) inOpen.denial = fence.reason;
				else if (!admitted || olderThanRegistration(now)) return postpone('Revocation state unavailable');
				else if ((pendingOverflow && inFlight(pendingOverflowAt)) || (now < refuseUnknownUntil && inFlight(refuseUnknownAt))) inOpen.denial = POLICY;
				if (inOpen.denial) return null;
				if (fence && now >= fence.until) recent.delete(id);
				if (!rows.has(id) && rows.size >= maxTracked) {
					if (now - fullAt >= FULL_STREAK_MS) emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REVOCATION_TRACKED_FULL, { attributes: { maxTracked } });
					fullAt = now;
					return postpone('Too many identities');
				}
				inOpen.identity = { id, raw };
				return id;
			},
			releaseHeld(id) {
				// The distributed operation releases once across all generations.
				// The adapter additionally releases a kept socket's later hold.
				if (closing?.id === id) release(id, closing.row.raw);
			}
		});
	}

	function apply(id, reason, keep, raw = rows.get(id)?.raw) {
		const row = rows.get(id), retained = keep && enrolled.get(keep);
		let count = 0, closeError;
		if (row) {
			for (const registry of [...row.registries.keys()]) {
				if (registry === currentRegistry) currentRegistry = undefined;
				try {
					count += registry.revoke(id, { reason, keep });
					if (retained?.id !== id || retained.registry !== registry) row.registries.delete(registry);
				} catch (error) { closeError = error; }
			}
		}
		release(id, raw);
		if (closeError) throw closeError;
		return count;
	}
	function open(ws) {
		const enrolledAlready = enrolled.get(ws);
		if (enrolledAlready) return enrolledAlready.registry.hooks.open(ws);
		const registry = currentRegistry ??= makeRegistry();
		const previous = inOpen;
		const frame = { started: upgradeStartedAt?.(ws) };
		inOpen = frame;
		try {
			const allowed = registry.hooks.open(ws);
			if (frame.denial) {
				try { ws.end(frame.code ?? REVOCATION_CLOSE_CODE, frame.denial); } catch { /* already closed */ }
				return false;
			}
			if (allowed && frame.identity) {
				const { id, raw } = frame.identity;
				let row = rows.get(id);
				if (!row) {
					row = { raw: releaseHeld ? raw : null, sockets: 0, timer: null, registries: new Map() };
					rows.set(id, row);
				}
				row.sockets++;
				row.registries.set(registry, (row.registries.get(registry) ?? 0) + 1);
				enrolled.set(ws, { id, row, registry });
			}
			return allowed;
		} finally { inOpen = previous; }
	}

	function close(ws, ctx) {
		const entry = enrolled.get(ws);
		if (!entry) return;
		enrolled.delete(ws);
		const previous = closing;
		closing = entry;
		try { entry.registry.hooks.close(ws, ctx); }
		finally {
			closing = previous;
			const { id, row, registry } = entry;
			row.sockets--;
			const count = row.registries.get(registry);
			if (count > 1) row.registries.set(registry, count - 1);
			else row.registries.delete(registry);
			const tracked = rows.get(id) === row;
			if (tracked && releaseHeld && holdsOnClose(ctx)) {
				if (row.timer) clearTimer(row.timer);
				row.timer = setTimer(() => {
					row.timer = null;
					if (!row.sockets) rows.delete(id);
				}, holdWindowMs);
				row.timer?.unref?.();
			}
			if (tracked && !row.sockets && !row.timer) rows.delete(id);
			// dismiss() released the hold before this connection was gone.
			if (!tracked && holdsOnClose(ctx)) release(id, row.raw);
		}
	}

	const errors = new Set(['worker_replaced', 'configuration_mismatch', 'worker_capacity', 'stream_capacity', 'history_gap']);
	async function command(op, ...args) {
		let reply;
		try {
			reply = await evalCached(client.redis, REVOCATIONS, keys.length, ...keys, op, worker, owner, signature,
				since, tip.sequence, tip.at, tip.origin, knownLoss, ...args);
		} catch { throw new RevocationError('transport_unavailable'); }
		if (reply?.[0] === 'ok') return reply;
		const code = errors.has(reply?.[0]) ? reply[0] : 'history_gap';
		lossReason = code === 'history_gap' ? reply?.[1] : code;
		latestLoss = Math.max(latestLoss, Number(reply?.[2] ?? 0));
		throw new RevocationError(code);
	}
	// End every identified connection with a code its client comes back from, and
	// release the holds. What fails stays tracked for the next call.
	function dismiss(code, message) {
		let failure;
		const attempt = (work, code) => {
			try { work(); return true; }
			catch (error) { failure ??= code ? new RevocationError(code) : error; return false; }
		};
		// Whoever was revoked still gets the revocation, not this code.
		for (const [sequence, { id, reason, raw }] of retries) {
			attempt(() => { applyDelivery(id, reason, raw); retries.delete(sequence); });
		}
		const revoked = new Set([...retries.values()].map(({ id }) => id));
		const tracked = [...rows].filter(([id]) => !revoked.has(id)), stuck = new Set();
		currentRegistry = undefined;
		for (const [ws, { id, row, registry }] of [...enrolled]) {
			// A registry that left its row has already ended its sockets.
			if (revoked.has(id) || !row.registries.has(registry)) continue;
			attempt(() => {
				try { ws.end(code, message); }
				catch (error) {
					if (!enrolled.has(ws)) return;
					stuck.add(row);
					throw error;
				}
			}, 'close_failed');
		}
		for (const [id, row] of tracked) {
			if (!attempt(() => release(id, row.raw), 'close_failed')) rows.set(id, row);
			else if (!stuck.has(row)) {
				if (row.timer) clearTimer(row.timer);
				row.timer = null;
				row.registries.clear();
				if (rows.get(id) === row) rows.delete(id);
			}
		}
		if (unfinished && releaseHeld && heldIdentities) attempt(() => {
			// Releasing changes what the callback lists, so collect first.
			const held = [];
			for (const identity of heldIdentities()) {
				if (held.length === maxTracked || !validIdentity(identity)) throw new RevocationError('release_failed');
				held.push(identity);
			}
			for (const identity of held) release(undefined, identity);
		}, 'release_failed');
		if (failure) throw failure;
	}
	function stop() {
		stopped = true;
		admitted = false;
		dismiss(RESTART, 'Worker replaced');
	}
	// Redis no longer has what this worker read or registered. Which revocations
	// are gone is unknown, so nobody stays connected on what was known before.
	function startAnew() {
		if (lossReason !== 'successor_retired') {
			if (!lossReported) emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REVOCATION_HISTORY_LOST, { attributes: { reason: lossReason } });
			lossReported = true;
		}
		generation++;
		unfinished = true;
		registered = false;
		cold = true;
		tip = NOTHING;
		knownLoss = latestLoss;
		scanned = acknowledged = 0;
	}
	function applyDelivery(id, reason, raw) {
		if (reason) apply(id, reason, undefined, raw);
		else release(id, raw);
	}
	async function read() {
		const epoch = transportEpoch;
		if (unfinished) {
			dismiss(TRY_AGAIN, 'Revocation history lost');
			unfinished = false;
		}
		if (!registered) {
			// The time is claimed once, before the first attempt: a retry after a
			// lost reply cannot replace a process that came in between.
			since ||= Number((await command('observe'))[1]);
			attemptedRegistration = true;
			const registration = await command('register', maxWorkers);
			previouslyAcknowledged = Number(registration[1]);
			knownLoss = latestLoss = Number(registration[2] ?? 0);
			replayed = Number(registration[3] ?? 0);
			registered = true;
			registeredAt = processMonotonicNow();
			if (generation) refuseUntimedUntil = monotonicNow() + windowMs;
		}
		let through = MAX_SEQUENCE, deliveryError;
		let retrying = retries.size > 0;
		function deliver(sequence, id, reason, raw) {
			try {
				applyDelivery(id, reason, raw);
				retries.delete(sequence);
			} catch (error) {
				admitted = false;
				deliveryError ??= error;
				retries.set(sequence, { id, reason, raw });
			}
		}
		for (;;) {
			if (stopped) return;
			const [, from, high, now, entries] = await command('read', through, scanned);
			const observed = monotonicNow();
			through = Math.min(through, Number(high));
			// Check ownership before retrying. Keep processing later identities
			// even if a close or presence release keeps failing on this worker.
			if (retrying) {
				for (const [seq, record] of retries) deliver(seq, record.id, record.reason, record.raw);
				retrying = false;
			}
			let sequence = Math.max(Number(from), scanned), newest = tip, unchanged = true;
			for (const [streamId, fields] of entries) {
				sequence++;
				const [atName, at, digestName, id, reasonName, reason, originName, origin] = fields;
				if (streamId !== sequence + '-0' || fields.length !== 8 || atName !== 'at' || !/^\d+$/.test(at) ||
					digestName !== 'identity' || !/^[\w-]{43}$/.test(id) || reasonName !== 'reason' || !REVOCATION_REASONS.includes(reason) ||
					originName !== 'origin' || !origin) {
					lossReason = 'entry_unreadable';
					throw new RevocationError('history_gap');
				}
				newest = { sequence, at, origin };
				if (sequence === tip.sequence) unchanged = at === tip.at && origin === tip.origin;
				// Origin already applied the operation synchronously using its exact
				// keep socket. The process nonce changes on restart.
				const remaining = Number(at) + windowMs - Number(now);
				// The session of an entry older than the registration had ended by then,
				// so an upgrade that started since could see it. What this worker knew
				// before it started anew keeps its instant.
				let learned = origin === owner ? pending.get(id)?.at : undefined;
				if (cold && sequence <= replayed) learned ??= recent.get(id)?.at ?? registeredAt;
				remember(id, reason, observed + remaining, observed, learned);
				if (origin !== owner) {
					if (!cold || remaining > 0) deliver(sequence, id, reason, rows.get(id)?.raw);
					else if (sequence > previouslyAcknowledged) deliver(sequence, id, undefined, undefined);
				}
			}
			scanned = sequence;
			// Retries are inserted in stream order, and a failed retry keeps
			// its position. Only a contiguous successful prefix can be trimmed.
			const settled = retries.size ? retries.keys().next().value - 1 : sequence;
			// Before the ack, whose reply may never come: a position without its entry
			// would miss that the number is used again. An own entry that came back
			// different stays, so that the ack finds the loss.
			if (unchanged && newest.sequence > tip.sequence) tip = newest;
			if (entries.length || settled !== Number(from)) await command('ack', settled);
			acknowledged = settled;
			if (sequence >= through) break;
			if (!entries.length) throw new RevocationError('history_gap');
		}
		if (deliveryError) throw deliveryError;
		cold = false;
		if (epoch !== transportEpoch) throw new RevocationError('transport_unavailable');
		admitted = !stopped;
		lossReported = false;
	}
	async function run() {
		for (let again = true; ; again = false) {
			try { return await read(); }
			catch (error) {
				admitted = false;
				if (stopped) throw error;
				if (error.code === 'worker_replaced') stop();
				if (!registered || (error.code !== 'history_gap' && error.code !== 'configuration_mismatch')) throw error;
				startAnew();
				if (!again) throw error;
			}
		}
	}
	function ready() {
		if (stopped) return Promise.reject(new RevocationError('closed'));
		flight ??= run().finally(() => { flight = undefined; });
		return flight;
	}
	function schedule() {
		if (stopped) return;
		timer = setTimer(() => { ready().catch(() => {}).finally(schedule); }, pollIntervalMs);
		timer?.unref?.();
	}
	function offline() { admitted = false; transportEpoch++; }
	client.redis.on?.('close', offline);
	client.redis.on?.('reconnecting', offline);
	ready().catch(() => {}).finally(schedule);

	return {
		hooks: { open, close }, ready,
		async revoke(identity, { reason = REVOCATION_REASONS[0], keep } = {}) {
			if (!validIdentity(identity)) throw new RevocationError('invalid_identity');
			if (!REVOCATION_REASONS.includes(reason)) throw new RevocationError('invalid_reason');
			const id = digest('identity', identity);
			// Local cleanup is also required for app-owned holds predating the
			// local socket index. No raw identity crosses the Redis boundary.
			if (stopped) throw new RevocationError('closed');
			const now = monotonicNow();
			remember(id, reason, now + windowMs, now);
			// A slow registration, append or lost reply can outlive the local
			// provisional deadline. Keep admission fenced through the origin's own
			// acknowledged stream position and its authoritative remaining window.
			const pin = pending.get(id), indexed = pin !== undefined || pending.size < maxRecent;
			const at = processMonotonicNow();
			if (indexed) pending.set(id, { count: (pin?.count ?? 0) + 1, reason, at });
			else { pendingOverflow++; pendingOverflowAt = at; }
			try {
				let count, localFailure;
				try { count = apply(id, reason, keep, identity); } catch (error) { localFailure = error; }
				for (let again = true; ; again = false) {
					await ready();
					const from = generation;
					try {
						const [, sequence, time] = await command('append', maxEvents, windowMs, id, reason);
						if (generation === from && sequence > tip.sequence) tip = { sequence, at: time, origin: owner };
						while (generation === from && acknowledged < sequence) await ready();
						if (generation === from) break;
						throw new RevocationError('history_gap');
					} catch (error) {
						if (error.code === 'worker_replaced' && !stopped) stop();
						if (error.code !== 'stream_capacity') admitted = false;
						// History was lost around the append. The worker starts anew and
						// appends once more, because the entry may be gone as well.
						if (!again || error.code !== 'history_gap') throw error;
					}
				}
				if (localFailure) throw localFailure;
				return count;
			} finally {
				if (!indexed) pendingOverflow--;
				else {
					const current = pending.get(id);
					if (--current.count === 0) pending.delete(id);
				}
			}
		},
		async destroy() {
			if (destroyed) return;
			stopped = true;
			admitted = false;
			clearTimer(timer);
			client.redis.removeListener?.('close', offline);
			client.redis.removeListener?.('reconnecting', offline);
			function clearRowTimers() {
				for (const row of rows.values()) {
					if (row.timer) {
						clearTimer(row.timer);
						row.timer = null;
					}
				}
			}
			try {
				await flight?.catch(() => {});
				// Preserve the cursor if shutdown cannot finish.
				dismiss(RESTART, 'Server restarting');
				if (attemptedRegistration) {
					try { await command('retire'); }
					catch (error) { if (error.code !== 'worker_replaced' && error.code !== 'history_gap') throw error; }
				}
				clearRowTimers();
				rows.clear();
				currentRegistry = undefined;
				recent.clear();
				destroyed = true;
			} finally {
				clearRowTimers();
			}
		}
	};
}
