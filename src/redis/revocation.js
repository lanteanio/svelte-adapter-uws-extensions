import { createHmac } from 'node:crypto';
import { createRevocation as localRevocation, RevocationError } from 'svelte-adapter-uws/plugins/revocation';
import { REVOCATION_REASONS } from 'svelte-adapter-uws/connection';
import { evalCached } from '../shared/eval-cached.js';
import { holdsOnClose } from '../shared/close-codes.js';
import { clearTimer, randomUuid, setTimer } from '../shared/runtime.js';
import { REVOCATIONS } from './_revocation-delivery.js';

const MAX_TIMER = 2147483647;
const MAX_SEQUENCE = Number.MAX_SAFE_INTEGER;
const POLICY = 'policy';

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
	const material = Buffer.from(secret);
	const namespaceKey = client.key('revocation:{' + Buffer.from(JSON.stringify(namespace)).toString('base64url') + '}');
	const keys = ['events', 'readers', 'owners', 'configuration'].map(name => namespaceKey + ':' + name);
	// JSON preserves lone surrogates as distinct JS identities. Encoding a raw
	// identity as UTF-8 would collapse them into the same replacement character.
	const digest = (kind, value) => createHmac('sha256', material)
		.update(JSON.stringify(['revocation-v1', client.redis.options?.keyPrefix ?? '', namespaceKey, kind, value])).digest('base64url');
	const worker = digest('worker', workerId), owner = randomUuid();
	const signature = digest('configuration', [windowMs, maxWorkers, maxEvents]);
	const rows = new Map(), enrolled = new WeakMap();
	let inOpen, releasing;
	let admitted = false, registered = false, cold = true, stopped = false, destroyed = false;
	let timer, flight, transportEpoch = 0, previouslyAcknowledged = 0;
	function release(id) {
		if (!releaseHeld) return;
		let raw = releasing?.id === id ? releasing.raw : rows.get(id)?.raw;
		if (raw === undefined && heldIdentities) {
			let visited = 0;
			for (const identity of heldIdentities()) {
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
	}
	const local = localRevocation({
		windowMs, maxRecent,
		key(data) {
			const raw = key(data);
			if (raw == null) return raw;
			if (raw && typeof raw.then === 'function') { Promise.resolve(raw).catch(() => {}); throw new RevocationError('invalid_identity'); }
			if (!validIdentity(raw) || !admitted || stopped) throw new RevocationError('admission_unavailable');
			const id = digest('identity', raw);
			if (!rows.has(id) && rows.size >= maxTracked) throw new RevocationError('worker_capacity');
			inOpen.identity = { id, raw };
			return id;
		},
		releaseHeld: release
	});

	// ws.end() may synchronously re-enter hooks.close and remove the final
	// indexed row before the adapter asks us to release the identity's hold.
	function apply(id, reason, keep, raw = rows.get(id)?.raw) {
		const previous = releasing;
		releasing = { id, raw };
		try { return local.revoke(id, { reason, keep }); }
		finally { releasing = previous; }
	}
	function open(ws) {
		const previous = inOpen;
		const frame = {};
		inOpen = frame;
		try {
			const allowed = local.hooks.open(ws);
			if (allowed && frame.identity) {
				const { id, raw } = frame.identity;
				let row = rows.get(id);
				if (!row) {
					row = { raw: releaseHeld ? raw : null, sockets: 0, timer: null };
					rows.set(id, row);
				}
				row.sockets++;
				enrolled.set(ws, { id, row });
			}
			return allowed;
		} finally { inOpen = previous; }
	}

	function close(ws, ctx) {
		const entry = enrolled.get(ws);
		try { local.hooks.close(ws, ctx); }
		finally {
			if (entry) {
				enrolled.delete(ws);
				const { id, row } = entry;
				row.sockets--;
				if (!destroyed && releaseHeld && holdsOnClose(ctx)) {
					if (row.timer) clearTimer(row.timer);
					// Presence close ran first. Its grace timer is already scheduled.
					row.timer = setTimer(() => {
						row.timer = null;
						if (!row.sockets) rows.delete(id);
					}, holdWindowMs);
					row.timer?.unref?.();
				}
				if (!row.sockets && !row.timer) rows.delete(id);
			}
		}
	}

	const errors = new Set(['worker_replaced', 'configuration_mismatch', 'worker_capacity', 'stream_capacity', 'history_gap']);
	async function command(op, ...args) {
		let reply;
		try {
			reply = await evalCached(client.redis, REVOCATIONS, keys.length, ...keys, op, worker, owner, signature, ...args);
		} catch { throw new RevocationError('transport_unavailable'); }
		if (reply?.[0] !== 'ok') throw new RevocationError(errors.has(reply?.[0]) ? reply[0] : 'history_gap');
		return reply;
	}
	function revokeTracked() {
		let failed = false;
		for (const id of [...rows.keys()]) {
			try { apply(id, POLICY); } catch { failed = true; }
		}
		if (failed) throw new RevocationError('close_failed');
	}
	async function read() {
		const epoch = transportEpoch;
		if (!registered) {
			const [, previous] = await command('register', maxWorkers);
			previouslyAcknowledged = Number(previous);
			registered = true;
		}
		let through = MAX_SEQUENCE;
		for (;;) {
			if (stopped) return;
			const [, from, high, now, entries] = await command('read', through);
			through = Math.min(through, Number(high));
			let sequence = Number(from);
			for (const [streamId, fields] of entries) {
				sequence++;
				const [atName, at, digestName, id, reasonName, reason, originName, origin] = fields;
				if (streamId !== sequence + '-0' || fields.length !== 8 || atName !== 'at' || !/^\d+$/.test(at) ||
					digestName !== 'identity' || !/^[\w-]{43}$/.test(id) || reasonName !== 'reason' || !REVOCATION_REASONS.includes(reason) ||
					originName !== 'origin' || !origin) throw new RevocationError('history_gap');
				// Origin already applied the operation synchronously using its exact
				// keep socket. The process nonce changes on restart.
				if (origin !== owner) {
					if (!cold || Number(at) + windowMs > Number(now)) apply(id, reason);
					else if (sequence > previouslyAcknowledged) {
						try { release(id); } catch { throw new RevocationError('release_failed'); }
					}
				}
			}
			if (sequence !== Number(from)) await command('ack', from, sequence);
			if (sequence >= through) break;
			if (!entries.length) throw new RevocationError('history_gap');
		}
		cold = false;
		if (epoch !== transportEpoch) throw new RevocationError('transport_unavailable');
		admitted = !stopped;
	}
	function ready() {
		if (stopped) return Promise.reject(new RevocationError('closed'));
		flight ??= read().catch(error => {
			admitted = false;
			if (error.code === 'history_gap' || error.code === 'worker_replaced') {
				stopped = true;
				revokeTracked();
			}
			throw error;
		}).finally(() => { flight = undefined; });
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
			let count, localFailure;
			try { count = apply(id, reason, keep, identity); } catch (error) { localFailure = error; }
			await ready();
			await command('append', maxEvents, windowMs, id, reason);
			if (localFailure) throw localFailure;
			return count;
		},
		async destroy() {
			if (destroyed) return;
			stopped = true;
			admitted = false;
			clearTimer(timer);
			client.redis.removeListener?.('close', offline);
			client.redis.removeListener?.('reconnecting', offline);
			await flight?.catch(() => {});
			revokeTracked();
			if (registered) {
				try { await command('retire'); } catch (error) { if (error.code !== 'worker_replaced') throw error; }
			}
			for (const row of rows.values()) if (row.timer) clearTimer(row.timer);
			rows.clear();
			destroyed = true;
		}
	};
}
