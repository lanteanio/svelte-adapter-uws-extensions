/**
 * Redis I/O subsystem for the Redis-backed cursor tracker: the cross-instance
 * pub/sub relay + the coalesced HSET snapshot store + the stale-entry cleanup
 * + the cursor-hash key builder. Owns the swap-and-drain pending-snapshot map,
 * the subscriber connection, and the cleanup/snapshot interval timers.
 *
 * SLOT-SENSITIVE. The cluster correctness invariants live here and MUST NOT be
 * altered: hashKey `cursor:{topic}` braces colocate one topic onto one slot;
 * the multi-slot batches go through execMultiSlot or coalescedByOwner (NEVER a
 * raw redis.pipeline(), which silently no-ops other-node commands); immediate
 * snapshots pipeline only commands on their own hash key. The relay uses
 * a single global pub/sub channel, no ssubscribe.
 *
 * @module svelte-adapter-uws-extensions/redis/cursor/redis-io
 */

import { ROSTER_FRAME_BYTES } from './renewals.js';
import { MAX_CURSOR_RELAY_SLOT_CACHE_TOPICS, MAX_CURSOR_UNUSED_ROOMS, MAX_REDIS_QUEUED_COMMANDS } from '../../shared/caps.js';
import { monotonicNow, randomBytes, randomUuid, microtask, setIntervalTimer, clearIntervalTimer, setTimer, clearTimer } from '../../shared/runtime.js';
import { evalCached, evalCachedName } from '../../shared/eval-cached.js';
import { CLEANUP_SCRIPT, READ_REDIS_NOW } from '../../shared/scripts.js';
import { execMultiSlot, firstCommandError, coalescedByOwner, isCluster, keySlot } from '../../shared/cluster.js';
import { TopicPublish } from '../../shared/topic-publish.js';
import { admittedBreaker, guardBreaker } from '../../shared/breaker-admission.js';
import { ERASE_FIELD, ERASE_SCRIPT, REMOVE_SNAPSHOT_SCRIPT, REFRESH_RETIREMENT, PREPARE_SNAPSHOT, SNAPSHOT_SCRIPT, erasureStateKey, generationKey, readRoom, readSnapshot, encodeSnapshot, parseSnapshot } from './erase.js';
import { EVENTS } from './events.js';
import { EXTENSIONS_ERROR_IDS } from '../../error-registry.js';
import { emitRegisteredFailure } from '../../shared/diagnostic.js';
import { createInputDropReporter } from '../../shared/input-drops.js';
import { openSubscriber, closeConnection, SUBSCRIBER_RESTORING, SUBSCRIBER_RESTORED } from '../../shared/redis-subscriber.js';

// Backoff for reopening a relay subscription that could not open.
const SUBSCRIBE_RETRY_MIN_MS = 1000;
const SUBSCRIBE_RETRY_MAX_MS = 30000;

// A sweep racing admission can reach the anchor before the writer has
// learned the active generation. Never sweep the pointer as a stale row.
const SWEEP_ROWS = "if redis.call('HGET', KEYS[1], '\\0cursor.active') then return 0 end\n" + CLEANUP_SCRIPT;

/**
 * Create the cursor Redis I/O subsystem. State (pending snapshots, subscriber,
 * timers) is private to the returned closure; the tracker drives it through the
 * exposed surface. The peer-message router (`onMessage`) and the local wire
 * recovery delivery are injected so this module never imports the scheduler.
 *
 * @param {{
 *   client: import('../index.js').RedisClient, redis: import('ioredis').Redis,
 *   channel: string, instanceId: string, b: any, validator: any,
 *   cursorTtl: number, snapshotIntervalMs: number, activeTopics: Set<string>, mergeRoster: Function, restoreLocal: Function, watchedTopics: Function, recoverTopic: Function,
 *   onMessage: (parsed: any, platform: any) => void, rememberErasure: Function, localEntry?: Function, announce?: Function, invalidateConfirmations?: Function, relayLost?: Function, activationOf?: Function, erasureApplies: Function,
 *   inUse: () => boolean, invalidateRead?: (topic: string) => void, inputDropped?: (reason: string, stage: string) => void
 * }} deps
 */
export function createRedisIo({
	inputDropped = createInputDropReporter(null, 'cursor', EXTENSIONS_ERROR_IDS.CURSOR_INPUT_DROPPED),
	client,
	redis,
	channel,
	instanceId,
	b,
	validator,
	cursorTtl,
	snapshotIntervalMs,
	activeTopics,
	mergeRoster,
	invalidateRead,
	invalidateConfirmations,
	relayLost,
	activationOf,
	localEntry,
	announce,
	restoreLocal,
	watchedTopics,
	recoverTopic,
	onMessage,
	erasureApplies,
	rememberErasure,
	inUse
}) {
	const cursorTtlMs = cursorTtl * 1000;
	const erasureEchoes = new Map();
	const unconfirmedEchoes = new Set();
	function finishErasure(id, delivered, activation = undefined) {
		const pending = erasureEchoes.get(id);
		if (!pending) return;
		erasureEchoes.delete(id);
		unconfirmedEchoes.delete(id);
		clearTimer(pending.timer);
		pending.delivered = delivered;
		if (delivered) invalidateRead?.(pending.topic);
		if (delivered && activePlatform && erasureApplies(pending.topic, pending.key, activation)) rememberErasure(pending.topic, pending.key, activation, activePlatform);
	}

	const cleanupInterval = Math.max(cursorTtlMs, 10000);
	const hashKeyPrefix = client.key('cursor:{');
	const acceptRaw = validator?.acceptRaw ?? (message => !validator?.maxBytes || Buffer.byteLength(message) <= validator.maxBytes);
	const clustered = isCluster(redis);
	const driverPrefix = redis.options?.keyPrefix ?? '';
	const relaySlots = clustered ? new Map() : null;

	/**
	 * Coalesced HSET writes. Latest-wins per (topic, key). Drained on the
	 * `snapshotIntervalMs` timer into one snapshot command per topic per tick.
	 * The broadcast/relay path queues entries here but
	 * does not await the write.
	 * @type {Map<string, Map<string, { user: any, data: any, activation: number }>>}
	 */
	let redisPending = new Map();

	/** @type {import('ioredis').Redis | null} */
	let subscriber = null;
	/** @type {import('#adapter').Platform | null} */
	let activePlatform = null;
	let subscriberReady = null;
	/** Pending subscription relays in send order, with a bound on retained UTF-8 bytes. */
	let subscriberParked = null;
	// One report per failure streak: every cursor update retries a failed subscribe.
	let subscribeFailing = false;
	let localRefreshNeeded = false;
	// An instance whose connections only watch never calls update(), so a
	// subscription that could not open (the breaker open, SUBSCRIBE refused) is
	// retried on a timer, backing off to SUBSCRIBE_RETRY_MAX_MS, while a
	// connection on this instance still uses the cursor (inUse); after that the
	// next attach or update opens it.
	let subscribeRetryTimer = null;
	let subscribeRetryMs = SUBSCRIBE_RETRY_MIN_MS;
	let disposed = false;
	let cleanupTimer = null;
	let snapshotTimer = null;

	let recoveryNeeded = true;
	let recoveryRunning = null;
	let recoveryTimer = null;
	let recoveryRetryMs = SUBSCRIBE_RETRY_MIN_MS;
	let recoveryGeneration = 0;
	let relayOnline = false;

	function retryRecoveryLater() {
		if (disposed || !activePlatform || recoveryTimer !== null || !recoveryNeeded || !inUse()) return;
		recoveryTimer = setTimer(() => {
			recoveryTimer = null;
			catchUp();
		}, recoveryRetryMs);
		recoveryTimer?.unref?.();
		recoveryRetryMs = Math.min(recoveryRetryMs * 2, SUBSCRIBE_RETRY_MAX_MS);
	}

	function retryLocalRestore() {
		if (disposed) return;
		localRefreshNeeded = true;
		recoveryNeeded = true;
		retryRecoveryLater();
	}

	async function readTopic(topic) {
		const hash = hashKey(topic), written = generations.get(topic)?.key;
		const { all, now, token } = await readRoom(redis, hash, written?.slice(hash.length + 1) ?? seen.get(topic));
		seen.delete(topic);
		if (token && !written && !disposed) {
			seen.set(topic, token);
			if (seen.size > MAX_CURSOR_UNUSED_ROOMS) seen.delete(seen.keys().next().value);
		}
		return { all, now };
	}

	function forgetGeneration(topic) {
		generations.delete(topic);
		seen.delete(topic);
	}

	async function readRosters(topics) {
		const time = evalCachedName(redis, READ_REDIS_NOW);
		const commands = topics.flatMap(topic => {
			const key = hashKey(topic);
			return [['hgetall', key], [time, 1, key]];
		});
		const results = await execMultiSlot(redis, commands);
		const error = firstCommandError(results);
		if (error) throw error;
		const rows = await Promise.all(topics.map(async (topic, i) => {
			const all = await readSnapshot(redis, hashKey(topic), results[2 * i][1]);
			return [topic, { all, now: results[2 * i + 1][1] }];
		}));
		return new Map(rows);
	}

	function catchUp() {
		if (recoveryRunning) return recoveryRunning;
		if (!recoveryNeeded || !relayOnline || disposed || !activePlatform) return Promise.resolve();
		const generation = recoveryGeneration;
		const topicList = [...new Set([...activeTopics, ...watchedTopics()])];
		if (topicList.length === 0) { recoveryNeeded = false; return Promise.resolve(); }
		const run = (async () => {
			let release;
			try { release = guardBreaker(b); } catch { inputDropped('breaker_open', 'catch_up'); return; }
			// A failed write during this read can belong to a room outside topicList.
			// Consume only the restore request that preceded the read.
			const restore = localRefreshNeeded;
			localRefreshNeeded = false;
			let results;
			try {
				results = await readRosters(topicList);
				admittedBreaker(b, release)?.success();
			} catch (error) {
				localRefreshNeeded ||= restore;
				inputDropped('redis_failure', 'catch_up');
				admittedBreaker(b, release)?.failure(error);
				return;
			}
			if (disposed || !activePlatform || generation !== recoveryGeneration || !relayOnline) return;
			if (restore) restoreLocal(activePlatform, results);
			try {
				for (const [topic, { all, now }] of results) {
					const cursors = mergeRoster(topic, all, activePlatform, now);
					recoverTopic(topic, cursors, activePlatform);
				}
			} finally {
				// Start the one-second snapshot reservation after local sends.
				// A large room can otherwise exhaust it before we read the reply.
				if (restore && !disposed) flushSnapshot();
			}
			recoveryNeeded = localRefreshNeeded;
			recoveryRetryMs = SUBSCRIBE_RETRY_MIN_MS;
		})().catch(() => { inputDropped('delivery_failed', 'catch_up'); }).finally(() => {
			if (recoveryRunning === run) recoveryRunning = null;
			if (recoveryNeeded) retryRecoveryLater();
		});
		recoveryRunning = run;
		return run;
	}

	async function validateRoster(topicList) {
		if (topicList.length === 0) return true;
		if (disposed || !relayOnline || !activePlatform) return false;
		const generation = recoveryGeneration;
		let release;
		try { release = guardBreaker(b); } catch { inputDropped('breaker_open', 'catch_up'); return false; }
		let results;
		try {
			results = await readRosters(topicList);
			admittedBreaker(b, release)?.success();
		} catch (error) { inputDropped('redis_failure', 'catch_up'); admittedBreaker(b, release)?.failure(error); return false; }
		if (disposed || generation !== recoveryGeneration || !relayOnline) return false;
		for (const [topic, { all, now }] of results) mergeRoster(topic, all, activePlatform, now);
		return true;
	}

	function retrySubscribeLater() {
		if (subscribeRetryTimer !== null || disposed) return;
		subscribeRetryTimer = setTimer(() => {
			subscribeRetryTimer = null;
			if (subscriber || !activePlatform) return;
			if (!inUse()) {
				// Nothing here uses the cursor any more: the next attach or update
				// opens the relay, starting a new backoff and failure streak.
				subscribeRetryMs = SUBSCRIBE_RETRY_MIN_MS;
				subscribeFailing = false;
				return;
			}
			ensureSubscriber(activePlatform);
		}, subscribeRetryMs);
		if (subscribeRetryTimer.unref) subscribeRetryTimer.unref();
		subscribeRetryMs = Math.min(subscribeRetryMs * 2, SUBSCRIBE_RETRY_MAX_MS);
	}

	/**
	 * Open the relay subscription if it is not open. Returns the pending
	 * subscribe (settled once SUBSCRIBE is answered and the catch-up has run,
	 * never rejected) so a watcher can wait for it before reading the snapshot,
	 * or undefined when there is nothing to wait for.
	 * @returns {Promise<void> | undefined}
	 */
	function ensureSubscriber(platform) {
		if (disposed) return undefined;
		activePlatform = platform;
		if (subscriber) return subscriberReady ?? undefined;
		if (b && b.state === 'broken') {
			localRefreshNeeded = true;
			inputDropped('breaker_open', 'subscribe');
			retrySubscribeLater();
			return undefined;
		}
		const sub = openSubscriber(client, 'cursor');
		subscriber = sub;
		const lost = () => {
			if (subscriber !== sub || disposed) return;
			relayOnline = false;
			relayLost?.();
		};
		sub.on('close', lost);
		sub.on(SUBSCRIBER_RESTORING, () => {
			invalidateConfirmations?.();
			lost();
			recoveryNeeded = true;
			recoveryGeneration++;
			// Keep the TTL-bounded live roster: the hash can lag the relay or
			// disappear on restart, so a gap is not evidence that users left.
		});
		sub.on(SUBSCRIBER_RESTORED, () => {
			generations.clear();
			seen.clear();
			relayOnline = true;
			localRefreshNeeded = true;
			catchUp();
		});
		sub.on('error', (err) => {
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.CURSOR_SUBSCRIBER, { error: err });
		});
		sub.on('message', (ch, message) => {
			if (ch !== channel) return;
			if (!acceptRaw(message)) { inputDropped('invalid_raw', 'relay_receive'); return; }
			let parsed;
			try { parsed = JSON.parse(message); } catch { inputDropped('invalid_json', 'relay_receive'); return; }
			try {
				if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) { inputDropped('invalid_envelope', 'relay_receive'); return; }
				if (parsed.instanceId === instanceId) {
					if (parsed.event === EVENTS.REMOVE && typeof parsed.eraseId === 'string') finishErasure(parsed.eraseId, true, parsed.activation);
					return;
				}
				if (!validator.acceptEnvelope(parsed.topic, parsed.event)) { inputDropped('invalid_envelope', 'relay_receive'); return; }
				if (parsed.event === EVENTS.ROSTER && Buffer.byteLength(message) > ROSTER_FRAME_BYTES) { inputDropped('invalid_raw', 'relay_receive'); return; }
				if (!activePlatform) return;
				onMessage(parsed, activePlatform);
			} catch {
				inputDropped('delivery_failed', 'relay_receive');
			}
		});
		const parkedQueue = { entries: new Set(), bytes: 0 };
		const ready = sub.subscribe(channel).then(() => {
			subscribeFailing = false;
			subscribeRetryMs = SUBSCRIBE_RETRY_MIN_MS;
			relayOnline = true;
			return catchUp();
		}, (err) => {
			localRefreshNeeded = true;
			closeConnection(sub);
			if (subscriber === sub) {
				subscriber = null;
			}
			if (!subscribeFailing) {
				subscribeFailing = true;
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.CURSOR_SUBSCRIBE, { error: err });
			}
			retrySubscribeLater();
		}).finally(() => {
			// Drain parked relays synchronously before clearing subscriberReady so a
			// microtask running right after settlement cannot overtake them. Guard
			// each entry and always reset the queue so ready never rejects or wedges.
			try {
				for (const entry of parkedQueue.entries) {
					parkedQueue.entries.delete(entry);
					parkedQueue.bytes -= entry.bytes;
					if (entry.message === null) continue;
					const parked = parkedByTopic.get(entry.topic);
					if (parked) {
						parked.delete(entry);
						if (!parked.size) parkedByTopic.delete(entry.topic);
					}
					try { entry.send(entry.message); } catch {}
				}
			} finally {
				parkedQueue.entries.clear();
				parkedQueue.bytes = 0;
				// A newer subscribe may have started after this one failed.
				if (subscriberReady === ready) {
					subscriberReady = null;
					subscriberParked = null;
				}
			}
		});
		subscriberReady = ready;
		subscriberParked = parkedQueue;
		return ready;
	}

	// One report per failure streak: a Redis outage fails every topic on every
	// sweep, and a line per topic per sweep would bury everything else. A streak
	// that narrows from every topic failing (an outage) to only some (a bad
	// entry) is reported once more, so the narrower failure is not hidden behind
	// the outage that preceded it.
	/** @type {'all' | 'some' | null} */
	let cleanupReported = null;

	// Sweeps and snapshot writes run one at a time per Redis owner, so an owner
	// that stops answering never holds back the topics on the others.
	const sweepTopics = coalescedByOwner(redis, {
		key: hashKey,
		commands(topic, out) {
			if (activeTopics.has(topic)) out.push([evalCachedName(redis, SWEEP_ROWS), 1, generations.get(topic)?.key ?? hashKey(topic), cursorTtlMs]);
		},
		onComplete(sweep) {
			// A sweep that skipped a busy owner does not end a failure streak.
			if (sweep.error === null) { if (sweep.total > 0 && sweep.deferred === 0) cleanupReported = null; return; }
			const scope = sweep.failed === sweep.total ? 'all' : 'some';
			if (cleanupReported !== null && !(cleanupReported === 'all' && scope === 'some')) return;
			cleanupReported = scope;
			const key = sweep.failedCommand?.[2];
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.CURSOR_CLEANUP, {
				error: sweep.error,
				redact: typeof key === 'string' ? [key, key.slice(hashKeyPrefix.length, -1)] : [],
				attributes: { failed: sweep.failed, topics: sweep.total }
			});
		}
	});

	function cleanup() {
		if (disposed || activeTopics.size === 0) return;
		sweepTopics(Array.from(activeTopics));
	}

	function startCleanupTimer() {
		if (cleanupTimer) return;
		cleanupTimer = setIntervalTimer(cleanup, cleanupInterval);
		if (cleanupTimer.unref) cleanupTimer.unref();
	}

	function stopCleanupTimer() {
		if (cleanupTimer && activeTopics.size === 0) {
			clearIntervalTimer(cleanupTimer);
			cleanupTimer = null;
		}
		if (snapshotTimer && activeTopics.size === 0) {
			clearIntervalTimer(snapshotTimer);
			snapshotTimer = null;
		}
	}

	function startSnapshotTimer() {
		if (snapshotTimer || snapshotIntervalMs === 0) return;
		snapshotTimer = setIntervalTimer(flushSnapshot, snapshotIntervalMs);
		if (snapshotTimer.unref) snapshotTimer.unref();
	}

	const generations = new Map();
	// The generation a room without movers here had when it was last read,
	// oldest first. An outdated one costs the next read another round trip.
	const seen = new Map();
	const admissions = new Map();
	let clearEpoch = 0;

	// The first write obtains the primary clock and reserves a unique generation.
	// Renew before half a TTL passes. The anchor outlives every acknowledged
	// generation write, without another expiry command on the hot path.
	function snapshotCommand(topic) {
		const hash = hashKey(topic);
		const state = erasureStateKey(hash);
		const current = generations.get(topic);
		const started = monotonicNow();
		const elapsed = current && started - current.sampled;
		if (current && elapsed >= 0 && elapsed < cursorTtlMs / 2) {
			return { command: ['hset', current.key], ts: current.now + Math.floor(elapsed) };
		}
		if (current && elapsed >= 0 && elapsed < cursorTtlMs) {
			return { command: [evalCachedName(redis, SNAPSHOT_SCRIPT), 3, hash, state, current.key, ERASE_FIELD, cursorTtl], started };
		}
		const prepare = evalCachedName(redis, PREPARE_SNAPSHOT);
		const proposal = Buffer.from(randomBytes(16)).toString('base64url');
		if (!state) return { command: [prepare, 1, hash, cursorTtl, proposal], started, prepare: true };
		// Concurrent reservations must not share a proposal. A delayed second
		// command must never reselect a generation that already expired.
		if (current) generations.delete(topic);
		const key = generationKey(hash, proposal);
		return { command: [prepare, 3, hash, state, key, cursorTtl], started, prepare: true };
	}

	// Answers whether every row of the command is stored, which a prepared
	// write knows only once its second command has answered.
	function observeSnapshot(topic, reply, command, started) {
		if (command[0] === 'hset') return true;
		if (disposed) return false;
		const current = generations.get(topic);
		if (!Array.isArray(reply)) {
			if (current?.key === command[4]) generations.delete(topic);
			return reply === (command.length - 7) / 2;
		}
		const [written, token, now, nonce] = reply;
		const hash = hashKey(topic), key = token ? generationKey(hash, token) : null;
		const sampled = monotonicNow();
		// Reject reservations that waited beyond the minimum erasure lifetime
		// before issuing a write, even if a different worker has a shorter TTL.
		if (!written && sampled - started >= 1000) return false;
		if (!current || current.key === key || current.key === command[4]) {
			if (!key || sampled - started >= cursorTtlMs / 2) generations.delete(topic);
			else if (activeTopics.has(topic)) generations.set(topic, { key, sampled, now });
		}
		if (written) return true;
		// Charge the whole reservation round trip to the one-second window.
		const issued = now - Math.ceil(Math.max(0, sampled - started));
		const first = command[1] === 1 ? 5 : 6;
		return retrySnapshot(topic, key, command, first, nonce ? nonce + '.' + issued : issued);
	}

	async function retrySnapshot(topic, key, command, first, issued = '') {
		// A peer reserved or retired this generation first. Send only entries
		// still owned by this worker, through the original receipt check.
		const entries = [];
		for (let i = first; i < command.length; i += 2) {
			const field = command[i], submitted = parseSnapshot(command[i + 1]);
			const entry = localEntry ? localEntry(topic, field) : submitted;
			if (!entry || entry.removing || entry.activation !== submitted.activation) continue;
			entries.push(field, JSON.stringify({ user: entry.user, data: entry.data, activation: entry.activation, renew: entry.renew || undefined }));
		}
		if (!entries.length) return true;
		const hash = hashKey(topic);
		const keys = key ? [3, hash, erasureStateKey(hash), key] : [1, hash];
		const reply = await evalCached(redis, SNAPSHOT_SCRIPT, ...keys, ERASE_FIELD + issued, cursorTtl, ...entries);
		return (Array.isArray(reply) ? reply[0] : reply) === entries.length / 2;
	}

	// A JOIN is relayed before its row is written. An instance that starts to
	// listen in between and reads the room before the row exists has missed
	// both, so name these movers again once every reader finds the row.
	// A failed write (null) is already with the recovery, which starts over.
	function settleJoined(topic, joined, stored) {
		if (!joined || stored === null || disposed) return;
		const movers = [];
		for (const [key, activation] of joined) {
			const entry = localEntry(topic, key);
			if (!entry || entry.stored || entry.removing || entry.activation !== activation) continue;
			entry.stored = stored;
			movers.push([key, entry]);
		}
		if (!movers.length) return;
		if (!stored) retryRefused(topic, movers);
		// While the relay opens, the JOIN itself still waits and follows the row.
		else if (!subscriberParked) announce(topic, movers);
	}

	// The reservation ran out, or the write carried a mover whose erasure this
	// worker has yet to hear of. Its removal arrives before the next attempt.
	function retryRefused(topic, movers) {
		const timer = setTimer(() => {
			if (disposed) return;
			// The catch-up after a gap in the relay checks erasures itself.
			if (!relayOnline) { localRefreshNeeded = true; return; }
			for (const [key, entry] of movers) {
				if (!entry.stored && localEntry(topic, key) === entry) queueSnapshot(topic, key, entry.user, entry.data);
			}
		}, snapshotIntervalMs || 100);
		timer?.unref?.();
	}

	function snapshotFailed(error, release) {
		inputDropped('redis_failure', 'snapshot_write');
		admittedBreaker(b, release)?.failure(error);
		retryLocalRestore();
	}

	function reportCycleFailure(error, admission) {
		if (admission) {
			if (admission.failed) return;
			admission.failed = true;
		}
		snapshotFailed(error, admission?.release);
	}

	// A retired generation is a normal race, not a Redis outage. Confirm
	// the marker before treating WRONGTYPE as an expected refusal. The
	// receipt check filters erased movers even before their relay arrives.
	// Answers as observeSnapshot does, or null when it reported a failure.
	async function refusedSnapshot(topic, command, error, release, releaseOnRetire = true, admission = null) {
		generations.delete(topic);
		if (command[0] === 'hset' && error.message?.startsWith('WRONGTYPE')) {
			try {
				if (await evalCached(redis, REFRESH_RETIREMENT, 1, command[1], cursorTtl * 2)) {
					const stored = !disposed && activeTopics.has(topic) && await retrySnapshot(topic, command[1], command, 2);
					if (releaseOnRetire) release?.();
					return stored;
				}
			} catch { /* Report the original command refusal. */ }
		}
		if (admission) reportCycleFailure(error, admission);
		else snapshotFailed(error, release);
		return null;
	}

	// A topic's pending values stay in redisPending, merging the newest ones
	// until its previous write answers, even if the slot moves to a new owner.
	/** @type {Set<string>} hash keys with a snapshot write in flight */
	const writing = new Set();
	const snapshotOwners = new WeakMap();
	const writeSnapshots = coalescedByOwner(redis, {
		key: hashKey,
		commands(topic, out) {
			const entries = redisPending.get(topic);
			if (!entries) return;
			const key = hashKey(topic);
			if (writing.has(key)) return;
			redisPending.delete(topic);
			const { command, ts, started, prepare } = snapshotCommand(topic);
			const firstField = command.length;
			const activations = activationOf ? [] : null;
			let joined = null;
			for (const [field, entry] of entries) {
				try {
					command.push(field, encodeSnapshot(entry.user, entry.data, entry.activation, entry.renew, ts));
					activations?.push(entry.activation);
					if (entry.stored === false) (joined ??= []).push([field, entry.activation]);
				}
				catch { inputDropped('serialization_failed', 'snapshot_write'); }
			}
			if (command.length === firstField) return;
			writing.add(key);
			const sent = prepare ? command.slice(0, firstField) : command;
			snapshotOwners.set(sent, { topic, activations, firstField, started, command, joined, epoch: clearEpoch });
			out.push(sent);
			if (ts !== undefined) out.push(['expire', command[1], cursorTtl]);
		},
		currentCommand: activationOf ? sent => {
			if (sent[0] === 'expire') return true;
			const owner = snapshotOwners.get(sent);
			const { topic, activations, firstField, command, epoch } = owner;
			if (epoch !== clearEpoch) return false;
			if (owner.joined) owner.joined = owner.joined.filter(([field, activation]) => activationOf(topic, field) === activation);
			let kept = 0;
			for (let i = 0; i < activations.length; i++) {
				const index = firstField + i * 2;
				const field = command[index];
				const activation = activations[i];
				if (activationOf(topic, field) !== activation) continue;
				command[firstField + kept * 2] = field;
				command[firstField + kept * 2 + 1] = command[index + 1];
				activations[kept++] = activation;
			}
			command.length = firstField + kept * 2;
			activations.length = kept;
			return kept > 0;
		} : null,
		admit: b ? () => b.isHealthy : null,
		contextForPending() {
			if (disposed) return undefined;
			let releaseAdmission;
			try { releaseAdmission = guardBreaker(b); } catch { inputDropped('breaker_open', 'snapshot_write'); retryLocalRestore(); return undefined; }
			return { release: releaseAdmission, pending: 0, completed: false, failed: false };
		},
		onError(error, admission) {
			if (!error.message?.startsWith('WRONGTYPE')) reportCycleFailure(error, admission);
		},
		onSettled(commands, results, admission, rejectedError) {
			if (results === null) {
				reportCycleFailure(rejectedError ?? new Error('cursor snapshot write failed'), admission);
				for (let i = 0; i < commands.length; i++) {
					const owner = snapshotOwners.get(commands[i]);
					if (!owner || owner.epoch !== clearEpoch) continue;
					generations.delete(owner.topic);
					writing.delete(hashKey(owner.topic));
				}
				return;
			}
			for (let i = 0; i < commands.length; i++) {
				const result = results[i];
				const owner = snapshotOwners.get(commands[i]);
				if (!owner) {
					if (result?.[0]) reportCycleFailure(result[0], admission);
					continue;
				}
				if (owner.epoch !== clearEpoch) continue;
				const { topic, command, started, joined } = owner;
				let stored;
				if (result?.[0]?.message?.startsWith('WRONGTYPE')) {
					if (admission) admission.pending++;
					stored = refusedSnapshot(topic, command, result[0], admission?.release, false, admission).finally(() => {
						if (admission && --admission.pending === 0 && admission.completed) admission.release?.();
					});
				} else if (result?.[0]) {
					generations.delete(topic);
					reportCycleFailure(result[0], admission);
					stored = null;
				} else {
					stored = observeSnapshot(topic, result?.[1], command, started);
				}
				if (stored instanceof Promise) stored.then(all => {
					if (owner.epoch === clearEpoch) settleJoined(topic, joined, all);
				}).catch(error => reportCycleFailure(error, admission)).finally(() => {
					if (owner.epoch !== clearEpoch) return;
					writing.delete(hashKey(topic));
					if (redisPending.has(topic) && (!b || b.isHealthy)) flushSnapshot();
				});
				else {
					writing.delete(hashKey(topic));
					settleJoined(topic, joined, stored);
				}
			}
		},
		onComplete(write) {
			const admission = write.context;
			if (admission) admission.completed = true;
			if (write.total > 0 && write.error === null) admittedBreaker(b, admission?.release)?.success();
			// A flush that reached no owner returns the probe it was admitted with;
			// wait for any async WRONGTYPE checks before releasing it.
			if (!admission?.pending) admission?.release?.();
		}
	});

	function flushSnapshot() {
		if (disposed) return;
		if (redisPending.size === 0) return;
		let releaseAdmission;
		try { releaseAdmission = guardBreaker(b); } catch { inputDropped('breaker_open', 'snapshot_write'); redisPending = new Map(); retryLocalRestore(); return; }
		writeSnapshots(Array.from(redisPending.keys()), { release: releaseAdmission, pending: 0, completed: false, failed: false });
	}

	function queueSnapshot(topic, key, user, data, defer = false) {
		const entry = localEntry?.(topic, key);
		const activation = localEntry ? (entry?.removing ? undefined : entry?.activation) : activationOf?.(topic, key);
		const renew = entry?.renew || undefined;
		if (activationOf && activation === undefined) return;
		if (snapshotIntervalMs === 0 && !defer) {
			let release;
			try { release = guardBreaker(b); } catch { inputDropped('breaker_open', 'snapshot_write'); retryLocalRestore(); return; }
			try {
				const { command, ts, started, prepare } = snapshotCommand(topic);
				const joined = entry?.stored === false ? [[key, activation]] : null;
				let value;
				try { value = encodeSnapshot(user, data, activation, renew, ts); } catch { release(); inputDropped('serialization_failed', 'snapshot_write'); return; }
				command.push(key, value);
				const epoch = clearEpoch;
				const result = ts === undefined
					? redis[command[0]](...command.slice(1, prepare ? -2 : undefined)).then(reply => epoch === clearEpoch ? observeSnapshot(topic, reply, command, started) : false)
					: redis.pipeline().hset(command[1], key, value).expire(command[1], cursorTtl).exec().then(results => {
						const error = firstCommandError(results);
						if (error) throw error;
						return true;
					});
				const settled = result.then(stored => {
					admittedBreaker(b, release)?.success();
					if (epoch === clearEpoch) settleJoined(topic, joined, stored);
				}, async error => {
					if (epoch !== clearEpoch) { release(); return; }
					const stored = await refusedSnapshot(topic, command, error, release);
					if (epoch === clearEpoch) settleJoined(topic, joined, stored);
				});
				if (prepare) {
					// Keep immediate reads ordered behind both steps of the initial
					// write, as they are for a single pipelined warm write.
					admissions.set(topic, settled);
					settled.finally(() => { if (admissions.get(topic) === settled) admissions.delete(topic); });
				}
			} catch (err) {
				snapshotFailed(err, release);
			}
			return;
		}
		let topicPending = redisPending.get(topic);
		if (!topicPending) {
			topicPending = new Map();
			redisPending.set(topic, topicPending);
		}
		topicPending.set(key, { user, data, activation, renew, stored: entry?.stored });
	}

	function hashKey(topic) {
		return client.key('cursor:{' + topic + '}');
	}

	function relaySlot(topic, ownerKey) {
		let slot = relaySlots.get(topic);
		if (slot !== undefined) return slot;
	// A topic's slot is stable when Cluster moves its owner. The bounded cache
	// evicts in insertion order, so a hit does not update the eviction order.
		slot = keySlot(driverPrefix + (ownerKey ?? hashKey(topic)));
		if (relaySlots.size >= MAX_CURSOR_RELAY_SLOT_CACHE_TOPICS) relaySlots.delete(relaySlots.keys().next().value);
		relaySlots.set(topic, slot);
		return slot;
	}

	// Cluster broadcasts each PUBLISH to every node. Consecutive same-topic
	// moves in one turn can share the existing ordered BULK wire shape; peers
	// already process its entries exactly like consecutive UPDATEs.
	const maxMoveChars = Math.floor(Math.min(64 * 1024, validator?.maxBytes ?? 64 * 1024) / 3);
	let pendingMoves = null;
	let moveFlushQueued = false;

	// One breaker admission per relayed move or event in the message.
	function publishCluster(topic, message, releases) {
		if (!acceptRaw(message)) {
			inputDropped('invalid_raw', 'relay_send');
			for (const release of releases) release();
			return;
		}
		function failed(error) {
			for (const release of releases) {
				inputDropped('redis_failure', 'relay_send');
				admittedBreaker(b, release)?.failure(error);
			}
		}
		try {
			redis.sendCommand(new TopicPublish(channel, message, relaySlot(topic)))
				.then(() => { if (b) for (const release of releases) admittedBreaker(b, release)?.success(); }, failed);
		} catch (error) { failed(error); }
	}

	function flushClusterMoves() {
		const batch = pendingMoves;
		if (!batch) return;
		pendingMoves = null;
		const { topic, header, moves, releases } = batch;
		const message = moves.length === 1
			? header + ',"event":"update","payload":' + moves[0] + '}'
			: header + ',"event":"bulk","payload":[' + moves.join(',') + ']}';
		publishCluster(topic, message, releases);
	}

	function queueClusterMove(topic, json, release) {
		if (pendingMoves && (pendingMoves.topic !== topic || pendingMoves.chars + json.length + 1 > maxMoveChars)) flushClusterMoves();
		if (!pendingMoves) {
			const header = JSON.stringify({ instanceId, topic }).slice(0, -1);
			pendingMoves = { topic, header, chars: header.length + ',"event":"bulk","payload":[]}'.length, moves: [], releases: [] };
		}
		pendingMoves.moves.push(json);
		pendingMoves.releases.push(release);
		pendingMoves.chars += json.length + 1;
		if (pendingMoves.moves.length >= 64 || pendingMoves.chars >= maxMoveChars) flushClusterMoves();
		else if (!moveFlushQueued) {
			moveFlushQueued = true;
			microtask(() => { moveFlushQueued = false; flushClusterMoves(); });
		}
	}

	// Only relays waiting for the local subscriber are parked here. A writable
	// master can erase a cursor while that subscriber is still connecting.
	const parkedByTopic = new Map();

	function discardParked(topic, key) {
		const parked = parkedByTopic.get(topic);
		if (!parked) return;
		for (const entry of parked) {
			if (entry.event === EVENTS.BULK || entry.event === EVENTS.ROSTER) {
				const message = JSON.parse(entry.message);
				if (!Array.isArray(message.payload)) continue;
				const { payload } = message;
				message.payload = payload.filter(item => item?.key !== key);
				if (message.payload.length === payload.length) continue;
				if (message.payload.length) {
					// A roster names the activation of each member by its index.
					if (entry.event === EVENTS.ROSTER) message.activation = message.activation.filter((_, i) => payload[i]?.key !== key);
					entry.message = JSON.stringify(message);
					const bytes = Buffer.byteLength(entry.message);
					entry.queue.bytes += bytes - entry.bytes;
					entry.bytes = bytes;
					continue;
				}
			} else if (entry.key !== key) continue;
			entry.queue.entries.delete(entry);
			entry.queue.bytes -= entry.bytes;
			entry.message = null;
			parked.delete(entry);
		}
		if (!parked.size) parkedByTopic.delete(topic);
	}

	function parkRelay(topic, event, key, message, send) {
		const queue = subscriberParked;
		const bytes = Buffer.byteLength(message);
		if (queue.entries.size >= MAX_REDIS_QUEUED_COMMANDS || queue.bytes + bytes > 8 * 1024 * 1024) {
			inputDropped('queue_overflow', 'relay_send');
			return;
		}
		const entry = { topic, event, key, message, send, bytes, queue };
		queue.bytes += bytes;
		let parked = parkedByTopic.get(topic);
		if (!parked) parkedByTopic.set(topic, parked = new Set());
		parked.add(entry);
		queue.entries.add(entry);
	}

	function relay(topic, event, payload, activation = undefined) {
		const move = clustered && event === EVENTS.UPDATE && typeof payload?.key === 'string';
		let msg;
		try { msg = JSON.stringify(move ? payload : { instanceId, topic, event, payload, activation }); }
		catch { inputDropped('serialization_failed', 'relay_send'); return; }
		if (!acceptRaw(msg)) { inputDropped('invalid_raw', 'relay_send'); return; }
		const send = (msg) => {
			if (disposed) return;
			let release;
			try { release = guardBreaker(b); } catch { inputDropped('breaker_open', 'relay_send'); return; }
			if (clustered) {
				if (move) queueClusterMove(topic, msg, release);
				else {
					flushClusterMoves();
					publishCluster(topic, msg, [release]);
				}
			} else {
				try {
					redis.publish(channel, msg).then(() => admittedBreaker(b, release)?.success(), (error) => { inputDropped('redis_failure', 'relay_send'); admittedBreaker(b, release)?.failure(error); });
				} catch (error) {
					inputDropped('redis_failure', 'relay_send');
					admittedBreaker(b, release)?.failure(error);
				}
			}
		};
		if (subscriberParked) parkRelay(topic, event, payload?.key, msg, send);
		else send(msg);
	}

	/**
	 * Delete one cursor and tell the other instances, which stands even if Redis
	 * refuses the deletion. The caller has told the viewers here. A close,
	 * eviction, erasure or rejoin during the command has settled it already:
	 * `current` answers false and nothing is sent. Resolves whether the row is gone.
	 */
	async function broadcastRemove(topic, key, activation, current) {
		dropKeyPending(topic, key);
		const removed = await deleteCursor(topic, key, activation);
		if (!disposed && removed !== -1 && current()) {
			relay(topic, EVENTS.REMOVE, { key }, activation);
		}
		return removed !== null;
	}

	/** Resolves the script's answer, -1 for a newer activation, or null when Redis did not take the deletion. */
	async function deleteCursor(topic, key, activation) {
		let release;
		try { release = guardBreaker(b); } catch { inputDropped('breaker_open', 'remove'); return null; }
		try {
			let removed;
			const hash = hashKey(topic);
			let lane = generations.get(topic)?.key;
			for (let attempt = 0; attempt < 3; attempt++) {
				const keys = lane ? [2, hash, lane] : [1, hash];
				removed = await evalCached(redis, REMOVE_SNAPSHOT_SCRIPT, ...keys, key, activation);
				if (typeof removed !== 'string') break;
				lane = generationKey(hash, removed);
			}
			if (typeof removed === 'string') throw new Error('Cursor generation changed during removal');
			invalidateRead?.(topic);
			admittedBreaker(b, release)?.success();
			return Number(removed);
		} catch (err) {
			inputDropped('redis_failure', 'remove');
			admittedBreaker(b, release)?.failure(err);
			return null;
		}
	}

	/** The pending-snapshot map for a topic, or undefined. Read by list(). */
	function getTopicPending(topic) {
		return redisPending.get(topic);
	}

	/** Drop a topic's entire pending-snapshot bucket (topic teardown). */
	function dropTopicPending(topic) {
		redisPending.delete(topic);
		admissions.delete(topic);
		generations.delete(topic);
	}

	/** Drop one key's pending snapshot, removing the bucket when it empties. */
	function dropKeyPending(topic, key) {
		discardParked(topic, key);
		const topicPending = redisPending.get(topic);
		if (topicPending) {
			topicPending.delete(key);
			if (topicPending.size === 0) redisPending.delete(topic);
		}
	}

	// Like the erasure scan, always try to complete a pending deletion.
	// It has no breaker admission and cannot settle another caller's probe.
	async function eraseKey(topic, key, subject, userId, selected) {
		if (clustered) flushClusterMoves();
		if (erasureApplies(topic, key, selected.activation)) discardParked(topic, key);
		const eraseId = randomUuid();
		const message = JSON.stringify({ instanceId, topic, event: EVENTS.REMOVE, payload: { key }, eraseId });
		// The subscriber may confirm a committed removal even if the command
		// connection loses its reply. Either confirmation wakes local observers once.
		const pending = { topic, key, timer: null, delivered: false };
		erasureEchoes.set(eraseId, pending);
		try {
			const hash = hashKey(topic), stateKey = erasureStateKey(hash);
			let lane = generations.get(topic)?.key;
			generations.delete(topic);
			let reply;
			for (let attempt = 0; attempt < 3; attempt++) {
				const keys = stateKey ? lane ? [3, hash, stateKey, lane] : [2, hash, stateKey] : [1, hash];
				reply = await evalCached(redis, ERASE_SCRIPT, ...keys,
					key, ERASE_FIELD + key, subject, selected.observed ?? '', selected.receipt ?? '',
					JSON.stringify(userId), selected.local ? '1' : '0', cursorTtl, channel, message, eraseId, String(selected.activation ?? ''));
				if (!Array.isArray(reply) || reply[0] !== -2) break;
				lane = generationKey(hash, reply[1]);
			}
			const result = Array.isArray(reply) ? Number(reply[0]) : Number(reply);
			finishErasure(eraseId, result === 1, Array.isArray(reply) ? reply[1] : undefined);
			return result;
		} catch {
			if (erasureEchoes.has(eraseId)) {
				// Keep a bounded window for a subscriber acknowledgement after a lost reply.
				if (unconfirmedEchoes.size >= MAX_REDIS_QUEUED_COMMANDS) {
					finishErasure(unconfirmedEchoes.values().next().value, false);
				}
				unconfirmedEchoes.add(eraseId);
				pending.timer = setTimer(() => finishErasure(eraseId, false), Math.min(cursorTtlMs, 30_000));
				pending.timer?.unref?.();
			}
			inputDropped('redis_failure', 'remove');
			return pending.delivered ? 1 : -1;
		}
	}

	// Issue publications synchronously before a rejoin can send its next frame.
	// Each Cluster pipeline has one owner slot, even while the slot map moves.
	async function publishRemovals(slot, messages) {
		const replies = [];
		for (let i = 0; i < messages.length; i += 256) {
			const batch = messages.slice(i, i + 256);
			const pipe = batch.length > 1 ? redis.pipeline() : null;
			if (pipe && (!clustered || typeof pipe.sendCommand === 'function')) {
				for (const { ownerKey, message } of batch) {
					if (clustered) pipe.sendCommand(new TopicPublish(channel, message, slot, driverPrefix + ownerKey));
					else pipe.publish(channel, message);
				}
				replies.push(pipe.exec().then(firstCommandError, error => error));
			} else {
				for (const { message } of batch) {
					const result = clustered ? redis.sendCommand(new TopicPublish(channel, message, slot)) : redis.publish(channel, message);
					replies.push(result.then(() => null, error => error));
				}
			}
		}
		return (await Promise.all(replies)).find(Boolean);
	}

	/**
	 * Remove the owned (topic, cursor key) pairs. Discard parked moves and
	 * publish REMOVE before execMultiSlot waits behind the client budget
	 * so a later join cannot overtake it. A queued HDEL
	 * skips if the key rejoined under a newer activation. Returns false when
	 * Redis did not take an HDEL; a refused REMOVE publish still reaches the
	 * breaker but does not undo the erasure (other instances age the entry out).
	 */
	async function removeEntriesBatch(rows, release) {
		if (clustered) flushClusterMoves();
		const hdelCommands = [];
		const initialActivations = activationOf ? new Map() : null;
		const publishes = new Map();
		for (const [topic, key] of rows) {
			discardParked(topic, key);
			const ownerKey = hashKey(topic);
			const lane = generations.get(topic)?.key;
			const keys = lane ? [2, ownerKey, lane] : [1, ownerKey];
			const hdel = [evalCachedName(redis, REMOVE_SNAPSHOT_SCRIPT), ...keys, key, activationOf?.(topic, key) ?? ''];
			if (initialActivations) initialActivations.set(hdel, { topic, key, activation: activationOf(topic, key) });
			hdelCommands.push(hdel);
			const msg = JSON.stringify({ instanceId, topic, event: EVENTS.REMOVE, payload: { key } });
			if (acceptRaw(msg)) {
				const slot = clustered ? relaySlot(topic, ownerKey) : 0;
				let group = publishes.get(slot);
				if (!group) publishes.set(slot, group = []);
				group.push({ ownerKey, message: msg });
			} else inputDropped('invalid_raw', 'relay_send');
		}
		const published = Promise.all(Array.from(publishes, ([slot, group]) =>
			publishRemovals(slot, group).catch(error => error))).then(errors => errors.find(Boolean));

		const currentCommand = initialActivations ? command => {
			const { topic, key, activation } = initialActivations.get(command);
			const current = activationOf(topic, key);
			return current === undefined || current === activation;
		} : null;
		let results;
		let hdelError = null;
		try {
			results = await execMultiSlot(redis, hdelCommands, currentCommand);
			const retries = [];
			for (let i = 0; i < results.length; i++) {
				const token = results[i]?.[1];
				if (typeof token !== 'string') continue;
				const command = hdelCommands[i];
				command.splice(1, command[1] + 1, 2, command[2], generationKey(command[2], token));
				retries.push(command);
			}
			if (retries.length) {
				const retried = await execMultiSlot(redis, retries, currentCommand);
				hdelError = firstCommandError(retried);
				if (retried.some(row => typeof row?.[1] === 'string')) hdelError = new Error('Cursor generation changed during removal');
			}
		} catch (err) {
			hdelError = err;
		}
		hdelError ||= firstCommandError(results);
		for (const [topic] of rows) invalidateRead?.(topic);
		const publishError = await published;
		const err = hdelError || publishError;
		if (err) { inputDropped('redis_failure', 'remove'); admittedBreaker(b, release)?.failure(err); }
		else admittedBreaker(b, release)?.success();
		return !hdelError;
	}

	/** Swap in a fresh pending map (tracker clear()). The old map is dropped. */
	function resetPending() {
		clearEpoch++;
		admissions.clear();
		writing.clear();
		generations.clear();
		seen.clear();
		redisPending = new Map();
		for (const parked of parkedByTopic.values()) {
			for (const entry of parked) {
				entry.message = null;
				entry.queue.entries.delete(entry);
				entry.queue.bytes -= entry.bytes;
			}
			parked.clear();
		}
		parkedByTopic.clear();
	}

	/** Terminal teardown (tracker destroy()): stop timers, quit the subscriber. */
	function dispose() {
		admissions.clear();
		for (const pending of erasureEchoes.values()) clearTimer(pending.timer);
		erasureEchoes.clear();
		unconfirmedEchoes.clear();
		flushClusterMoves();
		relaySlots?.clear();
		for (const parked of parkedByTopic.values()) {
			for (const entry of parked) {
				entry.message = null;
				entry.queue.entries.delete(entry);
				entry.queue.bytes -= entry.bytes;
			}
			parked.clear();
		}
		parkedByTopic.clear();
		if (subscriberParked) {
			subscriberParked.entries.clear();
			subscriberParked.bytes = 0;
			subscriberParked = null;
		}
		disposed = true;
		generations.clear();
		seen.clear();
		sweepTopics.stop();
		writeSnapshots.stop();
		if (recoveryTimer !== null) clearTimer(recoveryTimer);
		recoveryTimer = null;
		if (subscribeRetryTimer !== null) clearTimer(subscribeRetryTimer);
		subscribeRetryTimer = null;
		if (cleanupTimer) clearIntervalTimer(cleanupTimer);
		cleanupTimer = null;
		if (snapshotTimer) clearIntervalTimer(snapshotTimer);
		snapshotTimer = null;
		if (subscriber) {
			const sub = subscriber;
			subscriber = null;
			closeConnection(sub);
		}
		activePlatform = null;
	}

	return {
		forgetGeneration,
		readTopic,
		validateRoster,
		ensureSubscriber,
		startCleanupTimer,
		startSnapshotTimer,
		stopCleanupTimer,
		flushSnapshot,
		queueSnapshot,
		hashKey,
		relay,
		broadcastRemove,
		getTopicPending,
		platform: () => activePlatform,
		readEpoch: () => relayOnline && !disposed ? recoveryGeneration : null,
		pendingAdmission(topic) { return admissions.get(topic); },
		dropTopicPending,
		dropKeyPending,
		eraseKey,
		removeEntriesBatch,
		removeKeysBatch(topics, key, release) { return removeEntriesBatch(topics.map(topic => [topic, key]), release); },
		resetPending,
		dispose
	};
}
