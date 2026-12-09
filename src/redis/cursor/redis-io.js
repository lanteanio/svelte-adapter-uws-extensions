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
 * snapshots execute on one hash key; a single global pub/sub channel, no ssubscribe.
 *
 * @module svelte-adapter-uws-extensions/redis/cursor/redis-io
 */

import { ROSTER_FRAME_BYTES } from './renewals.js';
import Redis from 'ioredis';
import { MAX_CURSOR_RELAY_SLOT_CACHE_TOPICS, MAX_REDIS_QUEUED_COMMANDS } from '../../shared/caps.js';
import { randomUuid, microtask, setIntervalTimer, clearIntervalTimer, setTimer, clearTimer } from '../../shared/runtime.js';
import { evalCached, evalCachedName } from '../../shared/eval-cached.js';
import { CLEANUP_SCRIPT, READ_REDIS_NOW } from '../../shared/scripts.js';
import { execMultiSlot, firstCommandError, coalescedByOwner, isCluster, keySlot } from '../../shared/cluster.js';
import { guardBreaker } from '../../shared/breaker-admission.js';
import { ERASE_FIELD, ERASE_SCRIPT, REMOVE_SNAPSHOT_SCRIPT, SNAPSHOT_SCRIPT, erasureStateKey } from './erase.js';
import { EVENTS } from './events.js';
import { EXTENSIONS_ERROR_IDS } from '../../error-registry.js';
import { emitRegisteredFailure } from '../../shared/diagnostic.js';
import { createInputDropReporter } from '../../shared/input-drops.js';
import { openSubscriber, SUBSCRIBER_RESTORING, SUBSCRIBER_RESTORED } from '../../shared/redis-subscriber.js';

// The actual command is an ordinary global-channel PUBLISH. Giving it the
// topic's slot keeps Cluster's usual routing and reconnection handling while
// sending consecutive moves through the same master. No Lua runs per frame.
class TopicPublish extends Redis.Command {
	constructor(channel, message, routeSlot, routeKey = undefined) {
		super('publish', [channel, message]);
		this.routeSlot = routeSlot;
		this.routeKey = routeKey;
	}
	// ioredis uses getKeys for a pipeline and getSlot for a single command.
	getKeys() {
		return this.routeKey === undefined ? super.getKeys() : [this.routeKey];
	}
	getSlot() {
		return this.routeSlot;
	}
}

// Backoff for reopening a relay subscription that could not open.
const SUBSCRIBE_RETRY_MIN_MS = 1000;
const SUBSCRIBE_RETRY_MAX_MS = 30000;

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
 *   onMessage: (parsed: any, platform: any) => void, queueRemove: Function, rememberErasure: Function, localEntry?: Function, invalidateConfirmations?: Function, activationOf?: Function, erasureApplies: Function,
 *   inUse: () => boolean, inputDropped?: (reason: string, stage: string) => void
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
	invalidateConfirmations,
	activationOf,
	localEntry,
	restoreLocal,
	watchedTopics,
	recoverTopic,
	onMessage,
	erasureApplies,
	rememberErasure,
	queueRemove,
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
	/** @type {import('svelte-adapter-uws').Platform | null} */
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

	function rosterCommands(topics) {
		const time = evalCachedName(redis, READ_REDIS_NOW);
		return topics.flatMap(topic => {
			const key = hashKey(topic);
			return [['hgetall', key], [time, 1, key]];
		});
	}

	function catchUp() {
		if (recoveryRunning) return recoveryRunning;
		if (!recoveryNeeded || !relayOnline || disposed || !activePlatform) return Promise.resolve();
		const generation = recoveryGeneration;
		const topicList = [...new Set([...activeTopics, ...watchedTopics()])];
		if (topicList.length === 0) { recoveryNeeded = false; return Promise.resolve(); }
		const run = (async () => {
			const commands = rosterCommands(topicList);
			try { guardBreaker(b); } catch { inputDropped('breaker_open', 'catch_up'); return; }
			let results;
			try {
				results = await execMultiSlot(redis, commands);
				const error = firstCommandError(results);
				if (error) throw error;
				b?.success();
			} catch (error) { inputDropped('redis_failure', 'catch_up'); b?.failure(error); return; }
			if (disposed || !activePlatform || generation !== recoveryGeneration || !relayOnline) return;
			if (localRefreshNeeded) {
				localRefreshNeeded = false;
				restoreLocal(activePlatform);
			}
			for (let i = 0; i < topicList.length; i++) {
				const topic = topicList[i];
				const cursors = mergeRoster(topic, results[2 * i][1], activePlatform, results[2 * i + 1][1]);
				recoverTopic(topic, cursors, activePlatform);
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
		const commands = rosterCommands(topicList);
		try { guardBreaker(b); } catch { inputDropped('breaker_open', 'catch_up'); return false; }
		let results;
		try {
			results = await execMultiSlot(redis, commands);
			const error = firstCommandError(results);
			if (error) throw error;
			b?.success();
		} catch (error) { inputDropped('redis_failure', 'catch_up'); b?.failure(error); return false; }
		if (disposed || generation !== recoveryGeneration || !relayOnline) return false;
		for (let i = 0; i < topicList.length; i++) mergeRoster(topicList[i], results[2 * i][1], activePlatform, results[2 * i + 1][1]);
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
		sub.on(SUBSCRIBER_RESTORING, () => {
			invalidateConfirmations?.();
			relayOnline = false;
			recoveryNeeded = true;
			recoveryGeneration++;
			// Keep the TTL-bounded live roster: the hash can lag the relay or
			// disappear on restart, so a gap is not evidence that users left.
		});
		sub.on(SUBSCRIBER_RESTORED, () => {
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
			sub.quit().catch(() => sub.disconnect());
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
			if (activeTopics.has(topic)) out.push([evalCachedName(redis, CLEANUP_SCRIPT), 1, hashKey(topic), cursorTtlMs]);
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

	// A topic's pending values stay in redisPending, merging the newest ones,
	// until a write for its owner starts and takes them. A topic also waits for
	// its previous write to answer, so a write still on its way to an owner the
	// slot has left never lands after a newer one.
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
			const stateKey = erasureStateKey(key);
			const firstField = stateKey ? 6 : 5;
			const command = stateKey
				? [evalCachedName(redis, SNAPSHOT_SCRIPT), 2, key, stateKey, ERASE_FIELD, cursorTtl]
				: [evalCachedName(redis, SNAPSHOT_SCRIPT), 1, key, ERASE_FIELD, cursorTtl];
			const activations = activationOf ? [] : null;
			for (const [field, entry] of entries) {
				try {
					command.push(field, JSON.stringify({ user: entry.user, data: entry.data, activation: entry.activation, renew: entry.renew }));
					activations?.push(entry.activation);
				}
				catch { inputDropped('serialization_failed', 'snapshot_write'); }
			}
			if (command.length === firstField) return;
			writing.add(key);
			if (activations) snapshotOwners.set(command, { topic, activations, firstField });
			out.push(command);
		},
		currentCommand: activationOf ? command => {
			const { topic, activations, firstField } = snapshotOwners.get(command);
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
		// A write that waited for its owner skips while the breaker is not
		// healthy; the next flush decides on the values it left pending.
		admit: b ? () => b.isHealthy : null,
		onError(err) { inputDropped('redis_failure', 'snapshot_write'); b?.failure(err); retryLocalRestore(); },
		onSettled(commands) {
			for (const command of commands) writing.delete(command[2]);
		},
		onComplete(write) {
			if (write.total > 0 && write.error === null) b?.success();
			// A flush that reached no owner returns the probe it was admitted with.
			write.context?.();
		}
	});

	function flushSnapshot() {
		if (disposed) return;
		if (redisPending.size === 0) return;
		let releaseAdmission;
		try { releaseAdmission = guardBreaker(b); } catch { inputDropped('breaker_open', 'snapshot_write'); redisPending = new Map(); retryLocalRestore(); return; }
		writeSnapshots(Array.from(redisPending.keys()), releaseAdmission);
	}

	function queueSnapshot(topic, key, user, data) {
		const entry = localEntry?.(topic, key);
		const activation = localEntry ? (entry?.removing ? undefined : entry?.activation) : activationOf?.(topic, key);
		const renew = entry?.renew || undefined;
		if (activationOf && activation === undefined) return;
		if (snapshotIntervalMs === 0) {
			let release;
			try { release = guardBreaker(b); } catch { inputDropped('breaker_open', 'snapshot_write'); retryLocalRestore(); return; }
			let value;
			try { value = JSON.stringify({ user, data, activation, renew }); } catch { release(); inputDropped('serialization_failed', 'snapshot_write'); return; }
			try {
				const hash = hashKey(topic), stateKey = erasureStateKey(hash);
				const keys = stateKey ? [2, hash, stateKey] : [1, hash];
				evalCached(redis, SNAPSHOT_SCRIPT, ...keys, ERASE_FIELD, cursorTtl, key, value)
					.then(() => b?.success(), (err) => { inputDropped('redis_failure', 'snapshot_write'); b?.failure(err); retryLocalRestore(); });
			} catch (err) {
				inputDropped('redis_failure', 'snapshot_write');
				b?.failure(err);
				retryLocalRestore();
			}
			return;
		}
		let topicPending = redisPending.get(topic);
		if (!topicPending) {
			topicPending = new Map();
			redisPending.set(topic, topicPending);
		}
		topicPending.set(key, { user, data, activation, renew });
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

	function publishCluster(topic, message, count) {
		if (!acceptRaw(message)) { inputDropped('invalid_raw', 'relay_send'); return; }
		function failed(error) {
			for (let i = 0; i < count; i++) {
				inputDropped('redis_failure', 'relay_send');
				b?.failure(error);
			}
		}
		try {
			redis.sendCommand(new TopicPublish(channel, message, relaySlot(topic)))
				.then(() => { if (b) for (let i = 0; i < count; i++) b.success(); }, failed);
		} catch (error) { failed(error); }
	}

	function flushClusterMoves() {
		const batch = pendingMoves;
		if (!batch) return;
		pendingMoves = null;
		const { topic, header, moves } = batch;
		const message = moves.length === 1
			? header + ',"event":"update","payload":' + moves[0] + '}'
			: header + ',"event":"bulk","payload":[' + moves.join(',') + ']}';
		publishCluster(topic, message, moves.length);
	}

	function queueClusterMove(topic, json) {
		if (pendingMoves && (pendingMoves.topic !== topic || pendingMoves.chars + json.length + 1 > maxMoveChars)) flushClusterMoves();
		if (!pendingMoves) {
			const header = JSON.stringify({ instanceId, topic }).slice(0, -1);
			pendingMoves = { topic, header, chars: header.length + ',"event":"bulk","payload":[]}'.length, moves: [] };
		}
		pendingMoves.moves.push(json);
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
			if (entry.event === EVENTS.BULK) {
				const message = JSON.parse(entry.message);
				if (!Array.isArray(message.payload)) continue;
				const remaining = message.payload.filter(move => move?.key !== key);
				if (remaining.length === message.payload.length) continue;
				if (remaining.length) {
					message.payload = remaining;
					entry.message = JSON.stringify(message);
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
			try { guardBreaker(b); } catch { inputDropped('breaker_open', 'relay_send'); return; }
			if (clustered) {
				if (move) queueClusterMove(topic, msg);
				else {
					flushClusterMoves();
					publishCluster(topic, msg, 1);
				}
			} else {
				try {
					redis.publish(channel, msg).then(() => b?.success(), (error) => { inputDropped('redis_failure', 'relay_send'); b?.failure(error); });
				} catch (error) {
					inputDropped('redis_failure', 'relay_send');
					b?.failure(error);
				}
			}
		};
		if (subscriberParked) parkRelay(topic, event, payload?.key, msg, send);
		else send(msg);
	}

	async function broadcastRemove(topic, key, platform, activation = undefined) {
		dropKeyPending(topic, key);
		try { guardBreaker(b); } catch { inputDropped('breaker_open', 'remove'); return false; }

		let removed;
		try {
			removed = await evalCached(redis, REMOVE_SNAPSHOT_SCRIPT, 1, hashKey(topic), key, activation ?? '');
			b?.success();
		} catch (err) {
			inputDropped('redis_failure', 'remove');
			b?.failure(err);
			return false;
		}

		if (disposed || Number(removed) === -1 || activationOf?.(topic, key) > activation) return true;
		queueRemove(topic, key, platform);
		relay(topic, EVENTS.REMOVE, { key }, activation);
		return true;
	}

	/** The pending-snapshot map for a topic, or undefined. Read by list(). */
	function getTopicPending(topic) {
		return redisPending.get(topic);
	}

	/** Drop a topic's entire pending-snapshot bucket (topic teardown). */
	function dropTopicPending(topic) {
		redisPending.delete(topic);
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
			const keys = stateKey ? [2, hash, stateKey] : [1, hash];
			const reply = await evalCached(redis, ERASE_SCRIPT, ...keys,
				key, ERASE_FIELD + key, subject, selected.observed ?? '', selected.receipt ?? '',
				userId, selected.local ? '1' : '0', cursorTtl, channel, message, eraseId, String(selected.activation ?? ''));
			const result = Array.isArray(reply) ? Number(reply[0]) : Number(reply);
			finishErasure(eraseId, result === 1, Array.isArray(reply) ? reply[1] : undefined);
			b?.success();
			return result;
		} catch (error) {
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
			b?.failure(error);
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
	async function removeEntriesBatch(rows) {
		if (clustered) flushClusterMoves();
		const hdelCommands = [];
		const initialActivations = activationOf ? new Map() : null;
		const publishes = new Map();
		for (const [topic, key] of rows) {
			discardParked(topic, key);
			const ownerKey = hashKey(topic);
			const hdel = ['hdel', ownerKey, key];
			if (initialActivations) initialActivations.set(hdel, { topic, activation: activationOf(topic, key) });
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
			const { topic, activation } = initialActivations.get(command);
			const current = activationOf(topic, command[2]);
			return current === undefined || current === activation;
		} : null;
		let results;
		let hdelError = null;
		try {
			results = await execMultiSlot(redis, hdelCommands, currentCommand);
		} catch (err) {
			hdelError = err;
		}
		hdelError ||= firstCommandError(results);
		const publishError = await published;
		const err = hdelError || publishError;
		if (err) { inputDropped('redis_failure', 'remove'); b?.failure(err); }
		else b?.success();
		return !hdelError;
	}

	/** Swap in a fresh pending map (tracker clear()). The old map is dropped. */
	function resetPending() {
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
			sub.quit().catch(() => sub.disconnect());
		}
		activePlatform = null;
	}

	return {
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
		dropTopicPending,
		dropKeyPending,
		eraseKey,
		removeEntriesBatch,
		removeKeysBatch(topics, key) { return removeEntriesBatch(topics.map(topic => [topic, key])); },
		resetPending,
		dispose
	};
}
