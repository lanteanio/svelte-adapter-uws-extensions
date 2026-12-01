/**
 * Redis I/O subsystem for the Redis-backed cursor tracker: the cross-instance
 * pub/sub relay + the coalesced HSET snapshot store + the stale-entry cleanup
 * + the cursor-hash key builder. Owns the swap-and-drain pending-snapshot map,
 * the subscriber connection, and the cleanup/snapshot interval timers.
 *
 * SLOT-SENSITIVE. The cluster correctness invariants live here and MUST NOT be
 * altered: hashKey `cursor:{topic}` braces colocate one topic onto one slot;
 * the multi-slot batches go through execMultiSlot or coalescedByOwner (NEVER a
 * raw redis.pipeline(), which silently no-ops other-node commands); the one
 * single-slot pipeline in queueSnapshot is the legacy per-flush path (same
 * hashKey hset+expire); a single global pub/sub channel, no ssubscribe.
 *
 * @module svelte-adapter-uws-extensions/redis/cursor/redis-io
 */

import Redis from 'ioredis';
import { MAX_REDIS_QUEUED_COMMANDS } from '../../shared/caps.js';
import { randomUuid, microtask, wallEpoch, setIntervalTimer, clearIntervalTimer, setTimer, clearTimer } from '../../shared/runtime.js';
import { evalCached, evalCachedName } from '../../shared/eval-cached.js';
import { CLEANUP_SCRIPT } from '../../shared/scripts.js';
import { execMultiSlot, firstCommandError, coalescedByOwner, isCluster, keySlot } from '../../shared/cluster.js';
import { guardBreaker } from '../../shared/breaker-admission.js';
import { ERASE_FIELD, ERASE_SCRIPT } from './erase.js';
import { EVENTS } from './events.js';
import { EXTENSIONS_ERROR_IDS } from '../../error-registry.js';
import { emitRegisteredFailure } from '../../shared/diagnostic.js';
import { createInputDropReporter } from '../../shared/input-drops.js';
import { openSubscriber, SUBSCRIBER_RESTORING, SUBSCRIBER_RESTORED } from '../../shared/redis-subscriber.js';

// The actual command is an ordinary global-channel PUBLISH. Giving it the
// topic's slot keeps Cluster's usual routing and reconnection handling while
// sending consecutive moves through the same master. No Lua runs per frame.
class TopicPublish extends Redis.Command {
	constructor(channel, message, routeKey) {
		super('publish', [channel, message]);
		this.routeKey = routeKey;
	}
	getSlot() {
		return keySlot(this.routeKey);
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
 *   onMessage: (parsed: any, platform: any) => void, queueRemove: Function, activationOf?: Function, erasureApplies: Function,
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
	activationOf,
	restoreLocal,
	watchedTopics,
	recoverTopic,
	onMessage,
	erasureApplies,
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
		if (delivered && activePlatform && erasureApplies(pending.topic, pending.key, activation)) queueRemove(pending.topic, pending.key, activePlatform);
	}

	const cleanupInterval = Math.max(cursorTtlMs, 10000);
	const hashKeyPrefix = client.key('cursor:{');
	const clustered = isCluster(redis);
	const driverPrefix = redis.options?.keyPrefix ?? '';

	/**
	 * Coalesced HSET writes. Latest-wins per (topic, key). Drained on the
	 * `snapshotIntervalMs` timer into a single `pipe.hset(topic, f1, v1, ...)`
	 * per topic per tick. The broadcast/relay path queues entries here but
	 * does not await the write.
	 * @type {Map<string, Map<string, { user: any, data: any, activation: number }>>}
	 */
	let redisPending = new Map();

	/** @type {import('ioredis').Redis | null} */
	let subscriber = null;
	/** @type {import('svelte-adapter-uws').Platform | null} */
	let activePlatform = null;
	let subscriberReady = null;
	/** @type {Array<{ topic: string, event: string, key: any, message: string | null, publish: (msg: string) => void }> | null} */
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

	function catchUp() {
		if (recoveryRunning) return recoveryRunning;
		if (!recoveryNeeded || !relayOnline || disposed || !activePlatform) return Promise.resolve();
		const generation = recoveryGeneration;
		const topicList = [...new Set([...activeTopics, ...watchedTopics()])];
		if (topicList.length === 0) { recoveryNeeded = false; return Promise.resolve(); }
		const run = (async () => {
			const commands = topicList.map((topic) => ['hgetall', hashKey(topic)]);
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
				const cursors = mergeRoster(topic, results[i][1], activePlatform);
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
		const commands = topicList.map(topic => ['hgetall', hashKey(topic)]);
		try { guardBreaker(b); } catch { inputDropped('breaker_open', 'catch_up'); return false; }
		let results;
		try {
			results = await execMultiSlot(redis, commands);
			const error = firstCommandError(results);
			if (error) throw error;
			b?.success();
		} catch (error) { inputDropped('redis_failure', 'catch_up'); b?.failure(error); return false; }
		if (disposed || generation !== recoveryGeneration || !relayOnline) return false;
		for (let i = 0; i < topicList.length; i++) mergeRoster(topicList[i], results[i][1], activePlatform);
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
			if (!validator.acceptRaw(message)) { inputDropped('invalid_raw', 'relay_receive'); return; }
			let parsed;
			try { parsed = JSON.parse(message); } catch { inputDropped('invalid_json', 'relay_receive'); return; }
			try {
				if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) { inputDropped('invalid_envelope', 'relay_receive'); return; }
				if (parsed.instanceId === instanceId) {
					if (parsed.event === EVENTS.REMOVE && typeof parsed.eraseId === 'string') finishErasure(parsed.eraseId, true, parsed.activation);
					return;
				}
				if (!validator.acceptEnvelope(parsed.topic, parsed.event)) { inputDropped('invalid_envelope', 'relay_receive'); return; }
				if (!activePlatform) return;
				onMessage(parsed, activePlatform);
			} catch {
				inputDropped('delivery_failed', 'relay_receive');
			}
		});
		const parkedQueue = [];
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
				for (let i = 0; i < parkedQueue.length; i++) {
					const entry = parkedQueue[i];
					if (entry.message === null) continue;
					const parked = parkedByTopic.get(entry.topic);
					if (parked) {
						parked.delete(entry);
						if (!parked.size) parkedByTopic.delete(entry.topic);
					}
					try { entry.publish(entry.message); } catch {}
				}
			} finally {
				parkedQueue.length = 0;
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
			if (activeTopics.has(topic)) out.push([evalCachedName(redis, CLEANUP_SCRIPT), 1, hashKey(topic), wallEpoch(), cursorTtlMs]);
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
	const writeSnapshots = coalescedByOwner(redis, {
		key: hashKey,
		commands(topic, out) {
			const entries = redisPending.get(topic);
			if (!entries) return;
			const key = hashKey(topic);
			if (writing.has(key)) return;
			redisPending.delete(topic);
			// One exact wall-clock stamp per write: the readers on every instance
			// judge liveness against it, and a pending value is current until
			// it is written.
			const ts = wallEpoch();
			const args = [];
			for (const [field, entry] of entries) {
				try { args.push(field, JSON.stringify({ user: entry.user, data: entry.data, activation: entry.activation, ts })); }
				catch { inputDropped('serialization_failed', 'snapshot_write'); }
			}
			if (args.length === 0) return;
			writing.add(key);
			out.push(['hset', key, ...args], ['expire', key, cursorTtl]);
		},
		// A write that waited for its owner skips while the breaker is not
		// healthy; the next flush decides on the values it left pending.
		admit: b ? () => b.isHealthy : null,
		onError(err) { inputDropped('redis_failure', 'snapshot_write'); b?.failure(err); retryLocalRestore(); },
		onSettled(commands) {
			for (const command of commands) if (command[0] === 'hset') writing.delete(command[1]);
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
		const activation = activationOf?.(topic, key);
		if (snapshotIntervalMs === 0) {
			let release;
			try { release = guardBreaker(b); } catch { inputDropped('breaker_open', 'snapshot_write'); retryLocalRestore(); return; }
			let value;
			try { value = JSON.stringify({ user, data, activation, ts: wallEpoch() }); } catch { release(); inputDropped('serialization_failed', 'snapshot_write'); return; }
			try {
				const pipe = redis.pipeline();
				pipe.hset(hashKey(topic), key, value);
				pipe.expire(hashKey(topic), cursorTtl);
				pipe.exec().then(settleSnapshot, (err) => { inputDropped('redis_failure', 'snapshot_write'); b?.failure(err); retryLocalRestore(); });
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
		topicPending.set(key, { user, data, activation });
	}

	// A snapshot write fails when Redis refuses any of its commands, not only
	// when the batch is rejected.
	function settleSnapshot(results) {
		const err = firstCommandError(results);
		if (err) { inputDropped('redis_failure', 'snapshot_write'); b?.failure(err); retryLocalRestore(); }
		else b?.success();
	}

	function hashKey(topic) {
		return client.key('cursor:{' + topic + '}');
	}

	// Cluster broadcasts each PUBLISH to every node. Consecutive same-topic
	// moves in one turn can share the existing ordered BULK wire shape; peers
	// already process its entries exactly like consecutive UPDATEs.
	const maxMoveChars = Math.floor(Math.min(64 * 1024, validator?.maxBytes ?? 64 * 1024) / 3);
	let pendingMoves = null;
	let moveFlushQueued = false;

	function publishCluster(topic, message, count) {
		function failed(error) {
			for (let i = 0; i < count; i++) {
				inputDropped('redis_failure', 'relay_send');
				b?.failure(error);
			}
		}
		try {
			redis.sendCommand(new TopicPublish(channel, message, driverPrefix + hashKey(topic)))
				.then(() => { if (b) for (let i = 0; i < count; i++) b.success(); }, failed);
		} catch (error) { failed(error); }
	}

	function flushClusterMoves() {
		const batch = pendingMoves;
		if (!batch) return;
		pendingMoves = null;
		const { topic, header, moves, releases } = batch;
		if (disposed) {
			for (const release of releases) release();
			return;
		}
		const message = moves.length === 1
			? header + ',"event":"update","payload":' + moves[0] + '}'
			: header + ',"event":"bulk","payload":[' + moves.join(',') + ']}';
		publishCluster(topic, message, moves.length);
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
			entry.message = null;
			parked.delete(entry);
		}
		if (!parked.size) parkedByTopic.delete(topic);
	}

	function parkRelay(topic, event, key, message, publish) {
		const entry = { topic, event, key, message, publish };
		let parked = parkedByTopic.get(topic);
		if (!parked) parkedByTopic.set(topic, parked = new Set());
		parked.add(entry);
		subscriberParked.push(entry);
	}

	function relay(topic, event, payload, activation = undefined) {
		const move = clustered && event === EVENTS.UPDATE && typeof payload?.key === 'string';
		let msg;
		try { msg = JSON.stringify(move ? payload : { instanceId, topic, event, payload, activation }); }
		catch { inputDropped('serialization_failed', 'relay_send'); return; }
		const publish = (msg) => {
			if (disposed) return;
			let release;
			try { release = guardBreaker(b); } catch { inputDropped('breaker_open', 'relay_send'); return; }
			if (clustered) {
				if (move) queueClusterMove(topic, msg, release);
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
		if (subscriberParked) parkRelay(topic, event, payload?.key, msg, publish);
		else publish(msg);
	}

	async function broadcastRemove(topic, key, platform) {
		discardParked(topic, key);
		try { guardBreaker(b); } catch { inputDropped('breaker_open', 'remove'); return false; }

		try {
			await redis.hdel(hashKey(topic), key);
			b?.success();
		} catch (err) {
			inputDropped('redis_failure', 'remove');
			b?.failure(err);
			return false;
		}

		// Drop any pending snapshot write for this key so we do not
		// resurrect a removed cursor on the next snapshot tick.
		const topicPending = redisPending.get(topic);
		if (topicPending) {
			topicPending.delete(key);
			if (topicPending.size === 0) redisPending.delete(topic);
		}

		discardParked(topic, key);
		queueRemove(topic, key, platform);
		relay(topic, EVENTS.REMOVE, { key });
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
			const reply = await evalCached(redis, ERASE_SCRIPT, 1, hashKey(topic),
				key, ERASE_FIELD + key, subject, selected.observed ?? '', selected.receipt ?? '',
				userId, selected.local ? '1' : '0', String(wallEpoch()), cursorTtl, channel, message, eraseId, String(selected.activation ?? ''));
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

	/**
	 * Remove the owned (topic, cursor key) pairs in one multi-slot batch:
	 * an HDEL of the key from each topic hash plus the REMOVE publish.
	 * On Cluster, REMOVE rides the same ordered per-topic publish path right
	 * away so a later join or move on that topic cannot overtake it while
	 * execMultiSlot waits behind the shared client budget, and a queued HDEL
	 * skips if the key rejoined under a newer activation. Returns false when
	 * Redis did not take an HDEL; a refused REMOVE publish still reaches the
	 * breaker but does not undo the erasure (other instances age the entry out).
	 */
	async function removeEntriesBatch(rows) {
		if (clustered) {
			flushClusterMoves();
			const hdelCommands = [];
			const initialActivations = activationOf ? new WeakMap() : null;
			const publishPromises = [];
			for (const [t, key] of rows) {
				discardParked(t, key);
				const ownerKey = hashKey(t);
				const msg = JSON.stringify({ instanceId, topic: t, event: EVENTS.REMOVE, payload: { key } });
				const hdel = ['hdel', ownerKey, key];
				if (initialActivations) initialActivations.set(hdel, { topic: t, key, activation: activationOf(t, key) });
				hdelCommands.push(hdel);
				try {
					publishPromises.push(
						Promise.resolve(redis.sendCommand(new TopicPublish(channel, msg, driverPrefix + ownerKey)))
							.then(() => null, error => error)
					);
				} catch (error) {
					publishPromises.push(Promise.resolve(error));
				}
			}
			const currentCommand = initialActivations
				? (command) => {
					const expected = initialActivations.get(command);
					if (!expected) return true;
					const current = activationOf(expected.topic, expected.key);
					return current === undefined || current === expected.activation;
				}
				: null;
			let results;
			let hdelThrew = null;
			try {
				results = await execMultiSlot(redis, hdelCommands, currentCommand);
			} catch (err) {
				hdelThrew = err;
			}
			const publishErrors = await Promise.all(publishPromises);
			const err = hdelThrew || firstCommandError(results) || publishErrors.find(Boolean) || null;
			if (err) { inputDropped('redis_failure', 'remove'); b?.failure(err); }
			else b?.success();
			if (hdelThrew) return false;
			for (let i = 0; i < results.length; i++) {
				if (results[i] && results[i][0]) return false;
			}
			return true;
		}
		const commands = [];
		for (const [t, key] of rows) {
			discardParked(t, key);
			const ownerKey = hashKey(t);
			const msg = JSON.stringify({ instanceId, topic: t, event: EVENTS.REMOVE, payload: { key } });
			commands.push(['hdel', ownerKey, key]);
			commands.push(['publish', channel, msg]);
		}
		let results;
		try {
			results = await execMultiSlot(redis, commands);
		} catch (err) {
			inputDropped('redis_failure', 'remove');
			b?.failure(err);
			return false;
		}
		const err = firstCommandError(results);
		if (err) { inputDropped('redis_failure', 'remove'); b?.failure(err); }
		else b?.success();
		for (let i = 0; i < results.length; i += 2) {
			if (results[i] && results[i][0]) return false;
		}
		return true;
	}

	/** Swap in a fresh pending map (tracker clear()). The old map is dropped. */
	function resetPending() {
		redisPending = new Map();
		for (const parked of parkedByTopic.values()) {
			for (const entry of parked) entry.message = null;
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
		for (const parked of parkedByTopic.values()) {
			for (const entry of parked) entry.message = null;
			parked.clear();
		}
		parkedByTopic.clear();
		if (subscriberParked) {
			for (const entry of subscriberParked) entry.message = null;
			subscriberParked.length = 0;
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
