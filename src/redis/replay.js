/**
 * Redis-backed replay buffer for svelte-adapter-uws.
 *
 * Same API as the core createReplay plugin, but stores messages in Redis
 * sorted sets so they survive restarts and are shared across instances.
 *
 * Pass `storage: 'stream'` to dispatch to the Redis Streams backend
 * (XADD/XRANGE) instead. Both backends share the seq counter shape
 * but use different buf-key prefixes so they can coexist.
 *
 * Storage layout per topic (default sorted-set backend):
 *   - Key `{prefix}replay:seq:{topic}` - INCR counter for sequence numbers
 *   - Key `{prefix}replay:buf:{topic}` - sorted set (score = seq, member = JSON payload)
 *   - Key `{prefix}replay:epoch:{topic}` - epoch of the current seq space (random)
 *   - Key `{prefix}replay:used:{topic}` - last publish time, for `maxTopics`
 *
 * The topic is wrapped in a Redis hash tag (the literal braces around the
 * topic) so every key for one topic shares a hash slot. That keeps the
 * multi-key publish eval and the per-topic UNLINK on a single slot under
 * Redis Cluster while leaving the key string unchanged in behavior on a
 * standalone server. The topic registry that enforces `maxTopics` has its
 * own slot and is written only when a topic is created, cleared or evicted
 * (see _replay-topics.js).
 *
 * @module svelte-adapter-uws-extensions/redis/replay
 */

import { needsClusterTag, clusterTag } from '../shared/cluster.js';
import { keepClientCommandDataOutOfErrors } from '../shared/command-errors.js';
import { createStreamReplay } from './replay-stream.js';
import { MAX_REPLAY_EPOCH_CACHE_TOPICS } from '../shared/caps.js';
import { createLruMap } from '../shared/lru-map.js';
import { ScriptWrite, evalWrite } from '../shared/script-write.js';
import { trackWriteShutdown } from '../shared/redis-lifecycle.js';
import { createReplayTopics, parseMaxTopics, CREATED_EPOCH } from './_replay-topics.js';
import { ReplicationTimeoutError, ReplayStorageError, ReplaySerializationError, parseReplayOptions, createResumeHook, sharedReplayOwner } from '../shared/replay-helpers.js';
import { createReplicatedWriter, REPLICATION_CAPACITY } from '../shared/replicated-writer.js';
import { CALLER_FLOOR, CHECK_SEQUENCE, ALLOCATE_SEQUENCE, OPENED, openSequence, SERVER_NOW, STAMP_REPLAY } from './_replay-sequence.js';
import { features, publishSeq, assertPublishNames, publishedSeq, numberedReplayOptions } from '../shared/replay-sequence.js';
import { replayPublisher, reportedFanout, storageOutcome } from '../shared/replay-outcome.js';
export { features };
import { createReplayReads } from './_replay-read.js';
import { withBreaker } from '../shared/breaker.js';
import { serveReplay, recordResumeEpoch } from '../shared/replay-gate.js';
import { markReplayPlatform } from '../shared/topic-generation.js';
import { decodeSortedSetMember, replayHasHole, replayLost, replayGap, replayFrom, replayForeign } from '../shared/replay-envelope.js';
import { sendReplay } from '../shared/send-burst.js';
import { clearOldTopic, eraseReplayUser } from './_replay-maintenance.js';
import { userIdExtractor } from '../shared/forget-identity.js';
import { SHARED_TOPIC_NS } from '../shared/tenant-topic.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { emitRegisteredFailure, firstReportInProcess } from '../shared/diagnostic.js';
import { createInputDropReporter } from '../shared/input-drops.js';
import { UNSEQUENCED_PUBLISH } from '../shared/sequence-authority.js';
import { defineOptions, describeArgument, describeValue, option } from '../shared/options.js';
export { ReplicationTimeoutError, ReplayStorageError, ReplaySerializationError };

/** A mode or ordering refusal returns its name in place of a number. */
const wroteSeq = reply => typeof reply?.[0] === 'number';
export { migrateReplayToStream } from './replay-migrate.js';

/**
 * @typedef {Object} RedisReplayOptions
 * @property {number} [size=1000] - Messages kept per topic; the stream store can hold some more
 * @property {number} [ttlSeconds=0] - TTL in seconds for replay keys (0 = no expiry)
 * @property {'replicated'} [durability] - Opt into per-publish replication signalling. Each write goes out with `WAIT minReplicas replicationTimeoutMs` behind it in one pipeline on a connection of the store's own; reports an indeterminate outcome and skips the local broadcast when fewer than `minReplicas` replicas ack.
 * @property {number} [minReplicas=1] - Minimum replicas that must ack before publish is considered durable. Required when `durability: 'replicated'`.
 * @property {number} [replicationTimeoutMs=1000] - Per-publish replication timeout in milliseconds. `0` disables the Redis WAIT timeout; the replication connection still gives up `replicationTimeoutMs` plus 5000 ms after a write.
 * @property {number} [maxDataBytes=262144] - Positive-integer byte cap on one JSON-encoded payload, shared by sorted-set and stream storage.
 * @property {number} [maxTopics=100] - Max topics holding replay state in this key prefix, across every instance sharing it. Creating a topic past the cap deletes the events of the least recently used one (publishes, clearTopic and reads count as use), which goes on with its number and epoch for a day.
 */

/**
 * @typedef {Object} RedisReplayBuffer
 * @property {typeof features} features - Capabilities of this buffer.
 * @property {(platform: import('#adapter').Platform, topic: string, event: string, data?: unknown, options?: { seq?: number | bigint } | null) => Promise<import('#adapter/plugins/replay').ReplayPublishOutcome>} publish
 * @property {(topic: string) => Promise<number>} seq
 * @property {(topic: string, lastSeenSeq: number) => Promise<{truncated: boolean, missingFrom: number | null}>} gap
 * @property {(topic: string, since: number, epoch?: number | null) => Promise<Array<{seq: number, topic: string, event: string, data: unknown}> | null>} since
 * @property {(topic: string, sinceSeq: number, epoch?: number | null) => Promise<{events: Array<{seq: number, topic: string, event: string, data: unknown}>, seq: number, epoch: number, complete: boolean}>} read
 * @property {(ws: any, topic: string, sinceSeq: number, platform: import('#adapter').Platform, reqId?: string | number, epoch?: number | null) => Promise<number | undefined>} replay
 * @property {() => Promise<void>} clear
 * @property {(topic: string) => Promise<void>} clearTopic
 * @property {(topic: string) => Promise<number>} currentEpoch - Stored or newly drawn vacant generation; changes on reset
 * @property {(topic: string) => number} cachedEpoch - Synchronous best-effort read of the generation from the in-process cache (0 until observed)
 */

/**
 * Lua script for atomic publish: increment seq, store message, trim buffer.
 *
 * KEYS[1] = seq key
 * KEYS[2] = buf key (sorted set)
 * KEYS[3] = epoch key
 * KEYS[4] = use stamp key
 * ARGV[1] = event
 * ARGV[2] = data (JSON-encoded)
 * ARGV[3] = maxSize
 * ARGV[4] = ttl (seconds, 0 = no expiry)
 * ARGV[5] = random draw for the epoch of a fresh seq space
 *
 * Returns the sequence, epoch and an optional creation marker.
 *
 * The stored member is a VERSIONED envelope `{"v":1,"seq":N,"event":..,"data":..}`.
 * The topic is NOT stored: it is the per-topic buffer key, so writing it into
 * every member is a redundant value the reader recovers from the key. The `seq`
 * stays in the member (it is the read authority) and equals the ZSET score by
 * construction. `v` lets a future format change be a self-describing migration;
 * an absent `v` on a legacy member reads as v1.
 *
 * A missing seq key means a brand-new topic, one that was dropped, or one gone
 * for longer than its record. A dropped topic goes on with the number and epoch
 * of its record. Otherwise the numbering restarts at 1, and the topic takes a
 * new epoch in the same atomic script: an opaque random value,
 * different from the epoch still stored for the topic if any. A resuming
 * client holding an earlier epoch then mismatches and re-reads instead of
 * trusting an offset into the restarted numbering. A stale buffer left in the slot is
 * dropped so its entries cannot pass for the new numbering. The use stamp read
 * by `maxTopics` eviction is the server's time, so instance clocks do not
 * matter. With `ttlSeconds > 0`, the entries and the use stamp share a deadline, and the
 * other three keys expire a day later.
 */
const WRITE_EVENT = `
pcall(redis.replicate_commands)
local seqKey = KEYS[1]
local bufKey = KEYS[2]
local epochKey = KEYS[3]
local usedKey = KEYS[4]
local stateKey = KEYS[5]
local event = ARGV[1]
local data = ARGV[2]
local maxSize = tonumber(ARGV[3])
local ttl = tonumber(ARGV[4])
local drawn = tonumber(ARGV[5])
if maxSize == nil or ttl == nil or drawn == nil then
  return redis.error_reply('REPLAY_PUBLISH: maxSize/ttl/epoch must be numeric')
end
${CALLER_FLOOR}
${CHECK_SEQUENCE}
${openSequence(CREATED_EPOCH)}${ALLOCATE_SEQUENCE}
-- Lua cjson rounds large numbers when re-encoding them. Keep the validated
-- decimal seq text verbatim for the entire supported wire range.
local payload = '{"v":1,"seq":' .. seqText .. ',"event":' .. cjson.encode(event) .. ',"data":' .. data .. '}'
redis.call('zadd', bufKey, seqText, payload)
`;
const RETAIN_EVENT = `local count = redis.call('zcard', bufKey)
if count > maxSize then
  local last = count - maxSize - 1
  if given ~= '' then
    local removed = redis.call('zrange', bufKey, last, last, 'WITHSCORES')[2]
    local currentFloor = floor and tonumber(floor) or (seqNum - 1)
    if tonumber(removed) > currentFloor then redis.call('set', stateKey, 'f:' .. removed, 'KEEPTTL') end
  end
  redis.call('zremrangebyrank', bufKey, 0, last)
elseif count == 1 and floor and current and current ~= '0' then
  -- The buffer had expired: everything before this event is gone.
  redis.call('set', stateKey, 'f:' .. current, 'KEEPTTL')
end

${SERVER_NOW}${STAMP_REPLAY}
return {seqNum, redis.call('get', epochKey) or '0', ${OPENED}}
`;
const PUBLISH_SCRIPT = `${WRITE_EVENT}
local function maintain()
${RETAIN_EVENT}
end
local ok, result = pcall(maintain)
if ok then return result end
-- The append already completed inside this atomic script. No live frame has
-- been sent. Preserve this distinction even when a retention command fails.
return {seqNum, '0', 'retention', tostring(result), ${OPENED}}
`;




const validateOptions = defineOptions({
	renamedTtl: true,
	factory: 'createReplay',
	label: 'redis replay',
	types: 'RedisReplayOptions in redis/replay.d.ts'
}, {
	storage: option.known,
	size: option.known,
	maxTopics: option.known,
	ttlSeconds: option.known,
	durability: option.known,
	minReplicas: option.known,
	replicationTimeoutMs: option.known,
	idempotencyTtl: option.known,
	localFanoutOnStorageFailure: option.known,
	maxDataBytes: option.known,
	forgetUserId: option.known,
	forgetTenantId: option.known,
	breaker: option.collaborator,
	metrics: option.collaborator
});

/**
 * Create a Redis-backed replay buffer.
 *
 * @param {import('./index.js').RedisClient} client
 * @param {RedisReplayOptions} [options]
 * @returns {RedisReplayBuffer}
 */
export function createReplay(client, options = {}) {
	keepClientCommandDataOutOfErrors(client);
	options = validateOptions(options);
	if (options.storage !== undefined && options.storage !== 'sortedset' && options.storage !== 'stream') {
		throw new Error(`redis replay: storage must be 'sortedset' or 'stream', got ${describeValue(options.storage)}`);
	}
	if (options.forgetUserId !== undefined && typeof options.forgetUserId !== 'function') {
		throw new Error('redis replay: forgetUserId must be a function ({ topic, event, data }) => userId');
	}
	if (options.storage === 'stream') {
		return createStreamReplay(client, options);
	}
	// Right-to-erasure: a buffered event payload is app-defined; when set this maps
	// an event to its authoring userId so `live.forget` drops the user's buffered
	// events at purge time (per-topic buffers are bounded, so a scan is cheap).
	const forgetUserId = userIdExtractor('redis replay', options.forgetUserId);
	const { forgetTenantId } = options;
	const sharedOwner = sharedReplayOwner('redis replay', options.forgetUserId, forgetTenantId);
	// Refuse a shared event no purge could attribute. A purge reads the stored
	// JSON, so this check does too.
	function checkSharedOwner(platform, topic, event, payload, given) {
		if (!sharedOwner || !topic.startsWith(SHARED_TOPIC_NS)) return;
		try { sharedOwner({ topic, event, data: JSON.parse(payload) }); }
		catch (error) { throw losses.refuse(platform, topic, given, error); }
	}

	const { maxSize, ttl, replicated, minReplicas, replicationTimeoutMs, maxDataBytes, localFanoutOnStorageFailure } =
		parseReplayOptions('redis replay', options);
	const maxTopics = parseMaxTopics('redis replay', options.maxTopics);
	if (ttl === 0 && !forgetUserId && firstReportInProcess(EXTENSIONS_ERROR_IDS.REDIS_REPLAY_RETENTION_UNBOUNDED)) {
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REDIS_REPLAY_RETENTION_UNBOUNDED);
	}

	const redis = client.redis;
	trackWriteShutdown(redis);
	const tagRequired = needsClusterTag(client);

	const b = options.breaker;
	const m = options.metrics;
	const mt = m?.mapTopic || (() => 'all');
	const mPublishes = m?.counter('replay_publishes_total', 'Messages published to replay buffer', ['topic']);
	const mEvictions = m?.counter('replay_topic_evictions_total', 'Topics evicted past maxTopics with their replay history');
	const mReplayed = m?.counter('replay_messages_replayed_total', 'Messages replayed to clients', ['topic']);
	const mTruncations = m?.counter('replay_truncations_total', 'Truncation events detected', ['topic']);
	const mResumeTopicOverflows = m?.counter(
		'replay_resume_topic_overflows_total',
		'Resume frames whose topic set exceeded MAX_RESUME_TOPICS'
	);
	const mCorruptions = m?.counter('replay_corruptions_total', 'Stored replay entries dropped as corrupt or an unknown envelope version', ['topic']);
	const inputDropped = createInputDropReporter(m, 'replay', EXTENSIONS_ERROR_IDS.REDIS_REPLAY_INPUT_DROPPED);
	const mReplications = replicated ? m?.counter('replay_replications_total', 'Publishes confirmed replicated within timeout') : null;
	const mReplicationTimeouts = replicated ? m?.counter('replay_replication_timeouts_total', 'Publishes that did not reach minReplicas within timeout') : null;
	const mStorageFallbacks = localFanoutOnStorageFailure
		? m?.counter('replay_storage_fallbacks_total', 'Publishes that fell back to local fanout when storage failed', ['topic'])
		: null;
	// Under `replicated` each write goes out with its WAIT in one pipeline on a
	// connection of the store's own (see shared/replicated-writer.js).
	const writer = replicated
		? createReplicatedWriter(client, { minReplicas, timeoutMs: replicationTimeoutMs })
		: null;

	function seqKey(topic) {
		return client.key('replay:seq:{' + clusterTag(topic, tagRequired) + '}');
	}

	function bufKey(topic) {
		return client.key('replay:buf:{' + clusterTag(topic, tagRequired) + '}');
	}

	// Per-topic seq-space epoch. Wrapped in the SAME hash tag as seq:/buf:
	// so every key for one topic co-locates on one slot (the publish eval
	// touches all of them; cluster requires a shared slot). Its value is an
	// opaque random draw made when the seq space is created, carrying no time
	// and no count, so the key may expire: a forgotten topic draws again.
	function epochKey(topic) {
		return client.key('replay:epoch:{' + clusterTag(topic, tagRequired) + '}');
	}

	// Last publish time, read by `maxTopics` eviction (see _replay-topics.js).
	function usedKey(topic) {
		return client.key('replay:used:{' + clusterTag(topic, tagRequired) + '}');
	}

	// The generation of the topic while it has no seq space (VACANT_EPOCH),
	// adopted by the seq space its next publish creates.
	function vacantKey(topic) {
		return client.key('replay:vacant:{' + clusterTag(topic, tagRequired) + '}');
	}

	// Last epoch this process observed for a topic, so a synchronous caller (the
	// subscribe-ack carrier, which cannot await Redis) can read a recent value.
	// Read-through populated by currentEpoch and refreshed by clearTopic; a topic
	// not yet seen reads as the baseline 0.
	/** @type {Map<string, number>} */
	const epochCache = createLruMap(MAX_REPLAY_EPOCH_CACHE_TOPICS);
	function epochCacheSet(topic, epoch) {
		epochCache.set(topic, epoch);
	}

	const topics = createReplayTopics(client, {
		maxTopics,
		ttl,
		breaker: b,
		onEvicted: () => mEvictions?.inc(),
		onSeeded: (count) => {
			if (count > maxTopics && firstReportInProcess(EXTENSIONS_ERROR_IDS.REDIS_REPLAY_TOPICS_OVER_CAP)) {
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REDIS_REPLAY_TOPICS_OVER_CAP, { attributes: { topics: count, maxTopics } });
			}
		}
	});

	const losses = topics.losses(epochCache);
	const { currentEpoch, currentEpochs, currentSeq, readGeneration, readStamped } = createReplayReads({
		redis, topics, epochCache, ttl, b, bufKey, outdated: losses.outdated
	});

	function decodeMembers(topic, raw) {
		const result = [];
		for (let i = 0; i < raw.length; i++) {
			const decoded = decodeSortedSetMember(raw[i], topic);
			if (decoded === null) { mCorruptions?.inc({ topic: mt(topic) }); inputDropped('corrupt_entry', 'decode'); continue; }
			result.push(decoded);
		}
		return result;
	}

	// Latch so the storage-fallback degradation warns ONCE per tracker, not per
	// event: under a sustained outage the per-publish volume would spam the log,
	// and that volume is already the replay_storage_fallbacks_total metric. The
	// one warn carries the first degraded publish's requestId as a correlation
	// anchor; the raw topic is deliberately omitted (it can embed user ids - the
	// metric carries the sanitized topic label).
	let warnedStorageFallback = false;

	async function replayGranted(ws, topic, sinceSeq, send, reqId, epoch, event, platform, preAuthorized) {
		// Same input gate as `since()`: malformed sinceSeq would
		// return the entire buffer via `sinceSeq + 1 <= 0`. Emit a
		// bare `end` marker so the wire protocol shape is preserved.
		if (!Number.isInteger(sinceSeq) || sinceSeq < 0) {
			send('end', { reqId: reqId ?? undefined });
			return;
		}
		clusterTag(topic, tagRequired);
		const read = await withBreaker(b, () => readGeneration(topic, replayFrom(sinceSeq, event), epoch, false));
		recordResumeEpoch(preAuthorized, platform, topic, read.epoch);
		if (read.stale || read.lost) {
			// The cursor belongs to a sequence that restarted since it was
			// read: replaying the new one from its offset would splice a
			// foreign history onto the client's view, so report the gap.
			mTruncations?.inc({ topic: mt(topic) });
			send('rehydrate', reqId == null ? { epoch: read.epoch } : { reqId, epoch: read.epoch });
			return undefined;
		}

		const missed = decodeMembers(topic, read.raw);
		const currentSeq = read.seq;
		const corrupt = missed.length !== read.raw.length;
		const foreign = replayForeign(missed, sinceSeq, currentSeq, event);
		const truncated = foreign || (read.floor !== null
			? sinceSeq < read.floor || sinceSeq > currentSeq || corrupt
			: (epoch != null && sinceSeq > currentSeq) || replayHasHole(missed, sinceSeq, currentSeq));
		if (truncated) mTruncations?.inc({ topic: mt(topic) });
		const sent = sendReplay(platform, ws, send, reqId, missed, truncated);
		if (sent > 0) mReplayed?.inc({ topic: mt(topic) }, sent);
		if (sent < missed.length) return undefined;
		// Covered watermark for the adapter's recovery barrier: the highest seq
		// this gap-fill actually delivered (ZRANGEBYSCORE is ascending, so the
		// last valid decode is the highest). Everything at or below it is
		// already on the wire, so the barrier can dedup its held live frames
		// exactly instead of falling back to the pre-window floor. A corrupt
		// newest entry lowers the watermark to the last seq actually SENT, so
		// a held live frame carrying the corrupt entry's seq flushes and fills
		// the hole rather than being wrongly skipped.
		if (missed.length > 0) return missed[missed.length - 1].seq;
		if (sinceSeq === 0) return 0;
		// Empty gap-fill: the client's claim of being current at sinceSeq is
		// wire input, trusted only when the seq counter confirms the store
		// ever issued that seq. An offset above the counter (corrupt client
		// state, or a failover to a lagging replica regressing the counter
		// with the epoch unchanged) resolves undefined instead, so the
		// adapter falls back to its conservative pre-window floor and an
		// in-window publish is delivered at-least-once rather than silently
		// skipped. Not clamped to the counter: an in-window publish can bump
		// the counter to the held frame's own seq before this read, so a
		// clamped watermark could still swallow that frame.
		return currentSeq >= sinceSeq && !foreign ? sinceSeq : undefined;
	}

	const tracker = {
		get features() { return features; },
		sharedParticipantKeys: sharedOwner !== null,
		tellsLostEvents: true,
		destroy() { losses.stop(); topics.destroy(); writer?.destroy(); },
		async publish(platform, topic, event, data, options) {
			const given = publishSeq(options);
			assertPublishNames(topic, event);
			const seqArg = given === undefined ? '' : String(given);
			const sk = seqKey(topic);
			const bk = bufKey(topic);
			const ek = epochKey(topic);
			const uk = usedKey(topic);

			// Serialize BEFORE entering the storage try-block. A JSON.stringify
			// throw (BigInt, circular reference, etc.) is a caller-input bug,
			// not a transient storage failure, and must not trigger the
			// localFanoutOnStorageFailure fallback - that would silently
			// degrade the durability contract on payloads the user thought
			// were being persisted.
			let payload;
			try {
				payload = JSON.stringify(data ?? null);
				if (payload === undefined) throw new TypeError(`replay: data has no JSON representation (${typeof data})`);
			} catch (err) {
				throw losses.refuse(platform, topic, given, new ReplaySerializationError('publish', err));
			}
			// Same bound the Postgres buffer applies. An unbounded entry feeds
			// memory growth in the sorted set and the read-back amplification
			// of replay(); a cap on one backend and not the other is not a
			// contract, it is a difference in which deployment falls over.
			if (Buffer.byteLength(payload) > maxDataBytes) {
				throw losses.refuse(platform, topic, given, new ReplaySerializationError('publish', new Error(`redis replay: data exceeds maxDataBytes (${maxDataBytes} bytes)`)));
			}
			checkSharedOwner(platform, topic, event, payload, given);

			const publish = replayPublisher(platform);
			markReplayPlatform(platform);
			let seq;
			const write = new ScriptWrite();
			/** @type {import('../shared/replicated-writer.js').ReplicatedOutcome | null} */
			let replication = null;
			try {
				// Send every append in call order. Only the script knows whether
				// this is the first event of a new generation.
				const drawn = topics.appendEpoch();
				if (writer) {
					replication = await writer.run(b, PUBLISH_SCRIPT, [sk, bk, ek, uk, vacantKey(topic)], [event, payload, maxSize, ttl, drawn, seqArg], wroteSeq, write);
					seq = replication.reply;
				} else {
					seq = await withBreaker(b, () =>
						evalWrite(redis, write, PUBLISH_SCRIPT, 5, sk, bk, ek, uk, vacantKey(topic), event, payload, maxSize, ttl, drawn, seqArg)
					);
				}
			} catch (err) {
				// Neither append script has a command after its ZADD or XADD that
				// can fail it, so an error reply means the event was not stored.
				const rejected = write.failedUnapplied(err);
				if (!rejected) topics.remember(topic);
				if (!rejected || !localFanoutOnStorageFailure || err?.code === REPLICATION_CAPACITY) return losses.report(platform, topic, given, storageOutcome(err, rejected));
				mStorageFallbacks?.inc({ topic: mt(topic) });
				if (!warnedStorageFallback) {
					warnedStorageFallback = true;
					emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REDIS_REPLAY_STORAGE_FALLBACK, {
						error: err,
						// Each key embeds the topic; cut them should the error repeat one.
						redact: [sk, bk, ek, uk, topic],
						attributes: platform?.requestId ? { requestId: platform.requestId } : null
					});
				}
				return reportedFanout(losses, platform, publish, topic, event, data, UNSEQUENCED_PUBLISH, undefined, err, given);
			}
			const created = topics.opened(seq?.[2] === 'retention' ? seq[4] : seq?.[2]);
			const retentionError = Array.isArray(seq) && seq[2] === 'retention' ? new Error(seq[3]) : null;
			const epoch = Array.isArray(seq) ? seq[1] : null;
			seq = publishedSeq(seq, given);
			if (!Number.isSafeInteger(seq) || seq < 1) return losses.report(platform, topic, given, storageOutcome(new Error('Invalid Redis replay publish acknowledgement'), false));
			if (epoch != null) epochCache.set(topic, Number(epoch));
			mPublishes?.inc({ topic: mt(topic) });

			// A WAIT failure leaves the primary write intact. Never fall back
			// to an unsequenced delivery after this point.
			if (replication !== null) {
				try { writer.confirm(replication, mReplications, mReplicationTimeouts); }
				catch (error) {
					if (created) await topics.register(topic, null);
					return losses.report(platform, topic, given, { outcome: 'indeterminate', persisted: true, broadcasted: false, phase: 'storage', seq, error });
				}
			}
			if (retentionError) {
				if (created) await topics.register(topic);
				return losses.report(platform, topic, given, { outcome: 'retention-failed', persisted: true, broadcasted: false, phase: 'retention', seq, error: retentionError });
			}
			const result = reportedFanout(losses, platform, publish, topic, event, data, numberedReplayOptions(seq, epoch), seq);
			return created ? topics.registerDelivery(topic, result) : result;
		},

		async seq(topic) {
			clusterTag(topic, tagRequired);
			return withBreaker(b, () => currentSeq(topic));
		},

		async gap(topic, lastSeenSeq) {
			if (!Number.isInteger(lastSeenSeq) || lastSeenSeq < 0) {
				throw new Error(`redis replay: lastSeenSeq must be a non-negative integer, got ${describeArgument(lastSeenSeq)}`);
			}
			if (lastSeenSeq === 0) return { truncated: false, missingFrom: null };

			clusterTag(topic, tagRequired);
			const read = await withBreaker(b, () => readGeneration(topic, lastSeenSeq, null, false, false, true));
			if (read.lost) return { truncated: true, missingFrom: lastSeenSeq + 1 };
			const first = decodeMembers(topic, read.raw);
			return replayGap(lastSeenSeq, read.seq, read.floor, first[0]?.seq, read.raw.length > first.length);
		},

		async since(topic, since, epoch) {
			// Reject malformed since values defensively. Negative since
			// would expand `since + 1` to <= 0 and ZRANGEBYSCORE would
			// return every entry in the buffer. Authorization is handled
			// upstream (checkSubscribe gate) for the replay() entrypoint
			// but since() is a direct caller API; this gate protects
			// against buggy host code that forwards client input
			// unchecked.
			const safe = Number.isSafeInteger(since) && since >= 0;
			if (!safe && (epoch == null || !Number.isInteger(since) || since < 0)) return [];
			// A cursor from another generation points into a sequence that no
			// longer exists: null is the gap answer, checked in the same read.
			if (epoch !== undefined && epoch !== null) {
				clusterTag(topic, tagRequired);
				const read = await withBreaker(b, () => readGeneration(topic, since, epoch, true));
				if (read.stale || read.lost) return null;
				if (!safe) return [];
				const events = decodeMembers(topic, read.raw);
				return replayLost(read, events, read.raw.length, since) ? null : events;
			}
			const bk = bufKey(topic);
			const raw = await withBreaker(b, () => readStamped(topic, 'zrangebyscore', bk, since + 1, '+inf'));
			return decodeMembers(topic, raw);
		},

		async read(topic, sinceSeq, epoch) {
			// One read answers the run, the counter and the generation together.
			// Every early answer is incomplete; with a generation the run is
			// complete when the buffer holds every seq after the cursor.
			const valid = Number.isSafeInteger(sinceSeq) && sinceSeq >= 0;
			clusterTag(topic, tagRequired);
			const read = await withBreaker(b, () => readGeneration(topic, valid ? sinceSeq : Number.MAX_SAFE_INTEGER, epoch, true, true));
			const answer = { events: [], seq: read.seq, epoch: read.epoch ?? 0, complete: false };
			if (!valid || sinceSeq > read.seq || read.stale || (read.lost && epoch != null)) return answer;
			answer.events = decodeMembers(topic, read.raw);
			answer.complete = !read.lost && (epoch != null || read.floor !== null) && !replayLost(read, answer.events, read.raw.length, sinceSeq);
			return answer;
		},

		replay(ws, topic, sinceSeq, platform, reqId, epoch, event, preAuthorized) {
			return serveReplay(ws, topic, platform, reqId, preAuthorized,
				(safeReqId, send) => replayGranted(ws, topic, sinceSeq, send, safeReqId, epoch, event, platform, preAuthorized));
		},

		async clear() {
			// Drop every topic's keys, the registry included; the seed state
			// stays, so the deployment is not scanned again. A topic published
			// after the clear draws a new random epoch, so a client that straddled
			// the clear mismatches on resume and rehydrates.
			await withBreaker(b, topics.clear);
			// The in-process epoch cache backs the synchronous ack carrier; drop it
			// so a read after the clear reflects the dropped epochs.
			epochCache.clear();
			await topics.reset();
		},

		async clearTopic(topic) {
			// One script resets the counter to 0, drops the buffer and sets a new
			// random epoch, so no read sees the buffer gone under the old epoch.
			// The counter is kept at 0 rather than deleted, so the next publish
			// continues under this epoch: a client that subscribed after the
			// clear resumes by gap-fill, not by rehydrate.
			epochCacheSet(topic, await topics.clearTopic(topic, bufKey(topic), ttl));
			await withBreaker(b, () => clearOldTopic(client, 'replay:buf:', topic));
		},

		/**
		 * Right-to-erasure (`live.forget`): drop a user's buffered events from
		 * every topic. Scans `replay:buf:*`, which includes the keys 0.5 left, parses each ZSET member ({seq, topic,
		 * event, data}), maps it through `forgetUserId`, and ZREMs the matches.
		 * Room owner entries are matched by their key and never reach the
		 * extractor; without one only the `:owner` topics are read.
		 * Leaves the seq space intact - the resulting seq holes read as truncation
		 * on resume (a full rehydrate), which is the safe outcome. On a shared
		 * topic `forgetTenantId` names the tenant.
		 * @param {string | null} tenantId
		 * @param {string} userId
		 * @returns {Promise<number>} buffered events removed
		 */
		purgeUser(tenantId, userId) {
			return eraseReplayUser(client, tenantId, userId, forgetUserId, forgetTenantId, inputDropped, vacantKey, false, decodeSortedSetMember);
		},

		/**
		 * Current stored generation of a topic's seq space. An empty topic
		 * receives a drawn expiring vacant generation that its first publish
		 * adopts; legacy pre-epoch topics read as 0.
		 * @param {string} topic
		 * @returns {Promise<number>}
		 */
		currentEpoch(topic) {
			return currentEpoch(topic);
		},

		/**
		 * Synchronous best-effort read of a topic's epoch from the in-process
		 * cache (populated by publishes, reads and clearTopic). Returns the
		 * baseline 0 for a topic not yet observed by this process.
		 * @param {string} topic
		 * @returns {number}
		 */
		cachedEpoch(topic) {
			return epochCache.get(topic) ?? 0;
		},

		// Returns a hook function for `hooks.ws.resume`. Shared body (epoch
		// match/rehydrate semantics + batched epoch reads + concurrent
		// per-topic gap-fills): `createResumeHook` in shared/replay-helpers.js.
		resumeHook() {
			return createResumeHook({
				currentEpochs: losses.epochs(currentEpochs),
				// Forwards `reqId`, `epoch` and `preAuthorized` too. A 4-arity forwarder
				// drops the flag, and `replay()` then re-runs the app's subscribe
				// hook for every topic the hook just authorized - once more per
				// topic, and from inside Promise.all, so with no concurrency
				// bound at all.
				replay: (ws, topic, seq, platform, reqId, epoch, preAuthorized) =>
					tracker.replay(ws, topic, seq, platform, reqId, epoch, undefined, preAuthorized),
				onTruncate: () => mResumeTopicOverflows?.inc()
			});
		}
	};
	return tracker;
}
