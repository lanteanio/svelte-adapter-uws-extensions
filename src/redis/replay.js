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
import { singleLabel } from '../shared/metric-labels.js';
import { keepClientCommandDataOutOfErrors } from '../shared/command-errors.js';
import { createStreamReplay } from './replay-stream.js';
import { MAX_REPLAY_EPOCH_CACHE_TOPICS } from '../shared/caps.js';
import { createLruMap } from '../shared/lru-map.js';
import { evalCached } from '../shared/eval-cached.js';
import { escapeScanLiteral, scanUnlinkExcept } from '../shared/redis-scan.js';
import { createReplayTopics, parseMaxTopics, FRESH_EPOCH } from './_replay-topics.js';
import { guardBreaker } from '../shared/breaker-admission.js';
import { ReplicationTimeoutError, ReplayStorageError, ReplaySerializationError, parseReplayOptions, createResumeHook } from '../shared/replay-helpers.js';
import { createReplicatedWriter, REPLICATION_CAPACITY } from '../shared/replicated-writer.js';
import { CALLER_FLOOR, CHECK_SEQUENCE, ALLOCATE_SEQUENCE } from './_replay-sequence.js';
import { publishSeq, assertPublishNames, publishedSeq, numberedReplayOptions } from '../shared/replay-sequence.js';
import { replayPublishMethods, reportedFanout, storageOutcome } from '../shared/replay-outcome.js';
export { features } from '../shared/replay-sequence.js';
import { createReplayReads } from './_replay-read.js';
import { withBreaker } from '../shared/breaker.js';
import { checkReplayAccess, RESUME_PREAUTHORIZED } from '../shared/replay-gate.js';
import { decodeSortedSetMember, replayHasHole, replayGap } from '../shared/replay-envelope.js';
import { eraseReplayUser } from './_replay-maintenance.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { emitRegisteredFailure, firstReportInProcess } from '../shared/diagnostic.js';
import { createInputDropReporter } from '../shared/input-drops.js';
import { UNSEQUENCED_PUBLISH } from '../shared/sequence-authority.js';
import { defineOptions, describeValue, option } from '../shared/options.js';
export { ReplicationTimeoutError, ReplayStorageError, ReplaySerializationError };

/** A publish script reply of -1 means it wrote nothing (fresh seq space, no epoch yet). */
const wroteSeq = (reply) => Array.isArray(reply) ? typeof reply[0] === 'number' : Number(reply) !== -1;
export { migrateReplayToStream } from './replay-migrate.js';

/**
 * @typedef {Object} RedisReplayOptions
 * @property {number} [size=1000] - Max messages per topic
 * @property {number} [ttl=0] - TTL in seconds for replay keys (0 = no expiry)
 * @property {'replicated'} [durability] - Opt into per-publish replication signalling. Each write goes out with `WAIT minReplicas replicationTimeoutMs` behind it in one pipeline on a connection of the store's own; throws `ReplicationTimeoutError` and skips the local broadcast when fewer than `minReplicas` replicas ack.
 * @property {number} [minReplicas=1] - Minimum replicas that must ack before publish is considered durable. Required when `durability: 'replicated'`.
 * @property {number} [replicationTimeoutMs=1000] - Per-publish replication timeout in milliseconds. `0` disables the Redis WAIT timeout; the replication connection still gives up `replicationTimeoutMs` plus 5000 ms after a write.
 * @property {number} [maxDataBytes=262144] - Positive-integer byte cap on one JSON-encoded payload, shared by sorted-set and stream storage.
 * @property {number} [maxTopics=100] - Max topics holding replay state in this key prefix, across every instance sharing it. Creating a topic past the cap evicts the least recently used topic (publishes, clearTopic and reads count as use)'s buffer, counter and epoch.
 */

/**
 * @typedef {Object} RedisReplayBuffer
 * @property {(platform: import('svelte-adapter-uws').Platform, topic: string, event: string, data?: unknown, options?: { seq?: number | bigint } | null) => Promise<boolean>} publish
 * @property {(topic: string) => Promise<number>} seq
 * @property {(topic: string, lastSeenSeq: number) => Promise<{truncated: boolean, missingFrom: number | null}>} gap
 * @property {(topic: string, since: number, epoch?: number | null) => Promise<Array<{seq: number, topic: string, event: string, data: unknown}> | null>} since
 * @property {(topic: string, sinceSeq: number, epoch?: number | null) => Promise<{events: Array<{seq: number, topic: string, event: string, data: unknown}>, seq: number, epoch: number, complete: boolean}>} read
 * @property {(ws: any, topic: string, sinceSeq: number, platform: import('svelte-adapter-uws').Platform, reqId?: string | number, epoch?: number | null) => Promise<number | undefined>} replay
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
 * ARGV[5] = drawn epoch for a fresh seq space (0 = none yet)
 *
 * Returns the new sequence number, or -1 without writing anything when the
 * seq space is fresh and no epoch was passed.
 *
 * The stored member is a VERSIONED envelope `{"v":1,"seq":N,"event":..,"data":..}`.
 * The topic is NOT stored: it is the per-topic buffer key, so writing it into
 * every member is a redundant value the reader recovers from the key. The `seq`
 * stays in the member (it is the read authority) and equals the ZSET score by
 * construction. `v` lets a future format change be a self-describing migration;
 * an absent `v` on a legacy member reads as v1.
 *
 * A missing seq key means the seq space is fresh: a brand-new topic, or one
 * whose keys expired or were evicted. The numbering restarts at 1, so the
 * topic takes a new epoch in the same atomic script: an opaque random value,
 * different from the epoch still stored for the topic if any. A resuming
 * client holding an earlier epoch then mismatches and re-reads instead of
 * trusting an offset into the restarted numbering. A stale buffer left in the slot is
 * dropped so its entries cannot pass for the new numbering. The use stamp read
 * by `maxTopics` eviction is the server's time, so instance clocks do not
 * matter. With a `ttl`, all four keys share it, so a topic's metadata expires
 * with its entries.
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
${FRESH_EPOCH}
${CALLER_FLOOR}
${CHECK_SEQUENCE}
if not current then
  if drawn == 0 then
    return -1
  end
  redis.call('unlink', bufKey)
  -- The new seq space adopts the topic's vacant generation, so a cursor read
  -- while it was empty stays current.
  local adopted = tonumber(state) and state
  if adopted then
    redis.call('set', epochKey, adopted)
  else
    redis.call('set', epochKey, freshEpoch(epochKey, ARGV[5]))
  end
end
${ALLOCATE_SEQUENCE}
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
    if tonumber(removed) > currentFloor then redis.call('set', stateKey, 'f:' .. removed) end
  end
  redis.call('zremrangebyrank', bufKey, 0, last)
end

local serverTime = redis.call('time')
redis.call('set', usedKey, tonumber(serverTime[1]) * 1000 + math.floor(tonumber(serverTime[2]) / 1000))
if ttl > 0 then
  redis.call('expire', seqKey, ttl)
  redis.call('expire', bufKey, ttl)
  redis.call('expire', epochKey, ttl)
  redis.call('expire', usedKey, ttl)
  redis.call('expire', stateKey, ttl)
end

return {seqNum, redis.call('get', epochKey) or '0'}
`;
const PUBLISH_SCRIPT = WRITE_EVENT + RETAIN_EVENT;
const REPORT_PUBLISH_SCRIPT = WRITE_EVENT + `
local function maintain()
${RETAIN_EVENT}
end
local ok, result = pcall(maintain)
if ok then return result end
-- The append already completed inside this atomic script. No live frame has
-- been sent. Preserve this distinction even when a retention command fails.
return {seqNum, '0', 'retention', tostring(result)}
`;



const validateOptions = defineOptions({
	factory: 'createReplay',
	label: 'redis replay',
	types: 'RedisReplayOptions in redis/replay.d.ts'
}, {
	storage: option.known,
	size: option.known,
	maxTopics: option.known,
	ttl: option.known,
	durability: option.known,
	minReplicas: option.known,
	replicationTimeoutMs: option.known,
	idempotencyTtl: option.known,
	localFanoutOnStorageFailure: option.known,
	maxDataBytes: option.known,
	forgetUserId: option.known,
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
	const forgetUserId = options.forgetUserId;

	const { maxSize, ttl, replicated, minReplicas, replicationTimeoutMs, maxDataBytes, localFanoutOnStorageFailure } =
		parseReplayOptions('redis replay', options);
	const maxTopics = parseMaxTopics('redis replay', options.maxTopics);
	if (ttl === 0 && !forgetUserId && firstReportInProcess(EXTENSIONS_ERROR_IDS.REDIS_REPLAY_RETENTION_UNBOUNDED)) {
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REDIS_REPLAY_RETENTION_UNBOUNDED);
	}

	const redis = client.redis;
	const tagRequired = needsClusterTag(client);

	const b = options.breaker;
	const m = options.metrics;
	const topicLabels = m && singleLabel('topic');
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
	// and no count, so the key may expire or be evicted with the rest of the
	// topic: a recreated topic draws again.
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
		onEvicted: (topic) => {
			epochCache.delete(topic);
			mEvictions?.inc();
		},
		onSeeded: (count) => {
			if (count > maxTopics && firstReportInProcess(EXTENSIONS_ERROR_IDS.REDIS_REPLAY_TOPICS_OVER_CAP)) {
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REDIS_REPLAY_TOPICS_OVER_CAP, { attributes: { topics: count, maxTopics } });
			}
		}
	});

	const { currentEpoch, currentEpochs, readGeneration, readStamped } = createReplayReads({
		redis, topics, epochCache, ttl, b, bufKey
	});

	function decodeMembers(topic, raw) {
		const result = [];
		for (let i = 0; i < raw.length; i++) {
			const decoded = decodeSortedSetMember(raw[i], topic);
			if (decoded === null) { mCorruptions?.inc(topicLabels(mt(topic))); inputDropped('corrupt_entry', 'decode'); continue; }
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

	const tracker = {
		destroy() { writer?.destroy(); },
		...replayPublishMethods(async (platform, topic, event, data, options, detailed) => {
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
				throw new ReplaySerializationError('publish', err);
			}
			// Same bound the Postgres buffer applies. An unbounded entry feeds
			// memory growth in the sorted set and the read-back amplification
			// of replay(); a cap on one backend and not the other is not a
			// contract, it is a difference in which deployment falls over.
			if (Buffer.byteLength(payload) > maxDataBytes) {
				throw new ReplaySerializationError('publish', new Error(`redis replay: data exceeds maxDataBytes (${maxDataBytes} bytes)`));
			}

			let seq;
			let reserving = false;
			const script = detailed ? REPORT_PUBLISH_SCRIPT : PUBLISH_SCRIPT;
			/** @type {import('../shared/replicated-writer.js').ReplicatedOutcome | null} */
			let replication = null;
			try {
				// One round trip for a topic that already has a seq space. A
				// fresh one answers -1 without writing; the topic is then
				// registered (and may evict another topic past maxTopics) and
				// the write is retried with a drawn epoch.
				if (writer) {
					replication = await writer.run(b, script, [sk, bk, ek, uk, vacantKey(topic)], [event, payload, maxSize, ttl, 0, seqArg], wroteSeq);
					seq = replication.reply;
					if (seq === -1) {
						reserving = true;
						await topics.reserve(topic);
						reserving = false;
						replication = await writer.run(b, script, [sk, bk, ek, uk, vacantKey(topic)], [event, payload, maxSize, ttl, topics.drawEpoch(), seqArg], wroteSeq);
						seq = replication.reply;
					}
				} else {
					seq = await withBreaker(b, () =>
						evalCached(redis, script, 5, sk, bk, ek, uk, vacantKey(topic), event, payload, maxSize, ttl, 0, seqArg)
					);
					if (seq === -1) {
						reserving = true;
						await topics.reserve(topic);
						reserving = false;
						const epoch = topics.drawEpoch();
						seq = await withBreaker(b, () =>
							evalCached(redis, script, 5, sk, bk, ek, uk, vacantKey(topic), event, payload, maxSize, ttl, epoch, seqArg)
						);
					}
				}
			} catch (err) {
				if (detailed) {
					const rejected = reserving || err?.code === 'CIRCUIT_BROKEN' || err?.code === REPLICATION_CAPACITY;
					if (!rejected || !localFanoutOnStorageFailure || err?.code === REPLICATION_CAPACITY) return storageOutcome(err, rejected);
				} else if (err?.code === REPLICATION_CAPACITY) throw err;
				if (localFanoutOnStorageFailure) {
					mStorageFallbacks?.inc(topicLabels(mt(topic)));
					if (!warnedStorageFallback) {
						warnedStorageFallback = true;
						emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REDIS_REPLAY_STORAGE_FALLBACK, {
							error: err,
							// Each key embeds the topic; cut them should the error repeat one.
							redact: [sk, bk, ek, uk, topic],
							attributes: platform?.requestId ? { requestId: platform.requestId } : null
						});
					}
					if (detailed) return reportedFanout(platform, topic, event, data, UNSEQUENCED_PUBLISH, undefined, err);
					return platform.publish(topic, event, data, UNSEQUENCED_PUBLISH);
				}
				throw new ReplayStorageError('publish', err);
			}
			const retentionError = detailed && Array.isArray(seq) && seq[2] === 'retention' ? new Error(seq[3]) : null;
			const epoch = Array.isArray(seq) ? seq[1] : null;
			seq = publishedSeq(seq, given);
			if (epoch != null) epochCache.set(topic, Number(epoch));
			mPublishes?.inc(topicLabels(mt(topic)));

			// The WAIT behind the write that stored the entry; its failure is
			// thrown as it is, outside the storage fallback above, because the
			// entry is stored and only its replication is unconfirmed.
			if (replication !== null) {
				try { writer.confirm(replication, mReplications, mReplicationTimeouts); }
				catch (error) {
					if (!detailed) throw error;
					return { outcome: 'indeterminate', persisted: true, broadcasted: false, phase: 'storage', seq, error };
				}
			}
			if (retentionError) return { outcome: 'retention-failed', persisted: true, broadcasted: false, phase: 'retention', seq, error: retentionError };

			// Thread the authoritative buffer seq (the Lua INCR result) onto the live
			// frame so a resuming client gap-fills against the SAME seq space the
			// buffer stores - across a restart, or across instances via the shared
			// Redis buffer - instead of the adapter's per-worker counter, which would
			// diverge and cause duplicate/dropped events on resume. Guard on a valid
			// positive integer (the adapter poisons its convergence tracker on 0/NaN).
			// A frame without one, like the degraded local-fanout fallback above, goes
			// out with seq: false: a local counter value in this topic's seq space
			// could move a client's watermark past entries the buffer still holds.
			const delivery = Number.isInteger(seq) && seq >= 1 ? numberedReplayOptions(seq, epoch) : UNSEQUENCED_PUBLISH;
			if (!detailed) return platform.publish(topic, event, data, delivery);
			if (!Number.isSafeInteger(seq) || seq < 1) return storageOutcome(new Error('Invalid Redis replay publish acknowledgement'), false);
			return reportedFanout(platform, topic, event, data, delivery, seq);
		}),

		async seq(topic) {
			const val = await withBreaker(b, () => readStamped(topic, 'get', seqKey(topic)));
			return val ? parseInt(val, 10) : 0;
		},

		async gap(topic, lastSeenSeq) {
			if (!Number.isInteger(lastSeenSeq) || lastSeenSeq < 0) {
				throw new Error(`redis replay: lastSeenSeq must be a non-negative integer, got ${describeValue(lastSeenSeq)}`);
			}
			if (lastSeenSeq === 0) return { truncated: false, missingFrom: null };

			const read = await withBreaker(b, () => readGeneration(topic, lastSeenSeq, null, false, false, true));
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
				const read = await withBreaker(b, () => readGeneration(topic, since, epoch, true));
				if (read.stale) return null;
				return safe ? decodeMembers(topic, read.raw) : [];
			}
			const raw = await withBreaker(b, () => readStamped(topic, 'zrangebyscore', bufKey(topic), since + 1, '+inf'));
			return decodeMembers(topic, raw);
		},

		async read(topic, sinceSeq, epoch) {
			// One read answers the run, the counter and the generation together.
			// Every early answer is incomplete; with a generation the run is
			// complete when the buffer holds every seq after the cursor.
			const valid = Number.isSafeInteger(sinceSeq) && sinceSeq >= 0;
			const read = await withBreaker(b, () => readGeneration(topic, valid ? sinceSeq : Number.MAX_SAFE_INTEGER, epoch, true, true));
			const answer = { events: [], seq: read.seq, epoch: read.epoch ?? 0, complete: false };
			if (!valid || sinceSeq > read.seq || read.stale) return answer;
			answer.events = decodeMembers(topic, read.raw);
			answer.complete = read.floor !== null
				? sinceSeq >= read.floor && answer.events.length === read.raw.length
				: epoch != null && !replayHasHole(answer.events, sinceSeq, read.seq);
			return answer;
		},

		async replay(ws, topic, sinceSeq, platform, reqId, epoch, preAuthorized) {
			// The resume hook has just run this exact gate for this exact
			// topic. Re-running it would invoke the APP's subscribe hook a
			// second time per resumed topic - doubling its authorization load
			// and any side effects it has (audit rows, rate-limit tokens, a
			// presence join). Identity-compared against the private token, not
			// truthiness: this is a public method, so a plain boolean here
			// would let any caller skip the gate by passing `true`.
			if (preAuthorized !== RESUME_PREAUTHORIZED && !await checkReplayAccess(ws, topic, platform, reqId)) return;
			// Same input gate as `since()`: malformed sinceSeq would
			// return the entire buffer via `sinceSeq + 1 <= 0`. Emit a
			// bare `end` marker so the wire protocol shape is preserved.
			if (!Number.isInteger(sinceSeq) || sinceSeq < 0) {
				platform.send(ws, '__replay:' + topic, 'end', { reqId: reqId ?? undefined });
				return;
			}
			const replayTopic = '__replay:' + topic;
			guardBreaker(b);
			let read;
			try {
				read = await readGeneration(topic, sinceSeq, epoch, false);
				b?.success();
			} catch (err) {
				b?.failure(err);
				throw err;
			}
			if (read.stale) {
				// The cursor belongs to a sequence that restarted since it was
				// read: replaying the new one from its offset would splice a
				// foreign history onto the client's view, so report the gap.
				mTruncations?.inc(topicLabels(mt(topic)));
				platform.send(ws, replayTopic, 'end', { reqId: reqId ?? undefined, truncated: true });
				return undefined;
			}

			const missed = decodeMembers(topic, read.raw);
			const currentSeq = read.seq;
			const truncated = read.floor !== null
				? sinceSeq < read.floor || sinceSeq > currentSeq || missed.length !== read.raw.length
				: replayHasHole(missed, sinceSeq, currentSeq);
			if (truncated) {
				mTruncations?.inc(topicLabels(mt(topic)));
				platform.send(ws, replayTopic, 'truncated', null);
			}

			for (let i = 0; i < missed.length; i++) {
				const msg = missed[i];
				platform.send(ws, replayTopic, 'msg', {
					...(reqId == null ? {} : { reqId }),
					seq: msg.seq,
					event: msg.event,
					data: msg.data
				});
			}
			if (missed.length > 0) mReplayed?.inc(topicLabels(mt(topic)), missed.length);
			platform.send(ws, replayTopic, 'end', { reqId: reqId ?? undefined, ...(truncated ? { truncated: true } : {}) });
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
			return currentSeq >= sinceSeq ? sinceSeq : undefined;
		},

		async clear() {
			// Drop every topic's keys, the registry included; the seed state
			// stays, so the deployment is not scanned again. A topic published
			// after the clear draws a new random epoch, so a client that straddled
			// the clear mismatches on resume and rehydrates.
			await withBreaker(b, () => scanUnlinkExcept(
				redis,
				escapeScanLiteral(client.key('replay:')) + '*',
				(k) => k === topics.seedKey,
				async () => {}
			));
			// The in-process epoch cache backs the synchronous ack carrier; drop it
			// so a read after the clear reflects the dropped epochs.
			epochCache.clear();
		},

		async clearTopic(topic) {
			// One script resets the counter to 0, drops the buffer and sets a new
			// random epoch, so no read sees the buffer gone under the old epoch.
			// The counter is kept at 0 rather than deleted, so the next publish
			// continues under this epoch: a client that subscribed after the
			// clear resumes by gap-fill, not by rehydrate.
			epochCacheSet(topic, await topics.clearTopic(topic, bufKey(topic), ttl));
		},

		/**
		 * Right-to-erasure (`live.forget`): drop a user's buffered events from
		 * every topic. Scans `replay:buf:{*}`, parses each ZSET member ({seq, topic,
		 * event, data}), maps it through `forgetUserId`, and ZREMs the matches.
		 * Leaves the seq space intact - the resulting seq holes read as truncation
		 * on resume (a full rehydrate), which is the safe outcome. A no-op without a
		 * `forgetUserId` extractor.
		 * @param {string | null} tenantId
		 * @param {string} userId
		 * @returns {Promise<number>} buffered events removed
		 */
		purgeUser(tenantId, userId) {
			return eraseReplayUser(client, tenantId, userId, forgetUserId, inputDropped, vacantKey, false, decodeSortedSetMember);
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
		 * cache (populated by currentEpoch / clearTopic). For the subscribe-ack
		 * carrier, which cannot await Redis; wire it to `platform.topicEpoch`
		 * so the ack carries the per-topic epoch a resuming client then
		 * presents back. Returns the baseline 0 for a topic not yet observed.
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
				currentEpochs,
				// Forwards `reqId`, `epoch` and `preAuthorized` too. A 4-arity forwarder
				// drops the flag, and `replay()` then re-runs the app's subscribe
				// hook for every topic the hook just authorized - once more per
				// topic, and from inside Promise.all, so with no concurrency
				// bound at all.
				replay: (ws, topic, seq, platform, reqId, epoch, preAuthorized) =>
					tracker.replay(ws, topic, seq, platform, reqId, epoch, preAuthorized),
				onTruncate: () => mResumeTopicOverflows?.inc()
			});
		}
	};
	return tracker;
}
