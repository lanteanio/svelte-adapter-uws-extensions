/**
 * Redis Streams-backed replay buffer for svelte-adapter-uws.
 *
 * Same external contract as the sorted-set replay (`createReplay`)
 * but stores entries in a Redis Stream (`XADD`/`XRANGE`) instead of
 * a sorted set (`ZADD`/`ZRANGEBYSCORE`). Listpack encoding is more
 * compact than sorted-set encoding for the typical message shape,
 * and `XRANGE` against `<seq>-0` IDs lets queries filter natively
 * by sequence number with no app-side scan.
 *
 * Stream IDs are `<seq>-0` where seq is the same INCR counter the
 * sorted-set backend uses. Both backends can coexist on the same
 * Redis (different buf-key prefix) but a single topic should pick
 * one backend and stay there.
 *
 * Requires Redis 7+ for the listpack encoding wins; works on Redis
 * 5+ functionally.
 *
 * @module svelte-adapter-uws-extensions/redis/replay-stream
 */

import { keepClientCommandDataOutOfErrors } from '../shared/command-errors.js';
import { scanUnlinkExcept, scanKeys } from '../shared/redis-scan.js';
import { createReplayTopics, parseMaxTopics, FRESH_EPOCH } from './_replay-topics.js';
import { evalCached } from '../shared/eval-cached.js';
import { parseReplayOptions, ReplayStorageError, ReplaySerializationError, createResumeHook, incompleteReplayErasure } from '../shared/replay-helpers.js';
import { createReplicatedWriter, REPLICATION_CAPACITY } from '../shared/replicated-writer.js';
import { createReplayReads } from './_replay-read.js';
import { withBreaker } from '../shared/breaker.js';
import { createLruMap } from '../shared/lru-map.js';
import { topicInTenant } from '../shared/tenant-topic.js';
import { MAX_REPLAY_EPOCH_CACHE_TOPICS } from '../shared/caps.js';
import { checkReplayAccess, RESUME_PREAUTHORIZED } from '../shared/replay-gate.js';
import { decodeStreamFields, replayHasHole } from '../shared/replay-envelope.js';
import { createHashFieldTTLProbe } from '../shared/redis-version.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { emitRegisteredFailure, firstReportInProcess } from '../shared/diagnostic.js';
import { createInputDropReporter } from '../shared/input-drops.js';
import { UNSEQUENCED_PUBLISH } from '../shared/sequence-authority.js';
import { defineOptions, describeValue, option } from '../shared/options.js';

/** A publish script reply of -1 means it wrote nothing (fresh seq space, no epoch yet). */
const wroteSeq = (reply) => Number(reply) !== -1;

/** The idempotent script writes on a fresh entry and, when confirming, on a duplicate. */
const wroteIdempotent = (reply) => Number(reply?.[0]) !== -1;

/**
 * Lua script for atomic idempotent publish.
 *
 * KEYS[1] = idmp cache key (hash; field = requestId, value = `epoch:seq`)
 * KEYS[2] = seq key
 * KEYS[3] = stream key
 * KEYS[4] = epoch key
 * KEYS[5] = use stamp key
 * ARGV[1] = requestId
 * ARGV[2] = maxSize
 * ARGV[3] = ttl seconds (0 = no expiry; applies to every per-topic key)
 * ARGV[4] = idmpTtl seconds (0 = no expiry on the dedup cache)
 * ARGV[5] = event
 * ARGV[6] = data (JSON-encoded)
 * ARGV[7] = hashFieldTTL supported (1 = per-field HPEXPIRE, 0 = whole-hash EXPIRE)
 * ARGV[8] = drawn epoch for a fresh seq space (0 = none yet)
 * ARGV[9] = '1' to write the seq counter back unchanged on a duplicate, so a
 *           WAIT behind this call covers the entry the dedup cache answers
 *
 * Returns {isDuplicate (1|0), seq}, or {-1, 0} without writing anything when
 * the seq space is fresh and no epoch was passed.
 *
 * The entry stores `event`, `data`, and a `v` version discriminator. The topic
 * is NOT stored: it is already encoded in the per-topic stream key, so writing
 * it into every entry is a redundant per-entry value (Redis stream SAMEFIELDS
 * dedups the field NAMES but never the VALUES). The read path recovers the topic
 * from the key. Legacy entries written before versioning carry no `v` (read as
 * v1) and may carry a `topic` field (ignored).
 *
 * Generation-safe dedup: the dedup VALUE is `epoch:seq`, not a bare seq, so a hit
 * is honored only while the topic still has a seq space under that same epoch.
 * If the seq space reset (expiry, eviction or clearTopic) between the original
 * publish and a retry, the cached seq belongs to a dead seq space - returning
 * it would point the client at an unrelated entry in the new numbering. Such a
 * request is re-published into the current seq space exactly once (and its
 * dedup value re-stamped). A legacy bare-seq value (no `:`) is honored only
 * while the topic has never reset (epoch 0) and its seq space still exists. The
 * dedup field carries a per-field TTL (HPEXPIRE) when the server supports it
 * (Redis 7.4+/Valkey 9.0+) so an abandoned requestId self-expires instead of
 * the whole hash's TTL sliding forever; older servers fall back to the
 * whole-hash EXPIRE (no per-field bound, but no regression).
 *
 * A fresh seq space takes the drawn epoch (see
 * PUBLISH_SCRIPT below for the rationale).
 */
const IDMP_PUBLISH_SCRIPT = `
local idmpKey = KEYS[1]
local seqKey = KEYS[2]
local bufKey = KEYS[3]
local epochKey = KEYS[4]
local usedKey = KEYS[5]
local vacantKey = KEYS[6]
local requestId = ARGV[1]
local maxSize = tonumber(ARGV[2])
local ttl = tonumber(ARGV[3])
local idmpTtl = tonumber(ARGV[4])
local event = ARGV[5]
local data = ARGV[6]
local hexpire = ARGV[7] == '1'
local drawn = tonumber(ARGV[8])
local confirm = ARGV[9] == '1'
if maxSize == nil or ttl == nil or idmpTtl == nil or drawn == nil then
  return redis.error_reply('REPLAY_IDMP_PUBLISH: maxSize/ttl/idmpTtl/epoch must be numeric')
end
${FRESH_EPOCH}

local live = redis.call('exists', seqKey) == 1
-- The epoch stays text for the dedup value: number formatting of a large
-- epoch is not something the stored value should depend on.
local epochText = redis.call('get', epochKey) or '0'
local curEpoch = tonumber(epochText)
local cached = redis.call('hget', idmpKey, requestId)
if cached and live then
  local sep = string.find(cached, ':', 1, true)
  if sep == nil then
    -- Legacy bare-seq (pre-versioning) carries no epoch, so it is trustworthy
    -- only while no reset has occurred: once the topic takes an epoch the bare
    -- seq may index an unrelated entry in the restarted numbering.
    if curEpoch == 0 then
      if confirm then redis.call('incrby', seqKey, 0) end
      return {1, tonumber(cached)}
    end
  else
    local cachedEpoch = tonumber(string.sub(cached, 1, sep - 1))
    local cachedSeq = tonumber(string.sub(cached, sep + 1))
    if cachedEpoch == curEpoch then
      if confirm then redis.call('incrby', seqKey, 0) end
      return {1, cachedSeq}
    end
  end
end

if not live then
  if drawn == 0 then
    return {-1, 0}
  end
  redis.call('unlink', bufKey)
  epochText = redis.call('get', vacantKey) or freshEpoch(epochKey, ARGV[8])
  redis.call('unlink', vacantKey)
  redis.call('set', epochKey, epochText)
end
local seq = redis.call('incr', seqKey)
local id = seq .. '-0'
redis.call('xadd', bufKey, 'MAXLEN', '~', maxSize, id, 'v', '1', 'event', event, 'data', data)

redis.call('hset', idmpKey, requestId, epochText .. ':' .. seq)
if idmpTtl > 0 then
  if hexpire then
    redis.call('hpexpire', idmpKey, idmpTtl * 1000, 'FIELDS', 1, requestId)
  else
    redis.call('expire', idmpKey, idmpTtl)
  end
end

local serverTime = redis.call('time')
redis.call('set', usedKey, tonumber(serverTime[1]) * 1000 + math.floor(tonumber(serverTime[2]) / 1000))
if ttl > 0 then
  redis.call('expire', seqKey, ttl)
  redis.call('expire', bufKey, ttl)
  redis.call('expire', epochKey, ttl)
  redis.call('expire', usedKey, ttl)
end

return {0, seq}
`;

/**
 * Lua script for atomic stream publish: increment seq counter, XADD
 * the entry with id `<seq>-0`, optionally apply TTL.
 *
 * KEYS[1] = seq key
 * KEYS[2] = stream key
 * KEYS[3] = epoch key
 * KEYS[4] = use stamp key
 * ARGV[1] = maxSize (XADD MAXLEN ~)
 * ARGV[2] = ttl seconds (0 = no expiry)
 * ARGV[3] = event
 * ARGV[4] = data (JSON-encoded)
 * ARGV[5] = drawn epoch for a fresh seq space (0 = none yet)
 *
 * Returns the new sequence number, or -1 without writing anything when the
 * seq space is fresh and no epoch was passed.
 *
 * The entry stores `event`, `data`, and a `v` version discriminator; the topic
 * lives in the per-topic stream key, so storing it per entry is a redundant
 * value the reader recovers from the key. Legacy entries carry no `v` (read as
 * v1) and may carry a `topic` field (ignored).
 *
 * A missing seq key means the seq space is fresh (brand-new topic, or one
 * whose keys expired or were evicted), so the numbering restarts: the topic
 * takes the drawn epoch in the same atomic script, an opaque random value
 * different from the epoch still stored for the topic. A resuming client holding an earlier epoch
 * then mismatches and re-reads instead of trusting an offset into the
 * restarted numbering. A stale stream left in the slot is dropped first; its
 * top id would otherwise refuse the restarted ids.
 */
const PUBLISH_SCRIPT = `
local seqKey = KEYS[1]
local bufKey = KEYS[2]
local epochKey = KEYS[3]
local usedKey = KEYS[4]
local vacantKey = KEYS[5]
local maxSize = tonumber(ARGV[1])
local ttl = tonumber(ARGV[2])
local event = ARGV[3]
local data = ARGV[4]
local drawn = tonumber(ARGV[5])
if maxSize == nil or ttl == nil or drawn == nil then
  return redis.error_reply('REPLAY_PUBLISH: maxSize/ttl/epoch must be numeric')
end
${FRESH_EPOCH}
if redis.call('exists', seqKey) == 0 then
  if drawn == 0 then
    return -1
  end
  redis.call('unlink', bufKey)
  -- The new seq space adopts the topic's vacant generation, so a cursor read
  -- while it was empty stays current.
  local adopted = redis.call('get', vacantKey)
  if adopted then
    redis.call('unlink', vacantKey)
    redis.call('set', epochKey, adopted)
  else
    redis.call('set', epochKey, freshEpoch(epochKey, ARGV[5]))
  end
end
local seq = redis.call('incr', seqKey)
local id = seq .. '-0'
redis.call('xadd', bufKey, 'MAXLEN', '~', maxSize, id, 'v', '1', 'event', event, 'data', data)

local serverTime = redis.call('time')
redis.call('set', usedKey, tonumber(serverTime[1]) * 1000 + math.floor(tonumber(serverTime[2]) / 1000))
if ttl > 0 then
  redis.call('expire', seqKey, ttl)
  redis.call('expire', bufKey, ttl)
  redis.call('expire', epochKey, ttl)
  redis.call('expire', usedKey, ttl)
end

return seq
`;

/**
 * An epoch-aware read, as the sorted-set buffer's READ_SCRIPT: the seq counter,
 * the topic's current generation and the entries after ARGV[1] in one call.
 *
 * KEYS[1] = seq, KEYS[2] = stream, KEYS[3] = epoch, KEYS[4] = vacant token
 * ARGV[1] = sinceSeq, ARGV[2] = presented epoch ('' for none), ARGV[3] = drawn
 * epoch, ARGV[4] = vacant token TTL seconds, ARGV[5] = '1' to create
 * Returns {seq, epoch, stale (0|1), entries}.
 */


function fieldsToObject(arr) {
	const obj = {};
	for (let i = 0; i < arr.length; i += 2) obj[arr[i]] = arr[i + 1];
	return obj;
}

function seqFromId(id) {
	const dash = id.indexOf('-');
	return dash === -1 ? parseInt(id, 10) : parseInt(id.slice(0, dash), 10);
}

const validateOptions = defineOptions({
	// Reached through createReplay({ storage: 'stream' }); the shared name
	// lets one unknown-key set warn once across both entry points.
	factory: 'createReplay',
	label: 'redis stream replay',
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
 * Create a Streams-backed Redis replay buffer.
 *
 * @param {import('./index.js').RedisClient} client
 * @param {import('./replay.js').RedisReplayOptions} [options]
 * @returns {import('./replay.js').RedisReplayBuffer}
 */
export function createStreamReplay(client, options = {}) {
	keepClientCommandDataOutOfErrors(client);
	options = validateOptions(options);
	const { maxSize, ttl, replicated, minReplicas, replicationTimeoutMs, maxDataBytes, localFanoutOnStorageFailure } =
		parseReplayOptions('redis stream replay', options);
	const maxTopics = parseMaxTopics('redis stream replay', options.maxTopics);

	const defaultIdempotencyTtl = options.idempotencyTtl !== undefined
		? options.idempotencyTtl
		: 48 * 60 * 60;
	if (typeof defaultIdempotencyTtl !== 'number' || !Number.isInteger(defaultIdempotencyTtl) || defaultIdempotencyTtl < 0) {
		throw new Error(`redis stream replay: idempotencyTtl must be a non-negative integer, got ${describeValue(defaultIdempotencyTtl)}`);
	}
	if (options.forgetUserId !== undefined && typeof options.forgetUserId !== 'function') {
		throw new Error('redis stream replay: forgetUserId must be a function ({ topic, event, data }) => userId');
	}
	// Right-to-erasure: maps a buffered event to its authoring userId so
	// `live.forget` can XDEL the user's stream entries. Unset => not purgeable.
	const forgetUserId = options.forgetUserId;
	const redis = client.redis;
	if (ttl === 0 && !forgetUserId && firstReportInProcess(EXTENSIONS_ERROR_IDS.REDIS_REPLAY_STREAM_RETENTION_UNBOUNDED)) {
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REDIS_REPLAY_STREAM_RETENTION_UNBOUNDED);
	}

	// Soft per-field-hash-TTL gate for the dedup cache: HPEXPIRE each
	// requestId field on servers that support it (Redis 7.4+/Valkey 9.0+) so an
	// abandoned dedup entry self-expires instead of the whole hash's TTL sliding
	// forever; older servers keep the whole-hash EXPIRE fallback. Probed once,
	// awaited on the publish path (resolved after first use), never throws.
	const hexpireProbe = createHashFieldTTLProbe(redis);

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
	const inputDropped = createInputDropReporter(m, 'replay', EXTENSIONS_ERROR_IDS.REDIS_REPLAY_STREAM_INPUT_DROPPED);
	const mReplications = replicated ? m?.counter('replay_replications_total', 'Publishes confirmed replicated within timeout') : null;
	const mReplicationTimeouts = replicated ? m?.counter('replay_replication_timeouts_total', 'Publishes that did not reach minReplicas within timeout') : null;
	const mIdmpHits = m?.counter('replay_idmp_hits_total', 'publishIdempotent calls served from the dedup cache (no XADD)', ['topic']);
	const mIdmpWrites = m?.counter('replay_idmp_writes_total', 'publishIdempotent calls that produced a new entry', ['topic']);
	const mStorageFallbacks = localFanoutOnStorageFailure
		? m?.counter('replay_storage_fallbacks_total', 'Publishes that fell back to local fanout when storage failed', ['topic'])
		: null;
	// Under `replicated` each write goes out with its WAIT in one pipeline on a
	// connection of the store's own (see shared/replicated-writer.js).
	const writer = replicated
		? createReplicatedWriter(client, { minReplicas, timeoutMs: replicationTimeoutMs })
		: null;

	function idmpKey(producerId, topic) {
		return client.key('replay:idmp:' + producerId + ':{' + topic + '}');
	}

	function seqKey(topic) {
		return client.key('replay:seq:{' + topic + '}');
	}

	function bufKey(topic) {
		return client.key('replay:streambuf:{' + topic + '}');
	}

	// Per-topic seq-space epoch. Same hash tag as seq:/buf: so all keys for
	// one topic co-locate on one slot (the publish eval touches all of them).
	// Its value is an opaque random draw made when the seq space is created,
	// so the key may expire or be evicted with the rest of the topic: a
	// recreated topic draws again.
	function epochKey(topic) {
		return client.key('replay:epoch:{' + topic + '}');
	}

	// Last publish time, read by `maxTopics` eviction (see _replay-topics.js).
	function usedKey(topic) {
		return client.key('replay:used:{' + topic + '}');
	}

	function vacantKey(topic) {
		return client.key('replay:vacant:{' + topic + '}');
	}

	// Last epoch this process observed for a topic, so the synchronous
	// subscribe-ack carrier can read a recent value without awaiting Redis.
	// Bounded with least-recently-used eviction: authorized resume topics and
	// public currentEpoch calls can both introduce client-influenced names.
	const epochCache = createLruMap(MAX_REPLAY_EPOCH_CACHE_TOPICS);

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

	// One read command, with the topic's use stamp added to the same round
	// trip when this process has not stamped it within
	// REPLAY_READ_USE_INTERVAL_MS.
	// Reads count as use for maxTopics, as in the core plugin; the stamp shares
	// the topic's hash slot, so the pipeline stays single-slot on a cluster. A
	// failed stamp does not fail the read.
	async function readStamped(topic, method, ...args) {
		if (!topics.readStampDue(topic)) return redis[method](...args);
		// A pipeline carries only the scripts defined before it was created.
		const touch = topics.touchCommand();
		const results = await redis.pipeline()[method](...args)[touch](2, seqKey(topic), usedKey(topic)).exec();
		if (results[0][0]) throw results[0][0];
		return results[0][1];
	}

	const { currentEpoch, currentEpochs, readGeneration } = createReplayReads({
		redis, topics, epochCache, ttl, b, bufKey, readStamped, stream: true
	});

	function decodeMembers(topic, raw) {
		const events = [];
		for (const [id, flat] of raw) {
			const decoded = decodeStreamFields(fieldsToObject(flat), seqFromId(id), topic);
			if (decoded === null) { mCorruptions?.inc({ topic: mt(topic) }); inputDropped('corrupt_entry', 'decode'); continue; }
			events.push(decoded);
		}
		return events;
	}

	// Latch so the storage-fallback degradation warns ONCE per tracker, not per
	// event (the per-publish volume under a sustained outage is the
	// replay_storage_fallbacks_total metric). The one warn carries the first
	// degraded publish's requestId as a correlation anchor; the raw topic is
	// omitted (it can embed user ids - the metric carries the sanitized label).
	let warnedStorageFallback = false;

	const tracker = {
		async publishIdempotent(platform, topic, event, data, opts) {
			if (!opts || typeof opts !== 'object') {
				throw new Error('redis stream replay: publishIdempotent requires { producerId, requestId } options');
			}
			const { producerId, requestId } = opts;
			if (typeof producerId !== 'string' || producerId.length === 0) {
				throw new Error('redis stream replay: producerId must be a non-empty string');
			}
			if (typeof requestId !== 'string' || requestId.length === 0) {
				throw new Error('redis stream replay: requestId must be a non-empty string');
			}
			const idmpTtl = opts.idempotencyTtl !== undefined ? opts.idempotencyTtl : defaultIdempotencyTtl;
			if (typeof idmpTtl !== 'number' || !Number.isInteger(idmpTtl) || idmpTtl < 0) {
				throw new Error(`redis stream replay: idempotencyTtl must be a non-negative integer, got ${describeValue(idmpTtl)}`);
			}

			const ik = idmpKey(producerId, topic);
			const sk = seqKey(topic);
			const bk = bufKey(topic);
			const ek = epochKey(topic);
			const uk = usedKey(topic);

			// Serialize BEFORE entering the storage try-block so a malformed
			// payload (BigInt, circular reference, etc.) does not surface as
			// a misleading ReplayStorageError or trigger any fallback path.
			let payload;
			try {
				payload = JSON.stringify(data ?? null);
			} catch (err) {
				throw new ReplaySerializationError('publishIdempotent', err);
			}
			if (Buffer.byteLength(payload) > maxDataBytes) {
				throw new ReplaySerializationError('publishIdempotent', new Error(`redis stream replay: data exceeds maxDataBytes (${maxDataBytes} bytes)`));
			}

			// Resolve the per-field-TTL capability (cached after the first probe;
			// the first publish awaits one INFO round trip, subsequent ones read
			// the resolved value). Passed into the Lua so the dedup field gets an
			// HPEXPIRE where supported and a whole-hash EXPIRE fallback otherwise.
			const hexOk = await hexpireProbe.ready();

			let result;
			/** @type {import('../shared/replicated-writer.js').ReplicatedOutcome | null} */
			let replication = null;
			try {
				if (writer) {
					// A duplicate writes the seq counter back unchanged, so the
					// WAIT behind it confirms the entry the dedup cache answers
					// rather than nothing.
					const keys = [ik, sk, bk, ek, uk, vacantKey(topic)];
					replication = await writer.run(b, IDMP_PUBLISH_SCRIPT, keys,
						[requestId, maxSize, ttl, idmpTtl, event, payload, hexOk ? '1' : '0', 0, '1'], wroteIdempotent);
					result = replication.reply;
					if (Number(result[0]) === -1) {
						await topics.reserve(topic);
						replication = await writer.run(b, IDMP_PUBLISH_SCRIPT, keys,
							[requestId, maxSize, ttl, idmpTtl, event, payload, hexOk ? '1' : '0', topics.drawEpoch(), '1'], wroteIdempotent);
						result = replication.reply;
					}
				} else {
					result = await withBreaker(b, () =>
						evalCached(redis, IDMP_PUBLISH_SCRIPT, 6, ik, sk, bk, ek, uk, vacantKey(topic),
							requestId, maxSize, ttl, idmpTtl, event, payload, hexOk ? '1' : '0', 0, '0')
					);
					// A fresh seq space answers -1 without writing; register the
					// topic (see publish below) and retry with a drawn epoch.
					if (Number(result[0]) === -1) {
						await topics.reserve(topic);
						const epoch = topics.drawEpoch();
						result = await withBreaker(b, () =>
							evalCached(redis, IDMP_PUBLISH_SCRIPT, 6, ik, sk, bk, ek, uk, vacantKey(topic),
								requestId, maxSize, ttl, idmpTtl, event, payload, hexOk ? '1' : '0', epoch, '0')
						);
					}
				}
			} catch (err) {
				if (err?.code === REPLICATION_CAPACITY) throw err;
				throw new ReplayStorageError('publishIdempotent', err);
			}
			const isDuplicate = Number(result[0]) === 1;
			const seq = Number(result[1]);

			// Counted as the store answered, before the confirmation, as publish()
			// counts: an entry stored without enough replicas is still stored.
			if (isDuplicate) {
				mIdmpHits?.inc({ topic: mt(topic) });
			} else {
				mIdmpWrites?.inc({ topic: mt(topic) });
				mPublishes?.inc({ topic: mt(topic) });
			}
			// A retry answered from the dedup cache is confirmed like a fresh
			// write: the caller is told it published only once replicas hold it.
			if (replication !== null) writer.confirm(replication, mReplications, mReplicationTimeouts);
			if (isDuplicate) return { seq, isDuplicate: true };

			// Thread the authoritative stream seq onto the live frame (see the
			// sortedset replay for the full rationale) so a resuming client dedups
			// against the same seq space the buffer stores. seq comes from the Lua
			// INCR, so it is a valid positive integer; guarded for safety.
			await platform.publish(topic, event, data, Number.isInteger(seq) && seq >= 1 ? { seq } : UNSEQUENCED_PUBLISH);
			return { seq, isDuplicate: false };
		},

		async publish(platform, topic, event, data) {
			const sk = seqKey(topic);
			const bk = bufKey(topic);
			const ek = epochKey(topic);
			const uk = usedKey(topic);

			// Serialize BEFORE entering the storage try-block. See publishIdempotent
			// above for the rationale: a malformed payload is a caller-input bug
			// that must bypass localFanoutOnStorageFailure.
			let payload;
			try {
				payload = JSON.stringify(data ?? null);
			} catch (err) {
				throw new ReplaySerializationError('publish', err);
			}
			if (Buffer.byteLength(payload) > maxDataBytes) {
				throw new ReplaySerializationError('publish', new Error(`redis stream replay: data exceeds maxDataBytes (${maxDataBytes} bytes)`));
			}

			let seq;
			/** @type {import('../shared/replicated-writer.js').ReplicatedOutcome | null} */
			let replication = null;
			try {
				// One round trip for a topic that already has a seq space. A
				// fresh one answers -1 without writing; the topic is then
				// registered (and may evict another topic past maxTopics) and
				// the write is retried with a drawn epoch.
				if (writer) {
					replication = await writer.run(b, PUBLISH_SCRIPT, [sk, bk, ek, uk, vacantKey(topic)], [maxSize, ttl, event, payload, 0], wroteSeq);
					seq = Number(replication.reply);
					if (seq === -1) {
						await topics.reserve(topic);
						replication = await writer.run(b, PUBLISH_SCRIPT, [sk, bk, ek, uk, vacantKey(topic)], [maxSize, ttl, event, payload, topics.drawEpoch()], wroteSeq);
						seq = Number(replication.reply);
					}
				} else {
					seq = Number(await withBreaker(b, () =>
						evalCached(redis, PUBLISH_SCRIPT, 5, sk, bk, ek, uk, vacantKey(topic), maxSize, ttl, event, payload, 0)
					));
					if (seq === -1) {
						await topics.reserve(topic);
						const epoch = topics.drawEpoch();
						seq = Number(await withBreaker(b, () =>
							evalCached(redis, PUBLISH_SCRIPT, 5, sk, bk, ek, uk, vacantKey(topic), maxSize, ttl, event, payload, epoch)
						));
					}
				}
			} catch (err) {
				if (err?.code === REPLICATION_CAPACITY) throw err;
				if (localFanoutOnStorageFailure) {
					mStorageFallbacks?.inc({ topic: mt(topic) });
					if (!warnedStorageFallback) {
						warnedStorageFallback = true;
						emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REDIS_REPLAY_STREAM_STORAGE_FALLBACK, {
							error: err,
							// Each key embeds the topic; cut them should the error repeat one.
							redact: [sk, bk, ek, uk, topic],
							attributes: platform?.requestId ? { requestId: platform.requestId } : null
						});
					}
					return platform.publish(topic, event, data, UNSEQUENCED_PUBLISH);
				}
				throw new ReplayStorageError('publish', err);
			}
			mPublishes?.inc({ topic: mt(topic) });

			// The WAIT behind the write that stored the entry; its failure is
			// thrown as it is, outside the storage fallback above (see the
			// sorted-set replay).
			if (replication !== null) writer.confirm(replication, mReplications, mReplicationTimeouts);

			// Thread the authoritative stream seq onto the live frame; a frame without
			// one, like the degraded local-fanout fallback above, goes out with
			// seq: false (see the sorted-set replay for why).
			return Number.isInteger(seq) && seq >= 1
				? platform.publish(topic, event, data, { seq })
				: platform.publish(topic, event, data, UNSEQUENCED_PUBLISH);
		},

		async seq(topic) {
			const val = await withBreaker(b, () => readStamped(topic, 'get', seqKey(topic)));
			return val ? parseInt(val, 10) : 0;
		},

		async gap(topic, lastSeenSeq) {
			if (!Number.isInteger(lastSeenSeq) || lastSeenSeq < 0) {
				throw new Error(`redis stream replay: lastSeenSeq must be a non-negative integer, got ${describeValue(lastSeenSeq)}`);
			}
			if (lastSeenSeq === 0) return { truncated: false, missingFrom: null };

			const target = lastSeenSeq + 1;
			if (b) b.guard();

			let entries;
			try {
				entries = await readStamped(topic, 'xrange', bufKey(topic), `${target}-0`, '+', 'COUNT', 1);
			} catch (err) {
				b?.failure(err);
				throw err;
			}

			if (entries.length > 0) {
				const [id, flat] = entries[0];
				const seq = seqFromId(id);
				b?.success();
				if (seq > target) {
					return { truncated: true, missingFrom: target };
				}
				// seq === target, but the entry must also decode: an unknown-version
				// or field-missing entry is dropped by replay()/since(), so reporting
				// it as present here would call a hole the client cannot fill
				// contiguous. A corrupt entry at target is a gap - matches the
				// sorted-set gap() and the strict replay read path, and is counted.
				const decoded = decodeStreamFields(fieldsToObject(flat), seq, topic);
				if (decoded === null) {
					mCorruptions?.inc({ topic: mt(topic) }); inputDropped('corrupt_entry', 'decode');
					return { truncated: true, missingFrom: target };
				}
				return { truncated: false, missingFrom: null };
			}

			let val;
			try {
				val = await redis.get(seqKey(topic));
			} catch (err) {
				b?.failure(err);
				throw err;
			}
			b?.success();
			const currentSeq = val ? parseInt(val, 10) : 0;
			// A counter of 0 means the topic has no seq space (never published,
			// cleared, expired or evicted): a nonzero position belongs to a
			// numbering the store no longer holds.
			if (currentSeq > lastSeenSeq || currentSeq === 0) {
				return { truncated: true, missingFrom: target };
			}
			return { truncated: false, missingFrom: null };
		},

		async since(topic, since, epoch) {
			// Reject malformed since values defensively. Negative since
			// would expand `since + 1` to <= 0 and ZRANGEBYSCORE would
			// return every entry in the buffer. Authorization is handled
			// upstream (checkSubscribe gate) for the replay() entrypoint
			// but since() is a direct caller API; this gate protects
			// against buggy host code that forwards client input
			// unchecked.
			if (!Number.isInteger(since) || since < 0) return [];
			// A cursor from another generation points into a sequence that no
			// longer exists: null is the gap answer, checked in the same read.
			if (epoch !== undefined && epoch !== null) {
				const read = await withBreaker(b, () => readGeneration(topic, since, epoch, true));
				return read.stale ? null : decodeMembers(topic, read.raw);
			}
			const raw = await withBreaker(b, () => readStamped(topic, 'xrange', bufKey(topic), '(' + since + '-0', '+'));
			return decodeMembers(topic, raw);
		},

		async read(topic, sinceSeq, epoch) {
			// One read answers the run, the counter and the generation together.
			// Every early answer is incomplete; with a generation the run is
			// complete when the buffer holds every seq after the cursor.
			const valid = Number.isSafeInteger(sinceSeq) && sinceSeq >= 0;
			const read = await withBreaker(b, () => readGeneration(topic, valid ? sinceSeq : Number.MAX_SAFE_INTEGER, epoch, true));
			const answer = { events: [], seq: read.seq, epoch: read.epoch ?? 0, complete: false };
			if (!valid || sinceSeq > read.seq || read.stale) return answer;
			answer.events = decodeMembers(topic, read.raw);
			answer.complete = epoch !== undefined && epoch !== null && !replayHasHole(answer.events, sinceSeq, read.seq);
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
			const replayTopic = '__replay:' + topic;
			// Same input gate as since(): malformed sinceSeq would fall
			// through to `'-'` (entire stream) via the prior ternary.
			// Emit a bare `end` marker so the wire protocol shape is
			// preserved.
			if (!Number.isInteger(sinceSeq) || sinceSeq < 0) {
				platform.send(ws, replayTopic, 'end', { reqId: reqId ?? undefined });
				return;
			}
			if (b) b.guard();

			// The seq counter rides the same RTT as the range read: hole
			// detection, the empty-gap-fill truncation check and the watermark
			// confirmation (see the return below) all need it, and resume is the
			// reconnect-storm hot path, so it must not cost a second round trip.
			// Both keys share the {topic} hash tag, so the pipeline stays
			// single-slot on a cluster. The counter is read FIRST: a publish
			// increments it and adds its entry in one script, so every seq the
			// counter reports is already visible to the range read that follows,
			// and an in-flight publish cannot pass for a missing entry.
			let missedRaw, seqRaw;
			let stale = false;
			try {
				if (epoch !== undefined && epoch !== null) {
					// A cursor with a generation is checked in the same read as the
					// entries. The topic is named by a client, so a missing vacant
					// token is not created: the cursor then reads as stale.
					const read = await readGeneration(topic, sinceSeq, epoch, false);
					stale = read.stale;
					seqRaw = String(read.seq);
					missedRaw = read.raw;
				} else {
					// A pipeline carries only the scripts defined before it was created.
					const touch = topics.readStampDue(topic) ? topics.touchCommand() : null;
					const pipe = redis.pipeline();
					pipe.get(seqKey(topic));
					pipe.xrange(bufKey(topic), '(' + sinceSeq + '-0', '+');
					// The use stamp rides the same round trip (see readStamped).
					if (touch) pipe[touch](2, seqKey(topic), usedKey(topic));
					const results = await pipe.exec();
					if (results[0][0]) throw results[0][0];
					if (results[1][0]) throw results[1][0];
					seqRaw = results[0][1];
					missedRaw = results[1][1];
				}
			} catch (err) {
				b?.failure(err);
				throw err;
			}
			if (stale) {
				// The cursor belongs to a sequence that restarted since it was
				// read: replaying the new one from its offset would splice a
				// foreign history onto the client's view, so report the gap.
				b?.success();
				mTruncations?.inc({ topic: mt(topic) });
				platform.send(ws, replayTopic, 'end', { reqId: reqId ?? undefined, truncated: true });
				return undefined;
			}

			const missed = decodeMembers(topic, missedRaw);
			const currentSeq = seqRaw ? parseInt(seqRaw, 10) : 0;
			const truncated = replayHasHole(missed, sinceSeq, currentSeq);
			b?.success();

			if (truncated) {
				mTruncations?.inc({ topic: mt(topic) });
				platform.send(ws, replayTopic, 'truncated', null);
			}

			for (const msg of missed) {
				platform.send(ws, replayTopic, 'msg', { ...(reqId == null ? {} : { reqId }), seq: msg.seq, event: msg.event, data: msg.data });
			}
			if (missed.length > 0) mReplayed?.inc({ topic: mt(topic) }, missed.length);
			platform.send(ws, replayTopic, 'end', { reqId: reqId ?? undefined, ...(truncated ? { truncated: true } : {}) });
			// Covered watermark for the adapter's recovery barrier: the highest seq
			// this gap-fill actually delivered (XRANGE is id-ascending and the seq
			// IS the stream id's ms part, so the last valid decode is the highest).
			// Everything at or below it is already on the wire, so the barrier
			// dedups its held live frames exactly instead of falling back to the
			// pre-window floor.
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
				client.key('replay:*'),
				(k) => k === topics.seedKey,
				async () => {}
			));
			epochCache.clear();
		},

		async clearTopic(topic) {
			// One script resets the counter to 0, drops the stream and sets the
			// epoch to a new random draw; the next publish continues under it
			// (see the sorted-set backend).
			epochCache.set(topic, await topics.clearTopic(topic, bufKey(topic), ttl));
		},

		/**
		 * Right-to-erasure (`live.forget`): XDEL a user's buffered events from
		 * every topic stream. Scans `replay:streambuf:{*}`, XRANGEs each, maps each
		 * entry through `forgetUserId` (the topic is recovered from the stream key),
		 * and XDELs the matches. Leaves the seq space intact (the holes read as
		 * truncation on resume -> a full rehydrate, the safe outcome). A no-op
		 * without a `forgetUserId` extractor.
		 * @param {string | null} tenantId
		 * @param {string} userId
		 * @returns {Promise<number>} buffered events removed
		 */
		async purgeUser(tenantId, userId) {
			if (!forgetUserId || typeof userId !== 'string' || userId.length === 0) return 0;
			const prefix = client.key('replay:streambuf:{');
			let keys;
			try { keys = await scanKeys(redis, bufKey('*')); } catch { inputDropped('scan_failed', 'erase'); throw incompleteReplayErasure(0); }
			let n = 0;
			let incomplete = false;
			for (const bk of keys) {
				const topic = bk.startsWith(prefix) && bk.endsWith('}') ? bk.slice(prefix.length, bk.length - 1) : '';
				// Same tenant rule as the sorted-set backend and both dead-letter
				// stores. Without it, a deployment on the STREAMS backend still
				// had the cross-tenant erasure the sibling stores just closed -
				// which is worse than never fixing it, because the contract now
				// says it is fixed.
				if (!topicInTenant(tenantId, topic)) continue;
				let entries;
				try { entries = await redis.xrange(bk, '-', '+'); } catch { incomplete = true; inputDropped('read_failed', 'erase'); continue; }
				const toDel = [];
				for (const [id, flat] of entries) {
					const decoded = decodeStreamFields(fieldsToObject(flat), seqFromId(id), topic);
					if (decoded === null) { incomplete = true; inputDropped('corrupt_entry', 'erase'); continue; }
					let uid;
					try { uid = forgetUserId({ topic: decoded.topic, event: decoded.event, data: decoded.data }); } catch { incomplete = true; inputDropped('extractor_failed', 'erase'); continue; }
					if (uid === userId) toDel.push(id);
				}
				if (toDel.length > 0) {
					try { n += await redis.xdel(bk, ...toDel); } catch { incomplete = true; inputDropped('delete_failed', 'erase'); }
				}
			}
			if (incomplete) throw incompleteReplayErasure(n);
			return n;
		},

		/**
		 * Current stored epoch of a topic's seq space (baseline 0 when it
		 * has never reset). The resume hook compares this to the client's
		 * presented epoch.
		 * @param {string} topic
		 * @returns {Promise<number>}
		 */
		currentEpoch(topic) {
			return currentEpoch(topic);
		},

		/**
		 * Synchronous best-effort read of a topic's epoch from the in-process
		 * cache, for the subscribe-ack carrier that cannot await Redis. Wire it
		 * to `platform.topicEpoch`. Baseline 0 for a topic not yet observed.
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
