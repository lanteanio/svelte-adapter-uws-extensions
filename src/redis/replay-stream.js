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

import { needsClusterTag, clusterTag, keySlot } from '../shared/cluster.js';
import { keepClientCommandDataOutOfErrors } from '../shared/command-errors.js';
import { createReplayTopics, parseMaxTopics, CREATED_EPOCH } from './_replay-topics.js';
import { evalCached } from '../shared/eval-cached.js';
import { ScriptWrite, evalWrite } from '../shared/script-write.js';
import { trackWriteShutdown } from '../shared/redis-lifecycle.js';
import { parseReplayOptions, ReplayStorageError, ReplaySerializationError, createResumeHook, sharedReplayOwner } from '../shared/replay-helpers.js';
import { createReplicatedWriter, REPLICATION_CAPACITY } from '../shared/replicated-writer.js';
import { CALLER_FLOOR, CHECK_SEQUENCE, ALLOCATE_SEQUENCE, COUNTER_STATE, DROPPED, RENEWED, OPENED, openSequence, SERVER_NOW, STAMP_REPLAY } from './_replay-sequence.js';
import { features, publishSeq, assertPublishNames, publishedSeq, numberedReplayOptions } from '../shared/replay-sequence.js';
import { replayPublisher, reportedFanout, storageOutcome } from '../shared/replay-outcome.js';
export { features };
import { createReplayReads } from './_replay-read.js';
import { withBreaker } from '../shared/breaker.js';
import { createLruMap } from '../shared/lru-map.js';
import { clearOldTopic, eraseReplayUser } from './_replay-maintenance.js';
import { userIdExtractor } from '../shared/forget-identity.js';
import { SHARED_TOPIC_NS } from '../shared/tenant-topic.js';
import { MAX_REPLAY_EPOCH_CACHE_TOPICS } from '../shared/caps.js';
import { serveReplay, recordResumeEpoch } from '../shared/replay-gate.js';
import { markReplayPlatform } from '../shared/topic-generation.js';
import { decodeStreamFields, replayHasHole, replayLost, replayGap, replayFrom, replayForeign } from '../shared/replay-envelope.js';
import { sendReplay } from '../shared/send-burst.js';
import { createHashFieldTTLProbe } from '../shared/redis-version.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { emitRegisteredFailure, firstReportInProcess } from '../shared/diagnostic.js';
import { createInputDropReporter } from '../shared/input-drops.js';
import { UNSEQUENCED_PUBLISH } from '../shared/sequence-authority.js';
import { defineOptions, describeArgument, describeValue, option } from '../shared/options.js';

/** A mode or ordering refusal returns its name in place of a number. */
const wroteSeq = reply => typeof reply?.[0] === 'number';

/** The idempotent script writes on a fresh entry and, when confirming, on a duplicate. */
const wroteIdempotent = (reply) => reply?.[0] !== 'mode';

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
 * ARGV[8] = random draw for the epoch of a fresh seq space
 * ARGV[9] = '1' to write the seq counter back unchanged on a duplicate, so a
 *           WAIT behind this call covers the entry the dedup cache answers
 *
 * Returns the duplicate flag, sequence, epoch and optional creation marker.
 *
 * The entry stores `event`, `data`, and a `v` version discriminator. The topic
 * is NOT stored: it is already encoded in the per-topic stream key, so writing
 * it into every entry is a redundant per-entry value (Redis stream SAMEFIELDS
 * dedups the field NAMES but never the VALUES). The read path recovers the topic
 * from the key. Legacy entries written before versioning carry no `v` (read as
 * v1) and may carry a `topic` field (ignored).
 *
 * Generation-safe dedup: the dedup VALUE is `epoch:seq`, not a bare seq, so a hit
 * is honored only while the topic, dropped or not, still has that same epoch,
 * or got a new one after a lost event and had that one first.
 * If the seq space reset (clearTopic, or a topic forgotten after a day) between the original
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
 * A fresh seq space takes a new epoch (see
 * PUBLISH_SCRIPT below for the rationale).
 */
const IDMP_PUBLISH_SCRIPT = `
pcall(redis.replicate_commands)
local idmpKey = KEYS[1]
local seqKey = KEYS[2]
local bufKey = KEYS[3]
local epochKey = KEYS[4]
local usedKey = KEYS[5]
local stateKey = KEYS[6]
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

${CALLER_FLOOR}
local live = redis.call('exists', seqKey) == 1
local state = redis.call('get', stateKey)
if live and callerFloor(state) then return {'mode', redis.call('get', seqKey)} end
-- A dropped topic goes on with its number and epoch, and its retries stay retries.
local keptEpoch, keptSeq, keptMode, keptFirst
if not live and state then keptEpoch, keptSeq, keptMode, keptFirst = string.match(state, ${DROPPED}) end
if keptMode == 'f' then return {'mode', keptSeq} end
local function confirmed()
  if not confirm then return end
  if live then redis.call('incrby', seqKey, 0) else redis.call('set', stateKey, state, 'KEEPTTL') end
end
-- The epoch stays text for the dedup value: number formatting of a large
-- epoch is not something the stored value should depend on.
local epochText = keptEpoch or redis.call('get', epochKey) or '0'
-- A new epoch after a lost event leaves the numbers alone, so earlier requests stay known.
local first = live and string.match(state or '', ${RENEWED}) or keptFirst ~= '' and keptFirst or epochText
local curEpoch = tonumber(first)
local cached = redis.call('hget', idmpKey, requestId)
if cached and (live or keptEpoch) then
  local sep = string.find(cached, ':', 1, true)
  if sep == nil then
    -- Legacy bare-seq (pre-versioning) carries no epoch, so it is trustworthy
    -- only while no reset has occurred: once the topic takes an epoch the bare
    -- seq may index an unrelated entry in the restarted numbering.
    if curEpoch == 0 then
      confirmed()
      return {1, tonumber(cached), epochText}
    end
  else
    local cachedEpoch = tonumber(string.sub(cached, 1, sep - 1))
    local cachedSeq = tonumber(string.sub(cached, sep + 1))
    if cachedEpoch == curEpoch then
      confirmed()
      return {1, cachedSeq, epochText}
    end
  end
end

${SERVER_NOW}
-- Check the absolute field expiry before any write, including XADD.
if hexpire and idmpTtl * 1000 + now > 70368744177663 then
  return redis.error_reply('REPLAY_IDMP_PUBLISH: idempotencyTtl exceeds the hash field expiry range')
end

if not live then
  ${CREATED_EPOCH}
  redis.call('unlink', bufKey)
  epochText = keptEpoch or (tonumber(state) and state) or createdEpoch(epochKey, ARGV[8])
  redis.call('set', epochKey, epochText)
  if keptEpoch and keptSeq ~= '0' then redis.call('set', seqKey, keptSeq) end
  if not keptEpoch then first = epochText end
end
${COUNTER_STATE}
local seq = redis.call('incr', seqKey)
local id = seq .. '-0'
redis.call('xadd', bufKey, 'MAXLEN', '~', maxSize, id, 'v', '1', 'event', event, 'data', data)

redis.call('hset', idmpKey, requestId, first .. ':' .. seq)
if idmpTtl > 0 then
  if hexpire then
    redis.call('hpexpire', idmpKey, idmpTtl * 1000, 'FIELDS', 1, requestId)
  else
    redis.call('expire', idmpKey, idmpTtl)
  end
end

${STAMP_REPLAY}
return {0, seq, epochText, not live and (keptEpoch and string.sub(state, -1) ~= 'e' and 'returned' or 'created') or nil}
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
 * ARGV[5] = random draw for the epoch of a fresh seq space
 *
 * Returns the sequence, epoch and an optional creation marker.
 *
 * The entry stores `event`, `data`, and a `v` version discriminator; the topic
 * lives in the per-topic stream key, so storing it per entry is a redundant
 * value the reader recovers from the key. Legacy entries carry no `v` (read as
 * v1) and may carry a `topic` field (ignored).
 *
 * A missing seq key means a brand-new topic, one that was dropped, or one gone
 * for longer than its record. A dropped topic goes on with the number and epoch
 * of its record. Otherwise the numbering restarts, and the topic takes a new epoch in the same atomic script, an opaque random value
 * different from the epoch still stored for the topic. A resuming client holding an earlier epoch
 * then mismatches and re-reads instead of trusting an offset into the
 * restarted numbering. A stale stream left in the slot is dropped first; its
 * top id would otherwise refuse the restarted ids.
 */
const WRITE_EVENT = `
pcall(redis.replicate_commands)
local seqKey = KEYS[1]
local bufKey = KEYS[2]
local epochKey = KEYS[3]
local usedKey = KEYS[4]
local stateKey = KEYS[5]
local maxSize = tonumber(ARGV[1])
local ttl = tonumber(ARGV[2])
local event = ARGV[3]
local data = ARGV[4]
local drawn = tonumber(ARGV[5])
if maxSize == nil or ttl == nil or drawn == nil then
  return redis.error_reply('REPLAY_PUBLISH: maxSize/ttl/epoch must be numeric')
end
${CALLER_FLOOR}
${CHECK_SEQUENCE}
${openSequence(CREATED_EPOCH)}${ALLOCATE_SEQUENCE}
local id = seqText .. '-0'
if given == '' then
  redis.call('xadd', bufKey, 'MAXLEN', '~', maxSize, id, 'v', '1', 'event', event, 'data', data)
else
  -- Caller numbering can skip arbitrary values. Record the last actual
  -- eviction instead of treating gaps before the first survivor as losses.
  local count = redis.call('xlen', bufKey)
  if count == 0 and floor and current and current ~= '0' then
    -- The buffer had expired: everything before this event is gone.
    redis.call('set', stateKey, 'f:' .. current, 'KEEPTTL')
  end
  if count >= maxSize then
    local old = redis.call('xrange', bufKey, '-', '+', 'COUNT', count - maxSize + 1)
    local removedId = old[#old][1]
    local removed = string.sub(removedId, 1, string.find(removedId, '-', 1, true) - 1)
    local currentFloor = floor and tonumber(floor) or (seqNum - 1)
    if tonumber(removed) > currentFloor then redis.call('set', stateKey, 'f:' .. removed, 'KEEPTTL') end
  end
  redis.call('xadd', bufKey, 'MAXLEN', '=', maxSize, id, 'v', '1', 'event', event, 'data', data)
end

`;
const RETAIN_EVENT = `${SERVER_NOW}${STAMP_REPLAY}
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


function fieldsToObject(arr) {
	const obj = {};
	for (let i = 0; i < arr.length; i += 2) obj[arr[i]] = arr[i + 1];
	return obj;
}

function seqFromId(id) {
	const dash = id.indexOf('-');
	return dash === -1 ? parseInt(id, 10) : parseInt(id.slice(0, dash), 10);
}

// Redis hash-field expiration times use 46 bits, in milliseconds.
const MAX_IDEMPOTENCY_TTL = Math.floor((2 ** 46 - 1) / 1000);

function checkIdempotencyTtl(value) {
	if (!Number.isInteger(value) || value < 0 || value > MAX_IDEMPOTENCY_TTL) {
		throw new Error(`redis stream replay: idempotencyTtl must be a non-negative integer up to ${MAX_IDEMPOTENCY_TTL}, got ${describeValue(value)}`);
	}
}

const validateOptions = defineOptions({
	renamedTtl: true,
	// Reached through createReplay({ storage: 'stream' }); the shared name
	// lets one unknown-key set warn once across both entry points.
	factory: 'createReplay',
	label: 'redis stream replay',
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
	checkIdempotencyTtl(defaultIdempotencyTtl);
	if (options.forgetUserId !== undefined && typeof options.forgetUserId !== 'function') {
		throw new Error('redis stream replay: forgetUserId must be a function ({ topic, event, data }) => userId');
	}
	// Right-to-erasure: maps a buffered event to its authoring userId so
	// `live.forget` can XDEL the user's stream entries. Unset => not purgeable.
	const forgetUserId = userIdExtractor('redis stream replay', options.forgetUserId);
	const { forgetTenantId } = options;
	const sharedOwner = sharedReplayOwner('redis stream replay', options.forgetUserId, forgetTenantId);
	// Refuse a shared event no purge could attribute. A purge reads the stored
	// JSON, so this check does too.
	function checkSharedOwner(platform, topic, event, payload, given) {
		if (!sharedOwner || !topic.startsWith(SHARED_TOPIC_NS)) return;
		try { sharedOwner({ topic, event, data: JSON.parse(payload) }); }
		catch (error) { throw losses.refuse(platform, topic, given, error); }
	}
	const redis = client.redis;
	trackWriteShutdown(redis);
	const tagRequired = needsClusterTag(client);
	const outerPrefix = redis.options?.keyPrefix || '';
	if (ttl === 0 && !forgetUserId && firstReportInProcess(EXTENSIONS_ERROR_IDS.REDIS_REPLAY_STREAM_RETENTION_UNBOUNDED)) {
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REDIS_REPLAY_STREAM_RETENTION_UNBOUNDED);
	}

	// Soft per-field-hash-TTL gate for the dedup cache: HPEXPIRE each
	// requestId field on servers that support it (Redis 7.4+/Valkey 9.0+) so an
	// abandoned dedup entry self-expires instead of the whole hash's TTL sliding
	// forever; older servers keep the whole-hash EXPIRE fallback. Probed once,
	// awaited on the publish path (resolved after first use), never throws.
	const hexpireProbe = createHashFieldTTLProbe(redis);
	const pendingProbes = new Map();
	// Keep the gate until the last waiter sends its append. A publish from
	// another microtask can arrive between any two resumed waiters.
	function releaseProbe(topic, gate) {
		if (--gate.waiters === 0) pendingProbes.delete(topic);
	}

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
		const legacy = client.key('replay:idmp:' + producerId + ':{' + clusterTag(topic, tagRequired) + '}');
		if (tagRequired && producerId.includes('{') && keySlot(outerPrefix + legacy) !== keySlot(outerPrefix + seqKey(topic))) {
			// Preserve every usable legacy dedup hash, including a producer
			// whose own tag already routes to the topic's slot.
			return client.key('replay:idmp2:{' + topic + '}:' + JSON.stringify([topic, producerId]));
		}
		return legacy;
	}

	function seqKey(topic) {
		return client.key('replay:seq:{' + clusterTag(topic, tagRequired) + '}');
	}

	function bufKey(topic) {
		return client.key('replay:streambuf:{' + clusterTag(topic, tagRequired) + '}');
	}

	// Per-topic seq-space epoch. Same hash tag as seq:/buf: so all keys for
	// one topic co-locate on one slot (the publish eval touches all of them).
	// Its value is an opaque random draw made when the seq space is created,
	// so the key may expire: a forgotten topic draws again.
	function epochKey(topic) {
		return client.key('replay:epoch:{' + clusterTag(topic, tagRequired) + '}');
	}

	// Last publish time, read by `maxTopics` eviction (see _replay-topics.js).
	function usedKey(topic) {
		return client.key('replay:used:{' + clusterTag(topic, tagRequired) + '}');
	}

	function vacantKey(topic) {
		return client.key('replay:vacant:{' + clusterTag(topic, tagRequired) + '}');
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
		onEvicted: () => mEvictions?.inc(),
		onSeeded: (count) => {
			if (count > maxTopics && firstReportInProcess(EXTENSIONS_ERROR_IDS.REDIS_REPLAY_TOPICS_OVER_CAP)) {
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REDIS_REPLAY_TOPICS_OVER_CAP, { attributes: { topics: count, maxTopics } });
			}
		}
	});

	const losses = topics.losses(epochCache);
	const { currentEpoch, currentEpochs, currentSeq, readGeneration, readStamped } = createReplayReads({
		redis, topics, epochCache, ttl, b, bufKey, outdated: losses.outdated, stream: true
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

	async function replayGranted(ws, topic, sinceSeq, send, reqId, epoch, event, platform, preAuthorized) {
		// Same input gate as since(): malformed sinceSeq would fall
		// through to `'-'` (entire stream) via the prior ternary.
		// Emit a bare `end` marker so the wire protocol shape is
		// preserved.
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
		return currentSeq >= sinceSeq && !foreign ? sinceSeq : undefined;
	}

	const tracker = {
		get features() { return features; },
		sharedParticipantKeys: sharedOwner !== null,
		tellsLostEvents: true,
		destroy() { losses.stop(); topics.destroy(); writer?.destroy(); },
		async publishIdempotent(platform, topic, event, data, opts) {
			assertPublishNames(topic, event);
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
			checkIdempotencyTtl(idmpTtl);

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
				if (payload === undefined) throw new TypeError(`replay: data has no JSON representation (${typeof data})`);
			} catch (err) {
				throw losses.refuse(platform, topic, undefined, new ReplaySerializationError('publishIdempotent', err));
			}
			if (Buffer.byteLength(payload) > maxDataBytes) {
				throw losses.refuse(platform, topic, undefined, new ReplaySerializationError('publishIdempotent', new Error(`redis stream replay: data exceeds maxDataBytes (${maxDataBytes} bytes)`)));
			}
			checkSharedOwner(platform, topic, event, payload);

			// Resolve the per-field-TTL capability (cached after the first probe;
			// the first publish awaits one INFO round trip, subsequent ones read
			// the resolved value). Passed into the Lua so the dedup field gets an
			// HPEXPIRE where supported and a whole-hash EXPIRE fallback otherwise.
			markReplayPlatform(platform);
			// An ordinary append must not pass a pending idempotent append
			// while the connection learns its field-expiry capability.
			let hexOk = hexpireProbe.known();
			let gate = pendingProbes.get(topic);
			if (hexOk === null || gate) {
				if (!gate) {
					gate = { ready: hexpireProbe.ready(), waiters: 0 };
					pendingProbes.set(topic, gate);
				}
				gate.waiters++;
				try { hexOk = await gate.ready; }
				finally { releaseProbe(topic, gate); }
			}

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
						[requestId, maxSize, ttl, idmpTtl, event, payload, hexOk ? '1' : '0', topics.appendEpoch(), '1'], wroteIdempotent);
					result = replication.reply;
				} else {
					result = await withBreaker(b, () =>
						evalCached(redis, IDMP_PUBLISH_SCRIPT, 6, ik, sk, bk, ek, uk, vacantKey(topic),
							requestId, maxSize, ttl, idmpTtl, event, payload, hexOk ? '1' : '0', topics.appendEpoch(), '0')
					);
				}
			} catch (err) {
				losses.lost(platform, topic, false);
				if (err?.code === REPLICATION_CAPACITY) throw err;
				topics.remember(topic);
				throw new ReplayStorageError('publishIdempotent', err);
			}
			if (result[0] === 'mode') publishedSeq(result, undefined);
			const isDuplicate = Number(result[0]) === 1;
			const seq = Number(result[1]);
			if (result[2] != null) epochCache.set(topic, Number(result[2]));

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
			const created = topics.opened(result[3]);
			if (replication !== null) {
				try { writer.confirm(replication, mReplications, mReplicationTimeouts); }
				catch (error) {
					losses.lost(platform, topic, true);
					if (created) await topics.register(topic, null);
					throw error;
				}
			}
			if (isDuplicate) return { seq, isDuplicate: true };
			let delivery;
			try {
				delivery = platform.publish(topic, event, data, Number.isInteger(seq) && seq >= 1 ? numberedReplayOptions(seq, result[2]) : UNSEQUENCED_PUBLISH);
			} catch (error) {
				losses.lost(platform, topic, true);
				if (created) await topics.register(topic);
				throw error;
			}
			try {
				if (created) await Promise.all([delivery, topics.register(topic)]);
				else await delivery;
			} catch (error) {
				losses.lost(platform, topic, true);
				throw error;
			}
			return { seq, isDuplicate: false };
		},

		async publish(platform, topic, event, data, options) {
			const given = publishSeq(options);
			assertPublishNames(topic, event);
			const seqArg = given === undefined ? '' : String(given);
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
				if (payload === undefined) throw new TypeError(`replay: data has no JSON representation (${typeof data})`);
			} catch (err) {
				throw losses.refuse(platform, topic, given, new ReplaySerializationError('publish', err));
			}
			if (Buffer.byteLength(payload) > maxDataBytes) {
				throw losses.refuse(platform, topic, given, new ReplaySerializationError('publish', new Error(`redis stream replay: data exceeds maxDataBytes (${maxDataBytes} bytes)`)));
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
				const gate = pendingProbes.get(topic);
				if (gate) {
					gate.waiters++;
					try { await gate.ready; }
					finally { releaseProbe(topic, gate); }
				}
				const drawn = topics.appendEpoch();
				if (writer) {
					replication = await writer.run(b, PUBLISH_SCRIPT, [sk, bk, ek, uk, vacantKey(topic)], [maxSize, ttl, event, payload, drawn, seqArg], wroteSeq, write);
					seq = replication.reply;
				} else {
					seq = await withBreaker(b, () =>
						evalWrite(redis, write, PUBLISH_SCRIPT, 5, sk, bk, ek, uk, vacantKey(topic), maxSize, ttl, event, payload, drawn, seqArg)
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
					emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REDIS_REPLAY_STREAM_STORAGE_FALLBACK, {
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
				throw new Error(`redis stream replay: lastSeenSeq must be a non-negative integer, got ${describeArgument(lastSeenSeq)}`);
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
			const raw = await withBreaker(b, () => readStamped(topic, 'xrange', bk, '(' + since + '-0', '+'));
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
			epochCache.clear();
			await topics.reset();
		},

		async clearTopic(topic) {
			// One script resets the counter to 0, drops the stream and sets the
			// epoch to a new random draw; the next publish continues under it
			// (see the sorted-set backend).
			epochCache.set(topic, await topics.clearTopic(topic, bufKey(topic), ttl));
			await withBreaker(b, () => clearOldTopic(client, 'replay:streambuf:', topic));
		},

		/**
		 * Right-to-erasure (`live.forget`): XDEL a user's buffered events from
		 * every topic stream. Scans `replay:streambuf:*`, which includes the
		 * keys 0.5 left, XRANGEs each, maps each
		 * entry through `forgetUserId` (the topic is recovered from the stream key),
		 * and XDELs the matches. Room owner entries are matched by their key and
		 * never reach the extractor; without one only the `:owner` topics are
		 * read. Leaves the seq space intact (the holes read as truncation on
		 * resume -> a full rehydrate, the safe outcome).
		 * @param {string | null} tenantId
		 * @param {string} userId
		 * @returns {Promise<number>} buffered events removed
		 */
		purgeUser(tenantId, userId) {
			return eraseReplayUser(client, tenantId, userId, forgetUserId, forgetTenantId, inputDropped, vacantKey, true,
				([id, fields], topic) => decodeStreamFields(fieldsToObject(fields), seqFromId(id), topic));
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
