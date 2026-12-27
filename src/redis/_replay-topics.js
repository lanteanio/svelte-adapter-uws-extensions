/**
 * Topic bookkeeping shared by the sorted-set and stream Redis replay
 * backends: the `maxTopics` registry that bounds how many topics keep replay
 * state, and the epoch every new seq space is given.
 *
 * Epochs. As in the adapter, an epoch is an opaque random 32-bit integer,
 * compared only for equality: it comes from the runtime RNG when a topic's
 * seq space is created or recreated and is stored with it. A topic that was
 * cleared, or gone for longer than its record, takes a new one, and the creating
 * script makes sure it differs from the epoch still stored for the topic, if any. The appends of a store share one
 * draw until a topic was created with it (see CREATED_EPOCH).
 * The accepted failure is a 2^-32 collision with an epoch the topic had before
 * and no longer stores: one missed reset, never corruption.
 *
 * Registry. `replay:topics:{replay-topics}` is a sorted set of topics scored
 * by last use. It is written only when a topic is created or cleared and when
 * eviction settles, never by a steady publish or by a read, so it adds no
 * traffic to the hot path and no shared slot to it. Publishes and reads stamp
 * `replay:used:{topic}` in the topic's own slot instead (reads at most once a
 * minute per topic per process); when the registry is over `maxTopics`, its
 * lowest-scored entries are checked against that stamp, and an entry used
 * since it was scored is moved up rather than evicted. An entry is evicted only
 * when its stamp is no newer than its score, which makes it the least recently
 * used topic. Eviction deletes the events and leaves a record with the topic's
 * number and epoch in `replay:vacant:{topic}` for a day, so the next event goes
 * on from there. `replay:dropped:{replay-topics}` scores those topics by when
 * they were dropped and bounds how many are remembered; they do not count as
 * topics in use. Every time is the Redis server's (TIME), so instance clock skew
 * does not reorder topics.
 *
 * Seeding. Topics stored before the registry existed are enrolled once per
 * deployment by a scan of the replay keys. Neither buffer stores a time per
 * entry. With `ttlSeconds > 0`, the last publish is estimated from the seq key's
 * remaining TTL, and without one it ranks as least recently used until a
 * publish or read after the upgrade stamps it. A topic left with an epoch but
 * no seq key has no seq space; the scan deletes those leftovers instead of
 * enrolling them. One instance holds a lease and scans; the
 * cursor is kept in `replay:seed:{replay-topics}`, so a pass that fails resumes
 * where it stopped, and other instances do not scan. New topics enter the
 * registry immediately. Only eviction waits for the scan.
 *
 * @module svelte-adapter-uws-extensions/redis/_replay-topics
 */

import { guardRedisConnection, reportRedisErrors } from '../shared/redis-connection.js';
import { closeConnection } from '../shared/redis-subscriber.js';
import { evalCached, evalCachedName } from '../shared/eval-cached.js';
import { allMasters, clusterTag, execMultiSlot, firstCommandError, isCluster, needsClusterTag } from '../shared/cluster.js';
import { escapeScanLiteral, scanAndUnlink, scanEach } from '../shared/redis-scan.js';
import { withBreaker } from '../shared/breaker.js';
import { tryBehind } from '../shared/breaker-admission.js';
import { ConnectionError } from '../shared/errors.js';
import { createLruMap } from '../shared/lru-map.js';
import { MAX_REPLAY_EPOCH_CACHE_TOPICS, REPLAY_READ_USE_INTERVAL_MS } from '../shared/caps.js';
import { monotonicNow, randomUuid, randomU32 } from '../shared/runtime.js';
import { describeValue } from '../shared/options.js';
import { DROPPED_TOPIC_SECONDS, MAX_DROPPED_TOPICS, countReturns } from '../shared/replay-dropped.js';
import { emitRegisteredFailure, firstReportInProcess } from '../shared/diagnostic.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { CALLER_FLOOR, DROPPED, DROPPED_MS, RENEWED } from './_replay-sequence.js';
import { createReplayLosses } from '../shared/replay-loss.js';

/** Registry entries checked per eviction round. */
const EVICTION_BATCH = 16;

/**
 * Eviction rounds per reservation. A round ends early when every candidate
 * was evicted; candidates used since they were scored are moved up and the
 * next lowest are checked.
 */
const EVICTION_ROUNDS = 4;

/** Registry entries removed at once by clear(). */
const CLEAR_BATCH = 100;

/** Seed lease; extended on every scanned batch. */
const SEED_LEASE_MS = 30_000;

/** A process that lost the lease, or failed, tries again at most this often. */
const SEED_RETRY_MS = 10_000;

/**
 * The epoch a new seq space takes: the drawn value, unless that equals the
 * epoch still stored for the topic, in which case the next value (wrapping
 * within 1 .. 2^32 - 1). Returned as text, as stored.
 */
export const FRESH_EPOCH = `
local function freshEpoch(epochKey, drawn)
  if redis.call('get', epochKey) == drawn then
    return string.format('%.0f', tonumber(drawn) % 4294967295 + 1)
  end
  return drawn
end
`;

/**
 * The epoch of a seq space created by an append. The appends sent before the
 * reply to a creation share its draw, and the topic can be evicted and
 * created again among them, so the draw is hashed with the server's time in
 * microseconds. Goes into the creating branch: an append to an existing topic
 * does not need the functions.
 */
export const CREATED_EPOCH = `
${FRESH_EPOCH}
local function createdEpoch(epochKey, drawn)
  local t = redis.call('time')
  local hash = redis.sha1hex(drawn .. ':' .. t[1] .. ':' .. t[2])
  return freshEpoch(epochKey, string.format('%.0f', tonumber(string.sub(hash, 1, 8), 16) % 4294967295 + 1))
end
`;

/**
 * The generation of a topic with no seq space: a token in
 * `replay:vacant:{topic}` that the topic's next seq space adopts as its
 * epoch, so a cursor read while the topic was empty stays current across its
 * first publish. `create` draws the token when there is none (a draw that
 * differs from any epoch left behind, as FRESH_EPOCH draws) and refreshes its
 * TTL; without `create` an absent token answers false, so a read named by a
 * client never adds a key. A dropped topic answers its epoch, its number and 'f'
 * when callers number it. Needs FRESH_EPOCH in the same script.
 */
export const VACANT_EPOCH = `
local function vacantEpoch(epochKey, vacantKey, drawn, ttl, create)
  local token = redis.call('get', vacantKey)
  local keptEpoch, keptSeq, keptMode = string.match(token or '', ${DROPPED})
  if keptEpoch then return keptEpoch, keptSeq, keptMode end
  if tonumber(token) then
    if create then redis.call('expire', vacantKey, ttl) end
    return token
  end
  if not create then return false end
  token = freshEpoch(epochKey, drawn)
  redis.call('set', vacantKey, token, 'EX', ttl)
  return token
end
`;

/** How long a vacant token lives without a read refreshing it, when `ttlSeconds` is zero. */
export const VACANT_TTL_SECONDS = 86_400;

/**
 * A topic's current generation, shared by both Redis buffers: the epoch of its
 * seq space ('0' for a seq space stored before epochs existed), or its vacant
 * token when it has none. ARGV[3] '1' draws and stores an absent token; '0'
 * answers '' for it instead.
 *
 * KEYS[1] = seq, KEYS[2] = epoch, KEYS[3] = vacant token
 * ARGV[1] = drawn epoch, ARGV[2] = vacant token TTL seconds, ARGV[3] = '1' to create
 */
export const EPOCH_SCRIPT = `
-- REPLAY_EPOCH_V1
${FRESH_EPOCH}
${VACANT_EPOCH}
if redis.call('exists', KEYS[1]) == 1 then
  return redis.call('get', KEYS[2]) or '0'
end
local epoch = vacantEpoch(KEYS[2], KEYS[3], ARGV[1], tonumber(ARGV[2]), ARGV[3] == '1')
return epoch or ''
`;

/**
 * Give a topic a new epoch after an event that was not stored. The entries and
 * the number stay, only cursors from before become outdated. Callers read past
 * the epoch, so the floor of a topic they number goes up to the refused number;
 * a dropped one keeps no floor and starts as a vacant topic. A topic without
 * any state gets one as a vacant topic, so the answer always follows a write. Returns the epoch.
 *
 * The new epoch is the server's time in units of 10 ms. When several servers
 * lose events of one topic, the first new epoch after their last loss does for
 * all of them. A drawn epoch looks that young once in four million times.
 *
 * KEYS[1] = seq, KEYS[2] = epoch, KEYS[3] = vacant token
 * ARGV[1] = units since the loss, ARGV[2] = refused number, ARGV[3] = vacant token TTL seconds
 */
const RENEW_EPOCH_SCRIPT = `
-- REPLAY_RENEW_EPOCH
pcall(redis.replicate_commands)
local live = redis.call('exists', KEYS[1]) == 1
local state = redis.call('get', KEYS[3]) or ''
local keptEpoch, keptSeq, keptMode, keptFirst = string.match(state, ${DROPPED})
local old = live and (redis.call('get', KEYS[2]) or '0') or keptEpoch or tonumber(state) and state
local t = redis.call('time')
local at = (tonumber(t[1]) * 100 + math.floor(tonumber(t[2]) / 10000)) % 4294967295
if old and (at - (tonumber(old) - 1)) % 4294967295 + 1 < tonumber(ARGV[1]) then return old end
local epoch = string.format('%.0f', at + 1)
if epoch == old then epoch = string.format('%.0f', (at + 1) % 4294967295 + 1) end
if not live then
  if not keptEpoch or keptMode == 'f' then
    redis.call('set', KEYS[3], epoch, 'EX', ARGV[3])
  else
    local first = keptFirst ~= '' and keptFirst or keptEpoch
    redis.call('set', KEYS[3], 'd:' .. epoch .. ':' .. keptSeq .. 'o' .. first .. (string.sub(state, -1) == 'e' and 'e' or ''), 'KEEPTTL')
  end
  return epoch
end
-- A key that an earlier version left out lives as long as the number.
local left = redis.call('pttl', KEYS[1])
local function keep(key, value)
  redis.call('set', key, value, 'KEEPTTL')
  if left > 0 and redis.call('pttl', key) < 0 then redis.call('pexpire', key, left) end
end
keep(KEYS[2], epoch)
if string.sub(state, 1, 2) == 'f:' then
  if tonumber(ARGV[2]) > tonumber(string.sub(state, 3)) then keep(KEYS[3], 'f:' .. ARGV[2]) end
elseif not string.match(state, ${RENEWED}) then
  keep(KEYS[3], 'c:' .. old)
end
return epoch
`;

/** Server time in ms, read by every script that stamps a use. */
const NOW_MS = `
local serverTime = redis.call('time')
local nowMs = tonumber(serverTime[1]) * 1000 + math.floor(tonumber(serverTime[2]) / 1000)
`;

/**
 * Record the topic as used now. Returns `{seeded, topic1, score1, ...}` with
 * the lowest-scored registry entries when the registry holds more than
 * `maxTopics` topics. The reserving topic is never a candidate: its score can
 * tie the lowest one, and skipping it then would leave the store over the cap.
 *
 * KEYS[1] = seed state hash, KEYS[2] = registry, KEYS[3] = dropped topics
 * ARGV[1] = topic, ARGV[2] = maxTopics, ARGV[3] = batch, rest = missed registrations
 */
const RESERVE_SCRIPT = `
-- REPLAY_TOPIC_RESERVE
pcall(redis.replicate_commands)
local seedKey = KEYS[1]
local registryKey = KEYS[2]
local topic = ARGV[1]
local maxTopics = tonumber(ARGV[2])
local batch = tonumber(ARGV[3])
if maxTopics == nil or batch == nil then
  return redis.error_reply('REPLAY_TOPIC_RESERVE: maxTopics/batch must be numeric')
end
${NOW_MS}
local seeded = 0
if redis.call('hget', seedKey, 'seeded') == '1' then
  seeded = 1
else
  -- Another instance can own the scan. Tell it which creation to protect.
  redis.call('hset', seedKey, 'latest', topic)
end
-- Invalidate any outstanding settlement, even if Redis TIME has not
-- advanced since the eviction. A missed reply might be for an existing
-- topic, or for a write that never reached Redis. Check its use stamp
-- before evicting any older entry for it.
for i = 4, #ARGV do
  local prior = tonumber(redis.call('zscore', registryKey, ARGV[i]))
  redis.call('zadd', registryKey, prior and prior + 1 or 0, ARGV[i])
end
redis.call('zrem', KEYS[3], topic)
local prior = tonumber(redis.call('zscore', registryKey, topic))
if prior and prior >= nowMs then nowMs = prior + 1 end
redis.call('zadd', registryKey, nowMs, topic)
local over = redis.call('zcard', registryKey) - maxTopics
local reply = {seeded}
if over > 0 then
  if over > batch then
    over = batch
  end
  local candidates = redis.call('zrange', registryKey, 0, over, 'WITHSCORES')
  for i = 1, #candidates, 2 do
    if #reply >= 1 + over * 2 then
      break
    end
    if candidates[i] ~= topic then
      reply[#reply + 1] = candidates[i]
      reply[#reply + 1] = candidates[i + 1]
    end
  end
end
return reply
`;

/**
 * The lowest-scored registry entries while the registry is over the cap,
 * leaving out the topic being created (see RESERVE_SCRIPT).
 *
 * KEYS[1] = registry
 * ARGV[1] = maxTopics, ARGV[2] = batch, ARGV[3] = topic being created
 */
const CANDIDATES_SCRIPT = `
-- REPLAY_TOPIC_CANDIDATES
local registryKey = KEYS[1]
local maxTopics = tonumber(ARGV[1])
local batch = tonumber(ARGV[2])
local topic = ARGV[3]
if maxTopics == nil or batch == nil then
  return redis.error_reply('REPLAY_TOPIC_CANDIDATES: maxTopics/batch must be numeric')
end
local over = redis.call('zcard', registryKey) - maxTopics
if over <= 0 then
  return {}
end
if over > batch then
  over = batch
end
local candidates = redis.call('zrange', registryKey, 0, over, 'WITHSCORES')
local reply = {}
for i = 1, #candidates, 2 do
  if #reply >= over * 2 then
    break
  end
  if candidates[i] ~= topic then
    reply[#reply + 1] = candidates[i]
    reply[#reply + 1] = candidates[i + 1]
  end
end
return reply
`;

/**
 * Evict one topic unless it was used since its registry score. Runs in the
 * topic's own slot, so the check and the delete are atomic against a publish
 * or a read stamping the topic. Returns {1, newer use stamp} when the topic
 * was used since, else {0, keys removed, 'd'}. The topic's number and epoch stay
 * behind in the vacant token's key, where the next event finds them. An entry
 * whose keys had already expired answers {0, 0, ''}.
 *
 * KEYS[1] = seq, KEYS[2] = sorted-set buffer, KEYS[3] = stream buffer,
 * KEYS[4] = epoch, KEYS[5] = use stamp, KEYS[6] = vacant token
 * ARGV[1] = registry score the candidate was read with
 */
const EVICT_SCRIPT = `
-- REPLAY_TOPIC_EVICT
local seen = tonumber(ARGV[1])
if seen == nil then
  return redis.error_reply('REPLAY_TOPIC_EVICT: score must be numeric')
end
local used = tonumber(redis.call('get', KEYS[5]) or '0') or 0
if used > seen then
  return {1, used}
end
local seq = redis.call('get', KEYS[1])
local state = redis.call('get', KEYS[6])
if not seq and not (state and string.match(state, ${DROPPED})) then
  return {0, redis.call('unlink', KEYS[1], KEYS[2], KEYS[3], KEYS[4], KEYS[5], KEYS[6]), ''}
end
if seq then
  ${CALLER_FLOOR}
  local first = string.match(state or '', ${RENEWED})
  local floor = callerFloor(state)
  local epoch = redis.call('get', KEYS[4]) or '0'
  local record = 'd:' .. epoch .. ':' .. seq .. (floor and 'f' or first and 'o' .. first or '')
  if redis.call('exists', KEYS[2]) == 0 and redis.call('exists', KEYS[3]) == 0 then record = record .. 'e' end
  -- A refused number above the last one would be forgotten, see REPLAY_RENEW_EPOCH.
  if floor and tonumber(floor) > tonumber(seq) then record = epoch end
  redis.call('set', KEYS[6], record, 'EX', ${DROPPED_TOPIC_SECONDS})
end
return {0, redis.call('unlink', KEYS[1], KEYS[2], KEYS[3], KEYS[4], KEYS[5]), 'd'}
`;

/**
 * Seed probe for one topic found by the scan. A topic without a seq key has
 * no seq space left (its counter expired or was deleted): its leftover epoch,
 * use stamp and buffers are deleted here and it is not enrolled, returning -2.
 * The record of a dropped topic stays. Otherwise returns the remaining TTL of the
 * use stamp or the buffer in ms (-1 for none), from which the scanning instance
 * estimates the topic's last publish.
 *
 * KEYS[1] = seq, KEYS[2] = sorted-set buffer, KEYS[3] = stream buffer,
 * KEYS[4] = epoch, KEYS[5] = use stamp
 */
const SEED_PROBE_SCRIPT = `
-- REPLAY_SEED_PROBE
if redis.call('exists', KEYS[1]) == 0 then
  redis.call('unlink', KEYS[2], KEYS[3], KEYS[4], KEYS[5])
  local state = redis.call('get', KEYS[6])
  if state and not tonumber(state) and not string.match(state, ${DROPPED}) then redis.call('unlink', KEYS[6]) end
  return -2
end
local left = redis.call('pttl', KEYS[5])
if left < 0 then left = math.max(redis.call('pttl', KEYS[2]), redis.call('pttl', KEYS[3])) end
return math.max(left, -1)
`;

/**
 * Apply eviction outcomes to the registry. Each entry is a triple (topic,
 * score read, new score); an empty new score removes the entry, and 'd' moves it
 * to the dropped topics. An entry whose
 * score changed since it was read belongs to a newer use of the topic (it was
 * recreated or cleared meanwhile) and is left alone. Returns the entries removed
 * and the topics to forget, dropped first, because more are remembered than the
 * limit allows.
 *
 * KEYS[1] = registry, KEYS[2] = dropped topics
 */
const SETTLE_SCRIPT = `
-- REPLAY_TOPIC_SETTLE
pcall(redis.replicate_commands)
local registryKey = KEYS[1]
local removed = 0
local dropped = false
${NOW_MS}
for i = 1, #ARGV, 3 do
  local topic = ARGV[i]
  local current = redis.call('zscore', registryKey, topic)
  if current and tonumber(current) == tonumber(ARGV[i + 1]) then
    if ARGV[i + 2] == '' or ARGV[i + 2] == 'd' then
      redis.call('zrem', registryKey, topic)
      removed = removed + 1
      if ARGV[i + 2] == 'd' then
        dropped = true
        redis.call('zadd', KEYS[2], nowMs, topic)
      end
    else
      redis.call('zadd', registryKey, 'XX', ARGV[i + 2], topic)
    end
  end
end
local forget = {}
if dropped then
  redis.call('zremrangebyscore', KEYS[2], '-inf', nowMs - ${DROPPED_MS})
  local over = math.min(redis.call('zcard', KEYS[2]) - ${MAX_DROPPED_TOPICS}, 100)
  if over > 0 then
    forget = redis.call('zrange', KEYS[2], 0, over - 1)
    redis.call('zremrangebyrank', KEYS[2], 0, over - 1)
  end
end
return {removed, forget}
`;

/** Forget a dropped topic, unless it has a counter again. KEYS[1] = vacant token */
const FORGET_SCRIPT = `
-- REPLAY_TOPIC_FORGET
if string.match(redis.call('get', KEYS[1]) or '', ${DROPPED}) then return redis.call('unlink', KEYS[1]) end
return 0
`;

/**
 * Stamp a read as a use of an existing topic, keeping the topic's expiry.
 * Returns 0 for a topic with no seq space (nothing is created). The counter
 * outlives the events, and the stamp expires with those.
 *
 * KEYS[1] = seq, KEYS[2] = use stamp
 */
export const TOUCH_SCRIPT = `
-- REPLAY_TOPIC_TOUCH
pcall(redis.replicate_commands)
local pttl = redis.call('pttl', KEYS[1])
if pttl == -2 then
  return 0
end
${NOW_MS}
redis.call('set', KEYS[2], nowMs)
if pttl > 0 then
  redis.call('pexpire', KEYS[2], pttl > ${DROPPED_MS} and pttl - ${DROPPED_MS} or pttl)
end
return 1
`;

/**
 * Take or extend the seed lease. Returns 2 when the deployment is already
 * seeded, 1 when this token holds the lease, 0 when another live one does.
 *
 * KEYS[1] = seed state hash
 * ARGV[1] = token, ARGV[2] = lease ms
 */
const SEED_LEASE_SCRIPT = `
-- REPLAY_SEED_LEASE
pcall(redis.replicate_commands)
local seedKey = KEYS[1]
if redis.call('hget', seedKey, 'seeded') == '1' then
  return 2
end
${NOW_MS}
local owner = redis.call('hget', seedKey, 'lease')
local untilMs = tonumber(redis.call('hget', seedKey, 'leaseUntil') or '')
if owner and owner ~= ARGV[1] and untilMs ~= nil and untilMs > nowMs then
  return 0
end
redis.call('hset', seedKey, 'lease', ARGV[1], 'leaseUntil', nowMs + tonumber(ARGV[2]))
return 1
`;

/**
 * Record one scanned batch: enroll its topics (an already registered topic
 * keeps its score), store the node's next cursor and extend the lease. A topic
 * whose age is known is scored at now minus that age; one whose age is not
 * (-1) at 0, the least recently used. Returns 0 when the lease is no longer
 * this token's.
 *
 * KEYS[1] = seed state hash, KEYS[2] = registry
 * ARGV[1] = token, ARGV[2] = lease ms, ARGV[3] = node, ARGV[4] = next cursor
 * ('done' when the node is finished), then pairs of topic and age in ms
 */
const SEED_PROGRESS_SCRIPT = `
-- REPLAY_SEED_PROGRESS
pcall(redis.replicate_commands)
local seedKey = KEYS[1]
local registryKey = KEYS[2]
if redis.call('hget', seedKey, 'lease') ~= ARGV[1] then
  return 0
end
${NOW_MS}
for i = 5, #ARGV, 2 do
  local age = tonumber(ARGV[i + 1])
  local score = 0
  if age ~= nil and age >= 0 then
    score = math.max(nowMs - age, 0)
  end
  redis.call('zadd', registryKey, 'NX', score, ARGV[i])
end
redis.call('hset', seedKey, 'cursor:' .. ARGV[3], ARGV[4])
redis.call('hset', seedKey, 'leaseUntil', nowMs + tonumber(ARGV[2]))
return 1
`;

/**
 * Finish seeding: mark the deployment seeded and drop the scan state. Returns
 * the registry size and latest creation, or an empty reply on lease loss.
 *
 * KEYS[1] = seed state hash, KEYS[2] = registry
 * ARGV[1] = token
 */
const SEED_FINISH_SCRIPT = `
-- REPLAY_SEED_FINISH
local seedKey = KEYS[1]
if redis.call('hget', seedKey, 'lease') ~= ARGV[1] then
  return {}
end
local latest = redis.call('hget', seedKey, 'latest')
redis.call('del', seedKey)
redis.call('hset', seedKey, 'seeded', '1')
return {redis.call('zcard', KEYS[2]), latest}
`;

/**
 * Reset a topic's seq space under a new epoch: the buffer is dropped, the
 * counter restarts at 0 (kept, so the next publish continues under this epoch
 * instead of drawing another) and the epoch and use stamp are set. Returns the
 * epoch stored, which differs from the one it replaces. A topic with no seq
 * space has nothing to reset: it takes its vacant token as the epoch, so a
 * cursor read while it was empty stays current. A dropped topic had events, so
 * it takes a new epoch as well.
 *
 * KEYS[1] = seq, KEYS[2] = buffer, KEYS[3] = epoch, KEYS[4] = use stamp,
 * KEYS[5] = vacant token
 * ARGV[1] = drawn epoch (1 .. 2^32 - 1), ARGV[2] = ttl seconds (0 = none)
 */
const CLEAR_TOPIC_SCRIPT = `
-- REPLAY_CLEAR_TOPIC
pcall(redis.replicate_commands)
local ttl = tonumber(ARGV[2])
if ttl == nil or tonumber(ARGV[1]) == nil then
  return redis.error_reply('REPLAY_CLEAR_TOPIC: epoch/ttl must be numeric')
end
${NOW_MS}
${FRESH_EPOCH}
local seq = redis.call('get', KEYS[1])
local state = not seq and redis.call('get', KEYS[5])
local keptEpoch, keptSeq = string.match(state or '', ${DROPPED})
if keptEpoch then redis.call('set', KEYS[3], keptEpoch) end
local epoch = (tonumber(state) and state) or ((seq or keptSeq) == '0' and redis.call('get', KEYS[3]))
if not epoch then epoch = freshEpoch(KEYS[3], ARGV[1]) end
redis.call('unlink', KEYS[2])
redis.call('set', KEYS[5], 'c')
redis.call('set', KEYS[1], '0')
redis.call('set', KEYS[3], epoch)
redis.call('set', KEYS[4], nowMs)
if ttl > 0 then
  redis.call('expire', KEYS[1], ttl + ${DROPPED_TOPIC_SECONDS})
  redis.call('expire', KEYS[3], ttl + ${DROPPED_TOPIC_SECONDS})
  redis.call('expire', KEYS[4], ttl)
  redis.call('expire', KEYS[5], ttl + ${DROPPED_TOPIC_SECONDS})
end
return tonumber(epoch)
`;

/**
 * Validate and default the `maxTopics` option the same way the in-memory
 * replay plugin does.
 *
 * @param {string} prefix
 * @param {unknown} value
 * @returns {number}
 */
export function parseMaxTopics(prefix, value) {
	if (value !== undefined && (typeof value !== 'number' || !Number.isInteger(value) || value < 1)) {
		throw new Error(`${prefix}: maxTopics must be a positive integer, got ${describeValue(value)}`);
	}
	return value || 100;
}

// A scan cursor is meaningful only on the node that issued it, so stored
// cursors are keyed by node address (by position where none is known).
function nodeName(redis, node, index) {
	if (node === redis) return 'standalone';
	const options = /** @type {any} */ (node).options || {};
	return options.host !== undefined && options.port !== undefined ? String(options.host) + ':' + String(options.port) : 'node' + index;
}

/**
 * @param {import('./index.js').RedisClient} client
 * @param {{
 *   maxTopics: number,
 *   ttl?: number,
 *   breaker?: import('../shared/breaker.js').CircuitBreaker,
 *   onEvicted?: () => void,
 *   onSeeded?: (topics: number) => void
 * }} options
 */
export function createReplayTopics(client, { maxTopics, ttl = 0, breaker: b, onEvicted, onSeeded }) {
	const redis = client.redis;
	const tagRequired = needsClusterTag(client);
	const seedKey = client.key('replay:seed:{replay-topics}');
	const registryKey = client.key('replay:topics:{replay-topics}');
	const droppedKey = client.key('replay:dropped:{replay-topics}');
	const returned = countReturns(maxTopics, () => {
		if (firstReportInProcess(EXTENSIONS_ERROR_IDS.REDIS_REPLAY_DROPPED_TOPICS_IN_USE)) {
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REDIS_REPLAY_DROPPED_TOPICS_IN_USE, { attributes: { maxTopics } });
		}
	});
	const driverPrefix = redis.options?.keyPrefix || '';
	const seqPrefix = driverPrefix + client.key('replay:seq:{');
	const epochPrefix = driverPrefix + client.key('replay:epoch:{');
	const statePrefix = driverPrefix + client.key('replay:vacant:{');

	const keys = {
		seq: (topic) => client.key('replay:seq:{' + clusterTag(topic, tagRequired) + '}'),
		buf: (topic) => client.key('replay:buf:{' + clusterTag(topic, tagRequired) + '}'),
		streambuf: (topic) => client.key('replay:streambuf:{' + clusterTag(topic, tagRequired) + '}'),
		epoch: (topic) => client.key('replay:epoch:{' + clusterTag(topic, tagRequired) + '}'),
		used: (topic) => client.key('replay:used:{' + clusterTag(topic, tagRequired) + '}'),
		vacant: (topic) => client.key('replay:vacant:{' + clusterTag(topic, tagRequired) + '}')
	};

	// An epoch for a new seq space: random, 1 .. 2^32 - 1 (0 is the baseline
	// that means "no seq space").
	function drawEpoch() {
		return (randomU32() % 4294967295) + 1;
	}

	// The draw every append carries. Only a creating append uses it, and a new
	// value per publish would be formatted, sent and stored for nothing.
	let appendDraw = '';
	function appendEpoch() {
		return appendDraw ||= String(drawEpoch());
	}

	// Last read stamp this process sent per topic, bounded like the epoch cache.
	const readStamps = createLruMap(MAX_REPLAY_EPOCH_CACHE_TOPICS);

	let scanner = null;
	let stopped = false;
	function destroy() {
		stopped = true;
		if (scanner) closeConnection(scanner);
	}

	let seedRun = null;
	let seedTriedAt = -Infinity;
	let scanFailed = false;
	function kickSeed(breaker) {
		if (stopped || seedRun || monotonicNow() - seedTriedAt < SEED_RETRY_MS) return;
		seedTriedAt = monotonicNow();
		seedRun = withBreaker(breaker, runSeed).catch(async () => {
			if (stopped) return;
			// A refused scan must not disable the cap on newly registered
			// topics. Retry the scan later and trim what is already known.
			scanFailed = true;
			const latest = await redis.hget(seedKey, 'latest');
			await trimRegistry(latest, await redis.zcard(registryKey));
		}).catch(() => {}).finally(() => { seedRun = null; });
	}

	async function runSeed() {
		const token = randomUuid();
		if (Number(await evalCached(redis, SEED_LEASE_SCRIPT, 1, seedKey, token, SEED_LEASE_MS)) !== 1) return;
		const pattern = escapeScanLiteral(driverPrefix + client.key('replay:')) + '*';
		const nodes = await allMasters(redis);
		for (let index = 0; index < nodes.length; index++) {
			const node = nodes[index];
			const name = nodeName(redis, node, index);
			let cursor = (await redis.hget(seedKey, 'cursor:' + name)) ?? '0';
			if (cursor === 'done') continue;
			if (stopped) return;
			// Redis replies in connection order. A delayed SCAN reply must
			// not hold up an append on the command connection. Only the
			// lease holder opens a scan connection, one primary at a time.
			scanner = node.duplicate({ enableOfflineQueue: true });
			try {
				guardRedisConnection(scanner, false);
				reportRedisErrors(scanner);
				while (cursor !== 'done') {
					if (stopped) return;
					const [next, found] = await scanner.scan(cursor, 'MATCH', pattern, 'COUNT', 100);
					const topics = new Set();
					for (const key of found) {
						if (!key.endsWith('}')) continue;
						if (key.startsWith(seqPrefix)) topics.add(key.slice(seqPrefix.length, -1));
						else if (key.startsWith(epochPrefix)) topics.add(key.slice(epochPrefix.length, -1));
						else if (key.startsWith(statePrefix)) topics.add(key.slice(statePrefix.length, -1));
					}
					const list = [...topics].filter((t) => !tagRequired || (t !== '' && t[0] !== '}'));
					const pairs = [];
					if (list.length > 0) {
						const probe = evalCachedName(redis, SEED_PROBE_SCRIPT);
						const results = await execMultiSlot(redis, list.map((t) =>
							[probe, 6, keys.seq(t), keys.buf(t), keys.streambuf(t), keys.epoch(t), keys.used(t), keys.vacant(t)]));
						for (let i = 0; i < list.length; i++) {
							const [err, pttl] = results[i];
							if (err) throw err;
							const left = Number(pttl);
							// No seq key: a dead leftover, removed by the probe.
							if (left === -2) continue;
							// With a ttl every publish resets the key's expiry, so its
							// remaining TTL tells how long ago the topic was published.
							pairs.push(list[i], ttl > 0 && left > 0 ? Math.max(0, ttl * 1000 - left) : -1);
						}
					}
					const nextCursor = String(next) === '0' ? 'done' : String(next);
					const kept = await evalCached(redis, SEED_PROGRESS_SCRIPT, 2, seedKey, registryKey,
						token, SEED_LEASE_MS, name, nextCursor, ...pairs);
					if (Number(kept) !== 1) return;
					cursor = nextCursor;
				}
			} finally {
				if (!stopped) closeConnection(scanner);
				scanner = null;
			}
		}
		const [count, latest] = await evalCached(redis, SEED_FINISH_SCRIPT, 2, seedKey, registryKey, token);
		if (count == null) return;
		scanFailed = false;
		onSeeded?.(Number(count));
		await trimRegistry(latest, Number(count));
	}

	async function trimRegistry(topic, count) {
		if (count <= maxTopics || topic == null) return;
		// In the worst case every candidate was used more recently than
		// its score. Allow a promotion and a removal per entry, without
		// chasing concurrent activity indefinitely.
		const flat = await evalCached(redis, CANDIDATES_SCRIPT, 1, registryKey, maxTopics, EVICTION_BATCH, topic);
		await evict(flat, topic, count);
	}

	let trimming = null;
	async function evict(flat, topic, count = 0) {
		const rounds = count ? count * 2 : EVICTION_ROUNDS;
		for (let round = 0; round < rounds; round++) {
			if (stopped) return;
			const candidates = [];
			for (let i = 0; i + 1 < flat.length; i += 2) {
				const candidate = String(flat[i]);
				if (candidate !== topic && (!tagRequired || (candidate !== '' && candidate[0] !== '}'))) {
					candidates.push([candidate, String(flat[i + 1])]);
				}
			}
			if (candidates.length === 0) return;
			const name = evalCachedName(redis, EVICT_SCRIPT);
			const results = await execMultiSlot(redis, candidates.map(([t, score]) =>
				[name, 6, keys.seq(t), keys.buf(t), keys.streambuf(t), keys.epoch(t), keys.used(t), keys.vacant(t), score]));
			const settle = [];
			let moved = false;
			for (let i = 0; i < candidates.length; i++) {
				const [err, value] = results[i];
				if (err) continue;
				const [t, score] = candidates[i];
				const [kind, amount, kept] = value;
				if (Number(kind) === 0) {
					settle.push(t, score, kept);
					// Counted only when keys were removed, not for a registry entry
					// whose keys had already expired.
					if (Number(amount) > 0) onEvicted?.();
				} else {
					settle.push(t, score, String(amount));
					moved = true;
				}
			}
			if (!settle.length) return;
			const [removed, forget] = await evalCached(redis, SETTLE_SCRIPT, 2, registryKey, droppedKey, ...settle);
			if (forget.length > 0) {
				const command = evalCachedName(redis, FORGET_SCRIPT);
				await execMultiSlot(redis, forget.map((t) => [command, 1, keys.vacant(t)]));
			}
			// A newer reservation may have invalidated this settlement.
			// Let its own pass choose candidates, protecting its new topic.
			if (!count && !moved && removed < EVICTION_BATCH) return;
			flat = await evalCached(redis, CANDIDATES_SCRIPT, 1, registryKey, maxTopics, EVICTION_BATCH, topic);
		}
		// All of the first candidates may have newer use stamps. Keep the
		// foreground limit, then finish a bounded pass in the background,
		// even if no more topics are created. Share one pass per store.
		if (!count && flat.length && !trimming && !stopped) {
			trimming = redis.zcard(registryKey).then(size => trimRegistry(topic, size))
				.catch(() => {}).finally(() => { trimming = null; });
		}
	}

	// Retry a failed registration on the next creation. A hot topic never
	// touches this set or the registry after its first successful append.
	let missing = new Set();
	function remember(topic, pending = missing) {
		appendDraw = '';
		if (pending.has(topic)) return;
		if (pending.size >= maxTopics) pending.delete(pending.values().next().value);
		pending.add(topic);
	}

	async function register(topic, breaker = b) {
		appendDraw = '';
		if (breaker === null && b && !b.isHealthy) {
			remember(topic);
			return;
		}
		const pending = missing;
		pending.delete(topic);
		const retries = [];
		for (const name of pending) {
			pending.delete(name);
			retries.push(name);
			if (retries.length === EVICTION_BATCH) break;
		}
		try {
			await reserve(topic, retries, breaker);
			return null;
		} catch (error) {
			for (const name of [...retries, topic]) remember(name, pending);
			return { error };
		}
	}

	/** Whether an append opened its topic, from the marker of its script. */
	function opened(marker) {
		if (marker === 'returned') returned();
		return marker === 'created' || marker === 'returned';
	}

	async function registerDelivery(topic, delivery, created, retentionError) {
		const [admission, result] = await Promise.all([created ? register(topic) : null, delivery]);
		if (!admission && !retentionError) return result;
		const errors = [];
		if ('error' in result) errors.push(result.error);
		if (retentionError) errors.push(retentionError);
		if (admission) errors.push(admission.error);
		const error = errors.length === 1 ? errors[0] : new AggregateError(errors, 'Multiple failures after replay append');
		return { outcome: 'retention-failed', persisted: true, broadcasted: result.broadcasted, phase: 'retention', seq: result.seq, error };
	}

	/**
	 * Record `topic` as used and, when the registry is over `maxTopics`, evict
	 * the least recently used topics. Eviction failures do not fail the caller:
	 * the topic's own write still happens and the next creation retries.
	 *
	 * @param {string} topic
	 * @returns {Promise<void>}
	 */
	async function reserve(topic, retries = [], breaker = b) {
		clusterTag(topic, tagRequired);
		const reply = await withBreaker(breaker, () =>
			evalCached(redis, RESERVE_SCRIPT, 3, seedKey, registryKey, droppedKey, topic, maxTopics, EVICTION_BATCH, ...retries));
		if (Number(reply[0]) !== 1) {
			kickSeed(breaker);
			if (!scanFailed) return;
		}
		const candidates = reply.slice(1);
		if (candidates.length > 0) {
			try {
				await withBreaker(breaker, () => evict(candidates, topic));
			} catch {
				// Over the cap until the next creation evicts.
			}
		}
	}

	/**
	 * Whether a read of `topic` should stamp it as used: at most once per
	 * REPLAY_READ_USE_INTERVAL_MS per topic in this process. Records the stamp.
	 *
	 * @param {string} topic
	 * @returns {boolean}
	 */
	function readStampDue(topic) {
		const at = monotonicNow();
		const last = readStamps.get(topic);
		if (last !== undefined && at - last < REPLAY_READ_USE_INTERVAL_MS) return false;
		readStamps.set(topic, at);
		return true;
	}

	/**
	 * Reset a topic's seq space under a new epoch.
	 *
	 * @param {string} topic
	 * @param {string} bufKey - the calling backend's buffer key
	 * @param {number} ttl
	 * @returns {Promise<number>} the new epoch
	 */
	async function clearTopic(topic, bufKey, ttl) {
		const sk = keys.seq(topic);
		const ek = keys.epoch(topic);
		const uk = keys.used(topic);
		const vk = keys.vacant(topic);
		await reserve(topic);
		return Number(await withBreaker(b, () => evalCached(redis, CLEAR_TOPIC_SCRIPT, 5,
			sk, bufKey, ek, uk, vk, drawEpoch(), ttl)));
	}

	/** The lost events of a store, see shared/replay-loss.js. @param {{ set: (topic: string, epoch: number) => void }} epochCache */
	function losses(epochCache) {
		return createReplayLosses(async (topic, lostMs, floor) => {
			// The breaker can belong to a newer client as well.
			if (redis.status === 'end') throw new ConnectionError('redis', 'the connection has ended');
			const epoch = await tryBehind(b, () => evalCached(redis, RENEW_EPOCH_SCRIPT, 3, keys.seq(topic), keys.epoch(topic), keys.vacant(topic),
				Math.floor(lostMs / 10), floor, ttl || VACANT_TTL_SECONDS));
			return Number(epoch);
		}, epochCache, maxTopics);
	}

	const topicPrefixes = Object.keys(keys).map((name) => client.key('replay:' + name + ':{'));
	const idempotencyPrefix = client.key('replay:idmp');

	/** The topic a key belongs to, or null for a key that is not part of a topic's state. */
	function topicOf(key) {
		const prefix = key.endsWith('}') && topicPrefixes.find((p) => key.startsWith(p));
		if (!prefix) return null;
		const topic = key.slice(prefix.length, -1);
		// A Cluster cannot store such a topic: its keys are in different slots.
		return tagRequired && (topic === '' || topic[0] === '}') ? null : topic;
	}

	const unlinkEach = (units) => execMultiSlot(redis, units.filter((unit) => unit.length > 0)
		.map((unit) => /** @type {[string, ...string[]]} */ (['unlink', ...unit])));

	/**
	 * Delete topics with their registry entries, and the keys in `others`. All
	 * keys of a topic go in one command, so a publish finds the whole topic or
	 * none of it. The registry is in another slot: an entry stays when its topic
	 * was registered again after its score was read.
	 */
	async function drop(topics, others = []) {
		const scores = await execMultiSlot(redis, topics.map((t) => ['zscore', registryKey, t]));
		const units = [...topics.map((t) => Object.values(keys).map((key) => key(t))), ...others.map((key) => [key])];
		// Only a Cluster needs a command per slot.
		let replies = await unlinkEach(isCluster(redis) ? units : [units.flat()]);
		// While a slot moves, Redis refuses a command when some of its keys are
		// missing, and a topic has only one of the two buffers. Redis 6.2 and older
		// redirect it back and forth instead. A publish to a topic with missing
		// keys fails the same way, so here they can go one by one.
		const refused = (reply) => /TRYAGAIN|Too many Cluster redirections/.test(reply?.[0]?.message);
		const moving = units.filter((_, i) => refused(replies[i]));
		if (moving.length > 0) {
			replies = [...replies.filter((reply) => !refused(reply)), ...await unlinkEach(moving.flat().map((key) => [key]))];
		}
		const error = firstCommandError([...scores, ...replies]);
		if (error) throw error;
		const settle = topics.flatMap((t, i) => scores[i][1] === null ? [] : [t, scores[i][1], '']);
		if (settle.length > 0) await evalCached(redis, SETTLE_SCRIPT, 2, registryKey, droppedKey, ...settle);
	}

	/** Delete the state of every topic. The seed state stays, so the deployment is not scanned again. */
	async function clear() {
		// Dedup entries name the epoch they belong to and are ignored under any
		// other. They go first, so that none of a topic published during the
		// clear is deleted.
		await scanAndUnlink(redis, escapeScanLiteral(idempotencyPrefix) + '*');
		const [, newest] = await redis.zrange(registryKey, -1, -1, 'WITHSCORES');
		await scanEach(redis, escapeScanLiteral(driverPrefix + client.key('replay:')) + '*', async (found) => {
			const topics = new Set();
			const others = [];
			for (const physical of found) {
				const key = physical.slice(driverPrefix.length);
				if (key === seedKey || key === registryKey || key.startsWith(idempotencyPrefix)) continue;
				const topic = topicOf(key);
				if (topic === null) others.push(key);
				else topics.add(topic);
			}
			await drop([...topics], others);
		});
		// What is left are entries of topics whose keys had expired.
		for (let left = newest === undefined ? 0 : await redis.zcard(registryKey); left > 0; left -= CLEAR_BATCH) {
			await drop(await redis.zrangebyscore(registryKey, '-inf', newest, 'LIMIT', 0, CLEAR_BATCH));
		}
	}

	function reset() {
		missing = new Set();
		appendDraw = '';
		// The scan lease and cursors survive clear(), but topic names must not.
		return withBreaker(b, () => redis.hdel(seedKey, 'latest'));
	}

	return {
		keys, seedKey, registryKey, remember, register, registerDelivery, opened, clear, reset, destroy, clearTopic, losses, readStampDue, drawEpoch, appendEpoch,
		touchCommand: () => evalCachedName(redis, TOUCH_SCRIPT)
	};
}
