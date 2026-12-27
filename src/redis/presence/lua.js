/**
 * Atomic Redis Lua programs + the cross-instance pub/sub envelope event names
 * for the Redis-backed presence tracker. The KEYS
 * arity and the per-user/per-topic hash shapes documented here are load-bearing
 * for cluster correctness (the {topic} hash tag colocates a topic's keys on
 * one slot) - keep them in lockstep with the key builders in keys.js.
 *
 * @module svelte-adapter-uws-extensions/redis/presence/lua
 */

import { JSON_PARTS, JSON_STRICT, JSON_VALIDATION } from '../../shared/json-parts.js';
import { DEPARTURE_HELPER, LEASE_HELPERS } from './lease.js';

const DECODE_HELPER = `
local function decode(raw)
  if not raw then return nil end
  local ok, value = pcall(cjson.decode, raw)
  if ok and type(value) == 'table' then return value end
  return nil
end
`;

// Order membership lifetimes and erasures. A stamp exceeds every earlier one
// Redis still holds for that member, so worker clocks need not agree and a
// clock that steps back cannot put a join before the erasure it followed.
const STAMP_HELPER = `
local function nextStamp(now, joined, erased)
  return math.max(tonumber(now) or 0, (tonumber(joined) or 0) + 1, (tonumber(erased) or 0) + 1)
end
`;

// Redis numbers the writes of a membership, and workers drop the lower number
// when two announcements arrive in the other order. The time in it keeps the
// numbers rising after Redis lost some writes and counts from an older one.
const REVISION_HELPER = `
local function nextRevision(revision, now)
  return math.max((tonumber(revision) or 0) + 1, tonumber(now) or 0)
end
`;

// Announce an identity that a script has just stored, in the same step. From
// ARGV[at] on the caller gives the channel, the most bytes the event may have,
// the event up to its name, and from there to its data. The rest, up to the
// revision, follows as `tail`. Returns 0 when the event is too large or the row
// had members this version does not know.
const ANNOUNCE_HELPER = `
local function announce(at, name, data, row, tail, revision)
  if not ARGV[at] or (row and row.extra) then return 0 end
  local identity = 'true'
  if row and row.fields then
    identity = data .. ',"fields":' .. row.fields
    -- A repeated name takes the later value, that of the field.
    if data == '{}' then data = row.fields
    elseif not string.find(row.fields, '^{%s*}$') then data = string.sub(data, 1, -2) .. ',' .. string.sub(row.fields, 2) end
  end
  local event = ARGV[at + 2] .. name .. ARGV[at + 3] .. data .. ',"identity":' .. identity .. tail .. string.format('%.0f', revision) .. '}}'
  if #event > tonumber(ARGV[at + 1]) then return 0 end
  redis.call('PUBLISH', ARGV[at], event)
  return 1
end
`;

// Public data and durable values stay in their original JSON representation.
// The private hash holds a quoted copy of the identity. Its known length
// lets the normal path skip over all nested data without parsing it.
const ROW_HELPERS = `
${JSON_PARTS}
${DECODE_HELPER}
local function privateRow(raw)
  local meta = decode(raw)
  if meta and meta.data ~= nil then
    -- A retained private row predates the text identity.
    local parts = jsonParts(raw)
    meta.identity = parts and parts['"data"'] or cjson.encode(meta.data)
    meta.data = nil
  end
  return meta
end
local function publicRow(raw, known)
  if not raw then return nil end
  if known and string.sub(raw, 1, #known + 14) == '{"data":' .. known .. ',"ts":' and string.byte(raw, -1) == 125 then
    local start = #known + 15
    local sep = string.find(raw, ',', start, true)
    -- Only slice off the last brace when fields is the final member.
    if not sep or (string.sub(raw, sep, sep + 10) == ',"fields":{' and string.find(raw, '}', sep + 11, true) == #raw - 1) then
      return {data=known, ts=tonumber(string.sub(raw, start, sep and sep - 1 or -2)),
        fields=sep and string.sub(raw, sep + 10, -2)}
    end
  end
  -- Retained rows can use different spacing, member order or extra members.
  local parts = jsonParts(raw)
  if not parts or not parts['"data"'] then return nil end
  local fields = parts['"fields"']
  local row = {data=parts['"data"'], ts=tonumber(parts['"ts"'])}
  if fields and string.byte(fields) == 123 then row.fields = fields end
  parts['"data"'], parts['"ts"'], parts['"fields"'] = nil, nil, nil
  if next(parts) then
    local extra = {}
    for key, value in pairs(parts) do extra[#extra + 1] = ',' .. key .. ':' .. value end
    row.extra = table.concat(extra)
  end
  return row
end
local function encodeRow(data, ts, fields, extra)
  local head = '{"data":' .. data .. ',"ts":' .. string.format('%.0f', ts)
  if fields then return head .. ',"fields":' .. fields .. (extra or '') .. '}' end
  return head .. (extra or '') .. '}'
end
`;

// Cold-path identity comparison ignores object insertion order. Durable fields
// and timestamps deliberately do not participate in the legacy-writer fence.
// Both sides are parsed once iteratively under fixed depth and node caps so
// deeply nested input cannot monopolize Redis's command thread.
const IDENTITY_HELPERS = `
${ROW_HELPERS}
${JSON_STRICT}
local function sameIdentity(a, b)
  if a == b then return true end
  if not a or not b then return false end
  local rootA = parseJson(a, JSON_MAX_DEPTH, JSON_MAX_NODES)
  if rootA == nil then return false end
  local rootB = parseJson(b, JSON_MAX_DEPTH, JSON_MAX_NODES)
  if rootB == nil then return false end
  local stack = {{rootA, rootB}}
  while #stack > 0 do
    local pair = table.remove(stack)
    local left, right = pair[1], pair[2]
    if left ~= right then
      local tl = type(left)
      if tl ~= type(right) then return false end
      if tl == 'string' then
        if jsonString(left) ~= jsonString(right) then return false end
      elseif tl == 'table' then
        local isObj = left[JSON_OBJ]
        if isObj ~= right[JSON_OBJ] or left[JSON_ARR] ~= right[JSON_ARR] then return false end
        if isObj then
          local count = 0
          for key, value in pairs(left) do
            if key ~= JSON_OBJ then
              count = count + 1
              local other = right[key]
              if other == nil then return false end
              if value ~= other then stack[#stack + 1] = {value, other} end
            end
          end
          local rcount = 0
          for key in pairs(right) do
            if key ~= JSON_OBJ then rcount = rcount + 1 end
          end
          if count ~= rcount then return false end
        elseif left[JSON_ARR] then
          local len = #left
          if len ~= #right then return false end
          for i = 1, len do
            if left[i] ~= right[i] then stack[#stack + 1] = {left[i], right[i]} end
          end
        else
          return false
        end
      else
        return false
      end
    end
  end
  return true
end
`;

/**
 * Reserve membership and an identity generation. The public roster contains
 * committed identities only. Ordered field writes share the private revision.
 * KEYS: membership hash, topic hash, private pending hash, all on {topic}.
 * ARGV: instance, user, selected entry JSON, timestamp, field TTL, optional token,
 * optional preserveLease ('1' to preserve longer held roster/pending TTLs),
 * the member's erasure receipt field in the pending hash.
 * Tokenless callers retain the legacy immediate-write behavior.
 * Returns {firstInstance, previousEntry, reserved, generation, incarnation, fallback, revision,
 * joined stamp, stamp of a retained erasure or ''}.
 */
export const JOIN_SCRIPT = `
${IDENTITY_HELPERS}
${STAMP_HELPER}
local userKey, topicKey, pendingKey = KEYS[1], KEYS[2], KEYS[3]
local instance, user, token = ARGV[1], ARGV[2], ARGV[6]
local ts, ttl = tonumber(ARGV[4]), tonumber(ARGV[5])
if not ts or not ttl then return redis.error_reply('PRESENCE_JOIN: newTs/ttlMs must be numeric') end
local first = #redis.call('HKEYS', userKey) == 0
redis.call('HSET', userKey, instance, token or ts)
redis.call('HPEXPIRE', userKey, ttl, 'FIELDS', 1, instance)
local raw = redis.call('HGET', topicKey, user)
local metadata = token and privateRow(redis.call('HGET', pendingKey, user))
local value = publicRow(raw, metadata and metadata.identity)
if not token then
  local wrote = not value or ts >= (tonumber(value.ts) or 0)
  if wrote then
    local incoming = publicRow(ARGV[3])
    redis.call('HSET', topicKey, user, encodeRow(incoming.data, ts, value and value.fields or incoming.fields, value and value.extra or incoming.extra))
    if pendingKey then redis.call('HDEL', pendingKey, user) end
  end
  redis.call('HPEXPIRE', topicKey, ttl, 'FIELDS', 1, user)
  return {first and 1 or 0, raw or false, wrote and 1 or 0, 0, '', 0}
end
local stored = ARGV[8] and redis.call('HMGET', pendingKey, user, '__conn:left', ARGV[8])
  or redis.call('HMGET', pendingKey, user, '__conn:left')
local metadata = privateRow(stored[1])
local left = stored[2]
local erased = ARGV[8] and stored[3] or nil
local after = (erased and erased ~= '') and erased or (not first and metadata and metadata.after) or nil
-- Every owner and tab of one incarnation uses the same stamp, including
-- the last one to leave. A different owner may have reserved it first.
local joined = metadata and tonumber(metadata.joined)
if first or not metadata or (not value and metadata.identity) then
  joined = nextStamp(ts, math.max(tonumber(left) or 0, joined or 0), after)
  metadata = {epoch=token, version=0, committedVersion=0, ts=value and value.ts or 0, identity=value and value.data}
elseif not sameIdentity(metadata.identity, value and value.data) then
  -- A legacy writer replaced the public identity while members were still live.
  -- Fence older reservations without invalidating those members' durable writes.
  metadata.committedVersion = tonumber(metadata.version) or 0
  metadata.committedToken, metadata.createdToken = nil, nil
  metadata.identity, metadata.ts = value.data, value.ts
  metadata.revision = (tonumber(metadata.revision) or 0) + 1
end
-- The row's own timestamp also moves with field updates, which leave the
-- identity alone, so only the time of the last identity counts.
local reserved = ts >= (tonumber(metadata.ts) or 0)
local version = 0
if reserved then
  version = (tonumber(metadata.version) or 0) + 1
  metadata.version, metadata.ts, metadata.token = version, ts, token
end
if not joined or joined <= (tonumber(after) or 0) then joined = nextStamp(ts, math.max(tonumber(left) or 0, joined or 0), after) end
metadata.joined = joined
metadata.after = after
local pendingTTL = ARGV[7] == '1' and redis.call('HPTTL', pendingKey, 'FIELDS', 1, user)[1] or 0
local encoded = cjson.encode(metadata)
if (tonumber(left) or 0) < joined then
  redis.call('HSET', pendingKey, user, encoded, '__conn:left', joined)
else
  redis.call('HSET', pendingKey, user, encoded)
end
redis.call('HPEXPIRE', pendingKey, math.max(ttl, pendingTTL), 'FIELDS', 1, user)
redis.call('HPEXPIRE', pendingKey, 2 * ttl, 'FIELDS', 1, '__conn:left')
if ARGV[7] == '1' then
  local topicTTL = redis.call('HPTTL', topicKey, 'FIELDS', 1, user)[1]
  if topicTTL ~= -2 then
    redis.call('HPEXPIRE', topicKey, math.max(ttl, topicTTL), 'FIELDS', 1, user)
  end
else
  redis.call('HPEXPIRE', topicKey, ttl, 'FIELDS', 1, user)
end
return {first and 1 or 0, raw or false, reserved and 1 or 0, version, metadata.epoch, not value and 1 or 0, tonumber(metadata.revision) or 0,
  string.format('%.0f', joined), after or ''}
`;

/**
 * Promote a successfully admitted generation using current durable fields.
 * The private incarnation fences expired/recreated membership. A legacy writer
 * that changes public identity remains authoritative. Returns {entry, created, authority, incarnation, revision, changed, announced};
 * the created token makes a lost-reply retry report the same first promotion.
 * `changed` is 1 when this write replaced another identity, which can be a
 * different one than the join found. It compares the stored text, so another
 * order of the same names counts. A retry cannot tell and reports 1.
 * A write that others have to hear of is announced in the same step.
 * KEYS: membership, topic, pending hashes. ARGV: instance, user, token,
 * incarnation, generation, selected JSON, timestamp, field TTL,
 * optional preserveLease ('1' to preserve longer held roster/pending TTLs),
 * optional announcement (see ANNOUNCE_HELPER).
 */
export const FINALIZE_JOIN_SCRIPT = `
-- PRESENCE_FINALIZE
${IDENTITY_HELPERS}
${REVISION_HELPER}
${ANNOUNCE_HELPER}
local userKey, topicKey, pendingKey = KEYS[1], KEYS[2], KEYS[3]
local user, token, epoch = ARGV[2], ARGV[3], ARGV[4]
local version, ts, ttl = tonumber(ARGV[5]), tonumber(ARGV[7]), tonumber(ARGV[8])
if not redis.call('HGET', userKey, ARGV[1]) then return false end
local raw = redis.call('HGET', topicKey, user)
local metadata = privateRow(redis.call('HGET', pendingKey, user))
if not metadata then return false end
if metadata.epoch ~= epoch or (tonumber(metadata.version) or 0) < version then return false end
local value = publicRow(raw, metadata.identity)
if not sameIdentity(metadata.identity, value and value.data) then return raw and {raw, 0, ''} or false end
local fallback = version == 0 and not value
local changed, announced = metadata.committedToken == token, 0
if fallback or version > (tonumber(metadata.committedVersion) or 0) then
  changed = not value or value.data ~= ARGV[6]
  metadata.revision = nextRevision(metadata.revision, ts)
  if not value then metadata.createdToken = token end
  metadata.identity, metadata.committedVersion, metadata.committedToken = ARGV[6], version, token
  raw = encodeRow(ARGV[6], math.max(value and value.ts or 0, ts), value and value.fields, value and value.extra)
  local topicTTL = ARGV[9] == '1' and redis.call('HPTTL', topicKey, 'FIELDS', 1, user)[1] or 0
  local pendingTTL = ARGV[9] == '1' and redis.call('HPTTL', pendingKey, 'FIELDS', 1, user)[1] or 0
  redis.call('HSET', topicKey, user, raw)
  redis.call('HPEXPIRE', topicKey, math.max(ttl, topicTTL), 'FIELDS', 1, user)
  redis.call('HSET', pendingKey, user, cjson.encode(metadata))
  redis.call('HPEXPIRE', pendingKey, math.max(ttl, pendingTTL), 'FIELDS', 1, user)
  if changed then announced = announce(10, value and 'updated' or 'join', ARGV[6], value, ARGV[14], metadata.revision) end
end
return raw and {raw, metadata.createdToken == token and 1 or 0, metadata.committedToken or '', metadata.epoch, tonumber(metadata.revision) or 0, changed and 1 or 0, announced} or false
`;

/**
 * Remove only the failed operation's membership. Identity is already committed
 * or has never been visible, so compensation never rewrites it. Private state
 * expires per user even when unrelated users keep the topic active.
 * An operation that created or last changed the public row fails before it
 * announced that, and a later join of the same member found the row in place.
 * It is announced here, under a revision newer than any worker holds.
 * Returns {currentOrRemovedEntry, unannounced, removedVisibleEntry, incarnation, revision, joined, authority, announced}.
 * KEYS: membership, topic, pending hashes, optional lease witness hash (KEYS[4]).
 * ARGV: instance, user, token, remove, TTL, optional announcement without its
 * tail (see ANNOUNCE_HELPER).
 */
export const ROLLBACK_JOIN_SCRIPT = `
-- PRESENCE_ROLLBACK
${LEASE_HELPERS}
${DEPARTURE_HELPER}
${ROW_HELPERS}
${ANNOUNCE_HELPER}
local userKey, topicKey, pendingKey = KEYS[1], KEYS[2], KEYS[3]
local instance, user, token = ARGV[1], ARGV[2], ARGV[3]
if ARGV[4] == '1' and redis.call('HGET', userKey, instance) == token then redis.call('HDEL', userKey, instance) end
local remaining = KEYS[4] and refreshRosterLease(userKey, topicKey, pendingKey, user) or #redis.call('HKEYS', userKey)
local metadata = privateRow(redis.call('HGET', pendingKey, user)) or {}
local epoch, revision = metadata.epoch or '', tonumber(metadata.revision) or 0
local joined = metadata.joined and string.format('%.0f', metadata.joined) or ''
local raw = redis.call('HGET', topicKey, user)
if remaining == 0 then
  redis.call('HDEL', topicKey, user)
  local pendingRemoved = redis.call('HDEL', pendingKey, user)
  if raw and pendingRemoved == 0 then recordDeparture(pendingKey, joined, ARGV[5]) end
  if raw and KEYS[4] then redis.call('DEL', KEYS[4]) end
  return {raw or false, 0, raw and 1 or 0, epoch, revision, joined}
end
local unannounced, announced = raw and (metadata.committedToken == token or metadata.createdToken == token), 0
if unannounced then
  revision = revision + 1
  metadata.revision = revision
  local pendingTTL = redis.call('HPTTL', pendingKey, 'FIELDS', 1, user)[1]
  redis.call('HSET', pendingKey, user, cjson.encode(metadata))
  if pendingTTL > 0 then redis.call('HPEXPIRE', pendingKey, pendingTTL, 'FIELDS', 1, user) end
  local value = publicRow(raw, metadata.identity)
  if value and joined ~= '' then
    announced = announce(6, 'updated', value.data, value, ',"joined":' .. joined .. ',"authority":' .. cjson.encode(metadata.committedToken or '') ..
      ',"incarnation":' .. cjson.encode(epoch) .. ',"revision":', revision)
  end
end
return {raw or false, unannounced and 1 or 0, 0, epoch, revision, joined, metadata.committedToken or '', announced}
`;

/**
 * Restore a surviving local tab only while its prior identity is authoritative.
 * Membership and pending join generations remain untouched. A reserved join can
 * still finalize after this write; a committed peer identity prevents the write.
 * KEYS: membership, topic, pending hashes. ARGV: instance, user, expected identity,
 * selected identity, timestamp, field TTL, expected authority, new authority,
 * optional preserveLease ('1' to preserve longer held roster/pending TTLs),
 * optional announcement (see ANNOUNCE_HELPER).
 * Returns {writtenEntry, authority, incarnation, revision, announced}, or false.
 */
export const RESTORE_IDENTITY_SCRIPT = `
-- PRESENCE_RESTORE
${IDENTITY_HELPERS}
${REVISION_HELPER}
${ANNOUNCE_HELPER}
local userKey, topicKey, pendingKey = KEYS[1], KEYS[2], KEYS[3]
local user, ttl = ARGV[2], tonumber(ARGV[6])
if not redis.call('HGET', userKey, ARGV[1]) then return false end
local metadata = privateRow(redis.call('HGET', pendingKey, user))
if not metadata or not ARGV[7] or ARGV[7] == '' or metadata.committedToken ~= ARGV[7] then return false end
local value = publicRow(redis.call('HGET', topicKey, user), metadata.identity)
if not value or not sameIdentity(value.data, ARGV[3]) or not sameIdentity(metadata.identity, value.data) then return false end
metadata.revision = nextRevision(metadata.revision, ARGV[5])
local raw = encodeRow(ARGV[4], math.max(value.ts or 0, tonumber(ARGV[5])), value.fields, value.extra)
local topicTTL = ARGV[9] == '1' and redis.call('HPTTL', topicKey, 'FIELDS', 1, user)[1] or 0
local pendingTTL = ARGV[9] == '1' and redis.call('HPTTL', pendingKey, 'FIELDS', 1, user)[1] or 0
redis.call('HSET', topicKey, user, raw)
redis.call('HPEXPIRE', topicKey, math.max(ttl, topicTTL), 'FIELDS', 1, user)
metadata.identity, metadata.committedToken = ARGV[4], ARGV[8]
redis.call('HSET', pendingKey, user, cjson.encode(metadata))
redis.call('HPEXPIRE', pendingKey, math.max(ttl, pendingTTL), 'FIELDS', 1, user)
return {raw, ARGV[8], metadata.epoch, metadata.revision, announce(10, 'updated', ARGV[4], value, ARGV[14], metadata.revision)}
`;

/**
 * Publish an event of a member only while the membership it tells of lasts.
 * KEYS: pending hash. ARGV: user, the text that names the incarnation in the
 * private row, event channel, event. Returns -1 when the row does not name it.
 */
export const PUBLISH_MEMBER_SCRIPT = `
-- PRESENCE_PUBLISH
local row = redis.call('HGET', KEYS[1], ARGV[1])
if not row or not string.find(row, ARGV[2], 1, true) then return -1 end
return redis.call('PUBLISH', ARGV[3], ARGV[4])
`;

/**
 * Lua script for atomic LEAVE. Removes this instance's field from the
 * per-user hash and broadcasts only when no other instance still has the
 * user (no live field left after our HDEL).
 *
 * KEYS[1] = userHashKey  (presence:user:{topic}:{userKey})
 * KEYS[2] = topicHashKey (presence:topic:{topic})
 * KEYS[3] = pendingHashKey (presence:pending:{topic})
 * KEYS[4] = optional leaseHashKey (presence:grace:{topic}:{userKey}, when grace > 0)
 * ARGV[1] = instanceId (or generation-specific owner when grace > 0)
 * ARGV[2] = userKey
 * ARGV[3] = optional event channel for the leave broadcast
 * ARGV[4] = optional leave event envelope, published on ARGV[3] when the
 *           committed public row is removed (or a retired hold announces departure)
 * ARGV[5] = optional retire flag ('1' retires all held leases on intentional leave)
 * ARGV[6] = optional prior local held owner retired alongside this leave
 * ARGV[7], ARGV[8] = membership stamp and its retention in ms. The stamp is ''
 *           for a join whose reply is not here yet; the leave then carries the
 *           stamp that join was given, or receivers could not place it.
 *
 * Returns 1 if this instance was the last one presenting this user on the
 * topic -> the per-topic hash entry is removed and the leave event, when
 * given, is published to peers in the same atomic step. Returns 0 if another
 * instance still has the user (no broadcast, per-topic hash unchanged), and -1
 * if there was no committed public row or retired hold to remove: an earlier
 * try of this leave did it, or Redis lost the row.
 *
 * Publishing from the script means peers learn of the leave as soon as Redis
 * runs it, even when the leaving instance stops before reading the reply.
 *
 * The remaining memberships are counted with HKEYS, not HLEN: HLEN also
 * counts fields whose TTL has passed until Redis reclaims them in the
 * background, so a crashed instance's expired field would suppress the leave.
 * HKEYS skips them and costs O(instances presenting this user), so
 * mass-disconnect of N users stays O(N) Redis-blocked Lua time rather than
 * O(N x M_topic). The join and rollback scripts count the same way.
 */
export const LEAVE_SCRIPT = `
-- PRESENCE_LEAVE
${LEASE_HELPERS}
${DEPARTURE_HELPER}
${DECODE_HELPER}
local userKey = KEYS[1]
local topicKey = KEYS[2]
local instanceId = ARGV[1]
local userKeyStr = ARGV[2]

local removedOwner = redis.call('HDEL', userKey, instanceId)
local hadHold = false
if KEYS[4] then
  if ARGV[6] and ARGV[6] ~= '' then
    local hadGrace = eraseHold(userKey, KEYS[4], ARGV[6]) == 1
    local hadPrior = redis.call('HDEL', userKey, ARGV[6]) == 1
    hadHold = hadGrace or hadPrior
  end
  if removedOwner == 0 and not hadHold then return redis.call('HEXISTS', topicKey, userKeyStr) - 1 end
  if ARGV[5] == '1' and eraseHolds(userKey, KEYS[4]) == 1 then hadHold = true end
end
local remaining = KEYS[4] and refreshRosterLease(userKey, topicKey, KEYS[3], userKeyStr) or #redis.call('HKEYS', userKey)
if remaining == 0 then
  local removed = redis.call('HDEL', topicKey, userKeyStr)
  local joined, envelope = ARGV[7], ARGV[4]
  if joined == '' and KEYS[3] then
    local metadata = decode(redis.call('HGET', KEYS[3], userKeyStr))
    if metadata and metadata.joined then
      joined = string.format('%.0f', metadata.joined)
      if envelope ~= '' then envelope = string.sub(envelope, 1, -3) .. ',"joined":' .. joined .. '}}' end
    end
  end
  local pendingRemoved = KEYS[3] and redis.call('HDEL', KEYS[3], userKeyStr) or 0
  local announce = removed == 1 or hadHold
  if announce and pendingRemoved == 0 then recordDeparture(KEYS[3], joined, ARGV[8]) end
  if announce and KEYS[4] then redis.call('DEL', KEYS[4]) end
  if announce and envelope and envelope ~= '' then redis.call('PUBLISH', ARGV[3], envelope) end
  return announce and 1 or -1
end
return 0
`;

/**
 * Lua script for atomic field-level UPDATE. Merges a user's changed DURABLE
 * dynamic fields (set via `update()`, transient fields excluded by the caller)
 * into the per-topic hash value's `fields` object so a cross-instance `state`
 * read (HGETALL) reconstructs them. Transient fields are never passed here -
 * they are relay-only and must never persist, so a (re)joining client never
 * inherits a stale transient value.
 *
 * KEYS: topic hash and, for fenced updates, the private pending hash.
 * ARGV: user, changed fields as one JSON object, timestamp, field TTL,
 * preserveLease, optional incarnation for fenced writes, optional event channel
 * and the event up to its changed fields, which a fenced write then announces.
 * A retry supplies the row it read as ARGV[9]. A changed row returns -2.
 * Returns the shared revision, or -1 if that membership has ended.
 * Single-key callers receive 1 for an applied write and 0 for an absent user.
 */
export const UPDATE_SCRIPT = String.raw`
${ROW_HELPERS}
${REVISION_HELPER}
${JSON_VALIDATION}
-- Replace a single simple name in place. Only called after patch has already
-- been validated as a single-key JSON object with no outer whitespace.
-- Bails out to jsonParts if fields contains duplicate keys or Unicode escapes.
local function replaceSimple(fields, patch, start)
  local token = string.sub(patch, 2, start - 1)
  local first, colon = string.find(fields, token, 2, true)
  if not first or (first ~= 2 and string.byte(fields, first - 1) ~= 44) then return nil end
  local nested = string.find(fields, '{', 2, true)
  if nested and nested < first then return nil end
  local old = string.find(fields, '%S', colon + 1)
  local last = old and valueEnd(fields, old)
  if not last then return nil end
  if string.find(fields, string.sub(patch, 2, start - 2), last + 1, true) or string.find(fields, '\\u', 2, true) then return nil end
  return string.sub(fields, 1, colon) .. string.sub(patch, start, -2) .. string.sub(fields, last + 1)
end
local function merge(fields, patch)
  if type(patch) ~= 'string' then return nil end
  local simple = string.match(patch, '^{"[%w_]+":()"[^%c"\\]*"}$')
  if simple then
    if not fields or fields == '{}' then return patch end
    local replaced = replaceSimple(fields, patch, simple)
    if replaced then return replaced end
  else
    local start, finish = validJsonObject(patch)
    if not start then return nil end
    if start ~= 1 or finish ~= #patch then patch = string.sub(patch, start, finish) end
    if not fields or fields == '{}' then
      if skipWs(patch, 2) == #patch then return '{}' end
      return patch
    end
    if not string.find(patch, ',', 1, true) then
      local s = string.match(patch, '^{"[%w_]+":()')
      local replaced = s and replaceSimple(fields, patch, s)
      if replaced then return replaced end
    end
  end
  local changed, isObj = jsonParts(patch)
  if not changed or not isObj then return nil end
  local parts, fieldsIsObj = jsonParts(fields)
  if not parts or not fieldsIsObj then return nil end
  if not next(changed) then return fields end
  local result = {}
  for key, value in pairs(parts) do
    if not changed[key] then result[#result + 1] = key .. ':' .. value end
  end
  if #result == 0 then return patch end
  result[#result + 1] = string.sub(patch, 2, -2)
  return '{' .. table.concat(result, ',') .. '}'
end
local topicKey, userKey = KEYS[1], ARGV[1]
local newTs, ttlMs, preserve = tonumber(ARGV[3]), tonumber(ARGV[4]), ARGV[5] == '1'
if not newTs or not ttlMs then
  return redis.error_reply('PRESENCE_UPDATE: newTs/ttlMs must be numeric')
end
local existing = redis.call('HGET', topicKey, userKey)
if not existing then return KEYS[2] and -1 or 0 end
if ARGV[9] and ARGV[9] ~= existing then return -2 end
local metadata = KEYS[2] and privateRow(redis.call('HGET', KEYS[2], userKey))
if KEYS[2] and (not metadata or metadata.epoch ~= ARGV[6]) then return -1 end
local row = publicRow(existing, metadata and metadata.identity)
if not row then return 0 end
local fields = merge(row.fields, ARGV[2])
if not fields then return 0 end
local raw = encodeRow(row.data, newTs, fields, row.extra)
if metadata then
  metadata.revision = nextRevision(metadata.revision, newTs)
  local remaining = preserve and redis.call('HPTTL', KEYS[2], 'FIELDS', 1, userKey)[1] or 0
  redis.call('HSET', KEYS[2], userKey, cjson.encode(metadata))
  redis.call('HPEXPIRE', KEYS[2], math.max(ttlMs, remaining), 'FIELDS', 1, userKey)
end
local topicTTL = preserve and redis.call('HPTTL', topicKey, 'FIELDS', 1, userKey)[1] or 0
redis.call('HSET', topicKey, userKey, raw)
redis.call('HPEXPIRE', topicKey, math.max(ttlMs, topicTTL), 'FIELDS', 1, userKey)
if metadata and ARGV[7] and ARGV[7] ~= '' then
  redis.call('PUBLISH', ARGV[7], ARGV[8] .. ARGV[2] .. ',"revision":' .. string.format('%.0f', metadata.revision) .. '}}')
end
return metadata and metadata.revision or 1
`;

/**
 * Erase one member from a topic, whoever presents it. The receipt stays in the
 * private hash for the roster lifetime: a worker that missed the leave reads it
 * to tell an erasure from lost rows, and a retry finds the topic through it.
 * It is written first, so a refused delete can be retried, and field expiry is
 * checked before that, because Redis does not roll back an HSET and a server
 * without HPEXPIRE would keep the receipt forever. Repeating an erasure that
 * finds nothing left announces the same stamp again.
 * KEYS: membership, topic, pending, lease witness hashes. ARGV: user, receipt
 * field, timestamp, TTL, event channel, and the leave envelope before and after
 * its stamp ('' announces nothing).
 * A refused delete does not hold back the others, but leaves the member
 * unannounced. Returns {stamp, removed or -1 for a refused delete, error or ''}.
 */
export const ERASE_MEMBER_SCRIPT = `
-- PRESENCE_ERASE
${DECODE_HELPER}
${STAMP_HELPER}
local userKey, topicKey, pendingKey, leaseKey = KEYS[1], KEYS[2], KEYS[3], KEYS[4]
local user, receipt, ttl = ARGV[1], ARGV[2], ARGV[4]
redis.call('HPEXPIRE', pendingKey, ttl, 'NX', 'FIELDS', 1, receipt)
local stored = redis.call('HMGET', pendingKey, receipt, user, '__conn:left')
local erased = stored[1]
local private = stored[2]
local left = stored[3]
local present = private or redis.call('HGET', topicKey, user)
  or #redis.call('HKEYS', userKey) > 0 or #redis.call('HKEYS', leaseKey) > 0
local stamp = erased
if present or not erased then
  local metadata = decode(private)
  local previous = math.max(tonumber(metadata and metadata.joined) or 0, tonumber(left) or 0)
  stamp = string.format('%.0f', nextStamp(ARGV[3], previous, erased))
end
redis.call('HSET', pendingKey, receipt, stamp)
if (tonumber(left) or 0) < tonumber(stamp) then redis.call('HSET', pendingKey, '__conn:left', stamp) end
redis.call('HPEXPIRE', pendingKey, ttl, 'FIELDS', 1, receipt)
redis.call('HPEXPIRE', pendingKey, 2 * ttl, 'FIELDS', 1, '__conn:left')
local refused
local function try(...)
  local reply = redis.pcall(...)
  if type(reply) == 'table' and reply.err then refused = refused or reply.err end
end
try('DEL', userKey)
try('DEL', leaseKey)
try('HDEL', topicKey, user)
try('HDEL', pendingKey, user)
if refused then return {stamp, -1, refused} end
if ARGV[6] ~= '' then try('PUBLISH', ARGV[5], ARGV[6] .. stamp .. ARGV[7]) end
return {stamp, present and 1 or 0, refused or ''}
`;

/**
 * Settle a live member whose rows a heartbeat no longer found. An erasure
 * recorded after the member joined wins; without one Redis merely lost the rows
 * (a restart without persistence, an outage past the TTL, an eviction, another
 * worker's clear()) and the missing ones are written again. Rows another worker
 * wrote meanwhile are kept and returned, unless this owner knows a later
 * write of the same incarnation. A restored entry carries no time of
 * its own, so a join on its way commits over it in either order.
 * KEYS: membership, topic, pending hashes. ARGV: owner, user, receipt field,
 * joined stamp, membership token, entry JSON, incarnation, revision, authority,
 * TTL, optional erasure stamp this membership followed.
 * Returns {-1, erasure stamp, publicly visible} for an erased member, otherwise
 * {1, entry, incarnation, revision, joined}.
 */
export const CONFIRM_MEMBER_SCRIPT = `
-- PRESENCE_CONFIRM
${ROW_HELPERS}
${LEASE_HELPERS}
local userKey, topicKey, pendingKey = KEYS[1], KEYS[2], KEYS[3]
local owner, user, joined = ARGV[1], ARGV[2], tonumber(ARGV[4]) or 0
local erased = redis.call('HGET', pendingKey, ARGV[3])
local raw = redis.call('HGET', topicKey, user)
local erasedNum = tonumber(erased)
if erasedNum and erasedNum >= joined then return {-1, erased, raw and 1 or 0} end
if not redis.call('HGET', userKey, owner) then redis.call('HSET', userKey, owner, ARGV[5]) end
redis.call('HPEXPIRE', userKey, ARGV[10], 'FIELDS', 1, owner)
local metadata = privateRow(redis.call('HGET', pendingKey, user))
-- The owner can know a later write than the row that was written back.
local behind = raw and metadata and metadata.epoch == ARGV[7] and (tonumber(metadata.revision) or 0) < tonumber(ARGV[8])
local complete = raw and metadata and not behind
if not metadata then metadata = {epoch=ARGV[7], version=0, committedVersion=0, ts=0} end
if not raw or behind then
  raw = ARGV[6]
  redis.call('HSET', topicKey, user, raw)
  if ARGV[9] ~= '' then metadata.committedToken = ARGV[9] end
end
if not complete then
  metadata.identity = (publicRow(raw, metadata.identity) or {}).data
  -- The row keeps the number of the write it holds, so that an owner who
  -- knows a later one still replaces it.
  metadata.revision = math.max(1, tonumber(ARGV[8]))
end
local after = math.max(tonumber(ARGV[11]) or 0, erasedNum or 0)
local afterUpdated = after > 0 and after > (tonumber(metadata.after) or 0)
if afterUpdated then metadata.after = string.format('%.0f', after) end
if not complete or not metadata.joined or afterUpdated then
  metadata.joined = metadata.joined or joined
  local left = redis.call('HGET', pendingKey, '__conn:left')
  local watermark = math.max(tonumber(metadata.joined) or 0, joined, after, tonumber(left) or 0)
  if (tonumber(left) or 0) < watermark then
    redis.call('HSET', pendingKey, user, cjson.encode(metadata), '__conn:left', watermark)
  else
    redis.call('HSET', pendingKey, user, cjson.encode(metadata))
  end
  redis.call('HPEXPIRE', pendingKey, 2 * ARGV[10], 'FIELDS', 1, '__conn:left')
end
refreshRosterLease(userKey, topicKey, pendingKey, user)
return {1, raw, metadata.epoch, tonumber(metadata.revision) or 0, string.format('%.0f', metadata.joined)}
`;

/**
 * Check whether a held member has an erasure receipt and whether another worker
 * already made the member publicly visible again. Running as a script also
 * routes the read to the slot's primary when replica reads are enabled.
 * KEYS: pending hash, topic hash. ARGV: receipt field, user.
 * Returns false when no receipt exists, otherwise {erasure stamp, 1 or 0}.
 */
export const CHECK_ERASED_HOLD_SCRIPT = `
-- PRESENCE_CHECK_HOLD
local erased = redis.call('HGET', KEYS[1], ARGV[1])
if not erased then return false end
return {erased, redis.call('HEXISTS', KEYS[2], ARGV[2])}
`;

/**
 * Count the live users on a topic. HLEN would also count fields whose TTL has
 * passed until Redis reclaims them in the background; HKEYS skips them. Only
 * the count leaves the server.
 * KEYS[1] = topicHashKey (presence:topic:{topic})
 */
export const COUNT_SCRIPT = `
-- PRESENCE_COUNT
return #redis.call('HKEYS', KEYS[1])
`;

/**
 * Internal cross-instance Redis pub/sub envelope event names. NOT the
 * client wire shape - clients see `state` / `diff` /
 * `heartbeat`. These names live on the `presence:events:{topic}` channel
 * between instances and are routed into the local diff buffer on receive.
 */
export const INTERNAL_EVENTS = Object.freeze({
	JOIN: 'join',
	LEAVE: 'leave',
	UPDATED: 'updated',
	FIELDS: 'fields',
	HEARTBEAT: 'heartbeat'
});
