/**
 * Atomic Redis Lua programs + the cross-instance pub/sub envelope event names
 * for the Redis-backed presence tracker. Immutable; no dependencies. The KEYS
 * arity and the per-user/per-topic hash shapes documented here are load-bearing
 * for cluster correctness (the {topic} hash tag colocates a topic's keys on
 * one slot) - keep them in lockstep with the key builders in keys.js.
 *
 * @module svelte-adapter-uws-extensions/redis/presence/lua
 */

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

// Cold-path identity comparison ignores object insertion order. Durable fields
// and timestamps deliberately do not participate in the legacy-writer fence.
const IDENTITY_HELPERS = `
${DECODE_HELPER}
local function sameIdentity(a, b)
  local stack = {{a, b}}
  while #stack > 0 do
    local pair = table.remove(stack)
    local left, right = pair[1], pair[2]
    if type(left) ~= type(right) then return false end
    if type(left) == 'table' then
      for key, value in pairs(left) do
        if right[key] == nil then return false end
        if type(value) == 'table' then
          table.insert(stack, {value, right[key]})
        elseif value ~= right[key] then return false end
      end
      for key in pairs(right) do if left[key] == nil then return false end end
    elseif left ~= right then return false end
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
local value = decode(raw)
if not token then
  local wrote = not value or ts >= (tonumber(value.ts) or 0)
  if wrote then
    local incoming = cjson.decode(ARGV[3])
    if value and type(value.fields) == 'table' then incoming.fields = value.fields end
    redis.call('HSET', topicKey, user, cjson.encode(incoming))
    if pendingKey then redis.call('HDEL', pendingKey, user) end
  end
  redis.call('HPEXPIRE', topicKey, ttl, 'FIELDS', 1, user)
  return {first and 1 or 0, raw or false, wrote and 1 or 0, 0, '', 0}
end
local stored = ARGV[8] and redis.call('HMGET', pendingKey, user, '__conn:left', ARGV[8])
  or redis.call('HMGET', pendingKey, user, '__conn:left')
local metadata = decode(stored[1])
local left = stored[2]
local erased = ARGV[8] and stored[3] or nil
local after = (erased and erased ~= '') and erased or (not first and metadata and metadata.after) or nil
-- Every owner and tab of one incarnation uses the same stamp, including
-- the last one to leave. A different owner may have reserved it first.
local joined = metadata and tonumber(metadata.joined)
if first or not metadata or (not value and metadata.data) then
  joined = nextStamp(ts, math.max(tonumber(left) or 0, joined or 0), after)
  metadata = {epoch=token, version=0, committedVersion=0, ts=value and value.ts or 0, data=value and value.data}
elseif not sameIdentity(metadata.data, value and value.data) then
  -- A legacy writer replaced the public identity while members were still live.
  -- Fence older reservations without invalidating those members' durable writes.
  metadata.committedVersion = tonumber(metadata.version) or 0
  metadata.committedToken, metadata.createdToken = nil, nil
  metadata.data, metadata.ts = value.data, value.ts
  metadata.revision = (tonumber(metadata.revision) or 0) + 1
end
local reserved = ts >= math.max(tonumber(metadata.ts) or 0, value and tonumber(value.ts) or 0)
local version = 0
if reserved then
  version = (tonumber(metadata.version) or 0) + 1
  metadata.version, metadata.ts, metadata.token = version, ts, token
end
if not joined or joined <= (tonumber(after) or 0) then joined = nextStamp(ts, joined, after) end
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
 * that changes public identity remains authoritative. Returns {entry, created, authority, incarnation, revision};
 * the created token makes a lost-reply retry report the same first promotion.
 * KEYS: membership, topic, pending hashes. ARGV: instance, user, token,
 * incarnation, generation, selected JSON, timestamp, field TTL,
 * optional preserveLease ('1' to preserve longer held roster/pending TTLs).
 */
export const FINALIZE_JOIN_SCRIPT = `
-- PRESENCE_FINALIZE
${IDENTITY_HELPERS}
local userKey, topicKey, pendingKey = KEYS[1], KEYS[2], KEYS[3]
local user, token, epoch = ARGV[2], ARGV[3], ARGV[4]
local version, ts, ttl = tonumber(ARGV[5]), tonumber(ARGV[7]), tonumber(ARGV[8])
if not redis.call('HGET', userKey, ARGV[1]) then return false end
local raw = redis.call('HGET', topicKey, user)
local value = decode(raw)
local metadata = decode(redis.call('HGET', pendingKey, user))
if not metadata then return false end
if metadata.epoch ~= epoch or (tonumber(metadata.version) or 0) < version then return false end
if not sameIdentity(metadata.data, value and value.data) then return raw and {raw, 0, ''} or false end
local fallback = version == 0 and not value
if fallback or version > (tonumber(metadata.committedVersion) or 0) then
  metadata.revision = (tonumber(metadata.revision) or 0) + 1
  local incoming = {data=cjson.decode(ARGV[6]), ts=math.max(value and tonumber(value.ts) or 0, ts)}
  if value and type(value.fields) == 'table' then incoming.fields = value.fields end
  if not value then metadata.createdToken = token end
  metadata.data, metadata.committedVersion, metadata.committedToken = incoming.data, version, token
  raw = cjson.encode(incoming)
  local topicTTL = ARGV[9] == '1' and redis.call('HPTTL', topicKey, 'FIELDS', 1, user)[1] or 0
  local pendingTTL = ARGV[9] == '1' and redis.call('HPTTL', pendingKey, 'FIELDS', 1, user)[1] or 0
  redis.call('HSET', topicKey, user, raw)
  redis.call('HPEXPIRE', topicKey, math.max(ttl, topicTTL), 'FIELDS', 1, user)
  redis.call('HSET', pendingKey, user, cjson.encode(metadata))
  redis.call('HPEXPIRE', pendingKey, math.max(ttl, pendingTTL), 'FIELDS', 1, user)
end
return raw and {raw, metadata.createdToken == token and 1 or 0, metadata.committedToken or '', metadata.epoch, tonumber(metadata.revision) or 0} or false
`;

/**
 * Remove only the failed operation's membership. Identity is already committed
 * or has never been visible, so compensation never rewrites it. Private state
 * expires per user even when unrelated users keep the topic active.
 * Returns {currentOrRemovedEntry, ownCommittedToken, removedVisibleEntry, incarnation, revision, joined}.
 * KEYS: membership, topic, pending hashes, optional lease witness hash (KEYS[4]).
 * ARGV: instance, user, token, remove, TTL.
 */
export const ROLLBACK_JOIN_SCRIPT = `
-- PRESENCE_ROLLBACK
${LEASE_HELPERS}
${DEPARTURE_HELPER}
${DECODE_HELPER}
local userKey, topicKey, pendingKey = KEYS[1], KEYS[2], KEYS[3]
local instance, user, token = ARGV[1], ARGV[2], ARGV[3]
if ARGV[4] == '1' and redis.call('HGET', userKey, instance) == token then redis.call('HDEL', userKey, instance) end
local remaining = KEYS[4] and refreshRosterLease(userKey, topicKey, pendingKey, user) or #redis.call('HKEYS', userKey)
local metadata = decode(redis.call('HGET', pendingKey, user)) or {}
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
local committed = metadata.committedToken == token
return {raw or false, committed and 1 or 0, 0, epoch, revision, joined}
`;

/**
 * Restore a surviving local tab only while its prior identity is authoritative.
 * Membership and pending join generations remain untouched. A reserved join can
 * still finalize after this write; a committed peer identity prevents the write.
 * KEYS: membership, topic, pending hashes. ARGV: instance, user, expected identity,
 * selected identity, timestamp, field TTL, expected authority, new authority,
 * optional preserveLease ('1' to preserve longer held roster/pending TTLs).
 * Returns {writtenEntry, authority, incarnation, revision}, or false.
 */
export const RESTORE_IDENTITY_SCRIPT = `
-- PRESENCE_RESTORE
${IDENTITY_HELPERS}
local userKey, topicKey, pendingKey = KEYS[1], KEYS[2], KEYS[3]
local user, ttl = ARGV[2], tonumber(ARGV[6])
if not redis.call('HGET', userKey, ARGV[1]) then return false end
local value = decode(redis.call('HGET', topicKey, user))
if not value or not sameIdentity(value.data, cjson.decode(ARGV[3])) then return false end
local metadata = decode(redis.call('HGET', pendingKey, user))
if not metadata or not ARGV[7] or ARGV[7] == '' or metadata.committedToken ~= ARGV[7] then return false end
if not sameIdentity(metadata.data, value.data) then return false end
value.data = cjson.decode(ARGV[4])
metadata.revision = (tonumber(metadata.revision) or 0) + 1
value.ts = math.max(tonumber(value.ts) or 0, tonumber(ARGV[5]))
local raw = cjson.encode(value)
local topicTTL = ARGV[9] == '1' and redis.call('HPTTL', topicKey, 'FIELDS', 1, user)[1] or 0
local pendingTTL = ARGV[9] == '1' and redis.call('HPTTL', pendingKey, 'FIELDS', 1, user)[1] or 0
redis.call('HSET', topicKey, user, raw)
redis.call('HPEXPIRE', topicKey, math.max(ttl, topicTTL), 'FIELDS', 1, user)
metadata.data, metadata.committedToken = value.data, ARGV[8]
redis.call('HSET', pendingKey, user, cjson.encode(metadata))
redis.call('HPEXPIRE', pendingKey, math.max(ttl, pendingTTL), 'FIELDS', 1, user)
return {raw, ARGV[8], metadata.epoch, metadata.revision}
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
 * ARGV[7], ARGV[8] = membership stamp and its retention in ms
 *
 * Returns 1 if this instance was the last one presenting this user on the
 * topic -> the per-topic hash entry is removed and the leave event, when
 * given, is published to peers in the same atomic step. Returns 0 if another
 * instance still has the user (no broadcast, per-topic hash unchanged), or if
 * no committed public row or retired hold existed.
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
  if removedOwner == 0 and not hadHold then return 0 end
  if ARGV[5] == '1' and eraseHolds(userKey, KEYS[4]) == 1 then hadHold = true end
end
local remaining = KEYS[4] and refreshRosterLease(userKey, topicKey, KEYS[3], userKeyStr) or #redis.call('HKEYS', userKey)
if remaining == 0 then
  local removed = redis.call('HDEL', topicKey, userKeyStr)
  local pendingRemoved = KEYS[3] and redis.call('HDEL', KEYS[3], userKeyStr) or 0
  local announce = removed == 1 or hadHold
  if announce and pendingRemoved == 0 then recordDeparture(KEYS[3], ARGV[7], ARGV[8]) end
  if announce and KEYS[4] then redis.call('DEL', KEYS[4]) end
  if announce and ARGV[4] and ARGV[4] ~= '' then redis.call('PUBLISH', ARGV[3], ARGV[4]) end
  return announce and 1 or 0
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
 * KEYS[1] = topicHashKey (presence:topic:{topic})
 * ARGV[1] = userKey (the field on the topic hash)
 * ARGV[2] = durableFieldsJson (a non-empty JSON object of changed durable fields)
 * ARGV[3] = ts (numeric, refreshes the stored timestamp so a stale concurrent
 *           join cannot overwrite the merged value)
 * ARGV[4] = ttlMs (numeric, for HPEXPIRE - HSET clears the field TTL so it is
 *           re-armed in the same atomic block, matching JOIN_SCRIPT)
 * ARGV[5] = optional preserveLease ('1' to preserve a longer held roster TTL)
 *
 * ARGV[6] = optional active incarnation, checked against KEYS[2], the private
 * pending hash in the same slot. A fenced update returns its shared revision
 * on success, or -1 if that membership has ended. Legacy single-key callers
 * receive 1 for an applied write and 0 for an absent user.
 */
export const UPDATE_SCRIPT = `
local topicKey = KEYS[1]
local userKey = ARGV[1]
local newTs = tonumber(ARGV[3])
local ttlMs = tonumber(ARGV[4])
if newTs == nil or ttlMs == nil then
  return redis.error_reply('PRESENCE_UPDATE: newTs/ttlMs must be numeric')
end
local existing = redis.call('HGET', topicKey, userKey)
if not existing then return ARGV[6] and -1 or 0 end
local ok, parsed = pcall(cjson.decode, existing)
if not ok or type(parsed) ~= 'table' then return 0 end
local okd, durable = pcall(cjson.decode, ARGV[2])
if not okd or type(durable) ~= 'table' then return 0 end
local revision = 0
if ARGV[6] then
  -- The public roster remains compatible with writers that replace it in full.
  -- Membership and its shared revision live together on the private field.
  local raw = redis.call('HGET', KEYS[2], userKey)
  if not raw then return -1 end
  local known, metadata = pcall(cjson.decode, raw)
  if not known or type(metadata) ~= 'table' or metadata.epoch ~= ARGV[6] then return -1 end
  revision = (tonumber(metadata.revision) or 0) + 1
  metadata.revision = revision
  local remaining = ARGV[5] == '1' and redis.call('HPTTL', KEYS[2], 'FIELDS', 1, userKey)[1] or 0
  redis.call('HSET', KEYS[2], userKey, cjson.encode(metadata))
  redis.call('HPEXPIRE', KEYS[2], math.max(ttlMs, remaining), 'FIELDS', 1, userKey)
end
if type(parsed.fields) ~= 'table' then parsed.fields = {} end
for k, v in pairs(durable) do parsed.fields[k] = v end
parsed.ts = newTs
local topicTTL = ARGV[5] == '1' and redis.call('HPTTL', topicKey, 'FIELDS', 1, userKey)[1] or 0
redis.call('HSET', topicKey, userKey, cjson.encode(parsed))
redis.call('HPEXPIRE', topicKey, math.max(ttlMs, topicTTL), 'FIELDS', 1, userKey)
if ARGV[6] then return revision end
return 1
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
 * wrote meanwhile are kept and returned, and a join still in flight can commit
 * over a restored entry.
 * KEYS: membership, topic, pending hashes. ARGV: owner, user, receipt field,
 * joined stamp, membership token, entry JSON, incarnation, revision, authority,
 * timestamp, TTL, optional erasure stamp this membership followed.
 * Returns {-1, erasure stamp, publicly visible} for an erased member, otherwise
 * {1, entry, incarnation, revision, joined}.
 */
export const CONFIRM_MEMBER_SCRIPT = `
-- PRESENCE_CONFIRM
${DECODE_HELPER}
${LEASE_HELPERS}
local userKey, topicKey, pendingKey = KEYS[1], KEYS[2], KEYS[3]
local owner, user, joined = ARGV[1], ARGV[2], tonumber(ARGV[4]) or 0
local erased = redis.call('HGET', pendingKey, ARGV[3])
local raw = redis.call('HGET', topicKey, user)
local erasedNum = tonumber(erased)
if erasedNum and erasedNum >= joined then return {-1, erased, raw and 1 or 0} end
if not redis.call('HGET', userKey, owner) then redis.call('HSET', userKey, owner, ARGV[5]) end
redis.call('HPEXPIRE', userKey, ARGV[11], 'FIELDS', 1, owner)
local metadata = decode(redis.call('HGET', pendingKey, user))
local complete = raw and metadata
if not metadata then metadata = {epoch=ARGV[7], version=0, committedVersion=0, ts=tonumber(ARGV[10])} end
if not raw then
  raw = ARGV[6]
  redis.call('HSET', topicKey, user, raw)
  if ARGV[9] ~= '' then metadata.committedToken = ARGV[9] end
end
if not complete then
  metadata.data = (decode(raw) or {}).data
  metadata.revision = math.max(tonumber(metadata.revision) or 0, tonumber(ARGV[8])) + 1
end
local after = math.max(tonumber(ARGV[12]) or 0, erasedNum or 0)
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
  redis.call('HPEXPIRE', pendingKey, 2 * ARGV[11], 'FIELDS', 1, '__conn:left')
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
