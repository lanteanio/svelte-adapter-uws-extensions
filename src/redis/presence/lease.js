/**
 * Atomic Redis Lua scripts for cross-node presence grace leases.
 *
 * When `grace > 0`, each connected generation owns a unique field in the
 * per-user hash (`instanceId:seq`). On a holdable close, that live field is
 * replaced atomically by a `grace:<owner>` field with TTL `graceMs` and a
 * witness field in `presence:grace:{topic}:{userKey}` with TTL
 * `graceMs + presenceTtlMs`. The departure watermark uses `graceMs + 2 *
 * presenceTtlMs`, leaving another roster TTL after the hold's announcement.
 * The public roster (`presence:topic:{topic}`) and
 * private pending metadata (`presence:pending:{topic}`) inherit the maximum
 * remaining TTL across all live and held fields in the per-user hash, so a
 * held entry expires on Redis at `graceMs` without heartbeat renewal even if
 * the disconnecting instance restarts.
 *
 * All four keys share the `{topic}` hash tag so every script executes on a
 * single Redis Cluster slot.
 *
 * @module svelte-adapter-uws-extensions/redis/presence/lease
 */

// Token joins reserve and refresh the watermark. Only a departure whose
// expected private metadata is already missing needs this cold fallback.
// It never lowers a surviving watermark or retains any user identifier.
export const DEPARTURE_HELPER = `
local function recordDeparture(pendingKey, joined, ttl)
  if not joined or joined == '' or not ttl then return end
  local previous = redis.call('HGET', pendingKey, '__conn:left')
  if not previous or tonumber(previous) < tonumber(joined) then
    redis.call('HSET', pendingKey, '__conn:left', joined)
  end
  redis.call('HPEXPIRE', pendingKey, 2 * ttl, 'FIELDS', 1, '__conn:left')
end
`;

export const LEASE_HELPERS = `
local function heldField(owner) return 'grace:' .. owner end
local function eraseHold(memberKey, leaseKey, owner)
  local removedField = redis.call('HDEL', memberKey, heldField(owner))
  local removedWitness = redis.call('HDEL', leaseKey, owner)
  return (removedField == 1 or removedWitness == 1) and 1 or 0
end
local function eraseHolds(memberKey, leaseKey)
  local removed = 0
  for _, owner in ipairs(redis.call('HKEYS', leaseKey)) do
    if redis.call('HDEL', memberKey, heldField(owner)) == 1 then removed = 1 end
  end
  if redis.call('DEL', leaseKey) == 1 then removed = 1 end
  return removed
end
local function refreshRosterLease(memberKey, topicKey, pendingKey, user)
  local owners = redis.call('HKEYS', memberKey)
  local remaining = 0
  for _, owner in ipairs(owners) do
    remaining = math.max(remaining, redis.call('HPTTL', memberKey, 'FIELDS', 1, owner)[1])
  end
  if remaining > 0 then
    redis.call('HPEXPIRE', topicKey, remaining, 'FIELDS', 1, user)
    redis.call('HPEXPIRE', pendingKey, remaining, 'FIELDS', 1, user)
  end
  return #owners
end
`;

// Each operation receives membership, public roster, pending identity and
// lease witness keys in that order. They share the topic's cluster slot.
export const HOLD_MEMBERSHIP_SCRIPT = `
-- PRESENCE_HOLD_MEMBERSHIP
${LEASE_HELPERS}
local memberKey, topicKey, pendingKey, leaseKey = KEYS[1], KEYS[2], KEYS[3], KEYS[4]
local owner, user = ARGV[1], ARGV[2]
local grace, retention = tonumber(ARGV[3]), tonumber(ARGV[4])
if not grace or not retention then
  return redis.error_reply('PRESENCE_HOLD_MEMBERSHIP: grace/retention must be numeric')
end
if not redis.call('HGET', memberKey, owner) or not redis.call('HGET', topicKey, user) then return 0 end
local held = heldField(owner)
redis.call('HSET', memberKey, held, '1')
redis.call('HPEXPIRE', memberKey, grace, 'FIELDS', 1, held)
redis.call('HSET', leaseKey, owner, '1')
redis.call('HPEXPIRE', leaseKey, grace + retention, 'FIELDS', 1, owner)
redis.call('HDEL', memberKey, owner)
refreshRosterLease(memberKey, topicKey, pendingKey, user)
redis.call('HPEXPIRE', pendingKey, grace + 2 * retention, 'FIELDS', 1, '__conn:left')
return 1
`;

export const RESUME_MEMBERSHIP_SCRIPT = `
-- PRESENCE_RESUME_MEMBERSHIP
${LEASE_HELPERS}
local memberKey, topicKey, pendingKey, leaseKey = KEYS[1], KEYS[2], KEYS[3], KEYS[4]
if not redis.call('HGET', memberKey, ARGV[1]) then return 0 end
local changed = false
if ARGV[3] and ARGV[3] ~= '' and ARGV[3] ~= ARGV[1] then
  if redis.call('HDEL', memberKey, ARGV[3]) == 1 then changed = true end
  if eraseHold(memberKey, leaseKey, ARGV[3]) == 1 then changed = true end
end
if redis.call('EXISTS', leaseKey) == 1 then
  eraseHolds(memberKey, leaseKey)
  changed = true
end
if changed then
  refreshRosterLease(memberKey, topicKey, pendingKey, ARGV[2])
end
return 1
`;

export const EXPIRE_MEMBERSHIP_SCRIPT = `
-- PRESENCE_EXPIRE_MEMBERSHIP
${LEASE_HELPERS}
${DEPARTURE_HELPER}
local memberKey, topicKey, pendingKey, leaseKey = KEYS[1], KEYS[2], KEYS[3], KEYS[4]
local owner, user = ARGV[1], ARGV[2]
local held = eraseHold(memberKey, leaseKey, owner)
-- If the hold write failed, clean up the same disconnected generation.
local disconnected = redis.call('HDEL', memberKey, owner)
if held == 0 and disconnected == 0 then return redis.call('HEXISTS', topicKey, user) - 1 end
if refreshRosterLease(memberKey, topicKey, pendingKey, user) ~= 0 then return 0 end
local visible = redis.call('HDEL', topicKey, user)
local pendingRemoved = redis.call('HDEL', pendingKey, user)
redis.call('DEL', leaseKey)
if visible == 0 and held == 0 then return 0 end
if pendingRemoved == 0 then recordDeparture(pendingKey, ARGV[5], ARGV[6]) end
if ARGV[4] and ARGV[4] ~= '' then redis.call('PUBLISH', ARGV[3], ARGV[4]) end
return 1
`;
