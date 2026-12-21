import { evalCached } from '../shared/eval-cached.js';

// Keep one state key per topic. A numeric token represents a vacant generation,
// 'c' an active counter, and 'f:<decimal>' a caller-numbered retention floor.
// A Cluster importing slot refuses EVAL when some declared keys are missing,
// so a live topic must not carry a second key used only while it is vacant.
export const CALLER_FLOOR = `
local function callerFloor(state)
  if state and string.sub(state, 1, 2) == 'f:' then return string.sub(state, 3) end
  return false
end
`;
export const CHECK_SEQUENCE = `
local given = ARGV[6]
local current = redis.call('get', seqKey)
local state = redis.call('get', stateKey)
local floor = current and callerFloor(state)
if current and current ~= '0' then
  if (given ~= '') ~= (floor ~= false) then return {'mode', current} end
  if given ~= '' and tonumber(given) <= tonumber(current) then return {'order', current} end
end
`;

export const ALLOCATE_SEQUENCE = `
local seqText
local seqNum
if given ~= '' then
  seqText = given
  seqNum = tonumber(given)
  if not floor then redis.call('set', stateKey, 'f:' .. string.format('%.0f', seqNum - 1)) end
  redis.call('set', seqKey, given, 'KEEPTTL')
else
  if state ~= 'c' then redis.call('set', stateKey, 'c') end
  seqNum = redis.call('incr', seqKey)
  seqText = seqNum < 9007199254740992 and string.format('%.0f', seqNum) or redis.call('get', seqKey)
end
`;

/** Server time in ms, as `now`. */
export const SERVER_NOW = `
local serverTime = redis.call('time')
local now = tonumber(serverTime[1]) * 1000 + math.floor(tonumber(serverTime[2]) / 1000)
`;

// Keep one absolute deadline for the whole topic. A rewrite or eviction
// can remove just one TTL, so checking the counter alone is insufficient.
// Needs SERVER_NOW in the same script.
export const STAMP_REPLAY = `
if ttl > 0 then
  redis.call('set', usedKey, now, 'KEEPTTL')
  local lifetime = ttl * 1000
  local target = lifetime + math.min(250, ttl * 50)
  local left = redis.call('pttl', seqKey)
  if left < lifetime or left > target
      or redis.call('pttl', bufKey) ~= left
      or redis.call('pttl', epochKey) ~= left
      or redis.call('pttl', usedKey) ~= left
      or redis.call('pttl', stateKey) ~= left then
    local deadline = now + target
    redis.call('pexpireat', seqKey, deadline)
    redis.call('pexpireat', bufKey, deadline)
    redis.call('pexpireat', epochKey, deadline)
    redis.call('pexpireat', usedKey, deadline)
    redis.call('pexpireat', stateKey, deadline)
  end
else
  -- A previous writer may have enabled expiry. INCR and SET KEEPTTL
  -- both preserve it, so remove it from the entire sequence space.
  redis.call('set', usedKey, now)
  if redis.call('pttl', seqKey) >= 0 or redis.call('pttl', bufKey) >= 0
      or redis.call('pttl', epochKey) >= 0 or redis.call('pttl', stateKey) >= 0 then
    redis.call('persist', seqKey)
    redis.call('persist', bufKey)
    redis.call('persist', epochKey)
    redis.call('persist', stateKey)
  end
end
`;

// A privacy deletion can remove a hole in the middle or the tail. Persist
// its exact score only when the identified element was still present.
const ERASE = `
-- REPLAY_ERASE_WITH_FLOOR
local stream = ARGV[1] == 'stream'
${CALLER_FLOOR}
local floor = callerFloor(redis.call('get', KEYS[2]))
local high = tonumber(floor)
local removed = 0
for i = 2, #ARGV do
  local member = ARGV[i]
  local score
  if floor then
    if stream then score = string.match(member, '^(%d+)')
    else score = redis.call('zscore', KEYS[1], member) end
  end
  local n
  if stream then n = redis.call('xdel', KEYS[1], member)
  else n = redis.call('zrem', KEYS[1], member) end
  if n > 0 and score and tonumber(score) > high then high = tonumber(score) end
  removed = removed + n
end
if floor and high > tonumber(floor) then redis.call('set', KEYS[2], 'f:' .. string.format('%.0f', high), 'KEEPTTL') end
return removed
`;

export function eraseReplayMembers(redis, key, floorKey, format, members) {
	return evalCached(redis, ERASE, 2, key, floorKey, format, ...members);
}
