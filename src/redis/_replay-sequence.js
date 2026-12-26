import { evalCached } from '../shared/eval-cached.js';
import { DROPPED_TOPIC_SECONDS } from '../shared/replay-dropped.js';

// Keep one state key per topic. A numeric token represents a vacant generation,
// 'c' an active counter, 'f:<decimal>' a caller-numbered retention floor, and
// 'd:<epoch>:<seq>' a dropped topic, with 'f' behind it when callers number it
// and 'e' when its events were gone before. A counter that got a new epoch after
// a lost event keeps its first one as 'c:<epoch>', and as 'o<epoch>' in the record
// of a dropped topic: publishIdempotent knows its earlier requests by it.
// A Cluster importing slot refuses EVAL when some declared keys are missing,
// so a live topic must not carry a second key used only while it is vacant.
export const CALLER_FLOOR = `
local function callerFloor(state)
  if state and string.sub(state, 1, 2) == 'f:' then return string.sub(state, 3) end
  return false
end
`;
/** Pattern of a dropped topic's state: epoch, number, 'f' for a caller-numbered one, and the first epoch if it had another. */
export const DROPPED = "'^d:(%d+):(%d+)(f?)o?(%d*)e?$'";
/** Pattern of a counter whose topic had another epoch before. */
export const RENEWED = "'^c:(%d+)$'";

// `last` is the topic's number, also of a dropped one. A topic whose events are
// gone has lost everything up to it.
export const CHECK_SEQUENCE = `
local given = ARGV[6]
local current = redis.call('get', seqKey)
local state = redis.call('get', stateKey)
local floor = current and callerFloor(state)
local last, keptEpoch, keptMode, keptFirst = current, nil, nil, nil
if not current and state then
  keptEpoch, last, keptMode, keptFirst = string.match(state, ${DROPPED})
  if keptMode == 'f' then floor = last end
end
if last and last ~= '0' then
  if (given ~= '') ~= (floor ~= false) then return {'mode', last} end
  if given ~= '' and tonumber(given) <= tonumber(last) then return {'order', last} end
end
`;

/**
 * Open the topic when it has no counter. A dropped one goes on with its number
 * and epoch, and a vacant one takes its token as the epoch. Any other draws a
 * new epoch. Needs `createdEpoch` text in `createEpoch`.
 *
 * @param {string} createEpoch
 */
export const openSequence = (createEpoch) => `
if not current then
  redis.call('unlink', bufKey)
  if keptEpoch then
    redis.call('set', epochKey, keptEpoch)
    if last ~= '0' then redis.call('set', seqKey, last) end
    if keptMode == 'f' then redis.call('set', stateKey, 'f:' .. last) end
  elseif tonumber(state) then
    redis.call('set', epochKey, state)
  else
    ${createEpoch}
    redis.call('set', epochKey, createdEpoch(epochKey, ARGV[5]))
  end
end
`;

/**
 * The marker of an append that opened the topic, nil for any other. 'returned'
 * is a topic that lost its events to `maxTopics`, not to `ttlSeconds`.
 */
export const OPENED = "not current and (keptEpoch and string.sub(state, -1) ~= 'e' and 'returned' or 'created') or nil";

/** Note that a topic has a counter, unless its state says so. Needs `live`, `state` and `keptFirst`. */
export const COUNTER_STATE = `
if state ~= 'c' and not (live and state and string.match(state, ${RENEWED})) then
  redis.call('set', stateKey, keptFirst and keptFirst ~= '' and 'c:' .. keptFirst or 'c')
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
  local live = current
  ${COUNTER_STATE}
  seqNum = redis.call('incr', seqKey)
  seqText = seqNum < 9007199254740992 and string.format('%.0f', seqNum) or redis.call('get', seqKey)
end
`;

/** Server time in ms, as `now`. */
export const SERVER_NOW = `
local serverTime = redis.call('time')
local now = tonumber(serverTime[1]) * 1000 + math.floor(tonumber(serverTime[2]) / 1000)
`;

/** How long the counter, epoch and state keys outlive the events, in ms. */
export const DROPPED_MS = DROPPED_TOPIC_SECONDS * 1000;

// The events and the use stamp share one deadline. The number, the epoch and
// the state outlive them by a fixed time, so a topic without events keeps its
// place. A rewrite or eviction can remove just one TTL, so checking the counter
// alone is insufficient. Needs SERVER_NOW in the same script.
export const STAMP_REPLAY = `
if ttl > 0 then
  redis.call('set', usedKey, now, 'KEEPTTL')
  local lifetime = ttl * 1000
  local target = lifetime + math.min(250, ttl * 50)
  local left = redis.call('pttl', usedKey)
  if left < lifetime or left > target
      or redis.call('pttl', bufKey) ~= left
      or redis.call('pttl', seqKey) ~= left + ${DROPPED_MS}
      or redis.call('pttl', epochKey) ~= left + ${DROPPED_MS}
      or redis.call('pttl', stateKey) ~= left + ${DROPPED_MS} then
    local deadline = now + target
    redis.call('pexpireat', bufKey, deadline)
    redis.call('pexpireat', usedKey, deadline)
    redis.call('pexpireat', seqKey, deadline + ${DROPPED_MS})
    redis.call('pexpireat', epochKey, deadline + ${DROPPED_MS})
    redis.call('pexpireat', stateKey, deadline + ${DROPPED_MS})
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
