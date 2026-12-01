import { evalCached } from '../shared/eval-cached.js';

// Caller-mode floor and the counter share the same Redis cluster slot.
// An active topic without a floor includes counters written by earlier releases.
export const CHECK_SEQUENCE = `
local given = ARGV[6]
local current = redis.call('get', seqKey)
local floor = current and redis.call('get', floorKey)
if current and current ~= '0' then
  if (given ~= '') ~= (floor ~= false) then return {'mode', current} end
  if given ~= '' and tonumber(given) <= tonumber(current) then return {'order', current} end
end
`;

export const ALLOCATE_SEQUENCE = `
local seqText
if given ~= '' then
  seqText = given
  if not floor then redis.call('set', floorKey, string.format('%.0f', tonumber(given) - 1)) end
  redis.call('set', seqKey, given)
else
  redis.call('incr', seqKey)
  seqText = redis.call('get', seqKey)
end
`;

// A privacy deletion can remove a hole in the middle or the tail. Persist
// its exact score only when the identified element was still present.
const ERASE = `
-- REPLAY_ERASE_WITH_FLOOR
local stream = ARGV[1] == 'stream'
local floor = redis.call('get', KEYS[2])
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
if floor and high > tonumber(floor) then redis.call('set', KEYS[2], string.format('%.0f', high), 'KEEPTTL') end
return removed
`;

export function eraseReplayMembers(redis, key, floorKey, format, members) {
	return evalCached(redis, ERASE, 2, key, floorKey, format, ...members);
}
