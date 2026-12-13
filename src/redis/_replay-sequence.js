import { commandWasUnsent, evalCached } from '../shared/eval-cached.js';

// Neither append script issues an unprotected command after ZADD or XADD.
// A server refusal here precedes the append. Maintenance errors after the
// append are returned separately, and a missing reply proves nothing.
export function rejectedAppend(error) {
	if (commandWasUnsent(error) || error?.code === 'CIRCUIT_BROKEN') return true;
	if (error?.name !== 'ReplyError') return false;
	// ioredis identifies the command that received the server response.
	// Some clients retain only the Redis error code and message.
	if (error.command?.name === 'eval' || error.command?.name === 'evalsha') return true;
	return /^(?:OOM|READONLY|NOPERM|NOAUTH|LOADING|MISCONF|NOREPLICAS|BUSY|CLUSTERDOWN|TRYAGAIN|MOVED|ASK|WRONGTYPE|CROSSSLOT)\b/.test(error.message)
		|| /^ERR (?:ACL failure in script|The user executing the script can't run this command)\b/.test(error.message);
}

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
  redis.call('set', seqKey, given)
else
  if state ~= 'c' then redis.call('set', stateKey, 'c') end
  seqNum = redis.call('incr', seqKey)
  seqText = seqNum < 9007199254740992 and string.format('%.0f', seqNum) or redis.call('get', seqKey)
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
