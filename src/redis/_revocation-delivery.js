/** A contiguous, bounded stream. Never trim a revocation before every reader
 * acknowledged it and the late-open window elapsed. Worker slots survive a
 * disconnect or crash, so capacity refusal is explicit backpressure. */
export const REVOCATIONS = `-- IDENTITY_REVOCATIONS_V1
pcall(redis.replicate_commands)
local op, worker, owner, signature = ARGV[1], ARGV[2], ARGV[3], ARGV[4]
local stored = redis.call('GET', KEYS[4])
if stored and stored ~= signature then return {'configuration_mismatch'} end
local function seq(entry)
  return tonumber(string.match(entry[1], '^(%d+)%-0$'))
end
local function decimal(n) return string.format('%.0f', n) end
local function now()
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end
if op == 'observe' then
  return {'ok', redis.call('HGET', KEYS[3], worker) or '', redis.call('HGET', KEYS[3], ':retired') or ''}
end
if op == 'register' then
  local current = redis.call('HGET', KEYS[3], worker)
  if current == owner then return {'ok', tonumber(redis.call('HGET', KEYS[3], worker .. ':prior')) or 0} end
  if (current or '') ~= ARGV[6] then return {'worker_replaced'} end
  local retired = redis.call('HGET', KEYS[3], ':retired') or ''
  if not current and retired ~= ARGV[7] then return {'ok', 'changed', retired} end
  if not stored then
    if redis.call('EXISTS', KEYS[1], KEYS[2], KEYS[3]) > 0 then return {'history_gap'} end
    redis.call('SET', KEYS[4], signature)
  end
  if not redis.call('ZSCORE', KEYS[2], worker) and redis.call('ZCARD', KEYS[2]) >= tonumber(ARGV[5]) then
    return {'worker_capacity'}
  end
  local first = redis.call('XRANGE', KEYS[1], '-', '+', 'COUNT', 1)[1]
  local last = redis.call('XREVRANGE', KEYS[1], '+', '-', 'COUNT', 1)[1]
  local previous = redis.call('ZSCORE', KEYS[2], worker)
  if previous and (tonumber(previous) > (last and seq(last) or 0) or first and tonumber(previous) < seq(first) - 1) then return {'history_gap'} end
  -- Rebuild a fresh process's unexpired fences even for acknowledged events.
  -- Keep its previous durable progress separately during this rewind: replacing
  -- a reader twice must not release a newer hold for an old, completed event.
  local already = math.max(tonumber(previous) or (last and seq(last) or 0),
    tonumber(redis.call('HGET', KEYS[3], worker .. ':prior')) or 0)
  redis.call('HSET', KEYS[3], worker .. ':prior', decimal(already))
  redis.call('ZADD', KEYS[2], first and seq(first) - 1 or 0, worker)
  redis.call('HSET', KEYS[3], worker, owner)
  return {'ok', already}
end
if not stored or redis.call('HGET', KEYS[3], worker) ~= owner then return {'worker_replaced'} end
if op == 'retire' then
  redis.call('HSET', KEYS[3], ':retired', owner)
  redis.call('ZREM', KEYS[2], worker)
  redis.call('HDEL', KEYS[3], worker, worker .. ':prior')
  return {'ok'}
end
local cursor = tonumber(redis.call('ZSCORE', KEYS[2], worker))
if not cursor then return {'history_gap'} end
if op == 'ack' then
  if cursor == tonumber(ARGV[5]) then redis.call('ZADD', KEYS[2], ARGV[6], worker)
  elseif cursor ~= tonumber(ARGV[6]) then return {'history_gap'} end
  return {'ok'}
end
local last = redis.call('XREVRANGE', KEYS[1], '+', '-', 'COUNT', 1)[1]
local high = last and seq(last) or 0
if cursor > high then return {'history_gap'} end
if op == 'read' then
  local limit = math.min(high, tonumber(ARGV[5]))
  -- Read past a pending local close without moving the durable cursor.
  -- On process replacement the reader starts at the durable position again.
  local scanned = math.max(cursor, tonumber(ARGV[6]) or 0)
  if scanned > high then return {'history_gap'} end
  local entries = redis.call('XRANGE', KEYS[1], decimal(scanned + 1) .. '-0', decimal(limit) .. '-0', 'COUNT', 64)
  if limit > scanned and (#entries == 0 or seq(entries[1]) ~= scanned + 1) then return {'history_gap'} end
  return {'ok', cursor, high, now(), entries}
end
if op ~= 'append' then return {'history_gap'} end
local cap, window, time = tonumber(ARGV[5]), tonumber(ARGV[6]), now()
local size = redis.call('XLEN', KEYS[1])
if size >= cap then
  local head = redis.call('XRANGE', KEYS[1], '-', '+', 'COUNT', 1)[1]
  local slowest = redis.call('ZRANGE', KEYS[2], 0, 0, 'WITHSCORES')
  if size > cap or seq(head) > tonumber(slowest[2]) or tonumber(head[2][2]) + window > time then return {'stream_capacity'} end
end
if high >= 9007199254740990 then return {'stream_capacity'} end
redis.call('XADD', KEYS[1], 'MAXLEN', '=', cap, decimal(high + 1) .. '-0',
  'at', decimal(time), 'identity', ARGV[7], 'reason', ARGV[8], 'origin', owner)
return {'ok', high + 1}
`;
