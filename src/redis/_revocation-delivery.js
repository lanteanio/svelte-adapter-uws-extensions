/** A contiguous, bounded stream. Never trim a revocation before every reader
 * acknowledged it and its window elapsed. Worker slots survive a
 * disconnect or crash, so capacity refusal is explicit backpressure.
 *
 * Every call of a registered worker names the newest entry it knows. If Redis
 * no longer has that entry or the registration, it lost history. A revocation
 * that another worker has not read may be gone too, so the same step removes
 * all registrations and notes the time. Every worker also names the last such time it knows. Behind
 * it, the worker starts anew without removing the registrations again, or the
 * workers would end each other forever. Ahead of it, Redis lost the removal. */
export const REVOCATIONS = `-- IDENTITY_REVOCATIONS_V2
pcall(redis.replicate_commands)
local op, worker, owner, signature = ARGV[1], ARGV[2], ARGV[3], ARGV[4]
local since, known, knownAt, knownOrigin = tonumber(ARGV[5]), tonumber(ARGV[6]), ARGV[7], ARGV[8]
local knownLoss = tonumber(ARGV[9])
local stored = redis.call('GET', KEYS[4])
if stored and stored ~= signature then return {'configuration_mismatch'} end
local function seq(entry)
  return tonumber(string.match(entry[1], '^(%d+)%-0$'))
end
local function decimal(n) return string.format('%.0f', n) end
local function micros()
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000000 + tonumber(t[2])
end
local function now() return math.floor(micros() / 1000) end
local slot = redis.call('HMGET', KEYS[3], worker, worker .. ':since', ':lost')
local current, claimed, loss = slot[1], tonumber(slot[2]) or 0, tonumber(slot[3]) or 0
-- Later than the owner that is replaced, whatever the clock of this server says.
if op == 'observe' then return {'ok', decimal(math.max(micros(), claimed + 1))} end
local function forget()
  loss = math.max(micros(), loss + 1, knownLoss + 1)
  redis.call('DEL', KEYS[2], KEYS[3])
  redis.call('HSET', KEYS[3], ':lost', decimal(loss))
  redis.call('SET', KEYS[4], signature)
end
-- An owner without a time of its own took the slot over after the time was written.
local replaced = current and current ~= owner and claimed >= since
local last = redis.call('XREVRANGE', KEYS[1], '+', '-', 'COUNT', 1)[1]
local high = last and seq(last) or 0
if op == 'register' then
  if replaced then
    if loss < knownLoss then forget() end
    return {'worker_replaced'}
  end
  local first = redis.call('XRANGE', KEYS[1], '-', '+', 'COUNT', 1)[1]
  local previous = tonumber(redis.call('ZSCORE', KEYS[2], worker))
  if loss < knownLoss or not stored and redis.call('EXISTS', KEYS[1], KEYS[2], KEYS[3]) > 0
    or previous and previous > high then
    forget()
    previous = nil
  end
  if not stored then redis.call('SET', KEYS[4], signature) end
  if not previous and redis.call('ZCARD', KEYS[2]) >= tonumber(ARGV[10]) then return {'worker_capacity'} end
  -- Rebuild a fresh process's unexpired fences even for acknowledged events.
  -- Keep its previous durable progress separately during this rewind: replacing
  -- a reader twice must not release a newer hold for an old, completed event.
  local already = math.max(previous or high, tonumber(redis.call('HGET', KEYS[3], worker .. ':prior')) or 0)
  redis.call('HSET', KEYS[3], worker, owner, worker .. ':since', decimal(since), worker .. ':prior', decimal(already))
  redis.call('ZADD', KEYS[2], first and seq(first) - 1 or 0, worker)
  return {'ok', already, decimal(loss), high}
end
local function lost()
  if known == 0 then return false end
  if known > high then return true end
  local id = decimal(known) .. '-0'
  local entry = known == high and last or redis.call('XRANGE', KEYS[1], id, id)[1]
  -- Trimmed, which takes an acknowledgement of this worker.
  if not entry then return false end
  return entry[2][2] ~= knownAt or entry[2][8] ~= knownOrigin
end
if current ~= owner or loss ~= knownLoss then
  -- A later process of this slot that is here, or was the last one to retire,
  -- explains the missing registration. A known entry that is gone does not.
  local left = not current and redis.call('HGET', KEYS[3], ':retired')
  local slotLeft, leftSince = string.match(left or '', '^(.*):(%d+)$')
  local succeeded = replaced or slotLeft == worker and tonumber(leftSince) > since
  if loss < knownLoss or loss == knownLoss and (not succeeded or lost()) then forget() end
  if replaced then return {'worker_replaced'} end
  return {'history_gap', succeeded and loss == knownLoss and 'successor_retired' or current and current ~= owner and 'registration_older' or 'registration_missing', decimal(loss)}
end
local cursor = tonumber(redis.call('ZSCORE', KEYS[2], worker))
local gap, from, limit, entries
if not stored then gap = 'configuration_missing'
elseif not cursor then gap = 'position_missing'
elseif cursor > high or lost() then gap = 'entry_missing'
elseif op == 'read' then
  limit, entries = math.min(high, tonumber(ARGV[10])), {}
  -- Read past a pending local close without moving the durable cursor.
  -- On process replacement the reader starts at the durable position again.
  from = math.max(cursor, tonumber(ARGV[11]))
  if limit > from then
    entries = redis.call('XRANGE', KEYS[1], decimal(from + 1) .. '-0', decimal(limit) .. '-0', 'COUNT', 64)
    if #entries == 0 or seq(entries[1]) ~= from + 1 then gap = 'entry_missing' end
  end
end
if gap then
  forget()
  return {'history_gap', gap, decimal(loss)}
end
if op == 'read' then return {'ok', cursor, high, #entries > 0 and now() or 0, entries} end
if op == 'retire' then
  redis.call('ZREM', KEYS[2], worker)
  redis.call('HDEL', KEYS[3], worker, worker .. ':since', worker .. ':prior')
  redis.call('HSET', KEYS[3], ':retired', worker .. ':' .. decimal(since))
  return {'ok'}
end
if op == 'ack' then
  if tonumber(ARGV[10]) > cursor then redis.call('ZADD', KEYS[2], ARGV[10], worker) end
  return {'ok'}
end
local cap, window, time = tonumber(ARGV[10]), tonumber(ARGV[11]), now()
local size = redis.call('XLEN', KEYS[1])
if size >= cap then
  local head = redis.call('XRANGE', KEYS[1], '-', '+', 'COUNT', 1)[1]
  local slowest = redis.call('ZRANGE', KEYS[2], 0, 0, 'WITHSCORES')
  if size > cap or seq(head) > tonumber(slowest[2]) or tonumber(head[2][2]) + window > time then return {'stream_capacity'} end
end
if high >= 9007199254740990 then return {'stream_capacity'} end
redis.call('XADD', KEYS[1], 'MAXLEN', '=', cap, decimal(high + 1) .. '-0',
  'at', decimal(time), 'identity', ARGV[12], 'reason', ARGV[13], 'origin', owner)
return {'ok', high + 1, decimal(time)}
`;
