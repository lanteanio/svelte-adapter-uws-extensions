import { MAX_ALARM_GENERATION } from '../shared/alarm-generation.js';

// All keys share one slot. Keep generations and attempts as strings: Lua
// numbers cannot exactly represent every signed BIGINT, including the result of
// HINCRBY, and tostring() rounds large integers.
//
// KEYS: 1 due ZSET, 2 meta HASH, 3 reserved HASH, 4 committed HASH, 5 current
// HASH, 6 attempt HASH (topic -> "generation:attempt" of a requeued schedule),
// 7 executions HASH (execution id -> JSON record), 8 execution order ZSET (all
// scores 0, members are execution ids so ZRANGEBYLEX pages them in order).
// 9 retired floors HASH; 10 clear lease, 11/12 temporary reserved/committed HASHes.
//
// An execution id is the topic with every NUL byte written as NUL 0x01, then
// NUL NUL, then the generation. Byte order of ids is the (topic, generation)
// tuple order of the unescaped values.
export const ALARM_GENERATION_SCRIPT = `-- ORDERED_ALARM_GENERATIONS_V3
local maximum = '${MAX_ALARM_GENERATION}'
local function less(a, b)
  return #a < #b or (#a == #b and a < b)
end
local function valid(value, zero)
  if zero and value == '0' then return true end
  return type(value) == 'string' and string.match(value, '^[1-9][0-9]*$')
    and not less(maximum, value)
end
local function fail(message)
  error({ err = 'ERR ' .. message })
end
local function corrupt()
  fail('redis alarm store: inconsistent generation authority')
end
local function validate(topic, score, payload, reserved, committed, current)
  local legacy = false
  if not reserved then
    if committed or current then corrupt() end
    reserved, committed = '0', '0'
    if score then
      reserved, committed, current, legacy = '1', '1', '1', true
    end
  elseif not valid(reserved, false) or not valid(committed, true)
    or less(reserved, committed) then
    corrupt()
  end
  if score then
    if not valid(current, false) or current ~= committed then corrupt() end
  elseif current then
    corrupt()
  end
  return {topic=topic, score=score, payload=payload, reserved=reserved,
    committed=committed, current=current, legacy=legacy}
end
local function read(topic, skipPayload)
  return validate(topic, redis.call('ZSCORE', KEYS[1], topic),
    not skipPayload and redis.call('HGET', KEYS[2], topic), redis.call('HGET', KEYS[3], topic),
    redis.call('HGET', KEYS[4], topic), redis.call('HGET', KEYS[5], topic))
end
local function adopt(row)
  if row.legacy then
    redis.call('HSET', KEYS[3], row.topic, '1')
    redis.call('HSET', KEYS[4], row.topic, '1')
    redis.call('HSET', KEYS[5], row.topic, '1')
  end
end
local function result(row)
  if not row.score then return {} end
  return {row.topic, row.score, row.payload or '', row.current}
end
local function id(topic, generation)
  return (string.gsub(topic, '%z', '\\0\\1')) .. '\\0\\0' .. generation
end
local function execution(topic, generation)
  local raw = redis.call('HGET', KEYS[7], id(topic, generation))
  if not raw then return nil end
  local ok, record = pcall(cjson.decode, raw)
  if not ok or type(record) ~= 'table' or record.topic ~= topic
    or record.generation ~= generation or type(record.attempt) ~= 'string' then
    fail('redis alarm store: inconsistent execution record')
  end
  return record
end
-- The attempt the next claim of the current schedule receives. Only an entry
-- written by requeue for this exact generation counts.
local function attempt(row)
  local value = redis.call('HGET', KEYS[6], row.topic)
  if not value then return '1' end
  local generation, count = string.match(value, '^([1-9][0-9]*):([1-9][0-9]*)$')
  if not generation then fail('redis alarm store: inconsistent execution record') end
  if generation ~= row.current then return '1' end
  return count
end
-- KEYS[9] holds 256 retired watermarks. Keep near-exhausted topics
-- separate so one such topic cannot exhaust a shared bucket.
local threshold = '4611686018427387904'
local function bucket(topic)
  local hash = 0
  for i = 1, #topic do hash = (hash * 33 + string.byte(topic, i)) % 256 end
  return tostring(hash)
end
local function floor(field)
  local value = redis.call('HGET', KEYS[9], field)
  if not value then return '0' end
  if not valid(value, false) or not less(value, threshold) then corrupt() end
  return value
end
local function prepareRetirement(row, completing)
  if row.score or row.reserved == '0' or row.reserved ~= row.committed or not less(row.reserved, threshold) then return end
  if row.reserved ~= completing and redis.call('HEXISTS', KEYS[7], id(row.topic, row.reserved)) == 1 then return end
  redis.call('HLEN', KEYS[6])
  local field = bucket(row.topic)
  if less(floor(field), row.reserved) then redis.call('HSET', KEYS[9], field, row.reserved) end
  return true
end
local function retire(row)
  redis.call('HDEL', KEYS[6], row.topic)
  redis.call('HDEL', KEYS[4], row.topic)
  redis.call('HDEL', KEYS[3], row.topic)
end
local function dispatch()
local operation, token = ARGV[1], ARGV[2]
local owner = redis.call('GET', KEYS[10])
if operation == 'clear-begin' then
  if owner then return {'@alarm-clear-busy'} end
  -- Preflight types before touching any live records.
  redis.call('ZCARD', KEYS[1])
  redis.call('HLEN', KEYS[2])
  if redis.call('HLEN', KEYS[3]) ~= redis.call('HLEN', KEYS[4]) then corrupt() end
  for i = 5, 7 do redis.call('HLEN', KEYS[i]) end
  if redis.call('HLEN', KEYS[9]) > 256 then corrupt() end
  for _, field in ipairs(redis.call('HKEYS', KEYS[9])) do
    local n = tonumber(field)
    if not n or n < 0 or n > 255 or tostring(n) ~= field or n ~= math.floor(n) then corrupt() end
    floor(field)
  end
  redis.call('UNLINK', KEYS[11], KEYS[12])
  redis.call('SET', KEYS[10], token, 'PX', 30000)
  return 1
end
if operation == 'clear-abort' then
  if owner == token then redis.call('UNLINK', KEYS[10], KEYS[11], KEYS[12]) end
  return 1
end
if operation == 'clear-page' or operation == 'clear-commit' then
  if owner ~= token then fail('redis alarm store: clear lease expired; schedules preserved') end
  if operation == 'clear-page' then
    local scheduled = ARGV[3] == 'scheduled'
    local out = {0}
    for i = 4, #ARGV do
      local row = read(ARGV[i], true)
      if scheduled and not row.legacy then out[1] = out[1] + 1 end
      if row.reserved ~= '0' and (scheduled or not row.score) then
        if not less(row.reserved, threshold) or redis.call('HEXISTS', KEYS[7], id(row.topic, row.reserved)) == 1 then
          redis.call('HSET', KEYS[11], row.topic, row.reserved)
          redis.call('HSET', KEYS[12], row.topic, row.reserved)
        else
          out[#out+1] = bucket(row.topic)
          out[#out+1] = row.reserved
        end
      end
    end
    redis.call('PEXPIRE', KEYS[10], 30000)
    redis.call('PEXPIRE', KEYS[11], 60000)
    redis.call('PEXPIRE', KEYS[12], 60000)
    return out
  end
  -- Every reserved row has a committed field, and their cardinalities
  -- agree. Every current field must belong to a non-legacy scheduled row.
  if redis.call('HLEN', KEYS[5]) ~= tonumber(ARGV[3]) then corrupt() end
  local updates = {}
  for i = 4, #ARGV, 2 do
    if less(floor(ARGV[i]), ARGV[i+1]) then updates[#updates+1] = ARGV[i]; updates[#updates+1] = ARGV[i+1] end
  end
  local keep = redis.call('EXISTS', KEYS[11]) == 1
  if keep ~= (redis.call('EXISTS', KEYS[12]) == 1) then corrupt() end
  if redis.acl_check_cmd then
    if not redis.acl_check_cmd('UNLINK', KEYS[1], KEYS[2], KEYS[3], KEYS[4], KEYS[5], KEYS[6], KEYS[10]) then
      fail('redis alarm store: clear requires UNLINK on the alarm namespace')
    end
    if keep and (not redis.acl_check_cmd('RENAME', KEYS[11], KEYS[3]) or not redis.acl_check_cmd('RENAME', KEYS[12], KEYS[4])
      or not redis.acl_check_cmd('PERSIST', KEYS[3]) or not redis.acl_check_cmd('PERSIST', KEYS[4])) then
      fail('redis alarm store: clear requires RENAME and PERSIST on retained authority')
    end
  else
    -- Pre-7 Redis enforces command ACLs inside scripts without offering
    -- acl_check_cmd. All declared keys share its single read/write ACL grant.
    -- Probe RENAME on the same staging key and PERSIST on its renewable TTL.
    -- UNLINK of our lease proves that command before publishing any floors.
    if keep then
      redis.call('RENAME', KEYS[11], KEYS[11])
      redis.call('PEXPIRE', KEYS[11], 60000)
      redis.call('PERSIST', KEYS[11])
      redis.call('PEXPIRE', KEYS[11], 60000)
    end
    redis.call('UNLINK', KEYS[10])
  end
  if #updates > 0 then redis.call('HSET', KEYS[9], unpack(updates)) end
  redis.call('UNLINK', KEYS[1], KEYS[2], KEYS[3], KEYS[4], KEYS[5], KEYS[6], KEYS[10])
  if keep then
    redis.call('RENAME', KEYS[11], KEYS[3])
    redis.call('RENAME', KEYS[12], KEYS[4])
    redis.call('PERSIST', KEYS[3])
    redis.call('PERSIST', KEYS[4])
  end
  return 1
end
if owner then return {'@alarm-clear-busy'} end
if operation == 'compact' then
  for i = 2, #ARGV do
    local row = read(ARGV[i], true)
    if prepareRetirement(row) then retire(row) end
  end
  return 1
end
if operation == 'due' then
  local count = tonumber(ARGV[3])
  local entries
  if ARGV[4] == 'after' then
    local afterScore = ARGV[5]
    local afterTopic = ARGV[6]
    entries = {}
    local cutoff = tonumber(ARGV[2])
    if tonumber(afterScore) <= cutoff then
      local startRank
      local curScore = redis.call('ZSCORE', KEYS[1], afterTopic)
      if curScore ~= false and tonumber(curScore) == tonumber(afterScore) then
        startRank = redis.call('ZRANK', KEYS[1], afterTopic) + 1
      else
        local bucketStart = redis.call('ZCOUNT', KEYS[1], '-inf', '(' .. afterScore)
        local bucketSize = redis.call('ZCOUNT', KEYS[1], afterScore, afterScore)
        local lo = bucketStart
        local hi = bucketStart + bucketSize
        while lo < hi do
          local mid = math.floor((lo + hi) / 2)
          local item = redis.call('ZRANGE', KEYS[1], mid, mid)[1]
          if item <= afterTopic then
            lo = mid + 1
          else
            hi = mid
          end
        end
        startRank = lo
      end
      local candidate = redis.call('ZRANGE', KEYS[1], startRank, startRank + count - 1, 'WITHSCORES')
      for index = 1, #candidate, 2 do
        if tonumber(candidate[index + 1]) > cutoff then break end
        entries[#entries + 1] = candidate[index]
        entries[#entries + 1] = candidate[index + 1]
      end
    end
  else
    local offset = tonumber(ARGV[4]) or 0
    entries = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[2], 'WITHSCORES', 'LIMIT', offset, count)
  end
  local rows, out = {}, {}
  -- Bound unpack's argument count even when dueBatch exceeds Lua's stack limit.
  -- Read and validate every chunk before legacy adoption: scripts do not roll
  -- back writes if a later chunk has corrupt authority or a wrong key type.
  for first = 1, #entries, 512 do
    local topics = {}
    for index = first, math.min(first + 511, #entries), 2 do
      topics[#topics + 1] = entries[index]
    end
    local payloads = redis.call('HMGET', KEYS[2], unpack(topics))
    local reserved = redis.call('HMGET', KEYS[3], unpack(topics))
    local committed = redis.call('HMGET', KEYS[4], unpack(topics))
    local current = redis.call('HMGET', KEYS[5], unpack(topics))
    for index, topic in ipairs(topics) do
      rows[#rows + 1] = validate(topic, entries[first + (index - 1) * 2 + 1],
        payloads[index], reserved[index], committed[index], current[index])
    end
  end
  for _, row in ipairs(rows) do
    adopt(row)
    table.insert(out, result(row))
  end
  return out
end
if operation == 'executions' then
  local start = '-'
  if ARGV[3] then start = '(' .. id(ARGV[3], ARGV[4]) end
  local ids = redis.call('ZRANGEBYLEX', KEYS[8], start, '+', 'LIMIT', 0, tonumber(ARGV[2]) + 1)
  if #ids == 0 then return {} end
  local records = redis.call('HMGET', KEYS[7], unpack(ids))
  for index = 1, #ids do
    if not records[index] then fail('redis alarm store: inconsistent execution record') end
  end
  return records
end
if operation == 'execution' then
  return redis.call('HGET', KEYS[7], id(ARGV[2], ARGV[3]))
end
if operation == 'complete' then
  local record = execution(ARGV[2], ARGV[3])
  if not record or record.attempt ~= ARGV[4] then return 0 end
  local key = id(ARGV[2], ARGV[3])
  local row = read(ARGV[2], true)
  redis.call('ZCARD', KEYS[8])
  local retiring = prepareRetirement(row, ARGV[3])
  redis.call('HDEL', KEYS[7], key)
  redis.call('ZREM', KEYS[8], key)
  if retiring then retire(row) end
  return 1
end
if operation == 'fail' then
  local record = execution(ARGV[2], ARGV[3])
  if not record or record.attempt ~= ARGV[4] then return 0 end
  -- A repeated outcome for the same attempt keeps the first failure time.
  if record.status ~= 'failed' then
    record.status, record.failedAt, record.errorClass = 'failed', ARGV[5], 'handler'
    redis.call('HSET', KEYS[7], id(ARGV[2], ARGV[3]), cjson.encode(record))
  end
  return 1
end
local row = read(ARGV[2])
if operation == 'next' then
  if row.reserved == maximum then fail('redis alarm store: generation allocator exhausted') end
  adopt(row)
  if row.reserved == '0' then
    local retired = floor(bucket(row.topic))
    -- HINCRBY returns a lossy Lua number. Use Redis' exact integer addition,
    -- checking the permission before creating either authority field.
    if redis.acl_check_cmd then
      if not redis.acl_check_cmd('HINCRBY', KEYS[3], row.topic, 1)
        or not redis.acl_check_cmd('HSET', KEYS[4], row.topic, retired)
        or (retired ~= '0' and not redis.acl_check_cmd('HSET', KEYS[3], row.topic, retired)) then
        fail('redis alarm store: reservation requires HINCRBY and HSET on its authority')
      end
      redis.call('HSET', KEYS[4], row.topic, retired)
      if retired ~= '0' then redis.call('HSET', KEYS[3], row.topic, retired) end
    else
      -- Both fresh fields are absent. One command permission covers every
      -- write, so denied HINCRBY cannot strand a committed-only authority.
      redis.call('HINCRBY', KEYS[4], row.topic, retired)
      if retired ~= '0' then redis.call('HINCRBY', KEYS[3], row.topic, retired) end
    end
  end
  redis.call('HINCRBY', KEYS[3], row.topic, 1)
  return redis.call('HGET', KEYS[3], row.topic)
end
if operation == 'get' then
  adopt(row)
  return result(row)
end
if operation == 'set' then
  local generation = ARGV[3]
  if not valid(generation, false) then fail('redis alarm store: invalid generation') end
  if generation ~= row.reserved or not less(row.committed, generation) then return 0 end
  local at = tonumber(ARGV[4])
  if not at or at ~= at or at == math.huge or at == -math.huge then
    fail('redis alarm store: at must be finite')
  end
  redis.call('HSET', KEYS[2], row.topic, ARGV[5])
  redis.call('ZADD', KEYS[1], ARGV[4], row.topic)
  redis.call('HSET', KEYS[4], row.topic, generation)
  redis.call('HSET', KEYS[5], row.topic, generation)
  redis.call('HDEL', KEYS[6], row.topic)
  return 1
end
if operation == 'delete' then
  if row.current ~= ARGV[3] then return 0 end
  adopt(row)
  redis.call('HLEN', KEYS[6])
  row.score = false
  local retiring = prepareRetirement(row)
  redis.call('ZREM', KEYS[1], row.topic)
  redis.call('HDEL', KEYS[2], row.topic)
  redis.call('HDEL', KEYS[5], row.topic)
  redis.call('HDEL', KEYS[6], row.topic)
  if retiring then retire(row) end
  return 1
end
if operation == 'claim' then
  local generation = ARGV[3]
  if not row.score or row.current ~= generation then return false end
  local key = id(row.topic, generation)
  if redis.call('HEXISTS', KEYS[7], key) == 1 then
    fail('redis alarm store: inconsistent execution record')
  end
  -- Never evict retained work: refuse the claim and keep the schedule.
  if redis.call('ZCARD', KEYS[8]) >= tonumber(ARGV[5]) then return -1 end
  local count = attempt(row)
  adopt(row)
  redis.call('HSET', KEYS[7], key, cjson.encode({topic=row.topic, generation=generation,
    score=row.score, payload=row.payload or '', attempt=count, status='claimed', claimedAt=ARGV[4]}))
  redis.call('ZADD', KEYS[8], 0, key)
  redis.call('ZREM', KEYS[1], row.topic)
  redis.call('HDEL', KEYS[2], row.topic)
  redis.call('HDEL', KEYS[5], row.topic)
  redis.call('HDEL', KEYS[6], row.topic)
  return count
end
if operation == 'requeue' then
  local generation = ARGV[3]
  local record = execution(row.topic, generation)
  if not record or record.attempt ~= ARGV[4] then return 0 end
  if record.status ~= 'failed' and ARGV[7] ~= '1' then return 0 end
  -- A newer reservation or an existing schedule wins over the retry.
  if row.score or row.reserved ~= generation or row.committed ~= generation then return 0 end
  local at = tonumber(ARGV[5])
  if not at or at ~= at or at == math.huge or at == -math.huge then
    fail('redis alarm store: at must be finite')
  end
  redis.call('HSET', KEYS[2], row.topic, ARGV[8])
  redis.call('ZADD', KEYS[1], ARGV[5], row.topic)
  redis.call('HSET', KEYS[5], row.topic, generation)
  redis.call('HSET', KEYS[6], row.topic, generation .. ':' .. ARGV[6])
  local key = id(row.topic, generation)
  redis.call('HDEL', KEYS[7], key)
  redis.call('ZREM', KEYS[8], key)
  return 1
end
fail('redis alarm store: unknown operation')
end
local ok, reply = pcall(dispatch)
if not ok then
  if type(reply) == 'table' and reply.err then return reply end
  return redis.error_reply('ERR ' .. tostring(reply))
end
return reply
`;
