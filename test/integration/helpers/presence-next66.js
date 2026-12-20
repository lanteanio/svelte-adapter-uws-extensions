// Released 0.6.0-next.66 presence writers (aed0abb711d284b45730f78b594b56ed084510ab).

export const JOIN_SCRIPT = `

local function decode(raw)
  if not raw then return nil end
  local ok, value = pcall(cjson.decode, raw)
  if ok and type(value) == 'table' then return value end
  return nil
end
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
local metadata = decode(redis.call('HGET', pendingKey, user))
if first or not metadata or (not value and metadata.data) then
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
local pendingTTL = ARGV[7] == '1' and redis.call('HPTTL', pendingKey, 'FIELDS', 1, user)[1] or 0
redis.call('HSET', pendingKey, user, cjson.encode(metadata))
redis.call('HPEXPIRE', pendingKey, math.max(ttl, pendingTTL), 'FIELDS', 1, user)
if ARGV[7] == '1' then
  local topicTTL = redis.call('HPTTL', topicKey, 'FIELDS', 1, user)[1]
  if topicTTL ~= -2 then
    redis.call('HPEXPIRE', topicKey, math.max(ttl, topicTTL), 'FIELDS', 1, user)
  end
else
  redis.call('HPEXPIRE', topicKey, ttl, 'FIELDS', 1, user)
end
return {first and 1 or 0, raw or false, reserved and 1 or 0, version, metadata.epoch, not value and 1 or 0, tonumber(metadata.revision) or 0}
`;

export const FINALIZE_JOIN_SCRIPT = `
-- PRESENCE_FINALIZE

local function decode(raw)
  if not raw then return nil end
  local ok, value = pcall(cjson.decode, raw)
  if ok and type(value) == 'table' then return value end
  return nil
end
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
