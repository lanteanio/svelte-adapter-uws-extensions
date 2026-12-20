import { JSON_PARTS } from './json-parts.js';

// Read the clock of the primary owning the script's declared key.
export const REDIS_NOW = `local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000.0 + math.floor(tonumber(t[2]) / 1000)`;
export const READ_REDIS_NOW = REDIS_NOW + '\nreturn now';

// Stamp serialized object fields without re-encoding nested JSON in Lua
// (Redis cjson cannot round-trip empty arrays). Follows REDIS_NOW; the
// stamp text is formatted once per call and shared by every value.
export const STAMP_JSON = `local stampTail = '"ts":' .. string.format('%.0f', now) .. '}'
local function stamp(raw)
  local sep = raw == '{}' and '' or ','
  return string.sub(raw, 1, -2) .. sep .. stampTail
end`;

/**
 * Lua script for server-side stale field cleanup.
 * Runs HGETALL + timestamp check + batch HDEL entirely on Redis,
 * avoiding transferring the full hash to the client. A compact cursor row
 * stores the timestamp as its fourth array element.
 *
 * KEYS[1] = hash key
 * ARGV[1] = ttlMs
 *
 * Returns number of removed fields.
 */
export const CLEANUP_SCRIPT = `-- CLEANUP_STALE
${JSON_PARTS}
local key = KEYS[1]
pcall(redis.replicate_commands)
${REDIS_NOW}
local ttlMs = tonumber(ARGV[1])
if ttlMs == nil then
  return redis.error_reply('CLEANUP: ttlMs must be numeric')
end
local all = redis.call('hgetall', key)
local stale = {}
for i = 1, #all, 2 do
  local ok, parsed = pcall(cjson.decode, all[i+1])
  local ts = ok and type(parsed) == 'table' and tonumber(parsed.ts or parsed[4]) or nil
  local deadline = ts and parsed.state and tonumber(parsed.deadline)
  if not ok then
    -- A valid cursor can contain a lone surrogate in its projection.
    local parts = jsonParts(all[i+1])
    ts = parts and tonumber(parts['"ts"'] or parts[4])
  end
  if not ts or (deadline and now >= deadline) or (not deadline and (now - ts) > ttlMs) then
    stale[#stale + 1] = all[i]
  end
end
if #stale > 0 then
  for i = 1, #stale, 512 do
    local stop = math.min(i + 511, #stale)
    redis.call('hdel', key, unpack(stale, i, stop))
  end
end
return #stale
`;

/**
 * Lua script for server-side count of live entries in a hash.
 * Runs HGETALL + timestamp check entirely on Redis,
 * returning just the integer count.
 *
 * KEYS[1] = hash key
 * ARGV[1] = now (ms)
 * ARGV[2] = ttlMs
 *
 * Returns number of live entries.
 */
export const COUNT_SCRIPT = `
local all = redis.call('hgetall', KEYS[1])
local now = tonumber(ARGV[1])
local ttlMs = tonumber(ARGV[2])
if now == nil or ttlMs == nil then
  return redis.error_reply('COUNT: now/ttlMs must be numeric')
end
local count = 0
for i = 1, #all, 2 do
  local ok, parsed = pcall(cjson.decode, all[i+1])
  local ts = ok and parsed and tonumber(parsed.ts) or nil
  if ts and (now - ts) <= ttlMs then
    count = count + 1
  end
end
return count
`;

/**
 * Lua script for server-side count of live entries with deduplication by userKey.
 * Used by presence where compound fields like `instanceId|userKey` mean one user
 * can have multiple hash fields across instances.
 *
 * KEYS[1] = hash key
 * ARGV[1] = now (ms)
 * ARGV[2] = ttlMs
 *
 * Returns number of unique live users.
 */
export const COUNT_DEDUP_SCRIPT = `
local all = redis.call('hgetall', KEYS[1])
local now = tonumber(ARGV[1])
local ttlMs = tonumber(ARGV[2])
if now == nil or ttlMs == nil then
  return redis.error_reply('COUNT_DEDUP: now/ttlMs must be numeric')
end
local seen = {}
for i = 1, #all, 2 do
  local ok, parsed = pcall(cjson.decode, all[i+1])
  local ts = ok and parsed and tonumber(parsed.ts) or nil
  if ts and (now - ts) <= ttlMs then
    local sep = string.find(all[i], '|', 1, true)
    local userKey = sep and string.sub(all[i], sep + 1) or all[i]
    seen[userKey] = true
  end
end
local count = 0
for _ in pairs(seen) do
  count = count + 1
end
return count
`;

/**
 * Lua script for server-side presence list with deduplication.
 * Runs HGETALL + timestamp check + per-user dedup entirely on Redis,
 * returning flat [userKey, json, ...] pairs.
 *
 * KEYS[1] = hash key
 * ARGV[1] = now (ms)
 * ARGV[2] = ttlMs
 *
 * Returns array of [userKey, json, userKey, json, ...].
 */
export const LIST_SCRIPT = `
local all = redis.call('hgetall', KEYS[1])
local now = tonumber(ARGV[1])
local ttlMs = tonumber(ARGV[2])
if now == nil or ttlMs == nil then
  return redis.error_reply('LIST: now/ttlMs must be numeric')
end
local seen = {}
local best = {}
for i = 1, #all, 2 do
  local ok, parsed = pcall(cjson.decode, all[i+1])
  local ts = ok and parsed and tonumber(parsed.ts) or nil
  if ts and (now - ts) <= ttlMs then
    local sep = string.find(all[i], '|', 1, true)
    local userKey = sep and string.sub(all[i], sep + 1) or all[i]
    if not seen[userKey] or ts > seen[userKey] then
      seen[userKey] = ts
      best[userKey] = all[i+1]
    end
  end
end
local out = {}
for k, v in pairs(best) do
  out[#out + 1] = k
  out[#out + 1] = v
end
return out
`;
