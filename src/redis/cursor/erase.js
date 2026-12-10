import { REDIS_NOW, STAMP_JSON } from '../../shared/scripts.js';

// Connection keys start with an instance id. The reserved field stays on the
// cursor slot, including when a prefix or topic contains an empty hash tag.
export const ERASE_FIELD = '\0cursor.erase:';

// A suffix keeps a non-empty first hash tag in the same slot. Without one,
// Redis hashes the whole key and the suffix could move it, so the caller keeps
// the one-key receipt fence instead.
export function erasureStateKey(key) {
	const open = key.indexOf('{');
	if (open === -1) return null;
	const close = key.indexOf('}', open + 1);
	return close > open + 1 ? key + ':erase' : null;
}

// Match the activation written by the erasure in the same Redis operation
// that stores the snapshot. A peer can erase after this worker submits a
// write but before Redis executes it or before the relay reaches this worker.
export const SNAPSHOT_SCRIPT = `
-- CURSOR_SNAPSHOT_V1
pcall(redis.replicate_commands)
${REDIS_NOW}
${STAMP_JSON}
for i = 4, #ARGV, 2 do ARGV[i] = stamp(ARGV[i]) end
local quiet = false
if #KEYS == 2 then
  local state = redis.call('GET', KEYS[2])
  -- An empty hash has no receipts. For an existing hash with an expired
  -- companion, check only the fields in this write. A rolling upgrade
  -- or delayed snapshot must still respect every older receipt.
  -- Every erasure sets '1' in the script that stores its receipt, so
  -- extending a '0' keeps a busy hash quiet without hiding a receipt.
  if state == '0' then
    redis.call('EXPIRE', KEYS[2], ARGV[2])
  elseif not state and redis.call('EXISTS', KEYS[1]) == 0 then
    state = '0'
    redis.call('SET', KEYS[2], state, 'EX', ARGV[2])
  end
  quiet = state == '0'
end
local stored = 0
for first = 3, #ARGV, 256 do
  local last = math.min(first + 255, #ARGV)
  if quiet then
    redis.call('HSET', KEYS[1], unpack(ARGV, first, last))
    stored = stored + (last - first + 1) / 2
  else
    local markers = {}
    for i = first, last, 2 do markers[#markers + 1] = ARGV[1] .. ARGV[i] end
    local receipts = redis.call('HMGET', KEYS[1], unpack(markers))
    local hasReceipt = false
    for _, receipt in ipairs(receipts) do
      if receipt then hasReceipt = true; break end
    end
    if not hasReceipt then
      redis.call('HSET', KEYS[1], unpack(ARGV, first, last))
      stored = stored + #markers
    else
      local fields = {}
      for j, marker in ipairs(receipts) do
        local i = first + (j - 1) * 2
        local accept = not marker
        if marker then
          local ok, receipt = pcall(cjson.decode, marker)
          local erased = ok and type(receipt) == 'table' and tonumber(receipt.activation)
          if erased then
            local valid, entry = pcall(cjson.decode, ARGV[i + 1])
            local activation = valid and type(entry) == 'table' and tonumber(entry.activation)
            accept = activation and activation > erased
          end
        end
        if accept then
          fields[#fields + 1] = ARGV[i]
          fields[#fields + 1] = ARGV[i + 1]
        end
      end
      if #fields > 0 then
        redis.call('HSET', KEYS[1], unpack(fields))
        stored = stored + #fields / 2
      end
    end
  end
end
if stored > 0 then redis.call('EXPIRE', KEYS[1], ARGV[2]) end
return stored
`;

// An explicit departure can race a new movement from the same connection.
// Skip deletion when its new activation already owns the stored snapshot.
export const REMOVE_SNAPSHOT_SCRIPT = `
-- CURSOR_REMOVE_SNAPSHOT
local field, activation = ARGV[1], tonumber(ARGV[2])
local value = redis.call('HGET', KEYS[1], field)
if activation and value then
  local ok, entry = pcall(cjson.decode, value)
  local current = ok and type(entry) == 'table' and tonumber(entry.activation)
  if current and current > activation then return -1 end
end
return redis.call('HDEL', KEYS[1], field)
`;

// A receipt contains no user projection or position. Its string timestamp
// keeps it out of older readers, while the existing Lua cleanup understands
// the numeric timestamp and removes it at the ordinary cursor TTL.
export const ERASE_SCRIPT = `
-- CURSOR_ERASE_V1
pcall(redis.replicate_commands)
${REDIS_NOW}
local field, marker, subject = ARGV[1], ARGV[2], ARGV[3]
local activation = ARGV[12]
local value = redis.call('HGET', KEYS[1], field)
local prior = redis.call('HGET', KEYS[1], marker)
local receipt = prior and cjson.decode(prior)
local entry
if value then
  local ok
  ok, entry = pcall(cjson.decode, value)
  if not ok or type(entry) ~= 'table' then return -1 end
end
-- Redis may receive the selected JOIN's first snapshot after the hash scan.
local selected = value and ((ARGV[4] ~= '' and value == ARGV[4]) or
  (ARGV[7] == '1' and activation ~= '' and entry.activation == tonumber(activation)))
local retry = ARGV[5] ~= ''
if retry and prior ~= ARGV[5] then
  -- Another worker changed the old receipt. An incomplete replacement for this
  -- row or subject means an erasure failed mid-flight and must fail closed.
  if receipt and receipt.state ~= 'done' and (selected or receipt.subject == subject) then return -1 end
  if not selected then return 0 end
  retry = false
end
if retry then
  if activation ~= '' and receipt.activation and receipt.activation ~= '' then
    local ra, ea = tonumber(receipt.activation), tonumber(activation)
    if ra and ea and ra > ea then return -1 end
  end
  if receipt.state == 'deleted' and value and not selected and ARGV[4] == '' then
    redis.call('HDEL', KEYS[1], marker)
    return 0
  end
  if activation == '' then activation = receipt.activation or '' end
elseif receipt and receipt.state ~= 'done' then
  return -1
end
if value then
  if type(entry.activation) == 'number' then
    if activation ~= '' and entry.activation > tonumber(activation) then
      if retry then redis.call('HDEL', KEYS[1], marker) end
      return 0
    end
    if activation == '' then activation = string.format('%.0f', entry.activation) end
  end
  if ARGV[4] ~= '' and value ~= ARGV[4] then return -1 end
  local user = entry.user
  if user ~= ARGV[6] and not (type(user) == 'table' and (user.id == ARGV[6] or user.userId == ARGV[6])) then
    if retry then redis.call('HDEL', KEYS[1], marker) end
    return 0
  end
elseif not retry and (ARGV[7] ~= '1' or ARGV[4] ~= '' or (receipt and receipt.subject == subject and (activation == '' or receipt.activation == activation))) then
  return 0
end
local state = {subject=subject, activation=activation, nonce=ARGV[11], state='prepared', ts=string.format('%.0f', now)}
if #KEYS == 2 then redis.call('SET', KEYS[2], '1', 'EX', ARGV[8]) end
redis.call('HSET', KEYS[1], marker, cjson.encode(state))
if redis.call('PTTL', KEYS[1]) < 0 then redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[8]) * 1000) end
redis.call('HDEL', KEYS[1], field)
state.state = 'deleted'
redis.call('HSET', KEYS[1], marker, cjson.encode(state))
local frame = cjson.decode(ARGV[10])
frame.activation = activation
redis.call('PUBLISH', ARGV[9], cjson.encode(frame))
state.state = 'done'
redis.call('HSET', KEYS[1], marker, cjson.encode(state))
return {1, activation}
`;
