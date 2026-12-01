// Connection keys start with an instance id. The reserved field stays on the
// cursor slot, including when a prefix or topic contains an empty hash tag.
export const ERASE_FIELD = '\0cursor.erase:';

// A receipt contains no user projection or position. Its string timestamp
// keeps it out of older readers, while the existing Lua cleanup understands
// the numeric timestamp and removes it at the ordinary cursor TTL.
export const ERASE_SCRIPT = `
-- CURSOR_ERASE_V1
local field, marker, subject = ARGV[1], ARGV[2], ARGV[3]
local activation = ARGV[13]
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
local state = {subject=subject, activation=activation, nonce=ARGV[12], state='prepared', ts=ARGV[8]}
redis.call('HSET', KEYS[1], marker, cjson.encode(state))
if redis.call('PTTL', KEYS[1]) < 0 then redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[9]) * 1000) end
redis.call('HDEL', KEYS[1], field)
state.state = 'deleted'
redis.call('HSET', KEYS[1], marker, cjson.encode(state))
local frame = cjson.decode(ARGV[11])
frame.activation = activation
redis.call('PUBLISH', ARGV[10], cjson.encode(frame))
state.state = 'done'
redis.call('HSET', KEYS[1], marker, cjson.encode(state))
return {1, activation}
`;
