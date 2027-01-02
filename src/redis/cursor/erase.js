import { READ_REDIS_NOW, REDIS_NOW, STAMP_JSON } from '../../shared/scripts.js';
import { JSON_PARTS } from '../../shared/json-parts.js';
import { usesReplicaReads } from '../../shared/cluster.js';
import { evalCached } from '../../shared/eval-cached.js';
import { inOneWrite } from '../../shared/redis-writes.js';

// Connection keys start with an instance id. The reserved field stays on the
// cursor slot, including when a prefix or topic contains an empty hash tag.
export const ERASE_FIELD = '\0cursor.erase:';
export const ACTIVE_FIELD = '\0cursor.active';

// Warm writes send the five values without repeating the field names for
// every mover. Admission and receipt-checked writes use keyed objects so
// the primary can append its timestamp without re-encoding user data.
export function encodeSnapshot(user, data, activation, renew, ts) {
	return ts === undefined
		? JSON.stringify({ user, data, activation, renew })
		: JSON.stringify([user, data, activation, ts, !!renew]);
}

export function parseSnapshot(value) {
	const row = JSON.parse(value);
	if (!Array.isArray(row) || row.length !== 5) return row;
	const [user, data, activation, ts, renew] = row;
	return { user, data, activation, ts, renew };
}

// Each generation is used once. Even after an idle room expires, an old
// command can only recreate a key that no reader will ever follow.
export function generationKey(hash, token) {
	if (!/^[\w-]{22}$/.test(token)) throw new Error('Invalid cursor generation');
	return hash + ':' + token;
}

// Erasure scans the primaries. Keep the anchor, generation and recheck on
// their primary too: ioredis routes EVAL there even when scaling reads.
export function erasureReader(redis) {
	if (!usesReplicaReads(redis)) return redis;
	return {
		async hgetall(key) {
			const fields = await evalCached(redis, "return redis.call('HGETALL', KEYS[1])", 1, key);
			const rows = Object.create(null);
			for (let i = 0; i < fields.length; i += 2) rows[fields[i]] = fields[i + 1];
			return rows;
		}
	};
}

const ROOM_STATE = `${REDIS_NOW}
local token = redis.call('HGET', KEYS[1], '\\0cursor.active')
return {now, token or '', token and 1 or redis.call('EXISTS', KEYS[1])}`;

// Undefined once the erasure of a member has retired this generation.
async function readGeneration(redis, hash, token) {
	try { return await redis.hgetall(generationKey(hash, token)); }
	catch (error) { if (!error.message.startsWith('WRONGTYPE')) throw error; }
}

const changed = () => new Error('Cursor generation changed during read');

// An erasure can retire the generation between either read. Retry against
// the canonical hash in that case, including after a WRONGTYPE tombstone.
// Redis runs both commands in the order they are sent, the check last. Two
// replicas would not, so there the check waits for the rows.
export async function readSnapshot(redis, hash, all) {
	const replicas = usesReplicaReads(redis);
	for (let attempt = 0; attempt < 3; attempt++) {
		const token = all[ACTIVE_FIELD];
		if (!token) return all;
		const read = readGeneration(redis, hash, token);
		if (replicas) await read;
		const [rows, room] = await Promise.all([read, redis.hgetall(hash)]);
		all = room;
		if (rows && all[ACTIVE_FIELD] === token) return rows;
	}
	throw changed();
}

/**
 * The rows of a room and the time of its primary, which judges their age.
 * With the generation that was active last time the answer takes one round
 * trip: its rows, and behind them whether it still is the active one.
 *
 * @param {any} redis
 * @param {string} hash
 * @param {string} [known] - the generation to try first
 * @returns {Promise<{ all: Record<string, string>, now: number, token?: string }>}
 */
export async function readRoom(redis, hash, known) {
	if (usesReplicaReads(redis)) {
		const [all, now] = await Promise.all([redis.hgetall(hash).then(rows => readSnapshot(redis, hash, rows)), evalCached(redis, READ_REDIS_NOW, 1, hash)]);
		return { all, now };
	}
	for (let attempt = 0; attempt < 4; attempt++) {
		if (!known) {
			const [all, now] = await inOneWrite(redis, () => Promise.all([redis.hgetall(hash), evalCached(redis, READ_REDIS_NOW, 1, hash)]));
			known = all[ACTIVE_FIELD];
			if (!known) return { all, now };
		}
		const [all, [now, token, exists]] = await inOneWrite(redis, () => Promise.all([readGeneration(redis, hash, known), evalCached(redis, ROOM_STATE, 1, hash)]));
		if (all && token === known) return { all, now, token };
		if (!exists) return { all: {}, now };
		known = token;
	}
	throw changed();
}

// A suffix keeps a non-empty first hash tag in the same slot. Without one,
// Redis hashes the whole key and the suffix could move it, so the caller keeps
// the one-key receipt fence instead.
export function erasureStateKey(key) {
	const open = key.indexOf('{');
	if (open === -1) return null;
	const close = key.indexOf('}', open + 1);
	return close > open + 1 ? key + ':erase' : null;
}

// A first command has no generation or primary clock yet. Reserve a
// generation, but store no position until the worker has checked that its
// command did not outlive the erasure window or lose the local activation.
export const PREPARE_SNAPSHOT = `
pcall(redis.replicate_commands)
${REDIS_NOW}
local token, nonce = '', ''
if #KEYS == 3 then
  local field = '\\0cursor.active'
  token = redis.call('HGET', KEYS[1], field)
  if not token and redis.call('EXISTS', KEYS[1]) == 0 and redis.call('GET', KEYS[2]) ~= '1' then
    token = string.sub(KEYS[3], -22)
    redis.call('HSET', KEYS[1], field, token)
    redis.call('EXPIRE', KEYS[1], ARGV[1] * 2)
    redis.call('SET', KEYS[2], '0', 'EX', ARGV[1] * 2)
  end
end
if not token or token == '' then
  -- The empty receipt field belongs to the room, never to a connection.
  -- A clear followed by a new admission must not revive an old ticket.
  local field = '\\0cursor.erase:'
  local previous = redis.call('HGET', KEYS[1], field)
  nonce = previous and cjson.decode(previous).nonce or ARGV[2] or string.sub(KEYS[3], -22)
  redis.call('HSET', KEYS[1], field, cjson.encode({nonce=nonce, ts=string.format('%.0f', now)}))
  if redis.call('PTTL', KEYS[1]) < 0 then redis.call('EXPIRE', KEYS[1], ARGV[1]) end
end
return {0, token or '', now, nonce}
`;

// Only the outer activation belongs to the receipt. The user and position
// can contain their own activation fields and arbitrary JSON strings.
const SNAPSHOT_FIELDS = `
${JSON_PARTS}
local function snapshot(raw)
  local parts, object = jsonParts(raw)
  if not parts then return nil end
  if not object then
    if #parts ~= 5 then return nil end
    return {user=parts[1], activation=tonumber(parts[3])}
  end
  return {user=parts['"user"'], activation=tonumber(parts['"activation"'])}
end
`;

// Match the activation written by the erasure in the same Redis operation
// that stores the snapshot. A peer can erase after this worker submits a
// write but before Redis executes it or before the relay reaches this worker.
export const SNAPSHOT_SCRIPT = `
-- CURSOR_SNAPSHOT_V1
pcall(redis.replicate_commands)
${REDIS_NOW}
local issued = string.match(ARGV[1], '(%d+)$')
if issued then
  -- A retained room has no generation fence. Its eraser could use the
  -- shortest allowed lifetime (one second), even if this writer uses more.
  if now < tonumber(issued) or (#KEYS == 1 and now - tonumber(issued) >= 1000) then return 0 end
  ARGV[1] = string.sub(ARGV[1], 1, -1 - #issued)
  if #KEYS == 1 then
    local nonce = string.match(ARGV[1], '([%w_-]+)%.$')
    if not nonce then return 0 end
    ARGV[1] = string.sub(ARGV[1], 1, -2 - #nonce)
    local room = redis.call('HGET', KEYS[1], ARGV[1])
    if not room or cjson.decode(room).nonce ~= nonce then return 0 end
  end
end
${STAMP_JSON}
for i = 4, #ARGV, 2 do ARGV[i] = stamp(ARGV[i]) end
if #KEYS == 3 then
  local field = '\\0cursor.active'
  local token = redis.call('HGET', KEYS[1], field)
  local proposed = string.sub(KEYS[3], -22)
  if token ~= proposed then
    -- A surviving mover may have a renewal in flight during an erasure.
    -- Use the canonical receipt check only within the original retirement
    -- window, while that receipt is guaranteed to remain in the hash.
    if token or redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
    local marker = redis.pcall('GET', KEYS[3])
    local deadline = type(marker) == 'string' and tonumber(string.match(marker, '^retired:(%d+)$'))
    if not deadline or now >= deadline then return 0 end
  end
  if token then
    redis.call('EXPIRE', KEYS[1], ARGV[2] * 2)
    redis.call('SET', KEYS[2], '0', 'EX', ARGV[2] * 2)
    for first = 3, #ARGV, 256 do
      redis.call('HSET', KEYS[3], unpack(ARGV, first, math.min(first + 255, #ARGV)))
    end
    redis.call('EXPIRE', KEYS[3], ARGV[2])
    return {(#ARGV - 2) / 2, token, now}
  end
end
-- A retained hash may contain erasure receipts even with a quiet companion.
-- Never treat a pre-existing hash as an empty generation.
local stored = 0
for first = 3, #ARGV, 256 do
  local last = math.min(first + 255, #ARGV)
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
    ${SNAPSHOT_FIELDS}
    local fields = {}
    for j, marker in ipairs(receipts) do
      local i = first + (j - 1) * 2
      local accept = not marker
      if marker then
        local ok, receipt = pcall(cjson.decode, marker)
        local erased = ok and type(receipt) == 'table' and tonumber(receipt.activation)
        if erased then
          local entry = snapshot(ARGV[i + 1])
          local activation = entry and entry.activation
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
if stored > 0 and redis.call('PTTL', KEYS[1]) < ARGV[2] * 1000 then redis.call('EXPIRE', KEYS[1], ARGV[2]) end
return stored
`;

// EXPIRE in a rejected HSET pipeline still runs. Restore the longer
// retirement window only after confirming we hit a retired generation.
export const REFRESH_RETIREMENT = `
local marker = redis.call('GET', KEYS[1])
if not marker or not string.match(marker, '^retired:%d+$') then return 0 end
return redis.call('EXPIRE', KEYS[1], ARGV[1])
`;

// An explicit departure can race a new movement from the same connection.
// Skip deletion when its new activation already owns the stored snapshot.
export const REMOVE_SNAPSHOT_SCRIPT = `
-- CURSOR_REMOVE_SNAPSHOT
${SNAPSHOT_FIELDS}
local field, activation = ARGV[1], tonumber(ARGV[2])
local hash = KEYS[1]
local token = redis.call('HGET', hash, '\\0cursor.active')
if token then
  if not KEYS[2] or string.sub(KEYS[2], -22) ~= token then return token end
  hash = KEYS[2]
end
local value = redis.call('HGET', hash, field)
if activation and value then
  local entry = snapshot(value)
  if entry and entry.activation and entry.activation > activation then return -1 end
end
return redis.call('HDEL', hash, field)
`;

// A receipt contains no user projection or position. Its string timestamp
// keeps it out of older readers, while the existing Lua cleanup understands
// the numeric timestamp and removes it at the ordinary cursor TTL.
export const ERASE_SCRIPT = `
-- CURSOR_ERASE_V1
${SNAPSHOT_FIELDS}
pcall(redis.replicate_commands)
${REDIS_NOW}
local field, marker, subject = ARGV[1], ARGV[2], ARGV[3]
local activation = ARGV[12]
local lifetime = tonumber(ARGV[8]) * 1000
local deadline = string.format('%.0f', now + lifetime)
-- Move every other cursor intact. A command in flight cannot HSET into
-- the retired string, and the active pointer can never select it again.
local token = redis.call('HGET', KEYS[1], '\\0cursor.active')
if token then
  if not KEYS[3] or string.sub(KEYS[3], -22) ~= token then return {-2, token} end
  redis.call('SET', KEYS[2], '1', 'EX', ARGV[8])
  if redis.call('EXISTS', KEYS[3]) == 1 then
    redis.call('RENAME', KEYS[3], KEYS[1])
  else
    redis.call('DEL', KEYS[1])
  end
  -- A subsequent erasure of a different mover may use a one-second TTL.
  -- Beyond that minimum we cannot rely on its receipt still existing.
  local fallback = string.format('%.0f', now + 1000)
  redis.call('SET', KEYS[3], 'retired:' .. fallback, 'EX', ARGV[8] * 2)
end
local value = redis.call('HGET', KEYS[1], field)
local prior = redis.call('HGET', KEYS[1], marker)
local receipt = prior and cjson.decode(prior)
local entry = value and snapshot(value)
if value and not entry then return -1 end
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
  -- The scan already checked an exact match with JSON.parse. A local
  -- selection or a retry can also encounter a previously unseen row.
  -- Compare JSON strings so even a split surrogate in the id survives. A
  -- number counts as its text, which JSON writes the same way.
  local user = entry.user
  local function matches(id)
    if id and string.find(id, '^[-%d]') then id = '"' .. id .. '"' end
    return id and string.byte(id) == 34 and jsonString(id) == jsonString(ARGV[6])
  end
  local matched = value == ARGV[4] or matches(user)
  if not matched and user and string.byte(user) == 123 then
    local ids = jsonParts(user)
    matched = ids and (matches(ids['"id"']) or matches(ids['"userId"']))
  end
  if not matched then
    if retry then redis.call('HDEL', KEYS[1], marker) end
    return 0
  end
elseif not retry and (ARGV[7] ~= '1' or ARGV[4] ~= '' or (receipt and receipt.subject == subject and (activation == '' or receipt.activation == activation))) then
  return 0
end
local state = {subject=subject, activation=activation, nonce=ARGV[11], state='prepared', ts=string.format('%.0f', now), deadline=deadline}
if #KEYS >= 2 then redis.call('SET', KEYS[2], '1', 'EX', ARGV[8]) end
redis.call('HSET', KEYS[1], marker, cjson.encode(state))
-- RENAME carries over the old room's remaining TTL, which can be close
-- to zero. A receipt must last a full cursor lifetime from this erasure.
if redis.call('PTTL', KEYS[1]) < lifetime then redis.call('PEXPIRE', KEYS[1], lifetime) end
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
