// Page metadata lives on the collection's slot. Members sort by failure time
// then numeric ID without converting an ID to a Lua or JavaScript number.
// Redis stores scores as IEEE-754 doubles. Older public writers accepted
// negative and fractional failure times. Flipping the sign bit of positive
// scores and complementing negative scores makes their bytes sort numerically.
const SCORE_KEY = `
local function score_key(at)
	if at == 0 then at = 0 end
	local raw = struct.pack('>d', at)
	local negative = string.byte(raw, 1) >= 128
	local hex = {}
	for i = 1, 8 do
		local byte = string.byte(raw, i)
		if negative then byte = 255 - byte elseif i == 1 then byte = byte + 128 end
		hex[i] = string.format('%02x', byte)
	end
	return table.concat(hex)
end
local function page_member(score, id)
	return score .. '/' .. string.rep('0', 20 - #id) .. id
end
`;

export function validScoreKey(value) {
	return /^[0-9a-f]{16}$/.test(value);
}

export const PAGE_INDEX = `
${SCORE_KEY}
local function index_page(id, at, topic)
	local member = page_member(score_key(at), id)
	local scoped = topic .. ':' .. member
	redis.call('ZADD', KEYS[11], 0, member)
	if topic ~= '' then redis.call('ZADD', KEYS[12], 0, scoped) end
	redis.call('HSET', KEYS[13], id, scoped)
end
`;

// Bind the indexed-through sequence to this collection's cursor generation.
// A bare sequence or matching counts alone cannot distinguish reused ids, so
// ready() rebuilds a queue that 0.6.0-next.66 marked that way. Until then its
// pages are read as that release read them.
const PAGE_TRUST = `
local function page_trusted(exact)
	local total = redis.call('ZCARD', KEYS[3])
	if total ~= redis.call('ZCARD', KEYS[11]) or total ~= redis.call('HLEN', KEYS[13]) then return false end
	if total == 0 then return redis.call('ZCARD', KEYS[12]) == 0 end
	local generation, seq = redis.call('GET', KEYS[14]), redis.call('GET', KEYS[1])
	if not generation or not seq then return false end
	local marker = redis.call('GET', KEYS[16])
	return marker == generation .. ':' .. seq or (not exact and marker == seq)
end
`;

// Only ready() supplies a proposed generation. Competing preparations share
// one rebuild. A clear or expiry retires its generation and fences late writes.
export const PAGE_STATE = `-- DLQ_PAGE_STATE
${PAGE_TRUST}
local generation = redis.call('GET', KEYS[14]) or ''
if page_trusted(ARGV[1]) then return { generation, 1 } end
if ARGV[1] and redis.call('GET', KEYS[16]) ~= 'building:' .. generation then
	generation = ARGV[1]
	redis.call('UNLINK', KEYS[11], KEYS[12], KEYS[13])
	redis.call('SET', KEYS[14], generation)
	redis.call('SET', KEYS[16], 'building:' .. generation)
	local ttl = redis.call('PTTL', KEYS[3])
	if ttl >= 0 then
		redis.call('PEXPIRE', KEYS[14], ttl)
		redis.call('PEXPIRE', KEYS[16], ttl)
	end
end
return { generation, 0 }
`;

// Current captures update the record and both indexes atomically. If a
// scan raced a deletion, the order check in BACKFILL_PAGE skips that id.
export const ADVANCE_PAGES = `-- DLQ_PAGE_ADVANCE
${PAGE_TRUST}
if page_trusted() then return 1 end
if redis.call('GET', KEYS[14]) ~= ARGV[1] then return 0 end
local total = redis.call('ZCARD', KEYS[3])
local seq = redis.call('GET', KEYS[1])
if not seq or redis.call('ZCARD', KEYS[11]) ~= total or redis.call('HLEN', KEYS[13]) ~= total then return 0 end
redis.call('SET', KEYS[16], ARGV[1] .. ':' .. seq)
local ttl = redis.call('PTTL', KEYS[3])
if ttl >= 0 then redis.call('PEXPIRE', KEYS[16], ttl) end
return 1
`;

export const BACKFILL_PAGE = `-- DLQ_PAGE_BACKFILL
${PAGE_INDEX}
local id = ARGV[1]
if redis.call('GET', KEYS[14]) ~= ARGV[3] then return 0 end
local at = redis.call('ZSCORE', KEYS[3], id)
if not at or redis.call('HEXISTS', KEYS[13], id) == 1 then return 0 end
index_page(id, tonumber(at), ARGV[2])
-- Reused ids can also inherit a stale payload size. Keep unknown charges
-- unknown so that these records continue to travel one per page.
if redis.call('HEXISTS', KEYS[10], id) == 1 then
	if ARGV[4] == '' then redis.call('HDEL', KEYS[10], id)
	else redis.call('HSET', KEYS[10], id, ARGV[4]) end
end
local ttl = redis.call('PTTL', KEYS[3])
if ttl >= 0 then for i = 11, 14 do redis.call('PEXPIRE', KEYS[i], ttl) end end
return 1
`;

export const READ_PAGE = `-- DLQ_READ_PAGE
${SCORE_KEY}
${PAGE_TRUST}
local namespace = redis.call('GET', KEYS[14]) or ''
if namespace ~= ARGV[1] then return { -1 } end
if not page_trusted() then return { -2 } end
local topic, time, id, limit, budget, ttl = ARGV[2], ARGV[3], ARGV[4], tonumber(ARGV[5]), tonumber(ARGV[6]), tonumber(ARGV[7])
local filtered = topic ~= '-'
local key = filtered and KEYS[12] or KEYS[11]
local prefix = filtered and topic .. ':' or ''
local min = filtered and '[' .. prefix or '-'
if ttl > 0 then
	local t = redis.call('TIME')
	local cutoff = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000) - ttl
	min = '(' .. prefix .. score_key(cutoff) .. '~'
end
local max = filtered and '(' .. topic .. ';' or '+'
if id ~= '' then max = '(' .. prefix .. page_member(time, id) end
if ARGV[8] == 'count' then return { 1, redis.call('ZLEXCOUNT', key, min, max) } end
local candidates = redis.call('ZREVRANGEBYLEX', key, max, min, 'LIMIT', 0, limit)
local records, last, passed, more = {}, '', 0, #candidates == limit
for _, member in ipairs(candidates) do
	local candidateId = string.match(member, '/0*(%d+)$')
	local charge = tonumber(redis.call('HGET', KEYS[10], candidateId))
	if passed > 0 and (not charge or charge > budget) then more = true; break end
	local value = redis.call('HGET', KEYS[2], candidateId)
	if value then table.insert(records, candidateId); table.insert(records, value) end
	passed = passed + 1
	last = string.sub(member, #prefix + 1)
	if not charge or charge > budget then more = true; break end
	budget = budget - charge
end
return { 1, records, more and last or '' }
`;

// Encoding the JavaScript string as JSON first keeps isolated UTF-16
// surrogates distinct. Hex avoids separators in the topic's lex range.
export function pageTopic(topic) {
	return typeof topic === 'string' ? Buffer.from(JSON.stringify(topic)).toString('hex') : '';
}
