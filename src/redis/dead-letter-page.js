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

// Every retained record with an ID up to the marker (KEYS[16]) is indexed.
// A capture moves the marker to its own ID only from the ID before it, or
// into an empty collection, so an ID taken by a writer of an earlier release,
// which does not index, stays above the marker until ready() or page()
// indexes it. Equal counts then also rule out page entries whose record that
// writer removed.
const PAGE_TRUST = `
local function page_trusted()
	local total = redis.call('ZCARD', KEYS[3])
	if total ~= redis.call('ZCARD', KEYS[11]) then return false end
	if total > 0 and not redis.call('GET', KEYS[14]) then return false end
	return redis.call('GET', KEYS[16]) == redis.call('GET', KEYS[1])
end
`;

export const PAGE_STATE = `-- DLQ_PAGE_STATE
${PAGE_TRUST}
return { redis.call('GET', KEYS[14]) or '', page_trusted() and 1 or 0, redis.call('GET', KEYS[16]) or '',
	redis.call('GET', KEYS[1]) or '', redis.call('ZCARD', KEYS[3]) }
`;

// Move the marker to the sequence once every ID up to it is indexed. ARGV:
// the sequence the caller indexed through ('' for none). Returns { 1 }, or
// { 0, current sequence } when IDs were taken since.
export const ADVANCE_PAGES = `-- DLQ_PAGE_ADVANCE
local seq = redis.call('GET', KEYS[1]) or ''
if seq ~= ARGV[1] then return { 0, seq } end
if seq == '' then redis.call('DEL', KEYS[16]) else redis.call('SET', KEYS[16], seq) end
local ttl = redis.call('PTTL', KEYS[3])
if ttl >= 0 then redis.call('PEXPIRE', KEYS[16], ttl) end
return { 1 }
`;

// One old record's metadata is added only if a current writer has not already
// indexed it. A clear, deletion or a reuse of its ID cannot replace new metadata.
export const BACKFILL_PAGE = `-- DLQ_PAGE_BACKFILL
${PAGE_INDEX}
local id = ARGV[1]
local at = redis.call('ZSCORE', KEYS[3], id)
if not at or redis.call('HEXISTS', KEYS[13], id) == 1 then return 0 end
if not redis.call('GET', KEYS[14]) then redis.call('SET', KEYS[14], ARGV[3]) end
index_page(id, tonumber(at), ARGV[2])
local ttl = redis.call('PTTL', KEYS[3])
if ttl >= 0 then for i = 11, 14 do redis.call('PEXPIRE', KEYS[i], ttl) end end
return 1
`;

// A writer of an earlier release removes a record from the keys it knows and
// leaves the record's page entries behind. Remove the page members whose ID
// has no order score, with their topic member and mapping, so the index can
// match the order set again. ARGV: the last member the previous call examined
// ('' at first) and how many members to examine. Returns the last member
// examined, or '' when none follows.
export const PRUNE_PAGES = `-- DLQ_PAGE_PRUNE
local limit = tonumber(ARGV[2])
local members = redis.call('ZRANGEBYLEX', KEYS[11], ARGV[1] == '' and '-' or '(' .. ARGV[1], '+', 'LIMIT', 0, limit)
for _, member in ipairs(members) do
	local id = string.match(member, '/0*(%d+)$')
	if not (id and redis.call('ZSCORE', KEYS[3], id)) then
		redis.call('ZREM', KEYS[11], member)
		local scoped = id and redis.call('HGET', KEYS[13], id)
		if scoped then
			redis.call('ZREM', KEYS[12], scoped)
			redis.call('HDEL', KEYS[13], id)
		end
	end
end
if #members < limit then return '' end
return members[#members]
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
