/** Fixed same-slot collection indexes; opaque job references are hash fields. */
export const FORGET_JOBS_SCRIPT = `
-- FORGET_JOBS
pcall(redis.replicate_commands)
local op, req = ARGV[1], cjson.decode(ARGV[2])
local maximum, retention = tonumber(ARGV[3]), 2592000000
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local none = cjson.null
local evicted = {}
local statusIndex = { pending = 10, failed = 11, exhausted = 12, completed = 13, abandoned = 14 }
local function present(value) return value ~= nil and value ~= none end
local function finished(j) return j.status == 'completed' or j.status == 'abandoned' end
local function sequence()
	redis.call('INCR', KEYS[9])
	local value = redis.call('GET', KEYS[9])
	return string.rep('0', 20 - #value) .. value
end
local function unindex(j)
	if j.indexedStatus then redis.call('ZREM', KEYS[statusIndex[j.indexedStatus]], j.createdMember) end
	redis.call('ZREM', KEYS[3], j.dueMember)
	redis.call('ZREM', KEYS[4], j.dueMember)
	redis.call('ZREM', KEYS[5], j.id)
	redis.call('ZREM', KEYS[6], j.id)
	if present(j.settledMember) then
		redis.call('ZREM', KEYS[7], j.settledMember)
		redis.call('ZREM', KEYS[8], j.settledMember)
	end
end
local function drop(j)
	unindex(j)
	redis.call('HDEL', KEYS[1], j.id)
	redis.call('ZREM', KEYS[2], j.createdMember)
end
local function load(id, physical)
	local encoded = redis.call('HGET', KEYS[1], id)
	if not encoded then return nil end
	local j = cjson.decode(encoded)
	if present(j.terminalUntil) and j.terminalUntil <= now then
		if physical ~= false then drop(j) end
		return nil
	end
	return j
end
local function save(j, settle)
	unindex(j)
	j.indexedStatus = j.status
	redis.call('ZADD', KEYS[statusIndex[j.status]], j.createdAt, j.createdMember)
	if settle then j.settledMember = sequence() .. ':' .. j.id end
	if finished(j) then
		redis.call('ZADD', KEYS[6], j.terminalUntil, j.id)
		redis.call('ZADD', KEYS[7], 0, j.settledMember)
	elseif j.status == 'exhausted' then
		redis.call('ZADD', KEYS[4], j.updatedAt, j.dueMember)
		redis.call('ZADD', KEYS[8], 0, j.settledMember)
	elseif not j.cancelRequested then
		local due = j.status == 'failed' and j.retryAt or j.leaseUntil
		redis.call('ZADD', KEYS[3], due, j.dueMember)
	end
	if j.cancelRequested then redis.call('ZADD', KEYS[5], j.leaseUntil, j.id) end
	redis.call('HSET', KEYS[1], j.id, cjson.encode(j))
end
local function abandon(j)
	if j.cancelRequested then j.cancelledRunId = j.leaseRunId else j.cancelledRunId = none end
	j.status, j.updatedAt, j.retryAt = 'abandoned', now, none
	j.cancelRequested, j.leaseRunId, j.leaseUntil = false, none, 0
	j.userId, j.userIdHash, j.cascade, j.shared = none, none, none, {}
	j.terminalUntil = now + retention
	save(j, true)
end
local function public(j)
	return { id = j.id, userIdHash = j.userIdHash, tenantId = j.tenantId,
		status = j.status, attempts = j.attempts, createdAt = j.createdAt,
		updatedAt = j.updatedAt, completedAt = j.completedAt,
		retryAt = j.status == 'failed' and j.retryAt or none,
		rowsAffected = j.rowsAffected, error = j.error }
end
local function result(value)
	if value == nil then value = none end
	return cjson.encode({ value = value, evicted = evicted })
end
local function leased(j) return present(j.leaseRunId) and j.leaseUntil > now end
local function held(j) return j and not finished(j) and j.leaseRunId == req.runId end
local function cancelled(j) return j and j.status == 'abandoned' and present(j.cancelledRunId) and j.cancelledRunId == req.runId end

-- Logical retention applies to every read. Physical pruning is bounded and
-- continues on operations and the store's maintenance timer.
for _, id in ipairs(redis.call('ZRANGEBYSCORE', KEYS[6], '-inf', now, 'LIMIT', 0, 100)) do
	local encoded = redis.call('HGET', KEYS[1], id)
	if encoded then drop(cjson.decode(encoded)) else redis.call('ZREM', KEYS[6], id) end
end
if op == 'maintain' then return result() end
if op == 'clear' then
	for i = 1, #KEYS do if i ~= 9 then redis.call('DEL', KEYS[i]) end end
	return result()
end

-- Cancellation retirement is independent of the requested job, status or
-- result limit. An expired lease still belongs to its cancelled run.
if op == 'claim' or op == 'due' then
	local cutoff = tonumber(ARGV[4]) or now
	local batch = redis.call('ZRANGEBYSCORE', KEYS[5], '-inf', cutoff, 'LIMIT', 0, 100)
	for _, id in ipairs(batch) do
		local j = load(id)
		if not j or not j.cancelRequested or finished(j) then redis.call('ZREM', KEYS[5], id)
		elseif j.leaseUntil > cutoff then redis.call('ZADD', KEYS[5], j.leaseUntil, id)
		else abandon(j) end
	end
	-- Resume on another round trip before executing the foreground operation.
	if #batch == 100 then return cjson.encode({retireThrough=cutoff, evicted=evicted}) end
end

if op == 'begin' then
	if load(req.id) then return redis.error_reply('forget job store: the job already exists') end
	local needed = redis.call('HLEN', KEYS[1]) - maximum + 1
	if needed > 0 and redis.call('ZCARD', KEYS[7]) + redis.call('ZCARD', KEYS[8]) < needed then
		return redis.error_reply('forget job store: full of open jobs (max ' .. maximum .. ')')
	end
	local order = sequence() .. ':' .. req.id
	local j = { id = req.id, userIdHash = req.userIdHash, tenantId = req.tenantId,
		userId = req.userId, cascade = req.cascade, shared = req.shared,
		status = 'pending', attempts = 1, createdAt = now, updatedAt = now,
		completedAt = none, retryAt = none, rowsAffected = 0, error = none,
		cancelRequested = false, cancelledRunId = none,
		leaseRunId = req.runId, leaseUntil = now + req.leaseMs,
		createdMember = order, dueMember = string.format('%016.0f', now) .. ':' .. order,
		settledMember = none, terminalUntil = none }
	while redis.call('HLEN', KEYS[1]) >= maximum do
		local index, member = KEYS[7], redis.call('ZRANGE', KEYS[7], 0, 0)[1]
		if not member then index, member = KEYS[8], redis.call('ZRANGE', KEYS[8], 0, 0)[1] end
		if not member then return redis.error_reply('forget job store: full of open jobs (max ' .. maximum .. ')') end
		local id = string.sub(member, 22)
		local j = load(id)
		if j then
			if j.status == 'exhausted' then table.insert(evicted, j.id) end
			drop(j)
		else redis.call('ZREM', index, member) end
	end
	redis.call('ZADD', KEYS[2], now, order)
	save(j, false)
	return result()
end

if op == 'list' then
	local rows = {}
	local index = present(req.status) and KEYS[statusIndex[req.status]] or KEYS[2]
	local offset = 0
	while #rows < req.limit do
		local count = math.min(req.limit - #rows, 100)
		local batch = redis.call('ZRANGE', index, offset, offset + count - 1)
		for _, member in ipairs(batch) do
			local j = load(string.sub(member, 22), false)
			if j then table.insert(rows, public(j)) end
		end
		if #batch < count then break end
		offset = offset + #batch
	end
	return result(rows)
end
if op == 'due' then
	local rows = {}
	if req.limit <= 0 then return result(rows) end
	local members
	if req.exhausted then members = redis.call('ZRANGE', KEYS[4], 0, req.limit - 1)
	else members = redis.call('ZRANGEBYSCORE', KEYS[3], '-inf', now, 'LIMIT', 0, req.limit) end
	for _, member in ipairs(members) do
		local j = load(string.sub(member, 39))
		if j and not j.cancelRequested and not leased(j) then table.insert(rows, public(j)) end
	end
	return result(rows)
end

local j = load(req.id)
if op == 'get' then return result(j and public(j)) end
if op == 'renew' then
	if cancelled(j) then return result('cancelled') end
	if not held(j) then return result(false) end
	if j.cancelRequested then return result('cancelled') end
	j.leaseUntil = now + req.leaseMs
	save(j, false)
	return result(true)
end
if op == 'claim' then
	if not j or finished(j) or (j.status == 'exhausted' and not req.exhausted) or leased(j) then return result() end
	if j.cancelRequested then abandon(j); return result() end
	unindex(j)
	j.status, j.attempts, j.updatedAt = 'pending', j.attempts + 1, now
	j.leaseRunId, j.leaseUntil, j.settledMember = req.runId, now + req.leaseMs, none
	save(j, false)
	return result({ userId = j.userId, userIdHash = j.userIdHash, tenantId = j.tenantId,
		cascade = j.cascade, attempts = j.attempts, shared = j.shared })
end
if op == 'complete' or op == 'fail' then
	if cancelled(j) then return result('cancelled') end
	if not held(j) then return result(false) end
	if op == 'fail' and j.cancelRequested then abandon(j); return result('cancelled') end
	j.updatedAt, j.leaseRunId, j.leaseUntil = now, none, 0
	j.rowsAffected = j.rowsAffected + req.rowsAffected
	if op == 'complete' then
		j.status, j.completedAt, j.retryAt, j.error = 'completed', now, none, none
		j.userId, j.userIdHash, j.cascade, j.shared = none, none, none, {}
		j.cancelRequested, j.cancelledRunId, j.terminalUntil = false, none, now + retention
		save(j, true)
	else
		local remaining, done = {}, {}
		for _, name in ipairs(req.sharedDone) do done[name] = true end
		for _, name in ipairs(j.shared) do if not done[name] then table.insert(remaining, name) end end
		j.shared, j.error = remaining, { code = req.code, failedSurfaces = req.failedSurfaces }
		if req.exhausted then j.status, j.retryAt = 'exhausted', none
		else j.status, j.retryAt, j.settledMember = 'failed', now + req.retryAfterMs, none end
		save(j, req.exhausted)
	end
	return result(true)
end
if op == 'abandon' then
	if not j or finished(j) then return result(false) end
	if present(j.leaseRunId) and j.leaseRunId ~= req.runId then
		j.cancelRequested, j.updatedAt = true, now
		j.userId, j.userIdHash, j.cascade = none, none, none
		save(j, false)
		return result('cancelled')
	end
	abandon(j)
	return result(true)
end
return redis.error_reply('forget job store: unknown operation')
`;
