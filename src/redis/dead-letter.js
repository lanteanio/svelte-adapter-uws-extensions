/**
 * Redis-backed dead-letter store for svelte-realtime's outbound-webhook DLQ.
 *
 * Implements the same interface as svelte-realtime's in-memory
 * `createDeadLetterStore` (`add` / `get` / `remove` / `count` / `list` /
 * `summary` / `clear`), but persists records in Redis so undeliverable webhook
 * events survive restarts and are shared across every instance in a cluster.
 * Wire it with `configureWebhooks({ deadLetter: createDeadLetter(redisClient) })`.
 * svelte-realtime awaits the asynchronous store methods.
 *
 * Storage layout (one bounded logical collection, NOT sharded by topic):
 *   - `{prefix}dlq:seq:{dlq}`          - INCR counter for record ids
 *   - `{prefix}dlq:recs:{dlq}`         - HASH id -> JSON record (without the id field)
 *   - `{prefix}dlq:order:{dlq}`        - sorted set, score = failedAt, member = id
 *   - `{prefix}dlq:tenant:{dlq}`       - HASH id -> tenant scope of the record
 *   - `{prefix}dlq:tenant-order:{dlq}` - sorted set, score 0, member =
 *     `<scope>/<id zero-padded to 20 digits>`, so a lex range yields one
 *     scope's records oldest first
 *   - `{prefix}dlq:tenant-size:{dlq}`  - sorted set, member = scope, score = its record count
 *   - `{prefix}dlq:tenant-rank:{dlq}`  - sorted set, score 0, one member per scope:
 *     `<999999999999999 - count, 15 digits>/<oldest id, 20 digits>/<scope>`, so
 *     the lowest member is the largest scope, ties to the oldest record
 *
 *   - `{prefix}dlq:capture:{dlq}`       - HASH capture identity -> retained record id
 *   - `{prefix}dlq:capture-owner:{dlq}` - HASH record id -> capture identity
 *   - `{prefix}dlq:bytes:{dlq}`         - HASH record id -> stored data JSON byte length
 *   - `{prefix}dlq:page:{dlq}`          - sorted set of fixed-width failure time / ID
 *   - `{prefix}dlq:topic-page:{dlq}`    - sorted set of exact encoded topic + page member
 *   - `{prefix}dlq:page-member:{dlq}`   - HASH id -> topic page member for atomic removal
 *   - `{prefix}dlq:page-generation:{dlq}` - logical cursor identity until sequence reset
 *   - `{prefix}dlq:repair:{dlq}`        - short-lived token fencing legacy index repair
 *   - `{prefix}dlq:page-seq:{dlq}`      - cursor generation and indexed sequence
 *
 * The literal `{dlq}` braces are a Redis Cluster hash tag, so every key shares
 * one slot and each mutation is one Lua script over all of them: a record can
 * never exist in one structure and not another (ZCARD of the order set stays
 * the authoritative count). A webhook DLQ is low-volume and capped, so
 * co-locating the whole collection on one slot is intentional, not a
 * bottleneck.
 *
 * Fair-share eviction: above `max`, the capture script evicts the oldest record
 * of the tenant scope holding the most records, one at a time; between equally
 * large scopes, the one holding the oldest record pays, so a capture is never
 * evicted while an older record of an equally large scope exists. A scope
 * holding at most `max / scopes present` records is never the largest while
 * the store is over `max`, so another tenant's overflow cannot evict it. The
 * scope is the one the erasure tombstones use (`@t/<tenant>/` topics, `~` for
 * untenanted); a malformed tenant topic counts in the scope `''`. A record
 * stored without accounting (by an earlier release) is assigned the scope of
 * its stored topic when the next capture rebuilds the accounting.
 *
 * Retention clocks off the SERVER (`TIME`), never the caller-supplied
 * `failedAt`: a skewed or hostile producer stamp can then neither mass-evict
 * healthy records nor pin its own forever. With `ttlMs` set, each add also
 * re-arms a PEXPIRE on every key as a quiet-queue backstop, so an idle
 * DLQ self-cleans within `ttlMs` instead of retaining payloads indefinitely.
 * A write with `ttlMs: 0` removes the backstop an earlier setting left behind.
 *
 * Reads apply the same server-clock cutoff, so with `ttlMs` set an expired
 * record is never returned, counted or summarized, even before the next add
 * evicts it.
 *
 * Right-to-erasure completeness: `purgeUser` writes a forget tombstone for the
 * purged (tenant, user) pair (`{prefix}dlq:tombstone:v2:{dlq}:<JSON
 * [tenant or null, user]>` = server time at purge, `forgetTombstoneMs` PX,
 * default 10 min) and a fresh co-expiring token at its `:generation` key BEFORE it
 * deletes the user's records, and `add` drops a record of that user in that
 * scope whose delivery was in flight when that purge ran - otherwise a
 * long-running delivery that fails AFTER a `live.forget` would resurrect the
 * erased payload. The purge time and
 * the delivery start are both reconciled onto the shared Redis server clock, so
 * the check is correct across a cluster (a per-process monotonic start on its
 * own is not comparable between instances).
 *
 * @module svelte-adapter-uws-extensions/redis/dead-letter
 */

import { execMultiSlot, firstCommandError, needsClusterTag } from '../shared/cluster.js';
import { keepClientCommandDataOutOfErrors, withoutCommandData } from '../shared/command-errors.js';
import { operationError } from '../shared/errors.js';
import { createHash } from 'node:crypto';
import { PAGE_INDEX, PAGE_STATE, ADVANCE_PAGES, BACKFILL_PAGE, READ_PAGE, pageTopic, validScoreKey } from './dead-letter-page.js';
import { pageRequest, decodeBoundary, encodeBoundary } from '../shared/dead-letter-page.js';
import { withBreaker } from '../shared/breaker.js';
import { evalCached, evalCachedName } from '../shared/eval-cached.js';
import { monotonicNow, randomUuid } from '../shared/runtime.js';
import { createBackgroundMetrics } from '../shared/background-metrics.js';
import { sampleRedisBackgroundQueue } from '../shared/background-queue.js';
import { TENANT_TOPIC_NS, topicInTenant, topicTenantScope } from '../shared/tenant-topic.js';
import { isTenantId, userIdExtractor } from '../shared/forget-identity.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { emitRegisteredFailure, firstReportInProcess } from '../shared/diagnostic.js';
import { defineOptions, describeValue, option } from '../shared/options.js';
import { participantKey, sharedCapture } from '../shared/dead-letter-identity.js';
import { boundedDeadLetterWrite } from '../shared/dead-letter-writes.js';
import { carriedTraceContext, normalizeTraceContext } from '../shared/trace-context.js';
import { synchronous } from '../shared/callbacks.js';

// A forget tombstone lives long enough to catch a webhook delivery that was
// already in flight when `live.forget` ran and only fails (and would be
// captured) AFTER the purge swept the store. Sized well above a normal retry
// budget; a single delivery whose total duration exceeds this is a narrow,
// documented residual. Mirrors the in-memory store's 10-minute window.
const FORGET_TOMBSTONE_MS = 10 * 60 * 1000;

// Members examined per round trip while ready() builds the page index.
const PREPARE_BATCH = 100;

// Maximum record ids dropped per DROP_SCRIPT call during purgeUser.
const PURGE_DROP_BATCH = 512;

// `unreadable` is a generated queue id, or '' for a record without one.
function incompleteDeadLetterErasure(removed, cause, unreadable) {
	let message = 'redis dead-letter: purgeUser could not confirm complete erasure';
	if (unreadable !== undefined) message += unreadable ? `: record ${unreadable} is unreadable` : ': a record is unreadable';
	const error = operationError('ERASURE_INCOMPLETE', message);
	const props = { erasureIncomplete: true, removed };
	if (cause !== undefined) props.cause = withoutCommandData(cause);
	return Object.assign(error, props);
}

// KEYS: seq, recs, order, tenant, tenant-order, tenant-size, tenant-rank,
// capture (identity -> id), capture-owner (id -> identity), bytes (id -> the
// UTF-8 byte length of the record's data JSON).
// `drop` removes one record from every structure and returns 1 when the
// record existed; `rerank` keeps a scope's rank member in step with a change
// to its records. `scope_of` reads a stored record's topic with the tenant
// rule of topicTenantScope, for records stored without accounting.
const PRELUDE = `
local function entry(scope, id)
	return scope .. '/' .. string.rep('0', 20 - #id) .. id
end
local function rank_of(scope)
	local count = redis.call('ZSCORE', KEYS[6], scope)
	local first = redis.call('ZRANGEBYLEX', KEYS[5], '[' .. scope .. '/', '(' .. scope .. '0', 'LIMIT', 0, 1)[1]
	if not count or not first then return nil end
	return string.format('%015.0f', 999999999999999 - tonumber(count)) .. '/' .. string.sub(first, #scope + 2) .. '/' .. scope
end
local function rerank(scope, change)
	local before = rank_of(scope)
	local result = change()
	local after = rank_of(scope)
	if before ~= after then
		if before then redis.call('ZREM', KEYS[7], before) end
		if after then redis.call('ZADD', KEYS[7], 0, after) end
	end
	return result
end
local function drop(id)
	local member = redis.call('HGET', KEYS[13], id)
	if member then
		-- 16 hexadecimal score digits, slash, 20 decimal ID digits.
		redis.call('ZREM', KEYS[11], string.sub(member, -37))
		redis.call('ZREM', KEYS[12], member)
		redis.call('HDEL', KEYS[13], id)
	end
	local capture = redis.call('HGET', KEYS[9], id)
	if capture then
		if redis.call('HGET', KEYS[8], capture) == id then redis.call('HDEL', KEYS[8], capture) end
		redis.call('HDEL', KEYS[9], id)
	end
	redis.call('HDEL', KEYS[10], id)
	local scope = redis.call('HGET', KEYS[4], id)
	if not scope then
		redis.call('ZREM', KEYS[3], id)
		return redis.call('HDEL', KEYS[2], id)
	end
	return rerank(scope, function()
		redis.call('HDEL', KEYS[4], id)
		if redis.call('ZREM', KEYS[5], entry(scope, id)) == 1 then
			if tonumber(redis.call('ZINCRBY', KEYS[6], -1, scope)) <= 0 then redis.call('ZREM', KEYS[6], scope) end
		end
		redis.call('ZREM', KEYS[3], id)
		return redis.call('HDEL', KEYS[2], id)
	end)
end
local function scope_of(json)
	local ok, rec = pcall(cjson.decode, json)
	local topic = nil
	if ok and type(rec) == 'table' then topic = rec.topic end
	if type(topic) ~= 'string' then return '' end
	if rec.sharedParticipant ~= nil then return '@s' end
	if string.sub(topic, 1, 3) ~= '@t/' then return '~' end
	local stop = string.find(topic, '/', 4, true)
	if stop and stop > 4 then return string.sub(topic, 4, stop - 1) end
	return ''
end
-- Every key: one that emptied and was created again has no TTL while the
-- others keep theirs. KEYS[15] is the repair token and has to expire.
local function persist_backstop()
	for i = 1, 14 do redis.call('PERSIST', KEYS[i]) end
	redis.call('PERSIST', KEYS[16])
end
`;

// Read the clock on the node owning the fence. A purge also installs its
// timestamp and a fresh generation. The generation distinguishes purges even
// when the server clock repeats or moves backward between read and write.
const FENCE_CLOCK = `-- DLQ_FENCE_CLOCK
pcall(redis.replicate_commands)
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local prior = redis.call('GET', KEYS[1])
local generation = redis.call('GET', KEYS[2])
if ARGV[1] then
	redis.call('SET', KEYS[1], math.max(now, tonumber(prior) or now), 'PX', ARGV[1])
	redis.call('SET', KEYS[2], ARGV[2], 'PX', ARGV[1])
end
return { now, prior, generation }
`;

// A repair may span many commands. The token fences clear() and competing
// repairs. Rechecking the live index in every step allows purge/remove to
// proceed between pages, and ZADD's result makes repeated pages idempotent.
const ACCOUNTING = `
local function needs_repair()
	local records = redis.call('ZCARD', KEYS[3])
	return redis.call('HLEN', KEYS[10]) > records or redis.call('HLEN', KEYS[9]) > records
		or redis.call('HLEN', KEYS[4]) ~= records or redis.call('ZCARD', KEYS[5]) ~= records
		or redis.call('ZCARD', KEYS[7]) ~= redis.call('ZCARD', KEYS[6])
end
local function rearm_accounting(ttl)
	if ttl <= 0 then
		persist_backstop()
		return
	end
	local remaining = redis.call('PTTL', KEYS[3])
	if remaining < 0 then remaining = ttl end
	for i = 4, 7 do
		if redis.call('PTTL', KEYS[i]) == -1 then redis.call('PEXPIRE', KEYS[i], remaining) end
	end
end
`;

const REPAIR_SCRIPT = `-- DLQ_REPAIR
${PRELUDE}
${ACCOUNTING}
if redis.call('GET', KEYS[15]) ~= ARGV[1] then return 0 end
redis.call('PEXPIRE', KEYS[15], 60000)
if ARGV[2] == 'complete' then
	if not needs_repair() then redis.call('DEL', KEYS[15]) end
	return 0
end
for i = 4, #ARGV do
	local id = ARGV[i]
	if not redis.call('ZSCORE', KEYS[3], id) then
		drop(id)
	elseif ARGV[2] == 'order' then
		local scope = redis.call('HGET', KEYS[4], id)
		if not scope then
			local record = redis.call('HGET', KEYS[2], id)
			if record then
				scope = scope_of(record)
				redis.call('HSET', KEYS[4], id, scope)
			else
				drop(id)
			end
		end
		if scope then
			rerank(scope, function()
				if redis.call('ZADD', KEYS[5], 0, entry(scope, id)) == 1 then redis.call('ZINCRBY', KEYS[6], 1, scope) end
			end)
		end
	end
end
rearm_accounting(tonumber(ARGV[3]))
return 1
`;

// One capture, atomic on the collection's slot, timed by the server clock.
// ARGV: the record JSON without its failedAt field and closing brace, the
// caller's failedAt (0 for none), tenant scope, max, ttlMs, capture identity
// ('' for an unkeyed capture), the delivery start on the server clock (with
// KEYS[17], the tombstone of the record's tenant and user), '1' when the
// record could not be serialized, the data byte length, the previously observed
// generation of the purge (KEYS[18]), the topic index prefix and a proposed cursor generation.
// Returns { id, records evicted by the max cap, outcome }: outcome 1 stored,
// 2 the retained receipt of the same key, 0 dropped by the tombstone or
// already expired against ttlMs, -1 not serializable and no receipt to return,
// -2 repair followed by retry, -3 continue retention before capture.
const ADD_SCRIPT = `-- DLQ_ADD
pcall(redis.replicate_commands)
${PRELUDE}
${ACCOUNTING}
${PAGE_INDEX}
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
-- The tombstone first, so a repeat of an erased user's capture stays dropped.
if KEYS[17] then
	local tomb = redis.call('GET', KEYS[17])
	local generation = redis.call('GET', KEYS[18])
	if (generation and generation ~= ARGV[10]) or (tomb and tonumber(tomb) >= tonumber(ARGV[7])) then return { '', 0, 0 } end
end
local ttl = tonumber(ARGV[5])
local budget = ${PREPARE_BATCH}
local function sweep_expired()
	local expired = redis.call('ZRANGEBYSCORE', KEYS[3], '-inf', now - ttl, 'LIMIT', 0, budget)
	for _, id in ipairs(expired) do drop(id) end
	budget = budget - #expired
	if #expired > 0 then rearm_accounting(ttl) end
	return budget == 0
end
-- Keyed repeats and serialization refusals also reclaim expired records.
-- On a backlog, yield between bounded sweeps before resolving the holder.
if ttl > 0 and ARGV[6] ~= '' and sweep_expired() then return { '', 0, -3 } end
if ARGV[6] ~= '' then
	local holder = redis.call('HGET', KEYS[8], ARGV[6])
	if holder then
		if redis.call('HEXISTS', KEYS[2], holder) == 1 then
			if ttl <= 0 then persist_backstop() end
			return { holder, 0, 2 }
		end
		redis.call('HDEL', KEYS[8], ARGV[6])
		redis.call('HDEL', KEYS[9], holder)
	end
end
if ARGV[8] == '1' then return { '', 0, -1 } end
local repair = redis.call('GET', KEYS[15])
if repair then return { repair, 0, -2 } end
local function start_repair(evicted)
	redis.call('SET', KEYS[15], ARGV[12], 'PX', 60000)
	redis.call('UNLINK', KEYS[5], KEYS[6], KEYS[7])
	return { ARGV[12], evicted, -2 }
end
if needs_repair() then return start_repair(0) end
-- The caller's stamp is display data, clamped to (0, now].
local failedAt = tonumber(ARGV[2])
if not (failedAt > 0 and failedAt <= now) then failedAt = now end
if ttl > 0 and failedAt <= now - ttl then
	return { '', 0, 0 }
end
if ttl > 0 and ARGV[6] == '' and sweep_expired() then return { '', 0, -3 } end
local max = tonumber(ARGV[4])
local evicted = 0
local function evict()
	local top = redis.call('ZRANGEBYLEX', KEYS[7], '-', '+', 'LIMIT', 0, 1)[1]
	if not top then return false end
	local scope = string.sub(top, 38)
	if rank_of(scope) ~= top then return false end
	local incoming = ARGV[3]
	-- During catch-up the new capture is still pending. Include its scope
	-- in the fair-share comparison exactly as if it were already inserted.
	if incoming ~= scope then
		local current = rank_of(incoming)
		if current then
			local projected = string.format('%015.0f', tonumber(string.sub(current, 1, 15)) - 1) .. string.sub(current, 16)
			if projected < top then scope = incoming end
		end
	end
	local oldest = redis.call('ZRANGEBYLEX', KEYS[5], '[' .. scope .. '/', '(' .. scope .. '0', 'LIMIT', 0, 1)[1]
	local victim = oldest and string.match(string.sub(oldest, #scope + 2), '^0*(%d+)$')
	if not victim or redis.call('HGET', KEYS[4], victim) ~= scope or not redis.call('ZSCORE', KEYS[3], victim) then return false end
	evicted = evicted + drop(victim)
	return true
end
-- Make the last slot and insert in the same script. A capture has the
-- newest id, so an incoming scope with no records cannot win an oldest-id tie.
local excess = redis.call('ZCARD', KEYS[3]) - max + 1
for i = 1, math.min(excess, budget) do
	if not evict() then return start_repair(evicted) end
end
if excess > budget then
	rearm_accounting(ttl)
	return { '', evicted, -3 }
end
local separator = ARGV[1] == '{' and '' or ','
local json = ARGV[1] .. separator .. '"failedAt":' .. string.format('%.0f', failedAt) .. '}'
if redis.call('EXISTS', KEYS[1]) == 0 then redis.call('SET', KEYS[14], ARGV[12])
else redis.call('SET', KEYS[14], ARGV[12], 'NX') end
local empty = redis.call('ZCARD', KEYS[3]) == 0 and redis.call('ZCARD', KEYS[11]) == 0
local previous = redis.call('GET', KEYS[1])
redis.call('INCR', KEYS[1])
local id = redis.call('GET', KEYS[1])
local generation = redis.call('GET', KEYS[14])
local marker = redis.call('GET', KEYS[16])
if empty or (previous and marker == generation .. ':' .. previous) then
	redis.call('SET', KEYS[16], generation .. ':' .. id)
elseif previous and marker == previous then
	-- 0.6.0-next.66 stored the sequence alone. ready() replaces it.
	redis.call('SET', KEYS[16], id)
end
redis.call('HSET', KEYS[2], id, json)
redis.call('HSET', KEYS[10], id, ARGV[9])
if ARGV[6] ~= '' then
	redis.call('HSET', KEYS[8], ARGV[6], id)
	redis.call('HSET', KEYS[9], id, ARGV[6])
end
redis.call('ZADD', KEYS[3], failedAt, id)
index_page(id, failedAt, ARGV[11])
rerank(ARGV[3], function()
	redis.call('HSET', KEYS[4], id, ARGV[3])
	redis.call('ZADD', KEYS[5], 0, entry(ARGV[3], id))
	redis.call('ZINCRBY', KEYS[6], 1, ARGV[3])
end)
-- Last, because a drop can empty a key and recreate it without a TTL.
if ttl > 0 then
	for i = 1, 14 do redis.call('PEXPIRE', KEYS[i], ttl) end
	redis.call('PEXPIRE', KEYS[16], ttl)
else
	persist_backstop()
end
return { id, evicted, 1 }
`;

// ARGV: ttlMs, then record ids. Returns how many existed. A drop can empty
// the rank key and recreate it, so it gets the add's TTL backstop again.
const DROP_SCRIPT = `-- DLQ_DROP
${PRELUDE}
local removed = 0
for i = 2, #ARGV do removed = removed + drop(ARGV[i]) end
local ttl = tonumber(ARGV[1])
if ttl > 0 then
	if redis.call('PTTL', KEYS[7]) == -1 then redis.call('PEXPIRE', KEYS[7], ttl) end
else
	persist_backstop()
end
return removed
`;

/**
 * @typedef {Object} RedisDeadLetterOptions
 * @property {number} [max=1000] - Max retained records. Above it the oldest
 *   record of the tenant scope holding the most records is evicted first.
 * @property {number} [ttlMs=0] - Drop records older than this many ms (0 = no TTL).
 *   Enforced on each write against the server clock, with a key-TTL backstop so
 *   an idle queue still self-cleans within `ttlMs` of its last write.
 * @property {Function} [forgetUserId] - Extract the user from the event.
 * @property {Function} [forgetTenantId] - Extract the tenant for a shared event.
 * @property {object} [breaker] - Circuit breaker for fault isolation (shared `createCircuitBreaker`).
 * @property {object} [metrics] - Prometheus registry for the `dead_letter_added_total`
 *   and `dead_letter_evicted_total` counters.
 * @property {number} [forgetTombstoneMs=600000] - How long a per-user forget
 *   tombstone lives (its PX). A delivery whose total retry duration outlives this
 *   resurrects the erased payload once the tombstone expires; size it above your
 *   max retry budget. Default 10 minutes (matches the in-memory store).
 */

const validateOptions = defineOptions({
	factory: 'createDeadLetter',
	label: 'redis dead-letter',
	types: 'RedisDeadLetterOptions in redis/dead-letter.d.ts'
}, {
	max: option.known,
	ttlMs: option.known,
	forgetUserId: option.known,
	forgetTenantId: option.known,
	forgetTombstoneMs: option.known,
	breaker: option.collaborator,
	metrics: option.collaborator
});

/**
 * Create a Redis-backed dead-letter store.
 *
 * @param {import('./index.js').RedisClient} client
 * @param {RedisDeadLetterOptions} [options]
 */
export function createDeadLetter(client, options = {}) {
	keepClientCommandDataOutOfErrors(client);
	options = validateOptions(options);
	if (options.max !== undefined && (!Number.isInteger(options.max) || options.max <= 0)) {
		throw new Error(`redis dead-letter: max must be a positive integer, got ${describeValue(options.max)}`);
	}
	if (options.ttlMs !== undefined && (!Number.isInteger(options.ttlMs) || options.ttlMs < 0)) {
		throw new Error(`redis dead-letter: ttlMs must be a non-negative integer, got ${describeValue(options.ttlMs)}`);
	}
	if (options.forgetTenantId !== undefined && typeof options.forgetTenantId !== 'function') {
		throw new TypeError('redis dead-letter: forgetTenantId must be a function');
	}
	if (options.forgetUserId !== undefined && typeof options.forgetUserId !== 'function') {
		throw new Error('redis dead-letter: forgetUserId must be a function (record) => userId');
	}
	if (options.forgetTombstoneMs !== undefined && (!Number.isInteger(options.forgetTombstoneMs) || options.forgetTombstoneMs <= 0)) {
		throw new Error(`redis dead-letter: forgetTombstoneMs must be a positive integer, got ${describeValue(options.forgetTombstoneMs)}`);
	}
	// Right-to-erasure: a DLQ record's payload is app-defined, so the store cannot
	// tell whose record it is. When set, this maps a record to its owning userId
	// so `live.forget` can drop the user's undelivered payloads. The DLQ is one
	// bounded collection on a single slot, so the extractor runs at purge time
	// over a full scan (no write-path index needed). Unset => not user-purgeable.
	const forgetUserId = userIdExtractor('redis dead-letter', options.forgetUserId);
	const forgetTenantId = synchronous(options.forgetTenantId);
	const max = Number.isInteger(options.max) && options.max > 0 ? options.max : 1000;
	const ttlMs = Number.isInteger(options.ttlMs) && options.ttlMs >= 0 ? options.ttlMs : 0;
	if (ttlMs === 0 && !forgetUserId && firstReportInProcess(EXTENSIONS_ERROR_IDS.REDIS_DEAD_LETTER_RETENTION_UNBOUNDED)) {
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REDIS_DEAD_LETTER_RETENTION_UNBOUNDED);
	}
	// The forget tombstone window: how long a user's tombstone lives (its PX). A single delivery whose total retry duration outlives this
	// resurrects the erased payload once the tombstone expires - the documented
	// residual. An operator whose max retry budget exceeds the 10-minute default
	// sizes this above it so no in-flight delivery can outlast the tombstone.
	const forgetTombstoneMs = Number.isInteger(options.forgetTombstoneMs) && options.forgetTombstoneMs > 0
		? options.forgetTombstoneMs
		: FORGET_TOMBSTONE_MS;

	needsClusterTag(client);
	const redis = client.redis;
	const b = options.breaker;
	const m = options.metrics;
	const mt = m?.mapTopic || (() => 'all');
	const mAdded = m?.counter('dead_letter_added_total', 'Undeliverable webhook events captured to the dead-letter store', ['topic']);
	const mCorrupt = m?.counter('dead_letter_corrupt_reads_total', 'Reads of undecodable Redis dead-letter records');
	const mEvicted = m?.counter('dead_letter_evicted_total', 'Dead-letter records evicted by the max cap from the tenant scope holding the most records');

	const seqKey = client.key('dlq:seq:{dlq}');
	const recsKey = client.key('dlq:recs:{dlq}');
	const orderKey = client.key('dlq:order:{dlq}');
	const background = m ? createBackgroundMetrics(m, 'dlq', false) : null;
	const backgroundQueue = background ? sampleRedisBackgroundQueue(client, orderKey, ttlMs, background) : null;
	const keys = [seqKey, recsKey, orderKey, client.key('dlq:tenant:{dlq}'), client.key('dlq:tenant-order:{dlq}'), client.key('dlq:tenant-size:{dlq}'), client.key('dlq:tenant-rank:{dlq}'), client.key('dlq:capture:{dlq}'), client.key('dlq:capture-owner:{dlq}'), client.key('dlq:bytes:{dlq}'),
		client.key('dlq:page:{dlq}'), client.key('dlq:topic-page:{dlq}'), client.key('dlq:page-member:{dlq}'), client.key('dlq:page-generation:{dlq}'), client.key('dlq:repair:{dlq}'), client.key('dlq:page-seq:{dlq}')];

	// Forget tombstone for one (tenant, user) pair. The purge deletes only
	// records whose topic is inside its tenant scope, so the tombstone carries
	// the same tenant and `add` looks it up with the tenant of the record's own
	// topic: purging a user in one tenant never drops another tenant's capture
	// for the same userId. The untenanted scope is JSON null, which no tenant
	// id can spell. The pair is a JSON array, so each pair has a key of its own
	// whatever the user id holds: a slash cannot make a tenant's user and an
	// untenanted user meet, and lone surrogates are escaped instead of
	// collapsing to U+FFFD on the way to Redis. The `{dlq}` hash tag keeps it
	// in the collection's slot. Keys of the earlier `dlq:purged:` layout are
	// not read: a bare `dlq:purged:<user>` key could not tell an untenanted
	// user from a tenant's.
	function tombstoneKey(tenant, userId) {
		return client.key('dlq:tombstone:v2:{dlq}:' + JSON.stringify([tenant, userId]));
	}
	// The tenant a record's tombstone names: the tenant id of an
	// `@t/<tenant>/` topic, null for an untenanted topic, undefined for a
	// malformed tenant topic, which no purge reaches.
	function tombstoneTenant(topic) {
		const scope = topicTenantScope(topic);
		if (scope === null) return undefined;
		return topic.startsWith(TENANT_TOPIC_NS) ? scope : null;
	}
	async function serverTime() {
		const t = await evalCached(redis, "return redis.call('TIME')", 1, orderKey);
		return Number(t[0]) * 1000 + Math.floor(Number(t[1]) / 1000);
	}

	// Records at or before this server-clock cutoff are expired: the same
	// inclusive cutoff the capture script applies. -Infinity without a ttlMs.
	async function readCutoff() {
		if (ttlMs === 0) return -Infinity;
		return (await withBreaker(b, serverTime)) - ttlMs;
	}
	const live = (rec, cutoff) => rec !== null && !(rec.failedAt <= cutoff);

	// Index the given record ids that exist without a page entry.
	async function backfill(ids, generation) {
		for (let i = 0; i < ids.length; i += PREPARE_BATCH) {
			const batch = ids.slice(i, i + PREPARE_BATCH);
			const indexed = await withBreaker(b, () => redis.hmget(keys[12], ...batch));
			const missing = batch.filter((_, j) => indexed[j] == null);
			if (!missing.length) continue;
			const jsons = await withBreaker(b, () => redis.hmget(recsKey, ...missing));
			const command = evalCachedName(redis, BACKFILL_PAGE);
			const commands = missing.map((id, j) => {
				const record = parseRecord(id, jsons[j]);
				let charge = '';
				try {
					if (record) charge = String(Buffer.byteLength(JSON.stringify(record.data) ?? ''));
				} catch { /* An unknown payload size forces a single-record page. */ }
				return [command, keys.length, ...keys, id, pageTopic(record?.topic), generation, charge];
			});
			await withBreaker(b, async () => {
				const results = await execMultiSlot(redis, commands);
				const error = firstCommandError(results);
				if (error) throw error;
			});
		}
	}

	// Preparation alone may traverse retained rows. A page read must never
	// trigger a scan, even if a restored collection has incomplete indexes.
	async function preparePages() {
		const [generation, trusted] = await withBreaker(b, () => evalCached(redis, PAGE_STATE, keys.length, ...keys, randomUuid()));
		if (Number(trusted) === 1) return true;
		let cursor = '0';
		do {
			const [next, entries] = await withBreaker(b, () => redis.zscan(orderKey, cursor, 'COUNT', PREPARE_BATCH));
			await backfill(entries.filter((_, j) => j % 2 === 0), generation);
			cursor = String(next);
		} while (cursor !== '0');
		return Number(await withBreaker(b, () => evalCached(redis, ADVANCE_PAGES, keys.length, ...keys, generation))) === 1;
	}
	let preparing;
	function prepare() {
		preparing ??= preparePages().finally(() => { preparing = undefined; });
		return preparing;
	}

	async function readPage(request, mode) {
		const [generation, trusted] = await withBreaker(b, () => evalCached(redis, PAGE_STATE, keys.length, ...keys));
		if (Number(trusted) !== 1) throw new Error('redis dead-letter: call ready() to index the existing collection before paging');
		const namespace = 'redis:' + createHash('sha256').update(JSON.stringify([seqKey, generation])).digest('base64url');
		const boundary = decodeBoundary(request.after, namespace, request.topic, validScoreKey);
		const [status, result, next] = await withBreaker(b, () => evalCached(redis, READ_PAGE, keys.length, ...keys,
			generation, request.topic === undefined ? '-' : pageTopic(request.topic),
			boundary?.failedAt ?? '', boundary?.id ?? '', request.limit, request.maxBytes, ttlMs, mode));
		if (Number(status) === -2) throw new Error('redis dead-letter: call ready() to rebuild incomplete page indexes');
		if (Number(status) === -1) {
			// A clear or initial capture changed the collection between our two reads.
			// Recheck the namespace of an old cursor. A fresh traversal can use the
			// same empty instant at which the previous collection disappeared.
			if (request.after !== null) decodeBoundary(request.after, '', request.topic, validScoreKey);
			return mode === 'count' ? 0 : { records: [], next: null };
		}
		if (mode === 'count') return Number(result);
		const records = [];
		for (let i = 0; i < result.length; i += 2) {
			const rec = parseRecord(result[i], result[i + 1]);
			if (rec) records.push(rec);
		}
		return { records, next: next ? encodeBoundary(namespace, request.topic,
			next.slice(0, 16), BigInt(next.slice(17)).toString()) : null };
	}

	/** Merge the hash field key (the id) back into the parsed record. */
	function parseRecord(id, json, includeOwner = false) {
		if (json == null) return null;
		let rec;
		try { rec = JSON.parse(json); } catch { rec = null; }
		if (rec == null || typeof rec !== 'object' || Array.isArray(rec)) {
			mCorrupt?.inc();
			return null;
		}
		if (!includeOwner && Object.hasOwn(rec, 'sharedParticipant')) delete rec.sharedParticipant;
		return { id: String(id), ...rec, traceContext: carriedTraceContext(rec.traceContext), key: rec.key ?? null };
	}

	/** Remove records from every structure in one script; resolves how many existed. */
	function drop(ids) {
		return withBreaker(b, () => evalCached(redis, DROP_SCRIPT, keys.length, ...keys, ttlMs, ...ids));
	}

	// The receipt identity of a keyed capture: its webhook, the tenant its
	// topic belongs to (the tombstone's tenant; false for a malformed tenant
	// topic, so it cannot meet an untenanted one) and the key, as JSON so any
	// strings stay distinct.
	function receiptIdentity(snap) {
		if (snap.shared) return JSON.stringify([snap.webhookId, '@s', snap.key]);
		const tenant = tombstoneTenant(snap.topic);
		return JSON.stringify([snap.webhookId, tenant === undefined ? false : tenant, snap.key]);
	}

	// The record JSON up to its failedAt field, which the script appends after
	// clamping it on the server clock. Each field is serialized in an object of
	// its own name, so the text and the toJSON calls are those of serializing
	// the whole record; `data`'s text is measured as it is written.
	function recordPrefix(snap) {
		const parts = [];
		let dataBytes = 0;
		const fields = [['webhookId', snap.webhookId], ['topic', snap.topic], ['event', snap.event], ['data', snap.data], ['attempts', snap.attempts | 0], ['error', snap.error]];
		if (snap.shared) fields.push(['sharedParticipant', snap.shared.key]);
		if (snap.traceContext !== null) fields.push(['traceContext', snap.traceContext]);
		if (snap.key !== null) fields.push(['key', snap.key]);
		for (const [name, value] of fields) {
			const text = name === 'data' && snap.shared ? '{"data":' + snap.shared.json + '}' : JSON.stringify({ [name]: value });
			if (text.length <= 2) continue;
			parts.push(text.slice(1, -1));
			// `{"data":` and `}` are 9 bytes; the rest is data's JSON text.
			if (name === 'data') dataBytes = Buffer.byteLength(text) - 9;
		}
		return { prefix: '{' + parts.join(','), dataBytes };
	}

	const repairs = new Map();
	async function repairAccounting(token) {
		const step = (phase, ids = []) => withBreaker(b, () => evalCached(redis, REPAIR_SCRIPT,
			keys.length, ...keys, token, phase, ttlMs, ...ids));
		for (const [command, key] of [['hscan', keys[9]], ['hscan', keys[8]], ['hscan', keys[3]], ['zscan', orderKey]]) {
			let cursor = '0';
			do {
				const [next, entries] = await withBreaker(b, () => redis[command](key, cursor, 'COUNT', PREPARE_BATCH));
				// COUNT is a hint, especially for compact hashes and sorted sets.
				for (let i = 0; i < entries.length; i += 2 * PREPARE_BATCH) {
					const ids = entries.slice(i, i + 2 * PREPARE_BATCH).filter((_, j) => j % 2 === 0);
					if (!Number(await step(command === 'zscan' ? 'order' : 'orphans', ids))) return;
				}
				cursor = String(next);
			} while (cursor !== '0');
		}
		await step('complete');
	}

	async function capture(snap, assertOpen) {
		// Forget tombstone (right-to-erasure completeness): if this record's
		// owning user was purged (live.forget) while this delivery was already
		// in flight, the purge scan ran BEFORE this capture, so persisting now
		// would resurrect the erased user's payload past a confirmed erasure.
		// The script drops it instead. The purge time and the delivery start are
		// reconciled onto the shared Redis SERVER clock: the tombstone stores
		// server time at purge; the delivery start is the server time read here
		// minus the delivery's monotonic duration (both stamps from THIS
		// delivering process), so the comparison is immune to inter-instance
		// wall-clock skew. The duration is measured after the TIME reply, which
		// only moves the start earlier: toward dropping, the erasure-safe side.
		// An absent startedAt starts the delivery now, so a past purge never
		// drops it. Without an applicable tombstone the capture is one script.
		let tombstone = null;
		let serverStart = '';
		let observedGeneration = '';
		if (forgetUserId) {
			let uid = snap.shared?.userId;
			if (!snap.shared) {
				try { uid = forgetUserId(snap); } catch { uid = undefined; }
			}
			const tenant = snap.shared ? snap.shared.tenantId : tombstoneTenant(snap.topic);
			if (uid && tenant !== undefined) {
				tombstone = tombstoneKey(tenant, uid);
				const [serverNow, prior, generation] = await withBreaker(b, () => evalCached(redis, FENCE_CLOCK, 2, tombstone, tombstone + ':generation'));
				observedGeneration = generation ?? '';
				const elapsed = typeof snap.startedAt === 'number' && Number.isFinite(snap.startedAt)
					? Math.max(0, monotonicNow() - snap.startedAt)
					: 0;
				// Both server timestamps have millisecond precision; the purge's
				// whole millisecond counts as in flight.
				serverStart = String(Math.floor(Number(serverNow) - elapsed));
				assertOpen();
				if (prior != null && Number(prior) >= Number(serverStart)) return null;
			}
		}
		let record, serializationError;
		if (snap.shared?.serializationError) serializationError = snap.shared.serializationError.error;
		else {
			try { record = recordPrefix(snap); } catch (error) { serializationError = error; }
		}
		// Nothing to look up or drop: an unserializable unkeyed capture fails here.
		if (record === undefined && snap.key === null && tombstone === null) throw serializationError;
		// Floor to integer ms, matching the Postgres backend's
		// LEAST(NULLIF(floor($7), 0), now): a fractional sub-1ms stamp floors to
		// 0 and becomes the server time on both backends.
		const indexedTopic = pageTopic(snap.topic);
		const failedAt = typeof snap.failedAt === 'number' && Number.isFinite(snap.failedAt) && snap.failedAt > 0
			? Math.floor(snap.failedAt)
			: 0;
		const scriptKeys = tombstone === null ? keys : [...keys, tombstone, tombstone + ':generation'];
		for (;;) {
			assertOpen();
			const [id, evicted, outcome] = await withBreaker(b, () => evalCached(
				redis, ADD_SCRIPT, scriptKeys.length, ...scriptKeys,
				record?.prefix ?? '', failedAt, snap.shared ? '@s' : topicTenantScope(snap.topic) ?? '', max, ttlMs,
				snap.key === null ? '' : receiptIdentity(snap), serverStart,
				record === undefined ? '1' : '0', record?.dataBytes ?? 0, observedGeneration, indexedTopic, randomUuid()
			));
			const result = Number(outcome);
			if (Number(evicted) > 0) mEvicted?.inc(Number(evicted));
			if (result === -3) continue;
			if (result === -2) {
				if (!repairs.has(id)) repairs.set(id, repairAccounting(id).finally(() => repairs.delete(id)));
				await repairs.get(id);
				continue;
			}
			if (result === -1) throw serializationError;
			if (result === 0) return null;
			if (result === 1) mAdded?.inc({ topic: mt(snap.topic) });
			return String(id);
		}
	}

	return {
		async ready() {
			if (!(await prepare())) {
				throw new Error('redis dead-letter: the collection changed during preparation, call ready() again');
			}
		},

		async page(options) {
			const request = pageRequest(options);
			return readPage(request, 'page');
		},

		/** Captures carry a `key`; a repeat of a retained key returns its receipt. */
		keyedAdd: true,
		sharedParticipantKeys: !!forgetUserId && !!forgetTenantId,

		/**
		 * Retain an undeliverable event. Resolves the new record id, the id of the
		 * retained record that already holds `key` for this webhook and tenant,
		 * or `null` when dropped by a forget tombstone (its delivery was in flight
		 * when `live.forget` ran) or when `ttlMs > 0` and `failedAt` is already
		 * older than `ttlMs`. `startedAt` is the delivery start as a
		 * monotonic stamp (threaded by svelte-realtime's `_fireWebhookOut`); used
		 * only for the forget-race check, never stored. Settles within five
		 * seconds.
		 * @param {{ webhookId: string, topic: string, event: string, data: unknown, attempts: number, error: string, failedAt?: number, startedAt?: number, traceContext?: { traceparent: string, tracestate?: string } | null, key?: string | null }} rec
		 * @returns {Promise<string | null>}
		 */
		add(rec) {
			const key = rec.key ?? null;
			if (key !== null && (typeof key !== 'string' || key.length === 0 || key.length > 256)) {
				throw new TypeError('redis dead-letter: key must be a string of 1 to 256 characters');
			}
			// Every field is read once, here: the capture is written from this
			// snapshot whatever the caller does with the record meanwhile.
			const snap = {
				webhookId: rec.webhookId, topic: rec.topic, event: rec.event, data: rec.data,
				attempts: rec.attempts, error: rec.error, failedAt: rec.failedAt, startedAt: rec.startedAt,
				traceContext: normalizeTraceContext(rec.traceContext), key
			};
			snap.shared = sharedCapture(snap, synchronous(options.forgetUserId), forgetTenantId);
			return boundedDeadLetterWrite('redis dead-letter', (assertOpen) => capture(snap, assertOpen));
		},

		/** @param {string} id */
		async get(id) {
			const [cutoff, json] = await Promise.all([readCutoff(), withBreaker(b, () => redis.hget(recsKey, String(id)))]);
			const rec = parseRecord(id, json);
			return live(rec, cutoff) ? rec : null;
		},

		/** @param {string} id @returns {Promise<boolean>} */
		async remove(id) {
			return Number(await drop([String(id)])) > 0;
		},

		/** @param {{ topic?: string }} [filter] */
		async count(filter) {
			if (!filter || filter.topic === undefined) {
				const cutoff = await readCutoff();
				if (cutoff === -Infinity) return await withBreaker(b, () => redis.zcard(orderKey));
				const [card, expired] = await withBreaker(b, () => Promise.all([
					redis.zcard(orderKey),
					redis.zcount(orderKey, '-inf', cutoff)
				]));
				return Math.max(0, Number(card) - Number(expired));
			}
			if (typeof filter.topic !== 'string') return 0;
			const request = pageRequest({ topic: filter.topic });
			return readPage(request, 'count');
		},

		/** @param {{ topic?: string, limit?: number }} [filter] */
		async list(filter = {}) {
			const limit = Number.isInteger(filter.limit) && filter.limit > 0 ? filter.limit : 100;
			// Newest-first by failedAt via the order set, then hydrate from the hash.
			const cutoff = await readCutoff();
			const out = [];
			const seen = new Set();
			let batchSize = Math.min(PREPARE_BATCH, limit);
			let end = Infinity;
			for (let offset = 0; offset < end;) {
				const ids = await withBreaker(b, () => redis.zrevrange(orderKey, offset, offset + batchSize - 1));
				if (!ids.length) break;
				const jsons = await withBreaker(b, () => redis.hmget(recsKey, ...ids));
				for (let i = 0; i < ids.length; i++) {
					const rec = parseRecord(ids[i], jsons[i]);
					if (!live(rec, cutoff) || seen.has(ids[i]) || (filter.topic !== undefined && rec.topic !== filter.topic)) continue;
					seen.add(ids[i]);
					out.push(rec);
					if (out.length === limit) return out;
				}
				if (ids.length < batchSize) break;
				offset += ids.length;
				batchSize = PREPARE_BATCH;
				if (end === Infinity) end = await withBreaker(b, () => redis.zcard(orderKey));
			}
			return out;
		},

		async summary() {
			const cutoff = await readCutoff();
			const vals = await withBreaker(b, () => redis.hvals(recsKey));
			/** @type {Record<string, number>} */
			// Null-prototype so a stored topic named '__proto__' counts as
			// ordinary data instead of hitting the prototype setter.
			const byTopic = Object.create(null);
			let oldest = null;
			let newest = null;
			let total = 0;
			for (const v of vals) {
				const rec = parseRecord('0', v);
				if (!live(rec, cutoff)) continue;
				total++;
				byTopic[rec.topic] = (byTopic[rec.topic] || 0) + 1;
				if (oldest === null || rec.failedAt < oldest) oldest = rec.failedAt;
				if (newest === null || rec.failedAt > newest) newest = rec.failedAt;
			}
			return { total, byTopic, oldest, newest };
		},

		/**
		 * Right-to-erasure (`live.forget`): drop every DLQ record belonging to a
		 * user. Scans the bounded single-slot collection, maps each record through
		 * `forgetUserId`, and removes the matches from every structure in bounded
		 * batches (the keys share the {dlq} slot). Rejects with
		 * `ERASURE_INCOMPLETE` when any record cannot be inspected or removed.
		 * A no-op without a `forgetUserId` extractor.
		 * @param {string | null} tenantId
		 * @param {string} userId
		 * @returns {Promise<number>} records removed
		 */
		async purgeUser(tenantId, userId) {
			if (!isTenantId(tenantId)) {
				throw new TypeError('redis dead-letter: purgeUser tenant id must be null or 1-64 characters of [a-zA-Z0-9_.:-]');
			}
			if (!forgetUserId || typeof userId !== 'string' || userId.length === 0) return 0;
			// Tombstone FIRST (server clock): a delivery already in flight when
			// this purge runs is captured by add() only AFTER this scan returns,
			// so record the purge time so that late add() drops it. Written even
			// with zero matching records - the in-flight delivery may fail moments
			// later. PX bounds it to recent erasures (a delivery outliving the
			// window is the documented residual, sized by `forgetTombstoneMs`).
			// Server clock (TIME), never the caller's, so add()'s server-clock
			// comparison is skew-immune.
			const fence = tombstoneKey(tenantId, userId);
			let all;
			try {
				all = await withBreaker(b, async () => {
					await evalCached(redis, FENCE_CLOCK, 2, fence, fence + ':generation', forgetTombstoneMs, randomUuid());
					return redis.hgetall(recsKey);
				});
			} catch (err) {
				throw incompleteDeadLetterErasure(0, err);
			}
			if (!all) return 0;
			const ids = [];
			let incomplete = false;
			let firstFailure;
			let unreadable;
			const participant = participantKey(tenantId, userId);
			for (const id of Object.keys(all)) {
				const rec = parseRecord(id, all[id], true);
				if (typeof rec?.topic !== 'string' || (Object.hasOwn(rec, 'sharedParticipant')
					&& (!rec.topic.startsWith('@s/') || (rec.sharedParticipant !== null
						&& (typeof rec.sharedParticipant !== 'string' || !rec.sharedParticipant))))) {
					// Its owner or tenant is unknown. Name only a generated queue
					// id so the caller can repair the record and retry safely.
					unreadable ||= /^[1-9]\d{0,18}$/.test(id) ? id : '';
					incomplete = true;
					continue;
				}
				if (Object.hasOwn(rec, 'sharedParticipant')) {
					if (rec.sharedParticipant === participant) ids.push(id);
					continue;
				}
				// Same tenant rule as the sibling legs of this purge: a record
				// whose topic is outside the scope belongs to another tenant.
				if (!topicInTenant(tenantId, rec.topic)) continue;
				let uid;
				try { uid = forgetUserId(rec); } catch (err) {
					incomplete = true;
					if (firstFailure === undefined) firstFailure = err;
					continue;
				}
				if (uid === userId) ids.push(id);
			}
			let removed = 0;
			for (let offset = 0; offset < ids.length; offset += PURGE_DROP_BATCH) {
				const batch = ids.slice(offset, offset + PURGE_DROP_BATCH);
				try {
					const deleted = Number(await drop(batch));
					if (Number.isFinite(deleted) && deleted > 0) removed += deleted;
				} catch (err) {
					incomplete = true;
					if (firstFailure === undefined) firstFailure = err;
					if (err?.code === 'CIRCUIT_BROKEN') break;
				}
			}
			if (incomplete) throw incompleteDeadLetterErasure(removed, firstFailure, unreadable);
			return removed;
		},

		async clear() {
			await withBreaker(b, () => redis.del(...keys));
		},
		destroy() {
			backgroundQueue?.stop();
			background?.stop();
		}
	};
}
