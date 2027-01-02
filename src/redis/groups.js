/**
 * Redis-backed broadcast groups for svelte-adapter-uws.
 *
 * Same API as the core createGroup plugin, but membership and metadata
 * are stored in Redis so groups work across multiple server instances.
 *
 * Local members (ws connections on this instance) still get tracked locally
 * because WebSocket objects cannot be serialized. Cross-instance publish()
 * uses Redis pub/sub to reach members on other instances.
 *
 * Storage layout (the group name is wrapped in braces so all keys for one
 * group share a Redis hash tag and co-locate on a single cluster slot):
 *   - Key `{prefix}group:{name}:meta`     - hash (group metadata)
 *   - Key `{prefix}group:{name}:members`  - hash (field=memberId, value=JSON {role, instanceId, ts})
 *   - Key `{prefix}group:{name}:exp`      - sorted set (member=memberId, score=ts ms)
 *   - Key `{prefix}group:{name}:closed`   - string flag ("1" if closed)
 *   - Channel `{prefix}group:{name}:events` - pub/sub for cross-instance events
 *
 * @module svelte-adapter-uws-extensions/redis/groups
 */

import { keepClientCommandDataOutOfErrors } from '../shared/command-errors.js';
import { randomBytes, monotonicNow, setTimer, clearTimer, setIntervalTimer, clearIntervalTimer } from '../shared/runtime.js';
import { REDIS_NOW, READ_REDIS_NOW, STAMP_JSON } from '../shared/scripts.js';
import { evalCached, evalCachedName } from '../shared/eval-cached.js';
import { withBreaker } from '../shared/breaker.js';
import { inOneWrite } from '../shared/redis-writes.js';
import { admittedBreaker, guardBreaker } from '../shared/breaker-admission.js';
import { MAX_GROUPS_LOCAL_MEMBERS } from '../shared/caps.js';
import { addWsSubscription, removeWsSubscription, takeTurn, joinsForPage, knowsPageJoins, pagePlatform, markSideEffectHooks, registerPluginOwnedPrefix } from '../shared/ws-subscriptions.js';
import { createBusValidator } from '../shared/bus-validate.js';
import { needsClusterTag, clusterTag, firstCommandError, followSlotOwners, isCluster, keySlot, usesReplicaReads } from '../shared/cluster.js';
import { TopicPublish } from '../shared/topic-publish.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { emitRegisteredFailure } from '../shared/diagnostic.js';
import { openSubscriber, closeConnection, SUBSCRIBER_RESTORED } from '../shared/redis-subscriber.js';
import { createSnapshotRateLimit } from '../shared/snapshot-rate-limit.js';
import { operationError } from '../shared/errors.js';
import { assertEnvelopeName, isFramableTopic } from '../shared/frame-topic.js';
import { defineOptions, describeKind, option, timerCeiling, wholeExpiry } from '../shared/options.js';
import { handleRejection } from '../shared/callbacks.js';

const VALID_ROLES = new Set(['member', 'admin', 'viewer']);

// A group is joined by the client subscribing to `__group:<name>`, and only
// this module's subscribe hook authorizes that. The hook is marked a side
// effect so exporting it does not disarm the grant gate for other topics;
// declaring the prefix keeps the gate from refusing the group's own channel
// before the hook runs. The adapter's in-memory groups plugin registers the
// same prefix. The subscribe still lands only when join() subscribed the
// socket, so a refused, full or closed group is still refused.
registerPluginOwnedPrefix('__group:');

// Options for every frame a group publishes on its internal topic. The group's
// own Redis channel carries each event to every other worker and instance, so
// the adapter's in-process relay to sibling workers would deliver it twice
// (`relay: false`). A member list is re-read on join, so the frames make no
// monotonic promise, and a multi-worker adapter refuses a publish that would
// draw its per-worker counter (`seq: false`).
const FRAME_OPTIONS = Object.freeze({ relay: false, seq: false });

// A member list that an event showed to be wrong is sent again once no member
// has joined or left for LIST_QUIET_MS, or after LIST_MAX_WAIT_MS while they
// keep coming. An event that arrives later than LIST_SETTLE_MS after a list
// is not checked against it.
const LIST_QUIET_MS = 100;
const LIST_MAX_WAIT_MS = 5000;
const LIST_SETTLE_MS = 5000;
// Lists for single clients are written this long before other work gets a turn.
const LIST_TURN_MS = 10;

/** Wire-protocol event names this module emits. */
const EVENTS = Object.freeze({
	JOIN: 'join',
	LEAVE: 'leave',
	CLOSE: 'close',
	MEMBERS: 'members',
	ROLE_FILTERED: '__role_filtered'
});

// The `ts` in a member's roster entry decides whether it is live. The expiry
// index mirrors it as the member's score, so expiry is found in O(log N + K)
// without scanning the hash. A restored index can have stale scores even
// while HLEN equals ZCARD, so a score past the cutoff is
// only a candidate. Its entry is read (HMGET); a live entry is re-scored
// from its own ts, and only an expired entry is deleted. Candidates go 512
// at a time, under Lua 5.1's LUAI_MAXCSTACK unpack limit. A candidate the
// hash no longer holds means a field was deleted without ZREM, so the hash
// may also hold fields the index lacks; that, like HLEN differing from ZCARD
// (a field added without ZADD, or one of the keys expired), rebuilds the
// index from the hash with chunked HDEL and ZADD calls.
const ENTRY_TS_LUA = `
local function entryTs(raw)
  local ok, val = pcall(cjson.decode, raw)
  if ok and type(val) == 'table' then return tonumber(val.ts) end
  return nil
end
`;

const EVICT_EXPIRED_LUA = ENTRY_TS_LUA + `
local function rebuildExp(key, expKey, now, memberTtl)
  local all = redis.call('hgetall', key)
  local stale = {}
  local live = {}
  for i = 1, #all, 2 do
    local ts = entryTs(all[i+1])
    if ts and (now - ts) <= memberTtl then
      live[#live + 1] = string.format('%.0f', ts)
      live[#live + 1] = all[i]
    else
      stale[#stale + 1] = all[i]
    end
  end
  local removed = 0
  if #stale > 0 then
    for i = 1, #stale, 512 do
      local stop = math.min(i + 511, #stale)
      removed = removed + redis.call('hdel', key, unpack(stale, i, stop))
    end
  end
  redis.call('del', expKey)
  if #live > 0 then
    for i = 1, #live, 512 do
      local stop = math.min(i + 511, #live)
      redis.call('zadd', expKey, unpack(live, i, stop))
    end
    local pttl = redis.call('pttl', key)
    if pttl > 0 then
      redis.call('pexpire', expKey, pttl)
    end
  end
  return removed
end

local function evictExpired(key, expKey, now, memberTtl)
  if redis.call('hlen', key) ~= redis.call('zcard', expKey) then
    return rebuildExp(key, expKey, now, memberTtl)
  end
  local cutoff = string.format('(%.0f', now - memberTtl)
  local removed = 0
  while true do
    local due = redis.call('zrangebyscore', expKey, '-inf', cutoff, 'LIMIT', 0, 512)
    if #due == 0 then break end
    local entries = redis.call('hmget', key, unpack(due))
    local stale = {}
    local renewed = {}
    for i = 1, #due do
      if not entries[i] then
        return removed + rebuildExp(key, expKey, now, memberTtl)
      end
      local ts = entryTs(entries[i])
      if ts and (now - ts) <= memberTtl then
        renewed[#renewed + 1] = string.format('%.0f', ts)
        renewed[#renewed + 1] = due[i]
      else
        stale[#stale + 1] = due[i]
      end
    end
    if #stale > 0 then
      removed = removed + redis.call('hdel', key, unpack(stale))
      redis.call('zrem', expKey, unpack(stale))
    end
    if #renewed > 0 then
      redis.call('zadd', expKey, unpack(renewed))
    end
  end
  return removed
end
`;

/**
 * Lua script for atomic join: check closed flag, evict stale entries via
 * the sorted-set expiry index, check capacity, and insert the new member
 * in one roundtrip. The keys get their own expiry here, so that a member that
 * joins and then crashes before the first heartbeat still expires. That is
 * best effort: the heartbeat applies it again while the group stays open.
 *
 * KEYS[1] = members hash key
 * KEYS[2] = closed flag key
 * KEYS[3] = expiry sorted-set key
 * KEYS[4] = meta hash key, if the group was created with metadata
 * ARGV[1] = maxMembers
 * ARGV[2] = memberId
 * ARGV[3] = member data JSON
 * ARGV[4] = memberTtl (ms)
 * ARGV[5] = expiry of the keys (ms)
 * ARGV[6] = member ID this one replaces, if any
 *
 * Returns {-1} if closed, {0} if full, {1, count, now, evicted} on success.
 */
const JOIN_SCRIPT = `
local key = KEYS[1]
local closedFlag = KEYS[2]
local expKey = KEYS[3]
local maxMembers = tonumber(ARGV[1])
local memberId = ARGV[2]
local memberData = ARGV[3]
pcall(redis.replicate_commands)
${REDIS_NOW}
${STAMP_JSON}
local memberTtl = tonumber(ARGV[4])
if maxMembers == nil or now == nil or memberTtl == nil then
  return redis.error_reply('JOIN: maxMembers/now/memberTtl must be numeric')
end

if redis.call('get', closedFlag) == '1' then
  return {-1}
end
` + EVICT_EXPIRED_LUA + `
local evicted = evictExpired(key, expKey, now, memberTtl)
if ARGV[6] then
  redis.call('hdel', key, ARGV[6])
  redis.call('zrem', expKey, ARGV[6])
end

local liveCount = redis.call('zcard', expKey)
if liveCount >= maxMembers then
  return {0}
end
redis.call('hset', key, memberId, stamp(memberData))
redis.call('zadd', expKey, string.format('%.0f', now), memberId)
for i = 1, #KEYS do
  if i ~= 2 then redis.pcall('pexpire', KEYS[i], ARGV[5]) end
end
return {1, redis.call('zcard', expKey), now, evicted}
`;

const HEARTBEAT_SCRIPT = `-- GROUP_HEARTBEAT
pcall(redis.replicate_commands)
${REDIS_NOW}
${STAMP_JSON}
local scores = {}
for i = 1, #ARGV, 2 do
  scores[i], scores[i+1] = now, ARGV[i]
  ARGV[i+1] = stamp(ARGV[i+1])
end
redis.call('HSET', KEYS[1], unpack(ARGV))
return redis.call('ZADD', KEYS[2], unpack(scores))
`;

const LEAVE_SCRIPT = `
-- GROUP_LEAVE
local key = KEYS[1]
local expKey = KEYS[2]
local memberId = ARGV[1]
pcall(redis.replicate_commands)
${REDIS_NOW}
local memberTtl = tonumber(ARGV[2])
if now == nil or memberTtl == nil then
  return redis.error_reply('LEAVE: now/memberTtl must be numeric')
end
redis.call('hdel', key, memberId)
redis.call('zrem', expKey, memberId)
` + EVICT_EXPIRED_LUA + `
local evicted = evictExpired(key, expKey, now, memberTtl)
return {redis.call('zcard', expKey), now, evicted}
`;

// The retirement marker and roster removal share a slot. A delayed close
// notification must never resume by deleting a later roster after expiry.
const CLOSE_DISPOSABLE_SCRIPT = `
local ttl = tonumber(ARGV[1])
local closed = redis.call('GET', KEYS[1]) == '1'
local remaining = closed and redis.call('PTTL', KEYS[1]) or -2
if remaining ~= -1 and remaining < ttl then
  redis.call('SET', KEYS[1], '1', 'PX', ARGV[1])
end
return redis.call('DEL', KEYS[2], KEYS[3])
`;

const GROUP_CLEANUP_SCRIPT = `-- GROUP_CLEANUP
local key = KEYS[1]
local expKey = KEYS[2]
pcall(redis.replicate_commands)
${REDIS_NOW}
local memberTtl = tonumber(ARGV[1])
if now == nil or memberTtl == nil then
  return redis.error_reply('CLEANUP: now/memberTtl must be numeric')
end
` + EVICT_EXPIRED_LUA + `
return evictExpired(key, expKey, now, memberTtl)
`;

// Counts without writing. Members scored at or after the cutoff are live; a
// member scored before it is a candidate whose own entry decides, as in
// evictExpired. The candidates are the lowest ranks, read 512 at a time. A
// candidate the hash no longer holds, or HLEN differing from ZCARD, means
// the index cannot be trusted, and the whole hash is counted instead.
const GROUP_COUNT_SCRIPT = `-- GROUP_COUNT
local key = KEYS[1]
local expKey = KEYS[2]
pcall(redis.replicate_commands)
${REDIS_NOW}
local memberTtl = tonumber(ARGV[1])
if now == nil or memberTtl == nil then
  return redis.error_reply('COUNT: now/memberTtl must be numeric')
end
` + ENTRY_TS_LUA + `
local stored = redis.call('hlen', key)
if stored == redis.call('zcard', expKey) then
  local count = redis.call('zcount', expKey, string.format('%.0f', now - memberTtl), '+inf')
  local due = stored - count
  local trusted = true
  for first = 0, due - 1, 512 do
    local ids = redis.call('zrange', expKey, first, math.min(first + 511, due - 1))
    local entries = redis.call('hmget', key, unpack(ids))
    for i = 1, #ids do
      if not entries[i] then
        trusted = false
        break
      end
      local ts = entryTs(entries[i])
      if ts and (now - ts) <= memberTtl then
        count = count + 1
      end
    end
    if not trusted then break end
  end
  if trusted then return count end
end
local all = redis.call('hgetall', key)
local count = 0
for i = 1, #all, 2 do
  local ts = entryTs(all[i+1])
  if ts and (now - ts) <= memberTtl then
    count = count + 1
  end
end
return count
`;

/**
 * @typedef {'member' | 'admin' | 'viewer'} GroupRole
 */

/**
 * @typedef {Object} RedisGroupOptions
 * @property {number} [maxMembers=1_000_000] - Maximum members allowed; `Infinity` disables the cap
 * @property {Record<string, any>} [meta] - Initial group metadata
 * @property {number} [closedRetentionMs] - Minimum closure retention from this close. A longer deadline or permanent marker survives. Omit for permanent closure.
 * @property {number} [memberTtl=120] - Member entry TTL in seconds. Entries from crashed instances expire after this.
 * @property {number} [maxEnvelopeBytes=1048576] - Reject inbound bus envelopes larger than this many bytes BEFORE `JSON.parse` runs, and refuse to publish outbound events past the same bound (every peer would drop them on receipt). Defends against bus-side DoS in shared-Redis deployments.
 * @property {(ws: any, role: GroupRole) => GroupRole | false | void} [onJoin] - Synchronous admission decision before membership side effects.
 * @property {(ws: any, role: GroupRole) => void} [onLeave]
 * @property {(ws: any, role: GroupRole) => void} [onFull]
 * @property {() => void} [onClose]
 */

/**
 * @typedef {Object} RedisGroup
 * @property {string} name
 * @property {() => Promise<Record<string, any>>} getMeta
 * @property {(meta: Record<string, any>) => Promise<void>} setMeta
 * @property {(ws: any, platform: import('#adapter').Platform, role?: GroupRole) => Promise<boolean>} join
 * @property {(ws: any, platform: import('#adapter').Platform) => Promise<void>} leave
 * @property {(platform: import('#adapter').Platform, event: string, data?: any, role?: GroupRole) => Promise<void>} publish
 * @property {(platform: import('#adapter').Platform, ws: any, event: string, data?: any) => void} send
 * @property {() => Array<{ws: any, role: GroupRole}>} localMembers - Members on this instance
 * @property {() => Promise<number>} count - Total members across all instances
 * @property {(ws: any) => boolean} has
 * @property {(platform: import('#adapter').Platform) => Promise<void>} close
 * @property {() => void} destroy - Stop the subscriber and the heartbeat, and cancel joins in progress
 */

const validateOptions = defineOptions({
	factory: 'createGroup',
	label: 'redis group',
	types: 'RedisGroupOptions in redis/groups.d.ts'
}, {
	maxMembers: option.known,
	closedRetentionMs: option.positiveInteger,
	// Refused as the adapter's in-memory groups plugin refuses it, so an app
	// moving between the two never meets a refusal only one of them makes.
	meta: option.plainObject,
	// Sent to Redis in milliseconds (PEXPIRE), and bounds the settle timers.
	memberTtl: wholeExpiry({ scale: 1000, unit: 'seconds', also: timerCeiling({ scale: 1000, unit: 'seconds' }) }),
	maxEnvelopeBytes: option.known,
	onJoin: option.known,
	onLeave: option.known,
	onFull: option.known,
	onClose: option.known,
	breaker: option.collaborator,
	metrics: option.collaborator
});

/**
 * Create a Redis-backed broadcast group.
 *
 * @param {import('./index.js').RedisClient} client
 * @param {string} name
 * @param {RedisGroupOptions} [options]
 * @returns {RedisGroup}
 */
export function createGroup(client, name, options = {}) {
	keepClientCommandDataOutOfErrors(client);
	options = validateOptions(options);
	if (!name || typeof name !== 'string') {
		throw new Error('redis group: name must be a non-empty string');
	}

	// The in-memory groups plugin's default, so a group holds the same cap
	// whichever implementation backs it.
	const maxMembers = options.maxMembers ?? 1_000_000;
	const memberTtl = options.memberTtl ?? 120;
	if (typeof memberTtl !== 'number' || !Number.isFinite(memberTtl) || memberTtl < 1) {
		throw new Error('redis group: memberTtl must be a positive number (seconds)');
	}
	const memberTtlMs = memberTtl * 1000;
	// Key-level TTL margin for the members and meta hashes so a fully-abandoned
	// group (every instance crashed or destroyed) self-expires instead of
	// leaking its member roster forever. The heartbeat refreshes this while any
	// instance holds the group open; it comfortably exceeds the heartbeat
	// cadence (memberTtlMs/3 or 5s), so a live group is never reaped underneath
	// itself. Closure retention is independent of member heartbeat timing.
	const keyExpiryMs = 2 * memberTtlMs;
	// Nobody waits for these hooks. A throw reaches the caller, a rejection the log.
	const eventHook = (hook) => {
		const callback = options[hook] ?? null;
		return typeof callback !== 'function' ? callback : (...args) => handleRejection(callback(...args), (err) => {
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.GROUPS_EVENT_HOOK, { error: err, attributes: { group: name, hook } });
		});
	};
	const onJoin = options.onJoin ?? null;
	const onLeave = eventHook('onLeave');
	const onFull = eventHook('onFull');
	const onClose = eventHook('onClose');

	if (typeof maxMembers !== 'number' || (!Number.isFinite(maxMembers) && maxMembers !== Infinity) || maxMembers < 1) {
		throw new Error('redis group: maxMembers must be a positive number or Infinity');
	}
	if (onJoin != null && typeof onJoin !== 'function') throw new Error('redis group: onJoin must be a function');
	if (onLeave != null && typeof onLeave !== 'function') throw new Error('redis group: onLeave must be a function');
	if (onFull != null && typeof onFull !== 'function') throw new Error('redis group: onFull must be a function');
	if (onClose != null && typeof onClose !== 'function') throw new Error('redis group: onClose must be a function');

	// Refuse invalid limits before writing metadata or starting a heartbeat
	// that a failed constructor would leave running without a destroy handle.
	const busValidator = createBusValidator({ label: 'redis group', maxBytes: options.maxEnvelopeBytes });
	const maxEnvelopeBytes = busValidator.maxBytes;

	const instanceId = randomBytes(8).toString('hex');
	const redis = client.redis;

	const b = options.breaker;
	const m = options.metrics;
	const metricGroup = m ? (m.mapTopic ? m.mapTopic(name) : 'all') : null;
	// Mapped once here, long before a metric reads it, if one ever does.
	handleRejection(metricGroup);
	const mJoins = m?.counter('group_joins_total', 'Group join events', ['group']);
	const mRejected = m?.counter('group_joins_rejected_total', 'Group joins rejected (full)', ['group']);
	const mGroupLeaves = m?.counter('group_leaves_total', 'Group leave events', ['group']);
	const mPublishes = m?.counter('group_publishes_total', 'Group publish events', ['group']);

	clusterTag(name, needsClusterTag(client));
	const metaKey = client.key('group:{' + name + '}:meta');
	const membersKey = client.key('group:{' + name + '}:members');
	const expKey = client.key('group:{' + name + '}:exp');
	const closedKey = client.key('group:{' + name + '}:closed');
	const eventChannel = client.key('group:{' + name + '}:events');
	const internalTopic = '__group:' + name;
	// On a Cluster every event takes the master that holds the roster, so a
	// leave cannot reach a peer before the join it ends.
	const publishSlot = followSlotOwners(redis) ? keySlot((redis.options?.keyPrefix ?? '') + membersKey) : null;

	// Local member tracking (ws objects on this instance). The heartbeat
	// writes every entry here back into the roster, so leave() removes the
	// entry before anything else and no later beat can name the member.
	// `joining` stays true until join() resolves true for the entry. `forPage`
	// is true while only the page asked for the membership, so that it ends with
	// the page's subscription.
	/** @typedef {{ ws: any, platform: any, role: GroupRole, memberId: string, joining: boolean, forPage: boolean, list: SentList | null }} LocalMember */
	/** @typedef {{ entry: LocalMember, readAt: number, sentAt: number, shown: Record<string, number> }} SentList */
	/** @type {Map<any, LocalMember>} */
	const localMembers = new Map();
	// Pace of the joins of the subscribe hook, the same as in the adapter's
	// groups plugin.
	const turns = createSnapshotRateLimit('redis group');
	// How often the adapter gave the topic back, by ws. A join that this ended may
	// be asked for again; one that server code ended with leave() is refused.
	/** @type {WeakMap<any, number>} */
	const givenBack = new WeakMap();
	// leave() calls still running, by ws. A second leave() waits for it
	// instead of racing it; a join() waits at most one beat interval (see
	// join), so a removal that never answers cannot hold a rejoin.
	/** @type {Map<any, Promise<void>>} */
	const leavesInFlight = new Map();
	// join() calls still running, by ws. Concurrent joins for the same socket
	// wait on the active attempt, and leave() bumps leaveEpochs to cancel an
	// in-flight join and wait for its rollback before returning. The end of the
	// page's subscription bumps pageEpochs, which cancels only joins for the page.
	/** @type {Map<any, Promise<void>>} */
	const joinsInFlight = new Map();
	const isWeakKey = (ws) => ws !== null && (typeof ws === 'object' || typeof ws === 'function');
	/** @type {WeakMap<object, number>} */
	const leaveEpochs = new WeakMap();
	/** @type {WeakMap<object, number>} */
	const pageEpochs = new WeakMap();
	function joinEpoch(ws, forPage) {
		return (leaveEpochs.get(ws) ?? 0) + (forPage ? pageEpochs.get(ws) ?? 0 : 0);
	}
	function bumpEpoch(epochs, ws) {
		if (isWeakKey(ws)) epochs.set(ws, (epochs.get(ws) ?? 0) + 1);
	}
	// Roster fields whose HDEL could not be sent or failed, and those of joins
	// that failed after they were sent, with the time each was queued. The
	// heartbeat retries them and tells the peers about each seat, see seatsGone.
	// `leave` is the leave event of the member if it could not be published.
	/** @typedef {{ id: string, from: number | undefined, sentAt: number }} Seat */
	// `told` is set once the peers have heard of it.
	/** @type {Map<string, { seat: Seat, leave: { role: string, count: number } | null, told: boolean }>} */
	const pendingRemovals = new Map();
	// The roster changed and no event says so: another join or leave event could
	// not be published, though it may still have arrived, or entries expired or
	// were written back. The next heartbeat has every instance check its lists.
	let listsInDoubt = false;
	// When the last heartbeat that succeeded was sent.
	let lastBeatAt = monotonicNow();
	// How many members the roster had at the last join from here.
	let stored = 0;
	// Heartbeat pipelines sent and not yet answered. A leave sends its HDEL
	// only after these settle, so a beat built while the member was still
	// local cannot reach Redis after the removal, whatever the topology
	// does with queued commands. The wait ends one beat interval after the
	// oldest of them was sent; past that the removal goes to the retry queue,
	// and a later beat sends it behind the unanswered one. Values are send
	// times.
	/** @type {Map<Promise<void>, number>} */
	const beatsInFlight = new Map();
	// Roster timestamps and liveness checks read the exact wall clock, since
	// every instance compares them. The cached now() steps about once a
	// second, so with a one-second memberTtl a member refreshed a few ms
	// earlier would read as more than a TTL old right after the next step.
	// The local durations (beat send times, removal queue ages) read the
	// monotonic clock.
	const beatIntervalMs = memberTtlMs < 15000 ? Math.floor(memberTtlMs / 3) : 5000;
	let memberCounter = 0;

	// A client adds an entry to its member list for every join event and drops
	// one for every leave event. A list read from the roster can already
	// contain a change whose event is still on its way, and the client would
	// count it twice. Events carry the roster time of their change, so an
	// event no newer than the read of a list shows that this list needs to be
	// sent again.
	/** @type {SentList[]} in the order of readAt */
	const recentLists = [];
	/** @type {Set<LocalMember>} */
	const staleLists = new Set();
	// The last change that local members were told about. Changes are linked,
	// so a roster read finds those that arrived while it was open, and nothing
	// keeps the ones before the oldest open read.
	/** @type {{ event: string, id: unknown, role: unknown, next: any }} */
	let lastChange = { event: '', id: null, role: null, next: null };
	let changedAt = 0;
	// Members who left although the roster may still hold them, with the time
	// this was noticed. Ids are never reused, and nothing refreshes the entry,
	// so it is gone after memberTtl.
	/** @type {Map<string, number>} */
	const goneMembers = new Map();
	// Members of each role added and removed by all events so far. Every client
	// here applies the same events, so what it shows is `shown` of its last list
	// plus these.
	/** @type {Record<string, number>} */
	const changesByRole = { member: 0, admin: 0, viewer: 0 };
	const ROLES = Object.keys(changesByRole);
	// No list of a client here has a smaller `shown`.
	/** @type {Record<string, number>} */
	const fewestShown = { member: Infinity, admin: Infinity, viewer: Infinity };
	// Has every list checked, whenever it was read.
	const ALL_LISTS = Object.freeze({ id: null, from: 0, age: 0 });
	/** @type {any} */
	let listTimer = null;
	/** @type {any} */
	let checkTimer = null;

	/** Leave this member out of every list, even if the roster still holds it. */
	function forgetMember(memberId) {
		const now = monotonicNow();
		goneMembers.delete(memberId);
		goneMembers.set(memberId, now);
		for (const [id, since] of goneMembers) {
			if (now - since <= memberTtlMs && goneMembers.size <= MAX_GROUPS_LOCAL_MEMBERS) break;
			goneMembers.delete(id);
		}
	}

	function dropOldLists(now) {
		while (recentLists.length > 0 && now - recentLists[0].sentAt > LIST_SETTLE_MS) recentLists.shift();
	}

	/** Record a join or leave event that local members have just received. */
	function noteChange(event, id, role, at) {
		changedAt = monotonicNow();
		lastChange = lastChange.next = { event, id, role, next: null };
		if (Object.hasOwn(changesByRole, role)) {
			changesByRole[role] += event === EVENTS.JOIN ? 1 : -1;
			// A client that shows nobody with this role ignores the leave.
			if (event === EVENTS.LEAVE && fewestShown[role] + changesByRole[role] < 0) {
				fewestShown[role] = Infinity;
				for (const { list } of localMembers.values()) {
					if (list === null) continue;
					list.shown[role] = Math.max(list.shown[role], -changesByRole[role]);
					fewestShown[role] = Math.min(fewestShown[role], list.shown[role]);
				}
			}
		}
		dropOldLists(changedAt);
		const timed = Number.isFinite(at);
		// Without a time the removal was not confirmed: the roster may still
		// hold the member. An event of an older release has no id either.
		if (!timed && event === EVENTS.LEAVE && typeof id === 'string') forgetMember(id);
		for (let i = recentLists.length - 1; i >= 0 && !(timed && recentLists[i].readAt < at); i--) staleLists.add(recentLists[i].entry);
		if (staleLists.size > 0) scheduleLists(changedAt);
	}

	/**
	 * Describe roster entries that are gone although no event named them: a
	 * join was undone before it was announced. Such a seat can be in a list that
	 * was read meanwhile, and its clients would keep it for good. `from` is the
	 * roster time of the join if it is known, and `age` the time since the join
	 * was sent. The time of the removal is left out: a roster read just before it
	 * can be stamped just after it.
	 * @param {Seat[]} seats
	 */
	function seatsGone(seats) {
		/** @type {number | undefined} */
		let from = Infinity;
		let sentAt = Infinity;
		for (const seat of seats) {
			from = seat.from === undefined || from === undefined ? undefined : Math.min(from, seat.from);
			sentAt = Math.min(sentAt, seat.sentAt);
		}
		return { id: seats.length === 1 ? seats[0].id : null, from, age: monotonicNow() - sentAt };
	}

	/** Correct the lists that can hold a seat described by seatsGone. No client gets an event for it. */
	function noteSeatsGone({ id, from, age }) {
		if (isClosed) return;
		if (from === 0) { checkLists(); return; }
		changedAt = monotonicNow();
		lastChange = lastChange.next = { event: EVENTS.LEAVE, id, role: null, next: null };
		// Without its roster time, go by when the lists were sent, with room for the way here.
		const since = changedAt - age - LIST_SETTLE_MS;
		for (const { list } of localMembers.values()) {
			if (list !== null && (from === undefined ? list.sentAt >= since : list.readAt >= from)) staleLists.add(list.entry);
		}
		if (staleLists.size > 0) scheduleLists(changedAt);
	}

	/**
	 * Check every list against the roster. After an outage the roster can lack
	 * members until each instance has written its own back, so wait for a
	 * heartbeat of all of them.
	 */
	function checkLists() {
		if (destroyed || checkTimer !== null) return;
		checkTimer = setTimer(() => {
			checkTimer = null;
			if (isClosed) return;
			for (const entry of localMembers.values()) if (entry.list !== null) staleLists.add(entry);
			if (staleLists.size > 0) scheduleLists(monotonicNow());
		}, beatIntervalMs + 1000);
		checkTimer.unref?.();
	}

	/**
	 * Tell the peers about it. They filter by role, and no member has an empty
	 * one, so releases that do not know `gone` deliver nothing.
	 */
	function publishSeatsGone(gone) {
		if (isClosed) return;
		publishEvent(EVENTS.ROLE_FILTERED, { event: EVENTS.LEAVE, role: '' }, { gone }).catch(() => { listsInDoubt = true; });
	}

	/** The time of the server that holds the roster. Only a Cluster has to be asked for it by key. */
	async function redisNow() {
		if (isCluster(redis)) return Number(await evalCached(redis, READ_REDIS_NOW, 1, membersKey));
		const [seconds, microseconds] = await redis.time();
		return Number(seconds) * 1000 + Math.floor(Number(microseconds) / 1000);
	}

	/** Read the roster. `roles` has every change up to `since`. */
	async function readRoster() {
		const since = lastChange;
		const [entries, readAt] = await inOneWrite(redis, () => Promise.all([redis.hgetall(membersKey), redisNow()]));
		/** @type {Map<string, string>} */
		const roles = new Map();
		for (const [id, raw] of Object.entries(entries)) {
			try {
				const parsed = JSON.parse(raw);
				if (parsed.ts && (readAt - parsed.ts) <= memberTtlMs) roles.set(id, parsed.role);
			} catch { /* skip corrupted */ }
		}
		return { roles, readAt, since, unknown: false };
	}

	/**
	 * Send the roster that was read, with the changes since, to these members.
	 * With `unlessShown` a client that already shows as many of each role gets
	 * none. Its list still counts as read now: an event on its way can belong to
	 * another member than the one that made the numbers equal.
	 */
	function sendLists(members, read, unlessShown = false) {
		const { roles, readAt } = read;
		while (read.since.next !== null) {
			const change = read.since = read.since.next;
			if (typeof change.id !== 'string') read.unknown = true;
			else if (change.event === EVENTS.JOIN) roles.set(change.id, change.role);
			else roles.delete(change.id);
		}
		for (const id of goneMembers.keys()) roles.delete(id);
		const list = Array.from(roles.values(), (role) => ({ role }));
		/** @type {Record<string, number>} */
		const shown = {};
		for (const role of ROLES) shown[role] = -changesByRole[role];
		for (const { role } of list) if (Object.hasOwn(shown, role)) shown[role]++;
		for (const role of ROLES) fewestShown[role] = Math.min(fewestShown[role], shown[role]);
		const sentAt = monotonicNow();
		// Reads can finish in another order than they started.
		let at = recentLists.length;
		while (at > 0 && recentLists[at - 1].readAt > readAt) at--;
		const later = recentLists.splice(at);
		const nowShown = (entry) => {
			entry.list = { entry, readAt, sentAt, shown };
			recentLists.push(entry.list);
			if (read.unknown) staleLists.add(entry);
		};
		const due = [];
		for (const entry of members) {
			if (unlessShown && !read.unknown && entry.list !== null && ROLES.every((role) => entry.list.shown[role] === shown[role])) nowShown(entry);
			else due.push(entry);
		}
		if (due.length > 1 && due.length * 2 > localMembers.size) {
			// One frame for everybody is encoded once. It is right for the others as
			// well, and a join that is still running sends its own list behind it.
			for (const entry of localMembers.values()) nowShown(entry);
			try {
				due[0].platform.publish(internalTopic, EVENTS.MEMBERS, list, FRAME_OPTIONS);
			} catch { /* platform torn down */ }
			due.length = 0;
		}
		let sent = 0;
		while (sent < due.length && (sent === 0 || monotonicNow() - sentAt < LIST_TURN_MS)) {
			const entry = due[sent++];
			nowShown(entry);
			try {
				entry.platform.send(entry.ws, internalTopic, EVENTS.MEMBERS, list);
			} catch {
				// ws closed after subscribe
			}
		}
		for (const other of later) recentLists.push(other);
		if (read.unknown) scheduleLists(sentAt);
		if (sent < due.length) {
			setTimer(() => {
				if (!destroyed && !isClosed) sendLists(due.slice(sent).filter((entry) => localMembers.get(entry.ws) === entry), read, unlessShown);
			}, 0).unref?.();
		}
	}

	function scheduleLists(since, delay = LIST_QUIET_MS) {
		if (listTimer !== null || destroyed) return;
		listTimer = setTimer(async () => {
			listTimer = null;
			const now = monotonicNow();
			for (const entry of staleLists) if (localMembers.get(entry.ws) !== entry) staleLists.delete(entry);
			if (staleLists.size === 0) return;
			if (now - changedAt < LIST_QUIET_MS && now - since < LIST_MAX_WAIT_MS) { scheduleLists(since); return; }
			let read = null;
			if (!b || b.isHealthy) {
				try { read = await readRoster(); } catch { /* the heartbeat reports a Redis failure */ }
			}
			if (destroyed || isClosed) return;
			if (read === null) { scheduleLists(now, beatIntervalMs); return; }
			const members = [...staleLists].filter((entry) => localMembers.get(entry.ws) === entry);
			staleLists.clear();
			sendLists(members, read, true);
		}, delay);
		listTimer.unref?.();
	}
	let isClosed = false;

	// Members who asked for the list although they have one: a store that is
	// mounted again starts empty. One roster read serves all who ask meanwhile.
	/** @type {Set<LocalMember>} */
	const listRequests = new Set();
	async function sendListAgain(entry) {
		const reading = listRequests.size > 0;
		listRequests.add(entry);
		if (reading) return;
		let read = null;
		if (!b || b.isHealthy) {
			try { read = await readRoster(); } catch { /* the heartbeat reports a Redis failure */ }
		}
		const members = [...listRequests].filter((member) => localMembers.get(member.ws) === member);
		listRequests.clear();
		if (destroyed || isClosed) return;
		if (read !== null) { sendLists(members, read); return; }
		for (const member of members) {
			// Its client shows nothing until it gets one.
			member.list = null;
			staleLists.add(member);
		}
		scheduleLists(monotonicNow(), beatIntervalMs);
	}

	/**
	 * Resolve true once `promise` settles, or false after `ms`, whichever is
	 * first. Never rejects.
	 * @param {Promise<unknown>} promise
	 * @param {number} ms
	 * @returns {Promise<boolean>}
	 */
	function settlesWithin(promise, ms) {
		/** @type {any} */
		let timer;
		const limit = new Promise((resolve) => { timer = setTimer(() => resolve(false), ms); });
		const settled = promise.then(() => true, () => true);
		return Promise.race([settled, limit]).finally(() => clearTimer(timer));
	}

	let pendingMeta = null;
	let metaInitError = null;
	// A shallow copy, as the in-memory plugin takes it. An empty one writes
	// nothing: HMSET without a field is a Redis error.
	const initialMeta = options.meta ? { ...options.meta } : null;
	const hasInitialMeta = initialMeta !== null && Object.keys(initialMeta).length > 0;
	const joinKeys = [membersKey, closedKey, expKey, ...(hasInitialMeta ? [metaKey] : [])];
	if (hasInitialMeta) {
		pendingMeta = redis.hmset(metaKey, initialMeta)
			.then(() => { pendingMeta = null; })
			.catch((err) => {
				pendingMeta = null;
				metaInitError = err;
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.GROUPS_META_INITIALIZE, { error: err, attributes: { group: name } });
			});
	}

	// Heartbeat: refresh timestamps on local member entries and
	// remove stale entries from crashed instances. The cleanup script rides the
	// pipeline as a CACHED command (registered before the first pipeline is
	// built, so every batch carries the SHA-backed name, not the script body -
	// this was the one remaining per-call full-script eval on a hot cadence).
	const cleanupCmd = evalCachedName(redis, GROUP_CLEANUP_SCRIPT);
	const heartbeatCmd = evalCachedName(redis, HEARTBEAT_SCRIPT);
	// Group failures name the group. A group owns its own subscriber
	// connection and heartbeat timer, so its name identifies a long-lived
	// deployment resource, like a channel name, and it is already a metric
	// label; a topic is not reported that way.
	let heartbeatFailing = false;
	const heartbeatTimer = setIntervalTimer(() => {
		if (b && !b.isHealthy) return;
		// Retry a close whose authoritative flag was unreadable when its bus
		// event arrived, so a Redis blip delays the local close instead of
		// losing it (this instance would otherwise keep its members
		// subscribed and keep re-adding them to the roster below).
		if (closeVerifyPending && subscribedPlatform) {
			const platform = subscribedPlatform;
			const data = pendingCloseData;
			eventChain = eventChain
				.then(() => verifyAndLatchClose(platform, data))
				.catch(() => { /* retried on the next beat */ });
		}
		const beatAt = monotonicNow();
		dropOldLists(beatAt);
		const pipe = redis.pipeline();
		let writes = 0;
		if (localMembers.size > 0) {
			const hsetArgs = [];
			for (const [, entry] of localMembers) {
				const memberData = JSON.stringify({ role: entry.role, instanceId });
				hsetArgs.push(entry.memberId, memberData);
			}
			for (let i = 0; i < hsetArgs.length; i += 512) {
				pipe[heartbeatCmd](2, membersKey, expKey, ...hsetArgs.slice(i, i + 512));
				writes++;
			}
		}
		/** @type {string[]} */
		const removals = [...pendingRemovals.keys()];
		let cleanup = writes;
		for (let i = 0; i < removals.length; i += 512) {
			const chunk = removals.slice(i, i + 512);
			pipe.hdel(membersKey, ...chunk);
			pipe.zrem(expKey, ...chunk);
			cleanup += 2;
		}
		pipe[cleanupCmd](2, membersKey, expKey, memberTtlMs);
		// Refresh the key-level TTL so the roster and meta persist while this
		// instance holds the group open, and expire once every instance stops.
		pipe.pexpire(membersKey, keyExpiryMs);
		pipe.pexpire(expKey, keyExpiryMs);
		pipe.pexpire(metaKey, keyExpiryMs);
		// A beat fails when exec() rejects or when any command in it failed
		// (exec() resolves with READONLY, OOM or NOPERM as per-command entries).
		const beatFailed = (err) => {
			// It can have removed expired entries, with its answer lost.
			listsInDoubt = true;
			// One report per failure streak; the next successful beat re-arms it.
			if (!err || heartbeatFailing) return;
			heartbeatFailing = true;
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.GROUPS_HEARTBEAT, { error: err, attributes: { group: name } });
		};
		const sent = pipe.exec().then((results) => {
			// At once: the answers of several can arrive together.
			beatsInFlight.delete(sent);
			const err = firstCommandError(results);
			if (err) beatFailed(err);
			else {
				heartbeatFailing = false;
				const now = monotonicNow();
				// Entries this heartbeat had to add, or that had expired before it, and
				// entries of an instance that is gone.
				if (writes > 0 && now - lastBeatAt > memberTtlMs) listsInDoubt = true;
				for (let i = 0; i < writes; i++) if (results[i][1] > 0) listsInDoubt = true;
				if (results[cleanup][1] > 0) listsInDoubt = true;
				lastBeatAt = beatAt;
				// An older heartbeat still unanswered can write a member back after
				// this one removed it. Then the next one removes it again.
				let overtaken = false;
				for (const at of beatsInFlight.values()) if (at < beatAt && beatAt - at < memberTtlMs) overtaken = true;
				const seats = [];
				for (const memberId of removals) {
					const removal = pendingRemovals.get(memberId);
					if (!removal) continue;
					if (!overtaken) pendingRemovals.delete(memberId);
					const { seat, leave } = removal;
					removal.leave = null;
					// The peers know a repeated leave for memberTtl.
					if (leave && now - seat.sentAt < memberTtlMs - beatIntervalMs) {
						publishEvent(EVENTS.LEAVE, leave, { id: memberId }).catch(() => { listsInDoubt = true; });
					} else if (leave) listsInDoubt = true;
					else if (!overtaken || !removal.told) seats.push(seat);
					removal.told = true;
				}
				if (seats.length > 0) seatsRemoved(seats);
				if (listsInDoubt) {
					listsInDoubt = false;
					publishSeatsGone(ALL_LISTS);
					checkLists();
				}
			}
		}, beatFailed);
		beatsInFlight.set(sent, beatAt);
		const settled = () => { beatsInFlight.delete(sent); };
		sent.then(settled, settled);
	}, beatIntervalMs);
	if (heartbeatTimer.unref) heartbeatTimer.unref();

	// Subscriber for cross-instance events
	/** @type {import('ioredis').Redis | null} */
	let subscriber = null;
	/** @type {import('ioredis').Redis | null} */
	let connectingSubscriber = null;
	/** @type {Promise<void> | null} */
	let subscriberPromise = null;
	/** @type {import('#adapter').Platform | null} */
	let subscribedPlatform = null;

	// Inbound events are applied strictly in arrival order through this
	// chain. CLOSE must consult Redis before it may latch, and without the
	// chain that await would let events published after the close overtake
	// it and reach members the close had already removed.
	let eventChain = Promise.resolve();

	// Set when a CLOSE arrived but its authoritative flag could not be read.
	// Latching an unverifiable close would let a forged bus event brick the
	// group; dropping it would lose a real close forever. So it is held and
	// retried on the heartbeat until Redis answers one way or the other.
	let closeVerifyPending = false;
	let pendingCloseData = null;

	// Set by destroy(). Every await in the close path is a window in which the
	// group can be torn down underneath it, and the platform reference these
	// handlers carry was captured before that happened.
	let destroyed = false;

	// CLOSE coalescing state (see verifyCloseCoalesced). `closeQueued` means a
	// verification is on the chain or running; `closeVerifyStarted` means it
	// has begun its read, so a newly arrived CLOSE needs a follow-up rather
	// than being folded into it.
	let closeQueued = false;
	let closeVerifyStarted = false;
	let closeArrivedDuringVerify = false;
	let coalescedCloseData = null;

	function applyClose(platform, data) {
		// `platform` was captured at dispatch, so nulling `subscribedPlatform`
		// in destroy() does not reach it - an event already on the chain, or
		// one sitting behind the flag read below, still arrives here with a
		// live reference and publishes to a torn-down group. The old handler
		// was synchronous and could not be caught out this way; making the
		// close path async is what opened it.
		if (destroyed) return;
		isClosed = true;
		closeVerifyPending = false;
		try {
			platform?.publish(internalTopic, EVENTS.CLOSE, data, FRAME_OPTIONS);
		} catch { /* platform torn down mid-close */ }
		for (const [ws] of localMembers) {
			removeWsSubscription(ws, internalTopic);
		}
		localMembers.clear();
		pendingRemovals.clear();
		if (onClose) onClose();
	}

	/**
	 * CLOSE is authoritative in Redis, not on the bus. The closing instance
	 * sets the flag BEFORE it publishes, so a real close verifies and a
	 * bus-only forgery finds the flag unset and is dropped.
	 * @param {any} platform
	 * @param {any} data
	 */
	async function verifyAndLatchClose(platform, data) {
		if (destroyed) return;
		// The queued CLOSE is now reading, so a CLOSE arriving from here on
		// cannot be folded into it - see the coalescing rule in the subscriber.
		closeVerifyStarted = true;
		if (isClosed) {
			// Already closed by another route (a local close, or a join that
			// found the flag set). Clear the pending retry, or the heartbeat
			// re-enqueues this no-op onto the event chain forever and pins
			// the payload it captured.
			closeVerifyPending = false;
			pendingCloseData = null;
			return;
		}
		let flag;
		try {
			flag = await redis.get(closedKey);
		} catch {
			// Unverifiable: hold it for the heartbeat to retry.
			closeVerifyPending = true;
			pendingCloseData = data;
			return;
		}
		// Re-checked AFTER the await: destroy() can land while this read is in
		// flight, and everything below it publishes or invokes onClose.
		if (destroyed) return;
		closeVerifyPending = false;
		if (flag !== '1' || isClosed) return;
		applyClose(platform, data);
	}

	/**
	 * Verify a CLOSE, then honour any CLOSE that arrived while it ran.
	 *
	 * Every inbound CLOSE used to cost its own `GET` on the serialized event
	 * chain, so a burst of forged ones held the chain for a round trip each -
	 * 50 of them delayed a legitimate event by 3.07s. They cannot simply be
	 * dropped: the flag is authoritative and a real close published during the
	 * burst has to latch. Coalescing to at most one FOLLOW-UP verification is
	 * what makes both true. The follow-up's read happens strictly after the
	 * arrival of every CLOSE it stands in for, so it observes at least what
	 * each of them would have, and a burst of any size costs two reads rather
	 * than N.
	 * @param {any} platform
	 * @param {any} data
	 */
	async function verifyCloseCoalesced(platform, data) {
		await verifyAndLatchClose(platform, data);
		while (closeArrivedDuringVerify && !isClosed && !destroyed) {
			closeArrivedDuringVerify = false;
			const followUp = coalescedCloseData;
			closeVerifyStarted = false;
			await verifyAndLatchClose(platform, followUp);
		}
		closeVerifyStarted = false;
		closeQueued = false;
	}

	/**
	 * @param {any} platform - Captured at dispatch: `subscribedPlatform` can
	 *   be nulled by destroy() while this sits behind an await.
	 * @param {any} parsed
	 */
	async function applyEvent(platform, parsed) {
		// Events queued before destroy() are still on the chain, holding the
		// platform they captured.
		if (destroyed) return;
		if (parsed.event === EVENTS.ROLE_FILTERED) {
			const { event, data, role } = parsed.data ?? {};
			if (role === '' && parsed.gone !== null && typeof parsed.gone === 'object') {
				noteSeatsGone(parsed.gone);
				return;
			}
			if (typeof event !== 'string' || !isFramableTopic(event) || typeof role !== 'string') return;
			const targets = [];
			for (const [ws, entry] of localMembers) {
				if (entry.role === role) targets.push(ws);
			}
			for (let i = 0; i < targets.length; i++) {
				if (destroyed || isClosed) break;
				const ws = targets[i];
				const current = localMembers.get(ws);
				if (!current || current.role !== role) continue;
				try {
					platform.send(ws, internalTopic, event, data);
				} catch {
					// One failing or closed socket must not abort delivery to remaining local members.
				}
			}
			return;
		}
		if (parsed.event === EVENTS.CLOSE) {
			await verifyCloseCoalesced(platform, parsed.data);
			return;
		}
		// A leave whose removal was not confirmed can come twice, see pendingRemovals.
		if (parsed.event === EVENTS.LEAVE && parsed.at === undefined && goneMembers.has(parsed.id)) return;
		platform.publish(internalTopic, parsed.event, parsed.data, FRAME_OPTIONS);
		if (parsed.event === EVENTS.JOIN || parsed.event === EVENTS.LEAVE) noteChange(parsed.event, parsed.id, parsed.data?.role, parsed.at);
	}

	async function ensureSubscriber(platform) {
		if (destroyed) return;
		subscribedPlatform = platform;
		if (subscriber) return;
		if (subscriberPromise) return subscriberPromise;
		const release = guardBreaker(b);
		let sub;
		try {
			sub = openSubscriber(client, 'groups');
		} catch (err) {
			admittedBreaker(b, release)?.failure(err);
			throw err;
		}
		connectingSubscriber = sub;
		sub.on('error', (err) => {
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.GROUPS_SUBSCRIBER, { error: err, attributes: { group: name } });
		});
		// The events of the time without a subscription are gone, a close as well.
		sub.on(SUBSCRIBER_RESTORED, () => {
			if (subscriber !== sub || destroyed || isClosed) return;
			checkLists();
			eventChain = eventChain
				.then(() => verifyAndLatchClose(subscribedPlatform, null))
				.catch(() => { /* one bad event must not break the chain */ });
		});
		sub.on('message', (ch, message) => {
			if (ch !== eventChannel) return;
			if (!busValidator.acceptRaw(message)) return;
			let parsed;
			try {
				parsed = JSON.parse(message);
			} catch {
				return; // malformed
			}
			if (!parsed || typeof parsed !== 'object' || typeof parsed.event !== 'string') return;
			if (parsed.instanceId === instanceId) return;
			if (destroyed) return;
			const activePlatform = subscribedPlatform;
			if (!activePlatform) return;
			if (parsed.event === EVENTS.CLOSE) {
				// Fold into the verification already queued or running rather
				// than adding another round trip to the chain. If it has not
				// started reading, its own read still happens after this
				// message arrived and covers it; if it has, the loop in
				// verifyCloseCoalesced schedules exactly one follow-up.
				if (closeQueued) {
					coalescedCloseData = parsed.data;
					if (closeVerifyStarted) closeArrivedDuringVerify = true;
					return;
				}
				closeQueued = true;
				closeVerifyStarted = false;
				closeArrivedDuringVerify = false;
			}
			eventChain = eventChain
				.then(() => applyEvent(activePlatform, parsed))
				.catch(() => { /* one bad event must not break the chain */ });
		});
		let settled = false;
		let pending;
		pending = (async () => {
			try {
				await sub.subscribe(eventChannel);
				if (destroyed) {
					closeConnection(sub);
					release();
					return;
				}
				subscriber = sub;
				admittedBreaker(b, release)?.success();
			} catch (err) {
				closeConnection(sub);
				if (destroyed) {
					release();
					return;
				}
				admittedBreaker(b, release)?.failure(err);
				throw err;
			} finally {
				settled = true;
				if (connectingSubscriber === sub) connectingSubscriber = null;
				if (subscriberPromise === pending) subscriberPromise = null;
			}
		})();
		if (!settled) subscriberPromise = pending;
		return pending;
	}

	/**
	 * Hold outbound events to the bound every peer enforces on the way in.
	 * Called BEFORE any local fan-out, so an oversized payload fails the
	 * caller outright instead of reaching local members and silently no
	 * remote instance - a split-brain the sender is the only side that can
	 * detect.
	 * @param {string} event
	 * @param {any} data
	 * @param {{ id: string, at: number | undefined } | { gone: object }} [change] - the member and roster time of a join or leave, or seats that are gone
	 * @returns {string} The encoded envelope.
	 */
	function encodeEvent(event, data, change) {
		const msg = JSON.stringify({ instanceId, event, data, ...change });
		if (Buffer.byteLength(msg) > maxEnvelopeBytes) {
			throw new Error(
				`groups: "${event}" envelope exceeds maxEnvelopeBytes (${maxEnvelopeBytes} bytes); ` +
				'every peer instance would drop it on receipt'
			);
		}
		return msg;
	}

	/** Publish an envelope already encoded (and therefore already bounded). */
	async function publishRaw(raw) {
		await (publishSlot === null
			? redis.publish(eventChannel, raw)
			: redis.sendCommand(new TopicPublish(eventChannel, raw, publishSlot)));
	}

	async function publishEvent(event, data, change) {
		await publishRaw(encodeEvent(event, data, change));
	}

	/**
	 * Queue a roster field for the heartbeat to remove. Bounded like the local
	 * roster; past the bound the oldest is dropped and left to the cleanup pass.
	 * @param {Seat} seat
	 */
	function queueRemoval(seat) {
		forgetMember(seat.id);
		pendingRemovals.delete(seat.id);
		pendingRemovals.set(seat.id, { seat, leave: null, told: false });
		while (pendingRemovals.size > MAX_GROUPS_LOCAL_MEMBERS) {
			pendingRemovals.delete(pendingRemovals.keys().next().value);
			listsInDoubt = true;
		}
	}

	/**
	 * Wait for the heartbeats already sent, so none of them can write back an
	 * entry that is removed next. Resolves false if one is still unanswered one
	 * interval after it was sent.
	 */
	async function beatsAnswered() {
		const remaining = beatIntervalMs - (monotonicNow() - Math.min(...beatsInFlight.values()));
		return remaining > 0 && settlesWithin(Promise.allSettled([...beatsInFlight.keys()]), remaining);
	}

	/**
	 * Remove a member's roster field. Never throws: a removal that cannot be
	 * sent or fails is queued for the heartbeat. A failure is ambiguous (the
	 * HDEL may have applied and only its reply been lost), and retrying an
	 * HDEL is harmless either way.
	 * @param {string} memberId
	 * @returns {Promise<[count: number, at: number] | null>}
	 */
	async function removeMember(memberId) {
		let release;
		try { release = guardBreaker(b); } catch {
			queueRemoval(seatOf(memberId));
			return null;
		}
		if (beatsInFlight.size > 0 && !(await beatsAnswered())) {
			release();
			queueRemoval(seatOf(memberId));
			return null;
		}
		try {
			const removed = await evalCached(redis, LEAVE_SCRIPT, 2, membersKey, expKey, memberId, memberTtlMs);
			if (removed[2] > 0) listsInDoubt = true;
			admittedBreaker(b, release)?.success();
			return removed;
		} catch (err) {
			admittedBreaker(b, release)?.failure(err);
			listsInDoubt = true;
			queueRemoval(seatOf(memberId));
			return null;
		}
	}

	/**
	 * End a local membership. The local teardown runs first and always: the
	 * ws stops being a member here whether or not Redis answers, so no beat
	 * writes it back and no reference to it is kept.
	 * @param {any} ws
	 * @param {{ role: GroupRole, memberId: string }} entry
	 * @param {import('#adapter').Platform} platform
	 */
	async function runLeave(ws, entry, platform) {
		// During a role change it already ended here, and a newer join can be the member.
		if (localMembers.get(ws) === entry) {
			localMembers.delete(ws);
			removeWsSubscription(ws, internalTopic);
		}

		const removed = await removeMember(entry.memberId);

		mGroupLeaves?.inc({ group: metricGroup });
		await announceLeave(ws, entry, removed, platform);
	}

	/** Tell this instance, its peers and onLeave that an announced member is gone. */
	async function announceLeave(ws, { role, memberId }, removed, platform) {
		const leavePayload = { role, count: removed?.[0] ?? localMembers.size };
		const change = { id: memberId, at: removed?.[1] };
		platform.publish(internalTopic, EVENTS.LEAVE, leavePayload, FRAME_OPTIONS);
		noteChange(EVENTS.LEAVE, change.id, role, change.at);
		await publishEvent(EVENTS.LEAVE, leavePayload, change).catch(() => {
			const removal = pendingRemovals.get(memberId);
			if (removal) removal.leave = leavePayload;
			else listsInDoubt = true;
		});

		if (onLeave) onLeave(ws, role);
	}

	/**
	 * Undo the roster write of a join that did not complete. Skips the breaker:
	 * destroy() may already have stopped the heartbeat that retries a refused
	 * removal.
	 * @param {Seat} seat
	 * @param {boolean} [announced] - whether a join event named the member
	 * @returns {Promise<[count: number, at: number] | null>} members left in the roster and its time, null if unknown
	 */
	async function rollbackMemberBestEffort(seat, waitBeats = false, announced = false) {
		const beatTimedOut = waitBeats && beatsInFlight.size > 0 && !(await beatsAnswered());
		let removed = null;
		try {
			removed = await evalCached(redis, LEAVE_SCRIPT, 2, membersKey, expKey, seat.id, memberTtlMs);
			if (removed[2] > 0) listsInDoubt = true;
		} catch { listsInDoubt = true; /* queued below */ }
		if (removed !== null && !announced) seatsRemoved([seat]);
		if ((removed === null || beatTimedOut) && !destroyed) queueRemoval(seat);
		return removed;
	}

	/** Seats no join event named were removed from the roster. */
	function seatsRemoved(seats) {
		const gone = seatsGone(seats);
		noteSeatsGone(gone);
		publishSeatsGone(gone);
	}

	/** @returns {Seat} */
	function seatOf(id) {
		return { id, from: undefined, sentAt: monotonicNow() };
	}

	function newSeat() {
		return seatOf(instanceId + ':' + (++memberCounter));
	}

	/**
	 * Write a member into the roster, in the place of `replaced` if given.
	 * @param {Seat} seat
	 * @param {GroupRole} role
	 * @param {number} max
	 * @param {string[]} replaced - at most one member id
	 */
	async function takeSeat(seat, role, max, ...replaced) {
		let sent = false;
		try {
			const result = await withBreaker(b, () => {
				sent = true;
				return evalCached(redis,
					JOIN_SCRIPT, joinKeys.length, ...joinKeys,
					max, seat.id, JSON.stringify({ role, instanceId }), memberTtlMs, keyExpiryMs, ...replaced
				);
			});
			if (result[3] > 0) listsInDoubt = true;
			if (result[0] !== -1) stored = result[0] === 1 ? result[1] : max;
			return result;
		} catch (err) {
			// Redis may have run the script and only its reply been lost, or it
			// may run the script once it answers again. Free the seat.
			if (sent) {
				listsInDoubt = true;
				if (destroyed) await rollbackMemberBestEffort(seat);
				else queueRemoval(seat);
			}
			throw err;
		}
	}

	/**
	 * Give a member another role. The roster entry is replaced by one with a new
	 * id, so a failure is undone like that of a join: the next heartbeat writes
	 * the old entry back and frees the new one.
	 * @param {LocalMember} entry
	 * @param {GroupRole} role
	 * @param {import('#adapter').Platform} platform
	 * @param {() => boolean} cancelled
	 */
	async function changeRole(entry, role, platform, cancelled) {
		if (beatsInFlight.size > 0) await beatsAnswered();
		if (cancelled()) return false;
		// One still unanswered can write the old entry back. The next one then frees
		// it like a seat, because a server can join in too late for the leave event.
		const answered = beatsInFlight.size === 0;
		const { role: was, memberId } = entry;
		const seat = newSeat();
		// From here on a heartbeat names the new entry.
		entry.role = role;
		entry.memberId = seat.id;
		let result = null;
		try {
			result = await takeSeat(seat, role, 999999999, memberId);
		} finally {
			if (result === null || result[0] !== 1) {
				entry.role = was;
				entry.memberId = memberId;
			}
		}
		// The close event ends the membership.
		if (result[0] !== 1) return false;
		if (!answered) queueRemoval({ ...seat, id: memberId });
		if (isClosed) return false;
		const at = Number(result[2]);
		await Promise.all([
			{ event: EVENTS.LEAVE, role: was, change: { id: memberId, at: answered ? at : undefined } },
			{ event: EVENTS.JOIN, role, change: { id: seat.id, at } }
		].map(({ event, role, change }) => {
			const payload = { role, count: result[1] };
			platform.publish(internalTopic, event, payload, FRAME_OPTIONS);
			noteChange(event, change.id, role, change.at);
			return publishEvent(event, payload, change).catch(() => { listsInDoubt = true; });
		}));
		return !cancelled();
	}

	/** Make a membership server code's: the page's subscription no longer ends it. */
	function claimForServer(entry, platform) {
		entry.forPage = false;
		addWsSubscription(entry.ws, internalTopic, platform);
	}

	/**
	 * @param {LocalMember | undefined} held - the membership whose role changes
	 */
	async function runJoin(ws, platform, role, forPage, enterEpoch, held) {
		const cancelled = () => destroyed || isClosed || joinEpoch(ws, forPage) !== enterEpoch;
		if (cancelled()) return false;

		// As in the in-memory groups plugin, a full group refuses before
		// onJoin runs, and onFull receives the role the caller asked for.
		// Without onJoin the JOIN script's refusal has the same outcome, so
		// only a capped group with onJoin pays for this: one HLEN per join.
		// The hash also
		// holds stale entries, so HLEN never undercounts the live members:
		// below the cap it proves there is room. Only when the stored
		// entries reach the cap does GROUP_COUNT_SCRIPT (a ZCOUNT on the
		// expiry index that reads only the entries scored past the cutoff,
		// falling back to a hash scan when the index cannot be trusted)
		// decide. Joins only, never messages.
		const requestedRole = role;
		if (!held && onJoin && Number.isFinite(maxMembers)) {
			const stored = await withBreaker(b, () => redis.hlen(membersKey));
			if (cancelled()) return false;
			const live = Number(stored) < maxMembers
				? Number(stored)
				: await withBreaker(b, () => evalCached(redis, GROUP_COUNT_SCRIPT, 2, membersKey, expKey, memberTtlMs));
			if (cancelled()) return false;
			if (Number(live) >= maxMembers) {
				mRejected?.inc({ group: metricGroup });
				if (onFull) onFull(ws, requestedRole);
				return false;
			}
		}

		if (onJoin) {
			const decision = onJoin(ws, role);
			if (decision === false) return false;
			if (VALID_ROLES.has(decision)) {
				role = decision;
			} else if (typeof decision === 'string') {
				throw new Error(`group: onJoin returned invalid role (${describeKind(decision)})`);
			} else if (decision && typeof decision.then === 'function') {
				void Promise.resolve(decision).catch((err) => {
					emitRegisteredFailure(EXTENSIONS_ERROR_IDS.GROUPS_JOIN_HOOK, { error: err, attributes: { group: name } });
				});
				throw new Error('group: onJoin must be synchronous');
			}
			if (cancelled()) return false;
		}
		if (held) {
			claimForServer(held, platform);
			return held.role === role || changeRole(held, role, platform, cancelled);
		}

		await ensureSubscriber(platform);
		if (cancelled()) return false;

		const seat = newSeat(), memberId = seat.id;
		const max = Number.isFinite(maxMembers) ? maxMembers : 999999999;
		// The roster is read right behind the join, unless that is likely to be
		// refused or a replica could answer without it.
		const ahead = stored < max && (!b || b.isHealthy) && !usesReplicaReads(redis);
		const [taken, reading] = inOneWrite(redis, () => [takeSeat(seat, role, max), ahead ? readRoster() : null]);
		reading?.catch(() => { /* awaited below */ });
		const result = await taken;
		if (result[0] === -1) {
			isClosed = true;
			return false;
		}
		if (result[0] === 0) {
			if (cancelled()) return false;
			// The JOIN script's atomic check is the final word: a concurrent
			// join can fill the group between the count above and this
			// script. That race and the per-instance member cap below are
			// the only cases where onJoin ran for a join that ends full.
			mRejected?.inc({ group: metricGroup });
			if (onFull) onFull(ws, requestedRole);
			return false;
		}
		seat.from = Number(result[2]);
		if (cancelled()) {
			await rollbackMemberBestEffort(seat);
			return false;
		}

		// Per-instance cap on local member count. Roll back the Redis entry
		// BEFORE invoking onFull so a throwing callback cannot orphan Redis.
		if (!localMembers.has(ws) && localMembers.size >= MAX_GROUPS_LOCAL_MEMBERS) {
			await rollbackMemberBestEffort(seat);
			mRejected?.inc({ group: metricGroup });
			if (onFull) onFull(ws, requestedRole);
			return false;
		}

		const entry = { ws, platform, role, memberId, joining: true, forPage, list: null };
		localMembers.set(ws, entry);

		try {
			if (!addWsSubscription(ws, internalTopic, platform)) throw operationError('SUBSCRIBE_DENIED', 'group subscription refused');
		} catch {
			localMembers.delete(ws);
			try {
				await redis.hdel(membersKey, memberId);
			} catch (rollbackErr) {
				queueRemoval(seat);
				throw new Error('redis group "' + name + '": join rollback failed, orphaned member in Redis: ' + rollbackErr.message);
			}
			seatsRemoved([seat]);
			try { await redis.zrem(expKey, memberId); } catch { /* ignore */ }
			return false;
		}

		let read;
		try {
			read = await (reading ?? readRoster());
		} catch (err) {
			localMembers.delete(ws);
			removeWsSubscription(ws, internalTopic);
			try {
				await redis.hdel(membersKey, memberId);
			} catch (rollbackErr) {
				queueRemoval(seat);
				throw new Error('redis group "' + name + '": join rollback failed, orphaned member in Redis: ' + rollbackErr.message);
			}
			seatsRemoved([seat]);
			try { await redis.zrem(expKey, memberId); } catch { /* ignore */ }
			throw err;
		}
		const undoJoin = async (announced) => {
			// A leave() or close already ended the subscription. A second
			// unsubscribe would cancel a subscribe the client has sent since.
			if (localMembers.delete(ws)) removeWsSubscription(ws, internalTopic);
			const removed = await rollbackMemberBestEffort(seat, true, announced);
			// Clients add an entry to their member list on join and remove one on
			// leave, so an announced join needs its leave. A close clears the list.
			if (announced && !isClosed) await announceLeave(ws, entry, removed, platform);
			return false;
		};
		if (cancelled()) return undoJoin(false);

		// Publish join event only after the snapshot succeeded. The peers get it
		// even if a re-entrant leave or destroy landed during the local publish,
		// so both sides see the same join and leave.
		const joinPayload = { role, count: result[1] };
		const change = { id: memberId, at: Number(result[2]) };
		try {
			platform.publish(internalTopic, EVENTS.JOIN, joinPayload, FRAME_OPTIONS);
		} catch (err) {
			await undoJoin(false);
			throw err;
		}
		noteChange(EVENTS.JOIN, memberId, role, change.at);
		if (!isClosed) await publishEvent(EVENTS.JOIN, joinPayload, change).catch(() => { listsInDoubt = true; });
		if (cancelled()) return undoJoin(true);

		sendLists([entry], read);
		if (cancelled()) return undoJoin(true);

		entry.joining = false;
		mJoins?.inc({ group: metricGroup });
		return true;
	}

	/**
	 * End the membership of this socket. With `forPage` a join of server code
	 * that is still running stays: the adapter calls the unsubscribe hook unless
	 * server code has joined, and cannot know of such a join yet.
	 */
	async function endMembership(ws, platform, forPage) {
		// Invalidate any in-flight or waiting join for this socket and wait
		// for it to settle or roll back before reading localMembers.
		bumpEpoch(forPage ? pageEpochs : leaveEpochs, ws);
		turns.cancel(ws, name);
		// A join undoes its own roster entry and a role change is followed by the
		// leave below, but the socket stops receiving group frames now, not once
		// Redis has answered.
		const held = localMembers.get(ws), joining = held?.joining === true;
		const ends = held !== undefined && (held.forPage || !forPage) && joinsInFlight.has(ws);
		if (ends) {
			localMembers.delete(ws);
			removeWsSubscription(ws, internalTopic);
		}
		while (joinsInFlight.has(ws)) {
			await joinsInFlight.get(ws);
		}
		const inFlight = leavesInFlight.get(ws);
		if (inFlight) return inFlight;
		const entry = ends && !joining ? held : localMembers.get(ws);
		if (!entry || (forPage && !entry.forPage && (joining || entry !== held))) return;
		const done = runLeave(ws, entry, platform);
		leavesInFlight.set(ws, done);
		try {
			await done;
		} finally {
			if (leavesInFlight.get(ws) === done) leavesInFlight.delete(ws);
		}
	}

	/** @type {RedisGroup} */
	const group = {
		get name() { return name; },
		get maxMembers() { return maxMembers; },

		async getMeta() {
			const release = guardBreaker(b);
			if (pendingMeta) {
				try { await pendingMeta; } catch (err) { release(); throw err; }
			}
			if (metaInitError && hasInitialMeta) {
				try {
					await redis.hmset(metaKey, initialMeta);
					metaInitError = null;
				} catch (err) {
					admittedBreaker(b, release)?.failure(err);
					throw err;
				}
			}
			try {
				const raw = await redis.hgetall(metaKey);
				admittedBreaker(b, release)?.success();
				return raw || {};
			} catch (err) {
				admittedBreaker(b, release)?.failure(err);
				throw err;
			}
		},

		async setMeta(meta) {
			await withBreaker(b, () =>
				Object.keys(meta).length === 0 ? redis.del(metaKey) : redis.hmset(metaKey, meta)
			);
			metaInitError = null;
		},

		async join(ws, platform, role) {
			const forPage = joinsForPage(ws, platform, internalTopic);
			// Capture the leave epoch on entry so a leave() arriving while this
			// join waits behind an earlier join/leave cancels this join too.
			const enterEpoch = joinEpoch(ws, forPage);
			let waitedLeave = null;
			while (true) {
				if (destroyed || isClosed || joinEpoch(ws, forPage) !== enterEpoch) return false;
				const inFlightJoin = joinsInFlight.get(ws);
				if (inFlightJoin) {
					await inFlightJoin;
					continue;
				}
				const leaving = leavesInFlight.get(ws);
				if (leaving && leaving !== waitedLeave) {
					waitedLeave = leaving;
					await settlesWithin(leaving, beatIntervalMs);
					continue;
				}
				break;
			}
			if (destroyed || isClosed || joinEpoch(ws, forPage) !== enterEpoch) return false;

			// A repeated join changes nothing for the page. For server code it makes
			// the membership the server's, and another role replaces the old one.
			const held = localMembers.get(ws);
			if (held && (forPage || !knowsPageJoins)) return true;
			if (held && (role === undefined || role === held.role)) {
				claimForServer(held, platform);
				return true;
			}
			if (role === undefined) role = 'member';
			if (!VALID_ROLES.has(role)) {
				throw new Error(`redis group "${name}": invalid role "${role}"`);
			}

			// Register the barrier BEFORE invoking runJoin so a synchronous
			// re-entrant join() or leave() inside onJoin sees this op in flight.
			/** @type {() => void} */
			let settleOp;
			const op = new Promise((resolve) => { settleOp = resolve; });
			joinsInFlight.set(ws, op);
			try {
				return await runJoin(ws, platform, role, forPage, enterEpoch, held);
			} finally {
				if (joinsInFlight.get(ws) === op) joinsInFlight.delete(ws);
				settleOp();
			}
		},

		leave: (ws, platform) => endMembership(ws, platform, false),

		async publish(platform, event, data, role) {
			if (isClosed || destroyed) return;
			if (role != null) {
				if (!platform || typeof platform.send !== 'function') {
					throw new TypeError('group: platform.send must be a function');
				}
				assertEnvelopeName(internalTopic);
				assertEnvelopeName(event);
				let payload = data;
				if (data !== undefined) {
					const serializedData = JSON.stringify(data);
					if (serializedData === undefined) {
						throw new TypeError('group: data is not JSON-serializable');
					}
					if (Buffer.byteLength(serializedData) > maxEnvelopeBytes) {
						throw new Error(
							`groups: "${EVENTS.ROLE_FILTERED}" envelope exceeds maxEnvelopeBytes (${maxEnvelopeBytes} bytes); ` +
							'every peer instance would drop it on receipt'
						);
					}
					if (data !== null && typeof data === 'object') {
						payload = JSON.parse(serializedData);
					}
				}
				const raw = encodeEvent(EVENTS.ROLE_FILTERED, { event, data: payload, role });
				mPublishes?.inc({ group: metricGroup });

				// Role-filtered: snapshot matching targets, then isolate per-socket
				// send failures so one broken socket never aborts delivery to other
				// local members or skips the remote bus publish.
				const targets = [];
				for (const [ws, entry] of localMembers) {
					if (entry.role === role) targets.push(ws);
				}
				for (let i = 0; i < targets.length; i++) {
					if (isClosed || destroyed) break;
					const ws = targets[i];
					const current = localMembers.get(ws);
					if (!current || current.role !== role) continue;
					try {
						platform.send(ws, internalTopic, event, payload);
					} catch {
						// One failing or closed socket must not abort delivery to remaining members.
					}
				}
				// For remote instances, publish with role filter info unless closed/destroyed mid-send.
				if (!isClosed && !destroyed) {
					await publishRaw(raw).catch(() => {});
				}
				return;
			}

			// Encode the envelope that will ACTUALLY be published, before the
			// local fan-out below.
			const raw = encodeEvent(event, data);
			mPublishes?.inc({ group: metricGroup });

			// Broadcast to all via topic
			platform.publish(internalTopic, event, data, FRAME_OPTIONS);
			await publishRaw(raw).catch(() => {});
		},

		send(platform, ws, event, data) {
			if (!localMembers.has(ws)) {
				throw new Error(`redis group "${name}": ws is not a member`);
			}
			platform.send(ws, internalTopic, event, data);
		},

		localMembers() {
			const result = [];
			for (const [ws, entry] of localMembers) {
				result.push({ ws, role: entry.role });
			}
			return result;
		},

		async count() {
			return withBreaker(b, () => evalCached(redis, GROUP_COUNT_SCRIPT, 2, membersKey, expKey, memberTtlMs));
		},

		has(ws) {
			return localMembers.has(ws);
		},

		async close(platform) {
			const release = guardBreaker(b);
			try {
				if (options.closedRetentionMs !== undefined) {
					await evalCached(redis, CLOSE_DISPOSABLE_SCRIPT, 3, closedKey, membersKey, expKey, options.closedRetentionMs);
				} else {
					// SET also removes any shorter expiry left by a disposable handle.
					await redis.set(closedKey, '1');
				}
				isClosed = true;

				platform.publish(internalTopic, EVENTS.CLOSE, null, FRAME_OPTIONS);
				await publishEvent(EVENTS.CLOSE, null);

				for (const [ws] of localMembers) {
					removeWsSubscription(ws, internalTopic);
				}
				localMembers.clear();

				if (options.closedRetentionMs === undefined) await redis.del(membersKey, expKey);
				pendingRemovals.clear();
				admittedBreaker(b, release)?.success();
			} catch (err) {
				admittedBreaker(b, release)?.failure(err);
				throw err;
			}

			if (onClose) onClose();
		},

		destroy() {
			// Set BEFORE tearing anything down, so an event already on the
			// chain - or one behind the authoritative flag read - sees it and
			// declines to publish or fire onClose against a dead group.
			destroyed = true;
			subscriberPromise = null;
			closeVerifyPending = false;
			pendingCloseData = null;
			clearIntervalTimer(heartbeatTimer);
			turns.clear();
			clearTimer(listTimer);
			clearTimer(checkTimer);
			if (connectingSubscriber) {
				const sub = connectingSubscriber;
				connectingSubscriber = null;
				closeConnection(sub);
			}
			if (subscriber) {
				const sub = subscriber;
				subscriber = null;
				closeConnection(sub);
			}
			subscribedPlatform = null;
		},

		// The subscribe hook joins this group's own channel and never decides
		// an application topic. Marked as a side effect so that exporting it
		// does not make the adapter believe the app took over the topic
		// decision and disarm the server-grant gate for every other topic.
		hooks: markSideEffectHooks({
			async subscribe(ws, topic, { platform }) {
				if (topic !== internalTopic) return;
				// Each join sends the whole member list, and the join and the
				// leave go to every member and instance, so a client that leaves
				// and joins in turn waits its cooldown out. So does a member that
				// asks for the list again. A join still running sends it itself.
				const back = givenBack.get(ws), epoch = joinEpoch(ws, true);
				const held = localMembers.get(ws);
				const turn = held?.joining || (held && !knowsPageJoins) || takeTurn(turns, ws, name, internalTopic);
				if (held && !held.joining && knowsPageJoins) {
					if (turn === true) void sendListAgain(held);
					else if (turn) void turn.then((admitted) => admitted && localMembers.get(ws) === held && sendListAgain(held));
				}
				if ((held || turn === true || await turn) && await group.join(ws, pagePlatform(ws, platform, internalTopic))) return;
				// The topic can belong to an older subscribe that is undone now.
				if (givenBack.get(ws) !== back) return 'RATE_LIMITED';
				// The others may have heard of a join that a leave cancelled.
				if (joinEpoch(ws, true) === epoch) turns.unserved(ws, name);
				return false;
			},
			async unsubscribe(ws, topic, { platform }) {
				if (topic === internalTopic) {
					givenBack.set(ws, (givenBack.get(ws) ?? 0) + 1);
					await endMembership(ws, platform, knowsPageJoins);
				}
			},
			async close(ws, { platform }) {
				turns.close(ws);
				await group.leave(ws, platform);
			}
		}, ['subscribe'])
	};

	return group;
}
