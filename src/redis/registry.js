import { operationError } from '../shared/errors.js';
/**
 * Cluster-wide connection registry + push-with-reply for svelte-adapter-uws.
 *
 * Tracks `userId -> {instanceId, sessionId, ts}` in Redis so any instance
 * can route a request to whichever instance currently owns a given user's
 * WebSocket connection. Wraps the adapter's `platform.request(ws, ...)`
 * primitive with cluster routing: the origin instance looks up the owning
 * instance, forwards the request envelope on the per-instance push channel,
 * and waits for the reply envelope on its own push channel.
 *
 * Storage layout:
 *   - Hash `{prefix}conns:{userId}` with fields `instanceId`, `sessionId`, `ts`.
 *     Most-recent-connection-wins - a second device replaces the first.
 *     Sliding TTL refreshed on every `hooks.open` and on the heartbeat tick.
 *   - Hash `{prefix}regsess:{sessionId}` with fields `instanceId`, `ts` (only when a
 *     `sessionIdentify` option is supplied). The resume-aware owner map for
 *     `requestSession(sessionId, ...)`; last-open-wins, same sliding TTL.
 *
 * Wire envelopes on `{prefix}__push:{instanceId}`:
 *   - `{type:'request', ref, sessionId, event, data, replyTo, timeoutMs}`
 *   - `{type:'request-session', ref, sessionId, event, data, replyTo, timeoutMs}`
 *   - `{type:'reply', ref, data}` or `{type:'reply', ref, error}`
 *
 * Self-targeting (the origin instance owns the user) short-circuits to a
 * local `platform.request(ws, ...)` without round-tripping Redis.
 *
 * @module svelte-adapter-uws-extensions/redis/registry
 */

import { registerClusterHealth, redisConnectionState } from '../shared/cluster-dashboard.js';
import connection from '#adapter-module/connection';
const { connectionSessionId } = connection;
import { EXTENSIONS_ERROR_IDS, extensionsError } from '../error-registry.js';
import { evalCached, evalCachedName } from '../shared/eval-cached.js';
import {
	randomBytes,
	now as cachedNow,
	monotonicNow,
	wallEpoch,
	setTimer,
	clearTimer,
	setIntervalTimer,
	clearIntervalTimer
} from '../shared/runtime.js';
import { assert } from '../shared/assert.js';
import { createBusValidator } from '../shared/bus-validate.js';
import { inOneWrite } from '../shared/redis-writes.js';
import { execMultiSlot, firstCommandError, coalescedByOwner, keySlot, followSlotOwners, visitMasters } from '../shared/cluster.js';
import { publishOnSlot } from '../shared/topic-publish.js';
import { coalescedWork } from '../shared/coalesced-work.js';
import { withBreaker } from '../shared/breaker.js';
import { admittedBreaker, guardBreaker, sendRegardless } from '../shared/breaker-admission.js';
import { emitRegisteredFailure } from '../shared/diagnostic.js';
import { keepClientCommandDataOutOfErrors, withoutCommandData } from '../shared/command-errors.js';
import {
	MAX_REGISTRY_SESSIONS_PER_INSTANCE,
	MAX_REGISTRY_PENDING_REQUESTS,
	MAX_REGISTRY_PUSH_SLOT_CACHE_INSTANCES,
	MAX_REGISTRY_USER_INDEX,
	MAX_REGISTRY_INDEX_VALUES_PER_KEY
} from '../shared/caps.js';
import { openSubscriber, closeConnection, isReplyError, SUBSCRIBER_RESTORED } from '../shared/redis-subscriber.js';
import { escapeScanLiteral } from '../shared/redis-scan.js';
import { registrationHistory } from './registry-history.js';
import { raceDeadline } from './_relay-queue.js';
import { defineOptions, describeKind, option, interval, renewedLifetime, timerCeiling, wholeExpiry } from '../shared/options.js';
import { readIdentity, purgeIdentity, identityKey, identityFromKey, legacyResidueError, userIdText } from '../shared/forget-identity.js';
import { synchronous } from '../shared/callbacks.js';

/**
 * Lua-atomic compare-and-delete: only removes the registry entry if the
 * stored `instanceId` field still matches this instance. Prevents a close
 * hook from clobbering a registration that already migrated to another
 * instance via a fast laptop-then-phone reconnect.
 */
const COMPARE_AND_DELETE = `
local key = KEYS[1]
local ours = ARGV[1]
local current = redis.call('hget', key, 'instanceId')
if current == ours then
  local after = redis.call('hget', key, '__after__')
  if after then
    redis.call('hset', key, '__erased__', after)
    redis.call('hdel', key, 'instanceId', 'sessionId', 'ts', 'attrs', '__after__')
  else
    redis.call('unlink', key)
  end
  return 1
end
return current and 0 or 1
`;

// Reserved hash field stored inside the same `conns:<userId>` key when a user
// is purged. Keeping it in the user's own hash avoids cross-slot scripts on
// Redis Cluster while letting heartbeats detect a missed `forget` event and
// retire the stale local registration instead of recreating the row with PII.
// Contains only a numeric erasure timestamp (no PII) and expires with the row TTL.
const ERASED_FIELD = '__erased__';

// Atomic erasure on the user's single hash key: deletes all registration fields
// (including PII attributes) and writes a bounded-TTL tombstone stamp at least
// as large as the existing row's `ts` and any prior tombstone so clock skew
// between eraser and owner cannot let a missed-forget heartbeat resurrect the row.
// Return both the removal count and the stamp for the forget event.
const PURGE_USER = `
-- REGISTRY_PURGE
local key = KEYS[1]
local erasedField = ARGV[1]
local ttl = tonumber(ARGV[2])
local stamp = tonumber(ARGV[3]) or 0
local existed = redis.call('hexists', key, 'instanceId')
local existingTs = tonumber(redis.call('hget', key, 'ts') or '0') or 0
local prev = tonumber(redis.call('hget', key, erasedField) or redis.call('hget', key, '__after__') or '0') or 0
if existingTs > stamp then stamp = existingTs end
if prev >= stamp then stamp = prev + 1 end
if stamp < 1 then stamp = 1 end
redis.call('del', key)
redis.call('hset', key, erasedField, string.format('%.0f', stamp))
redis.call('expire', key, ttl)
return {existed, stamp}
`;

// A fresh open inherits the last erasure stamp in the same command as its
// registration, and the row never exists without an expiry. Only send the
// announcement code when indexing.
const WRITE_REGISTRATION = `
-- REGISTRY_OPEN
local key = KEYS[1]
local erased = redis.call('hget', key, '__erased__')
if erased then
  redis.call('hset', key, '__after__', erased)
  redis.call('hdel', key, '__erased__')
end
local after = erased or redis.call('hget', key, '__after__') or ''
redis.call('hset', key, 'instanceId', ARGV[1], 'sessionId', ARGV[2], 'ts', ARGV[3])
redis.call('expire', key, ARGV[4])
`;
const OPEN_REGISTRATION = WRITE_REGISTRATION + `
redis.call('hdel', key, 'attrs')
return after
`;
// Return the stamp in a one-element array when the announcement is too
// large. The owner must then repair its index without a pub/sub echo.
const OPEN_INDEXED = WRITE_REGISTRATION + `
if ARGV[5] == '' then redis.call('hdel', key, 'attrs')
else redis.call('hset', key, 'attrs', ARGV[5]) end
local event = ARGV[8]
if after ~= '' then event = '{"after":' .. string.format('%.0f', after) .. ',' .. string.sub(event, 2) end
if #event > tonumber(ARGV[6]) then return {after} end
redis.pcall('publish', ARGV[7], event)
return after
`;

// Restore an absent registration, or one of this instance for another
// transport: an open or close whose write failed leaves it behind, and only
// the newest socket here is refreshed. A surviving older socket must never
// replace a newer owner or keep that owner's abandoned row alive forever.
// Replies 2 when it wrote the row, 1 when it renewed this instance's row,
// 0 when another owner holds it, and {-1, stamp} when a
// later erasure blocks restoration. The stamp lets the caller distinguish
// a stale index entry from a fresh login. The restore announces the open
// on ARGV[6] (empty when the registry keeps no attribute index) from inside
// the script, so the announcement takes the row's place in Redis order: a
// newer owner's open, written after the restore, is also announced after it.
// ARGV[7] is the envelope's identity member (`"userId":<json>`, or the
// versioned `"v":1,"identity":{...}`); the envelope matches the open hook's.
// ARGV[8] is the stamp seen at open, including a same-millisecond login.
// '?' checks a pending open for erasure without trying to recreate it.
// ARGV[9] is the maximum envelope size. ARGV[10] = '1' announces a renewal
// to re-index the user on peers that applied the close which triggered
// the restore. A refused restore returns the foreign owner's id.
// The heartbeat sets ARGV[10] only to repeat a restore that failed.
// First three command entries are the script name, key count and key.
const OPEN_STAMP = 10;
const OPEN_CHANNEL = 8;
const OPEN_ATTRS = 6;
const OPEN_SESSION = 4;
const OPEN_ANNOUNCE = 12;
const OPEN_PENDING = '?';
const REGISTRATION_RESTORED = 2;
const REGISTRATION_ERASED = -1;
const REFRESH_REGISTRATION = `
-- REGISTRY_REFRESH
local function announce()
  if ARGV[6] == '' then return end
  local attrs = ARGV[4] == '' and '{}' or ARGV[4]
  local after = ARGV[8] == '' and '' or '"after":' .. string.format('%.0f', ARGV[8]) .. ','
  local event = '{"type":"open",' .. after .. ARGV[7] .. ',"instanceId":"' .. ARGV[1] .. '","attrs":' .. attrs .. '}'
  if #event <= tonumber(ARGV[9]) then redis.call('publish', ARGV[6], event) end
end
local current = redis.call('hget', KEYS[1], 'instanceId')
if current == ARGV[1] and redis.call('hget', KEYS[1], 'sessionId') == ARGV[2] then
  local renewed = redis.call('expire', KEYS[1], ARGV[5])
  if ARGV[10] == '1' then
    if ARGV[8] == '?' then return 0 end
    announce()
  end
  return renewed
end
local erased = redis.call('hget', KEYS[1], current and '__after__' or '__erased__')
if erased and erased ~= ARGV[8] then return {-1, erased} end
if current and current ~= ARGV[1] then return ARGV[10] == '1' and current or 0 end
if ARGV[8] == '?' then return 0 end
if ARGV[8] ~= '' then
  redis.call('hset', KEYS[1], '__after__', ARGV[8])
  redis.call('hdel', KEYS[1], '__erased__')
end
redis.call('hset', KEYS[1], 'instanceId', ARGV[1], 'sessionId', ARGV[2], 'ts', ARGV[3])
if ARGV[4] ~= '' then redis.call('hset', KEYS[1], 'attrs', ARGV[4])
else redis.call('hdel', KEYS[1], 'attrs') end
redis.call('expire', KEYS[1], ARGV[5])
announce()
return 2
`;

// What nearly every heartbeat finds: the rows are in place and only their
// expiry moves. Replies 1 for each row it renewed. The others, also one that
// cannot be read, get the full script of their own. ARGV holds the instance,
// the lifetime and for each key the session id, empty for an app session.
const RENEWED_TOGETHER = 64;
const RENEW_REGISTRATIONS = `
-- REGISTRY_RENEW
local renewed = {}
for i, key in ipairs(KEYS) do
  local row, session = redis.pcall('hmget', key, 'instanceId', 'sessionId'), ARGV[i + 2]
  if row[1] == ARGV[1] and (session == '' or row[2] == session) then
    renewed[i] = redis.call('expire', key, ARGV[2])
  else renewed[i] = 0 end
end
return renewed
`;

// App-session registrations have no transport id or attribute announcement.
// The newest open owns the row.
const OPEN_APP_SESSION = `
-- REGISTRY_OPEN_SESSION
redis.call('hset', KEYS[1], 'instanceId', ARGV[1], 'ts', ARGV[2])
return redis.call('expire', KEYS[1], ARGV[3])
`;
// Restore a missing row, but never extend the lease of a different owner.
const REFRESH_APP_SESSION = `
local current = redis.call('hget', KEYS[1], 'instanceId')
if current and current ~= ARGV[1] then return 0 end
if not current then
  redis.call('hset', KEYS[1], 'instanceId', ARGV[1], 'ts', ARGV[2])
end
return redis.call('expire', KEYS[1], ARGV[3])
`;

// Publish a registry event through the node that owns the user's row. A
// keyless PUBLISH on Redis Cluster goes to any node, and messages from two
// nodes reach a subscriber in no fixed order, so an open and the close
// after it could arrive reversed. Keyed on the row, every event for a user
// leaves from one node, in the order of the row writes before it on the
// same connection, including the restore script's own announcement.
const ANNOUNCE_EVENT = `
-- REGISTRY_ANNOUNCE
redis.call('publish', ARGV[1], ARGV[2])
return 1
`;

// A close does both in one command: the row goes, then everybody hears of it,
// also when the row was not ours or could not be read.
const CLOSE_REGISTRATION = `
-- REGISTRY_CLOSE
local ok, removed = pcall(function() ${COMPARE_AND_DELETE} end)
redis.call('publish', ARGV[2], ARGV[3])
return ok and removed or 0
`;

/**
 * @typedef {Object} RegistryOptions
 * @property {(ws: any) => string | number | bigint | null | undefined} [identify] - Extract the user identity from a WebSocket. A finite number or bigint is registered as its text. Return `null` / `undefined` for anonymous connections; the registry will skip them. Required unless `identifyIdentity` is given.
 * @property {(ws: any) => import('../shared/forget-identity.js').ForgetIdentity | null | undefined} [identifyIdentity] - Tenant-qualified alternative to `identify`, mutually exclusive with it. User-targeted methods then take the same identity object; bare strings are rejected.
 * @property {(ws: any) => string | number | bigint | null | undefined} [sessionIdentify] - Opt-in: extract an app session id from a WebSocket so `requestSession(sessionId, ...)` can route cluster-wide. Numbers count as in `identify`. Independent of `identify` - a connection may carry a userId, a session, both, or neither. Return `null` / `undefined` to skip. Omit entirely to disable session tracking (no `regsess:` keys, userId path unchanged).
 * @property {(ws: any) => Record<string, string | number | boolean> | null | undefined} [attributes] - Extract per-user attributes captured at registration time. Used by `sendTo(criteria, ...)` for tenant- / role- / cohort-scoped broadcasts. Shallow values only (string / number / boolean); compound queries are deliberately out of scope.
 * @property {string} [keyPrefix=''] - Prefix prepended to all registry keys and channels. Stacks with the underlying client's `keyPrefix`.
 * @property {number} [ttlSeconds=90] - Expiry in seconds. Three heartbeats when only `heartbeat` is set and the default does not fit. The default covers three intervals with no margin for a delayed third refresh.
 * @property {number} [heartbeat=30000] - Refresh interval in ms. Shorter than `ttlSeconds`; a third of it when only `ttlSeconds` is set and the default does not fit.
 * @property {number} [requestTimeoutMs=5000] - Default timeout for `request(...)` when the call supplies no `timeoutMs`. It does NOT bound a bus-supplied inbound timeout: that has its own fixed 60s ceiling, because clamping it to this default would turn a deliberate per-call `{ timeoutMs: 30000 }` into a 5s failure whenever the target socket happens to be owned by a peer.
 * @property {number} [maxEnvelopeBytes=1048576] - Reject inbound bus envelopes larger than this many bytes BEFORE `JSON.parse` runs, and refuse to publish outbound envelopes past the same bound (every peer would drop them on receipt). Defends against bus-side DoS in shared-Redis deployments.
 * @property {import('../shared/breaker.js').CircuitBreaker} [breaker] - Optional circuit breaker for Redis operations.
 * @property {import('../prometheus/index.js').MetricsRegistry} [metrics] - Optional Prometheus metrics registry.
 */

/**
 * @typedef {Object} RegistryEntry
 * @property {string} instanceId
 * @property {string} sessionId
 * @property {number} ts
 */

/**
 * @typedef {Object} ConnectionRegistry
 * @property {string} instanceId - Stable id for this instance, also the name of its push channel.
 * @property {(userId: string) => Promise<RegistryEntry | null>} lookup - Resolve a userId to its current owning instance, or null if it has no entry or the entry could not be read.
 * @property {(sessionId: string) => Promise<{ instanceId: string, ts: number } | null>} lookupSession - Resolve an app session id to its current owning instance, or null if it has no entry or the entry could not be read.
 * @property {<T = unknown>(target: string, event: string, data?: unknown, options?: { timeoutMs?: number }) => Promise<T>} request - Cluster-routed request/reply by userId. Resolves with the reply, rejects on timeout / offline / failed lookup / handler error.
 * @property {<T = unknown>(target: string, event: string, data?: unknown, options?: { timeoutMs?: number }) => Promise<T>} requestSession - Cluster-routed request/reply by app session id (resume-aware). Requires the `sessionIdentify` option. Resolves with the reply, rejects on timeout / offline / failed lookup / handler error.
 * @property {() => number} size - Count of users registered to THIS instance (local view, scrape-time).
 * @property {{ open: (ws: any, ctx: { platform: import('#adapter').Platform }) => Promise<void>, close: (ws: any, ctx: { platform: import('#adapter').Platform }) => Promise<void> }} hooks
 * @property {() => Promise<void>} destroy - Stop the heartbeat and Redis subscriber.
 */

const DEFAULT_TTL_SEC = 90;
const DEFAULT_HEARTBEAT_MS = 30000;
/** First retry delay after a refused registry SUBSCRIBE; doubles per refusal up to the heartbeat. */
const SUBSCRIBE_RETRY_BASE_MS = 1000;
const DEFAULT_REQUEST_TIMEOUT_MS = 5000;
/** Longest a `sendTo` waits for the first load of the attribute index. */
const INDEX_WAIT_MS = 5000;

/**
 * Ceiling for a bus-supplied request timeout, independent of
 * `requestTimeoutMs`. The two are different jobs: `requestTimeoutMs` is how
 * long THIS instance waits by default, while this is the longest a peer may
 * ask this instance to hold a socket busy. Clamping to the default instead
 * would silently cap a deliberate per-call `{ timeoutMs }` override - but
 * only when the target user happens to live on another instance, so the
 * same call would succeed or time out depending on where a reconnect landed.
 */
const MAX_INBOUND_REQUEST_TIMEOUT_MS = 60_000;

const validateRequestTimeout = interval({ min: 1 });

const validateOptions = defineOptions({
	renamedTtl: true,
	factory: 'createConnectionRegistry',
	label: 'registry',
	types: 'RegistryOptions in redis/registry.d.ts'
}, {
	identify: option.known,
	identifyIdentity: option.known,
	attributes: option.known,
	sessionIdentify: option.known,
	// Joined into every key and channel: a number or an object would be used as its string form.
	keyPrefix: option.string,
	// Sent to Redis EXPIRE in seconds.
	ttlSeconds: wholeExpiry({ unit: 'seconds' }),
	heartbeat: timerCeiling(),
	requestTimeoutMs: timerCeiling(),
	maxEnvelopeBytes: option.known,
	breaker: option.collaborator,
	metrics: option.collaborator
});

/**
 * Create a cluster-aware connection registry.
 *
 * @param {import('./index.js').RedisClient} client
 * @param {RegistryOptions} options
 * @returns {ConnectionRegistry}
 *
 * @example
 * ```js
 * import { createRedisClient } from 'svelte-adapter-uws-extensions/redis';
 * import { createConnectionRegistry } from 'svelte-adapter-uws-extensions/redis/registry';
 *
 * const redis = createRedisClient({ url: 'redis://localhost:6379' });
 * const registry = createConnectionRegistry(redis, {
 *   identify: (ws) => ws.getUserData()?.userId
 * });
 *
 * // hooks.ws.js
 * export const open = registry.hooks.open;
 * export const close = registry.hooks.close;
 *
 * // From any instance:
 * const reply = await registry.request('user-123', 'confirm-action', { op: 'delete' });
 * ```
 */
export function createConnectionRegistry(client, options) {
	keepClientCommandDataOutOfErrors(client);
	if (!options || typeof options !== 'object') {
		throw new Error('registry: options object is required');
	}
	options = validateOptions(options);
	const identify = synchronous(options.identify);
	const identifyIdentity = synchronous(options.identifyIdentity);
	if (identify !== undefined && identifyIdentity !== undefined) {
		throw new Error('registry: identify and identifyIdentity are mutually exclusive');
	}
	// Qualified mode keys every user by the exact (tenantId, userId) tuple: rows,
	// events and push envelopes use the `identity:v1:` namespace and channels, so
	// a legacy peer never reads a qualified event as a bare user id.
	const qualified = identifyIdentity !== undefined;
	if (qualified && typeof identifyIdentity !== 'function') {
		throw new Error('registry: identifyIdentity must be a function');
	}
	if (!qualified && typeof identify !== 'function') {
		throw new Error('registry: identify must be a function');
	}
	const attributes = synchronous(options.attributes);
	if (attributes !== undefined && typeof attributes !== 'function') {
		throw new Error('registry: attributes must be a function returning a flat object of string|number|boolean');
	}
	// Opt-in app-session identity. When provided, the registry ALSO tracks a
	// `sessionId -> instance` ownership map (independent of userId) so
	// `requestSession(sessionId, ...)` can route to whichever instance currently
	// owns a given app session - the resume-aware counterpart of `request(userId)`.
	// Absent (the default), nothing changes: no `regsess:` keys, no extra writes, and
	// the userId path is byte-identical to a registry that never knew about sessions.
	const sessionIdentify = synchronous(options.sessionIdentify);
	if (sessionIdentify !== undefined && typeof sessionIdentify !== 'function') {
		throw new Error('registry: sessionIdentify must be a function returning a string sessionId or null');
	}
	const keyPrefix = options.keyPrefix ?? '';
	const givenTtl = options.ttlSeconds ?? DEFAULT_TTL_SEC;
	if (typeof givenTtl !== 'number' || !Number.isFinite(givenTtl) || givenTtl < 1) {
		throw new Error('registry: ttlSeconds must be a positive number (seconds)');
	}
	const givenHeartbeat = options.heartbeat ?? DEFAULT_HEARTBEAT_MS;
	if (typeof givenHeartbeat !== 'number' || !Number.isFinite(givenHeartbeat) || givenHeartbeat < 1) {
		throw new Error('registry: heartbeat must be a positive number (ms)');
	}
	const [ttl, heartbeatInterval] = renewedLifetime(
		'registry',
		{ name: 'ttlSeconds', given: options.ttlSeconds, fallback: DEFAULT_TTL_SEC, scale: 1000 },
		{ name: 'heartbeat', given: options.heartbeat, fallback: DEFAULT_HEARTBEAT_MS }
	);
	const defaultRequestTimeoutMs = options.requestTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS;
	if (typeof defaultRequestTimeoutMs !== 'number' || !Number.isFinite(defaultRequestTimeoutMs) || defaultRequestTimeoutMs < 1) {
		throw new Error('registry: requestTimeoutMs must be a positive number (ms)');
	}

	const instanceId = randomBytes(8).toString('hex');
	const redis = client.redis;
	const breaker = options.breaker;

	const m = options.metrics;
	const mRequests = m?.counter('push_requests_total', 'Cluster requests by outcome', ['result']);
	const mReplyLatency = m?.histogram(
		'push_reply_latency_ms',
		'Latency from request publish to reply receive (ms)',
		[],
		[1, 5, 10, 25, 50, 100, 250, 500, 1000]
	);
	const mRegistrySize = m?.gauge('push_registry_size', 'Connections registered to this instance');
	const mLateReply = m?.counter('push_late_replies_total', 'Replies that arrived after their request expired or migrated');
	const mCoalesced = m?.counter('push_coalesced_total', 'Cluster coalesced sends by outcome', ['result']);
	const mSends = m?.counter('push_sends_total', 'Cluster sends by outcome', ['result']);
	const mSendTo = m?.counter('push_sendto_total', 'Cluster attribute-targeted broadcasts by outcome', ['result']);
	const mSendToRecipients = m?.counter('push_sendto_recipients_total', 'Recipients dispatched by attribute-targeted broadcasts');
	const mBusDropped = m?.counter('push_bus_dropped_total', 'Inbound bus envelopes dropped at the boundary by reason', ['reason']);

	// Every registered user is one internal string: the raw user id, or in
	// qualified mode the unpadded base64url of JSON [tenantId, userId]. Local
	// maps, indexes and queued refreshes all key on it.
	const usersNs = qualified ? 'identity:v1:conns:' : 'conns:';
	function userKey(userId) {
		return client.key(keyPrefix + usersNs + userId);
	}
	const reportedOptions = new Set();
	/**
	 * The text of an id the app returned, or null for none. Keys, events and
	 * local maps all hold the text, so 42, 42n and '42' are one id.
	 * @param {unknown} id
	 * @param {string} source the option that returned it
	 * @returns {string | null}
	 */
	function idText(id, source) {
		const text = userIdText(id);
		// `user && user.id` can yield false for a visitor.
		const none = id == null || id === '' || id === false;
		if (text === null && !none && !reportedOptions.has(source)) {
			reportedOptions.add(source);
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REGISTRY_ID_INVALID, {
				attributes: { option: source, returned: typeof id === 'number' ? 'a non-finite number' : describeKind(id) }
			});
		}
		return text;
	}
	/** The app session id of a socket, or null when it has none. */
	function socketSession(ws) {
		try { return idText(sessionIdentify(ws), 'sessionIdentify'); } catch { return null; }
	}
	/** The internal user string for a socket, or null when it names nobody. */
	function socketUser(ws) {
		if (!qualified) return idText(identify(ws), 'identify');
		const identity = readIdentity(identifyIdentity(ws), 'registry: identifyIdentity');
		return identity === null ? null : identityKey(identity);
	}
	/**
	 * Validate a public user target. Qualified mode takes only an identity
	 * object; a bare string is refused, so no call ever falls back to a raw id.
	 * @param {unknown} target
	 * @param {string} label
	 */
	function targetIdentity(target, label) {
		const identity = readIdentity(target, label);
		if (identity === null) throw new TypeError('registry: a user target must be an identity { tenantId, userId }');
		return identity;
	}
	/** The identity members of a registry event for one user. */
	function userEvent(type, userId) {
		return qualified
			? { type, v: 1, identity: identityFromKey(userId), instanceId }
			: { type, userId, instanceId };
	}
	// Owner side of a user-targeted push envelope: in qualified mode the
	// envelope names its identity, and the transport session must still be the
	// one this instance holds for it.
	function inboundOwns(env, sessionId) {
		if (!qualified) return true;
		if (env.v !== 1) return false;
		let identity;
		try { identity = readIdentity(env.identity, 'registry'); } catch { return false; }
		return identity !== null && localUsers.get(identityKey(identity)) === sessionId;
	}
	function sessionKey(sessionId) {
		return client.key(keyPrefix + 'regsess:' + sessionId);
	}
	// A reply channel is addressed by instance id, and an instance id is
	// exactly what `randomBytes(8).toString('hex')` produces. Anything else
	// on an inbound `replyTo` is a foreign publisher steering this
	// instance's RPC RESULT at a channel of its choosing: the request runs
	// against a real local socket with attacker-chosen event and data, and
	// the answer is published wherever it asked. Pin the shape.
	const INSTANCE_ID_RE = /^[0-9a-f]{16}$/;

	/**
	 * Clamp a bus-supplied request timeout into this instance's own bound.
	 * An unbounded value from the wire pins a pending slot for as long as
	 * the sender likes.
	 *
	 * The bound is the GREATER of `MAX_INBOUND_REQUEST_TIMEOUT_MS` and this
	 * instance's own `requestTimeoutMs` - never `requestTimeoutMs` alone.
	 * That option is this instance's DEFAULT wait, and clamping to it turns
	 * a legitimate `request(..., { timeoutMs: 30000 })` into a 5 s failure
	 * whenever the target socket happens to be owned by a peer: the same
	 * call, same code, outcome flipping on a reconnect.
	 *
	 * Taking the greater of the two is what keeps that asymmetry from
	 * reappearing at 60 s on a deployment whose RPCs are legitimately longer.
	 * An operator who configured a 10-minute default has already accepted a
	 * pending slot held that long, so a peer gains nothing here it could not
	 * get by calling this instance directly - which is why the ceiling is not
	 * absolute. It is a floor under the bound, not a cap on the operator.
	 * @param {unknown} ms
	 * @returns {number}
	 */
	function inboundTimeoutMs(ms) {
		if (typeof ms !== 'number' || !Number.isFinite(ms) || ms < 1) return defaultRequestTimeoutMs;
		return Math.min(ms, Math.max(MAX_INBOUND_REQUEST_TIMEOUT_MS, defaultRequestTimeoutMs));
	}

	/**
	 * Serialize an outbound bus envelope, refusing what the receiving side
	 * would drop. Every peer enforces the same `maxEnvelopeBytes` on the way
	 * in, so publishing past it reaches local subscribers and silently
	 * nobody else. The sender is the only side in a position to report that,
	 * so it throws rather than emitting a frame into a black hole.
	 * @param {any} envelope
	 * @returns {string}
	 */
	function encodeEnvelope(envelope) {
		const raw = JSON.stringify(envelope);
		if (Buffer.byteLength(raw) > maxEnvelopeBytes) {
			throw operationError('RELAY_ENVELOPE_TOO_LARGE',
				`registry: outbound "${envelope?.type ?? 'event'}" envelope exceeds maxEnvelopeBytes ` +
				`(${maxEnvelopeBytes} bytes); every peer would drop it on receipt`
			);
		}
		return raw;
	}

	function pushChannel(targetInstanceId) {
		return client.key(keyPrefix + (qualified ? 'identity:v1:push:' : '__push:') + targetInstanceId);
	}
	/** @type {Map<string, number> | null} target instance -> slot of its push channel */
	const pushSlots = followSlotOwners(redis) ? new Map() : null;
	// On a Cluster everything for one instance takes the master that owns the
	// slot of its push channel, so a later message cannot overtake an earlier one.
	function publishPush(targetInstanceId, raw) {
		const channel = pushChannel(targetInstanceId);
		if (pushSlots === null) return redis.publish(channel, raw);
		let slot = pushSlots.get(targetInstanceId);
		if (slot === undefined) {
			slot = keySlot(channel);
			if (pushSlots.size >= MAX_REGISTRY_PUSH_SLOT_CACHE_INSTANCES) pushSlots.delete(pushSlots.keys().next().value);
			pushSlots.set(targetInstanceId, slot);
		}
		return publishOnSlot(redis, channel, raw, slot);
	}
	function userKeyPattern() {
		return escapeScanLiteral((redis.options?.keyPrefix || '') + client.key(keyPrefix + usersNs)) + '*';
	}
	const ownPushChannel = pushChannel(instanceId);
	const eventsChannel = client.key(keyPrefix + (qualified ? 'identity:v1:registry-events' : '__registry-events'));
	// Inbound bus guard: both channels accept messages from a shared
	// transport, so cap raw bytes before JSON.parse like every sibling bus
	// module. Per-type shape checks live in the handlers.
	const busValidator = createBusValidator({ label: 'registry', maxBytes: options.maxEnvelopeBytes });
	const maxEnvelopeBytes = busValidator.maxBytes;

	/**
	 * Local sessionId -> ws map. Used by the receive path to resolve which
	 * connection a routed request targets without scanning every ws.
	 * @type {Map<string, any>}
	 */
	const sessionToWs = new Map();

	/**
	 * Local userId -> sessionId map for the heartbeat refresh + close hook.
	 * @type {Map<string, string>}
	 */
	const localUsers = new Map();
	// The same command identifies a registration from open until close.
	// The reply holds its erasure stamp and flags oversized announcements.
	const localRefresh = new Map();
	// Suspend delivery until the reply proves the login followed an erasure.
	// A close can also require a restore once the stamp is known.
	const pendingChecks = new WeakMap();

	/**
	 * Local app-session -> socket and refresh command. Only populated
	 * when `sessionIdentify` is set.
	 * Source of truth for the self-targeting short-circuit and the inbound
	 * `request-session` resolution. The heartbeat restores missing rows and
	 * refreshes their TTL. Kept separate from `sessionToWs` (which is keyed by the adapter's
	 * transport session id and stays strictly userId-driven) so the userId path's
	 * `localUsers.size === sessionToWs.size` invariant is untouched.
	 * @type {Map<string, {ws: any, refresh: any[]}>}
	 */
	const appSessionToWs = new Map();

	/**
	 * Sockets whose close hook has run. The adapter does not await the open
	 * hook, so a close can run while open waits for the subscriber or Redis.
	 * A closed socket still answers `getUserData()`, so `identify` alone does
	 * not reveal it.
	 * @type {WeakSet<object>}
	 */
	const closedSockets = new WeakSet();
	const userTabs = registrationHistory(localRefresh, closedSockets, MAX_REGISTRY_SESSIONS_PER_INSTANCE);
	const sessionTabs = sessionIdentify && registrationHistory(appSessionToWs, closedSockets, MAX_REGISTRY_SESSIONS_PER_INSTANCE);
	const socketSessions = sessionIdentify && new WeakMap();

	/**
	 * The internal user each registered socket opened under,
	 * so its close releases that registration rather than re-deriving one.
	 * @type {WeakMap<object, string>}
	 */
	const socketUsers = new WeakMap();

	/**
	 * In-flight outbound requests: ref -> { resolve, reject, timer, startTime }.
	 * Keyed by per-request UUID. Cleared on reply, timeout, or destroy.
	 * @type {Map<string, { resolve: (value: any) => void, reject: (err: Error) => void, timer: any, startTime: number }>}
	 */
	const pending = new Map();

	/**
	 * Cluster-wide userId -> instanceId map, populated by the events
	 * subscriber. Sender uses this to group `sendTo` matches by their
	 * owning instance.
	 * @type {Map<string, string>}
	 */
	const userToInstance = new Map();

	/**
	 * Shadow per-userId attribute snapshot used to keep the secondary
	 * index consistent across re-registrations and close events.
	 * @type {Map<string, Record<string, string>>}
	 */
	const userIdAttrs = new Map();

	/**
	 * Secondary index for `sendTo` lookups. Each attribute key has a
	 * value-bucketed map of userId sets. Shallow equality only.
	 * @type {Map<string, Map<string, Set<string>>>}
	 */
	const secondaryIndex = new Map();

	// Remote index entries are leases on observed Redis state, not permanent
	// ownership. A live peer need not emit another open event while refreshing.
	const remoteIndex = new Map();
	// A displaced registration can outlive several opens on the peer the
	// restore script found. Its confirmation never transfers to another tab.
	const confirmedPeers = new WeakMap();
	// A displaced tab may predate a missed forget. Its local index entry
	// cannot authorize delivery until Redis has checked the stamp.
	const restoringTabs = new Set();
	const indexChecks = new Map();
	let nextIndexCheck = Infinity;
	let indexRefresh = null;
	let bootstrapPromise = null;
	/** @type {Set<string> | null} users opened or erased during a reconcile scan */
	let reconcileTouched = null;
	// Instances that closed a user during that scan. Only a row that names one of
	// them can be older than the close.
	/** @type {Map<string, Set<string>> | null} */
	let reconcileClosed = null;
	let needsReconcile = false;
	let reconcileQueued = false;

	function removeIndex(userId) {
		const prevAttrs = userIdAttrs.get(userId);
		if (prevAttrs) unindexUser(userId, prevAttrs);
		userIdAttrs.delete(userId);
		userToInstance.delete(userId);
		remoteIndex.delete(userId);
	}

	/**
	 * An open or close here emptied the index entry, but another instance can
	 * hold the row and has no reason to announce it again. Read it with the next
	 * index check. An open event that arrives first replaces the record.
	 */
	function recheckIndex(userId) {
		if (!attributes || destroyed || userToInstance.has(userId)) return;
		remoteIndex.set(userId, { owner: null, expiresAt: 0, after: 0 });
		nextIndexCheck = 0;
	}

	function indexUser(userId, attrs) {
		if (!attrs) return;
		for (const [k, v] of Object.entries(attrs)) {
			let byValue = secondaryIndex.get(k);
			if (!byValue) {
				byValue = new Map();
				secondaryIndex.set(k, byValue);
			}
			let users = byValue.get(v);
			if (!users) {
				users = new Set();
				byValue.set(v, users);
			}
			users.add(userId);
			if (users.size >= MAX_REGISTRY_INDEX_VALUES_PER_KEY && !indexValuesWarnFired.has(k)) {
				indexValuesWarnFired.add(k);
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REGISTRY_INDEX_BUCKET, {
					attributes: { attribute: k, userIds: users.size }
				});
			}
		}
	}

	function unindexUser(userId, attrs) {
		if (!attrs) return;
		for (const [k, v] of Object.entries(attrs)) {
			const byValue = secondaryIndex.get(k);
			if (!byValue) continue;
			const users = byValue.get(v);
			if (!users) continue;
			users.delete(userId);
			if (users.size === 0) byValue.delete(v);
			if (byValue.size === 0) secondaryIndex.delete(k);
		}
	}

	function applyOpenEvent(userId, ownerInstanceId, attrs, fromScan = false, after = 0) {
		if (destroyed) return;
		if (!fromScan) reconcileTouched?.add(userId);
		indexChecks.delete(userId);
		if (ownerInstanceId !== instanceId || !localUsers.has(userId)) {
			const expiresAt = monotonicNow() + ttl * 1000;
			remoteIndex.set(userId, { owner: ownerInstanceId, expiresAt, after });
			nextIndexCheck = Math.min(nextIndexCheck, expiresAt);
		} else remoteIndex.delete(userId);
		const prevAttrs = userIdAttrs.get(userId);
		if (prevAttrs) unindexUser(userId, prevAttrs);
		userToInstance.set(userId, ownerInstanceId);
		userIdAttrs.set(userId, attrs || Object.create(null));
		indexUser(userId, attrs);
		if (userToInstance.size >= MAX_REGISTRY_USER_INDEX && !userIndexWarnFired) {
			userIndexWarnFired = true;
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REGISTRY_USER_INDEX, {
				attributes: { entries: userToInstance.size }
			});
		}
	}

	function applyCloseEvent(userId, ownerInstanceId) {
		if (reconcileClosed) {
			const closers = reconcileClosed.get(userId);
			if (closers) closers.add(ownerInstanceId);
			else reconcileClosed.set(userId, new Set([ownerInstanceId]));
		}
		// Also invalidate a read whose expired entry was already removed.
		const check = indexChecks.get(userId);
		if (check) (check.closed ??= new Set()).add(ownerInstanceId);
		if (userToInstance.get(userId) !== ownerInstanceId) return;
		// Our close hook already applied this close. An echo can arrive after
		// we restored another tab, even one whose open was too large to publish.
		if (ownerInstanceId === instanceId && localUsers.has(userId)) return;
		removeIndex(userId);
		if (ownerInstanceId !== instanceId && localUsers.has(userId)) restoreLocalUser(userId);
	}

	/**
	 * The newest socket closed here or on another instance while an older
	 * socket remains open here. Run the heartbeat's restore for that socket
	 * now instead of on the next tick. The restore writes the row only while it
	 * is absent, so a newer owner that registered meanwhile keeps it, and a
	 * restore that lands announces the open from inside the script.
	 *
	 * If the close removed the indexed owner, reserve the index entry
	 * under a pending lease. Withdraw only that lease if the restore fails.
	 * Otherwise leave the index untouched until Redis confirms the restore.
	 * After a failure the next heartbeat repeats the restore and announces it,
	 * because the row can still be in place while the index entry is gone.
	 * @param {string} userId
	 * @param {{ localClose?: boolean, claim?: boolean }} [options]
	 */
	async function restoreLocalUser(userId, { localClose = false, claim = true } = {}) {
		const command = localRefresh.get(userId);
		if (destroyed || command === undefined) return;
		const pending = command[OPEN_STAMP] === OPEN_PENDING;
		if (pending) {
			// A pending login with a stamp needs its reply to prove it may
			// restore. Send the unstamped case now during disconnect.
			const check = pendingOpen(command);
			check.localClose = localClose;
			if (!localClose || check.stamp) return;
			claim = false;
		}
		// Restoring the previous tab is part of disconnect cleanup, just
		// like the delete. A repair triggered by a peer can wait for a tick.
		const gate = localClose ? undefined : breaker;
		let release;
		try { release = guardBreaker(gate); } catch { command[OPEN_ANNOUNCE] = '1'; return; }
		const lease = attributes && claim ? { owner: instanceId, expiresAt: Infinity } : null;
		const observed = attributes && !claim ? userIdAttrs.get(userId) : undefined;
		if (lease) {
			applyOpenEvent(userId, instanceId, parseAttrsField(command[OPEN_ATTRS]));
			remoteIndex.set(userId, lease);
		}
		const withdraw = () => {
			if (lease && remoteIndex.get(userId) === lease) removeIndex(userId);
		};
		const checking = attributes && localClose;
		if (checking) restoringTabs.add(command);
		let result;
		try {
			const args = command.slice(1);
			if (pending) args[OPEN_STAMP - 1] = '';
			result = await redis[command[0]](...args, '1');
		} catch (err) {
			admittedBreaker(gate, release)?.failure(err);
			command[OPEN_ANNOUNCE] = '1';
			withdraw();
			return;
		} finally {
			if (checking) restoringTabs.delete(command);
		}
		admittedBreaker(gate, release)?.success();
		const current = localRefresh.get(userId) === command;
		if (result?.[0] === REGISTRATION_ERASED) {
			if (current) retireErased(userId, Number(result[1]));
			else withdraw();
		} else if (result === 0 || typeof result === 'string') {
			if (localClose && attributes && current && typeof result === 'string') {
				confirmedPeers.set(command, result);
			}
			withdraw();
			recheckIndex(userId);
		} else if (!localRefresh.has(userId)) dropOwnRow(userId);
		else if (attributes && current && localUsers.has(userId)) {
			confirmedPeers.delete(command);
			if (lease && remoteIndex.get(userId) === lease) remoteIndex.delete(userId);
			// A later event wins over the restore reply.
			if (!lease && userIdAttrs.get(userId) === observed) {
				applyOpenEvent(userId, instanceId, parseAttrsField(command[OPEN_ATTRS]));
			}
		}
	}

	/**
	 * Delete this instance's row for a user it no longer holds and announce
	 * the close, so peers that indexed an open for it drop the user again.
	 * @param {string} userId
	 */
	function dropOwnRow(userId) {
		if (destroyed) return;
		withdrawRow(userId);
	}

	// Both the local socket and the indexed route can belong to a login
	// that followed this erasure. They can also belong to different logins.
	// Unstamped events (older peers or a failed purge) withdraw both.
	function applyForgetEvent(userId, stamp = 0) {
		reconcileTouched?.add(userId);
		return retireErased(userId, stamp);
	}

	function pendingOpen(command, ws, stamp = 0) {
		const check = pendingChecks.get(command) ?? { stamp: 0 };
		check.stamp = Math.max(stamp, check.stamp);
		check.ws ??= ws;
		pendingChecks.set(command, check);
		return check;
	}

	function erasedTab({ ws, refresh }, stamp) {
		if (refresh[OPEN_STAMP] !== OPEN_PENDING) return Number(refresh[OPEN_STAMP]) < stamp;
		pendingOpen(refresh, ws, stamp);
		return false;
	}

	function retireErased(userId, stamp) {
		indexChecks.delete(userId);
		const command = localRefresh.get(userId);
		const current = stamp > 0 && Number(command?.[OPEN_STAMP]) >= stamp;
		const pending = stamp && command?.[OPEN_STAMP] === OPEN_PENDING;
		if (current || pending) userTabs.prune(userId, stamp, erasedTab);
		else userTabs.forget(userId);
		const indexed = userToInstance.get(userId) === instanceId ? current : remoteIndex.get(userId)?.after >= stamp;
		if (!stamp || !indexed) removeIndex(userId);
		if (current) return false;
		if (pending) {
			// Stop routing immediately. The reply may still prove this was a new
			// login, in which case only this exact open can resume it.
			pendingOpen(command, sessionToWs.get(localUsers.get(userId)), stamp);
		} else localRefresh.delete(userId);
		const sessionId = localUsers.get(userId);
		if (sessionId === undefined) return false;
		localUsers.delete(userId);
		sessionToWs.delete(sessionId);
		return true;
	}

	/**
	 * Coerce attribute values to strings for index-key consistency. Numbers
	 * and booleans round-trip via `String()`; objects/arrays/null are
	 * dropped (shallow values only).
	 *
	 * @param {Record<string, unknown> | null | undefined} raw
	 * @returns {Record<string, string>}
	 */
	function normalizeAttrs(raw) {
		const out = Object.create(null);
		if (!raw || typeof raw !== 'object') return out;
		for (const [k, v] of Object.entries(raw)) {
			if (typeof k !== 'string' || k.length === 0) continue;
			if (v === null || v === undefined) continue;
			const t = typeof v;
			if (t !== 'string' && t !== 'number' && t !== 'boolean') continue;
			out[k] = String(v);
		}
		return out;
	}

	let bootstrapped = false;
	/** Whether a scan has filled the index once. It stays usable from then on. */
	let indexLoaded = false;
	/** @type {Promise<unknown> | null} The wait for the first scan, shared by all calls. */
	let indexWait = null;

	// One-shot warn flags for the cluster-wide caps. The adapter's
	// equivalent (`topicSeqsWarnFired` in handler.js) uses the same
	// pattern: fire once when the threshold is first crossed, surface the
	// leak shape, then stay quiet so a runaway producer can't spam logs.
	let userIndexWarnFired = false;
	const indexValuesWarnFired = new Set();

	if (mRegistrySize) {
		mRegistrySize.collect(() => mRegistrySize.set(localUsers.size));
	}

	let activePlatform = null;
	let subscriber = null;
	/** @type {Promise<void> | null} the SUBSCRIBE of the current subscriber */
	let subscriberReady = null;
	/** Whether the current subscriber's SUBSCRIBE landed. */
	let subscribed = false;
	/** Consecutive refused SUBSCRIBE attempts, for the retry backoff. */
	let subscribeFailures = 0;
	/** Monotonic time before which no new subscriber is opened. */
	let nextSubscribeAt = 0;
	/** @type {unknown} the error of the last refused attempt */
	let lastSubscribeError = null;
	let heartbeatTimer = null;
	let destroyed = false;

	function requireActive() {
		if (destroyed) throw operationError('REGISTRY_DESTROYED', 'registry: destroyed');
	}

	// Serializing application data can run a getter or toJSON that shuts
	// us down. Check again before creating a pending request or publishing.
	function encodeRoute(envelope) {
		const raw = encodeEnvelope(envelope);
		requireActive();
		return raw;
	}

	function tryGuardBreaker() {
		try { return guardBreaker(breaker); } catch { return null; }
	}

	async function setEntry(userId, sessionId, attrs, ws) {
		const key = userKey(userId);
		const now = wallEpoch();
		const rawAttrs = attrs && Object.keys(attrs).length > 0 ? JSON.stringify(attrs) : '';
		const announceChannel = attributes ? eventsChannel : '';
		const announcedUser = !announceChannel ? ''
			: qualified ? '"v":1,"identity":' + JSON.stringify(identityFromKey(userId))
			: '"userId":' + JSON.stringify(userId);
		// A restore can run after Redis wrote the open but before its reply
		// arrives. Include the open in erasure checks from the start.
		const command = [
			evalCachedName(redis, REFRESH_REGISTRATION), 1, key,
			instanceId, sessionId, now, rawAttrs, ttl, announceChannel, announcedUser, OPEN_PENDING, maxEnvelopeBytes
		];
		localRefresh.set(userId, command);
		let reply;
		try {
			reply = await (announceChannel
				? evalCached(redis, OPEN_INDEXED, 1, key, instanceId, sessionId, now, ttl, rawAttrs, maxEnvelopeBytes, announceChannel,
					'{"type":"open",' + announcedUser + ',"instanceId":"' + instanceId + '","attrs":' + (rawAttrs || '{}') + '}')
				: evalCached(redis, OPEN_REGISTRATION, 1, key, instanceId, sessionId, now, ttl));
		} finally {
			const oversized = Array.isArray(reply);
			if (oversized) command[OPEN_CHANNEL] = '';
			command[OPEN_STAMP] = (oversized ? reply[0] : reply) || '';
			// A fresh login can be the first evidence of a missed forget.
			// Remove only earlier logins, even when replies arrive out of order.
			const after = Number(command[OPEN_STAMP]);
			if (after) userTabs.prune(userId, after, erasedTab);
			const check = pendingChecks.get(command);
			if (check) {
				pendingChecks.delete(command);
				if (localRefresh.get(userId) !== command) {
					if (after < check.stamp) userTabs.remove(userId, ws);
				} else if (after < check.stamp) {
					retireErased(userId, check.stamp);
				} else if ((!check.localClose || after) && !closedSockets.has(ws) && !destroyed) {
					// Disconnect already issued the unstamped restore.
					localUsers.set(userId, sessionId);
					sessionToWs.set(sessionId, ws);
					await restoreLocalUser(userId, { localClose: check.localClose, claim: !remoteIndex.has(userId) });
				}
			}
		}
	}

	function parseAttrsField(raw) {
		if (typeof raw !== 'string' || raw.length === 0) return Object.create(null);
		try {
			const parsed = JSON.parse(raw);
			return normalizeAttrs(parsed);
		} catch {
			return Object.create(null);
		}
	}

	// Erasure also has to reach peers. A missed forget can leave a remote
	// owner refreshing the very row that was deleted, so send it even while
	// the shared breaker is broken or probing without settling another probe.
	// When an earlier del already recorded a breaker failure, skip sendRegardless
	// so a surviving publish does not reset breaker.failures back to zero.
	async function announceForget(userId, stamp, recordOutcome = true) {
		const raw = encodeEnvelope({ ...userEvent('forget', userId), stamp });
		const send = () => evalCached(redis, ANNOUNCE_EVENT, 1, userKey(userId), eventsChannel, raw);
		if (recordOutcome) await sendRegardless(breaker, send);
		else await send();
	}

	function incompleteErasure(removed, cause) {
		const error = operationError('ERASURE_INCOMPLETE', 'registry: purgeUser could not confirm complete erasure');
		return Object.assign(error, { cause: withoutCommandData(cause), erasureIncomplete: true, removed });
	}

	async function publishEvent(envelope, userId) {
		// Close events and ownership cleanup are the last chance to withdraw
		// a route. Send them even with an open breaker, without a verdict.
		try {
			const raw = encodeEnvelope(envelope);
			await evalCached(redis, ANNOUNCE_EVENT, 1, userKey(userId), eventsChannel, raw);
		} catch {
			// Best-effort: a missed event leaves the cluster's index slightly
			// stale until the next refresh / reconnect. The Redis hash stays
			// authoritative.
		}
	}

	/** Delete this instance's row and, where others index the user, announce the close. */
	async function withdrawRow(userId) {
		const key = userKey(userId);
		let event = null;
		if (attributes) {
			try { event = encodeEnvelope(userEvent('close', userId)); } catch { /* too large for every peer as well */ }
		}
		let deleted = 0;
		try {
			deleted = event === null
				? await evalCached(redis, COMPARE_AND_DELETE, 1, key, instanceId)
				: await evalCached(redis, CLOSE_REGISTRATION, 1, key, instanceId, eventsChannel, event);
		} catch {
			// Best-effort; sliding TTL backstops a missed delete.
		}
		// Not deleted: another instance holds the row, or Redis did not answer.
		if (deleted !== 1) recheckIndex(userId);
	}

	/**
	 * Record this instance as the owner of an app session. Stores
	 * `{instanceId, ts}` under `regsess:{sessionId}` with a sliding TTL - no
	 * transport id is stored because the inbound `request-session` path resolves
	 * the socket by app-session id (via `appSessionToWs`) on the owning instance.
	 * Most-recent-open-wins: a session that resumes on a new socket (anywhere in
	 * the cluster) overwrites the owner field, exactly like the userId entry,
	 * and is sent the same way: whatever the breaker says, without a verdict.
	 */
	function setSessionEntry(sessionId, now) {
		return evalCached(redis, OPEN_APP_SESSION, 1, sessionKey(sessionId), instanceId, now, ttl);
	}

	/** The row of an app session, or null without one. Rejects when it cannot be read. */
	async function readSession(sessionId) {
		const result = await withBreaker(breaker, () => redis.hgetall(sessionKey(sessionId)));
		if (!result || !result.instanceId) return null;
		return { instanceId: result.instanceId, ts: Number(result.ts) || 0 };
	}

	async function lookupSession(sessionId) {
		try { return await readSession(sessionId); } catch { return null; }
	}

	/** `locateUser` for an app session. */
	async function locateSession(sessionId) {
		try { return await readSession(sessionId); } catch (error) {
			if (activePlatform && appSessionToWs.has(sessionId)) return { instanceId };
			throw error;
		}
	}

	async function deleteSessionIfOurs(sessionId) {
		const key = sessionKey(sessionId);
		try {
			await evalCached(redis, COMPARE_AND_DELETE, 1, key, instanceId);
		} catch {
			// Best-effort; sliding TTL backstops a missed delete.
		}
	}

	async function registerAppSession(sessionId, ws) {
		// Per-instance cap (same limit as the userId path): skip
		// past it so a connection storm or a sessionIdentify returning unique
		// per-call values can't exhaust process memory. The session is unroutable
		// from this instance until a later open finds headroom below the cap.
		const previous = appSessionToWs.get(sessionId);
		if (!previous && !sessionTabs.hasRoom()) return;
		// Last-write-wins resume: a session reconnecting (same id, new socket) flips
		// the local entry to the live ws, mirroring the userId multi-device rule.
		const now = cachedNow();
		const refresh = [evalCachedName(redis, REFRESH_APP_SESSION), 1, sessionKey(sessionId), instanceId, now, ttl];
		if (previous && previous.ws !== ws) {
			sessionTabs.remove(sessionId, ws);
			sessionTabs.keep(sessionId, previous.ws, sessionId, previous.refresh);
		}
		appSessionToWs.set(sessionId, { ws, refresh });
		socketSessions.set(ws, sessionId);
		try {
			await setSessionEntry(sessionId, now);
		} catch {
			// Best-effort: the local map is populated so the session is reachable
			// from this instance until the heartbeat restores the row.
		}
	}

	/**
	 * Keep the instance row while another tab holds the app session. The
	 * ws-identity guard means a session that already resumed on a newer socket
	 * is not deregistered by the older socket's late close - last-write-wins.
	 * @param {string} sessionId
	 * @param {any} ws
	 * @param {Promise<void>[]} writes collects the Redis write, issued at once
	 * @returns {Promise<void>[]}
	 */
	function releaseAppSession(sessionId, ws, writes) {
		if (appSessionToWs.get(sessionId)?.ws !== ws) {
			sessionTabs.remove(sessionId, ws);
			return writes;
		}
		const previous = sessionTabs.take(sessionId);
		if (previous) appSessionToWs.set(sessionId, { ws: previous.ws, refresh: previous.refresh });
		else {
			appSessionToWs.delete(sessionId);
			writes.push(deleteSessionIfOurs(sessionId));
		}
		return writes;
	}

	// Not async itself: opening a connection creates one promise less, which
	// shows when thousands reconnect at once.
	function registerUser(ws) {
		// A throwing identify or getUserData registers nothing.
		let userId, ud;
		try {
			userId = socketUser(ws);
			if (!userId) return;
			ud = ws.getUserData ? ws.getUserData() : {};
		} catch { return; }
		const sessionId = sessionIdOf(ws, ud);
		if (!sessionId) return;

		// Per-instance state cap. Skip registration past the cap so a
		// runaway connection storm or an identify() returning unique
		// per-call values can't exhaust process memory. The user is
		// anonymous from the registry's POV until the next reconnect
		// that finds the cap below the threshold.
		if (!localRefresh.has(userId) && !userTabs.hasRoom()) {
			return;
		}

		// A rejected replacement must leave the live socket and its
		// heartbeat intact.
		const attrs = normalizeAttrs(attributes ? attributes(ws) : undefined);
		const refresh = localRefresh.get(userId);
		if (refresh) {
			const prevSession = refresh[OPEN_SESSION];
			const previous = pendingChecks.get(refresh)?.ws ?? sessionToWs.get(prevSession);
			if (previous && previous !== ws) {
				userTabs.remove(userId, ws);
				userTabs.keep(userId, previous, prevSession, refresh);
			}
			sessionToWs.delete(prevSession);
			localRefresh.delete(userId);
		}
		localUsers.set(userId, sessionId);
		sessionToWs.set(sessionId, ws);
		socketUsers.set(ws, userId);

		// Update our own view of the secondary index synchronously
		// before the broadcast lands - self-targeting `sendTo` calls
		// fired between the open hook and the events round trip
		// still match against this newly-registered user.
		if (attributes) applyOpenEvent(userId, instanceId, attrs);

		return setEntry(userId, sessionId, attrs, ws);
	}

	/**
	 * Drop the user `ws` holds, delete this instance's row and announce the
	 * close. Every Redis write is issued before the caller's first await.
	 * @param {string} userId
	 * @param {any} ws
	 * @param {Promise<void>[]} writes
	 * @returns {Promise<void>[]}
	 */
	function releaseUser(userId, ws, writes) {
		const sessionId = localUsers.get(userId);
		// Closing a displaced socket must leave the active registration alone.
		if (sessionId && sessionToWs.get(sessionId) !== ws) {
			userTabs.remove(userId, ws);
			return writes;
		}
		if (!sessionId) {
			// A suspended open still owns the row until its reply arrives. A
			// close from the socket it replaced cannot delete that row.
			const suspended = pendingChecks.get(localRefresh.get(userId))?.ws;
			if (suspended && suspended !== ws) {
				userTabs.remove(userId, ws);
				return writes;
			}
			if (suspended) localRefresh.delete(userId);
		}
		if (sessionId) {
			localUsers.delete(userId);
			localRefresh.delete(userId);
			sessionToWs.delete(sessionId);
			// Pairs with the open hook's two writes; either both maps
			// reflect the user or neither does.
			assert(
				localUsers.size === sessionToWs.size,
				'registry.session-shadow.consistency',
				{ localUsers: localUsers.size, sessionToWs: sessionToWs.size }
			);
		}
		const previous = userTabs.take(userId);
		// Send the close before the restore on the same connection. Never
		// replace a newer remote entry in the attribute index with ours.
		writes.push(withdrawRow(userId));
		const claim = attributes && userToInstance.get(userId) === instanceId;
		if (attributes) applyCloseEvent(userId, instanceId);
		if (previous) {
			if (!pendingChecks.get(previous.refresh)?.stamp) {
				localUsers.set(userId, previous.sessionId);
				sessionToWs.set(previous.sessionId, previous.ws);
			}
			localRefresh.set(userId, previous.refresh);
			writes.push(restoreLocalUser(userId, { localClose: true, claim }));
		}
		return writes;
	}

	async function lookup(target) {
		const userId = qualified ? identityKey(targetIdentity(target, 'registry.lookup')) : target;
		try { return await readUser(userId); } catch { return null; }
	}

	/** The row of a user, or null without one. Rejects when it cannot be read. */
	async function readUser(userId) {
		const observed = userIdAttrs.get(userId);
		const result = await withBreaker(breaker, () => redis.hgetall(userKey(userId)));
		if (!result || !result.instanceId) {
			if (!localUsers.has(userId) && userIdAttrs.get(userId) === observed) {
				reconcileTouched?.add(userId);
				indexChecks.delete(userId);
				removeIndex(userId);
			}
			return null;
		}
		return {
			instanceId: result.instanceId,
			sessionId: result.sessionId || '',
			ts: Number(result.ts) || 0,
			attrs: parseAttrsField(result.attrs)
		};
	}

	/**
	 * Where to deliver to a user: the row, or null for a user without one.
	 * When the row cannot be read, a socket on this instance is used in its
	 * place. Without such a socket the read error is thrown, because the user
	 * may be connected elsewhere.
	 */
	async function locateUser(userId) {
		try { return await readUser(userId); } catch (error) {
			const sessionId = localUsers.get(userId);
			if (activePlatform && sessionToWs.has(sessionId)) return { instanceId, sessionId };
			throw error;
		}
	}

	/** Reject a request whose target could not be looked up. */
	function lookupFailed(message, error) {
		requireActive();
		mRequests?.inc({ result: 'error' });
		throw Object.assign(operationError('REGISTRY_LOOKUP_FAILED', message), { cause: withoutCommandData(error) });
	}

	/**
	 * Open the subscriber once and return its SUBSCRIBE attempt. Callers that
	 * arrive while it is in flight share the same attempt. A refused or failed
	 * SUBSCRIBE tears the connection down and clears the slot, so a later call
	 * opens a fresh one instead of finding a subscriber that never subscribed.
	 *
	 * Retries are bounded: after a refusal no new connection is opened until a
	 * backoff (doubling from one second, capped at the heartbeat interval)
	 * runs out, and the heartbeat retries on its own. Without the bound a
	 * persistent refusal (an ACL that denies the channels) opened and tore
	 * down one connection per call. Returns null while the backoff holds or
	 * after destroy().
	 *
	 * The heartbeat starts on the first call, not on a landed SUBSCRIBE: TTL
	 * refresh of the entries this instance writes does not depend on the
	 * subscription.
	 * @param {any} [platform]
	 * @returns {Promise<void> | null}
	 */
	function startSubscriber(platform) {
		activePlatform = platform || activePlatform;
		if (destroyed) return null;
		if (!heartbeatTimer) {
			heartbeatTimer = setIntervalTimer(heartbeatTick, heartbeatInterval);
			if (heartbeatTimer.unref) heartbeatTimer.unref();
		}
		if (subscriberReady) return subscriberReady;
		if (subscribeFailures > 0 && monotonicNow() < nextSubscribeAt) return null;
		const sub = openSubscriber(client, 'registry');
		subscriber = sub;
		sub.on('error', (err) => {
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REGISTRY_SUBSCRIBER, { error: err });
		});
		sub.on('message', (ch, raw) => {
			if (ch === ownPushChannel) {
				if (!busValidator.acceptRaw(raw)) return;
				let envelope;
				try { envelope = JSON.parse(raw); } catch { return; }
				handleInbound(envelope);
				return;
			}
			if (ch === eventsChannel) {
				if (!busValidator.acceptRaw(raw)) return;
				let envelope;
				try { envelope = JSON.parse(raw); } catch { return; }
				handleRegistryEvent(envelope);
			}
		});
		sub.on(SUBSCRIBER_RESTORED, () => {
			if (subscriber !== sub || destroyed) return;
			// Re-verify locally-owned rows immediately so any user erased while
			// the subscriber missed pub/sub is retired without waiting for the
			// next heartbeat tick, and reconcile the remote attribute index
			// without clearing live entries while the scan runs.
			if (localRefresh.size > 0) refreshTtls();
			if (attributes) {
				needsReconcile = true;
				if (bootstrapPromise) reconcileQueued = true;
				else startBootstrap();
			}
		});
		const ready = sub.subscribe(ownPushChannel, eventsChannel).then(() => {
			// destroy() ran while the SUBSCRIBE was in flight.
			if (subscriber !== sub) return;
			subscribed = true;
			subscribeFailures = 0;
			lastSubscribeError = null;
			// Bootstrap the secondary index from existing entries. Subscribe
			// first (so we don't miss live events fired during the SCAN), then
			// SCAN; live events that race with the SCAN are idempotent under
			// set semantics. Skipped when no `attributes` option was supplied
			// since neither the index nor `sendTo` would have anything to do.
			startBootstrap();
		}, (err) => {
			if (subscriber === sub) {
				subscriber = null;
				subscriberReady = null;
				subscribeFailures++;
				lastSubscribeError = err;
				const backoff = SUBSCRIBE_RETRY_BASE_MS * 2 ** Math.min(subscribeFailures - 1, 20);
				nextSubscribeAt = monotonicNow() + Math.min(backoff, heartbeatInterval);
			}
			closeConnection(sub);
			throw err;
		});
		// A caller that does not await the attempt must not surface an
		// unhandled rejection; the failure is recorded above.
		ready.catch(() => {});
		subscriberReady = ready;
		return ready;
	}

	/**
	 * Wait for the subscriber where the caller needs the reply channel
	 * (`request`, `requestSession`). Shares an in-flight attempt; while the
	 * retry backoff holds it fails at once with the last refusal instead of
	 * opening another connection.
	 * @returns {Promise<void>}
	 */
	async function requireSubscriber() {
		const ready = startSubscriber(activePlatform);
		if (ready) {
			try { return await ready; }
			catch (error) {
				requireActive();
				throw error;
			}
		}
		requireActive();
		// Only the retry backoff returns no attempt, and it is set together
		// with the refusal that started it.
		throw lastSubscribeError;
	}

	/**
	 * Let an in-flight or fresh SUBSCRIBE settle before this instance
	 * advertises a user, so peers do not route to a push channel nobody
	 * listens on yet. Never throws: registration and local delivery do not
	 * depend on the subscription, and a refusal is retried with backoff.
	 * @param {any} [platform]
	 * @returns {Promise<void>}
	 */
	async function settleSubscriber(platform) {
		const ready = startSubscriber(platform);
		if (ready) { try { await ready; } catch { /* recorded; retried with backoff */ } }
	}

	function startBootstrap() {
		if (destroyed || !subscribed || !attributes || bootstrapPromise) return;
		if (bootstrapped && !needsReconcile) return;
		const reconcile = needsReconcile;
		needsReconcile = false;
		bootstrapped = true;
		bootstrapPromise = bootstrapIndex(reconcile).then(() => {
			// A scan with unreadable rows has cleared the flag again.
			if (bootstrapped) indexLoaded = true;
		}, () => {
			bootstrapped = false;
			if (reconcile) needsReconcile = true;
		}).finally(() => {
			bootstrapPromise = null;
			if (reconcileQueued && !destroyed && subscribed) {
				reconcileQueued = false;
				startBootstrap();
			}
		});
	}

	/**
	 * Subscribe and let the first scan finish, so an instance without sockets
	 * does not answer from an empty index. Never throws. After a refusal the
	 * heartbeat retries, and callers use the index as it is.
	 */
	async function loadIndex() {
		await settleSubscriber();
		while (!indexLoaded && bootstrapPromise) await bootstrapPromise;
	}

	function reconcileIndex() {
		if (indexRefresh) return indexRefresh;
		if (destroyed || nextIndexCheck === Infinity || monotonicNow() < nextIndexCheck) return null;
		const now = monotonicNow();
		const due = [];
		nextIndexCheck = Infinity;
		for (const [userId, record] of remoteIndex) {
			if (record.owner !== null && localUsers.has(userId)) {
				nextIndexCheck = Math.min(nextIndexCheck, now + heartbeatInterval);
				continue;
			}
			if (record.expiresAt > now) {
				nextIndexCheck = Math.min(nextIndexCheck, record.expiresAt);
				continue;
			}
			indexChecks.set(userId, record);
			due.push([userId, record]);
		}
		if (due.length === 0) return null;
		indexRefresh = (async () => {
			let retryDue = false;
			try {
				if (destroyed) { bootstrapped = false; return; }
				for (let offset = 0; offset < due.length && !destroyed; offset += 100) {
					const batch = due.slice(offset, offset + 100);
					const results = await readRows(() => execMultiSlot(redis, batch.map(([userId]) => ['hgetall', userKey(userId)])));
					for (let i = 0; i < batch.length; i++) {
						const [userId, record] = batch[i];
						if (destroyed || indexChecks.get(userId) !== record) continue;
						indexChecks.delete(userId);
						const [err, entry] = results[i] || [];
						if (err) {
							retryDue = true;
							continue;
						}
						const local = localUsers.has(userId);
						const owner = entry?.instanceId;
						const own = owner === instanceId;
						// Not a row this instance left behind, nor one closed meanwhile.
						if (owner && !record.closed?.has(owner) && (local ? record.owner === null : !own)) {
							applyOpenEvent(userId, owner, parseAttrsField(own ? localRefresh.get(userId)?.[OPEN_ATTRS] : entry.attrs), false, Number(entry.__after__));
						} else if (!local) {
							removeIndex(userId);
						} else {
							retryDue = true;
						}
					}
				}
			} catch {
				retryDue = true;
				bootstrapped = false;
			} finally {
				for (const [userId, record] of due) {
					if (indexChecks.get(userId) === record) indexChecks.delete(userId);
				}
				if (retryDue && !destroyed) {
					nextIndexCheck = Math.min(nextIndexCheck, now);
				}
			}
		})().finally(() => { indexRefresh = null; });
		return indexRefresh;
	}

	// One admission and verdict per batch. A partial failure still returns
	// the other rows, and schedules a fresh bootstrap for the missing ones.
	async function readRows(read) {
		const release = guardBreaker(breaker);
		try {
			const results = await read();
			const error = firstCommandError(results);
			if (error) {
				bootstrapped = false;
				admittedBreaker(breaker, release)?.failure(error);
			} else admittedBreaker(breaker, release)?.success();
			return results;
		} catch (err) {
			admittedBreaker(breaker, release)?.failure(err);
			throw err;
		}
	}

	async function bootstrapIndex(reconcile) {
		const pattern = userKeyPattern();
		/** @type {unknown} */
		let failure = null;
		const seen = new Set();
		// A master that cannot be read does not hold up the others. The next
		// heartbeat scans again.
		async function scanAll(state) {
			try {
				await visitMasters(redis, async (node) => {
					if (destroyed) return;
					try { await bootstrapFromNode(node, pattern, seen, state); } catch (error) { failure ??= error; }
				}, { partial: true });
			} catch (error) { failure ??= error; }
		}
		if (!reconcile) {
			await scanAll(null);
			if (failure) throw failure;
			return;
		}
		// Reconcile into a fresh map without clearing the live index while SCAN
		// runs, so `sendTo` never sees an empty window during reconnect. Any live
		// open/close/forget event that arrives during the scan takes precedence.
		const priorRemote = new Set();
		for (const [userId, owner] of userToInstance) {
			if (owner !== instanceId || !localUsers.has(userId)) priorRemote.add(userId);
		}
		const touched = new Set();
		const scanned = new Map();
		const state = { scanned, hadError: false };
		const closed = new Map();
		reconcileTouched = touched;
		reconcileClosed = closed;
		try {
			await scanAll(state);
			if (destroyed) return;
			for (const [userId, entry] of scanned) {
				if (touched.has(userId) || closed.get(userId)?.has(entry.instanceId)) continue;
				applyOpenEvent(userId, entry.instanceId, entry.attrs, true, entry.after);
			}
			if (!state.hadError && !failure) {
				for (const userId of priorRemote) {
					if (scanned.has(userId) || touched.has(userId)) continue;
					removeIndex(userId);
				}
			} else {
				bootstrapped = false;
				needsReconcile = true;
			}
		} finally {
			if (reconcileTouched === touched) reconcileTouched = reconcileClosed = null;
		}
	}

	async function bootstrapFromNode(node, pattern, seen, reconcileState) {
		let cursor = '0';
		do {
			const scanRes = await withBreaker(breaker, () => node.scan(cursor, 'MATCH', pattern, 'COUNT', 100));
			cursor = scanRes[0];
			const keys = (scanRes[1] || []).filter((k) => !seen.has(k));
			if (keys.length === 0) continue;
			for (const k of keys) seen.add(k);

			// Pipelined HGETALL: one round-trip per SCAN batch (up to 100
			// keys) instead of N serial round-trips. On Cluster, the keys
			// returned by SCAN all belong to this master's slot range, so
			// the pipeline executes locally on `node`.
			let results;
			const checks = reconcileState ? null : keys.map((key) => {
				const userId = userIdFromKey(key);
				if (!userId || indexChecks.has(userId)) return null;
				const record = {};
				indexChecks.set(userId, record);
				return { userId, record };
			});
			try {
				const pipe = node.pipeline();
				const prefixLength = node.options?.keyPrefix?.length || 0;
				for (const k of keys) pipe.hgetall(k.slice(prefixLength));
				results = await readRows(() => pipe.exec());
			} catch (err) {
				if (checks) {
					for (const check of checks) {
						if (check && indexChecks.get(check.userId) === check.record) indexChecks.delete(check.userId);
					}
				}
				throw err;
			}

			if (destroyed) return;
			for (let i = 0; i < keys.length; i++) {
				const tuple = (results && results[i]) || [];
				const err = tuple[0];
				const entry = tuple[1];
				if (reconcileState) {
					if (err) {
						reconcileState.hadError = true;
						continue;
					}
					if (!entry || !entry.instanceId) continue;
					const userId = userIdFromKey(keys[i]);
					if (!userId) continue;
					reconcileState.scanned.set(userId, { instanceId: entry.instanceId, attrs: parseAttrsField(entry.attrs), after: Number(entry.__after__) });
					continue;
				}
				const check = checks[i];
				if (!check || indexChecks.get(check.userId) !== check.record) continue;
				indexChecks.delete(check.userId);
				if (err || !entry || !entry.instanceId) continue;
				if (check.record.closed?.has(entry.instanceId)) continue;
				// Strip the prefix back off to recover the userId. Both
				// keyPrefix (registry-level) and the client's own keyPrefix
				// stack on the front of the key.
				const userId = userIdFromKey(keys[i]);
				if (!userId) continue;
				const attrs = parseAttrsField(entry.attrs);
				applyOpenEvent(userId, entry.instanceId, attrs, true, Number(entry.__after__));
			}
		} while (cursor !== '0');
	}

	function userIdFromKey(fullKey) {
		// Recover the userId by stripping the longest common prefix the
		// registry knows about. The full key is `client.keyPrefix +
		// keyPrefix + 'conns:' + userId`. `client.key(...)` builds it; we
		// invert by matching the same prefix back off. A qualified key whose
		// segment is not a canonical identity is skipped, never guessed at.
		const builtPrefix = (redis.options?.keyPrefix || '') + client.key(keyPrefix + usersNs);
		if (!fullKey.startsWith(builtPrefix)) return null;
		const userId = fullKey.slice(builtPrefix.length);
		return !qualified || identityFromKey(userId) !== null ? userId : null;
	}

	/** The internal user string an inbound event names, or null. */
	function eventUser(envelope) {
		if (!qualified) return typeof envelope.userId === 'string' ? envelope.userId : null;
		if (envelope.v !== 1) return null;
		let identity;
		try { identity = readIdentity(envelope.identity, 'registry'); } catch { return null; }
		return identity === null ? null : identityKey(identity);
	}

	function handleRegistryEvent(envelope) {
		if (!envelope || typeof envelope !== 'object') return;
		const { type, instanceId: ownerInstanceId } = envelope;
		const userId = eventUser(envelope);
		if (userId === null || typeof ownerInstanceId !== 'string') return;
		// An owner id becomes the routing target for that user's `sendTo` and
		// `send` traffic, so it needs the same shape pin `replyTo` gets. A
		// single forged `open` naming an id nobody listens on redirects a
		// LOCALLY connected user's frames to a dead push channel, and the
		// blackhole persists until that user reconnects.
		if (!INSTANCE_ID_RE.test(ownerInstanceId)) {
			mBusDropped?.inc({ reason: 'instance_id' });
			return;
		}
		// Drop an unknown type quietly. This channel is reachable by anyone
		// with bus write access, and the previous `assert` here logged once
		// per envelope in production (an unbounded log amplifier from a
		// single forged publisher) and THREW in test mode, inside a
		// subscriber callback where nothing catches it. The counter carries
		// the same signal without either failure mode.
		if (type !== 'open' && type !== 'close' && type !== 'forget') {
			mBusDropped?.inc({ reason: 'type' });
			return;
		}
		if (type === 'open') {
			// A queued open for a displaced tab cannot replace the current
			// local snapshot. Its successor might have no announcement.
			const local = ownerInstanceId === instanceId && localRefresh.get(userId);
			if (local && (!localUsers.has(userId) || userToInstance.get(userId) === instanceId)) return;
			const attrs = local ? parseAttrsField(local[OPEN_ATTRS]) : normalizeAttrs(envelope.attrs);
			applyOpenEvent(userId, ownerInstanceId, attrs, false, Number.isSafeInteger(envelope.after) ? envelope.after : 0);
		} else if (type === 'close') {
			applyCloseEvent(userId, ownerInstanceId);
		} else if (type === 'forget') {
			const stamp = Number.isSafeInteger(envelope.stamp) && envelope.stamp > 0 ? envelope.stamp : 0;
			// Successful erasure already removed the row and fences restores.
			// Only an unstamped withdrawal needs best-effort owner cleanup.
			if (applyForgetEvent(userId, stamp) && !stamp && ownerInstanceId !== instanceId) dropOwnRow(userId);
		}
	}

	// A refresh queued behind a busy Redis owner skips the entries that left
	// this instance before it runs.
	const userKeyPrefix = client.key(keyPrefix + usersNs);
	const sessionKeyPrefix = client.key(keyPrefix + 'regsess:');
	function refreshKey(command) { return command[2]; }
	function currentRefresh(command) {
		if (destroyed) return false;
		const key = refreshKey(command);
		if (key.startsWith(sessionKeyPrefix)) return appSessionToWs.get(key.slice(sessionKeyPrefix.length))?.refresh === command;
		return localRefresh.get(key.slice(userKeyPrefix.length)) === command;
	}
	const RENEWED = [null, 1];
	// A server behind a proxy that shards takes only keys of one slot together.
	let eachAlone = false;
	async function renewTogether(commands, batch, results) {
		if (eachAlone) return batch;
		const left = [], packs = [];
		let pack;
		for (const index of batch) {
			const command = commands[index], key = refreshKey(command);
			if (command[OPEN_ANNOUNCE] === '1') { left.push(index); continue; }
			if (pack === undefined || pack.indexes.length === RENEWED_TOGETHER) packs.push(pack = { indexes: [], keys: [], sessions: [] });
			pack.indexes.push(index);
			pack.keys.push(key);
			pack.sessions.push(key.startsWith(sessionKeyPrefix) ? '' : command[OPEN_SESSION]);
		}
		await inOneWrite(redis, () => Promise.all(packs.map(async ({ indexes, keys, sessions }) => {
			try {
				const renewed = await evalCached(redis, RENEW_REGISTRATIONS, keys.length, ...keys, instanceId, ttl, ...sessions);
				for (let i = 0; i < indexes.length; i++) {
					if (renewed[i] === 1) results[indexes[i]] = RENEWED;
					else left.push(indexes[i]);
				}
			} catch (error) {
				if (isReplyError(error)) {
					if (error.message.startsWith('CROSSSLOT')) eachAlone = true;
					left.push(...indexes);
				} else for (const index of indexes) results[index] = [error, undefined];
			}
		})));
		return left;
	}
	const refreshKeys = coalescedByOwner(redis, {
		together: renewTogether,
		key: refreshKey,
		current: currentRefresh,
		currentCommand: currentRefresh,
		// A refresh that waited for a busy owner runs only while the breaker is
		// healthy; a tick probes through its own admission.
		admit: breaker ? () => breaker.isHealthy : null,
		onSettled(commands, results) {
			if (!results || destroyed) return;
			for (let i = 0; i < results.length; i++) {
				const tuple = results[i];
				if (!tuple || tuple[0] !== null) continue;
				const command = commands[i];
				const repeated = command[OPEN_ANNOUNCE] === '1' && tuple[1] !== 0;
				if (repeated) command.length = OPEN_ANNOUNCE;
				// An oversized open has no announcement channel. Even a renewal
				// can repair the index after a delayed event from a former owner.
				const unannounced = attributes && command[OPEN_CHANNEL] === '';
				const erased = tuple[1]?.[0] === REGISTRATION_ERASED;
				if (!erased && !repeated && tuple[1] !== REGISTRATION_RESTORED &&
					!(unannounced && tuple[1] === 1)) continue;
				const key = refreshKey(command);
				if (!key.startsWith(userKeyPrefix)) continue;
				const userId = key.slice(userKeyPrefix.length);
				if (localRefresh.get(userId) !== command) continue;
				if (erased) retireErased(userId, Number(tuple[1][1]));
				else if (attributes && localUsers.has(userId)) {
					if (typeof tuple[1] === 'string') {
						confirmedPeers.set(command, tuple[1]);
						recheckIndex(userId);
						continue;
					}
					const indexed = userToInstance.get(userId);
					if (unannounced ? indexed !== instanceId : repeated && indexed === undefined) {
						applyOpenEvent(userId, instanceId, parseAttrsField(command[OPEN_ATTRS]));
					}
					confirmedPeers.delete(command);
				}
			}
			if (nextIndexCheck === 0) reconcileIndex();
		},
		onComplete(cycle) {
			if (!cycle.context) return;
			const admitted = admittedBreaker(breaker, cycle.context);
			if (cycle.error !== null) admitted?.failure(cycle.error);
			else if (cycle.total > 0) admitted?.success();
			// A tick that reached no owner returns the probe it was admitted with.
			cycle.context?.();
		}
	});
	const refreshTtls = coalescedWork(() => {
		if (destroyed) return;
		if (localRefresh.size === 0 && appSessionToWs.size === 0) { refreshKeys([]); return; }
		let releaseAdmission;
		try { releaseAdmission = guardBreaker(breaker); } catch { return; }
		// Refresh TTL on every locally-owned entry (users + app sessions) in
		// bounded pipelines, one refresh at a time per Redis owner.
		const commands = [];
		for (const command of localRefresh.values()) commands.push(command);
		for (const binding of appSessionToWs.values()) commands.push(binding.refresh);
		refreshKeys(commands, releaseAdmission);
	});

	function heartbeatTick() {
		if (destroyed) return;
		if (!subscribed) startSubscriber(activePlatform);
		startBootstrap();
		reconcileIndex();
		refreshTtls();
	}

	function handleInbound(envelope) {
		if (!envelope || typeof envelope !== 'object') return;
		switch (envelope.type) {
			case 'request': handleInboundRequest(envelope); break;
			case 'request-session': handleInboundSessionRequest(envelope); break;
			case 'reply': handleInboundReply(envelope); break;
			case 'coalesced': handleInboundCoalesced(envelope); break;
			case 'send': handleInboundSend(envelope); break;
			case 'sendTo': handleInboundSendTo(envelope); break;
			default: /* unknown type, ignore for forward compatibility */ break;
		}
	}

	// An open event alone cannot redirect a local connection. Match the
	// indexed owner to the peer Redis confirmed for this registration.
	function cohortOwner(userId) {
		if (restoringTabs.size && restoringTabs.has(localRefresh.get(userId))) return null;
		const owner = userToInstance.get(userId);
		if (!owner || owner === instanceId) return instanceId;
		if (!localUsers.has(userId)) return owner;
		return confirmedPeers.get(localRefresh.get(userId)) === owner ? owner : instanceId;
	}

	function handleInboundSendTo(env) {
		const { criteria, topic, event, data } = env;
		if (!activePlatform || !criteria || typeof criteria !== 'object') return;
		if (typeof topic !== 'string' || typeof event !== 'string') return;
		const matches = resolveMatches(criteria);
		if (matches.size === 0) return;
		for (const userId of matches) {
			// A displaced local tab can match another owner's indexed
			// attributes when this instance also serves other recipients.
			const sessionId = localUsers.get(userId);
			if (!sessionId || cohortOwner(userId) !== instanceId) continue;
			const ws = sessionToWs.get(sessionId);
			if (!ws) continue;
			try {
				activePlatform.send(ws, topic, event, data);
			} catch {
				// fire-and-forget: a thrown send surfaces as a missing frame
				// on the wire. sendTo callers needing a delivery signal
				// should fan out via registry.request per userId.
			}
		}
	}

	function handleInboundSend(env) {
		const { sessionId, topic, event, data } = env;
		if (typeof sessionId !== 'string' || typeof topic !== 'string' || typeof event !== 'string') return;
		const ws = inboundOwns(env, sessionId) ? sessionToWs.get(sessionId) : undefined;
		if (!ws || !activePlatform) {
			mSends?.inc({ result: 'late' });
			return;
		}
		try {
			activePlatform.send(ws, topic, event, data);
		} catch {
			// fire-and-forget: a thrown send on the receiver surfaces as a
			// missing frame on the wire. Callers needing a delivery signal
			// should use registry.request instead.
		}
	}

	function handleInboundCoalesced(env) {
		const { sessionId, key, topic, event, data } = env;
		if (typeof sessionId !== 'string' || typeof key !== 'string') return;
		const ws = inboundOwns(env, sessionId) ? sessionToWs.get(sessionId) : undefined;
		if (!ws || !activePlatform) {
			mCoalesced?.inc({ result: 'late' });
			return;
		}
		try {
			activePlatform.sendCoalesced(ws, { key, topic, event, data });
		} catch {
			// fire-and-forget: a thrown sendCoalesced on the receiver
			// surfaces as a missing frame on the wire, which the next
			// per-key send will overwrite anyway.
		}
	}

	async function handleInboundRequest(env) {
		const { ref, sessionId, event, data, replyTo } = env;
		if (typeof ref !== 'string' || typeof sessionId !== 'string' || typeof event !== 'string') {
			mBusDropped?.inc({ reason: 'shape' });
			return;
		}
		if (typeof replyTo !== 'string' || !INSTANCE_ID_RE.test(replyTo)) {
			mBusDropped?.inc({ reason: 'reply_to' });
			return;
		}
		const timeoutMs = inboundTimeoutMs(env.timeoutMs);
		const ws = inboundOwns(env, sessionId) ? sessionToWs.get(sessionId) : undefined;
		if (!ws || !activePlatform) {
			await sendReplyEnvelope(replyTo, ref, undefined, 'offline');
			return;
		}
		try {
			const reply = await activePlatform.request(ws, event, data, { timeoutMs });
			await sendReplyEnvelope(replyTo, ref, reply, null);
		} catch (err) {
			const message = (err && err.message) ? err.message : 'handler error';
			await sendReplyEnvelope(replyTo, ref, undefined, message);
		}
	}

	/**
	 * Owner-side handler for a routed `requestSession`. Resolves the socket by
	 * app-session id against this instance's local `appSessionToWs` map (the
	 * session migrated here on its last open), then runs the local
	 * `platform.request` and answers on the origin's push channel. The reply
	 * travels as a normal `reply` envelope, so `handleInboundReply` resolves it
	 * unchanged - the session path reuses the userId path's whole reply machinery.
	 */
	async function handleInboundSessionRequest(env) {
		const { ref, sessionId, event, data, replyTo } = env;
		if (typeof ref !== 'string' || typeof sessionId !== 'string' || typeof event !== 'string') {
			mBusDropped?.inc({ reason: 'shape' });
			return;
		}
		if (typeof replyTo !== 'string' || !INSTANCE_ID_RE.test(replyTo)) {
			mBusDropped?.inc({ reason: 'reply_to' });
			return;
		}
		const timeoutMs = inboundTimeoutMs(env.timeoutMs);
		const ws = appSessionToWs.get(sessionId)?.ws;
		if (!ws || !activePlatform) {
			await sendReplyEnvelope(replyTo, ref, undefined, 'offline');
			return;
		}
		try {
			const reply = await activePlatform.request(ws, event, data, { timeoutMs });
			await sendReplyEnvelope(replyTo, ref, reply, null);
		} catch (err) {
			const message = (err && err.message) ? err.message : 'handler error';
			await sendReplyEnvelope(replyTo, ref, undefined, message);
		}
	}

	function handleInboundReply(env) {
		const { ref } = env;
		if (typeof ref !== 'string') return;
		const slot = pending.get(ref);
		if (!slot) {
			mLateReply?.inc();
			return;
		}
		assert(
			typeof slot.resolve === 'function' &&
			typeof slot.reject === 'function' &&
			typeof slot.startTime === 'number',
			'registry.pending-entry.shape',
			{ ref }
		);
		clearTimer(slot.timer);
		pending.delete(ref);
		const elapsed = monotonicNow() - slot.startTime;
		mReplyLatency?.observe(elapsed);
		if (env.error) {
			mRequests?.inc({ result: 'error' });
			slot.reject(operationError('REGISTRY_REMOTE_ERROR', String(env.error)));
		} else {
			mRequests?.inc({ result: 'ok' });
			slot.resolve(env.data);
		}
	}

	async function sendReplyEnvelope(replyTo, ref, data, error) {
		const envelope = error
			? { type: 'reply', ref, error }
			: { type: 'reply', ref, data };
		let raw;
		try {
			raw = encodeEnvelope(envelope);
		} catch (err) {
			// An oversized RESULT would otherwise strand the origin on a full
			// timeout with no idea why. Answer with the reason instead: the
			// error envelope is small by construction, so this cannot recurse.
			if (error) return;
			await sendReplyEnvelope(replyTo, ref, undefined, err.message);
			return;
		}
		try {
			// Finish an accepted request even if a different operation opened
			// the circuit. A reply is never a probe for our own breaker. It is
			// matched by its ref, so on a Cluster any master may carry it.
			await redis.publish(pushChannel(replyTo), raw);
		} catch {
			// The origin will time out; cluster latency / Redis failure here
			// is indistinguishable from owner-instance crash from the origin's
			// view, which is the right behavior.
		}
	}

	async function request(target, event, data, opts = {}) {
		requireActive();
		const identity = qualified ? targetIdentity(target, 'registry.request') : null;
		if (!qualified && (typeof target !== 'string' || target.length === 0)) {
			throw new Error(extensionsError(EXTENSIONS_ERROR_IDS.REGISTRY_REQUEST_TARGET));
		}
		if (typeof event !== 'string' || event.length === 0) {
			throw new Error(extensionsError(EXTENSIONS_ERROR_IDS.REGISTRY_REQUEST_EVENT));
		}
		const timeoutMs = opts.timeoutMs ?? defaultRequestTimeoutMs;
		validateRequestTimeout('registry: timeoutMs', timeoutMs);

		const entry = await locateUser(identity ? identityKey(identity) : target)
			.catch(error => lookupFailed(extensionsError(EXTENSIONS_ERROR_IDS.REGISTRY_REQUEST_LOOKUP), error));
		requireActive();
		if (!entry) {
			mRequests?.inc({ result: 'offline' });
			throw operationError('REGISTRY_TARGET_OFFLINE', extensionsError(EXTENSIONS_ERROR_IDS.REGISTRY_REQUEST_OFFLINE));
		}

		// Self-targeting: short-circuit to local platform.request, no Redis hop.
		if (entry.instanceId === instanceId) {
			const ws = sessionToWs.get(entry.sessionId);
			if (!ws || !activePlatform) {
				mRequests?.inc({ result: 'offline' });
				throw operationError('REGISTRY_TARGET_OFFLINE', extensionsError(EXTENSIONS_ERROR_IDS.REGISTRY_REQUEST_OFFLINE));
			}
			const start = monotonicNow();
			try {
				const reply = await activePlatform.request(ws, event, data, { timeoutMs });
				mReplyLatency?.observe(monotonicNow() - start);
				mRequests?.inc({ result: 'ok' });
				return reply;
			} catch (err) {
				mRequests?.inc({ result: 'error' });
				throw err;
			}
		}

		// Cross-instance: publish request, wait for reply on own push channel.
		await requireSubscriber();
		requireActive();

		// Per-instance cap on in-flight requests. Mirrors adapter's
		// `WS_PENDING_REQUESTS` shape, scaled per-instance: a leaking
		// caller (e.g. `request()` without `await`) hits the cap before
		// the heap fills with pending entries.
		if (pending.size >= MAX_REGISTRY_PENDING_REQUESTS) {
			mRequests?.inc({ result: 'error' });
			throw operationError('REGISTRY_PENDING_LIMIT', extensionsError(
				EXTENSIONS_ERROR_IDS.REGISTRY_REQUEST_PENDING,
				MAX_REGISTRY_PENDING_REQUESTS + ' on this instance'
			));
		}

		const ref = randomBytes(12).toString('hex');
		const envelope = identity ? {
			type: 'request',
			v: 1,
			identity,
			ref,
			sessionId: entry.sessionId,
			event,
			data,
			replyTo: instanceId,
			timeoutMs
		} : {
			type: 'request',
			ref,
			sessionId: entry.sessionId,
			event,
			data,
			replyTo: instanceId,
			timeoutMs
		};

		// Encoded BEFORE the pending slot and timer exist. Encoding inside the
		// executor still rejects the caller, but only after registering a slot
		// and a timer that nothing then clears: the request occupies the
		// pending bound until it fires and reports a `timeout` outcome for a
		// request that was never sent.
		const raw = encodeRoute(envelope);

		return new Promise((resolve, reject) => {
			const timer = setTimer(() => {
				if (!pending.delete(ref)) return;
				mRequests?.inc({ result: 'timeout' });
				reject(operationError('REGISTRY_REQUEST_TIMEOUT', extensionsError(
					EXTENSIONS_ERROR_IDS.REGISTRY_REQUEST_TIMEOUT,
					timeoutMs + 'ms'
				)));
			}, timeoutMs);
			if (timer.unref) timer.unref();
			pending.set(ref, { resolve, reject, timer, startTime: monotonicNow() });

			sendRegardless(breaker, () => publishPush(entry.instanceId, raw))
				.catch((err) => {
					if (!pending.delete(ref)) return;
					clearTimer(timer);
					mRequests?.inc({ result: 'error' });
					// The refused PUBLISH carries the request envelope.
					reject(withoutCommandData(err));
				});
		});
	}

	/**
	 * Cluster-routed request/reply keyed by an app session id - the resume-aware
	 * counterpart of `request(userId, ...)`. Looks up which instance owns the
	 * session, short-circuits to a local `platform.request` when that is this
	 * instance, else forwards a `request-session` envelope on the owner's push
	 * channel and awaits the reply on this instance's own channel. Requires the
	 * registry to have been created with a `sessionIdentify` option (otherwise no
	 * session was ever recorded and every target reports offline).
	 *
	 * @param {string} target - the app session id.
	 * @param {string} event
	 * @param {unknown} [data]
	 * @param {{ timeoutMs?: number }} [opts]
	 */
	async function requestSession(target, event, data, opts = {}) {
		requireActive();
		if (typeof target !== 'string' || target.length === 0) {
			throw new Error(extensionsError(EXTENSIONS_ERROR_IDS.REGISTRY_SESSION_TARGET));
		}
		if (typeof event !== 'string' || event.length === 0) {
			throw new Error(extensionsError(EXTENSIONS_ERROR_IDS.REGISTRY_SESSION_EVENT));
		}
		const timeoutMs = opts.timeoutMs ?? defaultRequestTimeoutMs;
		validateRequestTimeout('registry: timeoutMs', timeoutMs);

		const entry = await locateSession(target)
			.catch(error => lookupFailed(extensionsError(EXTENSIONS_ERROR_IDS.REGISTRY_SESSION_LOOKUP), error));
		requireActive();
		if (!entry) {
			mRequests?.inc({ result: 'offline' });
			throw operationError('REGISTRY_TARGET_OFFLINE', extensionsError(EXTENSIONS_ERROR_IDS.REGISTRY_SESSION_OFFLINE));
		}

		// Self-targeting: the session migrated onto this instance; resolve locally.
		if (entry.instanceId === instanceId) {
			const ws = appSessionToWs.get(target)?.ws;
			if (!ws || !activePlatform) {
				mRequests?.inc({ result: 'offline' });
				throw operationError('REGISTRY_TARGET_OFFLINE', extensionsError(EXTENSIONS_ERROR_IDS.REGISTRY_SESSION_OFFLINE));
			}
			const start = monotonicNow();
			try {
				const reply = await activePlatform.request(ws, event, data, { timeoutMs });
				mReplyLatency?.observe(monotonicNow() - start);
				mRequests?.inc({ result: 'ok' });
				return reply;
			} catch (err) {
				mRequests?.inc({ result: 'error' });
				throw err;
			}
		}

		// Cross-instance: publish the request, await the reply on our push channel.
		await requireSubscriber();
		requireActive();
		if (pending.size >= MAX_REGISTRY_PENDING_REQUESTS) {
			mRequests?.inc({ result: 'error' });
			throw operationError('REGISTRY_PENDING_LIMIT', extensionsError(
				EXTENSIONS_ERROR_IDS.REGISTRY_SESSION_PENDING,
				MAX_REGISTRY_PENDING_REQUESTS + ' on this instance'
			));
		}

		const ref = randomBytes(12).toString('hex');
		const envelope = {
			type: 'request-session',
			ref,
			sessionId: target,
			event,
			data,
			replyTo: instanceId,
			timeoutMs
		};

		// Encoded before the pending slot and timer exist, for the reason
		// spelled out in `request`.
		const raw = encodeRoute(envelope);

		return new Promise((resolve, reject) => {
			const timer = setTimer(() => {
				if (!pending.delete(ref)) return;
				mRequests?.inc({ result: 'timeout' });
				reject(operationError('REGISTRY_REQUEST_TIMEOUT', extensionsError(
					EXTENSIONS_ERROR_IDS.REGISTRY_SESSION_TIMEOUT,
					timeoutMs + 'ms'
				)));
			}, timeoutMs);
			if (timer.unref) timer.unref();
			pending.set(ref, { resolve, reject, timer, startTime: monotonicNow() });

			sendRegardless(breaker, () => publishPush(entry.instanceId, raw))
				.catch((err) => {
					if (!pending.delete(ref)) return;
					clearTimer(timer);
					mRequests?.inc({ result: 'error' });
					// The refused PUBLISH carries the request envelope.
					reject(withoutCommandData(err));
				});
		});
	}

	async function sendCoalesced(target, message) {
		requireActive();
		const identity = qualified ? targetIdentity(target, 'registry.sendCoalesced') : null;
		if (!qualified && (typeof target !== 'string' || target.length === 0)) {
			throw new Error(extensionsError(EXTENSIONS_ERROR_IDS.REGISTRY_SEND_COALESCED_TARGET));
		}
		if (!message || typeof message !== 'object') {
			throw new Error('registry.sendCoalesced: message must be an object');
		}
		if (typeof message.key !== 'string' || message.key.length === 0) {
			throw new Error('registry.sendCoalesced: message.key must be a non-empty string');
		}
		const { key, topic, event, data } = message;

		let entry;
		try { entry = await locateUser(identity ? identityKey(identity) : target); } catch {
			requireActive();
			mCoalesced?.inc({ result: 'error' });
			return;
		}
		requireActive();
		if (!entry) {
			mCoalesced?.inc({ result: 'offline' });
			return;
		}

		// Self-targeting: short-circuit to local platform.sendCoalesced.
		if (entry.instanceId === instanceId) {
			const ws = sessionToWs.get(entry.sessionId);
			if (!ws || !activePlatform) {
				mCoalesced?.inc({ result: 'offline' });
				return;
			}
			try {
				activePlatform.sendCoalesced(ws, { key, topic, event, data });
				mCoalesced?.inc({ result: 'self' });
			} catch {
				mCoalesced?.inc({ result: 'error' });
			}
			return;
		}

		// Cross-instance: publish a fire-and-forget envelope on the owning
		// instance's push channel. No reply path, no per-message ref --
		// per-key replacement happens on the receiver via the existing
		// platform.sendCoalesced semantics: the last envelope to arrive wins.
		// Publishing needs no subscription of our own; start it for the
		// inbound side without making this call wait on or fail with it.
		startSubscriber(activePlatform);
		const envelope = identity
			? { type: 'coalesced', v: 1, identity, sessionId: entry.sessionId, key, topic, event, data }
			: { type: 'coalesced', sessionId: entry.sessionId, key, topic, event, data };
		// Encoded outside the try, for the reason spelled out in `send`: an
		// over-cap envelope caught by the Redis handler is a silent drop the
		// caller is told nothing about.
		const raw = encodeRoute(envelope);
		try {
			await sendRegardless(breaker, () => publishPush(entry.instanceId, raw));
			mCoalesced?.inc({ result: 'ok' });
		} catch {
			mCoalesced?.inc({ result: 'error' });
		}
	}

	async function send(target, topic, event, data) {
		requireActive();
		const identity = qualified ? targetIdentity(target, 'registry.send') : null;
		if (!qualified && (typeof target !== 'string' || target.length === 0)) {
			throw new Error(extensionsError(EXTENSIONS_ERROR_IDS.REGISTRY_SEND_TARGET));
		}
		if (typeof topic !== 'string' || topic.length === 0) {
			throw new Error('registry.send: topic must be a non-empty string');
		}
		if (typeof event !== 'string' || event.length === 0) {
			throw new Error('registry.send: event must be a non-empty string');
		}

		let entry;
		try { entry = await locateUser(identity ? identityKey(identity) : target); } catch {
			requireActive();
			mSends?.inc({ result: 'error' });
			return;
		}
		requireActive();
		if (!entry) {
			mSends?.inc({ result: 'offline' });
			return;
		}

		// Self-targeting: short-circuit to local platform.send.
		if (entry.instanceId === instanceId) {
			const ws = sessionToWs.get(entry.sessionId);
			if (!ws || !activePlatform) {
				mSends?.inc({ result: 'offline' });
				return;
			}
			try {
				activePlatform.send(ws, topic, event, data);
				mSends?.inc({ result: 'self' });
			} catch {
				mSends?.inc({ result: 'error' });
			}
			return;
		}

		// Cross-instance: fire-and-forget envelope on the owning instance's
		// push channel. No reply path. A user that disconnects between the
		// lookup and the receive surfaces as a `late` increment on the
		// receiver side; this method does not surface that to the caller.
		// Publishing needs no subscription of our own; start it for the
		// inbound side without making this call wait on or fail with it.
		startSubscriber(activePlatform);
		const envelope = identity
			? { type: 'send', v: 1, identity, sessionId: entry.sessionId, topic, event, data }
			: { type: 'send', sessionId: entry.sessionId, topic, event, data };
		// Encoded OUTSIDE the try. Inside it, an over-cap envelope is caught by
		// the Redis-failure handler: the caller's await resolves normally while
		// the message was never published, and the breaker is told Redis failed
		// when it is perfectly healthy. Refusing a payload is the sender's own
		// contract (see encodeEnvelope), so it belongs to the caller.
		const raw = encodeRoute(envelope);
		try {
			await sendRegardless(breaker, () => publishPush(entry.instanceId, raw));
			mSends?.inc({ result: 'ok' });
		} catch {
			mSends?.inc({ result: 'error' });
		}
	}

	/**
	 * Resolve criteria to a Set of matching userIds via the secondary
	 * index. Empty / malformed criteria returns the empty set so callers
	 * can no-op without a special case. Compound criteria intersect across
	 * keys (AND semantics).
	 *
	 * @param {Record<string, string | number | boolean>} criteria
	 */
	function resolveMatches(criteria) {
		const norm = normalizeAttrs(criteria);
		const keys = Object.keys(norm);
		if (keys.length === 0) return new Set();
		// Iterate in ascending bucket-size order so the first intersection
		// is against the smallest set; cheaper than starting with a large
		// bucket.
		const buckets = [];
		for (const k of keys) {
			const byValue = secondaryIndex.get(k);
			if (!byValue) return new Set();
			const users = byValue.get(norm[k]);
			if (!users || users.size === 0) return new Set();
			buckets.push(users);
		}
		buckets.sort((a, b) => a.size - b.size);
		const out = new Set();
		for (const userId of buckets[0]) {
			let inAll = true;
			for (let i = 1; i < buckets.length; i++) {
				if (!buckets[i].has(userId)) { inAll = false; break; }
			}
			if (inAll) out.add(userId);
		}
		return out;
	}

	async function sendTo(criteria, topic, event, data) {
		requireActive();
		if (!criteria || typeof criteria !== 'object') {
			throw new Error('registry.sendTo: criteria must be a non-empty object');
		}
		if (typeof topic !== 'string' || topic.length === 0) {
			throw new Error('registry.sendTo: topic must be a non-empty string');
		}
		if (typeof event !== 'string' || event.length === 0) {
			throw new Error('registry.sendTo: event must be a non-empty string');
		}
		if (!attributes) {
			throw new Error('registry.sendTo: requires `attributes` option on createConnectionRegistry');
		}
		const norm = normalizeAttrs(criteria);
		if (Object.keys(norm).length === 0) {
			throw new Error('registry.sendTo: criteria must include at least one attribute key');
		}

		if (!indexLoaded) {
			await (indexWait ??= raceDeadline(loadIndex(), INDEX_WAIT_MS).finally(() => { indexWait = null; }));
			requireActive();
		}

		const matches = resolveMatches(norm);
		if (matches.size === 0) {
			mSendTo?.inc({ result: 'empty' });
			return 0;
		}

		const byOwner = new Map();
		for (const userId of matches) {
			const owner = cohortOwner(userId);
			if (owner === null) continue;
			let bucket = byOwner.get(owner);
			if (!bucket) {
				bucket = [];
				byOwner.set(owner, bucket);
			}
			bucket.push(userId);
		}

		// Self bucket first, and never gated on the envelope encode. The
		// encode bounds the REDIS envelope, so refusing an oversized payload
		// before this loop also cancels delivery to sockets on THIS instance,
		// which need no envelope at all - on a single-instance deployment
		// that is every recipient, and sendTo fails where it used to work.
		let recipients = 0;
		const localUserIds = byOwner.get(instanceId);
		if (localUserIds && activePlatform) {
			for (const userId of localUserIds) {
				const sessionId = localUsers.get(userId);
				if (!sessionId) continue;
				const ws = sessionToWs.get(sessionId);
				if (!ws) continue;
				try {
					activePlatform.send(ws, topic, event, data);
					recipients++;
				} catch {
					// fire-and-forget on the wire
				}
			}
		}

		let publishErrored = false;
		const remotePublishes = [];
		// Encoded once, lazily, and only when a remote bucket actually exists.
		// Computing it on the first remote iteration still puts the encode
		// ahead of every publish, so an oversized payload refuses before any
		// peer has been written to rather than after a partial fan-out the
		// caller cannot distinguish from a complete one.
		let raw;

		for (const [owner, userIds] of byOwner) {
			if (owner === instanceId) continue;
			if (raw === undefined) {
				try {
					raw = encodeEnvelope({ type: 'sendTo', criteria: norm, topic, event, data });
				} catch (err) {
					// Local matches were already served above, so this call both
					// delivered and failed. Counting it is what tells an operator
					// the two happened together - and a retry with a smaller
					// payload will deliver to those local users a second time.
					mSendTo?.inc({ result: 'refused' });
					mSendToRecipients?.inc(recipients);
					throw err;
				}
			}
			requireActive();
			remotePublishes.push(
				sendRegardless(breaker, () => publishPush(owner, raw))
					.then(() => {
						recipients += userIds.length;
					})
					.catch(() => {
						publishErrored = true;
					})
			);
		}

		if (remotePublishes.length > 0) {
			await Promise.all(remotePublishes);
		}
		mSendTo?.inc({ result: publishErrored ? 'error' : 'ok' });
		mSendToRecipients?.inc(recipients);
		return recipients;
	}

	/**
	 * Qualified erasure of one identity: local state first, then the row and
	 * the versioned forget event. The legacy `conns:` row of the same raw user
	 * id is only checked, never deleted: it names no tenant, so it may belong
	 * to another tenant's user, and while it exists the erasure is incomplete.
	 * @param {{ tenantId: string | null, userId: string }} identity
	 */
	async function purgeIdentityUser(identity) {
		const userId = identityKey(identity);
		applyForgetEvent(userId);
		let removed = 0;
		let failure, stamp;
		let residue = false;
		const release = tryGuardBreaker();
		if (!release) {
			// The row stays until the caller retries, but a peer that owns it
			// has to let go now, or its heartbeat keeps renewing the row.
			await publishEvent(userEvent('forget', userId), userId);
			throw incompleteErasure(0, operationError('CIRCUIT_BROKEN', 'registry: the circuit breaker refused the erasure'));
		}
		try {
			const [row, legacy] = await Promise.allSettled([
				evalCached(redis, PURGE_USER, 1, userKey(userId), ERASED_FIELD, ttl, wallEpoch()),
				redis.hexists(client.key(keyPrefix + 'conns:' + identity.userId), 'instanceId')
			]);
			if (row.status === 'rejected') failure = incompleteErasure(removed, row.reason);
			else [removed, stamp] = row.value;
			if (legacy.status === 'rejected') failure ??= incompleteErasure(removed, legacy.reason);
			else residue = Number(legacy.value) > 0;
			if (failure) admittedBreaker(breaker, release)?.failure(failure.cause);
			else admittedBreaker(breaker, release)?.success();
		} catch (err) {
			failure = incompleteErasure(removed, err);
			admittedBreaker(breaker, release)?.failure(err);
		}
		try { await announceForget(userId, stamp, !failure); }
		catch (err) { failure ??= incompleteErasure(removed, err); }
		if (failure) throw failure;
		if (residue) throw legacyResidueError('ERASURE_INCOMPLETE', 'registry: a registration written by identify() names no tenant and may hold this user id', removed);
		return removed;
	}

	const stopDashboard = registerClusterHealth('registry', () => ({
		backend: 'redis', subscriber: redisConnectionState(subscriber),
		localConnections: sessionToWs.size, localUsers: localUsers.size,
		knownUsers: userToInstance.size,
		knownInstances: new Set(userToInstance.values()).size,
		pendingRequests: pending.size
	}));

	const tracker = /** @type {ConnectionRegistry} */ ({
		instanceId,
		lookup,
		lookupSession,
		request,
		requestSession,
		send,
		sendCoalesced,
		sendTo,
		size() { return localUsers.size; },
		/**
		 * Right-to-erasure (`live.forget`): purge a user's connection registry
		 * entry. DELetes the durable `conns:{userId}` row UNCONDITIONALLY (an
		 * admin erasure must remove a user this instance does not own - NOT the
		 * ownership-gated close path), clears this instance's in-memory maps, and
		 * broadcasts a `forget` event so every other replica drops the user from
		 * its own cluster index. Rejects with `ERASURE_INCOMPLETE` when the
		 * circuit breaker refuses the erasure or Redis cannot confirm removal.
		 * With `identify` the registry keys by raw userId
		 * with no tenant segment (globally-unique userIds), so `tenantId` is
		 * accepted for the uniform store contract but does not scope the
		 * registry. With `identifyIdentity` the purge addresses exactly
		 * `(tenantId, userId)` and also rejects as incomplete when a legacy
		 * `conns:` row for that raw user id still exists.
		 * @param {string | null} tenantId
		 * @param {string} userId
		 * @returns {Promise<number>} durable rows removed (0 or 1)
		 */
		async purgeUser(tenantId, userId) {
			if (typeof userId !== 'string' || userId.length === 0) return 0;
			if (qualified) return purgeIdentityUser(purgeIdentity(tenantId, userId, 'registry: purgeUser'));
			applyForgetEvent(userId);
			let removed = 0;
			try {
				const [deleted, stamp] = await withBreaker(breaker, () =>
					evalCached(redis, PURGE_USER, 1, userKey(userId), ERASED_FIELD, ttl, wallEpoch())
				);
				removed = Number(deleted) > 0 ? 1 : 0;
				await announceForget(userId, stamp);
				return removed;
			} catch (err) {
				throw incompleteErasure(removed, err);
			}
		},
		hooks: {
			async open(ws, ctx) {
				if (closedSockets.has(ws)) return;
				await settleSubscriber(ctx?.platform);
				if (destroyed || closedSockets.has(ws)) return;

				// Bind both routes in opening order before waiting for either
				// write. A slow session reply must not promote an older tab.
				let sessionWrite;
				const userWrite = !sessionIdentify ? registerUser(ws) : inOneWrite(redis, () => {
					const sessionId = socketSession(ws);
					if (sessionId !== null) sessionWrite = registerAppSession(sessionId, ws);
					return registerUser(ws);
				});
				try {
					await userWrite;
				} catch {
					// Best-effort: a write failure leaves the local maps populated
					// so the user is still reachable from this instance until the
					// heartbeat's restore writes and announces the row.
				}
				if (sessionWrite) await sessionWrite;
			},
			async close(ws, _ctx) {
				// Every Redis write this hook makes is issued before its first
				// await and awaited together at the end. During a graceful
				// shutdown the adapter does not wait for an async close hook, so
				// only what is already on the wire reaches Redis; a write queued
				// behind an earlier await is lost, and peers keep routing the
				// user to this instance until it reconnects.
				/** @type {Promise<void>[]} */
				const writes = [];
				closedSockets.add(ws);

				// App-session drain (opt-in; independent of userId).
				if (socketSessions) {
					const sessionId = socketSessions.get(ws);
					socketSessions.delete(ws);
					if (sessionId !== undefined) releaseAppSession(sessionId, ws, writes);
				}

				// Prefer the userId recorded when this socket opened so a throwing
				// or mutated identify() during close still releases the user and
				// never leaks localUsers/sessionToWs or Redis conns:{userId}.
				let userId = socketUsers.get(ws);
				socketUsers.delete(ws);
				if (userId === undefined) {
					try { userId = socketUser(ws); } catch { userId = null; }
				}
				if (userId) releaseUser(userId, ws, writes);
				await Promise.all(writes);
			}
		},
		async destroy() {
			stopDashboard();
			destroyed = true;
			refreshKeys.stop();
			refreshTtls.stop();
			if (heartbeatTimer) {
				clearIntervalTimer(heartbeatTimer);
				heartbeatTimer = null;
			}
			for (const slot of pending.values()) {
				clearTimer(slot.timer);
				slot.reject(operationError('REGISTRY_DESTROYED', 'registry: destroyed'));
			}
			pending.clear();
			localUsers.clear();
			localRefresh.clear();
			sessionToWs.clear();
			appSessionToWs.clear();
			userTabs.clear();
			restoringTabs.clear();
			sessionTabs?.clear();
			userToInstance.clear();
			userIdAttrs.clear();
			secondaryIndex.clear();
			remoteIndex.clear();
			indexChecks.clear();
			bootstrapped = false;
			needsReconcile = false;
			reconcileQueued = false;
			reconcileTouched = null;
			subscriberReady = null;
			subscribed = false;
			if (subscriber) {
				const sub = subscriber;
				subscriber = null;
				closeConnection(sub);
			}
			activePlatform = null;
		}
	});

	return tracker;
}

/**
 * The connection's session id: the one the adapter stamped, read through the
 * accessor of its `connection` entry, which has no import graph, so loading
 * the registry loads nothing of the adapter's test server. Falls back to a
 * plain `sessionId` on userData so a test double that stamps one works
 * without a real adapter.
 *
 * @param {{ getUserData(): unknown }} ws
 * @param {Record<string | symbol, any>} ud
 */
function sessionIdOf(ws, ud) {
	const stamped = connectionSessionId(ws);
	if (stamped) return stamped;
	if (ud && ud.sessionId) return String(ud.sessionId);
	return null;
}
