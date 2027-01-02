/**
 * Cluster-wide session store for svelte-adapter-uws.
 *
 * The adapter's bundled `Session` plugin
 * (`svelte-adapter-uws/plugins/session`) is in-process: a session
 * created on instance A is invisible to instance B after a
 * load-balancer hop. This is the Redis-backed swap. Same get / set /
 * delete / touch / clear shape; same sliding-TTL semantics.
 *
 * Pairs with the connection registry: when both modules are wired,
 * the session provides the durable per-user state (survives
 * disconnect, persists across reconnect), while the registry provides
 * the live "where is this user right now" pointer (tracks the
 * currently-owning instance).
 *
 * Storage layout:
 *   - String `{prefix}sess:{token}` -> JSON-encoded session data.
 *     Sliding TTL refreshed by every `set` and (by default) every
 *     `get`. JSON blob keeps the contract atomic: a single SET / GET
 *     replaces / reads the whole record without HGETALL field parsing
 *     or DEL+HSET dances.
 *   - Hash `{prefix}sess:byuser:{userId}` (only with `forgetUserId`), one
 *     field per token the user holds. A field is written or refreshed before
 *     its record is written or slid, and outlives the record, so the index
 *     always covers every record and `purgeUser` reads nothing else.
 *   - With `forgetIdentity` instead, the record is
 *     `{"identity:v1":[tenantId,userId],"r":<record>}` and the index is
 *     `{prefix}sess:identity:v1:byuser:{base64url(JSON [tenantId,userId])}`.
 *
 * @module svelte-adapter-uws-extensions/redis/session
 */

import { admittedBreaker, guardBreaker, observeBreaker, sendRegardless } from '../shared/breaker-admission.js';
import { escapeScanLiteral, scanAndUnlink } from '../shared/redis-scan.js';
import { evalCached, evalCachedName } from '../shared/eval-cached.js';
import { allMasters, clusterTopology, execMultiSlot, firstCommandError, isCluster } from '../shared/cluster.js';
import { MAX_REDIS_PIPELINE_COMMANDS } from '../shared/caps.js';
import { createHashFieldTTLProbe } from '../shared/redis-version.js';
import { renewCoverageWithoutGT } from '../shared/redis-coverage.js';
import { defineOptions, option, wholeExpiry } from '../shared/options.js';
import { beforeQuit } from '../shared/redis-lifecycle.js';
import { randomBytes, wallEpoch, monotonicNow, setTimer, clearTimer } from '../shared/runtime.js';
import { isReplyError } from '../shared/redis-subscriber.js';
import { keepClientCommandDataOutOfErrors, rethrowWithoutCommandData } from '../shared/command-errors.js';
import { emitRegisteredFailure } from '../shared/diagnostic.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { readIdentity, purgeIdentity, sameIdentity, identityKey, identityTuple, tupleIdentity, legacyResidueError, userIdExtractor } from '../shared/forget-identity.js';
import { synchronous } from '../shared/callbacks.js';

const UPGRADE_RESPONSE_BRAND = Symbol.for('svelte-adapter-uws.upgrade-response');

// Delete only the exact record inspected; a concurrent replacement survives.
// Redis 6 lacks PEXPIRE GT. Compare on the primary that owns this key.
const EXTEND_COVERAGE = `-- SESSION_EXTEND_COVERAGE
pcall(redis.replicate_commands)
local ttl = redis.call('PTTL', KEYS[1])
if ttl == -2 then
  redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
elseif ttl >= 0 and ttl < tonumber(ARGV[2]) then
  redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 1
`;

const ERASE_RECORD = `
-- SESSION_ERASE_RECORD
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('UNLINK', KEYS[1])
end
return 0
`;

// How long an index field outlives the record it points at. The field is
// refreshed just before the record is written or slid, so the margin covers
// the time between those two commands.
const INDEX_GRACE_MS = 60_000;

// purgeUser handles this many indexed tokens per pipelined round trip.
const PURGE_CHUNK = MAX_REDIS_PIPELINE_COMMANDS;

// purgeUser re-reads a record that changed between inspection and deletion at
// most this many times before reporting the erasure incomplete.
const MAX_ERASE_ATTEMPTS = 8;

// Every failed attempt means another write got through. The connections of one
// process share their writes, so this has to cover the processes that close
// connections of one session at the same time.
const MAX_CLOSE_ATTEMPTS = 100;

function incompleteIndex(cause) {
	const error = new Error('session: erasure index incomplete', { cause });
	error.code = 'ERASURE_INDEX_INCOMPLETE';
	error.erasureIndexIncomplete = true;
	return error;
}

// Replace a record and extend its TTL only while it still holds the exact
// bytes read.
const SWAP_RECORD = `
-- SESSION_SWAP_RECORD
if redis.call('GET', KEYS[1]) == ARGV[1] then
  redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
  return 1
end
return 0
`;

// Qualified mode keeps an erasure counter in each identity's index hash. The
// field name begins with the reserved token prefix, so no token collides with
// it. purgeUser increments it before reading the index; a write that started
// before that increment sees the change after storing its record and deletes
// the record again. The counter lives long enough for any write in flight.
const ERASURE_FIELD = 'identity:erasure';
const MARKER_KEY = 'identity:v1:legacy';

// The first qualified purge scans for legacy sessions for at most this long
// and otherwise reports residue for `ttlMs`. The `scanning` marker's lease
// covers the scan, its settle and slow round trips; a scanner that dies frees
// the marker when the lease ends.
const SCAN_BUDGET_MS = 5_000;
const SCAN_LEASE_MS = 3 * SCAN_BUDGET_MS;

// Kept alive by stores without forgetIdentity while their sessions may live.
const COVERAGE_KEY = 'identity:v1:legacy-active';
const COVERAGE_VALUE = '{"legacyActive":true}';

// The first bytes of every qualified record.
const QUALIFIED_HEAD = '{"identity:v1":';

// The legacy marker, or null for anything else.
function readMarker(raw) {
	let marker;
	try { marker = JSON.parse(raw); } catch { return null; }
	if (!marker || typeof marker !== 'object' || Array.isArray(marker) || !Number.isFinite(marker.since)) return null;
	if (marker.state !== 'clean' && marker.state !== 'residue' && marker.state !== 'scanning') return null;
	if (Object.keys(marker).some((key) => key !== 'since' && key !== 'state' && key !== 'id')) return null;
	return marker;
}

// Replace the legacy marker only while it holds the exact value written.
const SETTLE_MARKER = `
-- SESSION_SETTLE_MARKER
if redis.call('GET', KEYS[1]) == ARGV[1] then
  redis.call('SET', KEYS[1], ARGV[2])
  return 1
end
return 0
`;
const ERASURE_FENCE_MS = INDEX_GRACE_MS;

// Increment the identity's erasure counter, ensure the index key lives at
// least ERASURE_FENCE_MS without shortening a longer TTL, and list its fields
// in one atomic call. Used when per-field hash TTL is unavailable, avoiding
// Redis 7+ PEXPIRE NX/GT flags on Redis 6.
const FENCE_AND_LIST = `
-- SESSION_FENCE_AND_LIST
local ttl = tonumber(ARGV[2])
if not ttl or ttl <= 0 then
  return redis.error_reply('SESSION_FENCE_AND_LIST: ttl must be numeric')
end
redis.call('HINCRBY', KEYS[1], ARGV[1], 1)
-- A per-field writer may have left an expiry on this counter, which would
-- end the fence before the key does. HSET clears it; HGET keeps the full
-- integer without Lua number rounding.
redis.call('HSET', KEYS[1], ARGV[1], redis.call('HGET', KEYS[1], ARGV[1]))
local pttl = redis.call('PTTL', KEYS[1])
if pttl < ttl then
  redis.call('PEXPIRE', KEYS[1], ttl)
end
return redis.call('HKEYS', KEYS[1])
`;

// Qualified mode wraps the record the legacy layout would store with the
// identity extracted when it was written. Refreshes, replacements and purges
// read the identity from here and never call the extractor again.
const QUALIFIED_FIELD = 'identity:v1';
function wrapQualified(identity, record) {
	return '{"' + QUALIFIED_FIELD + '":' + (identity === null ? 'null' : identityTuple(identity)) + ',"r":' + record + '}';
}

// `{ identity, record }` for a qualified record, or null for one in the legacy
// layout (written before `forgetIdentity` was enabled, so it has no tenant).
function unwrapQualified(value) {
	if (value === null || typeof value !== 'object' || Array.isArray(value)) return null;
	if (!Object.hasOwn(value, QUALIFIED_FIELD) || !Object.hasOwn(value, 'r') || Object.keys(value).length !== 2) return null;
	const tuple = value[QUALIFIED_FIELD];
	if (tuple === null) return { identity: null, record: value.r };
	const identity = tupleIdentity(tuple);
	return identity === null ? null : { identity, record: value.r };
}

// The exact shape the lifecycle layer stores: `{ d: data, c: createdAt }`.
// Ownership is read from `d`, so the application's extractor only ever sees
// application data. A raw value of exactly this shape is attributed the same
// way, which keeps every record's owner a function of its stored value.
function isLifecycleRecord(value) {
	return value !== null && typeof value === 'object' && !Array.isArray(value)
		&& typeof value.c === 'number' && Object.hasOwn(value, 'd') && Object.keys(value).length === 2;
}

const isPlainObject = (value) => value !== null && typeof value === 'object' && !Array.isArray(value);

// The server knows no scripts, or this user may not run them.
const scriptRefused = (error) => /\bNOPERM\b|unknown command/i.test(String(error?.message));

// A read that extends a session is one command. A server can refuse it where it
// would answer a GET: a replica, one that cannot save to its disk, a role
// without the command. Reads send a GET and a PEXPIRE then, for this long.
const TWO_COMMANDS_MS = 60_000;
// A client that meets a replica connects again. A read waits this long for it.
const RECONNECT_MS = 1_000;
const REFUSED = Symbol('refused');

// Apply to `stored` the top-level keys that `current` sets, changes or no
// longer has compared with `loaded`. All three come from JSON.parse. Data
// other than a plain object is replaced as a whole.
function mergeChanges(stored, loaded, current) {
	if (![stored, loaded, current].every(isPlainObject)) return current;
	const merged = new Map(Object.entries(stored));
	for (const key of Object.keys(loaded)) if (!Object.hasOwn(current, key)) merged.delete(key);
	for (const [key, value] of Object.entries(current)) {
		if (!Object.hasOwn(loaded, key) || JSON.stringify(value) !== JSON.stringify(loaded[key])) merged.set(key, value);
	}
	return Object.fromEntries(merged);
}

// Per-connection slot for the loaded session on `ws.getUserData()`. `Symbol.for`
// so a duplicated module instance (SvelteKit bundles dep files into build/)
// resolves the same key - the same convention the adapter uses for `WS_CAPS`.
const SESSION_SLOT = Symbol.for('svelte-adapter-uws-extensions.session');

// Internal sentinel: a load that must fail the connection closed (onLoadError
// 'reject'), distinct from a clean miss (anonymous).
const REJECT = Symbol('session.reject');

// Token entropy in bytes (256-bit). Minted via the runtime RNG seam, whose
// default is node:crypto `randomBytes` (a CSPRNG); a seeded sim override only
// applies inside a harness, never in production.
const TOKEN_BYTES = 32;

// Defense-in-depth: a client-presented token is used as a Redis key, so cap its
// UTF-16 code-unit length, as measured by String.length. Minted
// tokens are 64 hex chars, far under this.
const MAX_TOKEN_LENGTH = 4096;

/**
 * @typedef {Object} DistributedSessionOptions
 * @property {string} [keyPrefix='sess:'] - Prefix prepended (after the client `keyPrefix`) to every session key.
 * @property {number} [ttl=86400000] - Time to live in milliseconds, with the unit and meaning of the adapter's `createSession({ ttl })`: each `set` refreshes to it, and by default `get` and `touch` do too (sliding window). Any positive number; Redis takes whole milliseconds, so a fraction is rounded up, and a lifetime past a century is held to one. Default 24 hours.
 * @property {number} [ttlMs] - The same option under this store's earlier name, in whole milliseconds; a lifetime past a century is held to one. Setting both throws unless they give the same lifetime.
 * @property {number} [maxEntries] - Accepted from a configuration written for the adapter's in-memory store, and not applied: it bounds one process's map there, and nothing is kept in the process here. Setting it prints one advisory.
 * @property {boolean} [refreshOnGet=true] - Whether `get(token)` extends the TTL on a hit. Set to `false` for read-only flows where reads should not act as liveness signals.
 * @property {(ctx: any) => (string | null | undefined)} [identify] - Extract the session token from the WS upgrade context (e.g. a cookie). Required for `withHooks`/`of`; absent or falsy => anonymous connection.
 * @property {number} [maxAgeMs] - Absolute session lifetime in ms (independent of the sliding `ttlMs`). A session older than this is treated as expired on load. Off by default.
 * @property {'reject' | 'anonymous'} [onLoadError='reject'] - `withHooks` behavior when the store is unreachable at connect or `identify` throws: `'reject'` fails closed (refuse the upgrade), `'anonymous'` fails open. An unknown/expired token is always a clean anonymous connection, not an error.
 * @property {import('../shared/breaker.js').BreakerObserver} [breaker]
 * @property {import('../prometheus/index.js').MetricsRegistry} [metrics]
 */

const DEFAULT_KEY_PREFIX = 'sess:';
const DEFAULT_TTL_MS = 24 * 60 * 60 * 1000;
// The longest lifetime handed to Redis, a century. Every window derived from
// it (1.5 times it, or it plus a minute) stays inside what PX and PEXPIRE take
// and inside the 48-bit expiry of a hash field.
const MAX_TTL_MS = 100 * 365 * 24 * 60 * 60 * 1000;

/** The maxEntries advisory is printed once per process. */
let maxEntriesAdvised = false;

const validateOptions = defineOptions({
	factory: 'createDistributedSession',
	label: 'session',
	types: 'DistributedSessionOptions in redis/session.d.ts'
}, {
	// Joined into every key: a number or an object would be used as its string form.
	keyPrefix: option.string,
	// Sent to Redis as PX / PEXPIRE.
	ttlMs: wholeExpiry(),
	// The adapter's session options, judged by the factory.
	ttl: option.known,
	maxEntries: option.known,
	refreshOnGet: option.boolean,
	identify: option.known,
	maxAgeMs: option.known,
	onLoadError: option.known,
	forgetUserId: option.known,
	forgetIdentity: option.known,
	breaker: option.collaborator,
	metrics: option.collaborator
});

/**
 * Create a Redis-backed session store with sliding TTL.
 *
 * @param {import('./index.js').RedisClient} client
 * @param {DistributedSessionOptions} [options]
 *
 * @example
 * ```js
 * import { createDistributedSession } from 'svelte-adapter-uws-extensions/redis/session';
 *
 * const sessions = createDistributedSession(redis, {
 *   ttl: 30 * 60 * 1000  // 30 minutes
 * });
 *
 * await sessions.set('token-abc', { userId: 42, role: 'admin' });
 * const data = await sessions.get('token-abc'); // { userId: 42, role: 'admin' }
 * await sessions.touch('token-abc');             // extend window without reading
 * await sessions.delete('token-abc');            // explicit logout
 * ```
 */
export function createDistributedSession(client, options = {}) {
	keepClientCommandDataOutOfErrors(client);
	options = validateOptions(options ?? {});
	if (!client || !client.redis) {
		throw new Error('session: client (from createRedisClient) is required');
	}
	const keyPrefix = options.keyPrefix !== undefined ? options.keyPrefix : DEFAULT_KEY_PREFIX;
	// `ttl` is the adapter's session option and `ttlMs` this store's earlier
	// name for it. A configuration shared with the in-memory store may carry
	// both: they are accepted when they give the same lifetime, and two
	// different lifetimes are refused, not ranked, so neither is dropped
	// without a word. Past a century PX would refuse the lifetime and every
	// write would fail, so either name is held to one.
	let fromTtl;
	if (options.ttl !== undefined) {
		const ttl = options.ttl;
		if (typeof ttl !== 'number' || !Number.isFinite(ttl) || ttl <= 0) {
			throw new Error('session: ttl must be a positive finite number');
		}
		// The adapter takes any positive number; Redis takes a whole number of
		// milliseconds, so a session lives at least as long as asked.
		fromTtl = Math.ceil(ttl);
	}
	let fromTtlMs;
	if (options.ttlMs !== undefined) {
		const whole = options.ttlMs;
		if (!Number.isFinite(whole) || whole < 1) {
			throw new Error('session: ttlMs must be a positive number (ms)');
		}
		fromTtlMs = whole;
	}
	if (fromTtl !== undefined && fromTtlMs !== undefined && fromTtl !== fromTtlMs) {
		throw new Error('session: ttl and ttlMs are one option under two names and give different lifetimes - set only one of them');
	}
	const ttlMs = Math.min(fromTtl ?? fromTtlMs ?? DEFAULT_TTL_MS, MAX_TTL_MS);
	// The adapter's in-memory store evicts past `maxEntries` to bound its own
	// map. This store holds no sessions in the process and cannot count or
	// evict the ones in Redis without an index of every token, so the option is
	// checked as the adapter checks it and then named as not applied.
	if (options.maxEntries !== undefined) {
		if (!Number.isInteger(options.maxEntries) || options.maxEntries <= 0) {
			throw new Error('session: maxEntries must be a positive integer');
		}
		if (!maxEntriesAdvised) {
			maxEntriesAdvised = true;
			console.warn(
				'[extensions] createDistributedSession: maxEntries is an option of the in-memory session store ' +
				'(createSession in svelte-adapter-uws/plugins/session), where it bounds the map of one process, and ' +
				'has no effect on this store. Sessions stay in Redis until they expire: bound them with ttl and ' +
				'maxAgeMs, and bound Redis memory with its maxmemory policy.'
			);
		}
	}
	const refreshOnGet = options.refreshOnGet !== false;

	// Lifecycle-wiring options (used by create/withHooks/of; the raw
	// get/set/touch/delete/clear surface ignores them).
	const identify = synchronous(options.identify);
	if (identify !== undefined && typeof identify !== 'function') {
		throw new Error('session: identify must be a function (ctx) => token');
	}
	// Right-to-erasure: a session value is app-defined, so the store cannot find
	// a user's tokens on its own. When set, this extracts the owning userId from
	// the session data at write time and records the token in a per-user index so
	// `live.forget` can revoke every session a user holds. Unset => sessions are
	// not user-purgeable (the token is opaque).
	if (options.forgetUserId !== undefined && typeof options.forgetUserId !== 'function') {
		throw new Error('session: forgetUserId must be a function (data) => userId');
	}
	const forgetUserId = userIdExtractor('session', options.forgetUserId, true);
	// Tenant-qualified alternative: the identity is extracted once per write,
	// stored with the record, and indexed by the exact (tenantId, userId).
	const forgetIdentity = synchronous(options.forgetIdentity);
	if (forgetIdentity !== undefined && typeof forgetIdentity !== 'function') {
		throw new Error('session: forgetIdentity must be a function (data) => { tenantId, userId }');
	}
	if (forgetUserId !== undefined && forgetIdentity !== undefined) {
		throw new Error('session: forgetUserId and forgetIdentity are mutually exclusive');
	}
	const qualified = forgetIdentity !== undefined;
	const maxAgeMs = options.maxAgeMs;
	if (maxAgeMs !== undefined && (typeof maxAgeMs !== 'number' || !Number.isFinite(maxAgeMs) || maxAgeMs < 1)) {
		throw new Error('session: maxAgeMs must be a positive number (ms)');
	}
	const onLoadError = options.onLoadError ?? 'reject';
	if (onLoadError !== 'reject' && onLoadError !== 'anonymous') {
		throw new Error("session: onLoadError must be 'reject' or 'anonymous'");
	}

	const breaker = observeBreaker(options.breaker);
	const redis = client.redis;
	const indexTtlMs = ttlMs + INDEX_GRACE_MS;
	// Soft capability gate for per-field index TTLs. Valkey-aware: routes off
	// valkey_version (9.0+ has HPEXPIRE), not the pinned redis_version:7.2.4.
	// Only install the reconnect listener on the first indexed operation.
	let hexpireProbe;
	function fieldExpiryReady() {
		hexpireProbe ??= createHashFieldTTLProbe(redis);
		return hexpireProbe.ready();
	}

	const m = options.metrics;
	const mGet = m?.counter('session_get_total', 'Session get calls by hit/miss', ['result']);
	const mSet = m?.counter('session_set_total', 'Session set calls');
	const mDelete = m?.counter('session_delete_total', 'Session delete calls by present/absent', ['result']);
	const mTouch = m?.counter('session_touch_total', 'Session touch calls by present/absent', ['result']);
	const mCreate = m?.counter('session_create_total', 'Sessions minted via create()');
	const mLifecycle = m?.counter('session_lifecycle_total', 'Lifecycle session loads by outcome', ['result']);

	function fullKey(token) {
		return client.key(keyPrefix + token);
	}

	// Per-user token index (a HASH whose fields are the user's tokens) for
	// right-to-erasure. Keyed by raw userId - session tokens are globally unique,
	// so the index relies on globally-unique userIds (the same trade as the
	// connection registry). The store has no sweep loop, so each index field
	// expires shortly after its own session record via per-field HPEXPIRE (Redis
	// 7.4+ / Valkey 9.0+); older servers fall back to a whole-key sliding
	// PEXPIRE. A stale field whose record is gone is dropped by the next purge.
	function byUserKey(userId) {
		return client.key(keyPrefix + 'byuser:' + userId);
	}
	function byIdentityKey(identity) {
		return client.key(keyPrefix + 'identity:v1:byuser:' + identityKey(identity));
	}

	// The user owning `data`, or null when it names none. Extractor failures
	// and unsupported results are data errors: they reject without counting
	// against the breaker.
	function extractOwner(data) {
		try { return forgetUserId(data); } catch (err) { throw incompleteIndex(err); }
	}

	// The application data of a stored value, unwrapping a lifecycle record.
	function unwrapData(value) {
		return isLifecycleRecord(value) ? value.d : value;
	}

	// The owner of a stored value, unwrapping a lifecycle record first.
	function recordOwner(value) {
		return extractOwner(unwrapData(value));
	}

	// The identity owning data about to be written, or null for an explicit
	// absent identity. A throwing or malformed extractor rejects the write.
	function extractIdentity(data) {
		try { return readIdentity(forgetIdentity(data), 'session: forgetIdentity'); }
		catch (err) { throw incompleteIndex(err); }
	}

	// Write or refresh `token` in its owner's index. Callers run this BEFORE
	// writing or sliding the record and skip that step when it rejects, so no
	// record is ever stored or extended without an index field outliving it. In
	// per-field mode the GT whole-key PEXPIRE can only extend a key TTL left by
	// the fallback (an older server, or a probe that timed out), which would
	// otherwise drop every field of the key at once.
	// In qualified mode it resolves the identity's erasure counter, read in
	// the same transaction.
	async function indexOwner(owner, token, gate = breaker) {
		const idxKey = qualified ? byIdentityKey(owner) : byUserKey(owner);
		try {
			const result = await writeIndex(gate, idxKey, token, qualified);
			return qualified ? result[result.length - 1][1] ?? null : undefined;
		} catch (err) {
			throw incompleteIndex(err);
		}
	}

	// EXEC can resolve with an error for an individual command. Check it
	// before an admitted transaction contributes a success to the breaker.
	function checkedTransaction(result, operation = 'index') {
		if (!Array.isArray(result)) throw new Error('session: ' + operation + ' transaction discarded');
		const err = firstCommandError(result);
		if (err) throw err;
		return result;
	}

	function writeIndex(gate, idxKey, token, readEpoch) {
		return sendRegardless(gate, async () => {
			const perField = await fieldExpiryReady();
			const tx = redis.multi();
			tx.hset(idxKey, token, '1');
			if (perField) {
				tx.hpexpire(idxKey, indexTtlMs, 'FIELDS', 1, token);
				tx.pexpire(idxKey, indexTtlMs, 'GT');
			} else {
				tx.pexpire(idxKey, indexTtlMs);
			}
			if (readEpoch) tx.hget(idxKey, ERASURE_FIELD);
			return checkedTransaction(await tx.exec());
		});
	}

	// Index the owner of a value about to be written. A no-op without an
	// extractor or for a value with no owner.
	async function indexValue(value, token, gate = breaker) {
		if (!forgetUserId) return null;
		const owner = recordOwner(value);
		if (owner !== null) await indexOwner(owner, token, gate);
		return owner;
	}

	// Index serialized data the way purgeUser will read it back, so a getter,
	// a toJSON or anything else JSON does not carry cannot index a session
	// under an owner the purge then fails to recognize.
	async function indexStored(raw, token, gate = breaker) {
		// An empty record holds no data and no owner, as purgeUser reads it.
		if (!forgetUserId || raw === '') return null;
		return indexValue(JSON.parse(raw), token, gate);
	}

	// Slide a stored record's TTL after refreshing its owner's index field, and
	// reject without sliding when the field cannot be refreshed. The refresh
	// writes the field rather than only extending it, so a record stored
	// without one gains it here. Resolves whether the record was still present.
	async function slide(key, token, value, gate = breaker) {
		const owner = await indexValue(value, token, gate);
		const refreshed = Number(await legacyCommand(() => redis.pexpire(key, ttlMs), gate)) === 1;
		if (!refreshed && owner !== null) await reconcileOwner(key, token, owner, gate);
		return refreshed;
	}

	// Slide a qualified record after extending the index field of the identity
	// stored with it. The field is only extended, never created: a slide that
	// races an erasure must not leave a field behind for the erased record. A
	// record whose field is gone is not extended. A record with an explicit
	// absent identity has no field.
	async function slideQualified(key, token, identity, gate = breaker) {
		if (identity !== null && !(await extendIndexField(identity, token, gate))) return false;
		return Number(await sendRegardless(gate, () => redis.pexpire(key, ttlMs))) === 1;
	}

	// Whether the index field of `token` exists, with its TTL extended.
	async function extendIndexField(identity, token, gate = breaker) {
		const idxKey = byIdentityKey(identity);
		try {
			const result = await sendRegardless(gate, async () => {
				const perField = await fieldExpiryReady();
				const tx = redis.multi();
				if (perField) {
					tx.hpexpire(idxKey, indexTtlMs, 'FIELDS', 1, token);
					tx.pexpire(idxKey, indexTtlMs, 'GT');
				} else {
					tx.hexists(idxKey, token);
					tx.pexpire(idxKey, indexTtlMs);
				}
				return checkedTransaction(await tx.exec());
			});
			const first = result[0][1];
			return Number(Array.isArray(first) ? first[0] : first) === 1;
		} catch (err) {
			throw incompleteIndex(err);
		}
	}

	// After a qualified record is stored: delete it again when an erasure of
	// its identity started after the index field was written (the counter
	// moved), and restore the field when a concurrent erasure or replacement
	// removed it. Rejects with the record deleted when it cannot be confirmed.
	async function confirmIndexed(key, token, identity, raw, epoch, gate = breaker) {
		const idxKey = byIdentityKey(identity);
		let cause = null;
		for (let attempt = 0; attempt < MAX_ERASE_ATTEMPTS; attempt++) {
			let result;
			try {
				result = await sendRegardless(gate, async () => {
					const tx = redis.multi();
					tx.hget(idxKey, ERASURE_FIELD);
					tx.hexists(idxKey, token);
					return checkedTransaction(await tx.exec());
				});
			} catch (err) {
				cause = err;
				break;
			}
			if ((result[0][1] ?? null) !== epoch) {
				cause = new Error('session: the identity was erased while this write was in flight');
				break;
			}
			if (Number(result[1][1]) === 1) return;
			// Restore the field and check again; the counter stays the one read
			// before the record was stored.
			try {
				await writeIndex(gate, idxKey, token, false);
			} catch (err) {
				cause = err;
				break;
			}
		}
		cause ??= new Error('session: the index field kept disappearing');
		// Roll back the exact unconfirmed write even when a failed check
		// opened the breaker. Cleanup must never decide another call's probe.
		try {
			await evalCached(redis, ERASE_RECORD, 1, key, raw);
		} catch { /* preserve the original index error */ }
		throw incompleteIndex(cause);
	}

	// Whether a session in the legacy layout may still exist in this keyspace.
	// Such a session names no tenant and has no index a qualified purge can
	// read. The answer is kept in a marker under the reserved `identity:`
	// prefix: `clean` when a scan of the keyspace found none, `residue` when
	// it found some or could not finish (each is adopted or expires within
	// `ttlMs` of `since`), and `scanning`, with a lease, while a scan runs. A
	// missing or unreadable marker is established by scanning. Sessions that
	// a store without forgetIdentity writes or slides later are covered by
	// its coverage key instead (see coverLegacyWrites).
	function markerKey() {
		return client.key(keyPrefix + MARKER_KEY);
	}

	// Issue both commands in the same turn. If the driver throws while
	// building the second, the first reply still needs a rejection handler.
	function commandPair(first, sendSecond) {
		try {
			return [first, sendSecond()];
		} catch (error) {
			Promise.resolve(first).catch(() => {});
			throw error;
		}
	}

	async function legacyMayExist() {
		const [stored, covered] = await sendRegardless(breaker, () =>
			Promise.all(commandPair(redis.get(markerKey()), () => redis.exists(coverageKey()))));
		// A store without forgetIdentity wrote or slid a session recently.
		if (Number(covered) === 1) return true;
		let marker = readMarker(stored);
		marker ??= await establishMarker();
		if (marker.state === 'clean') return false;
		return wallEpoch() < marker.since + ttlMs;
	}

	async function establishMarker() {
		const since = wallEpoch();
		const scanning = JSON.stringify({ since, state: 'scanning', id: randomBytes(8).toString('hex') });
		const established = await sendRegardless(breaker, async () => {
			if (await redis.set(markerKey(), scanning, 'PX', SCAN_LEASE_MS, 'NX') !== null) return null;
			const current = readMarker(await redis.get(markerKey()));
			// An unreadable marker is replaced.
			if (!current) await redis.set(markerKey(), scanning, 'PX', SCAN_LEASE_MS);
			return current;
		});
		// Another purge is establishing it, or did: use its answer.
		if (established) return established;
		let state;
		try {
			state = await sendRegardless(breaker, scanForLegacy);
		} catch (err) {
			// Give the marker back, so the next purge scans again instead of
			// reporting residue for the rest of the lease.
			try { await evalCached(redis, ERASE_RECORD, 1, markerKey(), scanning); } catch { /* the lease ends it */ }
			throw err;
		}
		const marker = { since, state };
		// Only replace this scan's own marker. A legacy write can remove it.
		const settled = await sendRegardless(breaker, () => evalCached(redis, SETTLE_MARKER, 1, markerKey(), scanning, JSON.stringify(marker)));
		return Number(settled) === 1 ? marker : { since, state: 'residue' };
	}

	// One pass over the session keyspace: 'residue' at the first record in the
	// legacy layout, when the pass takes longer than SCAN_BUDGET_MS, or when
	// the Cluster topology moved during it (a resharded key can slip past
	// the per-master scans); otherwise 'clean'. Each page of up to 100 keys
	// costs one pipelined GETRANGE of the first 15 bytes per key, which is all
	// a qualified record needs; only other values are read in full. A value is
	// a legacy session by its shape: valid JSON that is neither a qualified
	// record nor a marker. Non-string keys, and values get() would read as a
	// miss, are not sessions.
	async function scanForLegacy() {
		const started = monotonicNow();
		const nodes = await allMasters(redis);
		const topology = await clusterTopology(redis, nodes);
		if (topology === null) return 'residue';
		const outer = redis.options?.keyPrefix || '';
		const pattern = escapeScanLiteral(outer + client.key(keyPrefix)) + '*';
		for (const node of nodes) {
			let cursor = '0';
			do {
				const [next, physicalKeys] = await node.scan(cursor, 'MATCH', pattern, 'COUNT', 100);
				const keys = outer ? physicalKeys.map(key => key.slice(outer.length)) : physicalKeys;
				cursor = String(next);
				const heads = await readValues(keys.map((key) => ['getrange', key, 0, QUALIFIED_HEAD.length - 1]));
				const others = keys.filter((_, i) => heads[i] != null && heads[i] !== '' && heads[i] !== QUALIFIED_HEAD);
				const values = await readValues(others.map((key) => ['get', key]));
				for (const raw of values) {
					if (raw == null || raw === '') continue;
					let value;
					try { value = JSON.parse(raw); } catch { continue; }
					if (unwrapQualified(value) === null && readMarker(raw) === null && raw !== COVERAGE_VALUE) return 'residue';
				}
				if (monotonicNow() - started > SCAN_BUDGET_MS) return 'residue';
			} while (cursor !== '0');
		}
		return (await clusterTopology(redis, nodes)) === topology ? 'clean' : 'residue';
	}

	// Values of single-key reads, in order; null for a key of another type.
	async function readValues(commands) {
		if (commands.length === 0) return [];
		const results = await execMultiSlot(redis, commands);
		return results.map(([err, value]) => {
			if (!err) return value;
			if (/WRONGTYPE/.test(String(err.message))) return null;
			throw err;
		});
	}

	// Coverage of the sessions a store without forgetIdentity writes. Such a
	// session has no index a qualified purge could read, so the store keeps a
	// coverage key alive, on the server's clock, for as long as a session it
	// wrote or slid may live; a qualified purge reports residue while the key
	// exists. A session lives at most `ttlMs` after the command that wrote or
	// slid it reached the server.
	//
	// A renewal is `SET key value NX PX 1.5 * ttlMs` plus `PEXPIRE key
	// 1.5 * ttlMs GT` when the server supports GT. Older servers use an
	// atomic compare-and-extend script. A client without scripting permission
	// uses WATCH and a bounded transaction on a short-lived dedicated
	// connection instead (see renewCoverageWithoutGT). A shorter-lived store
	// cannot move another deadline back.
	//
	// Before a write or slide the store awaits a renewal when its estimate of
	// what is left falls under AWAIT_BELOW = 1.25 * ttlMs: the command is sent
	// with at least that much coverage left, so one delayed by up to
	// `ttlMs / 4` (offline queue, MOVED or TRYAGAIN retries, a GC pause) still
	// lands inside it. If that renewal fails the command is not sent and
	// rejects with the renewal's error, so no legacy session lands without
	// coverage in place first; the next command tries again. Under
	// RENEW_BELOW = 1.375 * ttlMs it renews in the background without waiting,
	// so a renewal succeeds at most once per instance per `ttlMs / 8`; one is
	// in flight at a time, shared by concurrent callers, and a failed
	// background renewal is not retried in the background for RETRY_AFTER_MS.
	//
	// The estimate runs on the monotonic clock from before the SET was sent,
	// so it never outlasts the server's expiry. It is dropped when the wall
	// clock has moved on by more than `ttlMs / 4` more than the monotonic one
	// since that renewal started (suspended hosts, summed over every suspend),
	// and when an EXISTS of the key finds it gone (eviction, a flush, a
	// failover that lost it). That EXISTS is sent alongside a legacy command or
	// after a read that already slid the record, not awaited, at most one at a
	// time and at most once per CHECK_EVERY_MS; when it finds the key gone it
	// starts a background renewal.
	let coveredUntil = -Infinity;
	let coverage = null;
	let failedAt = -Infinity;
	let renewedWall = 0;
	let renewedMono = 0;
	let checking = false;
	let checkedAt = -Infinity;
	const AWAIT_BELOW = 1.25 * ttlMs;
	const RENEW_BELOW = 1.375 * ttlMs;
	const COVERAGE_TTL = Math.ceil(1.5 * ttlMs);
	const RETRY_AFTER_MS = Math.min(1_000, ttlMs / 4);
	const CHECK_EVERY_MS = Math.min(1_000, ttlMs / 16);
	function coverageKey() {
		return client.key(keyPrefix + COVERAGE_KEY);
	}
	function renewCoverage(gate = breaker) {
		if (coverage) return coverage;
		// Assigned before it can settle, and cleared only while it is still the
		// renewal in flight, so a SET that throws synchronously cannot leave a
		// settled promise behind.
		const renewal = sendRegardless(gate, sendRenewal).finally(() => { if (coverage === renewal) coverage = null; });
		coverage = renewal;
		return renewal;
	}
	let gtUnsupported = false;
	let scriptDenied = false;
	async function extendLegacy(key) {
		if (!scriptDenied) {
			try { await evalCached(redis, EXTEND_COVERAGE, 1, key, COVERAGE_VALUE, COVERAGE_TTL); return; }
			catch (error) {
				if (!scriptRefused(error)) throw error;
				scriptDenied = true;
			}
		}
		await renewCoverageWithoutGT(client, key, COVERAGE_VALUE, COVERAGE_TTL);
	}
	async function sendRenewal() {
		const started = monotonicNow();
		const wall = wallEpoch();
		const key = coverageKey();
		try {
			const created = redis.set(key, COVERAGE_VALUE, 'NX', 'PX', COVERAGE_TTL);
			let inserted;
			if (gtUnsupported) {
				inserted = await created;
			} else {
				const pair = commandPair(created, () => redis.pexpire(key, COVERAGE_TTL, 'GT'));
				const [creation, extension] = await Promise.allSettled(pair);
				if (creation.status === 'rejected') throw creation.reason;
				inserted = creation.value;
				if (extension.status === 'rejected') {
					if (!/syntax|wrong number|unsupported|unknown/i.test(String(extension.reason?.message))) throw extension.reason;
					gtUnsupported = true;
				}
			}
			if (gtUnsupported && inserted !== 'OK') await extendLegacy(key);
			coveredUntil = started + COVERAGE_TTL;
			renewedMono = started;
			renewedWall = wall;
		} catch (err) {
			failedAt = monotonicNow();
			throw err;
		}
	}
	function renewInBackground(gate = breaker) {
		if (coverage || monotonicNow() - failedAt < RETRY_AFTER_MS) return;
		renewCoverage(gate).catch(() => { /* the next command that needs it retries */ });
	}
	function coverageLeft() {
		const mono = monotonicNow();
		if (coveredUntil > -Infinity && (wallEpoch() - renewedWall) - (mono - renewedMono) > ttlMs / 4) coveredUntil = -Infinity;
		return coveredUntil - mono;
	}
	function coverLegacyWrites(gate = breaker) {
		const left = coverageLeft();
		if (left >= RENEW_BELOW) return null;
		if (left >= AWAIT_BELOW) {
			renewInBackground(gate);
			return null;
		}
		return renewCoverage(gate);
	}
	function checkCoverage(gate = breaker) {
		const mono = monotonicNow();
		if (checking || mono - checkedAt < CHECK_EVERY_MS) return;
		checkedAt = mono;
		const check = redis.exists(coverageKey());
		checking = true;
		check.then((found) => {
			checking = false;
			if (Number(found) === 0) {
				coveredUntil = -Infinity;
				renewInBackground(gate);
			}
		}, () => { checking = false; });
	}

	// One write or slide of a store without forgetIdentity, sent once the
	// coverage above holds; rejects with the renewal's error otherwise.
	async function legacyCommand(send, gate = breaker) {
		const pending = coverLegacyWrites(gate);
		if (pending) await pending;
		return sendRegardless(gate, () => {
			checkCoverage(gate);
			return send();
		});
	}

	// Replace the record while it still holds `expected`. Resolves whether it
	// did. Without scripting a write between the two commands can
	// still be lost, but a deleted record stays deleted.
	async function swapRecord(key, expected, raw) {
		if (!scriptDenied) {
			// With the script text, not its digest: a server that restarted would
			// ask for the text again, which is too late when the client quits.
			try { return Number(await redis.eval(SWAP_RECORD, 1, key, expected, raw, ttlMs)) === 1; }
			catch (error) {
				if (!scriptRefused(error)) throw error;
				scriptDenied = true;
			}
		}
		return await redis.get(key) === expected && await redis.set(key, raw, 'PX', ttlMs, 'XX') !== null;
	}

	// Adopt a record in the legacy layout where a legacy store would slide it:
	// extract its identity, index it, and replace the record with the
	// qualified layout and a fresh TTL while it still holds `raw`. Resolves
	// whether it was adopted. A record whose identity cannot be extracted is
	// left as it is and not extended.
	async function adoptLegacy(key, token, raw, value, gate = breaker) {
		let identity;
		try { identity = readIdentity(forgetIdentity(unwrapData(value)), 'session: forgetIdentity'); } catch { return false; }
		const epoch = identity !== null ? await indexOwner(identity, token, gate) : null;
		const wrapped = wrapQualified(identity, raw);
		const swapped = Number(await sendRegardless(gate, () => evalCached(redis, SWAP_RECORD, 1, key, raw, wrapped, ttlMs))) === 1;
		if (!swapped) return false;
		if (identity !== null) await confirmIndexed(key, token, identity, wrapped, epoch, gate);
		return true;
	}

	// Write a qualified record: index the new identity, then replace the record
	// and read the one it replaced in one transaction, so the previous
	// identity's index field can be dropped. `record` is what the legacy layout
	// stores ('' for no data). With `expected`, only a record that still holds
	// it is replaced. Resolves whether the record was written.
	async function writeQualified(key, token, record, expected, gate = breaker) {
		const identity = record === '' ? null : extractIdentity(unwrapData(JSON.parse(record)));
		const epoch = identity !== null ? await indexOwner(identity, token, gate) : null;
		const raw = record === '' ? '' : wrapQualified(identity, record);
		let previous = expected;
		if (expected === undefined) {
			const result = await sendRegardless(gate, async () =>
				checkedTransaction(await redis.multi().get(key).set(key, raw, 'PX', ttlMs).exec(), 'write'));
			previous = result[0][1];
		} else if (!(await sendRegardless(gate, () => swapRecord(key, expected, raw)))) {
			// The record changed or vanished: the field just written must not
			// outlive it.
			if (identity !== null) await reconcileOwner(key, token, identity, gate);
			return false;
		}
		await releasePrevious(key, previous, identity, token, gate);
		if (identity !== null) await confirmIndexed(key, token, identity, raw, epoch, gate);
		return true;
	}

	async function dropIndexField(identity, token, gate = breaker) {
		await sendRegardless(gate, () => redis.hdel(byIdentityKey(identity), token));
	}

	// A replacement for another identity, or for none, removes the token from
	// the previous identity's index. When that fails the field stays behind,
	// pointing at a record the previous identity no longer owns; purgeUser
	// checks the stored identity before deleting, so it only drops the field.
	// A write for the previous identity can land between the replacement and
	// the drop, so the record is read again and the field restored for it.
	async function releasePrevious(key, previous, identity, token, gate = breaker) {
		if (previous == null || previous === '') return;
		let stored;
		try { stored = unwrapQualified(JSON.parse(previous)); } catch { return; }
		if (stored === null || stored.identity === null) return;
		if (identity !== null && sameIdentity(stored.identity, identity)) return;
		try {
			await dropIndexField(stored.identity, token, gate);
			const raw = await sendRegardless(gate, () => redis.get(key));
			let current = null;
			try { current = raw ? unwrapQualified(JSON.parse(raw)) : null; } catch { /* not a qualified record */ }
			if (current?.identity && sameIdentity(current.identity, stored.identity)) await indexOwner(stored.identity, token, gate);
		} catch { /* reported to the breaker */ }
	}

	// Owner hashes can live on a different Redis Cluster slot from the record.
	// Recheck after each index change so a concurrent replacement is preserved.
	function storedOwner(raw) {
		if (!raw) return null;
		let value;
		try { value = JSON.parse(raw); } catch { return null; }
		return qualified ? unwrapQualified(value)?.identity ?? null : recordOwner(value);
	}

	async function reconcileOwner(key, token, owner, gate = breaker) {
		const index = qualified ? byIdentityKey(owner) : byUserKey(owner);
		let raw = await sendRegardless(gate, () => redis.get(key));
		for (let attempt = 0; attempt < MAX_CLOSE_ATTEMPTS; attempt++) {
			const current = storedOwner(raw);
			if (current !== null && (qualified ? sameIdentity(current, owner) : current === owner)) {
				await indexOwner(owner, token, gate);
			} else {
				await sendRegardless(gate, () => redis.hdel(index, token));
			}
			const latest = await sendRegardless(gate, () => redis.get(key));
			if (latest === raw) return;
			raw = latest;
		}
		throw incompleteIndex(new Error('session: the record kept changing during index cleanup'));
	}

	// The legacy counterpart of writeQualified, with the same `expected`.
	async function writeLegacy(key, token, raw, expected, gate = breaker) {
		const owner = await indexStored(raw, token, gate);
		const written = await legacyCommand(async () => expected === undefined
			? await redis.set(key, raw, 'PX', ttlMs) !== null
			: await swapRecord(key, expected, raw), gate);
		if (owner === null) return written;
		try {
			// A logout may have removed the prewritten field before SET completed.
			if (!written || !Number(await sendRegardless(gate, () => redis.hexists(byUserKey(owner), token)))) {
				await reconcileOwner(key, token, owner, gate);
			}
		} catch (cause) {
			// An unindexed record needs the same unconditional rollback as a qualified write.
			if (written) await evalCached(redis, ERASE_RECORD, 1, key, raw);
			throw incompleteIndex(cause);
		}
		return written;
	}

	function validateToken(token) {
		if (typeof token !== 'string' || token.length === 0) {
			throw new Error('session: token must be a non-empty string');
		}
		if (token.length > MAX_TOKEN_LENGTH) {
			throw new Error('session: token must contain at most ' + MAX_TOKEN_LENGTH + ' UTF-16 code units');
		}
		if (token.startsWith('byuser:')) {
			throw new Error('session: token must not begin with reserved prefix byuser:');
		}
		// Reserved in both modes, so a store upgraded before qualified writers
		// start already refuses a token that could name a qualified index.
		if (token.startsWith('identity:')) {
			throw new Error('session: token must not begin with reserved prefix identity:');
		}
	}

	// Whether a read can extend the TTL before it has seen the record. Not in a
	// store with an owner index, which has to be extended first, not while the
	// coverage needs a renewal, which a miss must not cause, and not without a
	// prefix, where a token can name a key that is no session.
	function slidesEarly() {
		return refreshOnGet && keyPrefix !== '' && !forgetUserId && !qualified && coverageLeft() >= RENEW_BELOW;
	}

	// Read a record, and extend it on the way when `early`. In the pair GET goes
	// first, so it takes the one call a half-open breaker admits.
	async function readRaw(key, early) {
		if (early && monotonicNow() >= pairUntil && typeof redis.getex === 'function') {
			const raw = await readAndSlide(key);
			if (raw !== REFUSED) return raw;
		}
		const read = sendRegardless(breaker, () => redis.get(key));
		if (!early) return read;
		return (await Promise.all([read, slideEarly(key, read)]))[0];
	}

	let pairUntil = -Infinity;
	async function readAndSlide(key) {
		let release;
		try { release = guardBreaker(breaker); } catch { /* sent all the same, decides nothing */ }
		try {
			const raw = await redis.getex(key, 'PX', ttlMs);
			if (release) admittedBreaker(breaker, release)?.success();
			return raw;
		} catch (err) {
			const refused = isReplyError(err) && !err.message.startsWith('WRONGTYPE');
			// The commands that follow tell the breaker what became of the read.
			if (refused) release?.();
			else {
				if (release) admittedBreaker(breaker, release)?.failure(err);
				// The session can have been extended although the answer is lost.
				checkCoverage();
			}
			// Redis answers reads while a failover holds back all writes.
			const late = err?.code === 'OPERATION_TIMEOUT' || err?.message === 'Command timed out';
			if (!refused && !late) throw err;
			pairUntil = monotonicNow() + TWO_COMMANDS_MS;
			await reconnected();
			return refused ? REFUSED : sendRegardless(breaker, () => redis.get(key));
		}
	}

	async function reconnected() {
		if (redis.status === undefined || isCluster(redis) || (redis.status === 'ready' && redis.stream?.writable !== false)) return;
		const { promise, resolve } = Promise.withResolvers();
		const timer = setTimer(resolve, RECONNECT_MS);
		redis.once('ready', resolve);
		try { await promise; }
		finally {
			clearTimer(timer);
			redis.removeListener('ready', resolve);
		}
	}

	// Never rejects. The breaker hears of a failure only when the read worked:
	// an outage counts once per read, and a success must not erase a failed one.
	async function slideEarly(key, read) {
		let release;
		try { release = guardBreaker(breaker); } catch { /* sent all the same, decides nothing */ }
		try {
			await redis.pexpire(key, ttlMs);
		} catch (err) {
			if (release && await read.then(() => true, () => false)) admittedBreaker(breaker, release)?.failure(err);
		} finally {
			release?.();
		}
	}

	async function get(token) {
		validateToken(token);
		const key = fullKey(token);
		const early = slidesEarly();
		const raw = await readRaw(key, early);
		if (raw == null) {
			mGet?.inc({ result: 'miss' });
			return null;
		}
		let data;
		try {
			data = JSON.parse(raw);
		} catch {
			// Corrupt entry - treat as miss; let the next set overwrite.
			mGet?.inc({ result: 'miss' });
			return null;
		}
		if (qualified) {
			// A record in the legacy layout is adopted into the qualified one
			// where a legacy store would have slid it.
			const stored = unwrapQualified(data);
			if (stored !== null) data = stored.record;
			if (refreshOnGet) {
				try {
					if (stored !== null) await slideQualified(key, token, stored.identity);
					else await adoptLegacy(key, token, raw, data);
				} catch { /* not slid */ }
			}
			mGet?.inc({ result: 'hit' });
			return data;
		}
		if (refreshOnGet) {
			// The refresh is best-effort: a read never fails because of it. When
			// the index field cannot be refreshed first, the record keeps its
			// current TTL instead of outliving its field. Redis failures were
			// already reported to the breaker where they happened.
			try {
				if (early) checkCoverage();
				else await slide(key, token, data);
			} catch { /* not slid */ }
		}
		mGet?.inc({ result: 'hit' });
		return data;
	}

	async function set(token, data) {
		validateToken(token);
		const key = fullKey(token);
		// A value with no JSON form (undefined) is stored as an empty record,
		// which get reads as a miss, rather than as whatever the client makes of it.
		const raw = JSON.stringify(data) ?? '';
		if (qualified) {
			await writeQualified(key, token, raw);
			mSet?.inc();
			return;
		}
		// The index field is written first: a failed index write rejects before
		// the record exists, so purgeUser can always find what set stored.
		await writeLegacy(key, token, raw);
		mSet?.inc();
	}

	async function touch(token) {
		validateToken(token);
		const refreshed = await refresh(token);
		mTouch?.inc({ result: refreshed ? 'present' : 'absent' });
		return refreshed;
	}

	// Extend a session without its data. Resolves whether it was present.
	async function refresh(token, gate = breaker) {
		const key = fullKey(token);
		if (!forgetUserId && !qualified) return Number(await legacyCommand(() => redis.pexpire(key, ttlMs), gate)) === 1;
		// The owner's index field is refreshed before the record slides, so the
		// owner is read from the record first.
		const raw = await sendRegardless(gate, () => redis.get(key));
		if (raw == null) return false;
		let value;
		// A corrupt record reads as a miss, as in get(), and is not slid.
		try { value = JSON.parse(raw); } catch { return false; }
		if (!qualified) return slide(key, token, value, gate);
		const stored = unwrapQualified(value);
		return stored !== null
			? slideQualified(key, token, stored.identity, gate)
			: adoptLegacy(key, token, raw, value, gate);
	}

	// A logout must reach Redis while the circuit is open: refusing it would
	// leave a valid session behind. The index cleanup after it decides nothing.
	async function del(token) {
		validateToken(token);
		const key = fullKey(token);
		let r;
		if (qualified || forgetUserId) {
			const result = await sendRegardless(breaker, async () => {
				return checkedTransaction(await redis.multi().get(key).unlink(key).exec(), 'delete');
			});
			r = result[1][1];
			const owner = storedOwner(result[0][1]);
			if (owner !== null) await reconcileOwner(key, token, owner, null);
		} else {
			r = await sendRegardless(breaker, () => redis.unlink(key));
		}
		const removed = Number(r) === 1;
		mDelete?.inc({ result: removed ? 'present' : 'absent' });
		return removed;
	}

	async function clear() {
		// SCAN-based cleanup. Cluster-wide cost scales with total session
		// count. This deletes sessions on behalf of every instance sharing
		// the prefix. Reserve it for isolated tests and operator wipes.
		// For shutdown, stop extensions and quit the Redis client.
		//
		// Routed through the shared scanAndUnlink helper so the wipe is
		// correct on a Redis Cluster: it runs an independent SCAN per master
		// node and unlinks one key at a time (session keys are independent
		// and span hash slots, so a batched multi-key UNLINK would
		// CROSSSLOT). On standalone it batches into a single SCAN loop with
		// batched UNLINK, preserving the original throughput shape.
		// It revokes every session, so like delete it runs with an open circuit.
		const pattern = escapeScanLiteral(client.key(keyPrefix)) + '*';
		await sendRegardless(breaker, async () => {
			// The coverage key is put back: stores without forgetIdentity that
			// still run rely on it until it expires.
			const left = Number(await redis.pttl(coverageKey()));
			await scanAndUnlink(redis, pattern);
			if (left > 0) await redis.set(coverageKey(), COVERAGE_VALUE, 'PX', left, 'NX');
		});
	}

	// --- Lifecycle layer: create() token mint + WS hook wiring ----------------
	//
	// The lifecycle layer stores a WRAPPED record `{ d: data, c: createdAt }` at
	// the same key, so the minted-at stamp (for maxAgeMs) rides with the session.
	// The raw get/set above are the LOW-LEVEL layer (unwrapped data) for direct
	// token management; delete/touch/clear are shape-agnostic and serve both. Do
	// not mix raw `set`/`get` with `create()` on the same token.

	async function readRecord(token) {
		validateToken(token);
		const key = fullKey(token);
		// An absolute lifetime has to be checked before the record is extended.
		const early = maxAgeMs === undefined && slidesEarly();
		const raw = await readRaw(key, early);
		if (raw == null) return null;
		let rec;
		try { rec = JSON.parse(raw); } catch { return null; }
		// Qualified mode reads the record inside its identity wrapper; one in
		// the legacy layout is adopted when the load slides it.
		const stored = qualified ? unwrapQualified(rec) : null;
		const legacyLayout = qualified && stored === null ? rec : undefined;
		if (stored !== null) rec = stored.record;
		if (!rec || typeof rec !== 'object' || !('d' in rec)) return null;
		const createdAt = Number(rec.c) || 0;
		// Absolute timeout. With maxAgeMs set, a record we cannot prove is fresh -
		// too old, OR carrying a missing/non-positive creation stamp - is treated
		// as expired (fail-safe; a corrupt stamp can never yield an ageless
		// session) and the stale key is best-effort reaped.
		if (maxAgeMs != null && (createdAt <= 0 || (wallEpoch() - createdAt) > maxAgeMs)) {
			try { await sendRegardless(breaker, () => redis.unlink(key)); } catch { /* already expired */ }
			return null;
		}
		if (refreshOnGet) {
			// Best-effort, as in get(): a load never fails because of it.
			try {
				if (stored !== null) await slideQualified(key, token, stored.identity);
				else if (qualified) await adoptLegacy(key, token, raw, legacyLayout);
				else if (early) checkCoverage();
				else await slide(key, token, rec);
			} catch { /* not slid */ }
		}
		return { data: rec.d, createdAt, raw };
	}

	async function writeRecord(token, data, createdAt) {
		validateToken(token);
		const key = fullKey(token);
		const record = { d: data, c: createdAt };
		const raw = JSON.stringify(record);
		if (qualified) {
			await writeQualified(key, token, raw);
			return;
		}
		// Index first, as in set().
		await writeLegacy(key, token, raw);
	}

	// `{ d, c }` of a stored value, recognized as the load does. A store without
	// forgetIdentity can meet the identity wrapper here: another process may have
	// adopted the record after this one loaded it.
	function unwrapRecord(raw) {
		const value = JSON.parse(raw);
		const record = unwrapQualified(value)?.record ?? value;
		return isPlainObject(record) && 'd' in record ? record : { d: record };
	}

	// Whether the owner of `data` can be extracted, so that one connection's
	// data cannot make the write it shares with others fail.
	function ownerReadable(data) {
		try {
			if (qualified) extractIdentity(data);
			else if (forgetUserId) extractOwner(data);
			return true;
		} catch { return false; }
	}

	// Disconnect is the last chance to persist the socket's data. Pass a null
	// breaker through both the record write and its indexing work. Neither
	// should depend on, or settle, a probe owned by another operation.
	// Other connections of the session may have closed since this one loaded
	// it, so only what this one changed goes into the stored record. A session
	// deleted while its socket was open (logout, or erasure purging the user)
	// is never recreated by the close that follows.
	async function persist({ token, data, createdAt, raw }) {
		const loaded = unwrapRecord(raw).d;
		const json = JSON.stringify(data);
		if (json === JSON.stringify(loaded)) await refresh(token, null);
		else await shareWrite(token, { loaded, current: JSON.parse(json), createdAt, raw });
	}

	// The last write per token. Connections that close while one is under way
	// share the next, so many of them do not compete for the same record.
	const closing = new Map();
	function shareWrite(token, change) {
		const last = closing.get(token);
		if (last?.waiting) {
			last.changes.push(change);
			return last.done;
		}
		const write = { changes: [change], waiting: true, done: null };
		write.done = Promise.resolve(last?.done).catch(() => {}).then(() => {
			write.waiting = false;
			return writeChanges(token, write.changes, last === undefined);
		}).finally(() => { if (closing.get(token) === write) closing.delete(token); });
		closing.set(token, write);
		return write.done;
	}

	async function writeChanges(token, changes, first) {
		const key = fullKey(token);
		// The record as the last of these connections loaded it is worth the first
		// attempt: it saves a round trip, and it reaches Redis even when a client
		// the application opened itself quits right after the sockets end. Not
		// with an owner index, which would be written again for an erased session.
		let raw = qualified || forgetUserId || !first ? await redis.get(key) : changes.at(-1).raw;
		for (let attempt = 0; raw != null && attempt < MAX_CLOSE_ATTEMPTS; attempt++) {
			const stored = unwrapRecord(raw);
			let d = stored.d;
			for (const { loaded, current } of changes) {
				const merged = mergeChanges(d, loaded, current);
				if (ownerReadable(merged)) d = merged;
			}
			if (d === stored.d) return;
			const record = JSON.stringify({ d, c: typeof stored.c === 'number' ? stored.c : changes[0].createdAt });
			if (await (qualified ? writeQualified : writeLegacy)(key, token, record, raw, null)) return;
			raw = await redis.get(key);
		}
	}

	/**
	 * Mint a NEW session server-side and return its opaque token (256-bit
	 * CSPRNG via the runtime seam). Call at login - or in the adapter's
	 * `authenticate` hook - and set the returned token as an httpOnly + secure +
	 * sameSite cookie; `identify` then reads it on connect. Minting tokens only
	 * server-side (never trusting a client-presented one) is what makes the
	 * lifecycle immune to session fixation.
	 *
	 * @param {*} [data] - Initial session data (JSON-serializable). Defaults to `{}`.
	 * @returns {Promise<string>} the new token
	 */
	async function create(data) {
		const token = randomBytes(TOKEN_BYTES).toString('hex');
		await writeRecord(token, data ?? {}, wallEpoch());
		mCreate?.inc();
		return token;
	}

	// Resolve + load the session for an upgrade ctx. Returns the session record,
	// `null` (anonymous: no identify, no/blank/oversized token, or an unknown
	// token - LOAD-ONLY never creates one), or REJECT (a storage/identify error
	// under onLoadError: 'reject', i.e. fail-closed).
	async function loadSessionForCtx(ctx) {
		if (typeof identify !== 'function') return null;
		let token;
		try {
			token = identify(ctx);
		} catch {
			return onLoadError === 'anonymous' ? null : REJECT;
		}
		if (!token || typeof token !== 'string' || token.length > MAX_TOKEN_LENGTH) return null;
		let rec;
		try {
			rec = await readRecord(token);
		} catch {
			return onLoadError === 'anonymous' ? null : REJECT;
		}
		if (!rec) return null; // unknown / expired token -> anonymous, never created
		return { token, ...rec };
	}

	async function persistFromWs(ws) {
		let ud;
		try { ud = typeof ws?.getUserData === 'function' ? ws.getUserData() : null; }
		catch { return; } // socket closed mid-await: getUserData throws
		const session = ud && ud[SESSION_SLOT];
		if (!session || typeof session.token !== 'string') return;
		// A graceful shutdown ends every socket and quits the client without
		// waiting for the close hooks, and most writes need a reply in between.
		const saved = persist(session);
		const forget = beforeQuit(redis, () => saved);
		// Best-effort: a close hook must never throw.
		try { await saved; }
		catch { /* The socket is gone. A Redis failure cannot be retried here. */ }
		finally { forget(); }
	}

	/**
	 * Compose session load/persist into the adapter `hooks.ws`. Returns
	 * `{ upgrade, close }` to spread into your WS handler. Your own upgrade/close
	 * still run: upgrade runs FIRST (a `false` rejection short-circuits with no
	 * session load), then the session is loaded (LOAD-ONLY) and attached to the
	 * connection; close persists the session then runs your close.
	 *
	 * Your upgrade answers as it does without the store: an object accepts and
	 * `false` refuses. `null`, `undefined`, `0`, `NaN` and `''`, bare or as the
	 * user data of `upgradeResponse()`, refuse as well, because they are what a
	 * lookup that found nobody answers.
	 *
	 * @param {{ upgrade?: Function, close?: Function }} [userHooks]
	 */
	function withHooks(userHooks = {}) {
		const userUpgrade = userHooks && userHooks.upgrade;
		const userClose = userHooks && userHooks.close;
		let emptyAnswerReportedAt = -Infinity;
		// Any client can repeat the request behind it, so one line a minute.
		const reportEmptyAnswer = (answer) => {
			const now = monotonicNow();
			if (now - emptyAnswerReportedAt < 60_000) return;
			emptyAnswerReportedAt = now;
			const kind = answer === null ? 'null'
				: answer === undefined ? 'undefined'
				: answer === '' ? 'an empty string'
				: 'the number ' + answer;
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.SESSION_UPGRADE_ANSWER, {
				detail: ' It returned ' + kind + '. Return an object to accept, {} for a visitor without user data, and false to refuse.'
			});
		};
		return {
			async upgrade(ctx) {
				let result;
				if (typeof userUpgrade === 'function') {
					result = await userUpgrade(ctx);
					const answer = result !== null && typeof result === 'object' && Object.getOwnPropertyDescriptor(result, UPGRADE_RESPONSE_BRAND)?.value === true
						? result.userData
						: result;
					// App rejected, or its lookup found nobody: no session load. Refused
					// here, because an adapter older than this rule opens on null.
					if (!answer) {
						if (answer !== false) reportEmptyAnswer(answer);
						return false;
					}
					// Text, a number or `true` is no answer. The adapter says so.
					if (typeof answer !== 'object' && typeof answer !== 'function') return result;
				}
				// Normalize the base userData to attach to, preserving an
				// upgradeResponse() wrapper if the app returned one.
				let wrapper = null;
				let userData;
				if (result !== null && typeof result === 'object' && Object.getOwnPropertyDescriptor(result, UPGRADE_RESPONSE_BRAND)?.value === true) {
					wrapper = result;
					userData = (result.userData && typeof result.userData === 'object') ? result.userData : {};
				} else if (result && typeof result === 'object') {
					userData = result;
				} else {
					userData = {};
				}
				const session = await loadSessionForCtx(ctx);
				if (session === REJECT) { mLifecycle?.inc({ result: 'rejected' }); return false; }
				if (session) {
					userData[SESSION_SLOT] = session;
					mLifecycle?.inc({ result: 'loaded' });
				} else {
					mLifecycle?.inc({ result: 'anonymous' });
				}
				if (wrapper) { wrapper.userData = userData; return wrapper; }
				return userData;
			},
			async close(ws, ctx) {
				await persistFromWs(ws);
				if (typeof userClose === 'function') await userClose(ws, ctx);
			}
		};
	}

	/**
	 * The live, mutable session data for a connection wired via `withHooks`, or
	 * `null` for an anonymous connection (no/unknown token) or a closed socket.
	 * Mutate the returned object in place; its changes are persisted once, on disconnect.
	 *
	 * @param {*} ws
	 * @returns {*}
	 */
	function of(ws) {
		let ud;
		try { ud = typeof ws?.getUserData === 'function' ? ws.getUserData() : null; }
		catch { return null; }
		const session = ud && ud[SESSION_SLOT];
		return session ? session.data : null;
	}

	// One pipelined round trip of independent single-key commands, routed per
	// slot on a Cluster. Never rejects: a failure fills every row. Counts once
	// against the breaker, and only an erasure uses it, so it is always sent.
	async function batch(commands) {
		if (!commands.length) return [];
		let results;
		try {
			await sendRegardless(breaker, async () => {
				results = await execMultiSlot(redis, commands);
				const err = firstCommandError(results);
				if (err) throw err;
			});
		} catch (err) {
			results ??= commands.map(() => [err, undefined]);
		}
		return results;
	}

	// How a stored record relates to the identity being purged: 'owned' (delete
	// it), 'other' (it belongs to another identity or to none, so only the
	// index field goes) or 'residue' (qualified mode found a record in the
	// legacy layout, which names no tenant and is neither deleted nor
	// attributed). Throws when the record cannot be parsed or attributed.
	function classify(raw, target) {
		const value = JSON.parse(raw);
		if (!qualified) return recordOwner(value) === target ? 'owned' : 'other';
		const stored = unwrapQualified(value);
		if (stored === null) return 'residue';
		return stored.identity !== null && sameIdentity(stored.identity, target) ? 'owned' : 'other';
	}

	// Erase one bounded chunk of a user's indexed tokens. A record is deleted
	// only while it still holds the exact bytes inspected and those bytes name
	// this user. A missing record, or one that now belongs to someone else or
	// to nobody, only loses its index field. A record that cannot be read or
	// attributed keeps its field so a retry revisits it.
	async function purgeTokens(idxKey, target, tokens) {
		let removed = 0;
		let failure = null;
		let residue = false;
		const resolved = [];
		let pending = tokens;
		for (let attempt = 0; attempt < MAX_ERASE_ATTEMPTS && pending.length > 0; attempt++) {
			const reads = await batch(pending.map((token) => ['get', fullKey(token)]));
			const owned = [];
			for (let i = 0; i < pending.length; i++) {
				const [err, raw] = reads[i];
				if (err) { failure ??= err; continue; }
				// An empty record (a token set to undefined) holds no data and no owner.
				if (raw == null || raw === '') { resolved.push(pending[i]); continue; }
				let relation;
				try { relation = classify(raw, target); } catch (error) { failure ??= error; continue; }
				if (relation === 'owned') owned.push({ token: pending[i], raw });
				else if (relation === 'residue') residue = true;
				else resolved.push(pending[i]);
			}
			pending = [];
			if (owned.length === 0) break;
			const erase = evalCachedName(redis, ERASE_RECORD);
			const erased = await batch(owned.map(({ token, raw }) => [erase, 1, fullKey(token), raw]));
			for (let i = 0; i < owned.length; i++) {
				const [err, n] = erased[i];
				if (err) failure ??= err;
				else if (Number(n) === 1) { removed++; resolved.push(owned[i].token); }
				else pending.push(owned[i].token); // changed since it was read: inspect again
			}
		}
		if (pending.length > 0) failure ??= new Error('session: records kept changing during erasure');
		if (resolved.length > 0) {
			try {
				await sendRegardless(breaker, () => redis.hdel(idxKey, ...resolved));
			} catch (err) {
				failure ??= err;
			}
		}
		return { removed, failure, residue };
	}

	// Whether a record in the legacy layout is still listed in the legacy index
	// of this raw user id. Such a record was written before qualified mode, so
	// it names no tenant: it may belong to any tenant's user of that id, and a
	// qualified purge can neither delete nor rule it out.
	async function legacyResidue(userId) {
		const tokens = await sendRegardless(breaker, () => redis.hkeys(byUserKey(userId)));
		for (const token of tokens) validateToken(token);
		for (let i = 0; i < tokens.length; i += PURGE_CHUNK) {
			const chunk = tokens.slice(i, i + PURGE_CHUNK);
			const reads = await batch(chunk.map((token) => ['get', fullKey(token)]));
			for (const [err, raw] of reads) {
				if (err) throw err;
				if (raw == null || raw === '') continue;
				let stored;
				try { stored = unwrapQualified(JSON.parse(raw)); } catch { return true; }
				if (stored === null) return true;
			}
		}
		return false;
	}

	// Move the identity's erasure counter, then list its indexed tokens,
	// atomically: every write whose index field this listing misses read the
	// old counter and deletes its own record when it sees the new one. The
	// counter field outlives the purge by ERASURE_FENCE_MS.
	async function fenceAndList(idxKey) {
		const perField = await fieldExpiryReady();
		if (!perField) {
			const fields = await evalCached(redis, FENCE_AND_LIST, 1, idxKey, ERASURE_FIELD, ERASURE_FENCE_MS);
			return fields.filter((field) => field !== ERASURE_FIELD);
		}
		const tx = redis.multi();
		tx.hincrby(idxKey, ERASURE_FIELD, 1);
		tx.hpexpire(idxKey, ERASURE_FENCE_MS, 'FIELDS', 1, ERASURE_FIELD);
		tx.hkeys(idxKey);
		const result = checkedTransaction(await tx.exec(), 'erasure');
		return result[result.length - 1][1].filter((field) => field !== ERASURE_FIELD);
	}

	/**
	 * Right-to-erasure (`live.forget`): revoke every session a user holds. Reads
	 * only this user's token index, which covers every record written or slid
	 * for the user, and deletes each indexed record that still belongs to them;
	 * deletes compare the inspected bytes, so a concurrent replacement survives.
	 * Cost scales with the user's own sessions, never with the keyspace. A no-op
	 * when no extractor is wired - session values are opaque to the store, so
	 * without one a user's tokens are not addressable.
	 *
	 * With `forgetUserId`, `tenantId` is accepted for the uniform store
	 * contract and the index is keyed by raw userId. With `forgetIdentity` the
	 * purge addresses exactly `(tenantId, userId)`, null being only the
	 * untenanted scope, and rejects as incomplete while the legacy index of
	 * that raw user id still lists a record written before qualified mode.
	 *
	 * Like delete, it is sent whatever the breaker says: a refused revocation
	 * would leave every session of the user valid.
	 * @param {string | null} tenantId
	 * @param {string} userId
	 * @returns {Promise<number>} sessions revoked
	 */
	async function purgeUser(tenantId, userId) {
		if ((!forgetUserId && !qualified) || typeof userId !== 'string' || userId.length === 0) return 0;
		const target = qualified ? purgeIdentity(tenantId, userId, 'session: purgeUser') : userId;
		const idxKey = qualified ? byIdentityKey(target) : byUserKey(userId);
		let tokens;
		try {
			tokens = await sendRegardless(breaker, () => qualified ? fenceAndList(idxKey) : redis.hkeys(idxKey));
		} catch (err) {
			throw Object.assign(incompleteIndex(err), { removed: 0 });
		}
		// Refuse legacy namespace collisions before deleting any indexed key.
		// An old caller token may otherwise name another user's index.
		try {
			for (const token of tokens) validateToken(token);
		} catch (err) {
			throw Object.assign(incompleteIndex(err), { removed: 0 });
		}
		let removed = 0;
		let failure = null;
		let residue = false;
		// Every chunk is attempted, so one unreadable record still lets the
		// rest of the user's sessions go; the purge then reports incomplete.
		for (let i = 0; i < tokens.length; i += PURGE_CHUNK) {
			const outcome = await purgeTokens(idxKey, target, tokens.slice(i, i + PURGE_CHUNK));
			removed += outcome.removed;
			failure ??= outcome.failure;
			residue ||= outcome.residue;
		}
		if (qualified && !failure && !residue) {
			try {
				// Sessions in the legacy layout carry no index this purge could
				// read; those still listed by a forgetUserId index are checked
				// one by one.
				residue = await legacyMayExist() || await legacyResidue(userId);
			} catch (err) { failure = err; }
		}
		if (failure) {
			const error = failure.erasureIndexIncomplete ? failure : incompleteIndex(failure);
			throw Object.assign(error, { removed });
		}
		if (residue) {
			throw legacyResidueError('ERASURE_INCOMPLETE', 'session: a session written before forgetIdentity was enabled names no tenant and may hold this user id', removed);
		}
		return removed;
	}

	// A Redis error names the command it answers, and in this store the
	// arguments are session tokens and records. `keepClientCommandDataOutOfErrors`
	// strips them at the driver as errors are produced, and every rejection of
	// the public surface also passes through `rethrowWithoutCommandData` as a
	// boundary guard for custom or unhooked clients.
	return {
		get: (token) => get(token).catch(rethrowWithoutCommandData),
		set: (token, data) => set(token, data).catch(rethrowWithoutCommandData),
		touch: (token) => touch(token).catch(rethrowWithoutCommandData),
		delete: (token) => del(token).catch(rethrowWithoutCommandData),
		clear: () => clear().catch(rethrowWithoutCommandData),
		create: (data) => create(data).catch(rethrowWithoutCommandData),
		purgeUser: (tenantId, userId) => purgeUser(tenantId, userId).catch(rethrowWithoutCommandData),
		withHooks,
		of
	};
}
