import { operationError } from './errors.js';
/**
 * Durable right-to-erasure store for `live.forget`.
 *
 * Composes the per-backend stores an app already wired (connection registry,
 * idempotency, presence, cursor, ...) into the single duck-typed store the
 * realtime layer consumes via `configureForget({ store })`. Each composed store
 * exposes `purgeUser(tenantId, userId, cascade) => Promise<number>`; this
 * fan-out calls them all, returns a per-store breakdown, and - critically for a
 * GDPR erasure - attempts EVERY store even if one fails, then rejects if any
 * failed so the realtime layer surfaces the incomplete erasure for retry
 * (`live.forget` maps a durable rejection to `FORGET_STORE_FAILED`).
 *
 * With `options.redis` (the same client the app stashes on `platform.redis`),
 * the purge additionally erases the user from the CLUSTER-WIDE room state the
 * realtime layer keeps in Redis, and the result becomes the envelope
 * `{ rowsAffected, ownerSuccessions, presenceTopics, cursorTopics }`:
 *
 * - Room-owner hashes (`__live-room-owner:<topic>`): the user's membership
 *   fields are removed from every room in the tenant scope, and where the user
 *   held the owner role an atomic script picks the successor (lowest join
 *   sequence, the same rule as the realtime leave transition) or vacates the
 *   emptied room. Removing the membership everywhere matters beyond the owned
 *   rooms: a leftover join-sequence field could otherwise elect the ERASED
 *   user as a later succession's winner. The ownership check runs INSIDE the
 *   script, so a room whose owner already changed (a local leave racing this
 *   purge on another instance) is skipped without a spurious change.
 * - Presence rosters (`__live-presence:<topic>`): the user's count/data fields
 *   are removed from every roster in the tenant scope. The in-memory presence
 *   purge only releases refs LOCAL to the forgetting instance; refs held on
 *   other instances would otherwise leave the erased user visible in every
 *   roster snapshot until the TTL. Cursor-only publishers live in the same
 *   key space under the reserved control topic `\0cursors:<topic>`; the same
 *   sweep erases their fields.
 *
 * A tenant's erasure covers the rooms all tenants share as well. Their members
 * are stored under a key that names the tenant, so the same id in another
 * tenant keeps its entries.
 *
 * The realtime layer publishes each returned succession on the room's `:owner`
 * stream (through the replay buffer), so live subscribers on every replica and
 * resumers see the successor rather than the erased owner. `presenceTopics`
 * and `cursorTopics` name the wire topics whose roster or cursor-publisher
 * entry this sweep actually erased (the control prefix stripped). Without
 * `options.redis` the return shape is the plain per-store breakdown,
 * byte-identical to before.
 *
 * The realtime layer writes those hashes, so it also knows which client and
 * key builder it used. It hands both over as `roomStore` in the fourth
 * argument of `purgeUser`, and the sweep then covers exactly that namespace.
 * A version that hands nothing over writes either the wrapper's namespace or
 * the unprefixed one, and the store sweeps both.
 *
 * The realtime layer never imports this; it only sees `{ purgeUser }`.
 *
 * @example
 * ```js
 * import { createForgetStore } from 'svelte-adapter-uws-extensions/forget-store';
 * import { configureForget } from 'svelte-realtime/server';
 *
 * configureForget({
 *   store: createForgetStore({ registry, idempotency }, { redis }),
 *   platform // for the in-memory presence cluster-roster leg
 * });
 * ```
 *
 * @module svelte-adapter-uws-extensions/forget-store
 */

import { escapeScanLiteral, scanKeys } from './redis-scan.js';
import { evalCached } from './eval-cached.js';
import { keepCommandDataOutOfErrors, withoutCommandData } from './command-errors.js';
import { topicInTenant, SHARED_TOPIC_NS } from './tenant-topic.js';
import { roomOwnerKey } from './room-owner-event.js';
import { isTenantId, MAX_TENANT_ID_LEN } from './forget-identity.js';
import { defineOptions, describeArgument, option } from './options.js';

// The realtime layer's cluster key shapes (room-owner.js / presence.js /
// tenant.js). A client key builder can prefix each family, leaving the
// wire topic and hash fields unchanged. The owner hash carries
// 'o' (owner) / 'q' (join-seq allocator) / 'j:<key>' (member join seq) /
// 'n:<key>' (cluster connection count), the presence roster carries
// 'c:<key>' (count) / 'd:<key>' (data JSON), and a tenant-scoped wire topic
// is '@t/<tenantId>/<topic>'.
const OWNER_KEY_PREFIX = '__live-room-owner:';
const PRESENCE_KEY_PREFIX = '__live-presence:';
// Cursor-only publishers share the roster key space under a reserved control
// topic: `__live-presence:\0cursors:<wire topic>`.
const CURSOR_CONTROL_PREFIX = '\0cursors:';
// Mirrors the realtime owner hash's idle TTL: a purge that touches a
// still-populated hash refreshes the same expiry the join/leave transitions
// apply, so the purge never shortens or removes a live room's TTL contract.
const OWNER_TTL_SEC = 3600;

/**
 * The name a user's entries carry in the rooms of a topic. A shared room
 * (`@s/<topic>`) holds members of several tenants, and the realtime layer names
 * a tenant's member there `@t/<tenantId>/<id>`. It therefore stores an
 * untenanted id that starts with `@` as `__auth_<id>` in shared rooms, so the
 * untenanted id `@t/acme/1` is not user `1` of tenant `acme`.
 * @param {string | null} tenantId
 * @param {string} topic
 * @param {string} userId
 * @returns {string}
 */
function roomMember(tenantId, topic, userId) {
	return tenantId === null && userId.startsWith('@') && topic.startsWith(SHARED_TOPIC_NS) ? '__auth_' + userId : userId;
}

// Force-evict one user from one room-owner hash, atomically. Removes the
// user's membership fields unconditionally; when the user holds the owner
// role, picks the successor exactly like the realtime leave transition (the
// remaining member with the lowest join sequence, lexicographic key compare
// as the tie backstop) or clears the role and allocator when the room
// emptied. The o == user check lives INSIDE the script so a concurrent
// owner change on another replica makes this a no-op rather than a second,
// conflicting succession. Returns {ownerOrEmpty, reason, touchedFieldCount}
// with reason '' when ownership did not change.
const OWNER_FORGET_EVICT_SCRIPT =
	'-- OWNER_FORGET_EVICT\n' +
	"local k = ARGV[1]\n" +
	"local removed = redis.call('HDEL', KEYS[1], 'j:' .. k, 'n:' .. k)\n" +
	"local o = redis.call('HGET', KEYS[1], 'o')\n" +
	"if not o or o ~= k then\n" +
	"  if removed > 0 then redis.call('EXPIRE', KEYS[1], ARGV[2]) end\n" +
	"  return {o or '', '', removed}\n" +
	"end\n" +
	"local all = redis.call('HGETALL', KEYS[1])\n" +
	"local best = nil\n" +
	"local bestSeq = nil\n" +
	"for i = 1, #all, 2 do\n" +
	"  local f = all[i]\n" +
	"  if string.sub(f, 1, 2) == 'j:' then\n" +
	"    local cand = string.sub(f, 3)\n" +
	"    local s = tonumber(all[i + 1])\n" +
	"    if s ~= nil and s > -math.huge and s < math.huge and (bestSeq == nil or s < bestSeq or (s == bestSeq and cand < best)) then\n" +
	"      best = cand\n" +
	"      bestSeq = s\n" +
	"    end\n" +
	"  end\n" +
	"end\n" +
	"if best then\n" +
	"  redis.call('HSET', KEYS[1], 'o', best)\n" +
	"  redis.call('EXPIRE', KEYS[1], ARGV[2])\n" +
	"  return {best, 'succeeded', removed + 1}\n" +
	"end\n" +
	"redis.call('HDEL', KEYS[1], 'o', 'q')\n" +
	"return {'', 'vacated', removed + 1}";

// `topicInTenant` / `TENANT_TOPIC_NS` come from shared/tenant-topic.js. The
// rule is shared rather than restated because this purge fans out across
// several stores at once, and a store applying a different rule silently
// widens or narrows the erasure the caller asked for - which is exactly what
// happened while each store held its own answer.

// Tenant ids reach this store from the realtime layer already validated, but
// createForgetStore is a public API: a raw prefix scope makes tenant 'a' match
// '@t/a/b/...' (cross-tenant reach), and ''/non-strings silently select the
// null-tenant scope. Validate at the store boundary.
//
// The charset is the widest one that CANNOT break the `@t/<id>/` prefix match
// this scope is decided by, not a stylistic house rule - so `.` and `:` are in
// (`acme.com` and `acme:eu` are ordinary tenant ids and a thrown erasure is a
// poor answer to one), and `/` stays out permanently: allowing it would make
// tenant `a` and tenant `a/b` both match the topic `@t/a/b/x`, which is the
// cross-tenant reach the guard exists for. The length bound stays for the same
// reason it always applied - an id is a scope key, not a payload.
//
// `_` is safe here only because `tenantTopicSql` uses `left(topic, ...)` rather
// than LIKE, where `_` is a single-character wildcard; see tenant-topic.js.
function validateTenantId(tenantId) {
	// A missing tenant is refused rather than read as the untenanted scope: a
	// qualified store would otherwise erase only the null-tenant identity and
	// report success, and a direct call to that store refuses it as well.
	if (tenantId === undefined) {
		throw new Error('forget-store: tenant id is required - pass null for the untenanted scope');
	}
	if (tenantId === null) return null;
	// Non-strings are refused rather than coerced. On an erasure path a silent
	// miss is worse than a loud refusal: the data was written under whatever
	// representation the WRITER used, and coercing here would report a
	// successful purge of a scope that may never have existed.
	if (typeof tenantId !== 'string') {
		throw new Error(
			'forget-store: tenant id must be null (untenanted scope) or a string - got ' +
			typeof tenantId + '. Stringify it at the call site, using the same representation the data was written under.'
		);
	}
	if (!isTenantId(tenantId)) {
		throw new Error(
			'forget-store: tenant id must be a non-empty string of [a-zA-Z0-9_.:-], at most ' +
			MAX_TENANT_ID_LEN + ' chars (a "/" would let one tenant\'s scope reach another\'s); got ' + describeArgument(tenantId)
		);
	}
	return tenantId;
}

// Bound the cluster-purge fan-out: one erasure touches O(rooms) keys and a
// raw Promise.allSettled fires one concurrent Redis command per room
// A small worker pool keeps per-room failure isolation identical
// while capping in-flight commands.
const PURGE_CONCURRENCY = 16;
async function mapBounded(items, limit, fn) {
	const results = new Array(items.length);
	let next = 0;
	async function worker() {
		while (next < items.length) {
			const i = next++;
			try {
				results[i] = { status: 'fulfilled', value: await fn(items[i]) };
			} catch (reason) {
				results[i] = { status: 'rejected', reason };
			}
		}
	}
	const workers = [];
	for (let i = 0; i < Math.min(limit, items.length); i++) workers.push(worker());
	await Promise.all(workers);
	return results;
}

/**
 * Enumerate the realtime cluster keys under `keyPrefix` (cluster-aware: one
 * SCAN per master) and return `{ key, topic, cursor, member }` entries for the
 * topics that can hold the user: those inside the tenant scope and, for a
 * tenant, the shared ones. `key` is ready for prefixed command use and
 * `member` is the name the topic stores the user under. With
 * `controlPrefix`, a topic carrying it is reported without it and flagged
 * `cursor`, and the tenant scope applies to that unprefixed wire topic.
 * @param {any} redis
 * @param {string} keyPrefix The room key family including any wrapper prefix
 * @param {string | null} tenantId
 * @param {string} userId
 * @param {string} [controlPrefix]
 * @returns {Promise<Array<{ key: string, topic: string, cursor: boolean, member: string }>>}
 */
async function scanTenantTopics(redis, keyPrefix, tenantId, userId, controlPrefix) {
	const sharedMember = tenantId === null ? null : roomOwnerKey(true, tenantId, userId);
	const found = await scanKeys(redis, escapeScanLiteral(keyPrefix) + '*');
	const out = [];
	for (const key of found) {
		if (!key.startsWith(keyPrefix)) {
			throw operationError('ERASURE_INCOMPLETE', 'forget-store: unexpected Redis key outside the room prefix');
		}
		let topic = key.slice(keyPrefix.length);
		const cursor = controlPrefix !== undefined && topic.startsWith(controlPrefix);
		if (cursor) topic = topic.slice(controlPrefix.length);
		if (topicInTenant(tenantId, topic)) out.push({ key, topic, cursor, member: roomMember(tenantId, topic, userId) });
		else if (sharedMember !== null && topic.startsWith(SHARED_TOPIC_NS)) out.push({ key, topic, cursor, member: sharedMember });
	}
	return out;
}

/**
 * Cluster-wide room-owner force-evict for one user. GDPR forgets are rare,
 * so the O(total rooms) SCAN needs no reverse index; each room's transition
 * is one single-key atomic script (cluster-safe without hash tags).
 *
 * Each room's script runs independently and a failing one is collected in
 * `failures` rather than aborting the sweep: a room whose eviction ALREADY
 * committed on this call must still report its succession even when a sibling
 * room throws, because the caller signals the whole erasure incomplete and
 * retries, and the retry finds the committed room already handed off (the
 * in-script owner check) and reports nothing for it - so the committed
 * succession would otherwise never reach the wire.
 * @param {any} redis
 * @param {string} keyPrefix
 * @param {string | null} tenantId
 * @param {string} userId
 * @returns {Promise<{ touched: number, topics: Set<string>, successions: Array<{ topic: string, owner: string | null, reason: string }>, failures: any[] }>}
 */
async function evictOwnerUser(redis, keyPrefix, tenantId, userId) {
	let rooms;
	try {
		rooms = await scanTenantTopics(redis, keyPrefix, tenantId, userId);
	} catch (err) {
		// The enumeration itself failed: nothing was committed, the whole leg
		// failed. Report it so the erasure is retried.
		return { touched: 0, topics: new Set(), successions: [], failures: [err], scanFailed: true };
	}
	const successions = [];
	const failures = [];
	const touchedTopics = new Set();
	let touched = 0;
	const settled = await mapBounded(rooms, PURGE_CONCURRENCY, async ({ key, topic, member }) => {
		const res = await evalCached(redis, OWNER_FORGET_EVICT_SCRIPT, 1, key, member, String(OWNER_TTL_SEC));
		return { res, topic };
	});
	for (const s of settled) {
		if (s.status === 'rejected') { failures.push(s.reason); continue; }
		const { res, topic } = s.value;
		if (!res || !Array.isArray(res)) continue;
		const reason = res[1] == null ? '' : String(res[1]);
		const removed = Number(res[2]) || 0;
		if (removed > 0) touched++;
		if (removed > 0 || reason !== '') touchedTopics.add(topic);
		if (reason !== '') {
			successions.push({
				topic,
				owner: res[0] === '' || res[0] == null ? null : String(res[0]),
				reason
			});
		}
	}
	return { touched, topics: new Set(rooms.map(({ topic }) => topic)), touchedTopics, successions, failures, scanFailed: false };
}

/**
 * Remove the user's count/data fields from every presence roster in the
 * tenant scope. A roster whose fields a still-connected remote instance
 * later decrements self-heals: the release's HINCRBY drives the recreated
 * count to zero-or-below and deletes both fields again. Like the owner
 * eviction, a single roster's failure is collected rather than aborting the
 * sweep, so the erasure of the other rosters is not lost.
 *
 * A wire topic is reported only when its HDEL succeeded and removed at least
 * one field: data rosters land in `presenceTopics`, cursor-publisher rosters
 * (control prefix stripped) in `cursorTopics`.
 * @param {any} redis
 * @param {string} keyPrefix
 * @param {string | null} tenantId
 * @param {string} userId
 * @returns {Promise<{ removed: number, presenceTopics: string[], cursorTopics: string[], failures: any[] }>} roster fields and wire topics erased + per-roster failures
 */
async function purgePresenceRoster(redis, keyPrefix, tenantId, userId) {
	let rosters;
	try {
		rosters = await scanTenantTopics(redis, keyPrefix, tenantId, userId, CURSOR_CONTROL_PREFIX);
	} catch (err) {
		return { removed: 0, presenceTopics: [], cursorTopics: [], failures: [err] };
	}
	const failures = [];
	const presenceTopics = [];
	const cursorTopics = [];
	let removed = 0;
	const settled = await mapBounded(rosters, PURGE_CONCURRENCY, ({ key, member }) =>
		redis.hdel(key, 'c:' + member, 'd:' + member)
	);
	for (let i = 0; i < settled.length; i++) {
		const s = settled[i];
		if (s.status === 'rejected') { failures.push(s.reason); continue; }
		const count = Number(s.value) || 0;
		removed += count;
		if (count > 0) (rosters[i].cursor ? cursorTopics : presenceTopics).push(rosters[i].topic);
	}
	return { removed, presenceTopics, cursorTopics, failures };
}

/**
 * @typedef {Object} ForgetableStore
 * @property {(tenantId: string | null, userId: string, cascade?: any, context?: any) => Promise<number | Record<string, number>> | number | Record<string, number>} purgeUser
 */

/**
 * @typedef {Object} ForgetOwnerSuccession
 * @property {string} topic the WIRE data topic (tenant or shared prefix included)
 * @property {string | null} owner the successor as the room stores it, or null when the room emptied
 * @property {string} reason 'succeeded' | 'vacated'
 */

/**
 * The client and key prefixes the room sweep covers.
 *
 * @typedef {Object} RoomNamespaces
 * @property {any} redis
 * @property {string[]} owners
 * @property {string[]} rosters
 */

/**
 * The room namespace the realtime layer writes, when it hands its writer over.
 * A writer this store cannot enumerate returns null, leaving the configured
 * client in charge.
 *
 * @param {any} roomStore
 * @returns {RoomNamespaces | null}
 */
function writerNamespaces(roomStore) {
	if (!roomStore || typeof roomStore.key !== 'function') return null;
	const writerRedis = roomStore.redis;
	if (typeof writerRedis?.scan !== 'function') return null;
	const namespace = (/** @type {string} */ family) => {
		const prefix = roomStore.key(family);
		// The sweep enumerates by prefix. A builder that does not prepend
		// would find nothing and report a complete erasure.
		if (typeof prefix !== 'string' || roomStore.key(family + 'x') !== prefix + 'x') {
			throw new TypeError('forget-store: roomStore.key must prepend a prefix to the key name');
		}
		return [prefix];
	};
	return { redis: writerRedis, owners: namespace(OWNER_KEY_PREFIX), rosters: namespace(PRESENCE_KEY_PREFIX) };
}

/**
 * Run one room leg over every namespace and merge the results. When Realtime
 * names no writer, the unprefixed namespace runs first so a failed primary scan
 * never lets a secondary leftover namespace announce a ghost owner, and topics
 * seen in the primary namespace stay suppressed across retries for that user
 * even if the primary room was vacated and removed by Redis before a retry.
 *
 * @param {string[]} prefixes
 * @param {(prefix: string) => Promise<any>} sweep
 * @param {{ seen?: (topic: string) => boolean, remember?: (topic: string) => void, clear?: () => void }} [tracker]
 */
async function sweepNamespaces(prefixes, sweep, tracker) {
	if (prefixes.length === 1) return sweep(prefixes[0]);
	const merged = await sweep(prefixes[0]);
	if (merged.scanFailed) return merged;
	const rest = await Promise.all(prefixes.slice(1).map(sweep));
	let secondaryFailed = false;
	for (const result of rest) {
		merged.n += result.n;
		merged.legFailures.push(...result.legFailures);
		if (result.legFailures.length > 0) secondaryFailed = true;
		if (result.successions) {
			merged.successions.push(...result.successions.filter(
				(/** @type {any} */ s) => !merged.topics.has(s.topic) && !tracker?.seen?.(s.topic)
			));
		}
		if (result.presenceTopics) merged.presenceTopics.push(...result.presenceTopics);
		if (result.cursorTopics) merged.cursorTopics.push(...result.cursorTopics);
	}
	if (tracker) {
		if (secondaryFailed && merged.touchedTopics) {
			for (const topic of merged.touchedTopics) tracker.remember?.(topic);
		} else if (!secondaryFailed && merged.legFailures.length === 0) {
			tracker.clear?.();
		}
	}
	return merged;
}

const validateOptions = defineOptions({
	factory: 'createForgetStore',
	label: 'createForgetStore',
	types: 'ForgetStoreOptions in shared/forget-store.d.ts'
}, {
	redis: option.known
});

/**
 * Compose wired stores into one `{ purgeUser }`. Accepts a named map
 * (`{ registry, idempotency }`) for a labelled breakdown, or an array (labelled
 * `store0`, `store1`, ...). Entries without a `purgeUser` are skipped, so it is
 * safe to pass a store mix that predates forget support.
 *
 * `options.redis` opts the purge into the cluster-wide room-owner eviction and
 * presence-roster erasure (see the module doc) and switches the resolved shape
 * to the envelope `{ rowsAffected, ownerSuccessions, presenceTopics,
 * cursorTopics }`. The eviction counts land in `rowsAffected` under `roomOwners`
 * and `presenceRoster` (summed into a composed store's count if one shares the
 * name). Accepts the raw ioredis instance or a client wrapper exposing one on
 * `.redis`.
 *
 * @param {Record<string, ForgetableStore | null | undefined> | Array<ForgetableStore | null | undefined>} stores
 * @param {{ redis?: any }} [options]
 * @returns {{ purgeUser: (tenantId: string | null, userId: string, cascade?: any, context?: { signal?: AbortSignal, roomStore?: { redis: unknown, key(name: string): string } }) => Promise<Record<string, number> | { rowsAffected: Record<string, number>, ownerSuccessions: ForgetOwnerSuccession[], presenceTopics: string[], cursorTopics: string[] }> }}
 */
export function createForgetStore(stores, options) {
	options = validateOptions(options);
	if (!stores || typeof stores !== 'object') {
		throw new Error('createForgetStore: pass a map or array of stores');
	}
	const raw = Array.isArray(stores)
		? stores.map((s, i) => [`store${i}`, s])
		: Object.entries(stores);
	const entries = raw.filter(([, s]) => s && typeof (/** @type {any} */ (s).purgeUser) === 'function');
	const client = options?.redis;
	const wrapped = typeof client?.redis?.scan === 'function' &&
		(typeof client.key === 'function' || typeof client.scan !== 'function');
	const redis = wrapped ? client.redis : client;
	if (redis && typeof redis.scan !== 'function') {
		throw new Error('createForgetStore: options.redis must be an ioredis instance (or a client wrapping one on .redis)');
	}
	if (redis) keepCommandDataOutOfErrors(redis);
	// A Realtime version that names no writer stores its rooms unprefixed, so
	// that namespace comes first and its owner changes are the ones announced.
	// The wrapper's namespace can hold rooms of a newer version or its leftovers.
	// Only ioredis adds its own prefix, and scanKeys accounts for that one.
	const keyed = wrapped && typeof client.key === 'function';
	const namespaces = (/** @type {string} */ family) => keyed && client.key(family) !== family ? [family, client.key(family)] : [family];
	/** @type {RoomNamespaces} */
	const configured = { redis, owners: namespaces(OWNER_KEY_PREFIX), rosters: namespaces(PRESENCE_KEY_PREFIX) };
	// Topics seen in the primary (unprefixed) namespace for a given (scope, userId)
	// while a secondary sweep failed, kept bounded so retries never announce a
	// ghost owner after Redis removes a vacated primary hash, without interfering
	// with unrelated users or leaking stale suppressions after a clean retry.
	/** @type {Map<string, Set<string>>} */
	const primaryByUser = new Map();
	/** @type {Map<string, [string, string]>} */
	const primaryOrder = new Map();
	const primaryUserKey = (/** @type {string | null} */ scope, /** @type {string} */ id) => (scope ?? '') + '\0' + id;
	const primaryEntryKey = (/** @type {string} */ userKey, /** @type {string} */ topic) => `${userKey.length}:${userKey}${topic}`;
	const MAX_PRIMARY_TRACKED = 4096;

	return {
		async purgeUser(tenantId, userId, cascade, context) {
			if (typeof userId !== 'string' || userId.length === 0) {
				return redis
					? { rowsAffected: {}, ownerSuccessions: [], presenceTopics: [], cursorTopics: [] }
					: {};
			}
			tenantId = validateTenantId(tenantId);
			const jobNames = entries.map(([name]) => name);
			const jobs = entries.map(([name, s]) => {
				try {
					const purge = context === undefined
						? /** @type {any} */ (s).purgeUser(tenantId, userId, cascade)
						: /** @type {any} */ (s).purgeUser(tenantId, userId, cascade, context);
					return Promise.resolve(purge).then((n) => ({ name, n }));
				} catch (error) {
					return Promise.reject(error);
				}
			});
			if (redis) {
				const scope = tenantId == null ? null : tenantId;
				// The two cluster legs never reject the whole job: each surfaces
				// its per-room/-roster failures in `legFailures` so a room that
				// already committed still contributes its succession.
				jobNames.push('roomOwners', 'presenceRoster');
				// A writer that cannot be read fails these legs, not the purge.
				const writer = Promise.resolve().then(() => {
					const rooms = writerNamespaces(context?.roomStore) ?? configured;
					keepCommandDataOutOfErrors(rooms.redis);
					return rooms;
				});
				const uKey = primaryUserKey(scope, userId);
				const ownerTracker = {
					seen: (topic) => primaryByUser.get(uKey)?.has(topic) === true,
					remember: (topic) => {
						const entryKey = primaryEntryKey(uKey, topic);
						primaryOrder.delete(entryKey);
						if (primaryOrder.size >= MAX_PRIMARY_TRACKED) {
							const [oldestKey, [oldUser, oldTopic]] = primaryOrder.entries().next().value;
							primaryOrder.delete(oldestKey);
							const set = primaryByUser.get(oldUser);
							if (set) {
								set.delete(oldTopic);
								if (set.size === 0) primaryByUser.delete(oldUser);
							}
						}
						let topics = primaryByUser.get(uKey);
						if (!topics) {
							topics = new Set();
							primaryByUser.set(uKey, topics);
						}
						topics.add(topic);
						primaryOrder.set(entryKey, [uKey, topic]);
					},
					clear: () => {
						const topics = primaryByUser.get(uKey);
						if (!topics) return;
						for (const topic of topics) primaryOrder.delete(primaryEntryKey(uKey, topic));
						primaryByUser.delete(uKey);
					}
				};
				jobs.push(writer.then((rooms) => sweepNamespaces(rooms.owners, (prefix) => evictOwnerUser(rooms.redis, prefix, scope, userId)
					.then((r) => ({ name: 'roomOwners', n: r.touched, topics: r.topics, touchedTopics: r.touchedTopics, successions: r.successions, legFailures: r.failures, scanFailed: r.scanFailed })), ownerTracker)));
				jobs.push(writer.then((rooms) => sweepNamespaces(rooms.rosters, (prefix) => purgePresenceRoster(rooms.redis, prefix, scope, userId)
					.then((r) => ({ name: 'presenceRoster', n: r.removed, presenceTopics: r.presenceTopics, cursorTopics: r.cursorTopics, legFailures: r.failures })))));
			}
			const settled = await Promise.allSettled(jobs);
			/** @type {Record<string, number>} */
			const totals = Object.create(null);
			/** @type {ForgetOwnerSuccession[]} */
			const ownerSuccessions = [];
			const presenceTopics = new Set();
			const cursorTopics = new Set();
			const failures = [];
			/** @type {string[]} */
			const failedStores = [];
			const unreadableCounts = new Set();
			// Failed PURGE UNITS (a store, or one cluster leg with any per-room
			// failure), for the "N of M" message; distinct from `failures`, which
			// lists every underlying reason (a leg can carry several).
			let failedUnits = 0;
			for (let i = 0; i < settled.length; i++) {
				const r = settled[i];
				const name = jobNames[i];
				if (r.status === 'fulfilled') {
					const erased = /** @type {any} */ (r.value);
					let total = 0;
					let countFailed = false;
					let countError;
					try {
						const { n } = erased;
						// A store may report a number or a nested breakdown; flatten to
						// a total so the realtime layer can sum the whole result. Sum
						// into an existing label so a composed store sharing a built-in
						// leg's name still contributes rather than being overwritten.
						total = typeof n === 'number' && n > 0 ? n
							: (n && typeof n === 'object' ? Object.values(n).reduce((a, v) => a + (typeof v === 'number' && v > 0 ? v : 0), 0) : 0);
					} catch (error) {
						countFailed = true;
						countError = error;
					}
					if (countFailed) {
						failures.push(countError);
						failedUnits++;
						failedStores.push(name);
					} else {
						totals[name] = (totals[name] || 0) + total;
					}
					if (erased.successions) {
						ownerSuccessions.push(...erased.successions);
					}
					if (erased.presenceTopics) for (const topic of erased.presenceTopics) presenceTopics.add(topic);
					if (erased.cursorTopics) for (const topic of erased.cursorTopics) cursorTopics.add(topic);
					const legFailures = erased.legFailures;
					if (legFailures && legFailures.length) {
						failures.push(...legFailures);
						if (!countFailed) {
							failedUnits++;
							failedStores.push(name);
						}
					}
				} else {
					failures.push(r.reason);
					failedUnits++;
					failedStores.push(name);
				}
			}
			const erasedPresenceTopics = [...presenceTopics].sort();
			const erasedCursorTopics = [...cursorTopics].sort();
			// A store that rejected after committing part of its erasure reports
			// that count on the error as `removed`; keep it in the breakdown.
			for (let i = 0; i < entries.length; i++) {
				const r = settled[i];
				let removed;
				if (r.status === 'rejected') {
					try { removed = /** @type {any} */ (r.reason)?.removed; }
					catch { unreadableCounts.add(r.reason); }
				}
				if (Number.isSafeInteger(removed) && removed > 0) {
					const name = entries[i][0];
					totals[name] = (totals[name] || 0) + removed;
				}
			}
			// Spread defines own data properties for every store name, including __proto__.
			const counts = { ...totals };
			if (failures.length) {
				const err = operationError('ERASURE_INCOMPLETE',
					'createForgetStore: ' + failedUnits + ' of ' + jobNames.length +
					' store(s) failed to purge (' + failedStores.join(', ') + '); the erasure is incomplete and must be retried'
				);
				// A store's own rejection may still name the command it answers.
				/** @type {any} */ (err).failures = failures.map(failure => withoutCommandData(failure, unreadableCounts.has(failure) ? 'removed' : undefined));
				/** @type {any} */ (err).failedStores = failedStores;
				/** @type {any} */ (err).partialCounts = counts;
				// Successions the eviction ALREADY committed before a sibling room
				// failed: the durable state is authoritative for them, so the
				// realtime layer announces them on the `:owner` stream even though
				// the overall erasure is incomplete and will be retried. The retry
				// re-drives only the failed rooms, so each commits its wire
				// announcement exactly once. Erased topics ride along for the same
				// reason: their leave frames still need to reach remote replicas.
				/** @type {any} */ (err).ownerSuccessions = ownerSuccessions;
				/** @type {any} */ (err).presenceTopics = erasedPresenceTopics;
				/** @type {any} */ (err).cursorTopics = erasedCursorTopics;
				throw err;
			}
			return redis
				? { rowsAffected: counts, ownerSuccessions, presenceTopics: erasedPresenceTopics, cursorTopics: erasedCursorTopics }
				: counts;
		}
	};
}
