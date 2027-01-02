/**
 * Redis-backed presence tracker for svelte-adapter-uws.
 *
 * Same API as the core createPresence plugin, but stores presence state
 * in Redis hashes so it is shared across instances. Uses Redis pub/sub
 * for cross-instance join/leave notifications.
 *
 * Wire shape clients see on `__presence:{topic}`:
 *   - `state` (sent once on subscribe to a single connection)
 *       payload: `{[userKey]: data}` flat snapshot of current presence
 *   - `diff` (broadcast to topic subscribers, tick-batched)
 *       payload: `{joins: {[key]: data}, leaves: {[key]: data}}`
 *       Joins+leaves on the same key in one event-loop iteration
 *       collapse: latest op wins.
 *   - `heartbeat` (broadcast to topic subscribers, per heartbeat interval)
 *       payload: array of currently-known user keys
 *
 * The adapter's bundled `createPresence` plugin emits the same wire
 * shape, so a single client decoder works for both single-instance and
 * cluster deployments.
 *
 * Storage layout (Redis 7.4+ HEXPIRE for per-field TTL):
 *   - `{prefix}presence:topic:{topic}` - hash, field=userKey, value=JSON{data,ts,fields?}
 *       One entry per unique user on the topic. Backs `list()` / `count()`.
 *   - `{prefix}presence:pending:{topic}` - hash, field=userKey, private identity generations
 *       and committed-identity fence. Reserved fields hold expiring erasure receipts and the membership/departure watermark.
 *       Neither is included in public roster reads.
 *   - `{prefix}presence:user:{topic}:{userKey}` - hash, field=instanceId (or `instanceId:seq` / `grace:<owner>` when `grace > 0`), value=membership token
 *       One entry per instance presenting, reserving or holding this user. Its live
 *       fields determine final-membership removal; first public identity commit determines JOIN.
 *   - `{prefix}presence:grace:{topic}:{userKey}` - hash, field=owner, value='1' (only when `grace > 0`)
 *       Lease witness outliving `grace:<owner>` so a late expiry timer can still announce
 *       the final departure once even after Redis auto-expires the public roster row.
 *
 * Per-field TTLs via HPEXPIRE replace the previous timestamp-filter scan in
 * the Lua leave script: stale entries from a crashed instance auto-expire
 * field-by-field via Redis itself rather than via application-side filters.
 * Mass-disconnect is now O(N) Redis-blocked work (one HDEL+HKEYS of the user's own hash per leave)
 * rather than O(N x M_topic) (one HGETALL+linear-suffix-scan per leave).
 *
 *   - Channel `{prefix}presence:events:{topic}` - cross-instance pub/sub.
 *       Internal envelope `{instanceId, topic, event, payload}` with
 *       event in {'join', 'leave', 'updated'}; receiving instances
 *       route those into their local diff buffer for client fan-out.
 *
 * Each instance also maintains a local connection map so it knows when to
 * publish leave events (last connection for a user on this instance).
 *
 * @module svelte-adapter-uws-extensions/redis/presence
 */

import { hash } from 'node:crypto';
import { keepClientCommandDataOutOfErrors, withoutCommandData } from '../shared/command-errors.js';
import { registerClusterHealth } from '../shared/cluster-dashboard.js';
import {
	randomBytes,
	monotonicNow,
	wallEpoch,
	setTimer,
	clearTimer,
	setIntervalTimer,
	clearIntervalTimer
} from '../shared/runtime.js';
import { evalCached, evalCachedName } from '../shared/eval-cached.js';
import { inOneWrite } from '../shared/redis-writes.js';
import { escapeScanLiteral, scanAndUnlink, scanKeys } from '../shared/redis-scan.js';
import { topicInTenant } from '../shared/tenant-topic.js';
import { isTenantId } from '../shared/forget-identity.js';
import { execMultiSlot, execMultiSlotNow, firstCommandError, coalescedByOwner, isCluster, usesReplicaReads } from '../shared/cluster.js';
import { coalescedWork } from '../shared/coalesced-work.js';
import { MAX_PROJECTION_DEPTH, exceedsDepth } from '../shared/sensitive-names.js';
import { withBreaker } from '../shared/breaker.js';
import { admittedBreaker, guardBreaker } from '../shared/breaker-admission.js';
import { MAX_PRESENCE_WS, MAX_PRESENCE_TOPICS, MAX_PRESENCE_SYNC_OBSERVERS, MAX_PRESENCE_RECENT_ERASURES, MAX_PRESENCE_UNANSWERED_LEAVES, MAX_PRESENCE_MEMBER_CHECKS } from '../shared/caps.js';
import { WsClosedError, operationError } from '../shared/errors.js';
import { isFramableTopic, MAX_WIRE_TOPIC_UNITS } from '../shared/frame-topic.js';
import { holdsOnClose } from '../shared/close-codes.js';
import { addWsSubscription, hasWsSubscription, removeWsSubscription, takeTurn, WS_SUBSCRIPTIONS, observerLane, markSideEffectHooks } from '../shared/ws-subscriptions.js';
import presencePlugin from '#adapter-module/plugins/presence';
import subscriptions from '#adapter-module/subscriptions';
const { createPresenceWireCodec } = presencePlugin;
const {
	observeSubscriptionRemovals, pendingSubscribe, releaseSubscription,
	// An adapter without this export cannot say that a grant is running.
	afterServerGrant = (_ws, _topic, serve) => serve()
} = subscriptions;
import { JOIN_SCRIPT, FINALIZE_JOIN_SCRIPT, ROLLBACK_JOIN_SCRIPT, RESTORE_IDENTITY_SCRIPT, LEAVE_SCRIPT, UPDATE_SCRIPT, COUNT_SCRIPT, ERASE_MEMBER_SCRIPT, CONFIRM_MEMBER_SCRIPT, CHECK_ERASED_HOLD_SCRIPT, PUBLISH_MEMBER_SCRIPT, INTERNAL_EVENTS } from './presence/lua.js';
import { HOLD_MEMBERSHIP_SCRIPT, RESUME_MEMBERSHIP_SCRIPT, EXPIRE_MEMBERSHIP_SCRIPT } from './presence/lease.js';
import { makeKeys } from './presence/keys.js';
import { deepEqual, parseEntries, parseEntry, setLocalData, makePublicData, snapshotClock, settleDurable, knownRevision } from './presence/data.js';
import { createLocalIndex } from './presence/local-index.js';
import { mergeFields, newFieldMap, withoutReservedNames } from './presence/field-policy.js';
import { createDiffBuffer } from './presence/diff-buffer.js';
import { createSubscriber } from './presence/subscriber.js';
import { createPresenceState } from './presence/state.js';
import { buildPresenceAuditSnapshot } from './presence/audit-snapshot.js';
import { assert, fatal } from '../shared/assert.js';
import { createConsistencyAuditor } from '../shared/auditor.js';
import { checkRedisPresenceLocalIndex } from '../shared/invariants.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { emitRegisteredFailure } from '../shared/diagnostic.js';
import { assertPositiveInteger, defineOptions, inMemoryOnlyOption, interval, option, timerCeiling, wholeExpiry } from '../shared/options.js';
import { isRefusal } from '../shared/redis-subscriber.js';
import { SNAPSHOT_RATE_LIMIT_KEYS } from '../shared/snapshot-rate-limit.js';
import { notify } from '../shared/callbacks.js';

// trackedSubscribe returns one boolean for every refusal. Mirror the adapter's
// cap to preserve the rate_limited reason and refuse a full socket before I/O.
const MAX_SUBSCRIPTIONS_PER_CONNECTION = 65_536;
// Memberships before the present one that a late frame of 0.6.0-next.66 can name.
const MAX_FORMER_MEMBERSHIPS = 8;
const MAX_RESTORE_CHANGES = 4096;
const MAX_RESTORE_RECHECKS = 3;
const MAX_LEAVES_PER_PIPELINE = 1000;

function atSubscriptionCap(ws, presenceTopic) {
	try {
		const subs = ws.getUserData()[WS_SUBSCRIPTIONS];
		if (!(subs instanceof Set) || subs.has(presenceTopic)) return false;
		ws.getBufferedAmount?.();
		return subs.size >= MAX_SUBSCRIPTIONS_PER_CONNECTION;
	} catch {
		return false;
	}
}

const onlineMetricCollectors = new WeakMap();
function collectOnlineMetric(gauge, mapTopic, counts) {
	let collectors = onlineMetricCollectors.get(gauge);
	if (!collectors) {
		collectors = new Set();
		onlineMetricCollectors.set(gauge, collectors);
		gauge.collect(() => {
			for (const entry of collectors) {
				for (const [topic, users] of entry.counts) gauge.inc({ topic: entry.mapTopic(topic) }, users.size);
			}
		});
	}
	const entry = { mapTopic, counts };
	collectors.add(entry);
	return () => collectors.delete(entry);
}


const EMPTY_FIELDS = Object.freeze(Object.create(null));

function fieldValueBytes(value) {
	if (value === null) return 4;
	if (typeof value === 'boolean') return value ? 4 : 5;
	if (typeof value === 'number') return Number.isFinite(value) ? String(value).length : 4;
	return Buffer.byteLength(JSON.stringify(value) ?? '');
}

export { WsClosedError };

/**
 * @typedef {Object} RedisPresenceOptions
 * @property {string} [key='id'] - Field in the selected data for user dedup. A credential-shaped or transport field name is not copied by the default select, so each connection then gets its own entry and the value never becomes a roster property name.
 * @property {(userData: any) => Record<string, any>} [select] - Extract the public roster data from userData. By default only the `key` field is copied, and only when its value is a string or finite number. An explicit select is the application's own policy and its result is used as-is, apart from top-level `__`-prefixed, `constructor` and `prototype` names, which every instance drops.
 * @property {number} [maxFieldsBytes=8192] - Maximum serialized bytes in one update; oversized updates are dropped.
 * @property {number} [maxTotalFieldsBytes=65536] - Maximum cumulative field bytes per user, including serialized names and framing.
 * @property {number} [maxTopicsPerConnection=100] - Maximum presence topics per connection; excess joins are ignored.
 * @property {number} [topicThrottle=16] - Minimum diff batching interval in milliseconds; zero flushes on the next timer turn.
 * @property {number} [grace=0] - Milliseconds a member whose last local connection dropped stays in the roster before its leave goes out; only through `hooks.close` with a drop, navigation or restart close code (see the declaration).
 * @property {number} [heartbeat=30000] - Heartbeat interval in ms (how often to refresh per-field TTLs). Shorter than `ttlSeconds`; a third of it when only `ttlSeconds` is set and the default does not fit.
 * @property {number} [ttlSeconds=90] - TTL in seconds for presence entries (three heartbeats when only `heartbeat` is set and the default does not fit). Applied per-field via HPEXPIRE; fields auto-expire field-by-field rather than at whole-key granularity.
 * @property {boolean} [keyspaceNotifications=false] - Subscribe to `__keyevent@*__:del` so a topic's local subscribers receive an empty `state` event the moment its per-topic presence hash is removed (instance-died scenario: the server deletes the hash when its last field's TTL lapses). Requires `CONFIG SET notify-keyspace-events Eg` (or any flagset including `E` and `g`) on every master; Redis accepts the subscription without it, so the tracker reads the setting when it subscribes and reports flags that cannot deliver the deletion (a server that refuses CONFIG is not checked). Per-field expiry that leaves other users on the topic does not fire it.
 * @property {number} [maxEnvelopeBytes=1048576] - Byte ceiling for one cross-instance presence envelope, enforced before inbound JSON.parse and before outbound publish. Oversized outbound lifecycle events warn and drop rather than failing the connection operation.
 * @property {string[]} [clientUpdateFields] - Field names a client's wire `presence-update` frame may write. Unset (the default), a client frame writes nothing. Set, it is also the whole rule for direct `update()` calls, replacing the reserved-name guard; prototype and `__`-prefixed names are always left out.
 * @property {string[]} [transient] - Dynamic field names (set via `update()`) that are broadcast live but NEVER persisted to Redis and NEVER included in the `state` snapshot or the heartbeat roster. A (re)joining or swept-then-readded client therefore never inherits a possibly-stale transient value - a disconnected typer leaves no stuck indicator across the cluster. Identity fields (from `select`) and durable `update()` fields not listed here persist and ride the snapshot normally. Default: none (every `update()` field is durable). Matches the bundled in-memory presence plugin.
 */

/**
 * @typedef {Object} PresenceMetricsSnapshot
 * @property {number} totalOnline - Sum of unique-users-per-topic across all topics this instance is locally tracking. Same user in two topics counts as two; per-topic counts sum cleanly.
 * @property {number} heartbeatLatencyMs - Duration of the most recent heartbeat tick in milliseconds, including Redis completion; while a refresh from an earlier tick is still outstanding, the age of the oldest such refresh.
 * @property {number} staleCleanedTotal - Reserved for backward compatibility. Always 0 in this build: staleness is enforced by Redis per-field HPEXPIRE rather than an application-side cleanup script, so there is nothing to count.
 */

/**
 * @typedef {Object} RedisPresenceTracker
 * @property {(ws: any, topic: string, platform: import('#adapter').Platform) => Promise<void>} join
 * @property {(ws: any, platform: import('#adapter').Platform, topic?: string) => Promise<void>} leave
 * @property {(ws: any, topic: string, platform: import('#adapter').Platform) => Promise<void>} sync
 * @property {(ws: any, topic: string, fields: Record<string, any>, platform: import('#adapter').Platform) => Promise<void>} update
 * @property {(topic: string) => Promise<Array<Record<string, any>>>} list
 * @property {(topic: string) => Promise<number>} count
 * @property {() => PresenceMetricsSnapshot} metrics
 * @property {() => Promise<void>} clear
 * @property {() => void} destroy - Stop heartbeat and subscriber
 * @property {{ subscribe: (ws: any, topic: string, ctx: { platform: import('#adapter').Platform }) => Promise<void>, unsubscribe: (ws: any, topic: string, ctx: { platform: import('#adapter').Platform }) => Promise<void>, close: (ws: any, ctx: { platform: import('#adapter').Platform, code?: number, leave?: boolean, recovery?: boolean }) => Promise<void> }} hooks
 */

const validateOptions = defineOptions({
	renamedTtl: true,
	factory: 'createPresence',
	label: 'redis presence',
	types: 'RedisPresenceOptions in redis/presence.d.ts'
}, {
	// The keys the adapter's in-memory presence plugin also reads are read
	// exactly as it reads them, so an app moving between the two never meets
	// a refusal only one of them makes.
	key: option.known,
	// Refused here rather than at the first join, where a non-function
	// select would only fail once a user is already connecting.
	select: option.function,
	maxFieldsBytes: option.known,
	maxTotalFieldsBytes: option.known,
	// These feed a Node timer; the factory's own checks judge the rest.
	topicThrottle: timerCeiling(),
	heartbeat: timerCeiling(),
	grace: timerCeiling(),
	transient: option.fieldNames,
	binary: option.known,
	clientUpdateFields: option.fieldNames,
	maxTopicsPerConnection: option.known,
	maxConnections: option.known,
	maxTopics: inMemoryOnlyOption('Redis presence retains a shared roster for each active room across instances.', assertPositiveInteger),
	// Sent to Redis in milliseconds (HPEXPIRE / PX).
	ttlSeconds: wholeExpiry({ scale: 1000, unit: 'seconds' }),
	selfPreservation: option.known,
	snapshotRateLimit: option.known,
	keyspaceNotifications: option.boolean,
	maxEnvelopeBytes: option.known,
	// 0 disables the auditor, as the adapter's own auditor interval does.
	consistencyAuditIntervalMs: interval(),
	breaker: option.collaborator,
	metrics: option.collaborator
}, {
	nested: {
		snapshotRateLimit: SNAPSHOT_RATE_LIMIT_KEYS
	}
});

/**
 * Create a Redis-backed presence tracker.
 *
 * @param {import('./index.js').RedisClient} client
 * @param {RedisPresenceOptions} [options]
 * @returns {RedisPresenceTracker}
 */
export function createPresence(client, options = {}) {
	keepClientCommandDataOutOfErrors(client);
	options = validateOptions(options);
	const ctx = createPresenceState(client, options);
	const {
		maxFieldsBytes, maxTotalFieldsBytes, maxTopicsPerConnection, maxConnections, topicThrottle, graceMs,
		keyField, select, fieldNames, warnReservedField, warnMissingKey, heartbeatInterval, presenceTtlMs, transientFields, publicData,
		emit, emitTo, instanceId, redis, keyspaceNotifications, maxEnvelopeBytes, ensureRedis74, b, mt,
		mJoins, mJoinsAborted, mLeaves, mHeartbeats, mTotalOnline, mHeartbeatLatency,
		mKeyspaceCleanups, mDiffFrames, mDiffCoalesced, mSelfPreserveActive, mSelfPreserveHeld,
		mSelfPreserveActivations, selfPreservation, snapshots, joins, wsTopics, localCounts,
		localData, syncObservers, syncCounts, topicHashKey, userHashKey, pendingHashKey, leaseHashKey, eventChannel,
		readRoster, hgetallInflight
	} = ctx;

	let lastHeartbeatLatency = 0;
	// Set while heartbeat publishes keep failing, so a failure streak is
	// reported once; a heartbeat with no failure clears it.
	let heartbeatPublishReported = false;
	let staleCleanedTotal = 0;
	// Public anonymous keys get their own 8-byte factory scope, independent of the relay identity.
	const connectionKeyPrefix = '__conn:' + Buffer.from(randomBytes(8)).toString('hex') + ':';
	let connCounter = 0;
	const leaseEnabled = graceMs > 0;
	const preserveLease = leaseEnabled ? '1' : '0';
	const localOwners = new WeakMap();
	let ownerSequence = 0;

	function ownerFor(counts, key) {
		return leaseEnabled ? localOwners.get(counts)?.get(key) : instanceId;
	}

	function reserveOwner(counts, key) {
		const existing = ownerFor(counts, key);
		if (existing) return existing;
		let owners = localOwners.get(counts);
		if (!owners) localOwners.set(counts, owners = new Map());
		const owner = instanceId + ':' + (++ownerSequence);
		owners.set(key, owner);
		return owner;
	}

	function leaseKeys(topic, key) {
		return [userHashKey(topic, key), topicHashKey(topic), pendingHashKey(topic), leaseHashKey(topic, key)];
	}

	function escapeSelectedKey(key) {
		// Redis keys must survive UTF-8 encoding. Quoting before encoding
		// preserves each unpaired surrogate, including in an erasure lookup.
		if (!key.isWellFormed()) return '__conn:json:' + Buffer.from(JSON.stringify(key)).toString('base64url');
		// Generated keys use __conn:<scope>:<counter>. Escape the __conn:
		// prefix on all selected keys, including ones already starting with
		// __conn:user:, so a selected key can never equal a generated one.
		// A roster key is also a property name of a plain object in every
		// snapshot and diff, where __proto__ would name the prototype and the
		// entry vanish. Such a person gets the same escape, not a key of the
		// connection, or purgeUser() could not find them.
		return key.startsWith('__conn:') || key === '__proto__' || key === 'constructor' || key === 'prototype' ? '__conn:user:' + key : key;
	}

	function resolveSelectedKey(data) {
		if (data && (typeof data === 'object' || typeof data === 'function') && Object.prototype.hasOwnProperty.call(data, keyField) && data[keyField] != null) {
			return escapeSelectedKey(String(data[keyField]));
		}
		return null;
	}

	// Local reverse index (topic, key) -> ws connections; reads the shared wsTopics map.
	const { indexAdd, indexRemove, socketsFor, findOtherWsData, topicKeyCount, clear: clearIndex } = createLocalIndex(wsTopics);

	// Per-topic diff coalescer; disposeDiffBuffer() is the clear()/destroy() teardown.
	const {
		bufferDiff: queueDiff, bufferUpdate: queueUpdate, rememberTransient, rememberUnconfirmed,
		replaceWithState, flushPendingDiffs, discardDiff, dispose: disposeDiffBuffer
	} = createDiffBuffer({
		emit,
		localData,
		publicData,
		transientFields,
		topicThrottle,
		mt,
		mDiffCoalesced,
		mDiffFrames
	});

	// A viewer hears live changes only once its roster is on the way, and a
	// joining member's roster replaces what it heard before. Keep the last
	// change per member from the start of each roster read until every reader
	// of it has its state.
	/** @typedef {{ op: 'join' | 'leave' | 'update', data: any, fields: Record<string, any> | null }} RosterChange */
	/** @typedef {{ topic: string, read: Promise<any>, readers: number, gaps: number, rows: Map<string, any> | null, changes: Map<string, RosterChange> }} OpenRoster */
	/** @type {Map<string, Map<Promise<any>, OpenRoster>>} */
	const openRosters = new Map();
	// Times the subscription dropped. What was seen under an older count can
	// have been erased since without this worker hearing of it.
	let gaps = 0;
	function releaseRoster(roster) {
		if (--roster.readers) return;
		const rosters = openRosters.get(roster.topic);
		rosters.delete(roster.read);
		if (rosters.size === 0) openRosters.delete(roster.topic);
	}
	function beginRoster(topic, reader) {
		const read = readRoster(topic);
		let rosters = openRosters.get(topic);
		if (!rosters) openRosters.set(topic, rosters = new Map());
		let roster = rosters.get(read);
		if (!roster) {
			// Others can still share the read when its first reader has gone, so
			// it counts as a reader itself until Redis answers.
			rosters.set(read, roster = { topic, read, readers: 1, gaps: subscriberCtx.interrupted ? -1 : gaps, rows: null, changes: new Map() });
			const settle = () => releaseRoster(roster);
			read.then(settle, settle);
		}
		roster.readers++;
		reader.roster = roster;
		return read;
	}
	/** @returns {OpenRoster | undefined} */
	function endRoster(reader) {
		const { roster } = reader;
		if (!roster) return;
		reader.roster = undefined;
		releaseRoster(roster);
		return roster;
	}

	function noteChange(topic, op, key, data) {
		const rosters = openRosters.get(topic);
		if (!rosters) return;
		for (const { changes } of rosters.values()) {
			if (op !== 'update') { changes.set(key, { op, data, fields: null }); continue; }
			let change = changes.get(key);
			if (change?.op === 'leave') continue;
			if (!change) changes.set(key, change = { op, data: null, fields: null });
			// A snapshot never carries a transient field.
			change.fields = mergeFields(change.fields ?? newFieldMap(), data, name => !transientFields.has(name));
		}
	}

	/** Keep an erased member out of rosters being read or restored. */
	function omitErased(topic, key) {
		if (restoring.size) markChanged(topic, key);
		noteChange(topic, 'leave', key, null);
	}

	/** Rows that contain every change heard so far replace the ones being read. */
	function replaceRows(topic, rows) {
		for (const roster of openRosters.get(topic)?.values() ?? []) {
			roster.rows = rows;
			roster.gaps = gaps;
			roster.changes.clear();
		}
	}

	// Field of the private roster hash that records the last erasure of a key.
	// Selected keys starting with __conn: are escaped and a generated one has a
	// hexadecimal scope, so neither can collide with it.
	function receiptField(key) {
		return '__conn:erase:' + hash('sha256', key, 'hex');
	}

	// A frame published before an erasure can still arrive after it. Each join
	// and erasure carries a stamp that Redis orders per member, so a frame is
	// stale exactly when its membership joined before the newest erasure known
	// here. Keep only a digest of the key, on active channels, for one roster
	// TTL.
	const erasures = new Map(), erasureCounts = new Map();
	function fingerprint(topic, key) {
		return hash('sha256', JSON.stringify([topic, key]), 'base64url');
	}
	function dropErasure(id) {
		const erasure = erasures.get(id);
		if (!erasure) return;
		erasures.delete(id);
		const remaining = erasureCounts.get(erasure.topic) - 1;
		if (remaining) erasureCounts.set(erasure.topic, remaining);
		else erasureCounts.delete(erasure.topic);
	}
	/** @returns {boolean} whether `stamp` is newer than every erasure known here */
	function rememberErasure(topic, key, stamp) {
		if (!channelHeld(topic)) return true;
		const id = fingerprint(topic, key);
		if (erasures.get(id)?.stamp >= stamp) return false;
		dropErasure(id);
		if (erasures.size >= MAX_PRESENCE_RECENT_ERASURES) dropErasure(erasures.keys().next().value);
		erasures.set(id, { topic, stamp, until: monotonicNow() + presenceTtlMs });
		erasureCounts.set(topic, (erasureCounts.get(topic) || 0) + 1);
		const member = recentMemberships.get(id);
		if (member && !(member.joined > stamp)) member.ended = member.legacyClosed = true;
		return true;
	}
	// All owners of one Redis membership share a stamp. A departure closes
	// that stamp even when neither the join nor its issuer was seen here.
	// Keep only the newest stamp per member, including for observer-only rooms.
	const recentMemberships = new Map();
	// What was heard of a member counts from the last time this worker started
	// to listen: it can have missed the end of an earlier membership.
	let heard = 0, listeningSince = 0;
	/** @type {Map<string, number>} */
	const channelSince = new Map();
	function storeMembership(id, record) {
		record.heard = heard;
		recentMemberships.delete(id);
		if (recentMemberships.size >= MAX_PRESENCE_RECENT_ERASURES) recentMemberships.delete(recentMemberships.keys().next().value);
		recentMemberships.set(id, record);
	}
	/**
	 * @param {string} [incarnation] - names the membership also without a stamp
	 * @param {boolean} [identity] - a join or update, which can begin a membership
	 * @returns {boolean | 'refresh'} whether to apply an event, or refresh only its existing heartbeat key
	 */
	function acceptMembership(topic, key, joined, leaving = false, heartbeat = false, id, incarnation, identity = false) {
		const stamped = Number.isSafeInteger(joined);
		const named = typeof incarnation === 'string';
		id ??= fingerprint(topic, key);
		const now = monotonicNow();
		const erasure = erasureCounts.has(topic) ? erasures.get(id) : undefined;
		const erased = erasure?.until > now;
		let prior = recentMemberships.get(id);
		if (prior && prior.until <= now) {
			recentMemberships.delete(id);
			prior = undefined;
		}
		if (erased && (!stamped || joined <= erasure.stamp)) {
			// A known active post-erasure generation may still prove liveness
			// without accepting an unstamped data write.
			if (!heartbeat || stamped || !prior || prior.ended || prior.joined === null || prior.joined <= erasure.stamp) return false;
		}
		const until = now + presenceTtlMs;
		if (!prior) {
			storeMembership(id, { joined: stamped ? joined : null, ended: leaving, legacyClosed: leaving || erased, reopens: leaving && !stamped, incarnation: named ? incarnation : undefined, revision: undefined, until });
			return true;
		}
		if (!stamped) {
			if (heartbeat) return !prior.ended && (prior.legacyClosed ? 'refresh' : true);
			if (leaving) {
				// Redis publishes a leave when it removes the last owner, behind
				// everything that membership sent. A later frame with its stamp
				// proves that the leave belonged to an earlier one.
				if (prior.ended) return false;
				storeMembership(id, { ...prior, ended: true, legacyClosed: true, reopens: true, until });
				return true;
			}
			if (named && prior.incarnation === incarnation) return !prior.ended;
			if (named && prior.former?.includes(incarnation)) return false;
			// A 0.6.0-next.66 worker whose own write lost repeats what it read
			// without a name. The winner has announced its write with one.
			if (!prior.ended) return !prior.legacyClosed && !(identity && !named && prior.incarnation !== undefined);
			// A join under another name begins a new membership, between the
			// last stamp of the earlier one and the next that Redis assigns.
			if (!identity || !named || (prior.incarnation === undefined && !prior.reopens)) return false;
			storeMembership(id, { joined: prior.joined === null ? null : Math.floor(prior.joined) + 0.5, ended: false, legacyClosed: false, reopens: false, incarnation,
				former: [prior.incarnation, ...prior.former ?? []].slice(0, MAX_FORMER_MEMBERSHIPS), revision: undefined, until });
			return true;
		}
		// A stamped event after an unknown or older generation is authoritative,
		// but closes full-data writes from the ambiguous legacy generation.
		if (prior.joined === null || joined > prior.joined) {
			const same = named ? incarnation === prior.incarnation : !prior.ended;
			storeMembership(id, { joined, ended: leaving, legacyClosed: true, reopens: false, incarnation: named ? incarnation : same ? prior.incarnation : undefined, revision: same ? prior.revision : undefined, until });
			return true;
		}
		if (joined < prior.joined || (prior.ended && !prior.reopens)) return false;
		if (leaving || prior.ended) storeMembership(id, { ...prior, ended: leaving, legacyClosed: true, reopens: false, incarnation: named ? incarnation : prior.incarnation, until });
		else if (named) prior.incarnation ??= incarnation;
		prior.heard = heard;
		return true;
	}
	/** Whether this worker has heard of the membership and would have heard its end. */
	function knowsMembership(topic, id, joined) {
		const member = recentMemberships.get(id);
		return member !== undefined && !member.ended && member.joined === joined && member.until > monotonicNow() &&
			member.heard >= listeningSince && member.heard >= (channelSince.get(topic) ?? Infinity);
	}

	/**
	 * An event without a revision is not checked where it is sent. One that names
	 * a membership unknown here can be older than an erasure this worker did not
	 * hear of, so ask Redis once. The next event of the member needs no answer.
	 * @type {Map<string, any>}
	 */
	const unknownMembers = new Map();
	async function checkMembership(topic, id, payload) {
		const waiting = unknownMembers.get(id);
		if (waiting?.joined === payload.joined) {
			waiting.transient = { ...waiting.transient, ...payload.transient };
			waiting.durable = { ...waiting.durable, ...payload.durable };
			return;
		}
		if (unknownMembers.size >= MAX_PRESENCE_MEMBER_CHECKS) return;
		unknownMembers.set(id, payload);
		const since = channelSince.get(topic), listening = listeningSince;
		const { key, joined, incarnation } = payload;
		try {
			const pending = pendingHashKey(topic);
			const row = await withBreaker(b, () => usesReplicaReads(redis)
				? evalCached(redis, "return redis.call('HGET', KEYS[1], ARGV[1])", 1, pending, key)
				: redis.hget(pending, key));
			if (destroyed || since === undefined || channelSince.get(topic) !== since || listeningSince !== listening) return;
			if (!row?.includes('"epoch":' + JSON.stringify(incarnation))) return;
			if (acceptMembership(topic, key, joined, false, false, id, incarnation)) subscriberCtx.receive(topic, INTERNAL_EVENTS.FIELDS, payload);
		} catch { /* the member's next event asks again */ }
		finally { if (unknownMembers.get(id) === payload) unknownMembers.delete(id); }
	}

	/**
	 * Redis numbers the identity writes of one incarnation, and two workers can
	 * publish theirs in the opposite order.
	 * @returns {boolean} whether this identity is newer than the last one known here
	 */
	function acceptIdentity(id, incarnation, revision) {
		const member = recentMemberships.get(id);
		if (!member || typeof incarnation !== 'string' || !Number.isSafeInteger(revision)) return true;
		if (member.incarnation === incarnation && revision <= member.revision) return false;
		member.incarnation = incarnation;
		member.revision = revision;
		return true;
	}

	// The subscriber ignores our own frames. Apply the same ordering to
	// replies, which can arrive after a local or remote replacement joined.
	// Without a row (`gone` is -1) an earlier try of the leave had removed it
	// and told only the other workers. Or Redis lost it, so the membership stays
	// open for the heartbeat of a worker where the user has another tab.
	function localDeparture(topic, key, data, joined, platform, fenceId, gone = 1) {
		if (gone === 1) mLeaves?.inc({ topic: mt(topic) });
		if (localData.get(topic)?.has(key) || heldMembers.get(topic)?.get(key)?.entry) return;
		if (acceptMembership(topic, key, joined, gone === 1, false, fenceId)) bufferDiff(topic, 'leave', key, data, platform);
	}

	/**
	 * (topic, key) was erased at `stamp`. Retire what joined before it here and
	 * tell the local clients, unless they already show a membership that began
	 * after the erasure.
	 * @param {string} topic
	 * @param {string} key
	 * @param {number} [stamp] - without one, everything that joined so far is meant,
	 *   also when this worker's clock is behind
	 * @param {boolean} [visible] - another worker presents the member again
	 */
	function applyErasure(topic, key, stamp, visible = false) {
		stamp ??= Math.max(wallEpoch(), Math.ceil(recentMemberships.get(fingerprint(topic, key))?.joined ?? 0), localData.get(topic)?.get(key)?.joined ?? 0);
		const replaced = retireErased(topic, key, stamp);
		for (const [id, leave] of unansweredLeaves) {
			if (leave.topic === topic && leave.key === key && !(leave.joined > stamp)) unansweredLeaves.delete(id);
		}
		const newest = rememberErasure(topic, key, stamp);
		if (restoring.size) markChanged(topic, key);
		// A roster read since an erasure became known holds later rows only.
		if (newest) noteChange(topic, 'leave', key, null);
		if (newest && !replaced && !visible) bufferDiff(topic, 'leave', key, null, subscriberCtx.activePlatform);
	}

	/**
	 * Peer rejoin carrying an erasure stamp arrived ahead of the erasure leave.
	 * Record the erasure before retiring local state so active topics keep the
	 * fence, and omit the key from in-flight roster reads when newly discovered.
	 */
	function observeErasure(topic, key, stamp) {
		const newest = rememberErasure(topic, key, stamp);
		if (newest) omitErased(topic, key);
		retireErased(topic, key, stamp);
		return newest;
	}

	// Delivery order does not identify which changes came after a read.
	// Keep the affected keys, never values from an unverified publication
	// or a local write that might still be refused by Redis.
	const restoring = new Map();
	function markChanged(topic, key, fields) {
		const reader = restoring.get(topic);
		if (!reader?.changes) return;
		let names = reader.changes.get(key);
		if (!names) {
			reader.changes.set(key, names = new Set());
			reader.size++;
		}
		if (fields) {
			for (const name of Object.keys(fields)) {
				if (names.has(name)) continue;
				names.add(name);
				if (++reader.size > MAX_RESTORE_CHANGES) break;
			}
		}
		if (reader.size > MAX_RESTORE_CHANGES) reader.changes = null;
	}

	function bufferDiff(topic, op, key, data, platform) {
		// A later observer must not join a read started before a departure.
		if (op === 'leave') hgetallInflight.delete(topicHashKey(topic));
		else if (keyspaceNotifications) subscriberCtx.cancelEmptyCheck(topic);
		if (restoring.size) markChanged(topic, key);
		if (openRosters.size) noteChange(topic, op, key, data);
		if (platform) queueDiff(topic, op, key, data, platform);
	}

	function bufferUpdate(topic, key, changed, platform) {
		queueUpdate(topic, key, changed, platform);
		if (openRosters.size) noteChange(topic, 'update', key, changed);
		if (!restoring.size) return;
		const reader = restoring.get(topic);
		if (!reader) return;
		// The pending diff survives even if this read overflowed. Its live
		// fields belong to the same recovery through the retry.
		if (transientFields.size) rememberTransient(topic, key, changed, reader);
		if (!transientFields.size || Object.keys(changed).some(name => !transientFields.has(name))) {
			markChanged(topic, key, changed);
		}
	}

	// Heartbeat: refresh timestamps on local entries, TTL on hash keys,
	// and clean up stale fields from crashed instances
	/** @type {Set<string>} */
	const activeTopics = new Set();
	// Self-preservation hold state: dead sockets whose eviction is deferred
	// because a large fraction of the tracked population failed the probe in
	// one tick, without a close for any of them. While held, a socket stays in
	// wsTopics/localData, so the refresh loop below keeps its cluster TTLs
	// alive and the user's reconnect lands on an unbroken entry instead of a
	// leave/join flap. Keyed by ws; value is the hold start (monotonic ms).
	/** @type {Map<any, number>} */
	const spHeld = new Map();
	let spActive = false;
	let spSince = 0;
	// Collect current memberships at scrape time, summing topics mapped to the
	// same class without retaining departed topic labels or work on every tick.
	const stopOnlineMetric = mTotalOnline ? collectOnlineMetric(mTotalOnline, mt, localCounts) : null;

	/**
	 * Leaves that Redis has not answered. A leave is safe to send again: it
	 * removes only the membership of its owner and announces a departure once.
	 * @typedef {{ topic: string, key: string, data: Record<string, any>, owner: string, joined?: number, incarnation?: string, heldOwner?: string, platform: any, fenceId?: string, until?: number }} Leave
	 * @type {Map<string, Leave>}
	 */
	const unansweredLeaves = new Map();
	let repeatingLeaves = false;

	/**
	 * Have a heartbeat send `leave` again, unless Redis refused it. After one
	 * roster TTL the row has expired.
	 * @param {Leave} leave
	 * @param {unknown} [error] - without one the leave was never sent
	 */
	function repeatLater(leave, error) {
		if (destroyed || isRefusal(error)) return;
		const id = leave.owner + '\0' + leave.topic + '\0' + leave.key;
		leave.until = monotonicNow() + presenceTtlMs;
		unansweredLeaves.delete(id);
		unansweredLeaves.set(id, leave);
		if (unansweredLeaves.size > MAX_PRESENCE_UNANSWERED_LEAVES) unansweredLeaves.delete(unansweredLeaves.keys().next().value);
	}

	async function repeatLeaves() {
		if (repeatingLeaves) return;
		repeatingLeaves = true;
		try {
			const all = [...unansweredLeaves];
			for (let i = 0; i < all.length; i += MAX_LEAVES_PER_PIPELINE) await repeatPipeline(all.slice(i, i + MAX_LEAVES_PER_PIPELINE));
		} catch { /* breaker open: a later heartbeat asks again */ }
		finally { repeatingLeaves = false; }
	}

	async function repeatPipeline(leaves) {
		const kept = ([id, leave]) => unansweredLeaves.get(id) === leave;
		await withBreaker(b, async () => {
			const now = monotonicNow();
			for (const [id, leave] of leaves) if (kept([id, leave]) && leave.until <= now) unansweredLeaves.delete(id);
			leaves = leaves.filter(kept);
			const commands = leaves.map(([, { topic, key, data, owner, joined, incarnation, heldOwner }]) => {
				const [script, ...args] = leaveCommand(topic, key, data, owner, joined, incarnation, false, heldOwner);
				return [evalCachedName(redis, script), ...args];
			});
			// Without grace a user who came back here has the same owner again.
			const results = await execMultiSlot(redis, commands, (_, i) => {
				const { topic, key, owner } = leaves[i][1], counts = localCounts.get(topic);
				return kept(leaves[i]) && !(counts?.has(key) && ownerFor(counts, key) === owner);
			});
			if (destroyed) return;
			for (let i = 0; i < leaves.length; i++) {
				const [id, { topic, key, data, joined, platform, fenceId }] = leaves[i];
				if (!results[i] || !kept(leaves[i])) continue;
				const [error, gone] = results[i];
				if (error && !isRefusal(error)) continue;
				unansweredLeaves.delete(id);
				if (gone) localDeparture(topic, key, data, joined, platform, fenceId, gone);
			}
			const error = firstCommandError(results);
			if (error) throw error;
		});
	}

	// Keep only the last unsaved value of each field, on the clock of the
	// membership that made the edit. A leave or erasure retires that clock.
	async function retryFields(topic, key, clock) {
		if (clock.saving || !clock.dirty) return;
		clock.saving = true;
		try {
			const hash = topicHashKey(topic);
			const raw = await withBreaker(b, () => usesReplicaReads(redis)
				? evalCached(redis, "return redis.call('HGET', KEYS[1], ARGV[1])", 1, hash, key)
				: redis.hget(hash, key));
			const entry = localData.get(topic)?.get(key);
			if (destroyed || entry?.relayClock !== clock || !raw) return;
			const stored = parseEntry(raw, fieldNames.fromServer);
			if (!stored) return;
			const patch = newFieldMap(), writing = new Map();
			let reconcile = false;
			for (const [name, change] of clock.writes) {
				if (!change.retry) continue;
				// A tab elsewhere can have written this field while we were
				// away. Keep that write even if its announcement was lost.
				if (!deepEqual(stored.fields?.[name], change.before)) {
					clock.writes.delete(name);
					if (!deepEqual(entry.fields?.[name], stored.fields?.[name])) reconcile = true;
				} else {
					writing.set(name, change);
					patch[name] = change.value;
				}
			}
			if (reconcile) subscriberCtx.reconcileFields(topic, key, entry);
			if (!writing.size) return;
			const json = JSON.stringify(patch);
			const [channel = '', head = ''] = updateAnnouncement(topic, key, json, clock, entry.joined);
			const revision = await withBreaker(b, () => evalCached(redis, UPDATE_SCRIPT, 2, hash, pendingHashKey(topic),
				key, json, wallEpoch(), presenceTtlMs, preserveLease, clock.incarnation, channel, head, raw));
			const current = localData.get(topic)?.get(key);
			if (destroyed || current?.relayClock !== clock || revision <= 0) return;
			for (const [name, change] of writing) {
				const latest = clock.writes.get(name);
				if (latest === change) clock.writes.delete(name);
				else if (latest && revision > latest.seen) {
					latest.before = patch[name];
					latest.seen = revision;
				}
			}
			const behind = settleDurable(current, patch, revision);
			if (behind) bufferUpdate(topic, key, behind, subscriberCtx.activePlatform);
		} catch { /* The next heartbeat tries again. */ }
		finally {
			clock.saving = false;
			if (!clock.writes.size) clock.dirty = false;
		}
	}

	// Entries whose missing rows are being confirmed.
	/** @type {WeakMap<any, Promise<void>>} */
	const confirming = new WeakMap();

	/** Have the next heartbeat ask Redis for the rows of a member, whether or not one is missing. */
	function confirmLater(topic, key) {
		(pendingMissing ??= new Set()).add(userHashKey(topic, key));
	}

	/**
	 * A refresh answered for rows Redis no longer has. Find the members behind
	 * the rare misses here, so a healthy heartbeat only scans its replies.
	 * @param {Set<string>} missing - membership keys, or roster key + NUL + field
	 */
	async function confirmMembers(missing) {
		const members = [];
		for (const topic of activeTopics) {
			const data = localData.get(topic);
			const counts = localCounts.get(topic);
			if (!data || !counts) continue;
			const roster = topicHashKey(topic) + '\0';
			const pending = pendingHashKey(topic) + '\0';
			for (const [key, entry] of data) {
				const owner = ownerFor(counts, key);
				if (!owner || !counts.has(key)) continue;
				if (!missing.has(userHashKey(topic, key)) && !missing.has(roster + key) && !missing.has(pending + key)) continue;
				// Redis can have read the rows for the answer on its way before
				// the change that asks for them now.
				if (confirming.has(entry)) confirmLater(topic, key);
				else members.push({ topic, key, entry, owner });
			}
		}
		if (members.length > 0) await settleMissing(members);
	}

	/** Never rejects. The next heartbeat asks again for what got no answer. */
	function settleMissing(members) {
		const settled = readMissing(members).finally(() => { for (const { entry } of members) confirming.delete(entry); });
		for (const { entry } of members) confirming.set(entry, settled);
		return settled;
	}

	/**
	 * Redis has no row for this membership although a tab is still here: the
	 * member was erased, or Redis lost the row and gets it back.
	 * @returns {Promise<boolean>} whether the same membership goes on
	 */
	async function confirmMember(topic, key, { incarnation, joined }) {
		const entry = localData.get(topic)?.get(key), counts = localCounts.get(topic);
		const lasts = () => !destroyed && localData.get(topic)?.get(key) === entry && entry.joined === joined && entry.relayClock?.incarnation === incarnation;
		if (!entry || !counts?.has(key) || !lasts()) return false;
		await (confirming.get(entry) ?? settleMissing([{ topic, key, entry, owner: ownerFor(counts, key) }]));
		return lasts();
	}

	/**
	 * Repeat a write that answered -1, for which Redis had no row of the
	 * membership. It can have lost the row once more behind an answer that was
	 * on its way, so a second -1 asks again.
	 */
	async function writeAgain(topic, key, membership, write) {
		let result = -1;
		for (let tries = 2; result === -1 && tries > 0 && await confirmMember(topic, key, membership); tries--) result = await write();
		return result;
	}

	async function readMissing(members) {
		const unanswered = new Set(members);
		const settle = (member, reply) => { unanswered.delete(member); settleMember(member, reply); };
		try {
			const script = evalCachedName(redis, CONFIRM_MEMBER_SCRIPT);
			const replies = await withBreaker(b, async () => {
				const results = await execMultiSlot(redis, members.map(({ topic, key, entry, owner }) => {
					const token = instanceId + ':' + (++joinSequence);
					const stored = { data: entry.data, ts: 0 };
					if (entry.fields) {
						const durable = durableFields(entry);
						if (Object.keys(durable).length > 0) stored.fields = durable;
					}
					return [script, 3, userHashKey(topic, key), topicHashKey(topic), pendingHashKey(topic),
						owner, key, receiptField(key), entry.joined, token, JSON.stringify(stored),
						entry.relayClock?.incarnation ?? token, knownRevision(entry), entry.authorityToken ?? '', presenceTtlMs,
						entry.after === undefined ? '' : String(entry.after)];
				}));
				const error = firstCommandError(results);
				if (error) {
					if (!destroyed) {
						for (let i = 0; i < members.length; i++) {
							if (results[i] && !results[i][0] && results[i][1]) settle(members[i], results[i][1]);
						}
					}
					throw error;
				}
				return results;
			});
			if (destroyed) return;
			for (let i = 0; i < members.length; i++) settle(members[i], replies[i][1]);
		} catch {
			for (const { topic, key } of unanswered) confirmLater(topic, key);
		}
	}

	function settleMember({ topic, key, entry, owner }, reply) {
		if (Number(reply[0]) === -1) {
			applyErasure(topic, key, Number(reply[1]), Number(reply[2]) === 1);
			return;
		}
		const topicData = localData.get(topic);
		if (topicData?.get(key) !== entry) {
			// The last local tab left while the rows were being restored. A
			// replacement or a hold owning the same field removes it itself.
			const counts = localCounts.get(topic);
			if (counts?.has(key) && ownerFor(counts, key) === owner) return confirmLater(topic, key);
			if (heldMembers.get(topic)?.get(key)?.owner === owner) return;
			void evalCached(redis, ...leaveCommand(topic, key, entry.data, owner, entry.joined, entry.relayClock?.incarnation)).catch(error => {
				repeatLater({ topic, key, data: entry.data, owner, joined: entry.joined, incarnation: entry.relayClock?.incarnation, platform: subscriberCtx.activePlatform }, error);
			});
			return;
		}
		const [, raw, incarnation, revision, joined] = reply;
		if (joined) entry.joined = Number(joined);
		if (entry.relayClock?.incarnation !== incarnation) {
			// Another worker wrote this member again first. Its row is the
			// authority, as it is for a join that finds an existing member.
			const stored = parseEntry(raw, fieldNames.fromServer);
			if (stored) {
				setLocalData(topicData, key, stored.data);
				const current = topicData.get(key), { heard } = entry;
				current.remoteIdentity = true;
				snapshotClock(current, incarnation, Number(revision));
				mergeSnapshotFields(current, stored.fields, Number(revision));
				// That worker can have announced a later identity already.
				if (heard?.payload.incarnation === incarnation && heard.payload.revision > current.relayClock.identity) {
					subscriberCtx.receive(topic, heard.event, heard.payload);
				} else bufferDiff(topic, 'join', key, publicData(current), subscriberCtx.activePlatform);
				return;
			}
			snapshotClock(entry, incarnation, Number(revision));
		}
		// A lower number means that a later change arrived while the older row
		// was being written back.
		const known = knownRevision(entry);
		if (known > revision) confirmLater(topic, key);
		else if (known < revision) catchUp(topic, key, topicData, entry, raw, Number(revision));
	}

	/**
	 * Redis knows later changes of this membership. They were announced while
	 * this server still had an earlier one and ignored them, or they are on
	 * their way here and then change nothing.
	 */
	function catchUp(topic, key, topicData, entry, raw, revision) {
		const stored = parseEntries({ [key]: raw }, fieldNames.fromServer).get(key);
		if (!stored) return;
		const shown = publicData(entry);
		if (!deepEqual(entry.data, stored.data)) {
			setLocalData(topicData, key, stored.data);
			entry = topicData.get(key);
			entry.remoteIdentity = true;
		}
		// An edit of this server that Redis does not hold yet settles by itself.
		if (stored.fields) for (const name of entry.relayClock.writes?.keys() ?? []) delete stored.fields[name];
		snapshotClock(entry, entry.relayClock.incarnation, revision);
		mergeSnapshotFields(entry, stored.fields, revision);
		const current = publicData(entry);
		if (!deepEqual(shown, current)) bufferDiff(topic, 'join', key, current, subscriberCtx.activePlatform);
	}

	// A topic's keys share its `{topic}` hash tag (the join and leave scripts
	// already need them in one slot), so a topic is one unit of owner routing.
	function heartbeatCommands(topic, out) {
		out.push(['hpexpire', pendingHashKey(topic), 2 * presenceTtlMs, 'FIELDS', 1, '__conn:left']);
		const holds = heldMembers.get(topic);
		if (holds) {
			let checkHold;
			for (const [key, held] of holds) {
				if (!held.entry || localCounts.get(topic)?.has(key)) continue;
				// Redis times a hold, so it is not renewed here, and a hold Redis
				// never recorded still ends with its timer. Only an erasure whose
				// leave was missed ends it early.
				checkHold ??= evalCachedName(redis, CHECK_ERASED_HOLD_SCRIPT);
				out.push([checkHold, 2, pendingHashKey(topic), topicHashKey(topic), held.receipt ??= receiptField(key), key]);
			}
		}
		const data = activeTopics.has(topic) ? localData.get(topic) : undefined;
		if (!data) return;
		const topicHash = topicHashKey(topic);
		const pendingHash = pendingHashKey(topic);
		const counts = localCounts.get(topic);
		if (!counts) return;
		const fields = [];
		function renewTopicFields() {
			if (!fields.length) return;
			const expiry = leaseEnabled ? [presenceTtlMs, 'GT', 'FIELDS'] : [presenceTtlMs, 'FIELDS'];
			out.push(['hpexpire', topicHash, ...expiry, fields.length, ...fields]);
			out.push(['hpexpire', pendingHash, ...expiry, fields.length, ...fields]);
			fields.length = 0;
		}
		for (const userKey of data.keys()) {
			const owner = ownerFor(counts, userKey);
			if (!owner || !counts.has(userKey)) continue;
			out.push(['hpexpire', userHashKey(topic, userKey), presenceTtlMs, 'FIELDS', 1, owner]);
			fields.push(userKey);
			if (fields.length === 256) renewTopicFields();
		}
		renewTopicFields();
	}

	function endErasedHold(pending, receipt, stamp, visible) {
		for (const [topic, holds] of heldMembers) {
			if (pendingHashKey(topic) !== pending) continue;
			for (const [key, held] of holds) {
				if (held.receipt === receipt && !(held.joined > stamp)) applyErasure(topic, key, stamp, visible);
			}
			return;
		}
	}
	// The latency covers the tick's own Redis completion and any refresh still
	// outstanding from an earlier tick, so a stuck owner shows as a growing value.
	function reportHeartbeatLatency(tickStart) {
		lastHeartbeatLatency = monotonicNow() - Math.min(tickStart, refreshTopics.busySince());
		mHeartbeatLatency?.set(lastHeartbeatLatency);
	}
	/** @type {Set<string> | null} */
	let pendingMissing = null;
	const refreshTopics = coalescedByOwner(redis, {
		key: topicHashKey,
		commands: heartbeatCommands,
		// A refresh that waited for a busy owner runs only while the breaker is
		// healthy, as a tick does.
		admit: b ? () => b.isHealthy : null,
		onSettled(commands, results) {
			if (!results) return;
			// A field that has gone answers -2. One field is a membership, more
			// are roster fields behind the FIELDS count.
			for (let i = 0; i < results.length; i++) {
				const value = results[i]?.[1];
				const command = commands[i];
				if (command[0] !== 'hpexpire') {
					if (Array.isArray(value)) {
						const stamp = Number(value[0]);
						if (Number.isSafeInteger(stamp)) endErasedHold(command[2], command[4], stamp, Number(value[1]) === 1);
					}
					continue;
				}
				if (!Array.isArray(value)) continue;
				if (command[5] === '__conn:left') continue;
				for (let field = 0; field < value.length; field++) {
					if (value[field] !== -2) continue;
					const first = command.length - value.length;
					(pendingMissing ??= new Set()).add(command[1]).add(command[1] + '\0' + command[first + field]);
				}
			}
		},
		onError: (error, context) => admittedBreaker(b, context.release)?.failure(error),
		onComplete(cycle) {
			if (cycle.total > 0 && cycle.error === null) admittedBreaker(b, cycle.context.release)?.success();
			// A tick that reached no owner returns the probe it was admitted with.
			cycle.context.release();
			reportHeartbeatLatency(cycle.context.tickStart);
			if (unansweredLeaves.size > 0) void repeatLeaves();
			subscriberCtx.retryRestore();
			if (pendingMissing) {
				const missing = pendingMissing;
				pendingMissing = null;
				void confirmMembers(missing);
			}
		}
	});
	// Ticks run serially. Only attribute a synchronous tick error after it
	// acquired a probe. Pipeline callbacks use their own cycle's admission.
	let tickAdmission;
	const heartbeatTick = coalescedWork(() => {
		tickAdmission = null;
		const tickStart = monotonicNow();
		for (const [id, erasure] of erasures) {
			if (erasure.until > tickStart) break;
			dropErasure(id);
		}
		for (const [id, member] of recentMemberships) {
			if (member.until > tickStart) break;
			recentMemberships.delete(id);
		}
		mHeartbeats?.inc();
		// Detect dead connections whose close handler never fired: the
		// runtime dropped the event, or the app does not export the hook.
		// A reported close has already left wsTopics.
		// Probe each tracked ws; if the probe throws the socket is
		// dead and we synchronously purge it from local state so the
		// refresh loop below never touches it.
		if (subscriberCtx.activePlatform) {
			const dead = [];
			let total = 0;
			for (const [ws] of wsTopics) {
				total++;
				try { ws.getBufferedAmount(); } catch { dead.push(ws); }
			}
			if (selfPreservation === null) {
				for (const ws of dead) {
					// Full leave (sync Step 1 + async Step 2 fire-and-forget); do not
					// retire peer grace leases since this is a dropped close, not an explicit leave.
					leaveAll(ws, subscriberCtx.activePlatform, false, false).catch(() => {});
				}
			} else {
				// A socket held earlier that has since left the tracked map
				// (a late close handler ran, or clear() swept it) needs no
				// eviction from here.
				for (const ws of spHeld.keys()) {
					if (!wsTopics.has(ws)) spHeld.delete(ws);
				}
				const fresh = [];
				for (const ws of dead) {
					if (!spHeld.has(ws)) fresh.push(ws);
				}
				// A dead socket never revives (the probe throwing means the
				// native handle is gone), so the guard's protection is TIME:
				// hold the leaves while the users reconnect on new sockets. The
				// activation test is per-tick simultaneity - a slow trickle of
				// individual deaths never activates it. Measure holds on the monotonic
				// clock and expose their start to operators as an epoch time.
				const heldNow = monotonicNow();
				if (!spActive
					&& total >= selfPreservation.minPopulation
					&& fresh.length / total >= selfPreservation.threshold) {
					spActive = true;
					spSince = wallEpoch();
					mSelfPreserveActivations?.inc();
					if (selfPreservation.onChange) notify(selfPreservation.onChange, true, { held: fresh.length, total });
				}
				if (spActive) {
					for (const ws of fresh) spHeld.set(ws, heldNow);
					for (const [ws, heldAt] of spHeld) {
						if (heldNow - heldAt >= selfPreservation.holdMaxMs) {
							// The hold window elapsed with no reconnect visible
							// to us: this one really left. Evict for real without retiring peer holds.
							spHeld.delete(ws);
							leaveAll(ws, subscriberCtx.activePlatform, false, false).catch(() => {});
						}
					}
					if (spHeld.size === 0) {
						spActive = false;
						if (selfPreservation.onChange) notify(selfPreservation.onChange, false, { held: 0, total });
					}
				} else {
					for (const ws of fresh) {
						leaveAll(ws, subscriberCtx.activePlatform, false, false).catch(() => {});
					}
				}
				mSelfPreserveActive?.set(spActive ? 1 : 0);
				mSelfPreserveHeld?.set(spHeld.size);
			}
		}

		// The tick takes breaker admission, so a half-open breaker is probed by
		// the heartbeat itself and closes once owners answer; a breaker that
		// only heartbeat failures opened would otherwise never be probed.
		let release;
		try { release = guardBreaker(b); } catch {
			reportHeartbeatLatency(tickStart);
			return;
		}
		tickAdmission = release;
		// Refresh each topic's departure watermark once, then each locally-owned
		// (topic, userKey). We do NOT re-HSET the data here: HSET on an existing field clears its TTL
		// (Redis 7.4+ semantics) so an HSET-then-HPEXPIRE pair would be
		// required, doubling the heartbeat cost. Data only changes when a
		// user's select() output changes, which goes through the JOIN flow
		// where HSET + HPEXPIRE are paired inside the JOIN_SCRIPT.
		//
		// Staleness from crashed instances no longer needs an application-side
		// cleanup pass: per-field HPEXPIRE auto-removes fields whose owning
		// instance stopped heartbeating, exactly the behavior the previous
		// CLEANUP_SCRIPT simulated at every tick.
		let publishFailed = 0;
		let published = 0;
		let firstPublishError = null;
		let firstFailedTopic = '';
		const topics = [];
		for (const topic of activeTopics) {
			const counts = localCounts.get(topic);
			const data = counts && counts.size > 0 ? localData.get(topic) : undefined;
			const live = data !== undefined && data.size > 0;
			// Members held by the grace window ride the roster frame, so a
			// client's maxAge sweep keeps them as the in-memory plugin does,
			// but not the TTL refresh: Redis times their window.
			const held = heldMembers.get(topic);
			if (live || held) topics.push(topic);
			if (!subscriberCtx.activePlatform || (!live && held === undefined)) continue;
			// Publish a `{userKey: data}` map (instead of a key-only
			// array) so a client whose entry aged out between
			// heartbeats can re-add it from the heartbeat alone.
			// Older clients fall back gracefully: they see an
			// object instead of an array and skip the legacy
			// "refresh-existing" branch, but the next diff
			// or state still reconciles them.
			/** @type {Record<string, any>} */
			const dataMap = Object.create(null);
			// A heartbeat can outlive an ordinary leave as well as an erasure.
			const joined = Object.create(null);
			let any = false;
			if (live) {
				for (const [userKey, entry] of data) {
					if (!counts.has(userKey)) continue;
					if (entry.relayClock?.writes?.size) void retryFields(topic, userKey, entry.relayClock);
					dataMap[userKey] = publicData(entry);
					joined[userKey] = entry.joined;
					any = true;
				}
			}
			if (held !== undefined) {
				for (const [userKey, record] of held) {
					if (record.entry === null || userKey in dataMap) continue;
					dataMap[userKey] = publicData(record.entry);
					joined[userKey] = record.joined;
					any = true;
				}
			}
			if (!any) continue;
			// Per topic: a publish that throws for one topic must not end the
			// tick, which would skip every other topic's heartbeat and, worse,
			// the TTL refresh below for all of them, letting the whole
			// instance's roster expire. The failure is reported, not dropped.
			published++;
			relayHeartbeat(topic, dataMap, joined);
			try {
				emit('__presence:' + topic, 'heartbeat', dataMap, subscriberCtx.activePlatform, { relay: false });
			} catch (err) {
				if (publishFailed++ === 0) { firstPublishError = err; firstFailedTopic = topic; }
			}
		}
		refreshTopics(topics, { tickStart, release });
		if (publishFailed === 0) {
			heartbeatPublishReported = false;
		} else if (!heartbeatPublishReported) {
			heartbeatPublishReported = true;
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.PRESENCE_HEARTBEAT_PUBLISH, {
				error: firstPublishError,
				redact: [firstFailedTopic, '__presence:' + firstFailedTopic],
				attributes: { failed: publishFailed, topics: published }
			});
		}
	}, error => {
		if (tickAdmission) admittedBreaker(b, tickAdmission)?.failure(error);
	});
	// Started on the first join or sync, as the in-memory plugin does, so a
	// tracker constructed at module load and never used runs no timer.
	let heartbeatTimer = null;
	let destroyed = false;
	function startHeartbeat() {
		if (heartbeatTimer !== null || destroyed) return;
		heartbeatTimer = setIntervalTimer(heartbeatTick, heartbeatInterval);
		if (heartbeatTimer.unref) heartbeatTimer.unref();
	}

	// A pending roster read counts: what it returns can predate a reconnect.
	const hasRecipients = (topic) => localCounts.has(topic) || syncCounts.has(topic) || openRosters.has(topic);

	/** This worker's own members can have missed the same changes as its viewers. */
	function adoptRows(topic, rows) {
		// A replica can be behind what this worker already knows.
		if (usesReplicaReads(redis)) return;
		const members = localData.get(topic);
		for (const [key, entry] of members ?? []) {
			const row = rows.get(key);
			if (!row) continue;
			if (!deepEqual(entry.data, row.data)) {
				setLocalData(members, key, row.data);
				members.get(key).remoteIdentity = true;
			}
			mergeSnapshotFields(members.get(key), row.fields);
		}
	}

	/**
	 * Re-read one topic's authoritative roster from Redis and broadcast a fresh
	 * `state` snapshot to local clients after the presence subscriber recovers
	 * from a reconnect, clearing any remote users who left or were erased while
	 * pub/sub was interrupted.
	 * @param {string} topic
	 * @param {any} platform
	 * @returns {Promise<false | void>} false when changes kept the read from ending
	 */
	async function reconcileTopic(topic, platform) {
		if (destroyed || !platform || !hasRecipients(topic)) return;
		const reader = { changes: null, size: 0 };
		restoring.set(topic, reader);
		const current = () => restoring.get(topic) === reader && subscriberCtx.activePlatform && hasRecipients(topic);
		try {
			for (let attempt = 0; attempt < 2; attempt++) {
				reader.changes = new Map();
				reader.size = 0;
				const { entries } = await withBreaker(b, () => readRoster(topic, true));
				if (!current()) return;
				// Recheck only members touched during the read. A second change
				// while HMGET is outstanding goes into the next bounded pass.
				for (let pass = 0; reader.changes?.size && pass < MAX_RESTORE_RECHECKS; pass++) {
					const keys = [...reader.changes.keys()];
					reader.changes.clear();
					reader.size = 0;
					const rows = await withBreaker(b, () => redis.hmget(topicHashKey(topic), ...keys));
					if (!current()) return;
					const raw = Object.create(null);
					for (let i = 0; i < keys.length; i++) {
						entries.delete(keys[i]);
						if (rows[i] !== null) raw[keys[i]] = rows[i];
					}
					for (const [key, entry] of parseEntries(raw, fieldNames.fromServer)) entries.set(key, entry);
				}
				// Overflow or continuing churn: retry once, then leave live diffs
				// alone instead of replacing them with a known-stale snapshot. A
				// heartbeat tries again.
				if (!reader.changes || reader.changes.size) continue;
				restoring.delete(topic);
				replaceRows(topic, entries);
				replaceWithState(topic, reader, rosterState(topic, entries, openRosters.has(topic)), subscriberCtx.activePlatform);
				adoptRows(topic, entries);
				return;
			}
			return false;
		} finally {
			if (restoring.get(topic) === reader) restoring.delete(topic);
		}
	}

	// Cross-instance subscriber: receives peers' join/leave/update events on the
	// per-topic channels, routes them into the diff buffer, and forwards topic-key
	// expiry as an empty state. Owns the duplicate connection, the channel set, the
	// idle timer, and the active platform. Lives in subscriber.js.
	const subscriberCtx = createSubscriber({
		client,
		instanceId,
		maxEnvelopeBytes,
		keyspaceNotifications,
		bufferDiff,
		bufferUpdate,
		applyErasure,
		observeErasure,
		acceptMembership,
		localData,
		hasRecipients,
		emit,
		topicHashKey,
		eventChannel,
		reconcileTopic,
		// Nobody here heard the room while its channel was closed. A roster read
		// from before can lack changes, and a diff left over from before would
		// overwrite the roster of the first new viewer.
		onSubscribed(topic) {
			hgetallInflight.delete(topicHashKey(topic));
			if (!localData.has(topic) && !syncCounts.has(topic)) discardDiff(topic);
			channelSince.set(topic, ++heard);
		},
		cancelReconcile(topic) {
			if (topic !== undefined) { restoring.delete(topic); return; }
			restoring.clear();
			gaps++;
			listeningSince = ++heard;
		},
		onEmpty(topic, platform) {
			restoring.delete(topic);
			hgetallInflight.delete(topicHashKey(topic));
			replaceRows(topic, new Map());
			replaceWithState(topic, null, {}, platform);
		},
		mKeyspaceCleanups,
		acceptsField: fieldNames.fromServer,
		transientFields,
		onRemoteMember,
		onOtherMembership: confirmLater,
		onFields,
		heldEntry: (topic, key) => heldMembers.get(topic)?.get(key)?.entry,
		heardAll: entry => entry.gaps === gaps
	});
	const { subscribeToTopic } = subscriberCtx;
	function unsubscribeFromTopic(topic) {
		channelSince.delete(topic);
		return subscriberCtx.unsubscribeFromTopic(topic);
	}

	// Observers whose sync() is subscribing a topic's event channel and has
	// not counted itself in syncCounts yet. A join counts itself in
	// localCounts before its first await; an observer only after its reads,
	// so without this a leave in that window would drop the channel the
	// observer is about to rely on.
	/** @type {Map<string, number>} */
	const pendingObservers = new Map();
	let observerMemberships = 0;
	let pendingSyncs = 0;
	let clearing = 0;

	// Register before checking the grant. Several requests can share a Redis
	// read, but each belongs to one socket and can be cancelled independently.
	const syncing = new Map();

	function finishSync(ws, request) {
		const requests = syncing.get(ws);
		if (!requests?.delete(request)) return;
		if (!requests.size) syncing.delete(ws);
		pendingSyncs--;
		if (!request.admission) return;
		const { topic } = request;
		const left = pendingObservers.get(topic) - 1;
		if (left) pendingObservers.set(topic, left);
		else pendingObservers.delete(topic);
		if (!destroyed && !channelHeld(topic)) return unsubscribeFromTopic(topic);
	}

	function cancelSync(ws, request) {
		if (!syncing.get(ws)?.has(request)) return;
		request.ended = true;
		if (request.read) {
			endRoster(request);
			// A new admission needs a fresh read. Other readers keep their promise.
			const key = topicHashKey(request.topic);
			if (hgetallInflight.get(key)?.read === request.read) hgetallInflight.delete(key);
		}
		const released = finishSync(ws, request);
		request.admission?.();
		return released;
	}

	function cancelSyncs(ws, topic) {
		const requests = syncing.get(ws);
		if (!requests) return;
		let releases;
		for (const request of requests) {
			if (topic !== undefined && request.topic !== topic) continue;
			const released = cancelSync(ws, request);
			if (released) (releases ??= []).push(released);
		}
		if (releases) return Promise.all(releases);
	}

	/** Whether anything on this instance still needs the topic's event channel. */
	function channelHeld(topic) {
		// A hold keeps the channel so a peer's resume, update or leave of the
		// held member is heard and the member stops riding this heartbeat.
		return localCounts.has(topic) || syncCounts.has(topic) || pendingObservers.has(topic) || heldMembers.has(topic);
	}

	/**
	 * Members held by the `grace` window: the last local connection under a
	 * key closed with a code a drop, a navigation or a restart produces. A
	 * held generation expires on Redis without heartbeat renewal. The local
	 * timer announces departure only if Redis still recognizes that lease.
	 * `entry` is the roster entry the heartbeat keeps carrying, or null once
	 * another instance announced the member.
	 * @type {Map<string, Map<string, { topic: string, key: string, data: Record<string, any>, entry: any, joined: number, fenceId?: string, incarnation?: string, platform: any, owner: string, receipt: string | undefined, timer: any, holdDone: Promise<void> | null }>>}
	 */
	const heldMembers = new Map();
	const heldOrder = new Set();

	/**
	 * Hold (topic, key) for `grace` ms instead of leaving now.
	 * @param {string} topic
	 * @param {string} key
	 * @param {Record<string, any>} data - the closing connection's selection, for the leave
	 * @param {any} entry - the member's roster entry, for the heartbeat
	 * @param {any} platform
	 * @param {string} owner
	 */
	function holdMember(topic, key, data, entry, platform, owner) {
		evictHeldForSlot();
		let byKey = heldMembers.get(topic);
		if (!byKey) heldMembers.set(topic, byKey = new Map());
		const record = { topic, key, data, entry, joined: entry.joined, fenceId: entry.fenceId, incarnation: entry.relayClock?.incarnation, platform, owner, receipt: undefined, timer: null, holdDone: null };
		record.timer = setTimer(() => { expireHeld(record).catch(() => { /* reported through the breaker */ }); }, graceMs);
		record.timer?.unref?.();
		byKey.set(key, record);
		heldOrder.add(record);
		return record;
	}

	/**
	 * Stop holding (topic, key) without sending its leave.
	 * @param {string} topic
	 * @param {string} key
	 * @returns {boolean} whether a member was held
	 */
	function releaseHeld(topic, key) {
		const byKey = heldMembers.get(topic);
		const record = byKey?.get(key);
		if (record === undefined) return false;
		clearTimer(record.timer);
		heldOrder.delete(record);
		byKey.delete(key);
		if (byKey.size === 0) heldMembers.delete(topic);
		return true;
	}

	/** Stop every hold and repeated leave without sending any (clear, destroy). */
	function releaseAllHeld() {
		for (const byKey of heldMembers.values()) for (const record of byKey.values()) clearTimer(record.timer);
		heldMembers.clear();
		heldOrder.clear();
		unansweredLeaves.clear();
	}

	function evictHeldForSlot(admitted = null, reuse) {
		for (;;) {
			let unheld = 0;
			let oldest = undefined;
			for (const record of heldOrder) {
				if (record === reuse || localCounts.get(record.topic)?.has(record.key)) continue;
				unheld++;
				if (oldest === undefined) oldest = record;
			}
			if (oldest === undefined || wsTopics.size + unheld < maxConnections) return;
			void expireHeld(oldest, false, admitted).catch(() => {});
		}
	}

	/**
	 * Keep the topic active while local connections or held members remain.
	 * Held members are timed directly by Redis per-field TTLs and get no
	 * renewal; the topic stays active so the heartbeat still carries them.
	 * @param {string} topic
	 */
	function settleActiveTopic(topic) {
		if (!localCounts.has(topic) && !heldMembers.has(topic)) activeTopics.delete(topic);
	}

	/**
	 * Retire the local memberships of (topic, key) that joined no later than an
	 * erasure. No ordinary leave for them: Redis was already cleared. A join
	 * still in flight is told and runs again if its write turns out older.
	 * @returns {boolean} whether a membership that began later is presented here
	 */
	function retireErased(topic, key, stamp) {
		hgetallInflight.delete(topicHashKey(topic));
		const held = heldMembers.get(topic)?.get(key);
		if (held && !(held.joined > stamp)) releaseHeld(topic, key);
		const entry = localData.get(topic)?.get(key);
		const replaced = entry !== undefined && entry.joined > stamp;
		let remaining = 0;
		for (const ws of [...(socketsFor(topic, key) ?? [])]) {
			const topics = wsTopics.get(ws);
			const reservation = topics?.get(topic);
			if (reservation?.key !== key) continue;
			if (reservation.joined > stamp) { remaining++; continue; }
			if (!reservation.committed) { reservation.erased = Math.max(reservation.erased ?? 0, stamp); remaining++; continue; }
			// The same owner wrote the membership again for a later tab, so an
			// older tab leaves as any tab does and the row goes with the last.
			if (replaced) {
				void leaveTopic(ws, subscriberCtx.activePlatform, topic).catch(() => {});
				continue;
			}
			topics.delete(topic);
			if (topics.size === 0) {
				wsTopics.delete(ws);
				spHeld.delete(ws);
			}
			indexRemove(topic, key, ws);
			releaseParticipantTap(ws, topic);
		}
		if (replaced) return true;
		const counts = localCounts.get(topic);
		if (counts) {
			if (remaining > 0) counts.set(key, remaining);
			else {
				counts.delete(key);
				localOwners.get(counts)?.delete(key);
				if (counts.size === 0) localCounts.delete(topic);
			}
		}
		const data = localData.get(topic);
		if (data) {
			data.delete(key);
			if (data.size === 0) localData.delete(topic);
		}
		settleActiveTopic(topic);
		if (!channelHeld(topic)) void unsubscribeFromTopic(topic).catch(() => {});
		return false;
	}

	/**
	 * Another instance announced (topic, key): it presents the member now, or
	 * the member left. The hold keeps its lease and timer, but this instance
	 * stops carrying it in heartbeats, which would otherwise overwrite the
	 * newer data or bring back a member that already left.
	 * @param {string} topic
	 * @param {string} event
	 * @param {{key: string, incarnation?: string, joined?: number, revision?: number}} payload
	 */
	function onRemoteMember(topic, event, payload) {
		const { key, incarnation, joined } = payload;
		const leaving = event === INTERNAL_EVENTS.LEAVE;
		const record = heldMembers.get(topic)?.get(key);
		if (leaving) {
			// A local join can finish while the subscriber still has the
			// previous departure in its receive buffer.
			const current = localData.get(topic)?.get(key) ?? record?.entry;
			const token = current?.relayClock?.incarnation;
			// A member with a tab here has not left. This leave was on its way
			// before that tab joined.
			if (!incarnation && joined === undefined && localData.get(topic)?.has(key)) return false;
			if (token && incarnation ? token !== incarnation : current?.joined > joined) return false;
		}
		const id = fingerprint(topic, key);
		const identity = event === INTERNAL_EVENTS.JOIN || event === INTERNAL_EVENTS.UPDATED;
		if (event === INTERNAL_EVENTS.FIELDS && incarnation && joined !== undefined && payload.revision === undefined && !localData.get(topic)?.has(key) && !knowsMembership(topic, id, joined)) {
			void checkMembership(topic, id, payload);
			return false;
		}
		if (!acceptMembership(topic, key, joined, leaving, false, id, incarnation, identity)) return false;
		if (record !== undefined) record.entry = null;
		// A join that still waits for its reply has no entry yet and takes what
		// was heard afterwards.
		const waiting = !leaving && localCounts.get(topic)?.has(key) && !localData.get(topic)?.has(key);
		const keep = (field, heard) => {
			for (const ws of socketsFor(topic, key) ?? []) {
				const reservation = wsTopics.get(ws)?.get(topic);
				if (reservation?.key === key) (reservation.heard ??= new Map()).set(field, heard);
			}
		};
		if (!identity) {
			if (waiting) for (const name of Object.keys(payload.durable)) {
				keep(name, { event, payload: { ...payload, durable: { [name]: payload.durable[name] }, transient: undefined } });
			}
			return true;
		}
		const newer = acceptIdentity(id, incarnation, payload.revision);
		// A member of this worker is compared with its own entry.
		if (localData.get(topic)?.has(key)) return true;
		if (!newer) return false;
		if (waiting) keep(null, { event, payload });
		return true;
	}

	/**
	 * The grace window ran out and nothing took the member back: leave now,
	 * exactly as its last connection would have.
	 * @param {{ topic: string, key: string, data: Record<string, any>, platform: any, owner: string }} record
	 */
	async function expireHeld(record, immediate = false, admitted = null) {
		const { topic, key, data, platform, owner } = record;
		if (heldMembers.get(topic)?.get(key) !== record) return;
		releaseHeld(topic, key);
		const topicData = localData.get(topic);
		if (topicData && !localCounts.get(topic)?.has(key)) {
			topicData.delete(key);
			if (topicData.size === 0) localData.delete(topic);
		}
		settleActiveTopic(topic);
		if (!channelHeld(topic)) void unsubscribeFromTopic(topic).catch(() => {});
		// Issued before the first await, as every leave is, so a later join on
		// this instance reaches Redis after it.
		let leaving = null;
		let release = null;
		try { release = guardBreaker(admitted ? null : b); } catch { /* breaker open */ }
		if (release !== null) {
			let envelope;
			try { envelope = encodeEvent(topic, INTERNAL_EVENTS.LEAVE, { key, data, joined: record.joined, incarnation: record.incarnation }); } catch { release(); }
			if (envelope !== undefined) {
				try {
					leaving = evalCached(redis, EXPIRE_MEMBERSHIP_SCRIPT, 4,
						...leaseKeys(topic, key), owner, key, eventChannel(topic), envelope, record.joined, presenceTtlMs
					);
				} catch (err) {
					admittedBreaker(b, admitted || release)?.failure(err);
				}
			}
		}
		// Its hold can be in Redis under the same owner.
		const leave = { topic, key, data, owner, joined: record.joined, incarnation: record.incarnation, heldOwner: owner, platform, fenceId: record.fenceId };
		if (!leaving) return repeatLater(leave);
		let userGone = 0;
		try {
			userGone = await leaving;
			if (!admitted) admittedBreaker(b, release)?.success();
		} catch (err) {
			admittedBreaker(b, admitted || release)?.failure(err);
			repeatLater(leave, err);
		}
		if (userGone) {
			localDeparture(topic, key, data, record.joined, platform, record.fenceId, userGone);
			if (immediate) flushPendingDiffs();
		}
	}

	// UTF-8 needs at most three bytes per UTF-16 code unit.
	const safeEnvelopeChars = Math.floor(maxEnvelopeBytes / 3);
	const safeFieldsChars = Math.floor(maxFieldsBytes / 3);
	// What arrives for a join that has not landed goes through update() as one object
	// afterwards. Its JSON is one byte longer than the count of its fields.
	const maxEarlyFieldsBytes = Math.min(maxFieldsBytes - 1, maxTotalFieldsBytes);
	// Internal relay metadata keeps selected identity separate from durable
	// fields that may shadow it. The public data member remains old-peer readable;
	// true means that public data is already the complete selected identity.
	function durableFields(entry) {
		const fields = newFieldMap();
		for (const name of Object.keys(entry.fields)) {
			if (!transientFields.has(name)) fields[name] = entry.fields[name];
		}
		return fields;
	}
	function identityPayload(key, entry) {
		const payload = { key, data: publicData(entry), identity: entry.fields ? entry.data : true, joined: entry.joined };
		if (entry.authorityToken) payload.authority = entry.authorityToken;
		if (entry.relayClock) {
			payload.incarnation = entry.relayClock.incarnation;
			payload.revision = entry.relayClock.identity;
		}
		if (entry.fields) payload.fields = durableFields(entry);
		return payload;
	}

	/**
	 * What a script needs to announce the identity it stores itself: the channel,
	 * the bound, and the parts of the envelope that it does not know. Same event
	 * as encodeEvent() makes of an identityPayload().
	 */
	function announcement(topic, key) {
		return [
			eventChannel(topic), maxEnvelopeBytes,
			'{"instanceId":"' + instanceId + '","topic":' + JSON.stringify(topic) + ',"event":"',
			'","payload":{"key":' + JSON.stringify(key) + ',"data":'
		];
	}
	function announcementTail(token, epoch, joined, after) {
		return ',"joined":' + joined + ',"authority":"' + token + '","incarnation":' + JSON.stringify(epoch) +
			(after === undefined ? '' : ',"erased":' + after) + ',"revision":';
	}

	/**
	 * The same for UPDATE_SCRIPT: the envelope up to the changed fields. Empty
	 * when it could exceed the bound, which encodeEvent() decides.
	 */
	function updateAnnouncement(topic, key, patch, { incarnation }, joined) {
		const head = '{"instanceId":"' + instanceId + '","topic":' + JSON.stringify(topic) + ',"event":"' + INTERNAL_EVENTS.FIELDS +
			'","payload":{"key":' + JSON.stringify(key) + ',"transient":{},"incarnation":' + JSON.stringify(incarnation) +
			(joined === undefined ? '' : ',"joined":' + joined) + ',"durable":';
		// The revision takes at most 40 characters with its name and brackets.
		return head.length + patch.length + 40 > safeEnvelopeChars ? [] : [eventChannel(topic), head];
	}

	let joinSequence = 0;

	/**
	 * The event envelope peers receive on the topic's event channel, or ''
	 * when it exceeds the bound every peer enforces inbound. Publishing past
	 * it fans out locally and to no remote instance, which reads as a
	 * partial roster rather than as an error, so it is reported instead.
	 */
	function encodeEvent(topic, event, payload) {
		const msg = JSON.stringify({ instanceId, topic, event, payload });
		if (msg.length > safeEnvelopeChars && Buffer.byteLength(msg) > maxEnvelopeBytes) {
			// A leave that fit before optional membership tokens must still reach peers.
			if (event === INTERNAL_EVENTS.LEAVE && payload.incarnation) {
				return encodeEvent(topic, event, { key: payload.key, data: payload.data, joined: payload.joined });
			}
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.PRESENCE_ENVELOPE_OVERSIZED, {
				attributes: { event, bytes: Buffer.byteLength(msg), maxEnvelopeBytes }
			});
			return '';
		}
		return msg;
	}

	// On Cluster, route presence events through the topic slot master so JOIN,
	// UPDATED, FIELDS, and heartbeats stay FIFO-ordered with LEAVE_SCRIPT and
	// ERASE_MEMBER_SCRIPT instead of overtaking each other across cluster nodes.
	const PUBLISH_ON_SLOT_SCRIPT = "return redis.call('PUBLISH', ARGV[1], ARGV[2])";
	function publishOnTopicSlot(topic, msg) {
		const channel = eventChannel(topic);
		return isCluster(redis)
			? evalCached(redis, PUBLISH_ON_SLOT_SCRIPT, 1, topicHashKey(topic), channel, msg)
			: redis.publish(channel, msg);
	}

	// The membership can have ended since Redis answered the write that this event
	// tells of. A worker that subscribed later does not know that it ended.
	// Transient changes are frequent and leave the check to that worker.
	async function publishEvent(topic, event, payload) {
		const msg = encodeEvent(topic, event, payload);
		if (!msg) return;
		const { key, incarnation } = payload;
		try {
			if (!incarnation || event === INTERNAL_EVENTS.LEAVE || (event === INTERNAL_EVENTS.FIELDS && !payload.revision)) return void await publishOnTopicSlot(topic, msg);
			const send = () => evalCached(redis, PUBLISH_MEMBER_SCRIPT, 1, pendingHashKey(topic), key,
				'"epoch":' + JSON.stringify(incarnation), eventChannel(topic), msg);
			if (await send() === -1) await writeAgain(topic, key, payload, send);
		} catch { /* best effort: the next heartbeat carries the data and durable fields */ }
	}

	// A stateful codec cannot be shared through the general publish bus.
	// Send only the locally owned entries to the topic's presence subscribers.
	// Never queue another tick behind an outstanding publish for the same room.
	const pendingHeartbeats = new Set();
	let relayFailureReported = false;
	async function relayHeartbeat(topic, data, joined) {
		if (pendingHeartbeats.has(topic)) return;
		pendingHeartbeats.add(topic);
		try {
			const results = await Promise.allSettled(heartbeatPublishes(topic, data, joined));
			const failure = results.find(result => result.status === 'rejected');
			if (failure) throw failure.reason;
			relayFailureReported = false;
		} catch (error) {
			if (!relayFailureReported && !destroyed) {
				relayFailureReported = true;
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.PRESENCE_HEARTBEAT_PUBLISH, {
					error, redact: [topic, eventChannel(topic)], attributes: { failed: 1, topics: 1 }
				});
			}
		} finally {
			pendingHeartbeats.delete(topic);
		}
	}

	function* heartbeatPublishes(topic, data, joined) {
		const event = INTERNAL_EVENTS.HEARTBEAT;
		const send = (msg) => publishOnTopicSlot(topic, msg);
		const head = JSON.stringify({ instanceId, topic, event }).slice(0, -1) + ',"payload":{';
		const separator = '},"joined":{';
		const overhead = Buffer.byteLength(head) + separator.length + 2;
		let fields = [];
		let stamps = [];
		let bytes = overhead;
		const envelope = () => head + fields.join(',') + separator + stamps.join(',') + '}}';
		// Split at member boundaries, counting UTF-8 bytes after JSON escaping.
		for (const key of Object.keys(data)) {
			const prefix = JSON.stringify(key) + ':';
			const field = prefix + JSON.stringify(data[key]);
			const stamp = prefix + joined[key];
			const size = Buffer.byteLength(field) + Buffer.byteLength(stamp);
			if (overhead + size > maxEnvelopeBytes) {
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.PRESENCE_ENVELOPE_OVERSIZED, {
					attributes: { event, bytes: overhead + size, maxEnvelopeBytes }
				});
				continue;
			}
			if (fields.length && bytes + size + 2 > maxEnvelopeBytes) {
				yield send(envelope());
				fields = [];
				stamps = [];
				bytes = overhead;
			}
			bytes += size + (fields.length ? 2 : 0);
			fields.push(field);
			stamps.push(stamp);
		}
		if (fields.length) yield send(envelope());
	}

	/**
	 * LEAVE_SCRIPT arguments after its keys. The script publishes the leave
	 * event itself when it removes the user's public row, so peers hear it
	 * even if this instance stops before the reply arrives.
	 */
	function leaveCommand(topic, key, data, owner, joined, incarnation, retire = false, heldOwner = '') {
		const keys = leaseEnabled
			? leaseKeys(topic, key)
			: [userHashKey(topic, key), topicHashKey(topic), pendingHashKey(topic)];
		const envelope = encodeEvent(topic, INTERNAL_EVENTS.LEAVE, { key, data, joined, incarnation });
		return [LEAVE_SCRIPT, keys.length, ...keys, owner, key, eventChannel(topic), envelope,
			retire ? '1' : '0', heldOwner, joined ?? '', presenceTtlMs];
	}

	// Advancing a full snapshot's revision floor also covers its durable fields.
	// An unstamped change during the read can be newer or merely delivered late.
	function mergeSnapshotFields(entry, fields, revision, observed) {
		if (!fields) return false;
		let reconcile = false;
		const clock = entry.relayClock;
		entry.fields ||= newFieldMap();
		for (const name of Object.keys(fields)) {
			if (transientFields.has(name)) continue;
			if (clock && Math.max(clock.floor, clock.fields.get(name) || 0) > revision) continue;
			if (observed && entry.fieldRevisions && entry.fieldRevisions[name] !== observed[name]) {
				if (!deepEqual(entry.fields[name], fields[name])) reconcile = true;
				continue;
			}
			entry.fields[name] = fields[name];
			if (entry.fieldRevisions) entry.fieldRevisions[name] = (entry.fieldRevisions[name] || 0) + 1;
		}
		entry.fieldsBytes = undefined;
		return reconcile;
	}

	async function undoJoin(ws, topic, key, reservation, write, platform) {
		const settled = expectRow(topic, key);
		try { await takeBackJoin(ws, topic, key, reservation, write, platform); }
		finally { settled(); }
	}

	/** Remove this reservation and clean up only membership still owned by it. */
	async function takeBackJoin(ws, topic, key, reservation, write, platform) {
		endRoster(reservation);
		const connTopics = wsTopics.get(ws);
		if (connTopics?.get(topic) === reservation) {
			connTopics.delete(topic);
			if (connTopics.size === 0) wsTopics.delete(ws);
			indexRemove(topic, key, ws);
			releaseParticipantTap(ws, topic);
			const counts = localCounts.get(topic);
			const remaining = (counts?.get(key) || 0) - 1;
			if (remaining > 0) counts.set(key, remaining);
			else {
				counts?.delete(key);
				localOwners.get(counts)?.delete(key);
			}
			if (counts?.size === 0) { localCounts.delete(topic); settleActiveTopic(topic); }
		}
		const currentCounts = localCounts.get(topic);
		const stillLocal = currentCounts?.has(key);
		const removeMembership = !stillLocal || ownerFor(currentCounts, key) !== reservation.owner;
		const topicData = localData.get(topic);
		if (!stillLocal && topicData) {
			topicData.delete(key);
			if (topicData.size === 0) localData.delete(topic);
		}
		const cached = topicData?.get(key);
		const cachedIdentity = cached?.data;
		const cachedLegacy = cached?.legacyData;
		// A read-only duplicate can outlive the last committed local tab.
		// Resolve its inherited membership only on failure, then recheck local
		// reservations before conditionally removing that exact Redis token.
		const leave = { topic, key, data: reservation.data, owner: reservation.owner, joined: reservation.joined, platform, fenceId: reservation.fenceId };
		if (!write && removeMembership) {
			const token = await redis.hget(userHashKey(topic, key), reservation.owner).catch(error => { repeatLater(leave, error); return null; });
			const latestCounts = localCounts.get(topic);
			if (token && (!latestCounts?.has(key) || ownerFor(latestCounts, key) !== reservation.owner)) write = { token };
		}
		if (write) {
			let observed;
			if (cached) {
				cached.fieldRevisions ||= newFieldMap();
				observed = { ...cached.fieldRevisions };
			}
			const rollbackKeys = leaseEnabled
				? leaseKeys(topic, key)
				: [userHashKey(topic, key), topicHashKey(topic), pendingHashKey(topic)];
			const result = await evalCached(redis, ROLLBACK_JOIN_SCRIPT, rollbackKeys.length,
				...rollbackKeys, reservation.owner, key,
				write.token, removeMembership ? '1' : '0', presenceTtlMs, ...announcement(topic, key)
			).catch(error => {
				if (removeMembership) repeatLater(leave, error);
				return null;
			});
			if (result?.[0]) {
				const restored = parseEntry(result[0], fieldNames.fromServer);
				const current = localData.get(topic)?.get(key);
				// A later relay or local join owns any cache it changed while the
				// compensation was in flight. Never replace that newer identity.
				if (restored && result[1] !== 1 && current && current === cached && current.data === cachedIdentity && current.legacyData === cachedLegacy && !deepEqual(current.data, restored.data)) {
					setLocalData(localData.get(topic), key, restored.data);
					const entry = localData.get(topic).get(key);
					entry.remoteIdentity = true;
					snapshotClock(entry, result[3], result[4]);
					if (mergeSnapshotFields(entry, restored.fields, result[4], observed)) subscriberCtx.reconcileFields(topic, key, entry);
					bufferDiff(topic, 'join', key, publicData(entry), platform);
				}
				// A read-only duplicate inherits the last tab's membership. Only
				// Redis knows which incarnation the rollback actually removed.
				const joined = result[5] ? Number(result[5]) : reservation.joined;
				if (restored && result[2] === 1) {
					const data = publicData(restored);
					localDeparture(topic, key, data, joined, platform, reservation.fenceId);
					await publishEvent(topic, INTERNAL_EVENTS.LEAVE, { key, data, joined, incarnation: result[3] || write.epoch });
				} else if (restored && result[1] === 1) {
					snapshotClock(restored, result[3], result[4]);
					restored.joined = joined;
					restored.authorityToken = result[6];
					if (applyOwnWrite(topic, key, restored) && result[7] !== 1) await publishEvent(topic, INTERNAL_EVENTS.UPDATED, identityPayload(key, restored));
				}
			}
		}
		if (!channelHeld(topic)) await unsubscribeFromTopic(topic);
	}

	/**
	 * Members whose row this worker is writing, with the field changes heard
	 * meanwhile: the row in the reply can be older than those.
	 * @type {Map<string, { writes: number, fields: Map<string, any> }>}
	 */
	const rowWrites = new Map();
	function expectRow(topic, key) {
		const id = fingerprint(topic, key);
		let record = rowWrites.get(id);
		if (!record) rowWrites.set(id, record = { writes: 0, fields: new Map() });
		record.writes++;
		return () => { if (!--record.writes) rowWrites.delete(id); };
	}
	function onFields(topic, payload) {
		const fields = rowWrites.size && rowWrites.get(fingerprint(topic, payload.key))?.fields;
		if (fields) for (const name of Object.keys(payload.durable)) fields.set(name, { ...payload, durable: { [name]: payload.durable[name] }, transient: EMPTY_FIELDS });
	}

	/**
	 * Take a row this worker wrote for a tab that has closed since. Another tab
	 * or worker can have written after it, so its number places it as if a peer
	 * had announced it.
	 * @returns {boolean} false once the member has left or was erased
	 */
	function applyOwnWrite(topic, key, entry) {
		if (!acceptMembership(topic, key, entry.joined)) return false;
		const held = heldMembers.get(topic)?.get(key), carried = held?.entry;
		subscriberCtx.receive(topic, INTERNAL_EVENTS.UPDATED, identityPayload(key, entry));
		for (const payload of rowWrites.get(fingerprint(topic, key))?.fields.values() ?? []) {
			if (payload.revision > entry.relayClock.identity) subscriberCtx.receive(topic, INTERNAL_EVENTS.FIELDS, payload);
		}
		// Nobody else presents a member whose hold this heartbeat still carries.
		if (carried) held.entry = entry;
		return true;
	}

	async function restoreIdentity(topic, key, newest, cached, platform) {
		const expected = cached.data;
		const legacy = cached.legacyData;
		const authority = cached.authorityToken;
		cached.fieldRevisions ||= newFieldMap();
		const revisions = { ...cached.fieldRevisions };
		const owner = ownerFor(localCounts.get(topic), key);
		if (!owner) return;
		const token = instanceId + ':' + (++joinSequence);
		const { relayClock, joined } = cached;
		const settled = expectRow(topic, key);
		try {
			const result = await evalCached(redis, RESTORE_IDENTITY_SCRIPT, 3,
				userHashKey(topic, key), topicHashKey(topic), pendingHashKey(topic),
				owner, key, JSON.stringify(expected), JSON.stringify(newest), wallEpoch(), presenceTtlMs, authority || '', token, preserveLease,
				...(relayClock && joined !== undefined ? [...announcement(topic, key), announcementTail(token, relayClock.incarnation, joined)] : [])
			);
			if (destroyed || !result?.[0]) return;
			const restored = parseEntry(result[0], fieldNames.fromServer);
			if (!restored) return;
			// Only the atomic Redis result belongs to this outgoing revision.
			// A local field may still be reconciling or belong to a newer write.
			restored.authorityToken = result[1];
			snapshotClock(restored, result[2], result[3]);
			restored.joined = cached.joined;
			const topicData = localData.get(topic);
			const current = topicData?.get(key);
			if (current === cached && current.data === expected && current.legacyData === legacy && current.authorityToken === authority) {
				setLocalData(topicData, key, restored.data);
				const entry = topicData.get(key);
				entry.authorityToken = result[1];
				snapshotClock(entry, result[2], result[3]);
				acceptIdentity(entry.fenceId ??= fingerprint(topic, key), result[2], result[3]);
				if (mergeSnapshotFields(entry, restored.fields, result[3], revisions)) subscriberCtx.reconcileFields(topic, key, entry);
				bufferDiff(topic, 'join', key, publicData(entry), platform);
			} else if (!applyOwnWrite(topic, key, restored)) return;
			if (result[4] !== 1) await publishEvent(topic, INTERNAL_EVENTS.UPDATED, identityPayload(key, restored));
		} catch { /* leave remains local if Redis is unavailable */ }
		finally { settled(); }
	}

	/**
	 * Drop the wire subscription only if this socket is not ALSO a
	 * sync-observer of the topic. A participant leaving must not evict a
	 * co-resident observer role (whose roster would then freeze); the observer
	 * is released on its own __presence: unsubscribe path or on socket close.
	 * Released, not revoked: a pending snapshot can still open the tap.
	 */
	function releaseParticipantTap(ws, topic) {
		if (!syncObservers.get(ws)?.has(topic)) releaseSubscription(ws, '__presence:' + topic);
	}

	function removeObserver(ws, topic) {
		const topics = syncObservers.get(ws);
		if (!topics?.delete(topic)) return;
		if (!topics.size) {
			syncObservers.delete(ws);
			topics.stop?.();
		}
		if (!wsTopics.get(ws)?.has(topic)) removeWsSubscription(ws, '__presence:' + topic);
		observerMemberships--;
		const left = syncCounts.get(topic) - 1;
		if (left) syncCounts.set(topic, left);
		else syncCounts.delete(topic);
		if (!destroyed && !channelHeld(topic)) return unsubscribeFromTopic(topic);
	}

	/** End the socket's observer role, including one still being admitted. */
	async function stopObserving(ws, topic) {
		await Promise.all([cancelSyncs(ws, topic), removeObserver(ws, topic)]);
	}

	async function leaveTopic(ws, platform, topic, admitted = null) {
		const connTopics = wsTopics.get(ws);
		// Peel one role at a time: a participant leave removes ONLY the participant
		// role (a co-resident sync-observer of the same topic survives, so its
		// roster does not freeze); an observer-only leave removes the observer role.
		const wasParticipant = !!(connTopics && connTopics.has(topic));
		if (wasParticipant) {
			const reservation = connTopics.get(topic);
			const { key, data, owner } = reservation;
			connTopics.delete(topic);
			if (connTopics.size === 0) wsTopics.delete(ws);
			indexRemove(topic, key, ws);

			// The Redis topic-level subscription is separately refcounted below
			// via syncCounts.
			releaseParticipantTap(ws, topic);

			const counts = localCounts.get(topic);
			if (counts) {
				const current = counts.get(key) || 0;
				if (current <= 1) {
					counts.delete(key);
					localOwners.get(counts)?.delete(key);
					const held = admitted ? undefined : heldMembers.get(topic)?.get(key);
					if (held) releaseHeld(topic, key);

					const topicData = localData.get(topic);
					const prevEntry = topicData?.get(key);
					const joined = prevEntry?.joined ?? reservation.joined;
					const incarnation = prevEntry?.relayClock?.incarnation;
					if (topicData) {
						topicData.delete(key);
						if (topicData.size === 0) localData.delete(topic);
					}

					let releaseChannel = false;
					if (counts.size === 0) {
						localCounts.delete(topic);
						settleActiveTopic(topic);
						releaseChannel = !channelHeld(topic);
					}

					// The removal is issued before the first await, so a close
					// cut short by a shutdown still reaches Redis; the channel
					// unsubscribe runs alongside it.
					let userGone = 0;
					let leaving = null;
					let release = null;
					try { release = guardBreaker(admitted ? null : b); } catch { /* breaker open */ }
					if (release !== null) {
						let command;
						try { command = leaveCommand(topic, key, data, owner, joined, incarnation, !admitted, held?.owner); } catch { release(); }
						if (command) {
							try {
								leaving = evalCached(redis, ...command);
							} catch (err) {
								admittedBreaker(b, admitted || release)?.failure(err);
							}
						}
					}
					const released = releaseChannel ? unsubscribeFromTopic(topic) : null;
					const leave = { topic, key, data, owner, joined, incarnation, heldOwner: held?.owner, platform, fenceId: prevEntry?.fenceId ?? reservation.fenceId };
					if (leaving) {
						try {
							userGone = await leaving;
							if (!admitted) admittedBreaker(b, release)?.success();
						} catch (err) {
							admittedBreaker(b, admitted || release)?.failure(err);
							repeatLater(leave, err);
						}
					} else repeatLater(leave);
					if (released) await released;

					// The reply of a join still under way is here before this one. One
					// that was never sent has left the membership of its hold.
					if (userGone === 1 || (userGone && prevEntry)) localDeparture(topic, key, data, joined ?? reservation.joined ?? held?.joined, platform, prevEntry?.fenceId ?? reservation.fenceId, userGone);
				} else {
					counts.set(key, current - 1);
					const topicData = localData.get(topic);
					if (topicData) {
						const newest = findOtherWsData(topic, key, ws);
						const cached = topicData.get(key);
						if (newest && cached && !cached.remoteIdentity && !deepEqual(newest, cached.data)) {
							await restoreIdentity(topic, key, newest, cached, platform);
						}
					}
				}
			}
		}

		if (!wasParticipant) await stopObserving(ws, topic);
	}

	/**
	 * Leave every topic a connection joined, and release its observer roles.
	 * @param {any} ws
	 * @param {any} platform
	 * @param {boolean} [graceful] - the connection closed without saying it
	 *   left (see holdsOnClose): a member it was the last local connection of
	 *   is held for `grace` ms instead of leaving now
	 * @param {boolean} [retireHolds] - whether a non-graceful leave retires
	 *   active grace leases across the cluster (true for explicit leave and
	 *   willful close, false for dropped-close dead-socket reaping)
	 */
	async function leaveAll(ws, platform, graceful = false, retireHolds = !graceful) {
		snapshots?.close(ws);
		joins?.close(ws);
		// Step 1: synchronous cleanup of all local state before any async
		// work. Prevents the heartbeat from refreshing dead entries and
		// lets concurrent join() calls detect the closed ws via wsTopics.
		const cancelled = cancelSyncs(ws);
		const connTopics = wsTopics.get(ws);
		wsTopics.delete(ws);
		if (connTopics) {
			for (const [topic, { key }] of connTopics) {
				indexRemove(topic, key, ws);
			}
		}

		const syncTopics = syncObservers.get(ws);
		syncObservers.delete(ws);
		syncTopics?.stop?.();

		if (connTopics) {
			for (const topic of connTopics.keys()) {
				removeWsSubscription(ws, '__presence:' + topic);
			}
		}
		if (syncTopics) {
			for (const topic of syncTopics) {
				removeWsSubscription(ws, '__presence:' + topic);
			}
		}

		/** @type {Array<{ topic: string, key: string, data: Record<string, any>, owner: string, entry: any, joined?: number, reservation: any, fenceId?: string, incarnation?: string, held?: any, needsUnsub: boolean }>} */
		const pendingLeaves = [];
		const pendingHolds = [];
		const pendingUpdatedRelays = [];
		const deferredRestores = [];

		if (connTopics) {
			for (const [topic, reservation] of connTopics) {
				const { key, data, committed, matchable, owner } = reservation;
				const counts = localCounts.get(topic);
				if (!counts) continue;

				const current = counts.get(key) || 0;
				if (current <= 1) {
					counts.delete(key);
					localOwners.get(counts)?.delete(key);

					// Only a committed membership under the user's own key is
					// held: a per-connection fallback key can never be taken
					// back, and an uncommitted join is undone by its own call.
					const hold = graceful && graceMs > 0 && committed === true && matchable === true && localData.get(topic)?.has(key) === true;
					const previous = retireHolds ? heldMembers.get(topic)?.get(key) : undefined;
					if (previous) releaseHeld(topic, key);
					const topicData = localData.get(topic);
					const entry = topicData?.get(key);
					if (topicData) {
						topicData.delete(key);
						if (topicData.size === 0) localData.delete(topic);
					}
					if (hold) {
						pendingHolds.push(holdMember(topic, key, data, entry, platform, owner));
					}

					// A hold keeps the topic active and its channel subscribed.
					let needsUnsub = false;
					if (counts.size === 0) {
						localCounts.delete(topic);
						settleActiveTopic(topic);
						if (!channelHeld(topic)) {
							needsUnsub = true;
						}
					}

					if (hold) continue;
					pendingLeaves.push({ topic, key, data, owner, entry, joined: entry?.joined ?? reservation.joined, reservation, fenceId: entry?.fenceId ?? reservation.fenceId, incarnation: entry?.relayClock?.incarnation, held: previous, needsUnsub });
				} else {
					counts.set(key, current - 1);
					const topicData = localData.get(topic);
					if (topicData) {
						const newest = findOtherWsData(topic, key, ws);
						const cached = topicData.get(key);
						if (newest && cached && !cached.remoteIdentity && !deepEqual(newest, cached.data)) {
							deferredRestores.push({ topic, key, newest, cached });
						}
					}
				}
			}
		}

		if (syncTopics) {
			for (const topic of syncTopics) {
				observerMemberships--;
				const count = (syncCounts.get(topic) || 1) - 1;
				if (count <= 0) {
					syncCounts.delete(topic);
				} else {
					syncCounts.set(topic, count);
				}
			}
		}

		for (const { topic, key, newest, cached } of deferredRestores) {
			pendingUpdatedRelays.push(restoreIdentity(topic, key, newest, cached, platform));
		}

		// Step 2: async Redis cleanup. Local state is already clean so the
		// heartbeat will not refresh any of these entries. The pipeline
		// batches all LEAVE_SCRIPT evals into a single round-trip; under
		// mass disconnect (1000+ connections) this avoids saturating the
		// Redis command queue. Each LEAVE_SCRIPT is now O(1) Redis-blocked
		// Lua time, so the total Redis-blocked time scales linearly with
		// N (the disconnect count), not with N x M (where M was the topic
		// hash size in the previous storage layout).
		//
		// The pipeline is issued before this function first awaits, and the
		// channel unsubscribes start alongside it rather than ahead of it: a
		// close hook during a graceful shutdown runs only up to its first
		// await before the process exits, and the removal is what must reach
		// Redis. Waiting on the unsubscribes first left every last-connection
		// entry behind until its field TTL. A shutdown closes every socket in
		// the same tick, so the pipeline also bypasses the client's shared
		// in-flight budget: queued behind the earlier closes, it would not be
		// written before the process exits. Each script publishes its own
		// leave event, so peers hear it without this instance reading replies.
		const commands = [];
		for (const { topic, key, data, owner, joined, incarnation, held } of pendingLeaves) {
			const [script, ...args] = leaveCommand(topic, key, data, owner, joined, incarnation, retireHolds, held?.owner);
			commands.push([evalCachedName(redis, script), ...args]);
		}
		const activeHolds = pendingHolds.filter((record) => heldMembers.get(record.topic)?.get(record.key) === record);
		for (const { topic, key, owner } of activeHolds) {
			commands.push([evalCachedName(redis, HOLD_MEMBERSHIP_SCRIPT), 4, ...leaseKeys(topic, key),
				owner, key, Math.ceil(graceMs), presenceTtlMs]);
		}

		let leaving = null;
		let admitted;
		if (commands.length > 0) {
			try { admitted = guardBreaker(b); } catch { /* breaker open */ }
			if (admitted) {
				try { leaving = execMultiSlotNow(redis, commands); }
				catch (err) { admittedBreaker(b, admitted)?.failure(err); }
			}
		}
		if (activeHolds.length > 0 && leaving) {
			const holdDone = leaving.then(() => {}, () => {});
			for (const record of activeHolds) record.holdDone = holdDone;
		}

		const unsubPromises = cancelled ? [cancelled] : [];
		for (const { needsUnsub, topic } of pendingLeaves) {
			if (needsUnsub) {
				unsubPromises.push(unsubscribeFromTopic(topic));
			}
		}

		let results, failure;
		if (leaving) {
			try {
				results = await leaving;
				const error = firstCommandError(results);
				if (error) admittedBreaker(b, admitted)?.failure(error);
				else admittedBreaker(b, admitted)?.success();
			} catch (err) {
				failure = err;
				admittedBreaker(b, admitted)?.failure(err);
			}
		}
		if (unsubPromises.length > 0) await Promise.all(unsubPromises);

		// Local leave diffs only where Redis confirmed the user is completely
		// gone, the same condition under which the script told the peers. If
		// Redis gave no answer, the user may still be present elsewhere, and a
		// heartbeat asks again.
		for (let i = 0; i < pendingLeaves.length; i++) {
			const { topic, key, data, owner, entry, joined, reservation, fenceId, incarnation, held } = pendingLeaves[i];
			if (!results || results[i][0]) {
				repeatLater({ topic, key, data, owner, joined: joined ?? reservation.joined, incarnation, heldOwner: held?.owner, platform, fenceId: fenceId ?? reservation.fenceId }, results?.[i][0] ?? failure);
				continue;
			}
			const gone = results[i][1];
			if (gone === 1 || (gone && entry)) localDeparture(topic, key, data, joined ?? reservation.joined ?? held?.joined, platform, fenceId ?? reservation.fenceId, gone);
		}
		if (pendingUpdatedRelays.length > 0) await Promise.all(pendingUpdatedRelays);

		if (syncTopics) {
			const syncUnsubPromises = [];
			for (const topic of syncTopics) {
				if (!channelHeld(topic)) {
					syncUnsubPromises.push(unsubscribeFromTopic(topic));
				}
			}
			if (syncUnsubPromises.length > 0) await Promise.all(syncUnsubPromises);
		}
	}

	// Throw helper for "ws closed during async gap" paths inside join(). All
	// five callsites need the same metric label and the same typed error;
	// inlining a helper avoids drift between them and keeps each callsite
	// single-line.
	function throwWsClosed(topic, cancelAdmission) {
		cancelAdmission();
		mJoinsAborted?.inc({ topic: mt(topic), reason: 'ws_closed' });
		throw new WsClosedError('presence.join', topic);
	}

	// Per-instance consistency auditor: a slow, unref'd, seam-jittered background
	// check that this instance's local member-count map and local reverse index
	// track the same distinct-user set per topic. Both are mutated in the same
	// synchronous frame on join, leave, and rollback, so a mismatch is a genuine
	// bookkeeping divergence (the local DATA map is deliberately NOT compared - a
	// join defers its data commit past the count increment, so count > data is a
	// legitimate in-flight transient, not a divergence). It NEVER runs on the hot
	// path (join / leave / sync / heartbeat pay nothing); the only cost is the
	// bookkeeping they already do. Default on (5000ms); set
	// `consistencyAuditIntervalMs: 0` to disable entirely (no timer scheduled). A
	// desync logs + increments the assertion counter (the soft tier); only one
	// that PERSISTS across two consecutive audits of the same window escalates to
	// the hard tier (a deferred process restart), so a healthy or transient state
	// is never killed. At scale, when an instance tracks more topics than the
	// per-tick window, the round-robin window rotates and the persistence gate only
	// completes once the whole population fits one window - escalation is strictly
	// harder at scale, never a false kill.
	const consistencyAuditIntervalMs = Number.isFinite(options.consistencyAuditIntervalMs)
		? options.consistencyAuditIntervalMs
		: 5000;
	let consistencyAuditor = null;
	if (consistencyAuditIntervalMs > 0) {
		consistencyAuditor = createConsistencyAuditor({
			snapshot: ({ offset, limit }) => buildPresenceAuditSnapshot({ localCounts, topicKeyCount, offset, limit }),
			assert,
			fatal,
			predicates: [checkRedisPresenceLocalIndex],
			hardCategories: ['redis.presence.local-index-desync'],
			intervalMs: consistencyAuditIntervalMs
		});
		consistencyAuditor.start();
	}

	// Redis returns JSON trees. Copy shared projections iteratively so a
	// socket can mutate its own roster and deeply nested legacy data does
	// not overflow the call stack.
	function copyRosterData(data) {
		const copy = Array.isArray(data) ? [...data] : { ...data };
		let pending;
		let current = copy;
		do {
			for (const field of Object.keys(current)) {
				const value = current[field];
				if (value === null || typeof value !== 'object') continue;
				const child = Array.isArray(value) ? [...value] : { ...value };
				current[field] = child;
				(pending ??= []).push(child);
			}
			current = pending?.pop();
		} while (current);
		return copy;
	}

	/**
	 * @param {Map<string, any>} entries - the rows of a read
	 * @param {boolean} shared - whether another reader has the same rows
	 * @param {OpenRoster} [roster] - what was heard since that read started
	 * @param {string} [key] - a member whose row was written after that read
	 * @param {any} [written] - that row, or null for none
	 */
	function rosterState(topic, entries, shared, roster, key, written) {
		const state = Object.create(null);
		const changes = roster?.changes;
		if (roster?.rows) { entries = roster.rows; shared = true; written = undefined; }
		for (const [userKey, entry] of entries) {
			const row = written !== undefined && userKey === key ? written : entry;
			if (row === null) continue;
			const data = publicData(row);
			state[userKey] = shared ? copyRosterData(data) : data;
		}
		if (written && !entries.has(key)) state[key] = copyRosterData(publicData(written));
		if (!changes?.size) return state;
		const members = localData.get(topic);
		for (const [userKey, { op, data, fields }] of changes) {
			if (op === 'leave') delete state[userKey];
			else if (op === 'join' && roster.gaps === gaps) {
				// As in a diff, a member of this worker has its newest data here.
				const local = members?.get(userKey);
				state[userKey] = copyRosterData(local ? publicData(local) : { ...data, ...fields });
			} else if (state[userKey]) {
				// The member can have been erased without this worker hearing of it.
				// Only the row shows that it is there. After a gap this is also
				// true of a join, and the recovered roster brings it.
				state[userKey] = copyRosterData({ ...state[userKey], ...fields });
			}
		}
		return state;
	}

	// Check the real topic even for a request addressed to the tap. A
	// grant-only check runs this policy without opening either role.
	async function checkObserver(ws, topic, platform, check) {
		if (typeof platform?.checkSubscribe !== 'function') return 'FORBIDDEN';
		let denial;
		try { denial = await platform.checkSubscribe(ws, topic, check); } catch { return 'FORBIDDEN'; }
		if (denial === false) return 'FORBIDDEN';
		if (denial) return denial;
	}

	/**
	 * Run the grant check in the adapter's pending lane for the room. If the
	 * room is revoked during the check, the lane also takes back a membership
	 * that the application's subscribe hook granted in the meantime.
	 */
	async function authorizeObserver(ws, topic, platform, check) {
		let denial = 'FORBIDDEN';
		await pendingSubscribe(ws, topic, async () => {
			denial = await checkObserver(ws, topic, platform, check);
			// The check can allow a room this socket has not subscribed to.
			// That opens the tap and never grants the room itself.
			return !denial && hasWsSubscription(ws, topic);
		});
		return denial;
	}

	/**
	 * Losing the room or the tap ends the request, even when the application
	 * exports no unsubscribe hook or runs it late: the adapter cancels the
	 * tap's pending lane in either case.
	 *
	 * A tap subscribe needs a denial on cancellation. Otherwise the adapter
	 * can install the tap itself after the hook returns. Public sync resolves void.
	 * @param {boolean} [limited] - a client's request, subject to `snapshotRateLimit`
	 * @returns {Promise<string | undefined>}
	 */
	async function syncRoster(ws, topic, platform, limited = false) {
		// Bound a name from the wire before anything reads or keeps it.
		if (limited && (topic.length === 0 || topic.length > MAX_WIRE_TOPIC_UNITS)) return 'INVALID_TOPIC';
		if (typeof topic !== 'string' || topic.startsWith('__') || !isFramableTopic(topic)) return;
		if (destroyed || clearing) return 'FORBIDDEN';
		// Slow grant checks count against the same limit as pending reads.
		if (observerMemberships + pendingSyncs >= MAX_PRESENCE_SYNC_OBSERVERS) return 'RATE_LIMITED';
		const wait = limited ? snapshots?.request(ws, topic) : undefined;
		if (wait === false) return 'RATE_LIMITED';
		startHeartbeat();
		let denial = 'FORBIDDEN', passed = limited && !wait;
		await pendingSubscribe(ws, '__presence:' + topic, async lane => {
			const request = {
				topic, ended: false, admission: null, read: null,
				get cancelled() { return this.ended || lane.cancelled(); }
			};
			let requests = syncing.get(ws);
			if (!requests) syncing.set(ws, requests = new Set());
			requests.add(request);
			pendingSyncs++;
			try {
				if (wait && !(passed = await wait)) return false;
				denial = await openTap(ws, topic, platform, request);
				if (denial && limited && await joinedMeanwhile(ws, topic) && !request.cancelled) denial = undefined;
			} finally {
				const released = request.cancelled ? cancelSync(ws, request) : finishSync(ws, request);
				if (released) await released;
			}
			return !denial;
		}, { inHook: !limited });
		if (denial && passed) snapshots?.unserved(ws, topic);
		return denial;
	}

	/**
	 * A page can ask while its own join still runs, which is before it holds the
	 * room. The join sends the list as well. Refusing the request would take the
	 * tap away from the join, and the page would hear of no change any more.
	 */
	async function joinedMeanwhile(ws, topic) {
		const running = wsTopics.get(ws)?.get(topic)?.join.running;
		if (running === undefined) return false;
		try { await running; } catch { return false; }
		return wsTopics.get(ws)?.get(topic)?.committed === true && holdsMemberTap(ws, topic);
	}

	/**
	 * A page of 0.5 asks before it subscribes, and the adapter keeps a refused
	 * request until then. Out here it keeps the topic and not the whole frame.
	 */
	function answerSnapshotRequest(ws, topic, platform) {
		return afterServerGrant(ws, topic, () => syncRoster(ws, topic, platform, true), '__presence:' + topic);
	}

	/** @returns {Promise<string | undefined>} the refusal, or nothing once the roster is sent */
	async function openTap(ws, topic, platform, request) {
		const presenceTopic = '__presence:' + topic, check = observerLane(presenceTopic);
		const denial = await authorizeObserver(ws, topic, platform, check);
		if (denial) return denial;
		if (request.cancelled) return 'FORBIDDEN';
		const admission = guardBreaker(b);
		if (request.cancelled) { admission(); return 'FORBIDDEN'; }
		request.admission = admission;
		pendingObservers.set(topic, (pendingObservers.get(topic) || 0) + 1);
		let state;
		try {
			await subscribeToTopic(topic, platform, request);
			if (request.cancelled) return 'FORBIDDEN';
			request.read = beginRoster(topic, request);
			const { entries, shared } = await request.read;
			if (request.cancelled) return 'FORBIDDEN';
			state = rosterState(topic, entries, shared, endRoster(request));
			admittedBreaker(b, admission)?.success();
		} catch (err) {
			endRoster(request);
			if (request.cancelled) return 'FORBIDDEN';
			admittedBreaker(b, admission)?.failure(err);
			throw err;
		}

		// A breaker transition can synchronously close the connection
		// or stop the tracker when the read succeeds.
		if (request.cancelled) return 'FORBIDDEN';
		const observing = syncObservers.get(ws)?.has(topic);
		// Let through because join() has put it on the channel: it gets the list and
		// stays a member. An observer would keep the channel, and with it the list,
		// after it has been taken out of the room.
		const member = check.tapOnly && !hasWsSubscription(ws, topic);
		if (member && !hasWsSubscription(ws, presenceTopic)) return 'FORBIDDEN';
		try {
			if (!addWsSubscription(ws, presenceTopic)) return 'RATE_LIMITED';
			if (!observing && !member) {
				let topics = syncObservers.get(ws);
				if (!topics) {
					syncObservers.set(ws, topics = new Set());
					// The role ends with the tap, also when the server takes it away
					// or the app exports no unsubscribe hook. A record left behind
					// would keep the channel open and a later leave from releasing
					// the tap.
					topics.stop = observeSubscriptionRemovals(ws, removed => {
						if (removed?.startsWith('__presence:')) void removeObserver(ws, removed.slice('__presence:'.length))?.catch(() => {});
					});
				}
				topics.add(topic);
				observerMemberships++;
				syncCounts.set(topic, (syncCounts.get(topic) || 0) + 1);
			}
			emitTo(ws, presenceTopic, 'state', state, platform);
			if (request.cancelled) return 'FORBIDDEN';
		} catch {
			if (!observing && !member) removeObserver(ws, topic);
			return 'FORBIDDEN';
		}
	}

	function holdsMemberTap(ws, topic) {
		try { return typeof ws.isSubscribed !== 'function' || ws.isSubscribed('__presence:' + topic); }
		catch { return true; }
	}

	/**
	 * A member whose topic was taken away and granted again before its leave ran
	 * is still in the roster, but the adapter closed its presence channel with
	 * the topic. Open the channel again and send what the member missed.
	 */
	async function reopenMemberTap(ws, topic, reservation, platform) {
		const presenceTopic = '__presence:' + topic;
		if (!addWsSubscription(ws, presenceTopic)) return leaveTopic(ws, platform, topic);
		await pendingSubscribe(ws, presenceTopic, () => true);
		let roster;
		try {
			roster = await withBreaker(b, () => beginRoster(topic, reservation));
		} catch (err) {
			endRoster(reservation);
			await leaveTopic(ws, platform, topic);
			throw err;
		}
		const changes = endRoster(reservation);
		if (wsTopics.get(ws)?.get(topic) !== reservation) return;
		const state = rosterState(topic, roster.entries, roster.shared, changes);
		try {
			emitTo(ws, presenceTopic, 'state', state, platform);
		} catch {
			// WebSocket closed before send
		}
	}

	/** Another join of a connection that is in the room already, or on its way into it. */
	async function rejoin(ws, topic, member, platform) {
		if (!member.committed) member.repeated = true;
		else if (!holdsMemberTap(ws, topic)) return reopenMemberTap(ws, topic, member, platform);
		return member.join.running;
	}

	/**
	 * Run a join in the adapter's pending lane for its roster tap, so that an
	 * unsubscribe is noticed before the tap is there. An older snapshot request
	 * can also be refused meanwhile, and the adapter then takes back a tap that
	 * no other attempt holds or has confirmed.
	 *
	 * A second call for a join that is still running shares its result, or it
	 * would report a member that the first one then takes back.
	 */
	async function joinTopic(ws, topic, platform, early = null) {
		if (typeof topic !== 'string') throw new TypeError('Topic must be a string');
		if (!isFramableTopic(topic)) throw new TypeError('Topic must not contain quotes, backslashes, control characters, or unpaired surrogates');
		// The adapter can account for a derived tap longer than 256 units
		// only when its base topic is within the wire subscription limit.
		// Refuse before exposing a transient roster entry to another worker.
		if (topic.startsWith('__')) return;
		if (topic.length > MAX_WIRE_TOPIC_UNITS) {
			mJoinsAborted?.inc({ topic: mt(topic), reason: 'subscription_refused' });
			return;
		}
		startHeartbeat();
		const member = wsTopics.get(ws)?.get(topic);
		if (member) return rejoin(ws, topic, member, platform);
		/** @type {{ running: Promise<void> | undefined }} */
		const join = { running: undefined };
		join.running = runJoin(ws, topic, platform, join, early);
		try { await join.running; } finally { join.running = undefined; }
	}

	async function runJoin(ws, topic, platform, join, early) {
		let ran = false;
		await pendingSubscribe(ws, '__presence:' + topic, async (lane) => {
			ran = true;
			await joinRoom(ws, topic, platform, join, lane, early);
			return wsTopics.get(ws)?.has(topic) === true;
		});
		// The adapter runs nothing for a closed socket or one at its limit of
		// pending subscribes.
		if (!ran) await joinRoom(ws, topic, platform, join, undefined, early);
	}

	async function joinRoom(ws, topic, platform, join, lane, early, attempt = 0) {
			let connTopics = wsTopics.get(ws);
			// A second call shares the result of the join that is still running.
			// After an erasure that can be a call made while this one started over.
			const member = connTopics?.get(topic);
			if (member) return rejoin(ws, topic, member, platform);
			if (connTopics && connTopics.size >= maxTopicsPerConnection) return;

			const selected = select(ws.getUserData());
			// A roster entry is a plain object; anything else would be stored as the
			// user's data and skipped by every read-back. Thrown before any state
			// is staged and before the breaker guard, as the in-memory plugin does.
			if (!selected || typeof selected !== 'object' || Array.isArray(selected)) {
				throw new TypeError(`redis presence: select() must return a plain object, got ${selected === null ? 'null' : Array.isArray(selected) ? 'array' : typeof selected}`);
			}
			const projection = typeof selected.toJSON === 'function' ? selected : withoutReservedNames(selected);
			let serializedData;
			try { serializedData = JSON.stringify(projection); } catch {
				throw new Error('redis presence: select() must return JSON-serializable data');
			}
			// A later tab can leave after the caller has reused the projection.
			// Keep the same snapshot for restoration and the original join.
			if (!serializedData || serializedData[0] !== '{') {
				throw new TypeError('redis presence: select() must serialize to a plain object');
			}
			// The relayed join and the read-back from Redis both drop reserved
			// top-level names, so strip them after toJSON() runs: otherwise this
			// instance's peers would see an entry that every other instance drops.
			const parsedData = JSON.parse(serializedData);
			const data = withoutReservedNames(parsedData);
			if (data !== parsedData) serializedData = JSON.stringify(data);
			// The key is part of every roster object's wire shape, so it must be
			// resolved from the selected data rather than the raw connection data.
			// A default-dropped email/session/ip therefore falls back to an anonymous connection key
			// instead of leaking as the roster property name. An explicit select is
			// the deliberate opt-in path for a non-secret custom key.
			const selectedKey = resolveSelectedKey(data);
			if (selectedKey === null) warnMissingKey(ws);
			const key = selectedKey ?? (connectionKeyPrefix + (++connCounter));
			const presenceTopic = '__presence:' + topic;
			if (atSubscriptionCap(ws, presenceTopic)) {
				mJoinsAborted?.inc({ topic: mt(topic), reason: 'rate_limited' });
				return;
			}

			// A refused join cannot evict an existing participant or hold. When
			// probing, its eviction writes share this one admission with the join.
			const cancelAdmission = guardBreaker(b);
			if (!connTopics) {
				const reuse = localCounts.get(topic)?.has(key) ? undefined : heldMembers.get(topic)?.get(key);
				evictHeldForSlot(cancelAdmission, reuse);
				if (wsTopics.size >= maxConnections) {
					const oldest = wsTopics.keys().next().value;
					// Each leave releases the local reservation and queues its Redis
					// write synchronously. An independent observer role is preserved.
					for (const oldTopic of [...wsTopics.get(oldest).keys()]) {
						void leaveTopic(oldest, platform, oldTopic, cancelAdmission).catch(() => {});
					}
				}
			}
			// Reserve this connection independently of concurrent joins.
			const existingCounts = localCounts.get(topic);
			if (!existingCounts && localCounts.size >= MAX_PRESENCE_TOPICS) {
				cancelAdmission();
				throw new Error(`presence: local topic count exceeded ${MAX_PRESENCE_TOPICS} on this instance`);
			}
			const prevCount = existingCounts ? (existingCounts.get(key) || 0) : 0;
			let joinWrite = null;

			// Stage local state for dedup and refcounting only.
			// localData and activeTopics are deferred until the join is
			// fully committed so the heartbeat cannot write a ghost entry
			// to Redis during any async gap.
			if (!connTopics) {
				if (wsTopics.size >= MAX_PRESENCE_WS) {
					cancelAdmission();
					throw new Error(
						`presence: local ws count exceeded ${MAX_PRESENCE_WS} on this instance`
					);
				}
				connTopics = new Map();
				wsTopics.set(ws, connTopics);
			}
			let counts = existingCounts;
			if (!counts) {
				counts = new Map();
				localCounts.set(topic, counts);
			}
			// Only a key read from the key field names the same user on the next
			// connection; a per-connection fallback key is never held.
			const matchable = selectedKey !== null;
			const owner = reserveOwner(counts, key);
			const reservation = { key, data, committed: false, matchable, owner, join, early };
			connTopics.set(topic, reservation);
			indexAdd(topic, key, ws);
			counts.set(key, prevCount + 1);

			try {
				// Redis 7.4+ feature gate (HEXPIRE). Probe once, cache. Throwing
				// here treats version mismatch as a join failure - same shape
				// as any other startup-time misconfiguration.
				await ensureRedis74();
			} catch (err) {
				admittedBreaker(b, cancelAdmission)?.failure(err);
				await undoJoin(ws, topic, key, reservation, joinWrite, platform);
				throw err;
			}

			try {
				await subscribeToTopic(topic, platform);
			} catch (err) {
				admittedBreaker(b, cancelAdmission)?.failure(err);
				await undoJoin(ws, topic, key, reservation, joinWrite, platform);
				throw err;
			}

			// ws closed during `await ensureRedis74` or `await subscribeToTopic`.
			// The close hook already ran leaveAll, which swept localCounts /
			// wsTopics for this ws, but its unsubscribe found no channel yet when
			// this join was the topic's only holder; drop the channel this join
			// subscribed. Throw so the caller sees the abort instead of a silent
			// success.
			if (wsTopics.get(ws)?.get(topic) !== reservation) {
				if (!channelHeld(topic)) await unsubscribeFromTopic(topic);
				throwWsClosed(topic, cancelAdmission);
			}

			try { ws.getBufferedAmount(); } catch {
				await undoJoin(ws, topic, key, reservation, joinWrite, platform);
				throwWsClosed(topic, cancelAdmission);
			}

			let isNewUser = false;
			let identityChanged = false;
			let authorityToken;
			let reservedIdentity = false;
			const currentEntry = localData.get(topic)?.get(key);

			/** Reserve this membership in Redis. Resolves the entry it found there. */
			const reserveMembership = async () => {
				// Identity writes are ordered across instances by their stamps, so
				// they read the exact wall clock: cached clocks on two instances can
				// be about a second apart, and a later join would lose to an earlier one.
				const ts = wallEpoch();
				joinWrite = { token: instanceId + ':' + (++joinSequence) };
				const reply = await evalCached(redis,
					JOIN_SCRIPT, 3,
					userHashKey(topic, key), topicHashKey(topic), pendingHashKey(topic),
					owner, key, '', ts, presenceTtlMs, joinWrite.token, preserveLease, receiptField(key)
				);
				joinWrite.version = reply[3];
				joinWrite.epoch = reply[4];
				joinWrite.revision = reply[6];
				joinWrite.fallback = !reply[2] && reply[5] === 1;
				// A refused join shows the row that won. A roster read shared with
				// an earlier caller can be older than that row.
				if (!reply[2] && reply[1]) joinWrite.found = reply[1];
				reservation.joined = Number(reply[7]);
				if (reply[8]) {
					const after = Number(reply[8]);
					reservation.after = after;
					reservation.fenceId ??= fingerprint(topic, key);
					const prior = erasures.get(reservation.fenceId);
					if (!prior || prior.stamp < after) {
						hgetallInflight.delete(topicHashKey(topic));
						omitErased(topic, key);
					}
				}
				if (prevCount === 0) isNewUser = reply[0] === 1;
				reservedIdentity = reply[2] === 1;
				identityChanged = reservedIdentity && prevCount > 0;
				// Compare with the public entry when a local tab did not already
				// establish that this identity is new.
				if (!reservedIdentity || (prevCount === 0 ? isNewUser : !currentEntry?.legacyData)) return;
				let previous;
				try { previous = JSON.parse(reply[1]); } catch { /* replace malformed data */ }
				identityChanged = !previous || !deepEqual(previous.data, data);
			};

			// The membership is gone although the join still wants it: an erasure
			// ran between its write and its commit. Start over as a new one.
			const joinAgain = async () => {
				await undoJoin(ws, topic, key, reservation, joinWrite, platform);
				if (destroyed) { cancelAdmission(); return; }
				try { ws.getBufferedAmount(); } catch { throwWsClosed(topic, cancelAdmission); }
				if (attempt >= 3) {
					const err = new Error('presence join expired before identity commit');
					admittedBreaker(b, cancelAdmission)?.failure(err);
					throw err;
				}
				cancelAdmission();
				return joinRoom(ws, topic, platform, join, lane, reservation.early, attempt + 1);
			};

			let entries, shared;
			try {
				let roster;
				// The roster holds committed members only, so it does not wait for
				// the reservation: the read goes out right behind it. What happens
				// from here on is noted, as with every open roster.
				const reserveAndRead = () => inOneWrite(redis, () => {
					const reserved = reserveMembership();
					roster = beginRoster(topic, reservation);
					roster.catch(() => { /* awaited below */ });
					return reserved;
				});
				if (prevCount === 0) {
					await reserveAndRead();
					if (wsTopics.get(ws)?.get(topic) !== reservation) {
						// ws closed during the eval. Roll back our Redis write so
						// the per-user hash entry does not linger past TTL, then
						// surface the abort to the caller.
						await undoJoin(ws, topic, key, reservation, joinWrite, platform);
						throwWsClosed(topic, cancelAdmission);
					}
				} else if (!currentEntry || currentEntry.legacyData || (currentEntry.serializedIdentity !== serializedData && !deepEqual(currentEntry.data, data))) {
					// Defer cache changes and notifications until the authoritative
					// read-back commits, just as on a first local join.
					await reserveAndRead();
				} else {
					// Another tab of the same identity writes nothing. Its row can
					// be gone after an erasure whose leave has not arrived yet, so
					// check it in the round trip that reads the roster.
					reservation.joined = currentEntry.joined;
					const member = userHashKey(topic, key);
					roster = beginRoster(topic, reservation);
					roster.catch(() => { /* awaited below */ });
					const present = await (usesReplicaReads(redis)
						? evalCached(redis, "return redis.call('HGET', KEYS[1], ARGV[1])", 1, member, owner)
						: redis.hget(member, owner));
					if (!present) {
						endRoster(reservation);
						hgetallInflight.delete(topicHashKey(topic));
						if (wsTopics.get(ws)?.get(topic) !== reservation) {
							await undoJoin(ws, topic, key, reservation, joinWrite, platform);
							throwWsClosed(topic, cancelAdmission);
						}
						await reserveAndRead();
					}
				}
				({ entries, shared } = await roster);
			} catch (err) {
				if (err instanceof WsClosedError) throw err;
				admittedBreaker(b, cancelAdmission)?.failure(err);
				await undoJoin(ws, topic, key, reservation, joinWrite, platform);
				throw err;
			}

			// The adapter can refuse membership without closing the connection.
			if (wsTopics.get(ws)?.get(topic) !== reservation) {
				await undoJoin(ws, topic, key, reservation, joinWrite, platform);
				throwWsClosed(topic, cancelAdmission);
			}
			const observed = hasWsSubscription(ws, presenceTopic);
			let subscribed = false;
			try { subscribed = addWsSubscription(ws, presenceTopic); } catch { /* subscription refused */ }
			// The client gave up the roster while the join was running. Its updates
			// stay off until the next snapshot request; the membership stands.
			if (subscribed && !observed && lane?.cancelled()) releaseSubscription(ws, presenceTopic);
			if (!subscribed) {
				let closed = wsTopics.get(ws)?.get(topic) !== reservation;
				try { ws.getBufferedAmount(); } catch { closed = true; }
				const rateLimited = !closed && atSubscriptionCap(ws, presenceTopic);
				await undoJoin(ws, topic, key, reservation, joinWrite, platform);
				if (closed) throwWsClosed(topic, cancelAdmission);
				cancelAdmission();
				mJoinsAborted?.inc({ topic: mt(topic), reason: rateLimited ? 'rate_limited' : 'subscription_refused' });
				return;
			}

			// If ws closed after subscribe, leave() already handled
			// local cleanup and leave events. Just clean the Redis state.
			if (wsTopics.get(ws)?.get(topic) !== reservation) {
				await undoJoin(ws, topic, key, reservation, joinWrite, platform);
				throwWsClosed(topic, cancelAdmission);
			}

			let expired = false, announced = false;
			// The row of this member once it is committed, null when it is unreadable.
			let written;
			if (reservedIdentity || joinWrite?.fallback) {
				try {
					const event = [...announcement(topic, key), announcementTail(joinWrite.token, joinWrite.epoch, reservation.joined, reservation.after)];
					const finalize = () => evalCached(redis, FINALIZE_JOIN_SCRIPT, 3,
						userHashKey(topic, key), topicHashKey(topic), pendingHashKey(topic), owner, key,
						joinWrite.token, joinWrite.epoch, joinWrite.version, serializedData, wallEpoch(), presenceTtlMs, preserveLease, ...event);
					// Finalization is idempotent. A lost reply must be reconciled
					// before compensating; rollback never undoes a committed value.
					let current;
					try { current = await finalize(); } catch { current = await finalize(); }
					if (!current?.[0]) {
						expired = true;
					} else {
						// Another worker can have written the row since this join found it
						// missing or with the same identity.
						if (current[5] === 1) identityChanged = true;
						isNewUser = current[1] === 1;
						announced = current[6] === 1;
						authorityToken = current[2];
						joinWrite.epoch = current[3];
						joinWrite.revision = current[4];
						written = parseEntry(current[0], fieldNames.fromServer) ?? null;
					}
				} catch (err) {
					admittedBreaker(b, cancelAdmission)?.failure(err);
					await undoJoin(ws, topic, key, reservation, joinWrite, platform);
					throw err;
				}
			}
			if (wsTopics.get(ws)?.get(topic) !== reservation) {
				await undoJoin(ws, topic, key, reservation, joinWrite, platform);
				throwWsClosed(topic, cancelAdmission);
			}
			if (expired) return joinAgain();
			try { ws.getBufferedAmount(); } catch {
				await undoJoin(ws, topic, key, reservation, joinWrite, platform);
				throwWsClosed(topic, cancelAdmission);
			}
			if (leaseEnabled && matchable && (prevCount === 0 || !localData.get(topic)?.has(key))) {
				const held = heldMembers.get(topic)?.get(key);
				if (held?.holdDone) {
					await held.holdDone;
					if (wsTopics.get(ws)?.get(topic) !== reservation) {
						await undoJoin(ws, topic, key, reservation, joinWrite, platform);
						throwWsClosed(topic, cancelAdmission);
					}
					try { ws.getBufferedAmount(); } catch {
						await undoJoin(ws, topic, key, reservation, joinWrite, platform);
						throwWsClosed(topic, cancelAdmission);
					}
				}
				const priorOwner = heldMembers.get(topic)?.get(key)?.owner || '';
				try {
					const resumed = await evalCached(redis, RESUME_MEMBERSHIP_SCRIPT, 4, ...leaseKeys(topic, key), owner, key, priorOwner);
					expired = resumed !== 1;
					// Redis has ended the hold, also when this join is given up below.
					if (!expired && priorOwner && heldMembers.get(topic)?.get(key)?.owner === priorOwner) {
						releaseHeld(topic, key);
						settleActiveTopic(topic);
					}
				} catch (err) {
					admittedBreaker(b, cancelAdmission)?.failure(err);
					await undoJoin(ws, topic, key, reservation, joinWrite, platform);
					throw err;
				}
				if (wsTopics.get(ws)?.get(topic) !== reservation) {
					await undoJoin(ws, topic, key, reservation, joinWrite, platform);
					throwWsClosed(topic, cancelAdmission);
				}
				if (expired) return joinAgain();
				try { ws.getBufferedAmount(); } catch {
					await undoJoin(ws, topic, key, reservation, joinWrite, platform);
					throwWsClosed(topic, cancelAdmission);
				}
			}
			if (reservation.erased >= reservation.joined) return joinAgain();
			admittedBreaker(b, cancelAdmission)?.success();

			// Commit localData and activeTopics now that the join is
			// fully committed. The heartbeat reads from these, so they
			// must not be visible during any of the async gaps above.
			let topicData = localData.get(topic);
			if (!topicData) {
				topicData = new Map();
				localData.set(topic, topicData);
			}
			// Another tab of this identity wrote nothing. What this worker heard of
			// the member since the read began is newer than the row.
			const { roster: opened } = reservation;
			const stored = joinWrite?.found
				? parseEntry(joinWrite.found, fieldNames.fromServer)
				: written !== undefined ? written : (joinWrite ? entries : opened.rows ?? entries).get(key);
			let committed = topicData.get(key);
			if (reservation.after === undefined) reservation.fenceId ??= fingerprint(topic, key);
			const localErasure = reservation.after === undefined ? erasures.get(reservation.fenceId) : undefined;
			const erasedBefore = reservation.after ?? (localErasure && localErasure.until > monotonicNow() && reservation.joined > localErasure.stamp ? localErasure.stamp : undefined);
			if (committed !== undefined && erasedBefore !== undefined && !(committed.joined > erasedBefore)) {
				topicData.delete(key);
				committed = undefined;
			}
			const overtaken = !joinWrite && committed !== undefined && opened.changes.has(key);
			const newerIdentity = overtaken || (joinWrite?.epoch && committed?.relayClock?.incarnation === joinWrite.epoch && committed.relayClock.identity > joinWrite.revision);
			const matchesSelection = newerIdentity ? deepEqual(committed.data, data) : !stored || deepEqual(stored.data, data);
			if (!newerIdentity && (!matchesSelection || committed?.serializedIdentity !== serializedData)) {
				setLocalData(topicData, key, stored ? stored.data : data);
				committed = topicData.get(key);
			}
			if (newerIdentity) {
				isNewUser = false;
				identityChanged = false;
			} else if (authorityToken !== undefined) committed.authorityToken = authorityToken;
			// Either of the two memberships can be the later one.
			if (joinWrite?.epoch && committed.relayClock && committed.relayClock.incarnation !== joinWrite.epoch) confirmLater(topic, key);
			snapshotClock(committed, joinWrite?.epoch, joinWrite?.revision);
			if (matchesSelection) {
				// join already encoded this selection for its eager JSON check.
				// Reuse it for the next local join's identity equality guard.
				committed.serializedIdentity = serializedData;
				if (reservedIdentity && !newerIdentity) {
					committed.remoteIdentity = false;
					delete committed.legacyData;
				}
			} else {
				committed.remoteIdentity = true;
			}
			if (!overtaken) mergeSnapshotFields(committed, stored?.fields, joinWrite?.revision);
			committed.joined = reservation.joined;
			committed.gaps = opened.gaps;
			reservation.fenceId ??= fingerprint(topic, key);
			committed.fenceId = reservation.fenceId;
			acceptMembership(topic, key, committed.joined, false, false, reservation.fenceId, committed.relayClock?.incarnation);
			reservation.committed = true;
			activeTopics.add(topic);
			if (reservation.after !== undefined) {
				// Its leave can still be on the way here, behind this join.
				// Retire any older local tab now and keep the erasure recorded
				// so delayed leaves and heartbeats cannot replace this join.
				committed.after = Math.max(committed.after ?? 0, reservation.after);
				if (observeErasure(topic, key, reservation.after)) identityChanged = !isNewUser;
			} else {
				const localErasure = erasures.get(reservation.fenceId);
				if (localErasure && localErasure.until > monotonicNow() && committed.joined > localErasure.stamp) {
					committed.after = Math.max(committed.after ?? 0, localErasure.stamp);
				}
			}

			// Buffer join only after the operation is fully committed.
			// Prevents orphaned diffs when snapshot or subscribe fails - the
			// compensating leave inside undoJoin would collapse with this
			// join in the buffer anyway, but skipping the buffer entirely
			// keeps the cross-instance pubsub clean.
			let publishing;
			// A join that found the row in place tells nobody, so the announcement
			// of that row is still news here, also after this tab has left.
			if (isNewUser || identityChanged) acceptIdentity(reservation.fenceId, committed.relayClock?.incarnation, committed.relayClock?.identity);
			if (isNewUser) {
				mJoins?.inc({ topic: mt(topic) });
				bufferDiff(topic, 'join', key, data, platform);
				if (!announced) publishing = publishEvent(topic, INTERNAL_EVENTS.JOIN, { ...identityPayload(key, topicData.get(key)), erased: reservation.after });
			} else if (identityChanged) {
				const current = publicData(topicData.get(key));
				bufferDiff(topic, 'join', key, current, platform);
				if (!announced) publishing = publishEvent(topic, INTERNAL_EVENTS.UPDATED, { ...identityPayload(key, topicData.get(key)), erased: reservation.after });
			} else if (joinWrite && opened.gaps !== gaps) {
				// The row can hold a change whose announcement fell into the gap, or
				// one that the recovered roster was read too early to contain.
				bufferDiff(topic, 'join', key, publicData(topicData.get(key)), platform);
			}
			// What other workers told of this user before this join was committed
			// applies unless this one is newer.
			for (const { event, payload } of reservation.heard?.values() ?? []) {
				if (payload.incarnation !== committed.relayClock?.incarnation || !(payload.revision <= committed.relayClock.identity)) subscriberCtx.receive(topic, event, payload);
			}
			if (publishing) await publishing;

			// Send current snapshot to this connection. Flat `{[key]: data}`
			// shape mirrors the adapter's bundled presence plugin so a single
			// client decoder handles both implementations.
			const roster = endRoster(reservation);
			if (wsTopics.get(ws)?.get(topic) !== reservation) return;
			if (reservation.repeated && !holdsMemberTap(ws, topic)) return reopenMemberTap(ws, topic, reservation, platform);
			if (!hasWsSubscription(ws, presenceTopic)) return;
			const state = rosterState(topic, entries, shared, roster, key, written);
			const own = localData.get(topic)?.get(key);
			if (own) state[key] = copyRosterData(publicData(own));
			try {
				emitTo(ws, '__presence:' + topic, 'state', state, platform);
			} catch {
				// WebSocket closed before send
			}
	}

	/**
	 * Join, and hand the fields that arrived meanwhile to the member it became. Until
	 * it has landed, update() collects them: on the turn that the join waits for, then
	 * on its reservation. They end with either.
	 * @param {any} ws
	 * @param {string} topic
	 * @param {any} platform
	 * @param {Record<string, any>} [turn] - the turn of the client's join, waited for or still waiting
	 */
	async function joinWithFields(ws, topic, platform, turn) {
		const before = wsTopics.get(ws)?.get(topic);
		const early = turn?.early;
		if (early) turn.early = undefined;
		try {
			await joinTopic(ws, topic, platform, early);
		} finally {
			const member = wsTopics.get(ws)?.get(topic);
			if (member !== before && member?.committed) {
				const { early } = member;
				member.early = undefined;
				if (early) tracker.update(ws, topic, early.fields, platform).catch(() => { /* surfaced via breaker */ });
			}
		}
	}

	/**
	 * Join for a client's subscribe. Each join sends the whole roster, writes to
	 * Redis and tells every instance, and so does the leave, so a client that
	 * leaves and joins in turn waits its cooldown out before Redis is asked.
	 * Leaving the topic, losing it or closing the socket cancels the wait, and
	 * then nobody hears of that join. A subscribe whose join did not happen is
	 * refused, because the topic would be held without a place in the roster.
	 * @param {any} ws
	 * @param {string} topic
	 * @param {any} platform
	 * @param {string} [wireTopic] - the name the connection holds the topic under
	 * @returns {Promise<string | undefined>} the reason the subscribe is refused
	 */
	async function joinFromClient(ws, topic, platform, wireTopic = topic) {
		const connTopics = wsTopics.get(ws);
		const member = connTopics?.get(topic);
		// These joins do nothing, so they cost nothing.
		const idle = topic.startsWith('__') || (member ? !member.committed || holdsMemberTap(ws, topic) : connTopics?.size >= maxTopicsPerConnection);
		const admitted = idle || !joins || takeTurn(joins, ws, topic, wireTopic);
		const turn = admitted === true ? undefined : joins.waiting(ws, topic);
		if (admitted !== true && !await admitted) return 'RATE_LIMITED';
		try {
			await joinWithFields(ws, topic, platform, turn);
		} catch (err) {
			// The connection gave the topic back, or closed, while the join waited
			// for Redis. Nothing was joined, and the adapter would log a rejected
			// hook as an error, once for each such subscribe.
			if (!(err instanceof WsClosedError)) throw err;
			return 'RATE_LIMITED';
		}
	}

	/** @type {RedisPresenceTracker} */
	const tracker = {
		join(ws, topic, platform) {
			// Server code can join while the client's own join still waits.
			return joinWithFields(ws, topic, platform, joins?.waiting(ws, topic));
		},

		releaseHeld(topic, key) {
			if (typeof key !== 'string') return false;
			const held = heldMembers.get(topic)?.get(key);
			if (!held) return false;
			// expireHeld drops the local hold and issues the Redis write before its first await.
			void expireHeld(held, true).catch(() => {});
			return true;
		},

		async leave(ws, platform, topic) {
			if (topic !== undefined) {
				joins?.cancel(ws, topic);
				return leaveTopic(ws, platform, topic);
			}
			return leaveAll(ws, platform);
		},

		/** Emit the current roster for `topic` to one socket. */
		async sync(ws, topic, platform) {
			await syncRoster(ws, topic, platform);
		},

		async update(ws, topic, fields, platform, fromClient = false) {
			if (topic.startsWith('__')) return;
			if (!fields || typeof fields !== 'object' || Array.isArray(fields)) return;
			// A client frame is cut down to the listed names before anything reads
			// a value. With no allowlist it returns without touching the fields at
			// all, so an unlisted getter or toJSON never runs.
			let effective = fields;
			if (fromClient) {
				if (!fieldNames.listsClientFields) return;
				effective = newFieldMap();
				let accepted = false;
				for (const k of Object.keys(fields)) {
					if (!fieldNames.fromClient(k)) continue;
					effective[k] = fields[k];
					accepted = true;
				}
				if (!accepted) return;
			}
			// Resolve the user this connection represents on the topic from local
			// state. A connection that is not present is a silent no-op - presence
			// is best-effort. The update applies to the user (per dedup key), so any
			// of a multi-tab user's connections may set it. A join that waits, for its
			// turn or for Redis, collects them, but one of a user who is present lets
			// them through unless it has some already.
			const connEntry = wsTopics.get(ws)?.get(topic);
			const key = connEntry?.key;
			const member = connEntry && localData.get(topic)?.get(key);
			const join = connEntry ? (connEntry.early || (connEntry.early === null && !member) ? connEntry : undefined) : joins?.waiting(ws, topic);
			const entry = join ? (join.early ??= { fields: null, fieldsBytes: 0 }) : member;
			if (!entry) return;
			let inputJSON;
			try {
				inputJSON = JSON.stringify(effective);
				if (inputJSON[0] !== '{') return;
				if (inputJSON.length > safeFieldsChars && Buffer.byteLength(inputJSON) > maxFieldsBytes) return;
			} catch { return; }
			if (!entry.fields) entry.fields = newFieldMap();
			// Per-field change detection against this instance's field view. Only
			// fields whose value actually changed are merged and broadcast (the
			// field-level delta). Durable and transient changes are split: durable
			// is persisted to Redis so a cross-instance state read includes it;
			// transient is relay-only and never persisted.
			/** @type {Record<string, any> | null} */
			let changedDurable = null;
			/** @type {Record<string, any> | null} */
			let changedTransient = null;
			let totalBytes = entry.fieldsBytes;
			if (totalBytes === undefined) {
				totalBytes = 0;
				try {
					for (const k of Object.keys(entry.fields)) {
						totalBytes += Buffer.byteLength(JSON.stringify(k)) + 2 + fieldValueBytes(entry.fields[k]);
					}
				} catch { return; }
			}
			let any = false;
			let snapshot;
			try {
				for (const k of Object.keys(effective)) {
					let v = effective[k];
					// Detach nested values before comparing, buffering or caching.
					// Use the checked encoding so toJSON sees its property name once.
					if (v !== null && (typeof v === 'object' || typeof v === 'function')) {
						snapshot ??= JSON.parse(inputJSON);
						if (!Object.hasOwn(snapshot, k)) continue;
						v = snapshot[k];
					} else if (v === undefined || typeof v === 'symbol') continue;
					else if (typeof v === 'number' && !Number.isFinite(v)) v = null;
					// The server rule: the allowlist when there is one, otherwise no
					// identity and no credential, personal-data or transport name. A
					// client frame has already been cut down to listed names, which
					// this passes. The relay and the read-back apply the same rule.
					if (!fieldNames.fromServer(k)) {
						if (warnReservedField) warnReservedField(k);
						continue;
					}
					if (!deepEqual(entry.fields[k], v)) {
						totalBytes += fieldValueBytes(v);
						if (Object.prototype.hasOwnProperty.call(entry.fields, k)) totalBytes -= fieldValueBytes(entry.fields[k]);
						else totalBytes += Buffer.byteLength(JSON.stringify(k)) + 2;
						if (transientFields.has(k)) (changedTransient ??= newFieldMap())[k] = v;
						else (changedDurable ??= newFieldMap())[k] = v;
						any = true;
					}
				}
			} catch { return; }
			if (!any || (snapshot && exceedsDepth(snapshot, MAX_PROJECTION_DEPTH))) return;
			let changed = changedDurable && changedTransient ? { ...changedDurable, ...changedTransient } : (changedDurable || changedTransient);

			if (totalBytes > (join ? maxEarlyFieldsBytes : maxTotalFieldsBytes)) return;
			const clock = entry.relayClock;
			// Several local edits can arrive before the first write settles.
			// Keep their common starting value and only the latest candidate.
			const names = clock && changedDurable && Object.keys(changedDurable);
			if (names) {
				const writes = clock.writes ??= new Map();
				for (const name of names) {
					const prior = writes.get(name);
					// A stored edit may have reached us between two local ones.
					const seen = clock.fields.get(name) ?? clock.floor;
					const before = prior?.seen === seen ? prior.before : entry.fields[name];
					writes.set(name, { before, seen, patch: changedDurable });
				}
			}
			for (const k of Object.keys(changed)) {
				entry.fields[k] = changed[k];
				if (entry.fieldRevisions) entry.fieldRevisions[k] = (entry.fieldRevisions[k] || 0) + 1;
			}
			entry.fieldsBytes = totalBytes;
			if (join) return;

			// Normally the local diff is queued immediately. During recovery
			// let Redis reject writes from erased tabs before they can affect
			// a replacement. A committed write may outlive its reply window.
			const waitForWrite = changedDurable && restoring.has(topic);
			if (waitForWrite) markChanged(topic, key, changedDurable);
			else bufferUpdate(topic, key, changed, platform);

			// Persist durable fields to the per-topic hash value so a cross-instance
			// state read (HGETALL) reconstructs them. Best-effort under the breaker:
			// the field still relays + buffers locally if the write is skipped, and
			// the next heartbeat retries fields whose write went unanswered.
			let revision, durableConfirmed = false, announced = false;
			if (changedDurable) {
				let retry = false, ended = false, release = null;
				try { release = guardBreaker(b); } catch { retry = true; }
				if (release !== null) {
					let patch;
					try { patch = JSON.stringify(changedDurable); } catch { patch = null; }
					if (!patch) release();
					else {
						try {
							const ts = wallEpoch();
							const keys = clock ? [topicHashKey(topic), pendingHashKey(topic)] : [topicHashKey(topic)];
							const event = clock ? updateAnnouncement(topic, key, patch, clock, entry.joined) : [];
							const write = () => evalCached(redis,
								UPDATE_SCRIPT, keys.length, ...keys,
								key, patch, ts, presenceTtlMs, preserveLease, clock?.incarnation ?? '', ...event
							);
							let result = await write();
							admittedBreaker(b, release)?.success();
							if (result === -1) {
								result = await writeAgain(topic, key, { incarnation: clock.incarnation, joined: entry.joined }, write);
								ended = result === -1;
							}
							durableConfirmed = result > 0;
							announced = durableConfirmed && event.length > 0;
							if (clock && result > 0) {
								revision = result;
								const current = localData.get(topic)?.get(key);
								if (current?.relayClock === clock) {
									const behind = settleDurable(current, changedDurable, revision);
									if (behind && !waitForWrite) bufferUpdate(topic, key, behind, platform);
									if (waitForWrite) for (const name of Object.keys(changedDurable)) if ((clock.fields.get(name) ?? clock.floor) > revision) {
										delete changedDurable[name];
										delete changed[name];
									}
								}
							}
						} catch (err) {
							admittedBreaker(b, release)?.failure(err);
							retry = !isRefusal(err);
						}
					}
				}
				if (names) {
					for (const name of names) {
						const write = clock.writes.get(name);
						if (write?.patch === changedDurable) {
							if (retry) {
								write.retry = clock.dirty = true;
								write.value = changedDurable[name];
								write.patch = null;
							} else clock.writes.delete(name);
						} else if (write && durableConfirmed && revision > write.seen) {
							write.before = changedDurable[name];
							write.seen = revision;
						}
					}
				}
				if (ended) {
					// The tab goes on in the membership that took the place of this one.
					const current = localData.get(topic)?.get(key)?.relayClock;
					if (current && current.incarnation !== clock.incarnation && wsTopics.get(ws)?.get(topic) === connEntry) await tracker.update(ws, topic, changed, platform);
					return;
				}
			}

			// Relay to other instances (durable + transient) so their local
			// subscribers see the same field-level update. The receiving instance
			// buffers it as an `updates` diff entry and, if it also presents the
			// user, merges the durable value into its own field view.
			// A stored change is told also when its tab closed meanwhile, unless
			// the member has left or was erased. Transient fields end with the tab.
			if (wsTopics.get(ws)?.get(topic) !== connEntry) {
				if (!revision || !acceptMembership(topic, key, entry.joined)) return;
				changed = changedDurable;
				changedTransient = null;
			}
			if (waitForWrite) {
				if (!Object.keys(changed).length) return;
				bufferUpdate(topic, key, changed, platform);
				const reader = restoring.get(topic);
				if (changedDurable && !durableConfirmed && reader) {
					rememberUnconfirmed(topic, key, changedDurable, reader);
				}
			}
			if (announced) {
				// Transient fields go out on their own: they can end while the
				// write is on its way.
				if (!changedTransient) return;
				changedDurable = null;
				revision = undefined;
			}
			const payload = { key, durable: changedDurable || EMPTY_FIELDS, transient: changedTransient || EMPTY_FIELDS };
			if (clock) payload.incarnation = clock.incarnation;
			if (entry.joined !== undefined) payload.joined = entry.joined;
			if (revision) payload.revision = revision;
			await publishEvent(topic, INTERNAL_EVENTS.FIELDS, payload);
		},

		async list(topic) {
			// Direct HGETALL on the per-topic hash. Staleness is enforced by
			// Redis HPEXPIRE per field, so we no longer need a Lua-side
			// timestamp filter. The mock-redis prunes expired fields at read
			// time to mirror this; real Redis 7.4+ expires them by background
			// task and HGETALL never returns them.
			await ensureRedis74();
			const all = await withBreaker(b, () => redis.hgetall(topicHashKey(topic)));
			const result = [];
			// publicData(), not entry.data: the identity plus the durable update()
			// fields, minus transient - the value the `state` snapshot sends, so an
			// SSR render and the client's first snapshot agree. The read-back is the
			// snapshot's, with the same field rule. Every call parses the hash
			// afresh, so nothing returned is shared; only an entry rebuilt with a
			// null prototype is copied, so the caller always gets ordinary objects.
			for (const [, entry] of parseEntries(all, fieldNames.fromServer)) {
				const data = publicData(entry);
				result.push(Object.getPrototypeOf(data) === null ? { ...data } : data);
			}
			return result;
		},

		async count(topic) {
			// The live fields of the per-topic hash, counted on the server; one
			// userKey per live user is the storage invariant. Not HLEN: it
			// also counts expired fields Redis has not reclaimed yet.
			await ensureRedis74();
			return Number(await withBreaker(b, () => evalCached(redis, COUNT_SCRIPT, 1, topicHashKey(topic))));
		},

		metrics() {
			let totalOnline = 0;
			for (const [, counts] of localCounts) {
				totalOnline += counts.size;
			}
			return {
				totalOnline,
				heartbeatLatencyMs: lastHeartbeatLatency,
				staleCleanedTotal
			};
		},

		/**
		 * Live state of the self-preservation guard for dead sockets: whether
		 * the hold is active, since when (epoch ms), and how many dead
		 * sockets it is currently holding from eviction. Always inactive when
		 * the guard is disabled. Synchronous - safe to poll from a health
		 * endpoint or render as a degraded banner source.
		 */
		selfPreservation() {
			return {
				enabled: selfPreservation !== null,
				active: spActive,
				since: spActive ? spSince : null,
				held: spHeld.size
			};
		},

		flushDiffs() {
			flushPendingDiffs();
		},

		/**
		 * Right-to-erasure (`live.forget`): remove a user from every presence topic
		 * across the cluster. Scans `presence:user:{*}:{userId}` (the per-user hash
		 * carries the userKey OUTSIDE the {topic} tag), adds the topics this worker
		 * presents the user on, and for each one atomically deletes the whole
		 * per-user hash (every instance's entry, not just this one) and the roster
		 * field, records the erasure for the roster lifetime and publishes a leave.
		 * A retry finds the topic through that record and announces the leave again
		 * without counting another removal.
		 *
		 * Matches when the configured `keyField` makes the presence key equal the
		 * userId (the default `id` case); a custom key that is not the userId is
		 * not addressable here. A tenant matches only `@t/<tenantId>/` topics;
		 * null matches only topics outside the tenant namespace.
		 * Every worker drops its local memberships from before the erasure, on the
		 * leave or, when it missed that, on its next heartbeat. A join that follows
		 * the erasure is a new membership and is left alone.
		 *
		 * @param {string | null} tenantId
		 * @param {string} userId
		 * @returns {Promise<number>} topics the user was removed from
		 */
		async purgeUser(tenantId, userId) {
			if (!isTenantId(tenantId)) {
				throw new TypeError('redis presence: purgeUser tenant id must be null or 1-64 characters of [a-zA-Z0-9_.:-]');
			}
			if (typeof userId !== 'string' || userId.length === 0) return 0;
			// Both SCAN patterns escape the entire suffix, including the user id.
			if (userId.includes('\0')) throw new TypeError('redis presence: purgeUser user id must not contain NUL');
			const presenceKey = escapeSelectedKey(userId);
			const receipt = receiptField(presenceKey);
			const prefix = client.key('presence:user:{');
			const leasePrefix = client.key('presence:grace:{');
			const pendingPrefix = client.key('presence:pending:{');
			const topicPrefix = client.key('presence:topic:{');
			// 0.5 named its rosters without the hash tag. They expire by themselves,
			// but not while a server of 0.5 runs.
			const oldPrefix = client.key('presence:topic:');
			const oldTopics = [];
			const suffix = '}:' + presenceKey;
			const incompleteErasure = (removed, cause) => Object.assign(
				operationError('ERASURE_INCOMPLETE', 'redis presence: purgeUser could not confirm complete erasure'),
				{ cause: withoutCommandData(cause), erasureIncomplete: true, removed }
			);
			let keys;
			try {
				keys = await withBreaker(b, async () => {
					// The public row can survive a refused HDEL even when every
					// private membership key was deleted. Search both kinds of
					// roster so a retry can find the row on any worker.
					const rosters = await scanKeys(redis, escapeScanLiteral(client.key('presence:')) + '[pt]*:*');
					const scanned = await scanKeys(redis, escapeScanLiteral(prefix) + '*' + escapeScanLiteral(suffix));
					const leaseScanKeys = await scanKeys(redis, escapeScanLiteral(leasePrefix) + '*' + escapeScanLiteral(suffix));
					const seen = new Set(scanned);
					for (const lk of leaseScanKeys) {
						if (!lk.startsWith(leasePrefix) || !lk.endsWith(suffix)) continue;
						const topic = lk.slice(leasePrefix.length, lk.length - suffix.length);
						if (!topicInTenant(tenantId, topic)) continue;
						const member = userHashKey(topic, presenceKey);
						seen.add(member);
					}
					// SCAN sees primary state. A lagging replica cannot confirm
					// absence, so route these probes through EVAL when needed.
					const probe = usesReplicaReads(redis) ? evalCachedName(redis, "return redis.call('HGET', KEYS[1], ARGV[1])") : null;
					for (let start = 0; start < rosters.length; start += 128) {
						const reads = [], members = [];
						for (const key of rosters.slice(start, start + 128)) {
							const head = key.startsWith(topicPrefix) && key.endsWith('}') ? topicPrefix : pendingPrefix;
							if (head === pendingPrefix && key.startsWith(oldPrefix)) {
								const topic = key.slice(oldPrefix.length);
								if (topicInTenant(tenantId, topic)) oldTopics.push(topic);
								continue;
							}
							if (!key.startsWith(head) || !key.endsWith('}')) continue;
							const topic = key.slice(head.length, -1);
							if (!topicInTenant(tenantId, topic)) continue;
							const member = userHashKey(topic, presenceKey);
							if (seen.has(member)) continue;
							for (const field of head === pendingPrefix ? [presenceKey, receipt] : [presenceKey]) {
								reads.push(probe ? [probe, 1, key, field] : ['hget', key, field]);
								members.push(member);
							}
						}
						const replies = await execMultiSlot(redis, reads);
						const error = firstCommandError(replies);
						if (error) throw error;
						if (replies?.length !== reads.length) throw new Error('redis presence: missing erasure scan replies');
						for (let i = 0; i < replies.length; i++) {
							if (replies[i][1] !== null) seen.add(members[i]);
						}
					}
					return seen;
				});
			} catch (err) {
				throw incompleteErasure(0, err);
			}
			// This worker can still present the user where Redis has no trace left,
			// after a missed leave or lost rows.
			for (const local of [localCounts, heldMembers]) {
				for (const [topic, members] of local) {
					if (members.has(presenceKey) && topicInTenant(tenantId, topic)) keys.add(userHashKey(topic, presenceKey));
				}
			}
			for (const { topic, key } of unansweredLeaves.values()) {
				if (key === presenceKey && topicInTenant(tenantId, topic)) keys.add(userHashKey(topic, presenceKey));
			}
			let n = 0;
			let firstFailure;
			for (let start = 0; start < oldTopics.length; start += 128) {
				const page = oldTopics.slice(start, start + 128);
				try {
					const replies = await withBreaker(b, () => execMultiSlot(redis, page.flatMap(topic => [
						['hdel', oldPrefix + topic, userId],
						['unlink', client.key('presence:user:' + topic + ':' + userId)]
					])));
					for (let i = 0; i < replies.length; i += 2) if (replies[i]?.[1] === 1) n++;
					// A key of the application can look like one of 0.5.
					const error = firstCommandError(replies.filter(reply => !reply?.[0]?.message?.startsWith('WRONGTYPE')));
					if (error) throw error;
				} catch (err) { firstFailure ??= { cause: err }; }
			}
			for (const k of keys) {
				if (!k.startsWith(prefix) || !k.endsWith(suffix)) continue;
				const topic = k.slice(prefix.length, k.length - suffix.length);
				if (!topicInTenant(tenantId, topic)) continue;
				// Redis fills in the stamp between the two halves. Floor above
				// any local joined stamp so a local-only purge after row loss or
				// a clock step-back still retires every local membership.
				let floor = wallEpoch();
				const localJoined = localData.get(topic)?.get(presenceKey)?.joined;
				if (localJoined !== undefined && localJoined > floor) floor = localJoined;
				const heldJoined = heldMembers.get(topic)?.get(presenceKey)?.joined;
				if (heldJoined !== undefined && heldJoined > floor) floor = heldJoined;
				for (const ws of socketsFor(topic, presenceKey) ?? []) {
					const socketJoined = wsTopics.get(ws)?.get(topic)?.joined;
					if (socketJoined !== undefined && socketJoined > floor) floor = socketJoined;
				}
				const leave = encodeEvent(topic, INTERNAL_EVENTS.LEAVE, { key: presenceKey, data: null, erased: Number.MAX_SAFE_INTEGER });
				const cutAt = leave.lastIndexOf(String(Number.MAX_SAFE_INTEGER));
				let outcome;
				try {
					await withBreaker(b, async () => {
						outcome = await evalCached(redis, ERASE_MEMBER_SCRIPT, 4, ...leaseKeys(topic, presenceKey),
							presenceKey, receipt, floor, presenceTtlMs, eventChannel(topic),
							leave.slice(0, Math.max(0, cutAt)), leave.slice(cutAt + String(Number.MAX_SAFE_INTEGER).length));
						if (outcome[2]) throw new Error(outcome[2]);
					});
					if (!leave) throw new Error('redis presence: erasure leave exceeds maxEnvelopeBytes');
				} catch (err) {
					firstFailure ??= { cause: err };
					if (err?.code === 'CIRCUIT_BROKEN') break;
				}
				// A refused delete leaves a row behind and is not counted.
				if (!outcome || outcome[1] === -1) {
					hgetallInflight.delete(topicHashKey(topic));
					continue;
				}
				if (outcome[1] === 1) n++;
				// Our subscriber ignores its own messages.
				applyErasure(topic, presenceKey, Number(outcome[0]));
			}
			if (firstFailure) throw incompleteErasure(n, firstFailure.cause);
			return n;
		},

		async clear() {
			clearing++;
			snapshots?.clear();
			joins?.clear();
			try {
				const releases = [];
				for (const ws of syncing.keys()) {
					const released = cancelSyncs(ws);
					if (released) releases.push(released);
				}
				if (releases.length) await Promise.all(releases);
				restoring.clear();
				await withBreaker(b, () => scanAndUnlink(redis, escapeScanLiteral(client.key('presence:')) + '*'));
				hgetallInflight.clear();
				restoring.clear();
				erasures.clear();
				erasureCounts.clear();
				recentMemberships.clear();
				channelSince.clear();

				for (const [ws, connTopics] of wsTopics) {
					for (const topic of connTopics.keys()) {
						removeWsSubscription(ws, '__presence:' + topic);
					}
				}
				for (const [ws, topics] of syncObservers) {
					topics.stop?.();
					for (const topic of topics) {
						removeWsSubscription(ws, '__presence:' + topic);
					}
				}

				await subscriberCtx.unsubscribeAllChannels();
			} finally {
				clearing--;
			}

			wsTopics.clear();
			localCounts.clear();
			localData.clear();
			releaseAllHeld();
			clearIndex();
			activeTopics.clear();
			syncObservers.clear();
			observerMemberships = 0;
			syncCounts.clear();
			disposeDiffBuffer();
			spHeld.clear();
			spActive = false;
		},

		destroy() {
			stopDashboard();
			stopOnlineMetric?.();
			refreshTopics.stop();
			destroyed = true;
			snapshots?.clear();
			joins?.clear();
			for (const ws of syncing.keys()) cancelSyncs(ws);
			for (const topics of syncObservers.values()) topics.stop?.();
			hgetallInflight.clear();
			restoring.clear();
			erasures.clear();
			erasureCounts.clear();
			recentMemberships.clear();
			channelSince.clear();
			heartbeatTick.stop();
			if (heartbeatTimer !== null) {
				clearIntervalTimer(heartbeatTimer);
				heartbeatTimer = null;
			}
			if (consistencyAuditor) consistencyAuditor.stop();
			releaseAllHeld();
			subscriberCtx.dispose();
			disposeDiffBuffer();
		},

		// Internal: the per-instance consistency auditor (null when disabled via
		// `consistencyAuditIntervalMs: 0`). Exposed for tests to drive a single
		// audit pass deterministically against live state; not part of the public
		// contract.
		_consistencyAuditor: consistencyAuditor,

		// The subscribe hook joins a roster; it never decides an application
		// topic. Marked as a side effect so that re-exporting it, which is the
		// documented wiring, does not make the adapter believe the app took
		// over the topic decision and disarm the server-grant gate. It still
		// refuses a `__presence:` subscribe it cannot authorize.
		hooks: markSideEffectHooks({
			async subscribe(ws, topic, { platform, authorizationOnly, wireTopic }) {
				if (topic.startsWith('__presence:')) {
					const realTopic = topic.slice('__presence:'.length);
					// A name presence never tracks has no roster to observe;
					// refuse it before authorizing rather than landing the tap.
					if (realTopic.length === 0 || realTopic.startsWith('__') || !isFramableTopic(realTopic)) return 'INVALID_TOPIC';
					if (authorizationOnly) return checkObserver(ws, realTopic, platform, { requireGrant: true });
					// Return the denial: the adapter treats anything that is
					// not `false` or a string as ALLOW, so swallowing it would
					// withhold the roster while still subscribing the socket
					// to the tap channel and feeding it every later diff.
					return await syncRoster(ws, realTopic, platform, true);
				}
				if (!authorizationOnly) return joinFromClient(ws, topic, platform, wireTopic);
			},
			message(ws, { data, msg, platform }) {
				let env = msg && typeof msg === 'object' ? msg : null;
				if (!env && data && typeof data === 'object' && !(data instanceof ArrayBuffer) && !ArrayBuffer.isView(data)) env = data;
				if (!env) {
					try { env = JSON.parse(new TextDecoder().decode(data)); } catch { return; }
				}
				// The client store asks for the roster on every open, because a
				// tab that joined through an RPC saw no diff while it was away.
				if (env && env.type === 'presence-snapshot' && typeof env.topic === 'string') {
					// It asks once, so it waits for a platform.subscribe that still runs.
					// Never in sync(): a subscribe hook may call that for its own topic.
					answerSnapshotRequest(ws, env.topic, platform).catch(() => { /* surfaced via breaker */ });
					return true;
				}
				if (env && env.type === 'presence-update' && typeof env.topic === 'string' && env.fields && typeof env.fields === 'object') {
					// Client-pushed field update (mirrors the in-memory presence
					// plugin). `update` takes only the names clientUpdateFields lists,
					// self-gates on membership and field shape, then splits
					// durable/transient and relays the change cross-instance.
					tracker.update(ws, env.topic, env.fields, platform, true).catch(() => { /* surfaced via breaker */ });
					return true;
				}
			},
			async unsubscribe(ws, topic, { platform }) {
				if (topic.startsWith('__presence:')) {
					await stopObserving(ws, topic.slice('__presence:'.length));
					return;
				}
				if (topic.startsWith('__')) return;
				// The adapter released the `__presence:` tap together with the
				// room. The observer role ends with it, or a snapshot still in
				// flight would install the tap again.
				const observing = hasWsSubscription(ws, '__presence:' + topic) ? undefined : stopObserving(ws, topic);
				await tracker.leave(ws, platform, topic);
				await observing;
			},
			async close(ws, context) {
				await leaveAll(ws, context.platform, holdsOnClose(context));
			}
		}, ['subscribe'], { observerCheck: true })
	};

	const stopDashboard = registerClusterHealth('presence', () => ({
		backend: 'redis', ...tracker.metrics(),
		topics: activeTopics.size, selfPreservation: spActive,
		heldConnections: spHeld.size
	}));
	return tracker;
}
