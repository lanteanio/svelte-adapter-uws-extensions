/**
 * Presence tracker context assembler.
 *
 * Builds the per-createPresence state and helpers that the tracker nucleus closes
 * over: the resolved option config, the public-view projection, the wire codec and
 * its emit/emitTo, the Redis client handle + the 7.4 feature probe, the metric
 * handles, the participant-state collections (wsTopics/localCounts/localData/
 * syncObservers/syncCounts/hgetallInflight), the per-topic key/channel builders, and
 * the HGETALL coalescer. Pure construction (no timers, no subscriptions, no tracker
 * behavior); the nucleus in presence.js wires the sub-factories and the lifecycle on
 * top of this context. The participant collections are returned by reference so the
 * nucleus mutates the live maps.
 *
 * @module svelte-adapter-uws-extensions/redis/presence/state
 */

import { randomBytes } from '../../shared/runtime.js';
import { createSnapshotRateLimit } from '../../shared/snapshot-rate-limit.js';
import { isSensitiveFieldName, isStructurallyUnsafeFieldName } from '../../shared/sensitive-names.js';
import { hashFieldTTLSupport } from '../../shared/redis-version.js';
import presencePlugin from '#adapter-module/plugins/presence';
const { createPresenceWireCodec } = presencePlugin;
import { makeKeys } from './keys.js';
import { parseEntries, makePublicData, makeDefaultPresenceSelect } from './data.js';
import { createFieldNameRule, createReservedFieldWarner } from './field-policy.js';
import { synchronous } from '../../shared/callbacks.js';
import { renewedLifetime } from '../../shared/options.js';

const DEFAULT_HEARTBEAT_MS = 30000;
const DEFAULT_TTL_SECONDS = 90;
const EMIT_OPTIONS = Object.freeze({ compress: true, seq: false });

/**
 * Assemble the presence context for one createPresence instance.
 *
 * @param {import('../index.js').RedisClient} client
 * @param {import('../presence.js').RedisPresenceOptions} [options]
 */
export function createPresenceState(client, options = {}) {
	const keyField = options.key || 'id';
	// Zero-config presence copies the dedup key and nothing else. An explicit
	// select is the application's own policy and its result is used as-is, apart
	// from the reserved names the join drops (see withoutReservedNames). An
	// omitted select takes the default; createPresence refuses one that is not
	// a function, as the adapter's in-memory plugin does.
	const select = synchronous(options.select) || makeDefaultPresenceSelect(keyField);
	if (!options.select && (isSensitiveFieldName(keyField) || isStructurallyUnsafeFieldName(keyField))) {
		console.warn(
			`[extensions] redis presence: key field '${keyField}' is private or transport metadata, so the default ` +
			'projection drops it and each connection gets its own presence entry. A presence key is ' +
			'broadcast as a roster property: use a non-secret id, or pass an explicit select() to opt in.'
		);
	}
	// A wire presence-update frame writes nothing unless the application lists
	// the names it lets clients write. createPresence has already refused a
	// list that is not an array of strings: a bare string is the obvious typo,
	// and reading it as "unset" would make the requested client update vanish.
	const fieldNames = createFieldNameRule(keyField, options.clientUpdateFields);
	// Without its key a selection makes every tab a person of its own.
	let missingKeyWarned = !options.select || process.env.NODE_ENV === 'production';
	function warnMissingKey(ws) {
		if (missingKeyWarned) return;
		try {
			const user = ws.getUserData();
			if (!Object.hasOwn(user, keyField) || user[keyField] == null) return;
		} catch { return; }
		missingKeyWarned = true;
		console.warn(
			`[extensions] redis presence: select() leaves out the key field '${keyField}', so every tab counts as a person of its own. ` +
			`Return it too: select: (user) => ({ ${keyField}: user.${keyField}, ... }). Every peer can read it, as the key of the entry.`
		);
	}
	const warnReservedField = fieldNames.listsClientFields ? null : createReservedFieldWarner(keyField);
	const maxFieldsBytes = options.maxFieldsBytes ?? 8192;
	const maxTotalFieldsBytes = options.maxTotalFieldsBytes ?? 65536;
	const maxTopicsPerConnection = options.maxTopicsPerConnection ?? 100;
	const maxConnections = options.maxConnections ?? 1_000_000;
	const topicThrottle = options.topicThrottle ?? 16;
	for (const [name, value] of Object.entries({ maxFieldsBytes, maxTotalFieldsBytes, maxTopicsPerConnection, maxConnections })) {
		if (!Number.isInteger(value) || value < 1) throw new Error(`presence: ${name} must be a positive integer`);
	}
	if (typeof topicThrottle !== 'number' || !Number.isFinite(topicThrottle) || topicThrottle < 0) {
		throw new Error('presence: topicThrottle must be a non-negative number');
	}
	const graceMs = options.grace ?? 0;
	if (typeof graceMs !== 'number' || !Number.isFinite(graceMs) || graceMs < 0) {
		throw new Error('presence: grace must be a non-negative number');
	}

	// Fields tagged transient are broadcast live (in `update` diffs to whoever
	// is subscribed the moment they change) but are NEVER persisted to Redis and
	// EXCLUDED from the `state` snapshot and the heartbeat roster, so a
	// (re)joining or swept-then-readded client never inherits a possibly-stale
	// transient value. Identity fields (from `select`) are unaffected; durable
	// dynamic fields not tagged here persist to the per-topic hash and ride the
	// snapshot. Mirrors the bundled in-memory presence plugin exactly.
	const transientFields = new Set(
		Array.isArray(options.transient)
			? options.transient.filter((f) => typeof f === 'string')
			: []
	);

	// publicData() projects a participant's public view (identity + durable
	// fields, transient fields stripped); it closes over transientFields, so
	// data.js curries it via makePublicData.
	const publicData = makePublicData(transientFields);

	// Binary wire codec (presence.protocol:1), built by the adapter's shared
	// factory so the cluster variant speaks the IDENTICAL wire to the bundled
	// in-memory presence plugin. null when `binary: false`. emit()/emitTo() prefer
	// the binary publishWire/sendWire (opt-in compression: presence is
	// low-frequency) and fall back to JSON publish/send when binary is off or the
	// platform lacks the wire methods (e.g. the unit-test mock) - the client
	// decodes either form transparently.
	const wireCodec = createPresenceWireCodec(options);

	/**
	 * Broadcast a presence wire event to local subscribers. `opts` carries the
	 * per-call `relay` flag - the cross-instance fan-out is this plugin's own
	 * Redis relay, so local frames pass `{ relay: false }`. `compress: true` opts
	 * into permessage-deflate (presence is low-frequency; the opposite of the
	 * cursor 60Hz hot path). Every frame is `seq: false`: a client rebuilds the
	 * roster from the state snapshot and the heartbeat, so the frames make no
	 * monotonic promise, and a multi-worker adapter refuses a publish that would
	 * draw its per-worker counter.
	 * @param {string} fullTopic
	 * @param {string} event
	 * @param {any} data
	 * @param {import('#adapter').Platform} platform
	 * @param {{ relay?: boolean }} [opts]
	 */
	function emit(fullTopic, event, data, platform, opts) {
		const wireOptions = opts ? { ...opts, compress: true, seq: false } : EMIT_OPTIONS;
		if (wireCodec && typeof platform.publishWire === 'function') {
			return platform.publishWire(fullTopic, event, data, wireCodec, wireOptions);
		} else {
			return platform.publish(fullTopic, event, data, wireOptions);
		}
	}

	/**
	 * Single-target variant of {@link emit} (the `state` snapshot).
	 * @param {any} ws
	 * @param {string} fullTopic
	 * @param {string} event
	 * @param {any} data
	 * @param {import('#adapter').Platform} platform
	 */
	function emitTo(ws, fullTopic, event, data, platform) {
		if (wireCodec && typeof platform.sendWire === 'function') {
			platform.sendWire(ws, fullTopic, event, data, wireCodec, { compress: true });
		} else {
			platform.send(ws, fullTopic, event, data, { compress: true });
		}
	}
	// Any finite delay above 0 is accepted, as the in-memory plugin accepts it
	// (Node runs a sub-millisecond interval every millisecond).
	const givenHeartbeat = options.heartbeat ?? DEFAULT_HEARTBEAT_MS;
	if (typeof givenHeartbeat !== 'number' || !Number.isFinite(givenHeartbeat) || !(givenHeartbeat > 0)) {
		const message = 'redis presence: heartbeat must be a number > 0 (ms).';
		if (givenHeartbeat !== 0) throw new Error(message);
		throw new Error(
			message + ' Unlike the in-memory plugin, 0 cannot turn it ' +
			'off here: each heartbeat also renews the Redis TTL of every local entry, so without it every present ' +
			'user would expire from the shared roster after `ttlSeconds` seconds.'
		);
	}
	const givenTtl = options.ttlSeconds ?? DEFAULT_TTL_SECONDS;
	if (typeof givenTtl !== 'number' || !Number.isFinite(givenTtl) || givenTtl < 1) {
		throw new Error('redis presence: ttlSeconds must be a positive number (seconds)');
	}
	const [presenceTtl, heartbeatInterval] = renewedLifetime(
		'redis presence',
		{ name: 'ttlSeconds', given: options.ttlSeconds, fallback: DEFAULT_TTL_SECONDS, scale: 1000 },
		{ name: 'heartbeat', given: options.heartbeat, fallback: DEFAULT_HEARTBEAT_MS }
	);
	const presenceTtlMs = presenceTtl * 1000;

	// Self-preservation guard (on by default) for sockets that died without
	// their close reaching presence. When one heartbeat tick finds a large
	// fraction of this instance's tracked sockets dead, it HOLDS those
	// evictions - keeping the members' cluster TTLs refreshed - for up to
	// `holdMaxMs`, giving clients time to reconnect. While any are held, later
	// deaths join them. Otherwise dead sockets below the threshold, or in a
	// population too small to read a ratio from, are evicted immediately, and
	// all of them with `selfPreservation: false`.
	// A reported close never gets here: the close hook has removed the socket
	// already, and `grace` decides how long its user stays.
	const spOpt = options.selfPreservation;
	/** @type {{ threshold: number, minPopulation: number, holdMaxMs: number, onChange: Function | null } | null} */
	let selfPreservation = { threshold: 0.15, minPopulation: 8, holdMaxMs: 90000, onChange: null };
	if (spOpt === false) {
		selfPreservation = null;
	} else if (spOpt !== undefined && spOpt !== true) {
		if (typeof spOpt !== 'object' || spOpt === null) {
			throw new Error('redis presence: selfPreservation must be true, false, or { threshold?, minPopulation?, holdMaxMs?, onChange? }');
		}
		const threshold = spOpt.threshold ?? 0.15;
		if (typeof threshold !== 'number' || !Number.isFinite(threshold) || threshold <= 0 || threshold > 1) {
			throw new Error('redis presence: selfPreservation.threshold must be a number in (0, 1]');
		}
		const minPopulation = spOpt.minPopulation ?? 8;
		if (!Number.isInteger(minPopulation) || minPopulation < 2) {
			throw new Error('redis presence: selfPreservation.minPopulation must be an integer >= 2');
		}
		const holdMaxMs = spOpt.holdMaxMs ?? 90000;
		if (typeof holdMaxMs !== 'number' || !Number.isFinite(holdMaxMs) || holdMaxMs <= 0) {
			throw new Error('redis presence: selfPreservation.holdMaxMs must be a positive number (ms)');
		}
		if (spOpt.onChange !== undefined && typeof spOpt.onChange !== 'function') {
			throw new Error('redis presence: selfPreservation.onChange must be a function (active, info) => void');
		}
		selfPreservation = { threshold, minPopulation, holdMaxMs, onChange: spOpt.onChange ?? null };
	}

	const snapshots = createSnapshotRateLimit('redis presence', options.snapshotRateLimit);
	// Joins of the subscribe hook have a budget of their own, so a page that joins
	// its rooms still gets the snapshots of its stores. It holds every room that a
	// connection may join, so a reconnect never waits.
	const joins = createSnapshotRateLimit('redis presence', options.snapshotRateLimit, maxTopicsPerConnection);

	const instanceId = randomBytes(8).toString('hex');
	const redis = client.redis;

	const keyspaceNotifications = options.keyspaceNotifications === true;
	if (options.maxEnvelopeBytes !== undefined && (!Number.isInteger(options.maxEnvelopeBytes) || options.maxEnvelopeBytes < 1)) {
		throw new Error('redis presence: maxEnvelopeBytes must be a positive integer (bytes)');
	}
	const maxEnvelopeBytes = options.maxEnvelopeBytes ?? 1024 * 1024;

	// Per-field hash TTL (HPEXPIRE / HEXPIRE) requires Redis 7.4+ or Valkey 9.0+.
	// Valkey pins redis_version at 7.2.4 and reports its real version in
	// valkey_version, so the probe is server-aware (see hashFieldTTLSupport).
	// Deferred to first use so createPresence() stays synchronous and fast; the
	// probe runs once, caches its result, and rejects any further redis call with
	// a clear error if the server is too old. Mirrors the gating pattern
	// createShardedBus uses for SPUBLISH / SSUBSCRIBE. (Name kept for the existing
	// internal callers; it now accepts Valkey 9.0+ too.)
	let featureProbe = null;
	function ensureRedis74() {
		if (!featureProbe) {
			featureProbe = redis.info('server').then((info) => {
				const support = hashFieldTTLSupport(info);
				if (support.supported === false) {
					throw new Error(
						'redis presence: requires Redis 7.4+ or Valkey 9.0+ for per-field TTL (HEXPIRE/HPEXPIRE); ' +
						'got ' + support.server + ' ' + support.version + '. Upgrade the server or use the in-memory ' +
						'createPresence plugin from svelte-adapter-uws/plugins/presence.'
					);
				}
				// null (unparseable) falls through - assume compatible rather than
				// locking out an unrecognized server.
			}).catch((err) => {
				// Reset on transient INFO failures so we re-probe on next call.
				// Hard errors (version mismatch) re-throw verbatim from the await.
				if (err && /per-field TTL/.test(err.message)) throw err;
				featureProbe = null;
				throw err;
			});
		}
		return featureProbe;
	}

	const b = options.breaker;
	const m = options.metrics;
	const mt = m?.mapTopic || (() => 'all');
	const mJoins = m?.counter('presence_joins_total', 'Presence join events', ['topic']);
	const mJoinsAborted = m?.counter('presence_joins_aborted_total', 'Presence join calls that aborted before commit (such as websocket close during an async gap or reaching the per-connection subscription cap). Server state is rolled back on abort.', ['topic', 'reason']);
	const mLeaves = m?.counter('presence_leaves_total', 'Presence leave events', ['topic']);
	const mHeartbeats = m?.counter('presence_heartbeats_total', 'Heartbeat refresh cycles');
	const mTotalOnline = m?.gauge('presence_total_online', 'Sum of per-topic online user counts by mapped class on this instance', ['topic']);
	const mHeartbeatLatency = m?.gauge('presence_heartbeat_latency_ms', 'Duration of the most recent heartbeat tick in milliseconds, or the age of the oldest refresh still outstanding');
	const mKeyspaceCleanups = m?.counter('presence_keyspace_cleanups_total', 'Topics whose hash removal triggered a local empty-list emit');
	const mDiffFrames = m?.counter('presence_diff_frames_total', 'diff frames published to topic subscribers', ['topic']);
	const mDiffCoalesced = m?.counter('presence_diff_coalesced_total', 'Buffered diff entries overwritten by a later op in the same tick', ['topic']);
	const mSelfPreserveActive = m?.gauge('presence_self_preservation_active', 'Whether the mass-disconnect self-preservation hold is active on this instance (0/1)');
	const mSelfPreserveHeld = m?.gauge('presence_self_preservation_held', 'Dead sockets currently held from eviction by the self-preservation guard');
	const mSelfPreserveActivations = m?.counter('presence_self_preservation_activations_total', 'Times the self-preservation hold activated');

	/**
	 * Per-connection state: which topics they've joined and their key on each.
	 * @type {Map<any, Map<string, { key: string, data: Record<string, any>, committed?: boolean }>>}
	 */
	const wsTopics = new Map();

	/**
	 * Local per-topic reference count per user key.
	 * Used to know when the last local connection for a user leaves.
	 * @type {Map<string, Map<string, number>>}
	 */
	const localCounts = new Map();

	/**
	 * Local per-topic data cache for heartbeat updates. `data` is the identity
	 * (from `select`); `fields` (lazily allocated, `null` until the first
	 * `update()` touches this user on this instance) holds the dynamic fields
	 * set via `update()` (durable AND transient, kept for per-field change
	 * detection). `publicData()` merges identity + durable fields, stripping
	 * transient, for every snapshot-shaped path (heartbeat, the join roster at
	 * flush). Mirrors the adapter's `{ data, fields }` per-user entry.
	 * @type {Map<string, Map<string, { data: Record<string, any>, fields: Record<string, any> | null }>>}
	 */
	const localData = new Map();

	/**
	 * Track sync-only ws so leave() can clean up their Redis channel subscriptions.
	 * @type {Map<any, Set<string>>}
	 */
	const syncObservers = new Map();

	/**
	 * Per-topic refcount for sync-only observers.
	 * Used alongside localCounts to decide when to unsubscribe from Redis.
	 * @type {Map<string, number>}
	 */
	const syncCounts = new Map();

	/**
	 * Dedup in-flight HGETALL requests for the same topic. Multiple callers
	 * awaiting the same key share one Redis round trip.
	 * @type {Map<string, { shared: boolean, read: Promise<{ entries: ReturnType<typeof parseEntries>, shared: boolean }> }>}
	 */
	const hgetallInflight = new Map();

	// Redis key + channel builders. The {topic} hash-tag colocation that keeps a
	// topic's keys on one cluster slot lives in keys.js (kept in lockstep with
	// the KEYS arity documented in lua.js).
	const { topicHashKey, userHashKey, pendingHashKey, leaseHashKey, eventChannel } = makeKeys(client);

	function readRoster(topic, recovery = false) {
		const key = topicHashKey(topic);
		// A restore must start after resubscription. Its reply is reconciled
		// with live events, so ordinary joins and observers cannot share that
		// raw reply either. They still coalesce with one another.
		if (recovery) hgetallInflight.delete(key);
		let pending = hgetallInflight.get(key);
		if (pending) {
			pending.shared = true;
			return pending.read;
		}
		const read = redis.hgetall(key).then(all => ({
			entries: parseEntries(all, fieldNames.fromServer),
			get shared() { return pending.shared; }
		})).finally(() => {
			if (hgetallInflight.get(key) === pending) hgetallInflight.delete(key);
		});
		pending = { shared: false, read };
		if (!recovery) hgetallInflight.set(key, pending);
		return read;
	}

	return {
		maxFieldsBytes, maxTotalFieldsBytes, maxTopicsPerConnection, maxConnections, topicThrottle, graceMs,
		keyField,
		select,
		fieldNames,
		warnReservedField,
		warnMissingKey,
		heartbeatInterval,
		presenceTtl,
		presenceTtlMs,
		transientFields,
		publicData,
		wireCodec,
		emit,
		emitTo,
		instanceId,
		redis,
		keyspaceNotifications,
		maxEnvelopeBytes,
		ensureRedis74,
		b,
		m,
		mt,
		mJoins,
		mJoinsAborted,
		mLeaves,
		mHeartbeats,
		mTotalOnline,
		mHeartbeatLatency,
		mKeyspaceCleanups,
		mDiffFrames,
		mDiffCoalesced,
		mSelfPreserveActive,
		mSelfPreserveHeld,
		mSelfPreserveActivations,
		selfPreservation,
		snapshots,
		joins,
		wsTopics,
		localCounts,
		localData,
		syncObservers,
		syncCounts,
		hgetallInflight,
		topicHashKey,
		userHashKey,
		pendingHashKey,
		leaseHashKey,
		eventChannel,
		readRoster
	};
}
