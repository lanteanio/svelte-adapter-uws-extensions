/**
 * Redis-backed cluster coordinator for server-authoritative smooth entities
 * (`svelte-realtime` `live.smooth`), implementing the realtime `SmoothCluster`
 * contract with `ownershipVersion: 1`.
 *
 * The authority itself lives in the adapter
 * (`svelte-adapter-uws/plugins/smooth`) and is owned per instance by the
 * realtime layer. This module is the transport and the ownership authority: it
 * carries a topic's commands to the single instance that owns the topic's tick,
 * carries that owner's broadcasts/acks/sync replies back out to every
 * instance's local clients, and grants tick ownership to one instance per topic
 * as an epoch-numbered Redis lease.
 *
 * The model, and why it differs from the document relay:
 *
 *   - **One owner per topic, not per-instance replicas.** A document merge is
 *     commutative and idempotent, so every instance can hold its own replica
 *     and converge by relaying opaque bytes (`redis/crdt`). The smooth
 *     authority is the opposite: `apply(state, command, ctx)` is a
 *     single-writer, order-dependent, NON-idempotent step (it reseeds its RNG
 *     per command id and fires one-shot events). Peers forward commands to
 *     the lease holder. A tick can outlive its lease, so application side
 *     effects can overlap a successor. Redis checks the epoch on relayed
 *     output and snapshot writes.
 *   - **Ownership is an epoch-numbered lease.** Each tenure of a topic gets an
 *     epoch, a canonical decimal string minted atomically with the lease and
 *     strictly greater than every earlier epoch of that topic. The minting
 *     script takes the larger of the last epoch plus one and the Redis server
 *     time in microseconds, so the order survives the counter key expiring,
 *     being evicted, or being lost in a restart without persistence or a
 *     failover that drops recent writes: a later tenure is minted later. The
 *     lease value names the epoch and the instance, so a renewal or release
 *     only ever touches the tenure it names, and a queued release can never
 *     delete a successor's lease.
 *   - **Authoritative output is fenced at the write.** Broadcasts, acks, sync
 *     replies and snapshot writes run as one Lua call that compares the live
 *     lease against the caller's epoch and instance and only then PUBLISHes or
 *     SETs. The check happens when Redis executes the call, so a write that
 *     sat in the client's offline queue through a disconnect or a takeover is
 *     dropped instead of interleaving a replaced owner's output with its
 *     successor's. A cell topic (`__smoothcell:<name>#<cell>`) uses the lease
 *     of its base topic (`__smooth:<name>`): base and cell frames share one
 *     lease, one epoch, one key slot and one ordered stream.
 *   - **Commands forward fire-and-forget; sync is request/response.** A
 *     non-owner relays a command batch as one envelope and expects no reply.
 *     A cold-joining client's sync is a correlation-id request the owner
 *     answers with a targeted reply.
 *   - **Broadcasts fan out; acks are targeted.** The owner relays each
 *     update/event/remove once for interested instances to re-emit locally. An ack is relayed to the single instance the commanding
 *     client is connected to. Each frame carries the owner's epoch and a
 *     per-topic sequence, so receivers drop frames from a replaced tenure and
 *     redelivered or regressing ones.
 *
 * The relay channel carries opaque entity state and commands between TRUSTED
 * instances: a peer has already authorized its client's command before
 * forwarding (the realtime smooth guard runs at the command boundary), so
 * forwarded commands are pre-authorized and are not re-checked here - the same
 * peer-trust model the cursor, presence, and document relays use. Defense
 * against a foreign publisher on a shared Redis is the bus validator (pre-parse
 * size cap) plus the app-key-prefixed room, inbox and legacy channels. The
 * entity's own wire topic IS `__smooth:`-prefixed, but it travels as a FIELD
 * inside the envelope, so it is validated by shape (`isValidBusTopic`) rather
 * than the envelope-topic gate that would reject a `__`-prefix.
 *
 * @module svelte-adapter-uws-extensions/redis/smooth
 */

import { randomBytes, microtask, monotonicNow, setTimer, clearTimer } from '../shared/runtime.js';
import { evalCached } from '../shared/eval-cached.js';
import { createBusValidator, isValidBusTopic } from '../shared/bus-validate.js';
import { needsClusterTag, clusterTag, isCluster, keySlot } from '../shared/cluster.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { emitRegisteredFailure } from '../shared/diagnostic.js';
import { keepClientCommandDataOutOfErrors, reportCommandError } from '../shared/command-errors.js';
import { guardSubscriber, openSubscriber, closeConnection, createSubscriberRecovery, SUBSCRIBER_RESTORED } from '../shared/redis-subscriber.js';
import { guardBreaker } from '../shared/breaker-admission.js';
import { defineOptions, option } from '../shared/options.js';

/** Relay message kinds (the `k` field on every envelope). */
const KIND_COMMAND = 'cmd';
const KIND_SYNC_REQUEST = 'sreq';
const KIND_SYNC_REPLY = 'srep';
const KIND_BROADCAST = 'bc';
const KIND_ACK = 'ack';
const KIND_LEAVE = 'leave';
const KIND_SHOOT = 'shoot';

/**
 * Command batches, and shots counted apart from them, that one player can
 * send to a room's owner per window. The client flushes 60 batches a second by
 * default. After a stalled connection or a blocked server they arrive all at
 * once, so one window has to hold several seconds of play. 256 is also the
 * most commands the client keeps waiting.
 */
const MAX_PLAYER_FRAMES = 256;
const PLAYER_WINDOW_MS = 400;

/** Quiet window ending a streak of repeated reports. */
const HANDLER_STREAK_MS = 60_000;

// Pause before a listening instance opens a failed subscriber again. It
// doubles up to a few seconds, so relays arrive again soon after Redis does.
const REOPEN_FIRST_MS = 1000;
const REOPEN_MAX_MS = 5000;

/** Diagnostic handler names by wire message kind. */
const HANDLER_BY_KIND = Object.freeze({
	[KIND_COMMAND]: 'onCommand',
	[KIND_SYNC_REQUEST]: 'onSync',
	[KIND_SYNC_REPLY]: 'onSyncReply',
	[KIND_BROADCAST]: 'onBroadcast',
	[KIND_ACK]: 'onAck',
	[KIND_LEAVE]: 'onLeave',
	[KIND_SHOOT]: 'onShoot'
});

/** The adapter smooth plugin's wire topic prefixes (`SMOOTH_TOPIC_PREFIX`, `CELL_TOPIC_PREFIX`). */
const SMOOTH_TOPIC_PREFIX = '__smooth:';
const CELL_TOPIC_PREFIX = '__smoothcell:';

/**
 * Lifetime of a topic's epoch counter key, set by every new tenure and
 * refreshed by every renewal. The server-time floor in the minting script
 * keeps epochs ordered after the key lapses; the key itself covers a Redis
 * clock that steps backwards, for as long as this after the topic's last
 * tenure.
 */
const EPOCH_COUNTER_TTL_MS = 24 * 60 * 60 * 1000;

/**
 * Upper bounds for one fenced publish call. A topic has one call in flight;
 * the frames queued behind it go out in the next call, split into several
 * waiting calls past these bounds. 1024 frames keep a busy world (every cell
 * shares its base topic's lane) well ahead of its tick rate at a few
 * milliseconds per round trip, and the script still runs in about a
 * millisecond on Redis.
 */
const MAX_FENCED_FRAMES = 1024;
const MAX_FENCED_BYTES = 512 * 1024;

/**
 * Waiting calls one topic may queue while its call in flight is stalled (a
 * reconnect with the offline queue on). Past it the oldest waiting call is
 * dropped: those frames are stale by the time Redis is back, receivers treat
 * the gap like any lost relay, and memory stays bounded.
 */
const MAX_FENCED_WAITING = 64;

/**
 * Global memory cap across all fenced topic lanes combined so many active
 * topics cannot accumulate unbounded waiting batches during an outage.
 */
const MAX_FENCED_TOTAL_BYTES = 32 * 1024 * 1024;

/** Tenures tracked before expired ones are swept on the next new tenure. */
const MAX_HELD_SWEEP = 1024;

/** Cell topics whose lease topic is remembered per coordinator. */
const MAX_LEASE_TOPIC_CACHE = 4096;

/**
 * Acquire or keep this instance's tenure of a topic.
 *
 * KEYS[1] = lease key, KEYS[2] = epoch counter key
 * ARGV[1] = instance id, ARGV[2] = lease ms, ARGV[3] = counter ttl ms,
 * ARGV[4] = the epoch of the tenure the caller still holds, or ''
 *
 * Realtime repeats the acquisition on every sync it serves. When this
 * instance's live lease names the tenure the caller still holds, the tenure
 * continues: the same epoch and the time left on the lease, which is NOT
 * extended (renewals extend it). Any other lease of this instance belongs to a
 * tenure the caller gave up, and is replaced like a free or expired one by a
 * new epoch: the larger of the stored counter (or the replaced epoch) plus one
 * and the server time in microseconds, so a lost counter can never mint an
 * epoch a receiver has already seen. Returns {epoch, remaining ms}, or false
 * when another instance's tenure is live.
 */
const SMOOTH_ACQUIRE_SCRIPT = `-- SMOOTH_ACQUIRE_V1
pcall(redis.replicate_commands)
local held = redis.call('GET', KEYS[1])
local replaced = nil
if held then
  local sep = string.find(held, ' ', 1, true)
  if not sep or string.sub(held, sep + 1) ~= ARGV[1] then return false end
  local current = string.sub(held, 1, sep - 1)
  if current == ARGV[4] then
    local left = redis.call('PTTL', KEYS[1])
    if left > 0 then return {current, left} end
  end
  replaced = tonumber(current)
end
local t = redis.call('TIME')
local epoch = tonumber(t[1]) * 1000000 + tonumber(t[2])
local last = tonumber(redis.call('GET', KEYS[2]) or '')
if replaced and (not last or replaced > last) then last = replaced end
if last and last >= epoch then
  if last >= 9007199254740991 then
    return redis.error_reply('SMOOTH_EPOCH_EXHAUSTED the epoch counter is beyond the exact integer range')
  end
  epoch = last + 1
end
local minted = string.format('%.0f', epoch)
redis.call('SET', KEYS[2], minted, 'PX', ARGV[3])
redis.call('SET', KEYS[1], minted .. ' ' .. ARGV[1], 'PX', ARGV[2])
return {minted, tonumber(ARGV[2])}
`;

/**
 * Extend this instance's live tenure; never recreates an expired lease. A
 * counter key lost during the tenure is written back with the tenure's epoch.
 *
 * KEYS[1] = lease key, KEYS[2] = epoch counter key
 * ARGV[1] = expected lease value (epoch and instance id), ARGV[2] = lease ms,
 * ARGV[3] = counter ttl ms, ARGV[4] = the tenure's epoch
 */
const SMOOTH_RENEW_SCRIPT = `-- SMOOTH_RENEW_V1
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
redis.call('PEXPIRE', KEYS[1], ARGV[2])
if redis.call('PEXPIRE', KEYS[2], ARGV[3]) == 0 then
  redis.call('SET', KEYS[2], ARGV[4], 'PX', ARGV[3])
end
return 1
`;

/**
 * Release the named tenure only.
 *
 * KEYS[1] = lease key
 * ARGV[1] = expected lease value (epoch and instance id)
 */
const SMOOTH_RELEASE_SCRIPT = `-- SMOOTH_RELEASE_V1
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
redis.call('DEL', KEYS[1])
return 1
`;

/**
 * Publish frames only while the named tenure is live, in order.
 *
 * KEYS[1] = lease key
 * ARGV[1] = expected lease value, ARGV[2] = relay channel, ARGV[3..] = frames
 */
function fencedPublishScript(command) {
	return `-- SMOOTH_PUBLISH_V1
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
for i = 3, #ARGV do
  redis.call('${command}', ARGV[2], ARGV[i])
end
return 1
`;
}
const SMOOTH_PUBLISH_SCRIPT = fencedPublishScript('PUBLISH');
const SMOOTH_SHARD_PUBLISH_SCRIPT = fencedPublishScript('SPUBLISH');

// One tenure can emit base/cell broadcasts and several recipients' replies
// in the same tick. A single fenced call preserves that order across channels.
const SMOOTH_ROUTED_PUBLISH_SCRIPT = `-- SMOOTH_ROUTED_PUBLISH
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
for i = 2, #ARGV, 3 do redis.call(ARGV[i], ARGV[i+1], ARGV[i+2]) end
return 1
`;

/**
 * Write the snapshot only while the named tenure is live.
 *
 * KEYS[1] = lease key, KEYS[2] = snapshot key
 * ARGV[1] = expected lease value, ARGV[2] = encoded snapshot, ARGV[3] = ttl ms
 */
const SMOOTH_SNAPSHOT_SCRIPT = `-- SMOOTH_SNAPSHOT_V1
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[2], ARGV[2], 'PX', ARGV[3])
return 1
`;

/** A canonical ownership epoch: a positive decimal string without leading zeros. */
function isEpoch(value) {
	return typeof value === 'string' && /^[1-9][0-9]*$/.test(value);
}

/**
 * The logical topic whose lease governs `wireTopic`: a cell topic
 * `__smoothcell:<name>#<cell>` belongs to `__smooth:<name>`; every other topic
 * is its own.
 * @param {string} wireTopic
 */
function leaseTopic(wireTopic) {
	if (wireTopic.startsWith(CELL_TOPIC_PREFIX)) {
		const hash = wireTopic.lastIndexOf('#');
		if (hash > CELL_TOPIC_PREFIX.length) return SMOOTH_TOPIC_PREFIX + wireTopic.slice(CELL_TOPIC_PREFIX.length, hash);
	}
	return wireTopic;
}

/** Coerce a positive-number option, else the default. */
function positive(v, fallback) {
	return typeof v === 'number' && Number.isFinite(v) && v > 0 ? v : fallback;
}

/**
 * @typedef {Object} SmoothClusterOptions
 * @property {number} [leaseMs=10000] - Per-topic ownership-lease TTL. The lease
 *   holder ticks the topic. The realtime layer renews the lease
 *   (via `renewOwner`) at most every three seconds or a third of the granted
 *   duration while it holds live entities, so the lease only rotates when the
 *   holder goes quiet or dies. A grant guarantees the caller 98% of this; the
 *   rest absorbs clock rate differences between Redis and the instance.
 * @property {'receive'|'publish'} [shardedRooms] - Stage Redis 7 sharded room reception before enabling sharded publishing.
 * @property {string[]} [roomTopics] - Exact logical wire topics hosted here
 *   (the base topic covers its cells), fixed at construction. Every topic a
 *   visitor of this server can join must be listed; leave unset on servers
 *   whose visitors can join topics created at run time (per board, match or
 *   tenant).
 * @property {number} [maxEnvelopeBytes=1048576] - Reject inbound relay
 *   envelopes larger than this BEFORE JSON.parse. Defends against a bus-side
 *   DoS on shared-Redis deployments.
 * @property {number} [snapshotTtlMs] - TTL (ms) for a topic's warm-handoff
 *   snapshot, written by the owner when `live.smooth({ snapshot: true })` is set.
 *   Each owner write refreshes it, so a live owner's snapshot never expires; a
 *   dead owner's self-expires this long after its last write. Default 3x leaseMs.
 * @property {import('../shared/breaker.js').CircuitBreaker} [breaker] - Optional
 *   circuit breaker; when open, outbound relays are skipped (the local
 *   authority is unaffected - cross-instance traffic resumes when it closes).
 * @property {(err: unknown) => void} [onError] - Observe a failed subscription
 *   or message handler. While handlers are registered, a failed subscription is
 *   retried after a pause that grows from one to five seconds.
 */

const validateOptions = defineOptions({
	factory: 'createSmoothCluster',
	label: 'smooth cluster',
	types: 'SmoothClusterOptions in redis/smooth-cluster.d.ts'
}, {
	// Both are Redis PX lifetimes.
	leaseMs: option.positiveInteger,
	snapshotTtlMs: option.positiveInteger,
	maxEnvelopeBytes: option.known,
	roomTopics: option.stringArray,
	shardedRooms: option.known,
	breaker: option.collaborator,
	onError: option.function
});

/**
 * Create the cluster coordinator. Attach it to the platform the same way the
 * other Redis plugins are wired (`platform.smooth = createSmoothCluster(client)`)
 * and `bus.wrap` forwards it; the realtime `live.smooth` layer detects
 * `platform.smooth` and routes ownership / command-forward / broadcast-relay
 * through it. Without it, `live.smooth` runs single-instance (correct only when
 * every client of a topic lands on one instance).
 *
 * @param {import('./index.js').RedisClient} client
 * @param {SmoothClusterOptions} [options]
 */
export function createSmoothCluster(client, options = {}) {
	keepClientCommandDataOutOfErrors(client);
	options = validateOptions(options ?? {});
	const redis = client.redis;
	const tagRequired = needsClusterTag(client);
	const channel = client.key('smooth:events');
	// The marker advertises inbox support to other coordinators. Older peers
	// treat the full id as opaque and reply on the legacy channel.
	const shardMode = options.shardedRooms;
	if (shardMode !== undefined && (!options.roomTopics || (shardMode !== 'receive' && shardMode !== 'publish'))) {
		throw new TypeError("smooth cluster: shardedRooms requires roomTopics and 'receive' or 'publish'");
	}
	const instanceId = (shardMode ? 'v2s-' : 'v2-') + randomBytes(8).toString('hex');
	const inboxPrefix = client.key('smooth:inbox:');
	const inbox = inboxPrefix + instanceId;
	const roomPrefix = client.key('smooth:room:');
	const roomTopics = options.roomTopics ? new Set(options.roomTopics.map(topic => {
		if (!isValidBusTopic(topic)) throw new TypeError('smooth cluster: roomTopics requires valid wire topics');
		const base = leaseTopic(topic);
		if (shardMode) clusterTag(base, tagRequired);
		return base;
	})) : null;
	const roomPattern = roomPrefix.replace(/[\\*?\[\]]/g, '\\$&') + '*';
	const roomChannel = topic => roomPrefix + topic;
	const shardPrefix = client.key('smooth:shard:');
	const driverPrefix = redis.options?.keyPrefix ?? '';
	const shardRoom = topic => shardPrefix + 'room:{' + clusterTag(topic, tagRequired) + '}';
	const shardInbox = (topic, id) => shardPrefix + 'inbox:{' + clusterTag(topic, tagRequired) + '}:' + id;
	const shardPublishing = shardMode === 'publish';
	function destination(topic, to) {
		if (to !== undefined) {
			if (shardPublishing && /^v2s-[0-9a-f]{16}$/.test(to)) return shardInbox(topic, to);
			return /^v2s?-[0-9a-f]{16}$/.test(to) ? inboxPrefix + to : channel;
		}
		if (shardPublishing) return shardRoom(topic);
		return roomTopics ? roomChannel(topic) : channel;
	}
	const leaseMs = positive(options.leaseMs, 10000);
	// The duration a grant guarantees to the caller. Redis starts the PX clock
	// when it executes the call, after the caller started its own, so the lease
	// already outlives the caller's deadline by the round trip; the 2% margin
	// covers the two clocks running at slightly different rates.
	const grantedLeaseMs = leaseMs - Math.floor(leaseMs / 50);
	// Realtime names the epoch it still holds, or passes null after its local
	// tenure ended. Only callers that omit the epoch need the earlier deadline:
	// their Redis lease can outlive a local demotion the coordinator never saw.
	const holdMarginMs = Math.floor(leaseMs / 10);
	/** @type {Map<string, { epoch: string, deadline: number, margin: number }>} */
	const held = new Map();
	/** The epoch of the tenure the caller may still hold on `topic` at `at`, or ''. */
	function heldTenureEpoch(topic, at) {
		const tenure = held.get(topic);
		if (tenure === undefined) return '';
		if (at < tenure.deadline) return tenure.epoch;
		held.delete(topic);
		return '';
	}
	/** Drop tenures whose deadline passed; a topic demoted without a release is never asked again. */
	function pruneHeld(at) {
		for (const [topic, tenure] of held) if (at >= tenure.deadline) held.delete(topic);
	}
	// Warm-handoff snapshot TTL. Each owner write refreshes it, so a live
	// owner's snapshot never expires; a dead owner's self-expires a few lease
	// periods after its last write (default 3x the lease).
	const snapshotTtlMs = positive(options.snapshotTtlMs, leaseMs * 3);
	// The validator's size cap (`acceptRaw`) is the only piece used here. The
	// envelope-topic gate (`acceptEnvelope`) is deliberately NOT used: the
	// entity wire topic is `__smooth:`-prefixed and that gate rejects `__`
	// topics, so the wire topic is shape-checked with `isValidBusTopic` instead.
	const validator = createBusValidator({ label: 'smooth cluster', maxBytes: options.maxEnvelopeBytes });
	const b = options.breaker;

	/**
	 * @type {{
	 *   onCommand: Function | null, onSync: Function | null,
	 *   onSyncReply: Function | null, onBroadcast: Function | null,
	 *   onAck: Function | null, onLeave: Function | null, onShoot: Function | null,
	 *   onRelayGap: Function | null
	 * }}
	 */
	let handlers = {
		onCommand: null, onSync: null, onSyncReply: null,
		onBroadcast: null, onAck: null, onLeave: null, onShoot: null,
		onRelayGap: null
	};
	/** @type {any} */
	let subscriber = null;
	let subscriberRequired = false;
	/** @type {Promise<any> | null} */
	let subscriberReady = null;
	// One report per failure streak: every relay retries a failed subscribe.
	let subscribeFailing = false;
	// Frames were lost before the current subscriber held every channel.
	let inboundLost = false;
	let destroyed = false;
	// A caller without epochs predates the v1 contract; reported once.
	let missingEpochReported = false;
	// Admissions waiting for subscription or owner discovery have no publish verdict.
	const waitingPublishes = new Set();
	const ignorePublishFailure = () => {};
	const publishSucceeded = b ? () => b.success() : undefined;
	const publishFailed = b ? (err) => b.failure(err) : ignorePublishFailure;

	// One lane per lease topic sends that topic's fenced frames one script call
	// at a time, so a call that ioredis resends (NOSCRIPT after a failover, a
	// Cluster redirect) cannot be overtaken by the topic's next call. Frames
	// join the lane's last waiting batch until it reaches the bounds or the
	// epoch changes, so while a call is in flight everything queued behind it
	// goes out in the next call rather than one call per turn. An idle lane
	// starts at the end of the turn, so one turn's frames share a call.
	/** @typedef {{ topic: string, epoch: string, expected: string, frames: string[], channel: string, destinations: string[] | null, bytes: number }} FencedBatch */
	/** @typedef {{ busy: boolean, scheduled: boolean, waiting: FencedBatch[] }} FencedLane */
	/** @type {Map<string, FencedLane>} */
	const fencedLanes = new Map();
	let fencedTotalBytes = 0;
	/** @type {Array<[string, FencedLane]>} idle lanes to start at the end of this turn */
	let fencedReady = [];
	let fencedScheduled = false;
	// The last epoch that passed validation: relays repeat one epoch per tick.
	/** @type {string | null} */
	let lastValidEpoch = null;
	// One backlog report per streak; a lane that drains re-arms it.
	let backlogReported = false;
	// Wire topic -> lease topic, so a cell frame does not slice and concatenate
	// its base topic each time. Cleared rather than evicted when full.
	/** @type {Map<string, string>} */
	const leaseTopics = new Map();
	function leaseTopicOf(wireTopic) {
		if (!wireTopic.startsWith(CELL_TOPIC_PREFIX)) return wireTopic;
		let topic = leaseTopics.get(wireTopic);
		if (topic === undefined) {
			if (leaseTopics.size >= MAX_LEASE_TOPIC_CACHE) leaseTopics.clear();
			topic = leaseTopic(wireTopic);
			leaseTopics.set(wireTopic, topic);
		}
		return topic;
	}
	// The lease reported failing; one report per failure streak.
	let leaseFailing = false;
	function leaseFailed(method, error) {
		if (leaseFailing) return;
		leaseFailing = true;
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.SMOOTH_LEASE_FAILED, { error, attributes: { method } });
	}
	/** Stop holding tenure `epoch` and release its lease without waiting; the TTL is the fallback. */
	function handBack(topic, epoch) {
		if (held.get(topic)?.epoch === epoch) held.delete(topic);
		try {
			Promise.resolve(evalCached(redis, SMOOTH_RELEASE_SCRIPT, 1, leaseKey(topic), epoch + ' ' + instanceId)).catch(() => {});
		} catch { /* the lease expires on its own */ }
	}

	const onCluster = isCluster(redis);
	// On a cluster, every UNFENCED publish (commands, sync requests, leaves,
	// shots) goes through the SINGLE master that owns the relay channel's slot.
	// ioredis routes a keyless PUBLISH to a varying node, and the cluster bus
	// then delivers those publishes to a subscriber OUT OF ORDER across nodes
	// (verified empirically on Redis 7.4 and Valkey 9); the owner drops command
	// ids at or below its last ack, so a reordered batch would be lost. Pinning
	// every publish to one node makes that node serialize them. Fenced output
	// needs no pinning: its script runs on the node that owns the topic's lease
	// slot, which serializes every frame of that topic the same way.
	/** @type {Promise<any> | null} resolves to the connection to PUBLISH through (cluster only) */
	let pubTarget = null;
	/** @type {any} cached resolved node for staleness checks */
	let pubTargetNode = null;
	let pubTargetGen = 0;
	let degradedPubWarned = false;
	const invalidatePubTarget = () => {
		pubTargetGen++;
		pubTarget = null;
		pubTargetNode = null;
	};

	function resolvePubTarget() {
		if (pubTarget) {
			if (pubTargetNode !== null) {
				const staleStatus = pubTargetNode.status === 'end' || pubTargetNode.status === 'close';
				let demoted = false;
				if (!staleStatus && pubTargetNode !== redis && typeof redis.nodes === 'function') {
					try {
						const masters = redis.nodes('master');
						if (Array.isArray(masters) && !masters.includes(pubTargetNode)) demoted = true;
					} catch { /* ignore */ }
				}
				if (staleStatus || demoted) invalidatePubTarget();
				else return pubTarget;
			} else {
				return pubTarget;
			}
		}
		const gen = ++pubTargetGen;
		const pending = (async () => {
			try {
				const slot = keySlot(channel);
				const ranges = await redis.cluster('SLOTS');
				let ownerId = null;
				for (const e of ranges) {
					if (slot >= e[0] && slot <= e[1]) { ownerId = e[2][2]; break; }
				}
				if (ownerId !== null) {
					for (const node of redis.nodes('master')) {
						try {
							if ((await node.cluster('MYID')) === ownerId) {
								if (gen === pubTargetGen) pubTargetNode = node;
								return node;
							}
						} catch { /* try next master */ }
					}
				}
			} catch { /* fall through to the degraded fallback */ }
			// Unresolved (transient SLOTS error, or a freshly-resharded owner ioredis
			// has not discovered yet). Re-resolve on the next publish.
			if (gen === pubTargetGen) invalidatePubTarget();
			// Degraded fallback: still pin to a SINGLE node so a burst stays in order.
			// A keyless cluster PUBLISH would route to a varying node and the bus would
			// reorder it - the exact failure this pinning prevents - so any one master
			// beats the cluster client. Only a total master-less outage (no delivery
			// anyway) falls through to redis.
			try {
				const masters = redis.nodes('master');
				if (masters.length) {
					if (!degradedPubWarned) {
						degradedPubWarned = true;
						emitRegisteredFailure(EXTENSIONS_ERROR_IDS.SMOOTH_OWNER_FALLBACK);
					}
					return masters[0];
				}
			} catch { /* not a cluster / no nodes(): use the client below */ }
			return redis;
		})();
		if (gen === pubTargetGen) pubTarget = pending;
		return pending;
	}

	/**
	 * Run one breaker-admitted write once the relay subscriber is up, so this
	 * instance never misses a reply its write causes. `write(begin, failed)`
	 * calls `begin()` right before sending (false: cancelled, send nothing) and
	 * settles the breaker through `failed` or `publishSucceeded`.
	 * `abandoned` runs once when the write is given up before `write` sends it
	 * (cancelled, destroyed, or the subscription failed).
	 * @param {() => void} releaseAdmission
	 * @param {(begin: () => boolean, failed: (err: unknown) => void) => void} write
	 * @param {() => void} [abandoned]
	 */
	function afterSubscribed(releaseAdmission, write, abandoned = ignorePublishFailure) {
		// Healthy admissions own no recovery probe; only probing work needs cancellation tracking.
		const trackProbe = b && b.state !== 'healthy';
		let waiting = true;
		let cancelled = false;
		let settled = false;
		const giveUp = () => {
			if (settled) return;
			settled = true;
			abandoned();
		};
		const cancel = trackProbe ? () => {
			if (!waiting) return;
			waiting = false;
			cancelled = true;
			waitingPublishes.delete(cancel);
			releaseAdmission();
			giveUp();
		} : ignorePublishFailure;
		const failed = trackProbe ? (err) => {
			if (cancelled) return;
			waiting = false;
			waitingPublishes.delete(cancel);
			b.failure(err);
		} : publishFailed;
		const begin = () => {
			if (destroyed || cancelled) { cancel(); giveUp(); return false; }
			waiting = false;
			settled = true;
			if (trackProbe) waitingPublishes.delete(cancel);
			return true;
		};
		const ready = (failure) => {
			if (destroyed || cancelled) { cancel(); giveUp(); return; }
			if (failure) { failed(failure.error); giveUp(); return; }
			write(begin, failed);
		};
		if (trackProbe) waitingPublishes.add(cancel);
		if (subscriberRequired && !subscriber) {
			try { ensureSubscriber(); } catch (err) { failed(err); giveUp(); return; }
		}
		if (subscriberReady) subscriberReady.then(ready, (err) => { failed(err); giveUp(); });
		else ready();
	}

	/** Publish one unfenced envelope (a request to the owner). */
	function publish(obj) {
		if (destroyed) return;
		const topic = leaseTopicOf(obj.t);
		const target = shardPublishing ? shardRoom(topic) : destination(topic);
		const msg = JSON.stringify(obj);
		if (destroyed || !validator.acceptRaw(msg)) return;
		let releaseAdmission;
		try { releaseAdmission = guardBreaker(b); } catch { return; }
		afterSubscribed(releaseAdmission, (begin, failed) => {
			const send = (t) => {
				if (!begin()) return;
				const rejected = onCluster ? (err) => {
					// A failed pinned owner must be resolved again after failover.
					if (t !== redis) invalidatePubTarget();
					failed(err);
				} : failed;
				try {
					const result = shardPublishing
						? t.spublish(target, msg)
						: t.publish(target, msg);
					Promise.resolve(result).then(publishSucceeded, rejected);
				} catch (err) { rejected(err); }
			};
			if (onCluster && !shardPublishing) resolvePubTarget().then(send, failed);
			else send(redis);
		});
	}

	/** Report, once per coordinator, a caller that predates ownership epochs. */
	function reportMissingEpoch(method) {
		if (missingEpochReported) return;
		missingEpochReported = true;
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.SMOOTH_EPOCH_MISSING, { attributes: { method } });
	}

	function reportBacklog() {
		if (backlogReported) return;
		backlogReported = true;
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.SMOOTH_RELAY_BACKLOG, { attributes: { frames: MAX_FENCED_FRAMES, waiting: MAX_FENCED_WAITING } });
	}

	/** Drop oldest waiting batches across lanes until global queued bytes fit `needed`. */
	function evictFencedForGlobalCap(needed, currentLane) {
		if (needed > MAX_FENCED_TOTAL_BYTES) return false;
		if (fencedTotalBytes + needed <= MAX_FENCED_TOTAL_BYTES) return true;
		for (const [key, lane] of fencedLanes) {
			while (lane.waiting.length > 0 && fencedTotalBytes + needed > MAX_FENCED_TOTAL_BYTES) {
				const dropped = lane.waiting.shift();
				fencedTotalBytes -= dropped.bytes;
				reportBacklog();
			}
			if (lane !== currentLane && lane.waiting.length === 0 && !lane.busy && !lane.scheduled) {
				fencedLanes.delete(key);
			}
			if (fencedTotalBytes + needed <= MAX_FENCED_TOTAL_BYTES) return true;
		}
		return fencedTotalBytes + needed <= MAX_FENCED_TOTAL_BYTES;
	}

	/**
	 * Queue one authoritative frame for the fenced publish of its tenure. Frames
	 * of one topic go out in call order, many per script call, each call after
	 * one lease check at Redis.
	 * @param {string} method
	 * @param {string} wireTopic
	 * @param {unknown} epoch
	 * @param {{ to?: string, [key: string]: any }} obj
	 */
	function publishFenced(method, wireTopic, epoch, obj) {
		if (destroyed) return;
		if (epoch !== lastValidEpoch) {
			if (!isEpoch(epoch)) { reportMissingEpoch(method); return; }
			lastValidEpoch = epoch;
		}
		const msg = JSON.stringify(obj);
		if (!validator.acceptRaw(msg)) return;
		const topic = leaseTopicOf(wireTopic);
		leaseKey(topic);
		const target = destination(topic, obj.to);
		const bytes = Buffer.byteLength(msg) + (target === channel ? 0 : Buffer.byteLength(target));
		let lane = fencedLanes.get(topic);
		if (lane === undefined) {
			lane = { busy: false, scheduled: false, waiting: [] };
			fencedLanes.set(topic, lane);
		}
		if (!evictFencedForGlobalCap(bytes, lane)) {
			if (lane.waiting.length === 0 && !lane.busy && !lane.scheduled) fencedLanes.delete(topic);
			return;
		}
		let batch = lane.waiting[lane.waiting.length - 1];
		if (batch === undefined || batch.epoch !== epoch || batch.frames.length >= MAX_FENCED_FRAMES || batch.bytes + bytes > MAX_FENCED_BYTES) {
			if (lane.waiting.length >= MAX_FENCED_WAITING) {
				const dropped = lane.waiting.shift();
				fencedTotalBytes -= dropped.bytes;
				reportBacklog();
			}
			batch = { topic, epoch, expected: epoch + ' ' + instanceId, frames: [], channel: target, destinations: null, bytes: 0 };
			lane.waiting.push(batch);
		}
		if (target !== batch.channel && !batch.destinations) batch.destinations = Array(batch.frames.length).fill(batch.channel);
		if (batch.destinations) batch.destinations.push(target);
		batch.frames.push(msg);
		batch.bytes += bytes;
		fencedTotalBytes += bytes;
		if (!lane.busy && !lane.scheduled) {
			lane.scheduled = true;
			fencedReady.push([topic, lane]);
			if (!fencedScheduled) {
				fencedScheduled = true;
				microtask(flushFenced);
			}
		}
	}

	function flushFenced() {
		fencedScheduled = false;
		const ready = fencedReady;
		fencedReady = [];
		for (const [topic, lane] of ready) {
			lane.scheduled = false;
			if (!lane.busy && fencedLanes.get(topic) === lane) pumpFenced(topic, lane);
		}
	}

	/** Send the next batch of a lease topic once the previous one has settled. */
	function pumpFenced(topic, lane) {
		if (destroyed) {
			lane.waiting.length = 0;
			lane.busy = false;
			return;
		}
		const batch = lane.waiting.shift();
		if (batch === undefined) {
			lane.busy = false;
			if (fencedLanes.get(topic) === lane) fencedLanes.delete(topic);
			backlogReported = false;
			return;
		}
		fencedTotalBytes -= batch.bytes;
		lane.busy = true;
		sendFenced(batch, () => pumpFenced(topic, lane));
	}

	/**
	 * @param {FencedBatch} batch
	 * @param {() => void} done - runs once the call settled or was given up
	 */
	function sendFenced(batch, done) {
		if (destroyed) { done(); return; }
		let releaseAdmission;
		try { releaseAdmission = guardBreaker(b); } catch { done(); return; }
		afterSubscribed(releaseAdmission, (begin, failed) => {
			if (!begin()) return; // begin() already ran `done` through `abandoned`
			// A refused fence (another tenure is live) is a healthy Redis reply.
			let pending;
			try {
				if (batch.destinations) {
					const args = [];
					for (let i = 0; i < batch.frames.length; i++) {
						const target = batch.destinations[i];
						const shard = shardPublishing && target.startsWith(shardPrefix);
						args.push(shard ? 'SPUBLISH' : 'PUBLISH', shard ? driverPrefix + target : target, batch.frames[i]);
					}
					pending = evalCached(redis, SMOOTH_ROUTED_PUBLISH_SCRIPT, 1, leaseKey(batch.topic), batch.expected, ...args);
				} else {
					const shard = shardPublishing && batch.channel.startsWith(shardPrefix);
					pending = evalCached(redis, shard ? SMOOTH_SHARD_PUBLISH_SCRIPT : SMOOTH_PUBLISH_SCRIPT, 1, leaseKey(batch.topic),
						batch.expected, shard ? driverPrefix + batch.channel : batch.channel, ...batch.frames);
				}
			} catch (err) { failed(err); done(); return; }
			Promise.resolve(pending).then(() => { if (publishSucceeded) publishSucceeded(); done(); }, (err) => { failed(err); done(); });
		}, done);
	}

	let handlerFailedAt = -Infinity;
	let handlerFailures = 0;
	function reportHandlerFailure(kind, topic, err, id) {
		reportCommandError(options, err);
		handlerFailures++;
		const now = monotonicNow();
		const reported = now - handlerFailedAt < HANDLER_STREAK_MS;
		handlerFailedAt = now;
		if (reported) return;
		const redact = topic === null
			? true
			: (typeof id === 'string' && id ? [topic, id] : [topic]);
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.SMOOTH_HANDLER, {
			error: err,
			redact,
			attributes: { handler: HANDLER_BY_KIND[kind] ?? kind, failures: handlerFailures }
		});
	}

	async function observeHandler(result, kind, topic, id) {
		try {
			await result;
		} catch (err) {
			reportHandlerFailure(kind, topic, err, id);
		}
	}

	/** Call `report` for the first event of a streak, with the number seen since creation. */
	function oncePerStreak(report) {
		let lastAt = -Infinity;
		let count = 0;
		return (now, err) => {
			count++;
			const reported = now - lastAt < HANDLER_STREAK_MS;
			lastAt = now;
			if (!reported) report(count, err);
		};
	}
	// A subscriber reports every connection attempt that fails.
	const reportConnectionError = oncePerStreak((_errors, error) => {
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.SMOOTH_SUBSCRIBER, { error });
	});
	const reportUnlistedRoom = oncePerStreak((requests) => {
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.SMOOTH_ROOM_UNLISTED, { attributes: { requests } });
	});

	/** Admit up to MAX_PLAYER_FRAMES frames per player and room in a window. */
	function playerLimit(report) {
		// Frames sent in the current window, by room, then by player. The first
		// frame after a window clears it, so it needs no timer and never holds
		// more than the players of one window.
		/** @type {Map<string, Map<string, number>>} */
		const counts = new Map();
		let windowEnd = -Infinity;
		return (wireTopic, identity) => {
			const now = monotonicNow();
			if (now >= windowEnd) {
				counts.clear();
				windowEnd = now + PLAYER_WINDOW_MS;
			}
			// Cells share their room's count: moving between them must not raise it.
			const room = leaseTopicOf(wireTopic);
			let players = counts.get(room);
			if (players === undefined) counts.set(room, players = new Map());
			const sent = players.get(identity) ?? 0;
			if (sent >= MAX_PLAYER_FRAMES) {
				report(now);
				return false;
			}
			players.set(identity, sent + 1);
			return true;
		};
	}
	const admitCommands = playerLimit(oncePerStreak((batches) => {
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.SMOOTH_COMMANDS_DROPPED, { attributes: { batches } });
	}));
	const admitShot = playerLimit(oncePerStreak((shots) => {
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.SMOOTH_SHOTS_DROPPED, { attributes: { shots } });
	}));

	function notifyRelayGap() {
		if (destroyed || !handlers.onRelayGap) return;
		let result;
		try {
			result = handlers.onRelayGap();
		} catch (err) {
			reportHandlerFailure('onRelayGap', null, err);
			return;
		}
		if (result && typeof result.then === 'function') {
			result.then(undefined, (err) => reportHandlerFailure('onRelayGap', null, err));
		}
	}

	const subscriberRecovery = createSubscriberRecovery();

	/** @type {any} */
	let reopenTimer = null;
	let reopenMs = 0;

	function cancelReopen() {
		if (reopenTimer !== null) clearTimer(reopenTimer);
		reopenTimer = null;
	}

	function listens() {
		return Object.values(handlers).some((handler) => handler !== null);
	}

	// An instance whose visitors only watch relays nothing, so nothing else
	// would open its subscriber again.
	function scheduleReopen() {
		if (destroyed || reopenTimer !== null || !listens()) return;
		reopenMs = reopenMs === 0 ? REOPEN_FIRST_MS : Math.min(reopenMs * 2, REOPEN_MAX_MS);
		reopenTimer = setTimer(() => {
			reopenTimer = null;
			try { ensureSubscriber(); }
			catch (err) {
				// duplicate() refused. A client that was shut down stays that way;
				// one the application built may only have failed this once.
				if (redis.status === 'end') return;
				subscribeFailed(err);
				scheduleReopen();
			}
		}, reopenMs);
		reopenTimer.unref?.();
	}

	/** @param {unknown} err */
	function subscribeFailed(err) {
		reportCommandError(options, err);
		if (!subscribeFailing) {
			subscribeFailing = true;
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.SMOOTH_SUBSCRIBE, { error: err });
		}
	}

	/** Bring up the relay subscriber once; idempotent. */
	function ensureSubscriber() {
		subscriberRequired = true;
		if (subscriber || destroyed) return;
		const sub = shardMode && onCluster
			? guardSubscriber(client.duplicate({ enableReadyCheck: false, shardedSubscribers: true }), 'smooth-cluster', subscriberRecovery)
			: openSubscriber(client, 'smooth-cluster', subscriberRecovery);
		subscriber = sub;
		cancelReopen();
		let subReady = false;
		sub.on('error', (err) => reportConnectionError(monotonicNow(), err));
		sub.on(SUBSCRIBER_RESTORED, () => {
			if (destroyed || subscriber !== sub) return;
			if (!subReady) { inboundLost = true; return; }
			notifyRelayGap();
		});
		const receive = (ch, message) => {
			if (destroyed || subscriber !== sub) return;
			if (ch !== channel && ch !== inbox && !ch.startsWith(roomPrefix) && !(shardMode && ch.startsWith(shardPrefix))) return;
			if (!validator.acceptRaw(message)) return; // size cap before parse
			let parsed;
			try { parsed = JSON.parse(message); } catch { return; }
			if (!parsed || typeof parsed !== 'object') return;
			if (parsed.i === instanceId) return; // echo suppression
			const kind = parsed.k;
			const topic = parsed.t;
			// `topic` is the entity wire topic (`__smooth:`-prefixed). Validate
			// its shape directly - it must NOT go through the validator's
			// envelope-topic gate, which rejects the `__` prefix.
			if (typeof kind !== 'string' || !isValidBusTopic(topic)) return;
			const targeted = kind === KIND_ACK || kind === KIND_SYNC_REPLY;
			const base = leaseTopicOf(topic);
			if (shardMode && tagRequired && (base === '' || base[0] === '}')) return;
			if (!targeted) {
				if (roomTopics && !roomTopics.has(base)) return;
				if (ch !== channel && ch !== roomChannel(base) && (!shardMode || ch !== shardRoom(base))) return;
			} else if (ch !== inbox && ch !== channel && (!shardMode || ch !== shardInbox(base, instanceId))) return;
			let result;
			try {
				if (kind === KIND_COMMAND) {
					if (handlers.onCommand && typeof parsed.id === 'string' && Array.isArray(parsed.b)) {
						result = handlers.onCommand(topic, parsed.id, parsed.o, parsed.b);
					}
				} else if (kind === KIND_SYNC_REQUEST) {
					if (handlers.onSync && typeof parsed.id === 'string') {
						result = handlers.onSync(topic, parsed.id, parsed.o, parsed.c);
					}
				} else if (kind === KIND_SYNC_REPLY) {
					// Targeted: only the requester applies a reply addressed to it.
					if (parsed.to !== instanceId) return;
					if (handlers.onSyncReply && typeof parsed.c === 'string' && isEpoch(parsed.ep)) {
						result = handlers.onSyncReply(topic, parsed.c, parsed.p, parsed.ep);
					}
				} else if (kind === KIND_BROADCAST) {
					// The receiver keeps one watermark per logical topic: it drops a
					// lower epoch, and a repeated or regressing seq within an epoch.
					if (handlers.onBroadcast && typeof parsed.e === 'string' && isEpoch(parsed.ep)) {
						result = handlers.onBroadcast(topic, parsed.e, parsed.d, parsed.x, parsed.s, parsed.i, parsed.ep);
					}
				} else if (kind === KIND_ACK) {
					// Targeted: only the instance the commanding client is on applies it.
					if (parsed.to !== instanceId) return;
					if (handlers.onAck && typeof parsed.id === 'string' && isEpoch(parsed.ep)) {
						result = handlers.onAck(topic, parsed.id, parsed.p, parsed.ep);
					}
				} else if (kind === KIND_LEAVE) {
					if (handlers.onLeave && typeof parsed.id === 'string') {
						result = handlers.onLeave(topic, parsed.id, parsed.o, parsed.e === 1);
					}
				} else if (kind === KIND_SHOOT) {
					// A non-owner forwarded a client's shot; only the owner resolves it.
					// The payload carries the edge-measured DURATIONS (reach width + a
					// rewind age), never an absolute stamp, so the owner rebuilds the
					// rewind on its own ring axis without subtracting a foreign clock.
					if (handlers.onShoot && typeof parsed.id === 'string' && parsed.p && typeof parsed.p === 'object') {
						result = handlers.onShoot(topic, parsed.id, parsed.o, parsed.p);
					}
				}
				if (typeof result?.then === 'function') observeHandler(result, kind, topic, parsed.id);
			} catch (err) {
				reportHandlerFailure(kind, topic, err, parsed.id);
			}
		};
		sub.on('message', receive);
		if (shardMode) sub.on('smessage', (ch, message) => {
			if (ch.startsWith(driverPrefix)) receive(ch.slice(driverPrefix.length), message);
		});
		if (!roomTopics) sub.on('pmessage', (_pattern, ch, message) => receive(ch, message));
		async function subscribeChannels() {
			await sub.subscribe(channel, inbox);
			if (!roomTopics) return sub.psubscribe(roomPattern);
			const topics = [...roomTopics];
			for (let i = 0; i < topics.length && subscriber === sub; i += 32) {
				const group = topics.slice(i, i + 32);
				await sub.subscribe(...group.map(roomChannel));
				if (shardMode) {
					// One slot per command. Cells, base events and the recipient's
					// replies arrive on the same connection in fenced script order.
					await Promise.all(group.map(topic => sub.ssubscribe(shardRoom(topic), shardInbox(topic, instanceId))));
				}
			}
		}
		subscriberReady = subscribeChannels().then(() => {
			if (destroyed || subscriber !== sub) return null;
			subReady = true;
			subscribeFailing = false;
			reopenMs = 0;
			if (inboundLost) {
				inboundLost = false;
				notifyRelayGap();
			}
			return null;
		}, (err) => {
			// Failed subscribe: tear down so the next attempt starts fresh.
			closeConnection(sub);
			if (destroyed) return { error: err };
			if (subscriber === sub) {
				subscriber = null;
				subscriberReady = null;
				scheduleReopen();
			}
			inboundLost = true;
			subscribeFailed(err);
			return { error: err };
		});
	}

	// A topic's lease, epoch counter and snapshot share the `{topic}` hash tag,
	// so the scripts that touch them together run on one Cluster slot.

	/** Lease key for a logical topic's tick ownership; the value is `<epoch> <instanceId>`. */
	function leaseKey(topic) {
		return client.key('smooth:lease:{' + clusterTag(topic, tagRequired) + '}');
	}

	/** Epoch counter key for a logical topic (outlives its leases). */
	function epochKey(topic) {
		return client.key('smooth:epoch:{' + clusterTag(topic, tagRequired) + '}');
	}

	/** Snapshot key for a logical topic's warm-handoff state (one string blob). */
	function snapKey(topic) {
		return client.key('smooth:snap:{' + clusterTag(topic, tagRequired) + '}');
	}

	// A key prefix with an unmatched `{` moves the hash tag into the prefix and
	// splits a topic's keys across slots; on a Cluster every script would fail
	// with CROSSSLOT. Refuse it here instead.
	if (onCluster) {
		const outer = typeof redis.options?.keyPrefix === 'string' ? redis.options.keyPrefix : '';
		const probe = SMOOTH_TOPIC_PREFIX + 'probe';
		const lease = keySlot(outer + leaseKey(probe));
		if (lease !== keySlot(outer + epochKey(probe)) || lease !== keySlot(outer + snapKey(probe))) {
			throw new Error('smooth cluster: the key prefix contains an unmatched "{", which splits a topic\'s keys across Cluster slots; use a prefix without braces or with a complete {tag}');
		}
		if (typeof redis.on === 'function') {
			redis.on('-node', invalidatePubTarget);
			redis.on('+node', invalidatePubTarget);
			redis.on('node error', invalidatePubTarget);
			redis.on('reconnecting', invalidatePubTarget);
		}
	}

	return {
		/** The realtime `SmoothCluster` contract version this coordinator implements. */
		ownershipVersion: /** @type {1} */ (1),

		/** This instance's relay identity (random per coordinator, never reused). */
		instanceId,

		/**
		 * Register the inbound handlers and start the relay subscriber. The
		 * realtime layer calls this once per coordinator with:
		 *   - onCommand(wireTopic, identity, originInstance, batch): owner enqueues the forwarded batch.
		 *   - onSync(wireTopic, identity, originInstance, corr): owner ensures the entity and replies via sendSyncReply.
		 *   - onSyncReply(wireTopic, corr, payload, epoch): requester resolves the pending sync for `corr`.
		 *   - onBroadcast(wireTopic, event, data, excludeIdentity, seq, ownerInstance, epoch): every instance re-emits to local subscribers.
		 *   - onAck(wireTopic, identity, payload, epoch): the commanding client's instance delivers the ack to its local socket.
		 *   - onLeave(wireTopic, identity, originInstance, erased): owner drops the surrogate and broadcasts the remove.
		 *   - onShoot(wireTopic, identity, originInstance, payload): owner resolves a forwarded shot against its ring (the payload carries edge-measured durations).
		 *   - onRelayGap(): optional; frames may have been missed, called once every channel is subscribed again (not after a first subscribe that succeeds).
		 * Frames from the owner that carry no valid epoch are dropped.
		 * @param {{ onCommand?: Function, onSync?: Function, onSyncReply?: Function, onBroadcast?: Function, onAck?: Function, onLeave?: Function, onShoot?: Function, onRelayGap?: Function }} h
		 */
		onMessage(h) {
			handlers = {
				onCommand: typeof h.onCommand === 'function' ? h.onCommand : null,
				onSync: typeof h.onSync === 'function' ? h.onSync : null,
				onSyncReply: typeof h.onSyncReply === 'function' ? h.onSyncReply : null,
				onBroadcast: typeof h.onBroadcast === 'function' ? h.onBroadcast : null,
				onAck: typeof h.onAck === 'function' ? h.onAck : null,
				onLeave: typeof h.onLeave === 'function' ? h.onLeave : null,
				onShoot: typeof h.onShoot === 'function' ? h.onShoot : null,
				onRelayGap: typeof h.onRelayGap === 'function' ? h.onRelayGap : null
			};
			if (!listens()) cancelReopen();
			ensureSubscriber();
		},

		/**
		 * Forward a client's command batch to the topic's owner (fire-and-forget,
		 * ONE envelope so intra-batch order is preserved). Only the owner's
		 * onCommand handler acts on it.
		 * @param {string} wireTopic
		 * @param {string} identity - the commanding client's stable identity.
		 * @param {string} originInstance - the instance the client is connected to (for ack routing).
		 * @param {any[]} batch
		 */
		relayCommand(wireTopic, identity, originInstance, batch) {
			if (destroyed || !admitCommands(wireTopic, identity)) return;
			publish({ i: instanceId, k: KIND_COMMAND, t: wireTopic, id: identity, o: originInstance, b: batch });
		},

		/**
		 * Forward a client's shot to the topic's owner (fire-and-forget; the
		 * authoritative hit rides the owner's existing event broadcast back to
		 * every instance, so a shot needs no correlated reply). Only the owner's
		 * onShoot handler acts on it. The payload carries the EDGE-measured
		 * durations (`reach` width + a rewind `age`), never an absolute timestamp,
		 * so the owner rebuilds the rewind on its own ring axis without subtracting
		 * a clock it does not author.
		 * @param {string} wireTopic
		 * @param {string} shooterIdentity - the firing client's stable identity (its entity lives on the owner).
		 * @param {string} originInstance - the instance the client is connected to.
		 * @param {any} payload - `{ cmd, reach, rewindAge, detect? }`, all edge-measured.
		 */
		relayShoot(wireTopic, shooterIdentity, originInstance, payload) {
			if (destroyed || !admitShot(wireTopic, shooterIdentity)) return;
			publish({ i: instanceId, k: KIND_SHOOT, t: wireTopic, id: shooterIdentity, o: originInstance, p: payload });
		},

		/**
		 * Ask the topic's owner for the entity catalog (correlation request).
		 * The owner answers via sendSyncReply targeted at `originInstance` and
		 * correlated by `corr`.
		 * @param {string} wireTopic
		 * @param {string} identity
		 * @param {string} originInstance - this instance's id (where the reply must land).
		 * @param {string} corr - caller-minted correlation id for the awaiting request.
		 */
		requestSync(wireTopic, identity, originInstance, corr) {
			ensureSubscriber(); // so the targeted reply finds a live subscriber
			publish({ i: instanceId, k: KIND_SYNC_REQUEST, t: wireTopic, id: identity, o: originInstance, c: corr });
			if (!destroyed && roomTopics && isValidBusTopic(wireTopic) && !roomTopics.has(leaseTopicOf(wireTopic))) {
				reportUnlistedRoom(monotonicNow());
			}
		},

		/**
		 * Answer a sync request with the catalog, targeted at the requester.
		 * Published only while the tenure `epoch` names is live.
		 * @param {string} wireTopic
		 * @param {string} corr - the request's correlation id.
		 * @param {string} toInstance - the requester's instance id.
		 * @param {any} payload - the catalog reply (e.g. `{ ack, states }`).
		 * @param {string} epoch - the answering owner's epoch.
		 */
		sendSyncReply(wireTopic, corr, toInstance, payload, epoch) {
			publishFenced('sendSyncReply', wireTopic, epoch,
				{ i: instanceId, k: KIND_SYNC_REPLY, t: wireTopic, c: corr, to: toInstance, p: payload, ep: epoch });
		},

		/**
		 * Relay one of the owner's broadcasts (update / event / remove) to every
		 * other instance so they re-emit it to their local subscribers. Published
		 * only while the tenure `epoch` names is live. The owner emits to its OWN
		 * subscribers locally and echo-suppression keeps it from re-processing
		 * this relay.
		 * @param {string} wireTopic
		 * @param {string} event
		 * @param {any} data
		 * @param {string | undefined} excludeIdentity - author to exclude on the re-emitting side.
		 * @param {number} seq - per-topic sequence for receive-side dedup, shared by base and cell topics.
		 * @param {string} epoch - the owner's epoch.
		 */
		relayBroadcast(wireTopic, event, data, excludeIdentity, seq, epoch) {
			publishFenced('relayBroadcast', wireTopic, epoch,
				{ i: instanceId, k: KIND_BROADCAST, t: wireTopic, e: event, d: data, x: excludeIdentity, s: seq, ep: epoch });
		},

		/**
		 * Relay an ack to the single instance the commanding client is on.
		 * Published only while the tenure `epoch` names is live.
		 * @param {string} wireTopic
		 * @param {string} identity - the commanding client's identity (resolved to a local socket there).
		 * @param {string} toInstance - the instance the client is connected to.
		 * @param {any} payload - the ack payload.
		 * @param {string} epoch - the owner's epoch.
		 */
		relayAck(wireTopic, identity, toInstance, payload, epoch) {
			publishFenced('relayAck', wireTopic, epoch,
				{ i: instanceId, k: KIND_ACK, t: wireTopic, id: identity, to: toInstance, p: payload, ep: epoch });
		},

		/**
		 * Tell the owner a client left so it can drop the client's surrogate and
		 * broadcast the entity removal (the entity lives on the owner, the close
		 * fires on the forwarder).
		 * @param {string} wireTopic
		 * @param {string} identity
		 * @param {string} originInstance
		 * @param {boolean} [erased] - an erasure sent this leave, so the owner
		 *   takes the person out of the saved state as well.
		 */
		relayLeave(wireTopic, identity, originInstance, erased) {
			publish({ i: instanceId, k: KIND_LEAVE, t: wireTopic, id: identity, o: originInstance, ...(erased && { e: 1 }) });
		},

		/**
		 * Become (or stay) the topic's tick owner. Resolves `{ epoch, leaseMs }`
		 * when this instance holds the lease, null when another instance does.
		 * The caller passes its held epoch or null when it has none. A matching
		 * live lease continues without extension; otherwise a new epoch replaces
		 * any lease this instance left behind. With no second argument, the
		 * coordinator infers whether the caller still holds its tenure.
		 * Rejects on a Redis error, which never grants ownership.
		 * @param {string} wireTopic
		 * @param {string | null} [heldEpoch]
		 * @returns {Promise<{ epoch: string, leaseMs: number } | null>}
		 */
		async acquireOwner(wireTopic, heldEpoch) {
			if (destroyed) return null;
			const topic = leaseTopicOf(wireTopic);
			if (roomTopics && !roomTopics.has(topic)) return null;
			if (roomTopics && subscriberRequired) {
				ensureSubscriber();
				const failure = await subscriberReady;
				if (destroyed) return null;
				if (failure) throw failure.error;
			}
			const started = monotonicNow();
			const explicit = heldEpoch !== undefined;
			const keep = explicit ? (isEpoch(heldEpoch) ? heldEpoch : '') : heldTenureEpoch(topic, started);
			const previous = held.get(topic);
			const lk = leaseKey(topic);
			const ek = epochKey(topic);
			let reply;
			try {
				reply = await evalCached(redis, SMOOTH_ACQUIRE_SCRIPT, 2,
					lk, ek, instanceId, leaseMs, EPOCH_COUNTER_TTL_MS, keep);
			} catch (err) {
				if (held.get(topic) === previous) held.delete(topic);
				leaseFailed('acquireOwner', err);
				throw err;
			}
			leaseFailing = false;
			const tenure = held.get(topic);
			if (!Array.isArray(reply)) {
				if (tenure === previous) held.delete(topic);
				return null;
			}
			const epoch = String(reply[0]);
			const left = Number(reply[1]);
			if (!isEpoch(epoch) || !Number.isSafeInteger(left) || left < 1) {
				if (tenure === previous) held.delete(topic);
				throw new Error('smooth cluster: the acquire script answered a malformed lease');
			}
			// An older reply must not replace a grant the caller already received.
			if (tenure && (epoch.length < tenure.epoch.length || (epoch.length === tenure.epoch.length && epoch < tenure.epoch))) return null;
			// The guarantee keeps the same 2% margin as a full grant.
			const guaranteed = left - Math.floor(left / 50);
			const now = monotonicNow();
			if (explicit) {
				let deadline = started + guaranteed;
				// A repeating sync can get less time back than its current grant,
				// including a renewal that completed while this request was pending.
				if (tenure?.epoch === epoch) deadline = Math.max(deadline, tenure.deadline);
				if (destroyed || now >= deadline || (previous?.epoch === epoch && tenure?.epoch !== epoch)) {
					handBack(topic, epoch);
					return null;
				}
				if (held.size >= MAX_HELD_SWEEP && tenure === undefined) pruneHeld(now);
				held.set(topic, { epoch, deadline, margin: 0 });
				return { epoch, leaseMs: guaranteed };
			}
			// Older callers do not name a tenure, so keep the early cutoff and
			// hand back a lease whose reply sat too long in the command queue.
			const deadline = started + guaranteed - holdMarginMs;
			if (epoch === keep) {
				// A continuing tenure must also reach the caller before the
				// deadline it already holds, or the caller has demoted.
				if (destroyed || tenure === undefined || tenure.epoch !== epoch || now >= tenure.deadline || now >= deadline) {
					handBack(topic, epoch);
					return null;
				}
				if (deadline < tenure.deadline) tenure.deadline = deadline;
				return { epoch, leaseMs: guaranteed };
			}
			if (destroyed || now >= deadline) {
				handBack(topic, epoch);
				return null;
			}
			if (held.size >= MAX_HELD_SWEEP) pruneHeld(now);
			held.set(topic, { epoch, deadline, margin: holdMarginMs });
			return { epoch, leaseMs: guaranteed };
		},

		/**
		 * Extend this instance's live tenure `epoch`. Resolves the same shape and
		 * epoch when it was still live and held, null when it expired, another
		 * tenure replaced it, or the reply came back after the caller's deadline
		 * (the tenure is then handed back). An expired lease is never recreated.
		 * Rejects on a Redis error.
		 * @param {string} wireTopic
		 * @param {string} epoch
		 * @returns {Promise<{ epoch: string, leaseMs: number } | null>}
		 */
		async renewOwner(wireTopic, epoch) {
			if (destroyed) return null;
			if (!isEpoch(epoch)) { reportMissingEpoch('renewOwner'); return null; }
			const topic = leaseTopicOf(wireTopic);
			const started = monotonicNow();
			if (heldTenureEpoch(topic, started) !== epoch) {
				handBack(topic, epoch);
				return null;
			}
			const lk = leaseKey(topic);
			const ek = epochKey(topic);
			let renewed;
			try {
				renewed = await evalCached(redis, SMOOTH_RENEW_SCRIPT, 2,
					lk, ek, epoch + ' ' + instanceId, leaseMs, EPOCH_COUNTER_TTL_MS, epoch);
			} catch (err) {
				if (held.get(topic)?.epoch === epoch) held.delete(topic);
				leaseFailed('renewOwner', err);
				throw err;
			}
			leaseFailing = false;
			const tenure = held.get(topic);
			if (Number(renewed) !== 1) {
				if (tenure?.epoch === epoch) held.delete(topic);
				return null;
			}
			if (destroyed || tenure === undefined || tenure.epoch !== epoch || monotonicNow() >= tenure.deadline) {
				handBack(topic, epoch);
				return null;
			}
			tenure.deadline = Math.max(tenure.deadline, started + grantedLeaseMs - tenure.margin);
			return { epoch, leaseMs: grantedLeaseMs };
		},

		/**
		 * Release this instance's tenure `epoch` so a sibling can take over within
		 * a renew cycle instead of waiting out the TTL. Releases nothing when the
		 * lease names another tenure, so a late release never frees a successor.
		 * Best-effort: never throws, resolves true when released, false otherwise.
		 * @param {string} wireTopic
		 * @param {string} epoch
		 * @returns {Promise<boolean>}
		 */
		async releaseOwner(wireTopic, epoch) {
			if (destroyed) return false;
			if (!isEpoch(epoch)) { reportMissingEpoch('releaseOwner'); return false; }
			const topic = leaseTopicOf(wireTopic);
			if (held.get(topic)?.epoch === epoch) held.delete(topic);
			try {
				const released = await evalCached(redis, SMOOTH_RELEASE_SCRIPT, 1, leaseKey(topic), epoch + ' ' + instanceId);
				return Number(released) === 1;
			} catch {
				return false;
			}
		},

		/**
		 * Diagnostic read of the topic's current owner instance id. Best-effort:
		 * never throws, resolves null when unowned or on a Redis error.
		 * @param {string} wireTopic
		 * @returns {Promise<string | null>}
		 */
		async currentOwner(wireTopic) {
			if (destroyed) return null;
			try {
				const value = await redis.get(leaseKey(leaseTopicOf(wireTopic)));
				if (typeof value !== 'string') return null;
				const sep = value.indexOf(' ');
				return sep > 0 ? value.slice(sep + 1) : null;
			} catch {
				return null;
			}
		},

		/**
		 * Persist a topic's catalog as its warm-handoff snapshot so a sibling
		 * that takes over after this owner dies can seed entities from their last
		 * state instead of resetting them to `initial`. Written only while the
		 * tenure `epoch` names is live, so a replaced owner cannot overwrite its
		 * successor's state. Best-effort - breaker-guarded, never throws, and
		 * expires after `snapshotTtlMs` (refreshed on every write).
		 * @param {string} wireTopic
		 * @param {any} payload - the owner's catalog (`Array<{ key, state }>`).
		 * @param {string} epoch - the owner's epoch.
		 * @returns {Promise<void>}
		 */
		async writeSnapshot(wireTopic, payload, epoch) {
			if (destroyed || typeof wireTopic !== 'string') return;
			if (!isEpoch(epoch)) { reportMissingEpoch('writeSnapshot'); return; }
			let encoded;
			try { encoded = JSON.stringify(payload); } catch { return; }
			if (encoded === undefined || destroyed) return;
			const topic = leaseTopicOf(wireTopic);
			let lk, sk;
			try { lk = leaseKey(topic); sk = snapKey(topic); } catch { return; }
			try { guardBreaker(b); } catch { return; }
			try {
				await evalCached(redis, SMOOTH_SNAPSHOT_SCRIPT, 2, lk, sk, epoch + ' ' + instanceId, encoded, snapshotTtlMs);
				if (b) b.success();
			} catch (err) { if (b) b.failure(err); }
		},

		/**
		 * Read a topic's warm-handoff snapshot (the catalog the last live owner
		 * persisted), or null when absent, expired, or on a Redis/parse error. A
		 * fresh owner calls this on acquire to seed entities from their last known
		 * state. Best-effort: never throws.
		 * @param {string} wireTopic
		 * @returns {Promise<any>}
		 */
		async readSnapshot(wireTopic) {
			if (destroyed || typeof wireTopic !== 'string') return null;
			let key;
			try { key = snapKey(leaseTopicOf(wireTopic)); } catch { return null; }
			try { guardBreaker(b); } catch { return null; }
			let raw;
			try {
				raw = await redis.get(key);
				if (b) b.success();
			} catch (err) {
				if (b) b.failure(err);
				return null;
			}
			try { return raw == null ? null : JSON.parse(raw); } catch { return null; }
		},

		/** Tear down the subscriber and drop queued relays. Idempotent. */
		destroy() {
			if (destroyed) return;
			destroyed = true;
			subscriberRecovery.reset();
			cancelReopen();
			invalidatePubTarget();
			if (onCluster && typeof redis.off === 'function') {
				redis.off('-node', invalidatePubTarget);
				redis.off('+node', invalidatePubTarget);
				redis.off('node error', invalidatePubTarget);
				redis.off('reconnecting', invalidatePubTarget);
			} else if (onCluster && typeof redis.removeListener === 'function') {
				redis.removeListener('-node', invalidatePubTarget);
				redis.removeListener('+node', invalidatePubTarget);
				redis.removeListener('node error', invalidatePubTarget);
				redis.removeListener('reconnecting', invalidatePubTarget);
			}
			fencedReady = [];
			for (const lane of fencedLanes.values()) lane.waiting.length = 0;
			fencedLanes.clear();
			fencedTotalBytes = 0;
			held.clear();
			leaseTopics.clear();
			for (const cancel of waitingPublishes) cancel();
			handlers = {
				onCommand: null, onSync: null, onSyncReply: null,
				onBroadcast: null, onAck: null, onLeave: null, onShoot: null,
				onRelayGap: null
			};
			if (subscriber) {
				const s = subscriber;
				subscriber = null;
				subscriberReady = null;
				// quit() would wait for a Redis that is away and keep reconnecting.
				closeConnection(s);
			}
		}
	};
}
