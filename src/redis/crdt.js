/**
 * Redis-backed cluster coordinator for conflict-free documents
 * (`svelte-realtime` `live.doc` / `live.map` / `live.array`).
 *
 * The document replica itself lives in the adapter
 * (`svelte-adapter-uws/plugins/crdt/replica`) and is owned per instance by the
 * realtime layer. This module is pure transport: it carries applied updates
 * between instances so every instance's replica converges, answers a
 * cold-joining instance's sync request with whatever a live peer holds beyond
 * the persisted snapshot, repairs the replicas after the relay lost traffic,
 * and coordinates snapshot writers with a per-topic lease.
 *
 * The model, and why it is correct:
 *
 *   - **Per-instance replicas, no fan-out hop.** Every instance holds its own
 *     replica of each locally-subscribed document and serves its own
 *     subscribers directly. There is no per-topic "owner" that every edit must
 *     round-trip through, and no single point of failure for serving reads.
 *   - **Relay everything, converge everywhere.** When an instance applies an
 *     update from one of its clients it relays the opaque bytes here; every
 *     other instance applies them to its own replica and fans them out to its
 *     own subscribers. Because the merge is commutative and idempotent, order
 *     and overlap do not matter, so every replica converges to the same value.
 *   - **Repair after a lost relay.** Pub/sub is fire-and-forget: a relay the
 *     breaker refused or Redis failed, and a message published while a peer's
 *     or this instance's subscriber was reconnecting, never arrive. When Redis
 *     accepts a publish while subscribers are offline, the publish resolves as
 *     a success and nothing marks the topic as unrelayed on the editor. Once
 *     the relay works again the coordinator runs a two-way resync for each
 *     affected topic: it broadcasts the replica's full state when peers may
 *     lack local edits (peers merge it) and asks every peer for its full state
 *     (this instance merges the replies). The request carries a digest of
 *     this replica's full state, and a peer whose state encodes to the same
 *     digest answers empty, so a round over converged replicas moves no
 *     document bytes. Because a peer may have missed edits Redis accepted while
 *     subscribers were down, the round tracks the peers' digests and broadcasts
 *     the final merged state once when the round ends if any peer differed; if
 *     a non-empty resync reply arrives after its round has ended (delayed past
 *     the window or re-sent after a failed reply publish) and the post-merge
 *     local state differs from what the peer sent, a follow-up round pushes
 *     the converged state. Once a full-state push has been confirmed, a late
 *     reply to that round or an earlier one only needs another push if it
 *     actually changes the local replica.
 *     Merging is idempotent, so a resync never harms a replica that lost
 *     nothing. Triggers: the breaker closing or probing, the subscriber
 *     restoring its channel, a failed or refused publish (retried with a
 *     backoff when nothing else signals recovery), and a freshly acquired
 *     persist lease. A lost sync reply is not a resync: the coordinator answers
 *     that requester again on recovery. A receiver that has to drop an envelope
 *     arriving in parts (its reassembly buffer is full, or the parts stopped
 *     arriving) resyncs that topic too.
 *   - **Snapshot writes use a cooperative lease.** After `acquirePersist`
 *     grants the lease, a slow external store can outlive it and replace
 *     a successor's snapshot. A live peer that retains missing edits can
 *     supply them during sync.
 *   - **Sync before the first write.** A replica only holds what reached it,
 *     so a freshly acquired lease (or one renewed while a resync for the topic
 *     is running) waits for a sync round - bounded to a third of the lease TTL
 *     - before the write is allowed; whatever the round merged also schedules
 *     a store of the converged state. A topic whose own edits have not reached
 *     the peers, or whose round could not reach them, refuses persistence
 *     (rejects, so the schedule retries and the replica stays loaded) until a
 *     resync delivered them.
 *   - **Documents past the relay limit.** A stored snapshot is replaced,
 *     not merged, so two instances writing replicas that differ would erase
 *     each other's edits in turn. A replica whose state the relay cannot
 *     push is written only after a round in which every peer answered that
 *     it holds the same state or nothing. Once a peer holds a different
 *     state, or a sync request or reply cannot be sent at all, the sender
 *     and the requester it was answering reject the topic's persistence
 *     until they restart, keeping the replica and its edits loaded. Each
 *     such topic is reported to onError once.
 *   - **Cold-join freshness.** A persisted snapshot is only as fresh as the
 *     last debounced store. When an instance cold-loads a topic it loads the
 *     snapshot AND broadcasts a sync request carrying its state vector; any
 *     instance holding the topic replies with exactly the updates the joiner
 *     lacks. The joiner applies the reply on top of the snapshot - idempotent,
 *     so applying both is always safe - closing the staleness gap whenever a
 *     live peer exists. A state vector grows with the document's history,
 *     so a request too large for the relay is replaced by a resync round,
 *     whose request carries none.
 *
 * The coordinator reads a replica's state through the realtime layer's own
 * `onSyncRequest` handler: asked for the diff against an empty state vector on
 * a local reply address, the handler answers synchronously through
 * `sendSyncReply` with the full state, and no answer means the instance no
 * longer holds the topic. A resync request carries a round id (`c`), the
 * sha256 digest of the requester's full state (`h`) and asks every peer to
 * answer (`a: 1`); a peer holding nothing or the same state answers with an empty
 * reply, so on a standalone server, where PUBLISH reports how many subscribers
 * received the request, a round ends as soon as every peer answered with that
 * round's id. Peers that predate these fields answer as for a cold join: their
 * edits are merged and the round runs to the end of its window.
 *
 * The relay channel carries opaque CRDT bytes between TRUSTED instances: a
 * peer has already authorized its client's write before relaying (the realtime
 * `live.doc` guard runs at the update boundary), so relayed updates are
 * pre-authorized and are not re-checked here - the same peer-trust model the
 * cursor and presence relays use. Defense against a foreign publisher on a
 * shared Redis is the bus validator (size cap + shape check) plus the
 * app-key-prefixed channel name; the channel is not `__`-prefixed, so it rides
 * the bus untouched.
 *
 * @module svelte-adapter-uws-extensions/redis/crdt
 */

import { createHash } from 'node:crypto';
import { randomBytes, setTimer, clearTimer, setIntervalTimer, clearIntervalTimer, setImmediateTimer, monotonicNow } from '../shared/runtime.js';
import { guardBreaker, noCancellation } from '../shared/breaker-admission.js';
import { evalCached } from '../shared/eval-cached.js';
import { createBusValidator } from '../shared/bus-validate.js';
import { LEASE_RENEW_SCRIPT, LEASE_RELEASE_SCRIPT } from '../shared/lease-scripts.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { emitRegisteredFailure } from '../shared/diagnostic.js';
import { keepClientCommandDataOutOfErrors, reportCommandError, withoutCommandData } from '../shared/command-errors.js';
import { openSubscriber, createSubscriberRecovery, SUBSCRIBER_RESTORED } from '../shared/redis-subscriber.js';
import { followSlotOwners, isCluster, keySlot } from '../shared/cluster.js';
import { TopicPublish } from '../shared/topic-publish.js';
import { operationError } from '../shared/errors.js';
import { allOf, defineOptions, option, timerCeiling } from '../shared/options.js';
import { handleRejection, synchronous } from '../shared/callbacks.js';

/** Relay wire envelope version for base64 binary payloads. */
const ENVELOPE_VERSION = 2;
// A streak of incompatible frames ends after this long without one.
const VERSION_STREAK_MS = 60_000;
// A streak of throwing relay handlers ends after this long without one.
const HANDLER_STREAK_MS = 60_000;
/** Shared empty byte view for empty diffs, replies, and state vectors. */
const EMPTY_BYTES = new Uint8Array(0);
const BASE64_INVALID_CHAR = /[^A-Za-z0-9+/]/;

/** Relay message kinds (the `k` field on every envelope). */
const KIND_UPDATE = 'u';
const KIND_SYNC_REQUEST = 'sreq';
const KIND_SYNC_REPLY = 'srep';
/** One slice of an envelope larger than `maxEnvelopeBytes`. */
const KIND_PART = 'part';

// A counter that expired or was lost starts again above every earlier fence,
// because it never falls behind the server time in microseconds.
const MINT_FENCE = `
pcall(redis.replicate_commands)
local function mint(key)
  local time = redis.call('TIME')
  local fence = math.max(tonumber(redis.call('GET', key) or 0) + 1, time[1] * 1000000 + time[2])
  fence = string.format('%.0f', fence)
  redis.call('SET', key, fence, 'EX', 86400)
  return fence
end
`;
const PERSIST_FENCE_SCRIPT = MINT_FENCE + 'return mint(KEYS[1])';

/**
 * Atomically acquire (or upgrade an un-scoped lease owned by this instance) and
 * mint a fencing token in the same Redis Cluster hash slot.
 *
 * KEYS[1] = persist lease key
 * KEYS[2] = monotonic fence counter key (co-located hash slot)
 * ARGV[1] = instanceId
 * ARGV[2] = unique per-lease owner token
 * ARGV[3] = persistLeaseMs
 * ARGV[4] = fence of this instance's last lease, or ''
 *
 * Returns {acquired (0|1), fresh (0|1), fence (decimal string|0), again (0|1)}.
 * `again` means that the counter still held ARGV[4]. That is a hint, not proof
 * that nobody wrote in between: `acquirePersist` takes no fence, and a failover
 * can lose one.
 */
const PERSIST_ACQUIRE_FENCED_SCRIPT = MINT_FENCE + `
local cur = redis.call('GET', KEYS[1])
if cur and cur ~= ARGV[1] then return {0, 0, 0, 0} end
local again = redis.call('GET', KEYS[2]) == ARGV[4]
local fence = mint(KEYS[2])
redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
return {1, cur and 0 or 1, fence, again and 1 or 0}
`;

/**
 * Single-key fallback for Cluster topics whose syntax prevents co-locating the
 * fence counter in the same hash slot (unmatched '}' in the topic name).
 */
const PERSIST_ACQUIRE_SINGLE_SCRIPT = `
local cur = redis.call('GET', KEYS[1])
if not cur then
  redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
  return {1, 1}
end
if cur == ARGV[1] then
  redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
  return {1, 0}
end
return {0, 0}
`;

// Bounds on the envelopes being reassembled from parts: base64 characters
// held across all of them, how many at once, and how long one may take.
// When a bound is hit, the sender most over its fair share gives way, the
// sender of the arriving part included, so only a sender holding more than
// its share of a full buffer ever loses an envelope to make room.
const PART_BUFFER_MAX_CHARS = 64 * 1024 * 1024;
// What one sender's envelopes may hold at once, which also caps the largest
// envelope (see partsFit).
const PART_SENDER_MAX_CHARS = 48 * 1024 * 1024;
const PART_ASSEMBLIES_MAX = 256;
const PART_TIMEOUT_MS = 30000;
// Envelopes dropped while their parts were arriving, remembered so their
// remaining parts do not start a new assembly that can never complete.
const PART_DROPPED_MAX = 1024;

/** startRound's answer when the breaker refused the round. */
const REFUSED = Symbol('refused');

// A persist callback that never settles would renew its lease for good and keep
// every other worker from saving. svelte-realtime gives its hooks 60 seconds.
const PERSIST_LIMIT_MS = 120000;
const MAX_TIMER_MS = 2147483647;

// Retry cadence for a resync the relay could not carry, when no breaker
// transition or subscriber restore signals recovery first.
const RESYNC_RETRY_FIRST_MS = 1000;
const RESYNC_RETRY_MAX_MS = 30000;

// Resync rounds whose publishes may be in flight at once, so a recovery over
// many held documents does not encode and publish them all in one task.
const RESYNC_CONCURRENCY = 8;

// The topics remembered for a resync are swept for ones no longer held once
// the set grows past this, then past twice its size after the last sweep.
const KNOWN_SWEEP_MIN = 1024;
// Topic checks one sweep step makes before yielding the event loop; when
// `hasTopic` is omitted, each check encodes a document's full state.
const SWEEP_SLICE = 64;

/** Whether `value` is a supported binary payload (Uint8Array/Buffer or byte array). */
function isBytesLike(value) {
	return value instanceof Uint8Array || Array.isArray(value);
}

function isThenable(value) {
	return typeof value?.then === 'function';
}

/** Encode a Uint8Array (zero-copy view) or byte array to standard base64. */
function encodeBase64(bytes) {
	if (Buffer.isBuffer(bytes)) return bytes.toString('base64');
	if (bytes instanceof Uint8Array) {
		return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString('base64');
	}
	return Buffer.from(bytes).toString('base64');
}

/** Check the wire form without allocating a buffer for rejected versions. */
function validBase64(str) {
	const len = str.length;
	if (len === 0) return true;
	if ((len & 3) !== 0) return false;
	let end = len;
	if (str.charCodeAt(end - 1) === 61) {
		end--;
		if (str.charCodeAt(end - 1) === 61) end--;
	}
	const body = end === len ? str : str.slice(0, end);
	return !BASE64_INVALID_CHAR.test(body);
}

/**
 * Decode a standard padded base64 string into a Uint8Array (zero-copy view
 * over the decoded Buffer), or null when malformed.
 * @param {string} str
 * @returns {Uint8Array | null}
 */
function decodeBase64(str) {
	if (str.length === 0) return EMPTY_BYTES;
	if (!validBase64(str)) return null;
	const buf = Buffer.from(str, 'base64');
	return new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength);
}

/**
 * Decode a base64 field or reuse the bytes already decoded during assembly.
 * @param {unknown} value
 * @returns {Uint8Array | null}
 */
function decodeField(value) {
	if (value instanceof Uint8Array) return value;
	return typeof value === 'string' ? decodeBase64(value) : null;
}

/** Digest of a replica's full state, so a peer holding the same state can say so without sending it. */
function digestOf(bytes) {
	let view;
	if (bytes instanceof Uint8Array) {
		view = bytes;
	} else if (bytes instanceof ArrayBuffer) {
		view = new Uint8Array(bytes);
	} else if (ArrayBuffer.isView(bytes)) {
		view = new Uint8Array(bytes.buffer, bytes.byteOffset, bytes.byteLength);
	} else {
		view = Uint8Array.from(bytes);
	}
	return createHash('sha256').update(view).digest('base64');
}

/**
 * Whether an envelope sent as `of` parts, the longest `partChars` characters
 * long, fits what a receiver holds for one sender. The sender refuses an
 * envelope by the same rule the receiver drops it by.
 */
function partsFit(partChars, of) {
	return partChars * of <= PART_SENDER_MAX_CHARS;
}

/** Coerce a positive-number option, else the default. */
function positive(v, fallback) {
	return typeof v === 'number' && Number.isFinite(v) && v > 0 ? v : fallback;
}

/**
 * @typedef {Object} CrdtClusterOptions
 * @property {number} [persistLeaseMs=6000] - Per-topic persist-lease TTL. The
 *   lease coordinates snapshot writers for a topic. The TTL should
 *   exceed the document's `debounceWait` so the holder keeps renewing across
 *   scheduled stores and the lease only rotates when the holder goes quiet or
 *   dies. Default 6s suits the 2s document debounce default. A freshly
 *   acquired lease waits up to a third of it for the sync round.
 * @property {number} [maxEnvelopeBytes=1048576] - Reject inbound relay
 *   messages larger than this BEFORE JSON.parse. Defends against a bus-side
 *   DoS on shared-Redis deployments. A larger envelope (a big update or full
 *   document state) is sent as parts that each fit, so every instance must
 *   use the same value.
 * @property {import('../shared/breaker.js').CircuitBreaker} [breaker] - Optional
 *   circuit breaker; while it is open no relay is published, and every topic
 *   whose traffic it refused is resynced with the peers once it lets traffic
 *   through again.
 * @property {(err: unknown) => void} [onError] - Observe a failed message handler,
 *   a failed subscription (the subscriber reopens and resyncs), or a
 *   relay envelope too large to send even in parts (code
 *   `RELAY_ENVELOPE_TOO_LARGE`, once per held document; see the module
 *   comment for when such a document is persisted).
 * @property {any} [metrics] - Optional Prometheus metrics registry for
 *   sync-window and persist-lease counters.
 */

const validateOptions = defineOptions({
	factory: 'createCrdtCluster',
	label: 'crdt cluster',
	types: 'CrdtClusterOptions in redis/crdt.d.ts'
}, {
	// A Redis PX lease, and a third of it paces the sync-window timers.
	persistLeaseMs: allOf(option.positiveInteger, timerCeiling({ scale: 1 / 3 })),
	maxEnvelopeBytes: option.known,
	breaker: option.collaborator,
	onError: option.function,
	metrics: option.collaborator
});

/**
 * Create the cluster coordinator. Attach it to the platform the same way the
 * other Redis plugins are wired (`platform.crdt = createCrdtCluster(client)`)
 * and `bus.wrap` forwards it; the realtime `live.doc` layer detects
 * `platform.crdt` and routes the relay / cold-join / persist-gating through it.
 * Without it, `live.doc` runs single-instance.
 *
 * @param {import('./index.js').RedisClient} client
 * @param {CrdtClusterOptions} [options]
 */
export function createCrdtCluster(client, options = {}) {
	keepClientCommandDataOutOfErrors(client);
	options = validateOptions(options ?? {});
	const redis = client.redis;
	const channel = client.key('crdt:events');
	const instanceId = randomBytes(8).toString('hex');
	// Where a local state read is answered; never a peer's (hex) identity.
	const localReplyTo = 'local:' + instanceId;
	const persistLeaseMs = positive(options.persistLeaseMs, 6000);
	const syncWindowMs = Math.max(1, Math.floor(persistLeaseMs / 3));
	// PUBLISH counts every receiver only on a standalone server; a Cluster
	// reports the receiving node's subscribers alone.
	const countsReceivers = !isCluster(redis);
	const routeRounds = followSlotOwners(redis);
	// There the instances that answered a whole sync window stand in for the
	// count, together with those heard since. They are only valid for the
	// subscription they were heard on.
	/** @type {Set<string>} */
	const peers = new Set();
	let subscription = 0;
	let peersSince = -1;
	const validator = createBusValidator({
		label: 'crdt cluster',
		maxBytes: options.maxEnvelopeBytes,
		allowSystemTopics: false,
		allowedSystemTopics: []
	});
	const b = options.breaker;
	const m = options.metrics;
	const mSyncIncomplete = m?.counter('crdt_sync_window_incomplete_total', 'CRDT resync windows that closed before every counted relay subscriber replied');
	const mLeaseRenewals = m?.counter('crdt_persist_lease_renewals_total', 'CRDT persist lease periodic renewals that succeeded');
	const mLeaseLost = m?.counter('crdt_persist_lease_lost_total', 'CRDT persist leases lost before persistence completed');

	/** @type {Set<() => void>} active withPersistLease renewal abort hooks */
	const activePersistLeases = new Set();

	/** @type {{ onUpdate: Function | null, onSyncRequest: Function | null, onSyncReply: Function | null, hasTopic: Function | null }} */
	let handlers = { onUpdate: null, onSyncRequest: null, onSyncReply: null, hasTopic: null };
	let wired = false;
	/** @type {any} */
	let subscriber = null;
	/** @type {Promise<any> | null} */
	let subscriberReady = null;
	// Set when the subscriber missed traffic it will not get back by itself.
	let inboundLost = false;
	// One report per failure streak: every relay retries a failed subscribe.
	let subscribeFailing = false;
	let destroyed = false;

	/** @type {Map<string, string>} topic -> declKey, for every topic seen held */
	const known = new Map();
	/**
	 * Topics whose newly acquired lease has not yet been returned as fresh by
	 * `acquirePersistDetailed`. Dropped with the rest of a topic's state when
	 * the topic is forgotten, so a lease abandoned after a rejected barrier
	 * does not stay here.
	 * @type {Set<string>}
	 */
	const freshLeases = new Set();
	/** @type {Map<string, string>} topic -> fence of the last lease this instance took after a sync */
	const lastFences = new Map();
	let sweepAt = KNOWN_SWEEP_MIN;
	/** @type {Iterator<[string, string]> | null} the sweep in progress */
	let sweeping = null;
	/** @type {Map<string, number>} topics holding local edits the peers may lack -> when last marked */
	const unrelayed = new Map();
	let marks = 0;
	/** @type {Map<string, Set<Promise<number | null>>>} topic -> update publishes Redis has not confirmed */
	const inflight = new Map();
	/** @type {Set<string>} topics whose replica may lack edits the peers sent */
	const stale = new Set();
	/** @type {Map<string, Error>} topics the relay cannot keep in sync -> the error reported for them */
	const oversize = new Map();
	/** @type {Map<string, Error>} topics whose local state the relay cannot carry to the peers -> why */
	const unpushable = new Map();
	/** @type {Set<string>} topics already reported as too large for the relay */
	const reported = new Set();
	/** @type {Map<string, number>} topics with a cold-join request awaiting replies -> until when */
	const joining = new Map();
	/** @type {Map<string, Map<string, { declKey: string, v: Uint8Array | number[], c: string | undefined }>>} topic -> requester -> a sync reply the relay lost */
	const owed = new Map();
	/** @type {WeakMap<object, Uint8Array | number[]>} sync reply envelope -> the state vector it answered */
	const replyVectors = new WeakMap();
	/** @type {Set<string>} topics waiting for a resync round */
	const queue = new Set();
	let activeRounds = 0;
	/** @type {Map<string, any>} topic -> the resync round in flight */
	const rounds = new Map();
	// Round IDs are opaque to peers, which echo them. Their ordering lets
	// each topic retain just its latest confirmed full-state push.
	let roundNumber = 0;
	/** @type {Map<string, { confirmed: number }>} topic -> push history for its held replica */
	const pushedRounds = new Map();
	/** @type {Set<any>} resync rounds whose breaker admission has not settled yet */
	const unsettledRounds = new Set();
	/** @type {Set<() => void>} parked publish admissions waiting on subscriberReady */
	const waitingPublishes = new Set();
	/** @type {any} */
	let retryTimer = null;
	let retryMs = 0;
	/** @type {unknown} */
	let lastRelayError = null;
	// Counts the relays the breaker refused, so a loop can tell that the
	// breaker just refused one; a relay lost for any other reason concerns
	// its own topic only.
	let breakerRefusals = 0;
	/** @type {{ declKey: string, topic: string, bytes: any } | null} */
	let capture = null;
	/** @type {{ declKey: string, topic: string, to: string, c: string | undefined, v: Uint8Array | number[], replied: boolean } | null} */
	let answering = null;

	/** Remember a topic this instance holds, so a recovery can resync it. */
	function remember(declKey, topic) {
		if (typeof declKey !== 'string' || typeof topic !== 'string') return;
		if (known.get(topic) !== declKey) {
			pushedRounds.delete(topic);
			known.set(topic, declKey);
		}
		if (known.size > sweepAt && sweeping === null) {
			sweeping = known.entries();
			setImmediateTimer(sweep);
		}
	}

	/**
	 * Lightweight check for whether this instance currently holds the topic.
	 * Uses the host's `hasTopic` hook when provided to avoid encoding full
	 * document state merely to test liveness; falls back to `readState`.
	 */
	function isTopicHeld(declKey, topic) {
		if (handlers.hasTopic) {
			try {
				return Boolean(handlers.hasTopic(declKey, topic));
			} catch {
				return false;
			}
		}
		return readState(declKey, topic) !== null;
	}

	/**
	 * Forget the remembered topics this instance no longer holds, a slice per
	 * event-loop turn so a large set never stalls the loop.
	 */
	function sweep() {
		if (destroyed || sweeping === null) { sweeping = null; return; }
		let reads = 0;
		while (reads < SWEEP_SLICE) {
			const next = sweeping.next();
			if (next.done) {
				sweeping = null;
				sweepAt = Math.max(KNOWN_SWEEP_MIN, known.size * 2);
				return;
			}
			const [topic, declKey] = next.value;
			if (rounds.has(topic) || unrelayed.has(topic) || stale.has(topic) || queue.has(topic)) continue;
			reads++;
			if (!isTopicHeld(declKey, topic)) forget(topic);
		}
		setImmediateTimer(sweep);
	}

	/**
	 * Read the local replica's full state through the realtime handler (see the
	 * module comment), or null when this instance does not hold the topic.
	 * @returns {Uint8Array | number[] | null}
	 */
	function readState(declKey, topic) {
		const h = handlers.onSyncRequest;
		if (!h) return null;
		const prev = capture;
		const slot = { declKey, topic, bytes: null };
		capture = slot;
		try {
			const res = h(declKey, topic, EMPTY_BYTES, localReplyTo);
			// Only what the handler sent synchronously counts.
			handleRejection(res);
		} catch {
			/* a handler that throws holds nothing readable */
		} finally {
			capture = prev;
		}
		return isBytesLike(slot.bytes) ? slot.bytes : null;
	}

	/** Drop everything remembered about a topic this instance no longer holds. */
	function forget(topic) {
		known.delete(topic);
		lastFences.delete(topic);
		freshLeases.delete(topic);
		owed.delete(topic);
		stale.delete(topic);
		unrelayed.delete(topic);
		oversize.delete(topic);
		unpushable.delete(topic);
		reported.delete(topic);
		joining.delete(topic);
		pushedRounds.delete(topic);
	}

	/**
	 * A relay too large to carry even in parts can never be sent, so retrying
	 * it only repeats its cost; the topic is reported once to onError. A
	 * stored snapshot is replaced, not merged, so a replica written while
	 * another replica holds edits it lacks could erase them. Local edits that
	 * cannot be pushed leave the topic marked: its next resync round asks the
	 * peers, and persistence goes on only when every peer answered that it
	 * holds the same state or nothing (see finishRound). A sync request or
	 * reply that cannot be sent means the replicas can no longer be kept in
	 * sync: persistence rejects from then on, which keeps the replica and its
	 * edits loaded, and the requester of a reply is told so, since its state
	 * may differ from this one.
	 */
	function relayImpossible(obj, err) {
		const topic = obj.t;
		if (obj.k === KIND_SYNC_REQUEST && obj.c === undefined && typeof topic === 'string' && known.has(topic)) {
			// A cold-join request carries the replica's state vector, which
			// grows with the document's history. A resync round asks without
			// one, so the topic is repaired that way.
			stale.add(topic);
			scheduleRetry();
			return;
		}
		lastRelayError = err;
		if (obj.k === KIND_SYNC_REPLY && typeof obj.to === 'string' && isBytesLike(obj.b) && obj.b.length > 0) {
			publish({ v: ENVELOPE_VERSION, i: instanceId, k: KIND_SYNC_REPLY, d: obj.d, t: topic, b: EMPTY_BYTES, to: obj.to, c: obj.c, o: 1 });
		}
		if (typeof topic !== 'string' || !known.has(topic)) { report(err); return; }
		if (obj.k === KIND_UPDATE) {
			if (isBytesLike(obj.b) && obj.b.length > 0) unrelayed.set(topic, ++marks);
			unpushable.set(topic, err);
			reportOnce(topic, err);
			return;
		}
		cannotSync(topic, err);
	}

	/** Stop persisting a topic the relay cannot keep in sync. */
	function cannotSync(topic, err) {
		if (oversize.has(topic)) return;
		oversize.set(topic, err);
		reportOnce(topic, err);
	}

	function reportOnce(topic, err) {
		if (reported.has(topic)) return;
		reported.add(topic);
		report(err);
	}

	/** Whether a cold-join request for the topic may still be answered. */
	function joinPending(topic) {
		const until = joining.get(topic);
		if (until === undefined) return false;
		if (until > monotonicNow()) return true;
		joining.delete(topic);
		return false;
	}

	/**
	 * A relay was refused or failed: resync its topic once Redis takes traffic
	 * again. A lost request leaves this replica behind; lost content leaves the
	 * peers behind.
	 */
	function relayLost(obj, err) {
		lastRelayError = err;
		const topic = obj.t;
		if (typeof topic === 'string' && known.has(topic)) {
			if (obj.k === KIND_SYNC_REQUEST) stale.add(topic);
			else if (obj.k === KIND_UPDATE && isBytesLike(obj.b) && obj.b.length > 0) unrelayed.set(topic, ++marks);
			else if (obj.k === KIND_SYNC_REPLY && isBytesLike(obj.b) && obj.b.length > 0 && typeof obj.to === 'string') {
				// The requester lacks this instance's state, but no local
				// edit is at risk: answer it again once the relay recovers.
				let peers = owed.get(topic);
				if (!peers) owed.set(topic, peers = new Map());
				peers.set(obj.to, { declKey: obj.d, v: replyVectors.get(obj) ?? EMPTY_BYTES, c: obj.c });
			}
		}
		scheduleRetry();
	}

	/** Hand a failure to the host's onError, which must not break the relay. */
	function report(err) {
		reportCommandError(options, err);
	}

	/** Execute a pipelined multi-part PUBLISH batch and return the first part's receiver count. */
	function execPipeline(pipe, expected) {
		return Promise.resolve(pipe.exec()).then((results) => {
			if (!Array.isArray(results) || results.length !== expected) {
				throw operationError('CRDT_PIPELINE_FAILED', 'crdt: pipeline publish returned an unexpected result');
			}
			for (let i = 0; i < results.length; i++) {
				const entry = results[i];
				if (!Array.isArray(entry)) throw operationError('CRDT_PIPELINE_FAILED', 'crdt: pipeline publish returned a malformed reply');
				if (entry[0] != null) throw entry[0];
			}
			return Number(results[0][1]);
		});
	}

	/**
	 * Send one message directly or pipeline a multi-part batch in one round
	 * trip. With a slot, a resync request and its state push take the same
	 * Cluster master.
	 */
	function sendMessages(msgs, slot, slotKey) {
		if (msgs.length === 1) {
			const pending = slot === undefined
				? redis.publish(channel, msgs[0])
				: redis.sendCommand(new TopicPublish(channel, msgs[0], slot, slotKey));
			return Promise.resolve(pending).then((count) => Number(count));
		}
		if (typeof redis.pipeline === 'function') {
			const pipe = redis.pipeline();
			if (slot === undefined) {
				for (let i = 0; i < msgs.length; i++) pipe.publish(channel, msgs[i]);
				return execPipeline(pipe, msgs.length);
			}
			if (typeof pipe.sendCommand === 'function') {
				for (let i = 0; i < msgs.length; i++) pipe.sendCommand(new TopicPublish(channel, msgs[i], slot, slotKey));
				return execPipeline(pipe, msgs.length);
			}
		}
		return Promise.all(msgs.map((msg) => slot === undefined
			? redis.publish(channel, msg)
			: redis.sendCommand(new TopicPublish(channel, msg, slot, slotKey)))).then((counts) => Number(counts[0]));
	}

	/**
	 * Publish one envelope, after the subscriber is up so we never miss a reply
	 * we caused. Resolves to the receiver count Redis reports, or null when the
	 * breaker refused the publish, Redis failed it, or it is too large for the
	 * relay; never rejects. A publish given a `verdict` runs under an admission
	 * its caller took and reports to: it records whether Redis took it, or the
	 * first error, there instead of on the breaker.
	 * @param {any} obj
	 * @param {{ reached: boolean, err: unknown } | null} [verdict]
	 * @param {string[] | null} [encoded]
	 * @param {number} [slot]
	 * @param {string} [slotKey]
	 * @returns {Promise<number | null>}
	 */
	function publish(obj, verdict = null, encoded = undefined, slot = undefined, slotKey = undefined) {
		if (destroyed) return Promise.resolve(null);
		const msgs = encoded === undefined ? encode(obj) : encoded;
		if (msgs === null) {
			relayImpossible(obj, operationError('RELAY_ENVELOPE_TOO_LARGE', 'crdt: the envelope exceeds the relay size limit even when sent in parts'));
			return Promise.resolve(null);
		}
		let release = noCancellation;
		if (b && verdict === null) {
			try { release = guardBreaker(b); } catch (err) { breakerRefusals++; relayLost(obj, err); return Promise.resolve(null); }
		}
		let settled = false;
		let resolveCancelled = null;
		const cancel = () => {
			if (settled) return;
			settled = true;
			waitingPublishes.delete(cancel);
			release();
			resolveCancelled?.(null);
		};
		const send = () => {
			waitingPublishes.delete(cancel);
			if (destroyed || settled) { cancel(); return Promise.resolve(null); }
			settled = true;
			let pending;
			try {
				pending = sendMessages(msgs, slot, slotKey);
			}
			catch (err) {
				if (verdict) { if (verdict.err === null) verdict.err = err; }
				else b?.failure(err);
				relayLost(obj, err);
				return Promise.resolve(null);
			}
			return pending.then((count) => {
				if (verdict) verdict.reached = true;
				else b?.success();
				return count;
			}, (err) => {
				if (verdict) { if (verdict.err === null) verdict.err = err; }
				else b?.failure(err);
				relayLost(obj, err);
				return null;
			});
		};
		let sent;
		if (subscriberReady) {
			waitingPublishes.add(cancel);
			verdict?.cancels?.push(cancel);
			sent = new Promise((resolve) => {
				resolveCancelled = resolve;
				subscriberReady.then(send, () => {
					cancel();
					return null;
				}).then(resolve);
			});
		} else {
			sent = send();
		}
		if (obj.k === KIND_UPDATE && typeof obj.t === 'string') {
			// Persistence waits for these: an edit is not safe to unload
			// until Redis confirmed its relay.
			const topic = obj.t;
			let pending = inflight.get(topic);
			if (!pending) inflight.set(topic, pending = new Set());
			pending.add(sent);
			sent.then(() => {
				pending.delete(sent);
				if (pending.size === 0 && inflight.get(topic) === pending) inflight.delete(topic);
			});
		}
		return sent;
	}

	/**
	 * Serialize an envelope into the messages that carry it: itself with
	 * base64-encoded binary payloads when it fits `maxEnvelopeBytes`, else
	 * parts whose base64 slices rebuild it on the receiver. Null when even
	 * parts cannot carry it.
	 * @returns {string[] | null}
	 */
	function encode(obj) {
		if (obj.k === KIND_SYNC_REQUEST) {
			const sv = isBytesLike(obj.sv) ? obj.sv : EMPTY_BYTES;
			const svChars = Math.ceil(sv.length / 3) * 4;
			if (svChars >= validator.maxBytes) return null;
			const msg = JSON.stringify({ ...obj, sv: encodeBase64(sv) });
			return Buffer.byteLength(msg) <= validator.maxBytes ? [msg] : null;
		}
		const bytes = isBytesLike(obj.b) ? obj.b.length : -1;
		if (bytes < 0) {
			const msg = JSON.stringify(obj);
			return Buffer.byteLength(msg) <= validator.maxBytes ? [msg] : null;
		}
		const chars = Math.ceil(bytes / 3) * 4;
		if (chars > PART_SENDER_MAX_CHARS) return null;
		/** @type {string | null} */
		let data = null;
		// Base64 expands bytes by 4/3, so a payload whose encoded length
		// already meets maxEnvelopeBytes skips whole-envelope serialization.
		if (chars < validator.maxBytes) {
			data = encodeBase64(obj.b);
			const msg = JSON.stringify({ ...obj, b: data });
			if (Buffer.byteLength(msg) <= validator.maxBytes) return [msg];
		}
		if (chars === 0) return null;
		const { i, d, t, b: _bytes, ...rest } = obj;
		/** @type {any} */
		const head = { v: ENVELOPE_VERSION, i, k: KIND_PART, d, t, p: randomBytes(6).toString('hex') };
		// A receiver drops the parts of a reply addressed to someone else.
		if (typeof obj.to === 'string') head.to = obj.to;
		const overhead = Buffer.byteLength(JSON.stringify({ ...head, n: 1e9, of: 1e9, e: rest, x: '' }));
		const room = validator.maxBytes - overhead;
		if (room < 1) return null;
		const of = Math.ceil(chars / room);
		if (!partsFit(Math.min(room, chars), of)) return null;
		if (data === null) data = encodeBase64(obj.b);
		const out = [];
		for (let n = 0; n < of; n++) {
			/** @type {any} */
			const part = { ...head, n, of, x: data.slice(n * room, (n + 1) * room) };
			if (n === 0) part.e = rest;
			out.push(JSON.stringify(part));
		}
		return out;
	}

	/** @type {Map<string, { from: string, of: number, d: string, t: string, e: any, parts: Map<number, string>, chars: number, partMax: number, timer: any }>} */
	const assemblies = new Map();
	let partChars = 0;
	/** @type {Map<string, { chars: number, count: number }>} sender -> what its assemblies hold */
	const senders = new Map();
	/** @type {Map<string, number>} dropped assembly -> until when its parts are ignored */
	const dropped = new Map();

	/**
	 * Remove an assembly. A `lost` one carried traffic this instance will not
	 * get otherwise: its topic is resynced, and its remaining parts are ignored.
	 */
	function dropAssembly(key, lost = false) {
		const a = assemblies.get(key);
		if (!a) return;
		assemblies.delete(key);
		partChars -= a.chars;
		const sender = /** @type {{ chars: number, count: number }} */ (senders.get(a.from));
		sender.chars -= a.chars;
		if (--sender.count === 0) senders.delete(a.from);
		if (a.timer !== null) clearTimer(a.timer);
		if (lost) partsLost(key, a.t);
	}

	/** Envelope parts were lost: ignore the rest of them and resync their topic. */
	function partsLost(key, topic) {
		const at = monotonicNow();
		for (const [k, until] of dropped) {
			if (until > at && dropped.size < PART_DROPPED_MAX) break;
			dropped.delete(k);
		}
		dropped.set(key, at + PART_TIMEOUT_MS);
		if (typeof topic === 'string' && known.has(topic)) {
			stale.add(topic);
			scheduleRetry();
		}
	}

	function isDropped(key) {
		const until = dropped.get(key);
		if (until === undefined) return false;
		if (until > monotonicNow()) return true;
		dropped.delete(key);
		return false;
	}

	/**
	 * Free `need` of a bound (`chars` or `count`) for `adding` more of it
	 * from `from` by dropping assemblies of the senders holding more than
	 * their fair share of it, the most over its share first, and of its
	 * assemblies the least complete, the newest on a tie. When `from`, with
	 * what it adds, is the most over (ties included), the arriving envelope
	 * gives way instead. Drops nothing and returns false when the arriving
	 * envelope gives way or no other sender over its share is left.
	 */
	function makeRoom(by, from, need, adding) {
		const bound = by === 'chars' ? PART_BUFFER_MAX_CHARS : PART_ASSEMBLIES_MAX;
		const share = bound / (senders.has(from) ? senders.size : senders.size + 1);
		const own = (senders.get(from)?.[by] ?? 0) + adding - share;
		/** @type {Map<string, { held: number, queue: { key: string, size: number, done: number, at: number }[] }>} */
		const others = new Map();
		let at = 0;
		for (const [key, a] of assemblies) {
			at++;
			if (a.from === from) continue;
			let o = others.get(a.from);
			if (!o) others.set(a.from, o = { held: /** @type {any} */ (senders.get(a.from))[by], queue: [] });
			o.queue.push({ key, size: by === 'chars' ? a.chars : 1, done: a.parts.size / a.of, at });
		}
		for (const o of others.values()) o.queue.sort((p, q) => p.done - q.done || q.at - p.at);
		const plan = [];
		let freed = 0;
		while (freed < need) {
			let pick = null;
			let over = 0;
			for (const o of others.values()) {
				if (o.queue.length > 0 && o.held - share > over) { pick = o; over = o.held - share; }
			}
			if (pick === null || (own > 0 && own >= over)) return false;
			const victim = /** @type {{ key: string, size: number }} */ (pick.queue.shift());
			plan.push(victim.key);
			freed += victim.size;
			pick.held -= victim.size;
		}
		for (const key of plan) dropAssembly(key, true);
		return true;
	}

	/**
	 * Add one part; returns the rebuilt envelope once every part arrived. Parts
	 * may arrive in any order (a Redis Cluster routes each PUBLISH on its own).
	 */
	function assemble(parsed) {
		const { i: from, p: id, n, of, x, d, t } = parsed;
		if (typeof from !== 'string' || typeof id !== 'string' || typeof x !== 'string') return null;
		if (!Number.isInteger(of) || of < 1 || !Number.isInteger(n) || n < 0 || n >= of) return null;
		const key = from + ' ' + id;
		let a = assemblies.get(key);
		if (!a) {
			if (isDropped(key)) return null;
			// An envelope that cannot fit a sender's share never completes:
			// no other one gives way for it.
			if (!partsFit(x.length, of)) { partsLost(key, t); return null; }
			if (assemblies.size >= PART_ASSEMBLIES_MAX && !makeRoom('count', from, 1, 1)) { partsLost(key, t); return null; }
			a = { from, of, d, t, e: null, parts: new Map(), chars: 0, partMax: 0, timer: null };
			assemblies.set(key, a);
			let sender = senders.get(from);
			if (!sender) senders.set(from, sender = { chars: 0, count: 0 });
			sender.count++;
			a.timer = setTimer(() => { a.timer = null; dropAssembly(key, true); }, PART_TIMEOUT_MS);
			if (a.timer && a.timer.unref) a.timer.unref();
		}
		if (a.of !== of || a.d !== d || a.t !== t || a.parts.has(n)) return null;
		const sender = /** @type {{ chars: number, count: number }} */ (senders.get(from));
		a.partMax = Math.max(a.partMax, x.length);
		if (!partsFit(a.partMax, a.of) || sender.chars + x.length > PART_SENDER_MAX_CHARS) {
			dropAssembly(key, true);
			return null;
		}
		const over = partChars + x.length - PART_BUFFER_MAX_CHARS;
		if (over > 0 && !makeRoom('chars', from, over, x.length)) { dropAssembly(key, true); return null; }
		if (n === 0) {
			const e = parsed.e;
			if (!e || typeof e !== 'object' || Array.isArray(e) || e.k === KIND_PART
				|| e.v !== ENVELOPE_VERSION) {
				dropAssembly(key);
				return null;
			}
			a.e = e;
		}
		a.parts.set(n, x);
		a.chars += x.length;
		sender.chars += x.length;
		partChars += x.length;
		if (a.parts.size < a.of) return null;
		dropAssembly(key);
		let data = '';
		for (let k = 0; k < a.of; k++) data += a.parts.get(k);
		const bytes = decodeBase64(data);
		if (bytes === null) {
			partsLost(key, a.t);
			return null;
		}
		return { ...a.e, i: from, d: a.d, t: a.t, b: bytes };
	}

	/** The rejection while a topic's local edits have not reached the peers, or its replica has not synced with them. */
	function relayPending(message = 'crdt: local edits to the document have not reached the other instances', cause = lastRelayError) {
		const err = operationError('CRDT_RELAY_PENDING', message);
		// The relay error names the command it answers; its arguments are the
		// envelope, so the cause handed on carries the command's name only.
		if (cause !== null) err.cause = withoutCommandData(cause);
		return err;
	}

	/** Reject while the relay cannot keep the topic's replicas in sync. */
	function assertRelayable(topic) {
		const cause = oversize.get(topic);
		if (cause !== undefined) {
			throw relayPending('crdt: the relay cannot keep the document in sync between the instances, so it is not persisted', cause);
		}
	}

	/**
	 * Wait, at most the sync window, for the topic's update publishes started
	 * before this call; rejects while one of them is still unconfirmed.
	 */
	async function awaitRelayed(topic) {
		const pending = inflight.get(topic);
		if (!pending) return;
		const started = [...pending];
		let timer = null;
		await Promise.race([
			Promise.all(started),
			new Promise((resolve) => {
				timer = setTimer(resolve, syncWindowMs);
				if (timer && timer.unref) timer.unref();
			})
		]);
		if (timer !== null) clearTimer(timer);
		if (started.some((p) => pending.has(p))) throw relayPending();
	}

	// One report covers a streak of throwing relay handlers, ending after a
	// quiet minute so a stream of failing frames cannot flood the log.
	let handlerFailedAt = -Infinity;
	let handlerFailures = 0;
	function reportHandlerFailure(handler, topic, declKey, err) {
		report(err);
		handlerFailures++;
		const now = monotonicNow();
		const reported = now - handlerFailedAt < HANDLER_STREAK_MS;
		handlerFailedAt = now;
		if (reported) return;
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.CRDT_HANDLER, {
			error: err,
			redact: [topic, declKey],
			attributes: { handler, failures: handlerFailures }
		});
	}

	/** Wait for an asynchronous handler, then finish or report its failure. */
	async function settleHandler(result, handler, topic, declKey, finish) {
		try {
			await result;
			finish?.();
		} catch (err) {
			reportHandlerFailure(handler, topic, declKey, err);
		}
	}

	// One report covers a streak of incompatible frames, which ends after a
	// quiet minute. Frames of healthy peers in between do not end it: a fleet
	// with one forgotten worker mixes both on every edit.
	// The original format had no version tag and put the state vector in v.
	let incompatibleAt = -Infinity;
	let incompatibleFrames = 0;
	function observeIncompatible(frame) {
		const { v, i, d, k, t } = frame;
		if (!i || typeof i !== 'string' || i === instanceId || typeof d !== 'string' || !validator.acceptEnvelope(t, k)) return;
		const vector = k === KIND_SYNC_REQUEST && Array.isArray(v);
		const version = v === undefined || vector ? 1 : v;
		if (!Number.isSafeInteger(version) || version < 1) return;
		if (k === KIND_PART) {
			const { n, of, p, x, e } = frame;
			if (typeof p !== 'string' || typeof x !== 'string' || !Number.isSafeInteger(n) || !Number.isSafeInteger(of) || n < 0 || n >= of) return;
			if (n === 0 && (!e || e.v !== v || (e.k !== KIND_UPDATE && e.k !== KIND_SYNC_REPLY))) return;
		} else {
			if (k !== KIND_UPDATE && k !== KIND_SYNC_REQUEST && k !== KIND_SYNC_REPLY) return;
			if (k === KIND_SYNC_REPLY && typeof frame.to !== 'string') return;
			const bytes = vector ? v : k === KIND_SYNC_REQUEST ? frame.sv : frame.b;
			if (version === 1) {
				if (!Array.isArray(bytes) || !bytes.every(n => Number.isInteger(n) && n >= 0 && n <= 255)) return;
			} else if (typeof bytes !== 'string' || !validBase64(bytes)) return;
		}
		incompatibleFrames++;
		const now = monotonicNow();
		const reported = now - incompatibleAt < VERSION_STREAK_MS;
		incompatibleAt = now;
		if (reported) return;
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.CRDT_VERSION, {
			attributes: { version, expected: ENVELOPE_VERSION, dropped: incompatibleFrames }
		});
	}

	/** Apply one relay envelope from a peer. */
	function receive(parsed) {
		if (!parsed || typeof parsed !== 'object') return;
		if (parsed.v !== ENVELOPE_VERSION) {
			observeIncompatible(parsed);
			return;
		}
		if (parsed.i === instanceId) {
			// This instance's subscriber received its own round request, so
			// the receivers counted for the round include it.
			if (parsed.k === KIND_SYNC_REQUEST && typeof parsed.t === 'string') {
				const round = rounds.get(parsed.t);
				if (round !== undefined && !round.done && parsed.c === round.id) {
					round.echo = true;
					settleIfAnswered(round);
				}
			}
			return; // echo suppression
		}
		if (!countsReceivers && typeof parsed.i === 'string') peers.add(parsed.i);
		const kind = parsed.k;
		const declKey = parsed.d;
		const topic = parsed.t;
		// `topic` rides the bus validator's topic-shape check (it is the
		// bare document name, never `__`-prefixed); `kind` doubles as the
		// event-shape argument.
		if (typeof declKey !== 'string' || typeof kind !== 'string' || !validator.acceptEnvelope(topic, kind)) return;
		if (kind === KIND_PART) {
			// Only the addressee of a reply rebuilds it.
			if (typeof parsed.to === 'string' && parsed.to !== instanceId) return;
			const whole = assemble(parsed);
			if (whole) receive(whole);
		} else if (kind === KIND_UPDATE) {
			if (handlers.onUpdate) {
				const bytes = decodeField(parsed.b);
				if (bytes !== null) {
					try {
						const res = handlers.onUpdate(declKey, topic, bytes);
						if (isThenable(res)) settleHandler(res, 'onUpdate', topic, declKey);
					} catch (err) {
						reportHandlerFailure('onUpdate', topic, declKey, err);
					}
				}
			}
		} else if (kind === KIND_SYNC_REQUEST) {
			answerSyncRequest(parsed, declKey, topic);
		} else if (kind === KIND_SYNC_REPLY) {
			// Targeted: only the requester applies a reply addressed to it.
			if (parsed.to !== instanceId) return;
			const bytes = decodeField(parsed.b);
			if (bytes === null) return;
			const replyRound = typeof parsed.c === 'string' ? Number(parsed.c) : 0;
			const alreadyPushed = bytes.length > 0 && Number.isSafeInteger(replyRound) && replyRound > 0
				&& rounds.get(topic)?.id !== parsed.c && declKey === known.get(topic)
				&& !oversize.has(topic) && pushedRounds.get(topic)?.confirmed >= replyRound;
			const beforeMerge = alreadyPushed ? readState(declKey, topic) : null;
			const beforeDigest = beforeMerge === null ? null : digestOf(beforeMerge);
			const finishSyncReply = () => {
				if (destroyed) return;
				if (declKey === known.get(topic)) {
					const round = rounds.get(topic);
					const running = round !== undefined && !round.done;
					const answersRound = running && parsed.c === round.id;
					if (parsed.o === 1 && (answersRound || (parsed.c === undefined && joinPending(topic)))) {
						// A peer whose state differs could not send it.
						cannotSync(topic, operationError('RELAY_ENVELOPE_TOO_LARGE', 'crdt: a peer holding a different state of the document could not send it, as it is too large for the relay even in parts'));
					} else if (bytes.length > 0 && running && round.unpushable !== null && (answersRound || parsed.c === undefined)) {
						// A peer holding a different state cannot be given this one.
						cannotSync(topic, round.unpushable);
					} else if (answersRound && typeof parsed.i === 'string' && !round.replied.has(parsed.i) && round.peerDigest !== null) {
						// An empty reply describes a matching replica or an absent one.
						// Keep just the common peer digest, or null once peers differ.
						const digest = bytes.length > 0 ? digestOf(bytes) : round.digest;
						round.peerDigest = round.peerDigest === undefined || round.peerDigest === digest ? digest : null;
					} else if (bytes.length > 0 && !answersRound && typeof parsed.c === 'string' && !oversize.has(topic)) {
						// Before a full-state push, a late reply can reveal a peer
						// that missed local edits. After a push, retry only when the
						// reply adds edits that other peers may still lack.
						const merged = readState(declKey, topic);
						const digest = merged === null ? null : digestOf(merged);
						if (digest !== null && digest !== (beforeDigest ?? digestOf(bytes))) {
							unrelayed.set(topic, ++marks);
							scheduleRetry();
						}
					}
				}
				noteReply(topic, parsed.i, parsed.c);
			};
			if (bytes.length > 0 && handlers.onSyncReply) {
				try {
					const res = handlers.onSyncReply(declKey, topic, bytes);
					if (isThenable(res)) {
						settleHandler(res, 'onSyncReply', topic, declKey, finishSyncReply);
						return;
					}
				} catch (err) {
					reportHandlerFailure('onSyncReply', topic, declKey, err);
					return;
				}
			}
			finishSyncReply();
		}
	}

	const subscriberRecovery = createSubscriberRecovery();

	/** Bring up the relay subscriber once; idempotent. */
	function ensureSubscriber() {
		if (subscriber || destroyed) return;
		const sub = openSubscriber(client, 'crdt', subscriberRecovery);
		subscriber = sub;
		sub.on('error', (err) => emitRegisteredFailure(EXTENSIONS_ERROR_IDS.CRDT_SUBSCRIBER, { error: err }));
		sub.on(SUBSCRIBER_RESTORED, () => {
			if (subscriber !== sub || destroyed) return;
			subscription++;
			// Whatever peers published while the channel was down is gone.
			resyncAll();
		});
		sub.on('message', (ch, message) => {
			if (ch !== channel) return;
			if (!validator.acceptRaw(message)) return; // size cap before parse
			let parsed;
			try { parsed = JSON.parse(message); } catch { return; }
			receive(parsed);
		});
		subscriberReady = sub.subscribe(channel).then(() => {
			if (subscriber !== sub) return;
			subscription++;
			subscribeFailing = false;
			if (inboundLost) {
				inboundLost = false;
				resyncAll();
			}
		}, (err) => {
			// Failed subscribe: tear down so the retry below re-subscribes
			// fresh, then resyncs what peers published meanwhile.
			try { sub.quit().catch(() => sub.disconnect()); } catch { /* already gone */ }
			if (subscriber === sub) { subscriber = null; subscriberReady = null; }
			inboundLost = true;
			scheduleRetry();
			report(err);
			if (!subscribeFailing) {
				subscribeFailing = true;
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.CRDT_SUBSCRIBE, { error: err });
			}
		});
	}

	/** Answer a peer's sync request through the realtime handler. */
	function answerSyncRequest(parsed, declKey, topic) {
		const from = parsed.i;
		const v = decodeField(parsed.sv);
		if (v === null) return;
		const ctx = { declKey, topic, to: from, c: typeof parsed.c === 'string' ? parsed.c : undefined, v, replied: false };
		const maybeEmptyReply = () => {
			if (destroyed) return;
			// A resync round counts its answers, so a peer holding nothing says so.
			if (parsed.a === 1 && !ctx.replied && typeof from === 'string') {
				publish({ v: ENVELOPE_VERSION, i: instanceId, k: KIND_SYNC_REPLY, d: declKey, t: topic, b: EMPTY_BYTES, to: from, c: ctx.c });
			}
		};
		if (typeof parsed.h === 'string' && typeof from === 'string') {
			// A resync request carries the digest of the requester's full
			// state: a replica holding exactly that state answers empty.
			let held = true;
			if (handlers.hasTopic) {
				try {
					held = Boolean(handlers.hasTopic(declKey, topic));
				} catch (err) {
					reportHandlerFailure('hasTopic', topic, declKey, err);
					return;
				}
			}
			if (held && handlers.onSyncRequest) {
				const prev = capture;
				const slot = { declKey, topic, bytes: null };
				capture = slot;
				let res, waits;
				try {
					res = handlers.onSyncRequest(declKey, topic, EMPTY_BYTES, localReplyTo);
					waits = isThenable(res);
				} catch (err) {
					reportHandlerFailure('onSyncRequest', topic, declKey, err);
					return;
				} finally {
					capture = prev;
				}
				const finishDigestReply = () => {
					if (destroyed) return;
					const full = isBytesLike(slot.bytes) ? slot.bytes : null;
					if (full !== null && full.length > 0 && digestOf(full) !== parsed.h) {
						ctx.replied = true;
						sendReply(declKey, topic, full, from, ctx.c, v);
					}
					maybeEmptyReply();
				};
				if (waits) {
					// The handler may reuse its buffer before it settles.
					if (isBytesLike(slot.bytes)) slot.bytes = new Uint8Array(slot.bytes);
					settleHandler(res, 'onSyncRequest', topic, declKey, finishDigestReply);
					return;
				}
				finishDigestReply();
				return;
			}
		} else if (handlers.onSyncRequest) {
			const prev = answering;
			answering = ctx;
			try {
				const res = handlers.onSyncRequest(declKey, topic, v, from);
				if (isThenable(res)) {
					settleHandler(res, 'onSyncRequest', topic, declKey, maybeEmptyReply);
					return;
				}
			} catch (err) {
				reportHandlerFailure('onSyncRequest', topic, declKey, err);
				return;
			} finally {
				answering = prev;
			}
		}
		maybeEmptyReply();
	}

	/** Publish a sync reply targeted at one requester. */
	function sendReply(declKey, topic, bytes, to, c, v) {
		/** @type {any} */
		const env = { v: ENVELOPE_VERSION, i: instanceId, k: KIND_SYNC_REPLY, d: declKey, t: topic, b: bytes, to };
		if (c !== undefined) env.c = c;
		if (v !== undefined) replyVectors.set(env, v);
		publish(env);
	}

	/**
	 * Count a peer's answer toward the topic's resync round. A reply without
	 * the round's id answers a cold join, not the round.
	 */
	function noteReply(topic, from, c) {
		const round = rounds.get(topic);
		if (!round || typeof from !== 'string' || c !== round.id) return;
		round.replied.add(from);
		settleIfAnswered(round);
	}

	/**
	 * The peers a round waits for: every receiver of its request but this
	 * instance's own subscriber, counted only once that subscriber received
	 * the request. Null when the receivers are unknown.
	 */
	function peersExpected(round) {
		return round.receivers === null ? null : Math.max(0, round.receivers - (round.echo ? 1 : 0));
	}

	/** End a round every counted peer answered. */
	function settleIfAnswered(round) {
		if (round.peers !== null) {
			// The echo proves that this subscriber still receives.
			if (round.asked && round.echo && peersSince === subscription && round.peers.every((id) => round.replied.has(id))) finishRound(round);
			return;
		}
		const expected = peersExpected(round);
		if (expected !== null && round.replied.size >= expected) finishRound(round);
	}

	/**
	 * Count the subscribers of the relay channel across every node of a Redis
	 * Cluster, where PUBLISH reports only the receiving node's. A subscriber
	 * holds one connection to one node, a replica included, so the sum counts
	 * it once; one that moves meanwhile can only be counted twice. Null when
	 * a node does not answer within the sync window, as a command queued
	 * while a node is offline may never be.
	 * @returns {Promise<number | null>}
	 */
	async function countSubscribers() {
		let nodes;
		try { nodes = redis.nodes('all'); } catch { return null; }
		if (!Array.isArray(nodes) || nodes.length === 0) return null;
		let timer = null;
		const late = new Promise((resolve) => {
			timer = setTimer(() => resolve(null), syncWindowMs);
			if (timer && timer.unref) timer.unref();
		});
		try {
			const replies = await Promise.race([Promise.all(nodes.map((node) => node.call('PUBSUB', 'NUMSUB', channel))), late]);
			if (replies === null) return null;
			let total = 0;
			for (const reply of replies) {
				const count = Array.isArray(reply) ? Number(reply[1]) : NaN;
				if (!Number.isInteger(count) || count < 0) return null;
				total += count;
			}
			return total;
		} catch {
			return null;
		} finally {
			clearTimer(timer);
		}
	}

	/** After a whole window, wait only for the peers that answered it or were heard during it. */
	function learnPeers(round) {
		if (round.peers === null || !round.asked || !round.echo || round.subscription !== subscription) return;
		for (const id of round.peers) if (!round.replied.has(id)) peers.delete(id);
		peersSince = subscription;
	}

	/**
	 * End a round. It resolves true when Redis confirmed its sync request, so
	 * every peer received it; false when the request was lost or still
	 * unconfirmed when the window closed. A round whose push the relay
	 * cannot carry resolves true only when every counted peer answered and
	 * none of them holds a different state: then no
	 * other replica holds edits a write could erase, and no peer lacks the
	 * local edits.
	 */
	function finishRound(round) {
		if (round.done) return;
		round.done = true;
		if (round.timer !== null) { clearTimer(round.timer); round.timer = null; }
		if (rounds.get(round.topic) === round) rounds.delete(round.topic);
		for (const cancel of round.cancels) cancel();
		round.cancels.length = 0;
		// A request not known to have reached the peers leaves the replica
		// unsynced: the next write runs another round.
		if (!round.asked && !destroyed && known.has(round.topic)) stale.add(round.topic);
		let ok = round.asked;
		const expected = peersExpected(round);
		if (!destroyed && round.asked && expected !== null && round.replied.size < expected) {
			mSyncIncomplete?.inc();
		}
		if (round.unpushable !== null) {
			ok = ok && expected !== null && round.replied.size >= expected && !oversize.has(round.topic);
			if (ok && unrelayed.get(round.topic) === round.mark) unrelayed.delete(round.topic);
		}
		if (ok) shareMergedState(round);
		// A retry firing while this round was open returns the active round
		// without pushing a newer unrelayed mark (for example from a late
		// reply to an earlier round). Re-arm the retry once the round clears.
		if (!destroyed && !oversize.has(round.topic) && ((unrelayed.has(round.topic) && !unpushable.has(round.topic)) || stale.has(round.topic))) {
			scheduleRetry();
		}
		round.resolve(ok);
	}

	/**
	 * Send at most one final state after a round has merged its peers' replies.
	 * An update accepted by Redis while peer subscribers were offline resolved
	 * as a success (so the topic was not marked unrelayed); broadcasting the
	 * merged state whenever any respondent differed ensures peers whose earlier
	 * resync ran before this replica restored still receive local edits.
	 */
	function shareMergedState(round) {
		if (destroyed || round.peerDigest === undefined || round.peerDigest === round.digest || oversize.has(round.topic)) return;
		const declKey = known.get(round.topic);
		if (declKey === undefined) return;
		const merged = readState(declKey, round.topic);
		if (merged === null) return;
		const digest = digestOf(merged);
		// A marked round already pushed its initial state. Only another
		// peer's contribution can make a further broadcast necessary.
		if (digest === round.peerDigest || (round.mark !== undefined && digest === round.digest)) return;
		publish({ v: ENVELOPE_VERSION, i: instanceId, k: KIND_UPDATE, d: declKey, t: round.topic, b: merged }, null, undefined, round.slot, round.slotKey).then((count) => {
			if (count !== null && (!countsReceivers || (round.receivers !== null && count >= round.receivers))) confirmRoundPush(round);
		});
	}

	function confirmRoundPush(round) {
		if (pushedRounds.get(round.topic) === round.pushes) {
			round.pushes.confirmed = Math.max(round.pushes.confirmed, Number(round.id));
		}
	}

	/**
	 * Start a two-way resync of one topic: broadcast the replica's full state
	 * when peers may lack local edits, and ask every peer for its full state.
	 * Returns the round, null when this instance no longer holds the topic, or
	 * REFUSED when the breaker refused it. The round settles when every peer
	 * answered or the sync window closed.
	 * @param {string} topic
	 */
	function startRound(topic) {
		const existing = rounds.get(topic);
		if (existing) return existing;
		queue.delete(topic);
		const declKey = known.get(topic);
		if (declKey === undefined) {
			forget(topic);
			return null;
		}
		// Nothing a round sends for such a topic can reach the peers.
		if (oversize.has(topic)) return null;
		// One admission covers both publishes of the round; a round that
		// publishes nothing hands it back unused.
		let release;
		try {
			release = guardBreaker(b);
		} catch (err) {
			// Refused before reading the replica: the breaker transition or
			// the retry resyncs it.
			lastRelayError = err;
			breakerRefusals++;
			stale.add(topic);
			scheduleRetry();
			return REFUSED;
		}
		const full = (!handlers.hasTopic || isTopicHeld(declKey, topic)) ? readState(declKey, topic) : null;
		stale.delete(topic);
		if (full === null) {
			release();
			forget(topic);
			return null;
		}
		// The mark stays until Redis confirmed the push, and a loss recorded
		// meanwhile keeps it.
		const mark = unrelayed.get(topic);
		const cancels = [];
		let pushes = pushedRounds.get(topic);
		if (pushes === undefined) pushedRounds.set(topic, pushes = { confirmed: 0 });
		/** @type {any} */
		const round = {
			id: String(++roundNumber), topic, mark, digest: digestOf(full), peerDigest: undefined,
			unpushable: null, receivers: null, peers: countsReceivers ? null : [...peers], subscription, echo: false, replied: new Set(), asked: false,
			done: false, timer: null, resolve: null, promise: null, sent: null,
			release, admissionSettled: false, cancels, pushes
		};
		round.promise = new Promise((resolve) => { round.resolve = resolve; });
		rounds.set(topic, round);
		unsettledRounds.add(round);
		round.timer = setTimer(() => { round.timer = null; learnPeers(round); finishRound(round); }, syncWindowMs);
		if (round.timer && round.timer.unref) round.timer.unref();
		const verdict = { reached: false, err: /** @type {unknown} */ (null), cancels };
		unpushable.delete(topic);
		const update = mark === undefined ? null : { v: ENVELOPE_VERSION, i: instanceId, k: KIND_UPDATE, d: declKey, t: topic, b: full };
		const encoded = update === null ? null : encode(update);
		const slotKey = routeRounds && encoded !== null
			? (redis.options?.keyPrefix ?? '') + client.key('crdt:persist:' + topic)
			: undefined;
		const slot = slotKey === undefined ? undefined : keySlot(slotKey);
		round.slot = slot;
		round.slotKey = slotKey;
		// A state the relay cannot carry must be recorded before choosing
		// the peer count for the request.
		let pushed = update !== null && encoded === null ? publish(update, verdict, null) : Promise.resolve(0);
		round.unpushable = unpushable.get(topic) ?? null;
		if (round.unpushable !== null) {
			unrelayed.set(topic, /** @type {number} */ (mark));
			round.peers = null;
		}
		const request = { v: ENVELOPE_VERSION, i: instanceId, k: KIND_SYNC_REQUEST, d: declKey, t: topic, sv: EMPTY_BYTES, c: round.id, a: 1, h: round.digest };
		// A round whose state cannot be pushed needs every peer's answer. On
		// a Redis Cluster the subscribers are counted before the request and
		// after it, and the larger count is waited for; with no first count the
		// round cannot succeed, so it sends no request.
		const counting = !countsReceivers && round.unpushable !== null;
		const before = counting ? countSubscribers() : null;
		const asked = before === null
			? publish(request, verdict, undefined, slot, slotKey)
			: before.then((count) => (count === null || round.done ? null : publish(request, verdict).then(async (n) => {
				if (n === null) return null;
				const after = await countSubscribers();
				round.receivers = count === null || after === null ? null : Math.max(count, after);
				return n;
			})));
		if (update !== null && encoded !== null) {
			// Publish the request first so a peer already receiving it is
			// subscribed before the ensuing state push on the same connection.
			pushed = publish(update, verdict, encoded, slot, slotKey).then((p) => {
				if (p !== null && unrelayed.get(topic) === mark) unrelayed.delete(topic);
				return p;
			});
		}
		round.sent = Promise.all([pushed, asked]).then(([p, n]) => {
			if (encoded !== null && p !== null && n !== null && (!countsReceivers || p >= n)) confirmRoundPush(round);
			// The round's one admission gets one outcome.
			if (!round.admissionSettled) {
				round.admissionSettled = true;
				unsettledRounds.delete(round);
				if (verdict.err !== null) b?.failure(verdict.err);
				else if (verdict.reached) b?.success();
				else release();
			}
			// A topic that cannot be asked about has nothing to wait for.
			if (n !== null || oversize.has(topic)) round.asked = true;
			if (n === null || (p === null && unrelayed.has(topic) && round.unpushable === null)) {
				// relayLost marked the topic again; nothing will answer.
				finishRound(round);
				return;
			}
			if (unrelayed.size === 0 && stale.size === 0 && !inboundLost) retryMs = 0;
			if (countsReceivers) round.receivers = n;
			settleIfAnswered(round);
		});
		return round;
	}

	/** Run the queued resync rounds, a bounded number at a time. */
	function pump() {
		if (destroyed) return;
		while (activeRounds < RESYNC_CONCURRENCY && queue.size > 0) {
			const topic = /** @type {string} */ (queue.values().next().value);
			queue.delete(topic);
			const round = startRound(topic);
			if (round === REFUSED) {
				// The breaker refuses rounds (open, or probing with its probe
				// taken): every further one would be refused after reading its
				// replica. The breaker transition or the retry resumes. A
				// relay lost for another reason, such as an envelope too
				// large to carry, concerns its own topic only.
				for (const rest of queue) stale.add(rest);
				queue.clear();
				return;
			}
			if (!round) continue;
			activeRounds++;
			Promise.race([round.sent, round.promise]).then(() => {
				activeRounds--;
				// Traffic for the topic lost while its round ran needs another.
				if (stale.has(topic) && !rounds.has(topic)) scheduleRetry();
				pump();
			});
		}
	}

	/** Resync every remembered topic: this instance may have missed peer traffic. */
	function resyncAll() {
		for (const topic of known.keys()) queue.add(topic);
		pump();
	}

	/** The relay may carry traffic again: resync what it lost and reopen the subscriber. */
	function recover() {
		if (destroyed) return;
		if (wired && !subscriber) ensureSubscriber();
		for (const topic of unrelayed.keys()) queue.add(topic);
		for (const topic of stale) queue.add(topic);
		pump();
		answerOwed();
	}

	/** Answer the sync requests whose replies the relay lost, again. */
	function answerOwed() {
		for (const [topic, peers] of owed) {
			for (const [to, req] of peers) {
				if (b && b.state === 'broken') { scheduleRetry(); return; }
				peers.delete(to);
				if (peers.size === 0) owed.delete(topic);
				const before = breakerRefusals;
				answerSyncRequest({ v: ENVELOPE_VERSION, i: to, sv: req.v, c: req.c }, req.declKey, topic);
				if (breakerRefusals !== before) return; // refused again: re-owed, retried later
			}
		}
	}

	function scheduleRetry() {
		if (retryTimer !== null || destroyed) return;
		retryMs = retryMs === 0 ? RESYNC_RETRY_FIRST_MS : Math.min(retryMs * 2, RESYNC_RETRY_MAX_MS);
		retryTimer = setTimer(() => {
			retryTimer = null;
			recover();
		}, retryMs);
		if (retryTimer && retryTimer.unref) retryTimer.unref();
	}

	/**
	 * Join the topic's resync round, starting one when none runs. Resolves
	 * false when the round could not reach the peers.
	 * @returns {Promise<boolean>}
	 */
	function syncRound(topic) {
		const round = rounds.get(topic) ?? startRound(topic);
		if (round === REFUSED) return Promise.resolve(false);
		return round ? round.promise : Promise.resolve(true);
	}

	/**
	 * Reject while the topic's local edits have not reached the peers, or its
	 * replica may lack edits the peers sent.
	 */
	function assertSynced(topic, reached) {
		assertRelayable(topic);
		if (unrelayed.has(topic)) throw relayPending();
		if (!reached || stale.has(topic)) {
			throw relayPending('crdt: the document has not synced with the other instances since the relay lost traffic');
		}
	}

	const unsubscribeBreaker = b && typeof b.subscribe === 'function'
		? b.subscribe((from, to) => {
			if (from !== to && (to === 'healthy' || to === 'probing')) recover();
		})
		: null;

	/**
	 * Acquire or renew the topic's snapshot lease. A newly
	 * acquired lease stays pending as fresh through rejected barriers and
	 * boolean `acquirePersist` calls; the first successful result with
	 * `consume` reports it and clears it. An ordinary renewal or a contender
	 * that failed to acquire is not fresh. A newly acquired lease, and one
	 * renewed while a resync of the topic runs, first waits for a sync round
	 * with the peers (bounded to a third of the lease TTL). Throws on a Redis
	 * error, and with code `CRDT_RELAY_PENDING` while local edits to the topic
	 * have not reached the peers or the replica has not synced with them after
	 * the relay lost traffic, so the caller's persistence schedule retries
	 * rather than dropping the write or unloading the only replica holding
	 * local edits.
	 * @param {string} topic
	 * @param {boolean} consume clear a pending fresh flag when reporting it
	 * @returns {Promise<{ acquired: boolean, fresh: boolean }>}
	 */
	async function acquireLease(topic, consume) {
		if (destroyed) return { acquired: false, fresh: false };
		assertRelayable(topic);
		let synced = false;
		let reached = true;
		if (known.has(topic) && (unrelayed.has(topic) || stale.has(topic) || queue.has(topic) || rounds.has(topic))) {
			reached = await syncRound(topic);
			synced = true;
			if (destroyed) return { acquired: false, fresh: false };
		}
		await awaitRelayed(topic);
		if (destroyed) return { acquired: false, fresh: false };
		assertSynced(topic, reached);
		const key = client.key('crdt:persist:' + topic);
		let sentAt = monotonicNow();
		const acquired = await redis.set(key, instanceId, 'NX', 'PX', persistLeaseMs) === 'OK';
		let renew = !acquired;
		if (acquired) {
			freshLeases.add(topic);
			if (!synced && known.has(topic)) {
				// The previous writer may have held edits this replica never
				// received. The lease can change hands during this round.
				reached = await syncRound(topic);
				if (destroyed) return { acquired: false, fresh: false };
				await awaitRelayed(topic);
				assertSynced(topic, reached);
				renew = true;
			}
		}
		if (destroyed) return { acquired: false, fresh: false };
		if (renew) {
			sentAt = monotonicNow();
			const owned = await evalCached(redis, LEASE_RENEW_SCRIPT, 1, key, instanceId, persistLeaseMs);
			if (Number(owned) !== 1) {
				freshLeases.delete(topic);
				return { acquired: false, fresh: false };
			}
		}
		if (destroyed || monotonicNow() - sentAt >= persistLeaseMs) return { acquired: false, fresh: false };
		// A relay started during the ownership check has not yet been confirmed.
		if (inflight.has(topic)) throw relayPending();
		assertSynced(topic, reached);
		return { acquired: true, fresh: consume ? freshLeases.delete(topic) : freshLeases.has(topic) };
	}

	/**
	 * Build the monotonic fence counter key for `topic`, co-located in the same
	 * Redis Cluster hash slot as `leaseKey` whenever the key syntax allows a
	 * hash tag.
	 * @param {string} leaseKey
	 * @param {string} topic
	 * @returns {{ fenceKey: string, sameSlot: boolean }}
	 */
	function fenceKeyFor(leaseKey, topic) {
		const outer = redis.options?.keyPrefix ?? '';
		const fullLease = outer + leaseKey;
		const slot = keySlot(fullLease);
		const open = fullLease.indexOf('{');
		const close = open === -1 ? -1 : fullLease.indexOf('}', open + 1);
		let fenceKey;
		if (open !== -1 && close > open + 1) {
			const outerOpen = outer.indexOf('{');
			const outerClose = outerOpen === -1 ? -1 : outer.indexOf('}', outerOpen + 1);
			if (outerOpen !== -1 && outerClose > outerOpen + 1) {
				fenceKey = client.key('crdt:persist:fence:' + topic);
			} else {
				const tag = fullLease.slice(open + 1, close);
				fenceKey = client.key('crdt:persist:fence:{' + tag + '}:' + topic);
			}
		} else if (!fullLease.includes('}')) {
			fenceKey = client.key('crdt:persist:fence:{' + fullLease + '}');
		} else {
			fenceKey = client.key('crdt:persist:fence:' + topic);
		}
		return { fenceKey, sameSlot: keySlot(outer + fenceKey) === slot };
	}

	/** Owner-checked compare-and-delete: never removes another holder's live lease. */
	async function releaseOwner(key, owner) {
		try {
			await evalCached(redis, LEASE_RELEASE_SCRIPT, 1, key, owner);
		} catch {
			/* TTL expires the lease if Redis is unreachable */
		}
	}

	/** Parse the script's decimal string into a positive safe integer. */
	function parseFenceToken(raw) {
		const value = typeof raw === 'string' && /^[1-9]\d*$/.test(raw) ? Number(raw) : raw;
		if (!Number.isSafeInteger(value) || value < 1) {
			throw operationError('CRDT_PERSIST_FENCE_INVALID', 'crdt: persist fence counter must be a positive safe integer', RangeError);
		}
		return value;
	}

	/**
	 * Acquire a per-topic persist lease with a unique owner token and a
	 * fencing token, running the same convergence barrier as
	 * `acquireLease`.
	 * @param {string} topic
	 * @returns {Promise<{ acquired: boolean, fresh: boolean, fence: number | null, key?: string, owner?: string, sentAt?: number }>}
	 */
	async function acquireFencedLease(topic) {
		if (destroyed) return { acquired: false, fresh: false, fence: null };
		assertRelayable(topic);
		let synced = false;
		let reached = true;
		if (known.has(topic) && (unrelayed.has(topic) || stale.has(topic) || queue.has(topic) || rounds.has(topic))) {
			reached = await syncRound(topic);
			synced = true;
			if (destroyed) return { acquired: false, fresh: false, fence: null };
		}
		await awaitRelayed(topic);
		if (destroyed) return { acquired: false, fresh: false, fence: null };
		assertSynced(topic, reached);

		const key = client.key('crdt:persist:' + topic);
		const owner = instanceId + ':' + randomBytes(8).toString('hex');
		const { fenceKey, sameSlot } = fenceKeyFor(key, topic);
		let sentAt = monotonicNow();
		let acquiredNow = false;
		let newlyAcquired = false;
		let rawFence = 0;

		if (sameSlot || countsReceivers) {
			const reply = await evalCached(redis, PERSIST_ACQUIRE_FENCED_SCRIPT, 2, key, fenceKey, instanceId, owner, persistLeaseMs, lastFences.get(topic) ?? '');
			acquiredNow = Number(reply[0]) === 1;
			newlyAcquired = Number(reply[1]) === 1;
			rawFence = reply[2];
			// Taking it up again needs no sync, as a renewal would not. The caller
			// still merges the stored snapshot.
			if (Number(reply[3]) === 1) synced = true;
		} else {
			const reply = await evalCached(redis, PERSIST_ACQUIRE_SINGLE_SCRIPT, 1, key, instanceId, owner, persistLeaseMs);
			acquiredNow = Number(reply[0]) === 1;
			newlyAcquired = Number(reply[1]) === 1;
			if (acquiredNow) {
				try {
					rawFence = await evalCached(redis, PERSIST_FENCE_SCRIPT, 1, fenceKey);
					if (await redis.get(key) !== owner) {
						return { acquired: false, fresh: false, fence: null };
					}
				} catch (err) {
					await releaseOwner(key, owner);
					throw err;
				}
			}
		}

		if (!acquiredNow) return { acquired: false, fresh: false, fence: null };

		let fence;
		try {
			fence = parseFenceToken(rawFence);
		} catch (err) {
			await releaseOwner(key, owner);
			throw err;
		}

		const abortLease = async () => {
			freshLeases.delete(topic);
			await releaseOwner(key, owner);
		};

		if (newlyAcquired) {
			freshLeases.add(topic);
			if (!synced && known.has(topic)) {
				let owned;
				try {
					reached = await syncRound(topic);
					if (destroyed) {
						await abortLease();
						return { acquired: false, fresh: false, fence: null };
					}
					await awaitRelayed(topic);
					assertSynced(topic, reached);
					sentAt = monotonicNow();
					owned = await evalCached(redis, LEASE_RENEW_SCRIPT, 1, key, owner, persistLeaseMs);
				} catch (err) {
					await abortLease();
					throw err;
				}
				if (Number(owned) !== 1) {
					freshLeases.delete(topic);
					return { acquired: false, fresh: false, fence: null };
				}
			}
		}
		if (destroyed || monotonicNow() - sentAt >= persistLeaseMs) {
			await abortLease();
			return { acquired: false, fresh: false, fence: null };
		}
		if (inflight.has(topic)) {
			await abortLease();
			throw relayPending();
		}
		try {
			assertSynced(topic, reached);
		} catch (err) {
			await abortLease();
			throw err;
		}
		const fresh = freshLeases.delete(topic);
		if (known.has(topic)) lastFences.set(topic, String(fence));
		return { acquired: true, fresh, fence, key, owner, sentAt };
	}

	/**
	 * Run `fn({ fresh, fence, signal }, owned)` while holding and periodically renewing
	 * the per-topic persist lease. Releases the lease with an owner-checked Lua
	 * script in `finally` so a slow holder whose lease expired never deletes a
	 * successor's live lease. Rejects when `fn` outlasts the time limit.
	 * @template T
	 * @param {string} topic
	 * @param {(ctx: { fresh: boolean, fence: number, signal: AbortSignal }, owned: () => boolean) => Promise<T> | T} fn
	 * @returns {Promise<{ acquired: boolean, fresh: boolean, fence: number | null, aborted: boolean, value: T | undefined }>}
	 */
	async function runLeased(topic, fn) {
		const lease = await acquireFencedLease(topic);
		if (!lease.acquired) {
			return { acquired: false, fresh: false, fence: null, aborted: false, value: undefined };
		}
		const key = /** @type {string} */ (lease.key);
		const owner = /** @type {string} */ (lease.owner);
		const fence = /** @type {number} */ (lease.fence);
		const fresh = lease.fresh;
		const controller = new AbortController();
		let leaseDeadline = /** @type {number} */ (lease.sentAt) + persistLeaseMs;
		let lost = false;
		let stopped = false;
		let renewing = false;
		/** @type {any} */
		let renewTimer = null;

		function stopTimer() {
			if (renewTimer !== null) {
				clearIntervalTimer(renewTimer);
				renewTimer = null;
			}
		}

		function markLost(message = 'crdt: persist lease lost before persistence completed') {
			if (lost) return;
			lost = true;
			stopTimer();
			mLeaseLost?.inc();
			controller.abort(operationError('CRDT_PERSIST_LEASE_LOST', message));
		}

		// Encoding a large document can block the renewal timer past the deadline.
		function owned() {
			if (destroyed || monotonicNow() >= leaseDeadline) markLost();
			return !lost;
		}

		const renewIntervalMs = Math.max(1, Math.floor(persistLeaseMs / 3));
		renewTimer = setIntervalTimer(() => {
			if (stopped || lost) { stopTimer(); return; }
			if (!owned() || renewing) return;
			renewing = true;
			const tickSentAt = monotonicNow();
			evalCached(redis, LEASE_RENEW_SCRIPT, 1, key, owner, persistLeaseMs).then((res) => {
				renewing = false;
				if (stopped || lost) return;
				if (destroyed || Number(res) !== 1 || monotonicNow() >= leaseDeadline) {
					markLost();
				} else {
					leaseDeadline = tickSentAt + persistLeaseMs;
					mLeaseRenewals?.inc();
				}
			}, (err) => {
				renewing = false;
				if (stopped || lost) return;
				report(err);
				if (destroyed || monotonicNow() >= leaseDeadline) markLost();
			});
		}, renewIntervalMs);
		if (renewTimer && renewTimer.unref) renewTimer.unref();

		const { promise: overdue, reject: giveUp } = Promise.withResolvers();
		const limitTimer = setTimer(() => {
			markLost('crdt: persistence did not finish within the time limit');
			giveUp(controller.signal.reason);
		}, Math.min(Math.max(PERSIST_LIMIT_MS, persistLeaseMs), MAX_TIMER_MS));
		limitTimer?.unref?.();

		activePersistLeases.add(markLost);
		try {
			const value = await Promise.race([fn({ fresh, fence, signal: controller.signal }, owned), overdue]);
			return { acquired: true, fresh, fence, aborted: !owned(), value };
		} finally {
			stopped = true;
			stopTimer();
			clearTimer(limitTimer);
			activePersistLeases.delete(markLost);
			await releaseOwner(key, owner);
		}
	}

	async function withPersistLease(topic, fn) {
		if (typeof topic !== 'string' || topic.length === 0) {
			throw operationError('CRDT_INVALID_ARGUMENT', 'crdt: topic must be a non-empty string', TypeError);
		}
		if (typeof fn !== 'function') {
			throw operationError('CRDT_INVALID_ARGUMENT', 'crdt: withPersistLease callback must be a function', TypeError);
		}
		return runLeased(topic, ctx => fn(ctx));
	}

	/**
	 * Execute a full CRDT snapshot persistence cycle (`load` -> optional `merge`
	 * -> `getState` -> `store(topic, state, { fence, signal })`) under a
	 * periodically renewed, fenced persist lease. If the lease is lost or ran out
	 * before `store`, `store` is skipped and
	 * `signal.aborted` is true. Backwards-compatible with 2-arg `store(topic, state)`.
	 * @param {string} topic
	 * @param {{ load?: (topic: string, opts?: { signal: AbortSignal }) => any, store: (topic: string, state: any, opts?: { fence: number, signal: AbortSignal }) => any }} persist
	 * @param {(() => any) | { getState: () => any, merge?: (loaded: any) => any, alwaysLoad?: boolean }} hooks
	 */
	async function persistWithLease(topic, persist, hooks) {
		if (typeof topic !== 'string' || topic.length === 0) {
			throw operationError('CRDT_INVALID_ARGUMENT', 'crdt: topic must be a non-empty string', TypeError);
		}
		if (!persist || typeof persist !== 'object' || typeof persist.store !== 'function') {
			throw operationError('CRDT_INVALID_ARGUMENT', 'crdt: persistWithLease requires a persist object with a store function', TypeError);
		}
		const opts = typeof hooks === 'function' ? { getState: hooks } : hooks;
		if (!opts || typeof opts !== 'object' || typeof opts.getState !== 'function') {
			throw operationError('CRDT_INVALID_ARGUMENT', 'crdt: persistWithLease requires a getState function', TypeError);
		}
		if (opts.merge !== undefined && typeof opts.merge !== 'function') {
			throw operationError('CRDT_INVALID_ARGUMENT', 'crdt: persistWithLease merge must be a function', TypeError);
		}
		if (opts.alwaysLoad !== undefined && typeof opts.alwaysLoad !== 'boolean') {
			throw operationError('CRDT_INVALID_ARGUMENT', 'crdt: persistWithLease alwaysLoad must be a boolean', TypeError);
		}
		const outcome = await runLeased(topic, async ({ fresh, fence, signal }, owned) => {
			if (typeof persist.load === 'function' && (fresh || opts.alwaysLoad === true)) {
				const loaded = await persist.load(topic, { signal });
				if (!owned()) return false;
				if (loaded != null && opts.merge) {
					await opts.merge(loaded);
					if (!owned()) return false;
				}
			}
			const state = await opts.getState();
			if (!owned() || state == null) return false;
			await persist.store(topic, state, { fence, signal });
			return true;
		});
		return {
			acquired: outcome.acquired,
			stored: outcome.acquired && outcome.value === true,
			fresh: outcome.fresh,
			fence: outcome.fence,
			aborted: outcome.aborted
		};
	}

	return {
		/** This instance's relay identity (stable for the coordinator's life). */
		instanceId,

		/**
		 * Register the inbound handlers and start the relay subscriber. The
		 * realtime layer calls this once per coordinator with:
		 *   - onUpdate(declKey, topic, bytes): apply a peer's update locally + fan out.
		 *   - onSyncRequest(declKey, topic, sv, fromInstance): if held, reply via
		 *     sendSyncReply. The coordinator also asks it locally to read the
		 *     replica's state, so it must reply synchronously.
		 *   - onSyncReply(declKey, topic, bytes): apply a peer's catch-up diff locally + fan out.
		 *   - hasTopic(declKey, topic): optional lightweight check for whether a topic
		 *     is currently loaded locally, used by background sweeps to avoid full state encodes.
		 * @param {{ onUpdate?: Function, onSyncRequest?: Function, onSyncReply?: Function, hasTopic?: Function }} h
		 */
		onMessage(h) {
			handlers = {
				onUpdate: typeof h.onUpdate === 'function' ? h.onUpdate : null,
				onSyncRequest: typeof h.onSyncRequest === 'function' ? h.onSyncRequest : null,
				onSyncReply: typeof h.onSyncReply === 'function' ? h.onSyncReply : null,
				hasTopic: typeof h.hasTopic === 'function' ? synchronous(h.hasTopic) : null
			};
			wired = true;
			ensureSubscriber();
		},

		/** Relay one applied update to peers so their replicas converge. */
		relayUpdate(declKey, topic, bytes) {
			remember(declKey, topic);
			publish({ v: ENVELOPE_VERSION, i: instanceId, k: KIND_UPDATE, d: declKey, t: topic, b: bytes });
		},

		/** Broadcast a cold-join sync request carrying this replica's state vector. */
		requestSync(declKey, topic, sv) {
			pushedRounds.delete(topic);
			remember(declKey, topic);
			ensureSubscriber(); // so the targeted reply finds a live subscriber
			joining.set(topic, monotonicNow() + persistLeaseMs);
			publish({ v: ENVELOPE_VERSION, i: instanceId, k: KIND_SYNC_REQUEST, d: declKey, t: topic, sv });
		},

		/** Answer a peer's sync request with the updates it lacks (targeted). */
		sendSyncReply(declKey, topic, bytes, toInstance) {
			if (toInstance === localReplyTo) {
				// A local state read (see readState), never published.
				if (capture && capture.declKey === declKey && capture.topic === topic) capture.bytes = bytes;
				return;
			}
			remember(declKey, topic);
			if (answering && answering.to === toInstance && answering.topic === topic && answering.declKey === declKey) {
				answering.replied = true;
				sendReply(declKey, topic, bytes, toInstance, answering.c, answering.v);
			} else {
				sendReply(declKey, topic, bytes, toInstance, undefined, undefined);
			}
		},

		/**
		 * Acquire or renew the topic's snapshot lease. Returns
		 * true when this instance holds the per-topic persist lease and may
		 * write. On false, reject the replica's store hook and retry unless
		 * the edits are already durable. A peer can hold the lease after
		 * unloading the document. Uses the same convergence and error barrier as
		 * `acquirePersistDetailed` and leaves its fresh flag pending.
		 * @param {string} topic
		 * @returns {Promise<boolean>}
		 */
		async acquirePersist(topic) {
			return (await acquireLease(topic, false)).acquired;
		},

		/**
		 * The boolean lease result plus whether this instance holds a newly
		 * acquired lease not yet reported fresh. The flag clears when this call
		 * returns it, not when the caller's write succeeds, so a caller keeps its
		 * own merge-pending state until a store succeeds.
		 * @param {string} topic
		 * @returns {Promise<{ acquired: boolean, fresh: boolean }>}
		 */
		acquirePersistDetailed(topic) {
			return acquireLease(topic, true);
		},

		withPersistLease,

		persistWithLease,

		/** Tear down the subscriber. Idempotent. */
		destroy() {
			if (destroyed) return;
			destroyed = true;
			for (const abortLease of [...activePersistLeases]) abortLease();
			activePersistLeases.clear();
			subscriberRecovery.reset();
			handlers = { onUpdate: null, onSyncRequest: null, onSyncReply: null, hasTopic: null };
			if (unsubscribeBreaker) unsubscribeBreaker();
			if (retryTimer !== null) { clearTimer(retryTimer); retryTimer = null; }
			for (const cancel of [...waitingPublishes]) cancel();
			for (const round of [...unsettledRounds]) {
				unsettledRounds.delete(round);
				if (!round.admissionSettled) {
					round.admissionSettled = true;
					round.release?.();
				}
			}
			for (const round of [...rounds.values()]) finishRound(round);
			queue.clear();
			unrelayed.clear();
			inflight.clear();
			stale.clear();
			oversize.clear();
			unpushable.clear();
			reported.clear();
			joining.clear();
			pushedRounds.clear();
			owed.clear();
			known.clear();
			freshLeases.clear();
			lastFences.clear();
			for (const key of [...assemblies.keys()]) dropAssembly(key);
			dropped.clear();
			if (subscriber) {
				const s = subscriber;
				subscriber = null;
				subscriberReady = null;
				try { s.quit().catch(() => s.disconnect()); } catch { /* already gone */ }
			}
		}
	};
}
