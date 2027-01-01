import { originalReceiptData } from '../shared/receipt-data.js';
import { containBatchCommits, containCommit, deliverAdmittedBatch, hasBatchReceipts, receiptData, receiptWire, relayBatchWithReceipts, reportCommit } from './_publish-receipts.js';
import { keepClientCommandDataOutOfErrors, keepCommandDataOutOfErrors } from '../shared/command-errors.js';
import { operationError } from '../shared/errors.js';
import { registerClusterHealth, redisConnectionState } from '../shared/cluster-dashboard.js';
import { collapseByCoalesceKey } from '../shared/_coalesce-batch.js';
import { RECEIVED_COALESCED, prepareCoalescedEnvelope, stringifyRelayEnvelope, appendRelayTrace } from '../shared/coalesced-envelope.js';
import { admittedBreaker, guardBreaker, keepsProbe, noCancellation } from '../shared/breaker-admission.js';
/**
 * Sharded Redis pub/sub bus for svelte-adapter-uws.
 *
 * SPUBLISH / SSUBSCRIBE variant of `createPubSubBus`. In Redis Cluster
 * deployments, sharded pub/sub keeps messages on the shard that owns
 * the channel rather than fanning out across every node, which reduces
 * cluster bus bandwidth proportionally to the number of subscribers
 * actually interested in each topic.
 *
 * Differs from `createPubSubBus` in three ways:
 *
 * - Per-topic channels (`channelPrefix + shardKey(topic)`), not one
 *   shared channel for everything. SSUBSCRIBE has no wildcard, so
 *   every subscriber must SSUBSCRIBE to each channel it cares about.
 * - Dynamic subscription: `follow(topic)` and `unfollow(topic)`
 *   maintain a refcount; `SSUBSCRIBE` on first follower per channel,
 *   `SUNSUBSCRIBE` on the last one out. Wire via `bus.hooks` for
 *   automatic management against WebSocket subscribe/unsubscribe.
 * - Requires Redis 7+. `activate()` runs `INFO server` and throws on
 *   older servers; users on Redis 6 should keep using `createPubSubBus`.
 *
 * @module svelte-adapter-uws-extensions/redis/sharded-pubsub
 */

import { randomBytes, now, monotonicNow, setTimer, clearTimer, setImmediateTimer, microtask } from '../shared/runtime.js';
import { fallbackRandom, fallbackHlc } from '../shared/platform-fallback.js';
import { parseRedisVersion } from '../shared/redis-version.js';
import { MAX_SHARDED_BUS_TOPICS } from '../shared/caps.js';
import { createBusValidator } from '../shared/bus-validate.js';
import { FOLLOW_SIGNALS, createSignalRouting, isSignal } from './_signals.js';
import { isHealthEvent } from '../shared/health-envelope.js';
import { createRelayMetrics } from './_relay-metrics.js';
import {
	createRelayQueue,
	DEACTIVATE_GAP_DEADLINE_MS,
	DEADLINE_EXCEEDED,
	joinDeactivations,
	raceDeadline
} from './_relay-queue.js';
import { createRelayCodecs } from './_relay-codec.js';
import { resolvePlatformContract } from '../shared/platform-contract.js';
import { createGapNotices, collectApplicationTopics, GAP_EVENT, GAP_MAX_JITTER_MS, GAP_SLICE } from './_gap-notices.js';
import { execMultiSlot, execMultiSlotNow, firstCommandError, isCluster, keySlot } from '../shared/cluster.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { PACKAGE_SOURCE, emitOperationalEvent, emitRegisteredFailure, formatAwayDuration } from '../shared/diagnostic.js';
import {
	REDIS_TRACE_ATTRIBUTES,
	carriedTraceContext,
	liveTraceContext,
	runTraceOperation,
	bindTraceContext,
	traceEnabled
} from '../shared/trace-context.js';
import { beforeQuit } from '../shared/redis-lifecycle.js';
import { startingActivation } from '../shared/redis-start.js';
import { openSubscriber, watchLiveness, closeConnection, heardSince, isReplyError, refusedShardSubscription, SUBSCRIBER_PARTIAL, SUBSCRIBER_FAILED, SUBSCRIBER_RESTORING, SUBSCRIBER_RESTORED } from '../shared/redis-subscriber.js';
import { attachHealth, announcersOf, isRefetchRequest, HEALTH_ANNOUNCERS, HINT_MAX_HOLD_MS } from '../shared/delivery-hints.js';
import { MULTI_WORKER_RUNTIME, UNSEQUENCED_DELIVERY, carriedSeq, carryEpoch, receivedOptions, relayedLocally, relayedBatchLocally, relayEntry } from '../shared/sequence-authority.js';
import { passSlots } from '../shared/platform-slots.js';
import { WRAPPED_PLATFORM, answerAcks, notePeerReplay, wrapTopicEpoch } from '../shared/topic-generation.js';
import { defineOptions, option } from '../shared/options.js';
import { markSideEffectHooks } from '../shared/ws-subscriptions.js';
import { synchronous, synchronousMapper } from '../shared/callbacks.js';

// Bound every shard (un)subscribe, including on an unresponsive master.
// ioredis signals a redirected SSUBSCRIBE separately via 'moved'.
const SHARD_SUBSCRIBE_TIMEOUT_MS = 5000;

// A reconciliation that leaves a wanted channel unsubscribed (its new owner
// refused it, timed out, or the slot map could not be read) is retried on its
// own: on a stable cluster no further subscriber error would ever trigger one.
// The delay doubles from the first to the second bound; a subscriber error
// still reconciles at once.
const RECONCILE_RETRY_FIRST_MS = 1000;
const RECONCILE_RETRY_MAX_MS = 30000;
// Check for silent subscription loss even when no event was emitted.
// Compare a slice per turn, off the message path.
const SHARD_STATE_CHECK_MS = 1000;
const SHARD_STATE_SLICE = 2048;
// A master demoted by a failover accepts subscriptions as a replica and says
// nothing about its new role, so the owners are read at this distance.
const OWNER_CHECK_MS = 10000;

// Upper bound on how long a queued relay batch waits before expiring as lost.
const MAX_PENDING_RELAY_MS = 5000;

// Bounds for shard subscription batching and concurrent slot reconciliations.
const MAX_SHARD_SUB_CHUNK = 512;
const MAX_SHARD_SUB_CONCURRENCY = 64;

// With a breaker, the bus publishes `degraded` / `recovered` on this topic,
// the pub/sub bus's default systemChannel, and peers exchange refetch
// requests on its shard channel.
const HEALTH_TOPIC = '__realtime';

// How an activation step's race against deactivate() ended.
const CANCELLED = Symbol('cancelled');

// What a gap notice of this bus names as its source.
const GAP_SOURCE = 'redis-sharded-pubsub';

/**
 * @typedef {Object} ShardedBusOptions
 * @property {import('#adapter/platform-contract').PlatformContract} [platformContract] - The receiving adapter's worker capabilities. Defaults to the active adapter's production contract.
 * @property {string} [channelPrefix='uws:sharded:'] - Prefix for sharded pub/sub channels.
 * @property {(topic: string) => string} [shardKey] - Map a topic to a shard label. The channel name is `channelPrefix + shardKey(topic)`. Default: identity (one channel per topic).
 * @property {{ subscribersOf(topic: string): number }} [subscribersAggregator] - Optional aggregator (typically from `redis/publish-rate`) wired with this bus's `localSubjects` as its `subjects` source. When present, `bus.subscribers(topic)` returns the cluster-wide count. When absent, `bus.subscribers(topic)` returns the local count only.
 */

/**
 * @typedef {Object} ShardedBus
 * @property {(platform: import('#adapter').Platform) => import('#adapter').Platform} wrap
 * @property {(platform: import('#adapter').Platform) => Promise<void>} activate
 * @property {() => Promise<void>} deactivate
 * @property {(topic: string) => Promise<void>} follow
 * @property {(topic: string) => Promise<void>} unfollow
 * @property {{ subscribe: Function, subscribeBatch: Function, unsubscribe: Function, close: Function }} hooks
 */

const validateOptions = defineOptions({
	factory: 'createShardedBus',
	label: 'sharded bus',
	types: 'ShardedBusOptions in redis/sharded-pubsub.d.ts'
}, {
	channelPrefix: option.known,
	platformContract: option.known,
	shardKey: option.known,
	subscribersAggregator: option.known,
	maxEnvelopeBytes: option.known,
	allowSystemTopics: option.boolean,
	breaker: option.collaborator,
	metrics: option.collaborator
});

/**
 * Create a sharded Redis pub/sub bus.
 *
 * @param {import('./index.js').RedisClient | import('./index.js').RedisClusterClient} client
 * @param {ShardedBusOptions} [options]
 * @returns {ShardedBus}
 */
export function createShardedBus(client, options = {}) {
	keepClientCommandDataOutOfErrors(client);
	options = validateOptions(options);
	const receiving = resolvePlatformContract(options.platformContract, 'sharded bus', ['publish', 'subscribers']);
	const channelPrefix = options.channelPrefix ?? 'uws:sharded:';
	if (typeof channelPrefix !== 'string') {
		throw new Error('sharded bus: channelPrefix must be a string');
	}
	if (options.shardKey !== undefined && typeof options.shardKey !== 'function') {
		throw new Error('sharded bus: shardKey must be a function');
	}
	// ioredis prefixes shard commands and Redis returns the full wire name.
	// Keep logical channel names in the bus and hash the bytes Redis sees.
	const driverPrefix = client.redis.options?.keyPrefix || '';
	const wirePrefix = driverPrefix + channelPrefix;
	const channelSlot = channel => keySlot(driverPrefix + channel);
	const shardKey = synchronousMapper(options.shardKey) || ((topic) => topic);
	const subscribersAggregator = options.subscribersAggregator;
	if (subscribersAggregator !== undefined && (
		!subscribersAggregator || typeof subscribersAggregator.subscribersOf !== 'function'
	)) {
		throw new Error('sharded bus: subscribersAggregator must expose subscribersOf(topic)');
	}
	const clusterSubscribersOf = synchronous((topic) => subscribersAggregator.subscribersOf(topic));
	const instanceId = randomBytes(8).toString('hex');

	const b = options.breaker;
	const m = options.metrics;
	const relayMetrics = createRelayMetrics(m, 'sharded_pubsub');
	const mt = m?.mapTopic || (() => 'all');
	const mRelayed = m?.counter('sharded_pubsub_messages_relayed_total', 'Messages SPUBLISHed', ['topic']);
	const mReceived = m?.counter('sharded_pubsub_messages_received_total', 'Messages received via SSUBSCRIBE', ['topic']);
	const mEchoSuppressed = m?.counter('sharded_pubsub_echo_suppressed_total', 'Messages dropped by echo suppression');
	const mBatchRejected = m?.counter('sharded_pubsub_batch_rejected_total', 'Batched publishes refused before local or remote delivery', ['reason']);
	const mParseErrors = m?.counter('sharded_pubsub_parse_errors_total', 'Malformed envelopes dropped on receive');
	const mFollows = m?.counter('sharded_pubsub_ssubscribes_total', 'SSUBSCRIBE calls');
	const mUnfollows = m?.counter('sharded_pubsub_sunsubscribes_total', 'SUNSUBSCRIBE calls');
	const mResubscribes = m?.counter('sharded_pubsub_resubscribes_total', 'Channels re-subscribed on a new owner after a cluster reshard');

	function channelFor(topic) {
		return channelPrefix + shardKey(topic);
	}

	// degraded / recovered and refetch hints, on a bus with a breaker, go
	// through the announcer it shares with every other bus on its platform and
	// HEALTH_TOPIC (see shared/delivery-hints.js), from a successful activation
	// until deactivate(). The bus follows the health topic's shard channel,
	// where peers send their requests.
	const announcesHealth = !!(b && typeof b.subscribe === 'function');
	const hintShard = announcesHealth ? channelFor(HEALTH_TOPIC) : null;
	const wireHint = hintShard === null ? null : driverPrefix + hintShard;
	const healthSource = announcesHealth ? {
		breaker: b,
		relay: (data) => scheduleRelay(/** @type {string} */ (hintShard), JSON.stringify({ instanceId, topic: HEALTH_TOPIC, event: 'recovered', data, s: false }), [HEALTH_TOPIC]),
		// An empty batch on the health topic's shard channel: peers parse it
		// and deliver nothing.
		probe: () => client.redis.spublish(/** @type {string} */ (hintShard), JSON.stringify({ instanceId, batch: [] })),
		gone: () => client.redis.status === 'end',
		healthy: () => {
			if (!active) return;
			if (isCluster(client.redis)) scheduleReconcile();
			else if (missingStandalone.size || subscriberEndReported) scheduleReopen(true);
		},
		detached: () => {
			if (readyListener !== null || typeof client.redis.once !== 'function') return;
			readyListener = reattach;
			client.redis.once('ready', readyListener);
		}
	} : null;
	/** @type {ReturnType<typeof attachHealth> | null} */
	let hints = null;
	/** @type {any} */
	let healthPlatform = null;
	function attachTo(platform) {
		if (healthSource === null || (healthPlatform === platform && hints?.live)) return;
		hints?.detach();
		healthPlatform = platform;
		hints = attachHealth(platform, HEALTH_TOPIC, healthSource);
	}
	// A bus detached because its connection ended attaches again once the
	// connection is back: on its ready event, or a relay that succeeded.
	/** @type {(() => void) | null} */
	let readyListener = null;
	function reattach() {
		readyListener = null;
		if (healthPlatform !== null && hints !== null && !hints.live) attachTo(healthPlatform);
	}
	function relayedOk(submitted) {
		if (submitted !== gapNotices.generation) return;
		if (hints !== null && !hints.live) reattach();
		hints?.relayed();
		gapNotices.relayed(submitted);
	}
	function stopReadyListener() {
		if (readyListener !== null) client.redis.removeListener?.('ready', readyListener);
		readyListener = null;
	}
	// An activation failed since the last one that succeeded: the connections
	// served meanwhile missed what peers published.
	let activationFailed = false;
	// The retry of a refused health channel subscription.
	/** @type {any} */
	let healthRetry = null;
	let healthRetryMs = 0;
	let healthFailing = false;

	const validator = createBusValidator({
		label: 'sharded bus',
		maxBytes: options.maxEnvelopeBytes,
		allowSystemTopics: options.allowSystemTopics === true,
		allowedSystemTopics: []
	});

	// Whether this bus carries a frame to the other workers of this process at
	// all: their receivers apply this same envelope rule, so a frame it refuses
	// (a `__` topic it does not admit, a malformed name) can only reach them
	// through the adapter's relay. So does a signal, which the receivers in
	// other processes accept. Only read on a multi-worker runtime (see
	// relayedLocally).
	const signals = createSignalRouting(options.allowSystemTopics);
	let processId; // of the platform this bus wraps, for signals.stamp()
	const relayedEntry = signals.stamps ? (m) => signals.stamp(relayEntry(m), processId) : relayEntry;
	const reachesSiblings = (topic, event) => validator.acceptEnvelope(topic, event);
	const entryReachesSiblings = (m) => reachesSiblings(m.topic, m.event);

	// Wire codecs registered on THIS instance, keyed by capability. A
	// `shared: true` stateless codec relays its logical event over the shard
	// channel; a receiving instance re-derives the codec from this map and
	// re-runs its own native cohort split locally (only the capability token
	// crosses the bus, never the codec). Populated by the wrap's registerWireCodec.
	// A stateless codec is handed to the platform contained: a failing encode
	// sends the frame as JSON and is reported (see _relay-codec.js).
	const wireCodecs = createRelayCodecs(attributes => emitRegisteredFailure(EXTENSIONS_ERROR_IDS.SHARDED_RELAY_CODEC_FAILED, { attributes }));

	// Sharded subscriber connections. Standalone: one duplicate. Cluster: one
	// subscriber connection per master, with each channel ssubscribed on the
	// master owning its slot. ioredis `Cluster.ssubscribe()` does not resolve
	// against a cluster (the call hangs), but a direct `node.ssubscribe()` on the
	// owning master subscribes and delivers `smessage`. The owner is resolved
	// natMap-agnostically by node id (CLUSTER SLOTS owner id -> CLUSTER MYID).
	/** @type {import('ioredis').Redis | null} */
	let subStandalone = null;
	/** @type {Map<string, import('ioredis').Redis>} nodeId -> subscriber connection */
	const subByNodeId = new Map();
	// Connections to nodes that own no slots any more. Each delivers a channel
	// until the reconciliation has it on the new owner, then all are closed.
	/** @type {Set<import('ioredis').Redis>} */
	const retired = new Set();
	let ownersReadAt = -Infinity;
	// Asks each of those for a PING while the bus is open on a cluster; one that
	// stopped answering is closed, and its end hands its channels to the
	// reconciliation (see masterEnded).
	/** @type {{ stop(): void } | null} */
	let subLiveness = null;
	/** @type {WeakMap<object, string>} subscriber connection -> its master's node id */
	const subIdOf = new WeakMap();
	/** @type {WeakMap<object, Set<{ slot: number, redirect: () => void, ended: () => void, answered: (() => void) | null }>>} */
	const shardRequests = new WeakMap();
	/** @type {WeakMap<object, { active: number, head: number, waiting: Map<number, () => void> }>} */
	const subscribeLimits = new WeakMap();
	/** @type {WeakSet<object>} sockets with a wakeOnAnswer() listener */
	const answerWaits = new WeakSet();
	/** @type {Map<string, Set<{ slot: number, channels: string[], heard: () => boolean }>>} timed-out commands awaiting an ownership check per connection */
	const uncheckedRequests = new Map();
	// Why a master the last topology refresh read did not give its id, if one did not.
	/** @type {unknown} */
	let masterUnread = null;
	// When the slot map was last read on the bus's behalf (see refreshSlotMap).
	let slotMapReadAt = -Infinity;
	// A master evicted by ioredis returns only on a pool refresh. The
	// existing shard-state tick keeps discovery independent of the longer
	// backoff for refused commands until the next +node wakes reconciliation.
	let awaitingMaster = false;
	/** @type {Array<{start: number, end: number, nodeId: string}> | null} */
	let slotRanges = null;
	let subReady = false;
	let shardStateTimer = null;
	// The replacement of a standalone subscriber that ended, and its backoff.
	/** @type {any} */
	let reopenTimer = null;
	let reopenRetryMs = 0;
	let reopenAttempt = null;
	// Repairs in a row that lost their connection. After the second one the
	// ready event no longer skips the backoff.
	let repairCuts = 0;
	// A subscriber connection ended since the last restore that completed.
	let subscriberEndReported = false;
	/** @type {number | null} */
	let subscriberFailedAt = null;
	let reconcileRestored = false;
	function noteSubscriberFailure() {
		if (subscriberFailedAt === null) subscriberFailedAt = monotonicNow();
	}
	function reportSubscriberRecovered(clientsReloaded) {
		if (subscriberFailedAt === null) return;
		const awayMs = Math.max(0, Math.round(monotonicNow() - subscriberFailedAt));
		subscriberFailedAt = null;
		emitOperationalEvent({
			source: PACKAGE_SOURCE,
			component: 'runtime.redis.sharded-pubsub',
			event: 'redis.sharded-pubsub.subscriber.recovered',
			severity: 'info',
			dataClass: 'operational',
			message: clientsReloaded
				? `The sharded pub/sub bus subscriber connection is back after ${formatAwayDuration(awayMs)}; clients were asked to reload.`
				: `The sharded pub/sub bus subscriber connection is back after ${formatAwayDuration(awayMs)}.`,
			attributes: { awayMs, clientsReloaded }
		});
	}
	let active = false;
	let stopDashboard = null;
	function startDashboard() {
		if (stopDashboard) return;
		stopDashboard = registerClusterHealth('sharded-pubsub', () => ({
			backend: 'redis',
			connection: redisConnectionState(client.redis),
			attached: active,
			subscribers: subStandalone ? 1 : subByNodeId.size,
			subscribedChannels: subscribedChannels.size,
			pendingChannels: pendingChannels.size,
			queue: relayQueue.state.snapshot()
		}));
	}

	// The activation in flight, which overlapping activate() calls share, and
	// the handle deactivate() cancels it with.
	/** @type {Promise<void> | null} */
	let activation = null;
	/** @type {{ cancelled: boolean, cancel: () => void } | null} */
	let attempt = null;
	/** @type {(() => void) | null} Takes the bus off the work the client's quit() finishes first. */
	let forgetQuit = null;
	/** @type {import('#adapter').Platform | null} */
	let activePlatform = null;
	// The last topic noted for this platform. It stays noted, so a run of
	// frames on one topic does the lookup once.
	let notedTopic = null;
	// Whether activePlatform has a tracing provider, read once at activate.
	let activeTracing = false;
	let clearIncomingContext = null;

	/** @type {Map<string, { count: number, channel: string, admitted: boolean }>} topic -> followers and the channel they reserved */
	const follows = new Map();
	/** @type {Map<string, number>} channel -> # of topics resolving to it */
	const channelRefcounts = new Map();
	/** @type {Map<string, Promise<void>>} channel -> shared admission */
	const pendingChannels = new Map();
	// Wanted after admission, including channels awaiting repair. On Cluster
	// channelNode identifies the ones already held. On standalone the shared
	// subscriber restores only acknowledged subscriptions after a reconnect.
	/** @type {Map<string, { sent: boolean }>} */
	const missingStandalone = new Map();
	let standaloneReady = false;
	/** @type {Set<string> | null} previously held channels awaiting the shared subscriber's restore */
	let restoringStandalone = null;
	/** @type {Set<string>} */
	const subscribedChannels = new Set();
	/** @type {Map<string, string>} channel -> node id it is currently ssubscribed on (cluster) */
	const channelNode = new Map();
	/** @type {ReturnType<typeof setTimeout> | null} pending reconcile: the debounce after a subscriber error, or a retry */
	let reconcileTimer = null;
	let reconcileDueAt = 0;
	let reconciling = false;
	let reconcileAgain = false;
	// Bumped by subClose. A topology refresh or a subscribe still awaiting Redis
	// when the bus closes sees a different generation and stops before it opens
	// a connection or records state that nothing would clean up.
	let subGeneration = 0;
	// Set by subEnsure, cleared by subClose: a refresh started while the bus is
	// closed (by work that outlived the close) opens nothing.
	let subOpen = false;
	// Delay of the next retry; 0 while the last reconciliation completed.
	let reconcileRetryMs = 0;
	// One report per failure streak for each kind of failure, re-armed by a
	// reconciliation that completes: a channel its new owner refuses fails
	// again on every later reconciliation.
	let refreshFailing = false;
	let channelsFailing = false;
	// Set when a subscriber error signals a possible reshard, so the next
	// subscribe refreshes the slot map before resolving an owner (rather than
	// blind-subscribing on a stale - and therefore hanging - old owner).
	let topologyDirty = false;
	/** @type {Promise<void> | null} in-flight topology refresh, shared by concurrent callers */
	let topologyRefresh = null;
	// ws -> followed topic -> the hook call that counted it. A failed call
	// releases only the topics still mapped to its own owner record, and a
	// call that finds a topic still pending waits for that owner's outcome.
	/** @type {WeakMap<any, Map<string, { pending: Promise<void> | null }>>} */
	let wsFollows = new WeakMap();
	// Sockets whose close hook ran. An app hook that awaits before delegating
	// can reach subscribe after close, and nothing would release that follow.
	// Not reset by deactivate: a closed socket stays closed.
	/** @type {WeakSet<object>} */
	const closedSockets = new WeakSet();


	// Bounded FIFO tick batches: coalesce SPUBLISHes across channels
	// within one event-loop iteration into bounded pipelined calls. Each
	// entry tracks the underlying topic list so the relayed-messages
	// counter stays accurate when batch envelopes carry many messages.
	// The queue keeps its setImmediate referenced so an otherwise idle
	// process runs the flush before it can sleep or exit.
	const relayQueue = createRelayQueue({
		submit: flushRelay, metrics: m, prefix: 'sharded_pubsub', maxEnvelopeBytes: validator.maxBytes,
		maxPendingMs: MAX_PENDING_RELAY_MS,
		expired: (batch) => {
			const submitted = gapNotices.generation;
			for (let i = 0; i < batch.length; i++) gapNotices.lostOutbound(batch[i].topics, submitted);
		},
		dropped: (reason, envelopes, messages) => {
			if (reason === 'queue_full' || reason === 'expired') hints?.lostOutbound();
			relayMetrics?.dropped(reason, envelopes, messages);
		},
		overflow: attributes => emitRegisteredFailure(EXTENSIONS_ERROR_IDS.SHARDED_RELAY_BURST, { attributes })
	});

	// Which followed topics missed frames: all of them after the standalone
	// subscriber reconnected or an activation that had failed, otherwise the
	// ones on the shard channels a reconciliation had to subscribe again.
	let gapEverywhere = false;
	/** @type {Set<string>} */
	const gapChannels = new Set();
	// The affected topics this instance follows and has subscribers for, each
	// with its local subscriber count. Iterated lazily across GAP_SLICE turns.
	function* localTopics(platform) {
		const everywhere = gapEverywhere;
		gapEverywhere = false;
		const channels = new Set(gapChannels);
		gapChannels.clear();
		if (!everywhere && channels.size === 0) return;
		const topics = [...follows.keys()];
		let skipped = 0;
		for (let i = 0; i < topics.length; i++) {
			// A second cut can fall inside the hold or between slices.
			// The next restore schedules a fresh sweep.
			if (subStandalone && standaloneOffline(subStandalone)) return;
			const topic = topics[i];
			const application = !(topic.charCodeAt(0) === 95 && topic.charCodeAt(1) === 95);
			const channel = application ? follows.get(topic)?.channel ?? null : null;
			if (channel !== null && (everywhere || channels.has(channel)) && subscribedChannels.has(channel)
				&& !missingStandalone.has(channel) && !restoringStandalone?.has(channel)
				&& (!isCluster(client.redis) || channelNode.has(channel))) {
				const count = platform.subscribers(topic) | 0;
				if (count > 0) {
					yield /** @type {[string, number]} */ ([topic, count]);
					continue;
				}
			}
			if (++skipped >= GAP_SLICE) { skipped = 0; yield null; }
		}
	}

	// Gap notices (see _gap-notices.js): the adapter's `__realtime.gap` event
	// on each application topic whose subscribers may have missed frames. A
	// notice for the other instances goes straight to the relay queue, on the
	// topic's own shard channel: it is not delivered here, and it does not end
	// an oversized streak.
	const gapNotices = createGapNotices({
		source: GAP_SOURCE,
		platform: () => activePlatform,
		localTopics,
		relay: (topic, data, jitterMs) => {
			const msg = JSON.stringify({ instanceId, topic, event: GAP_EVENT, data, s: false, j: jitterMs });
			// Every peer would drop a notice over the envelope bound unread.
			if (!validator.acceptRaw(msg)) return;
			if (!relayQueue.push(msg, 1, channelFor(topic), [topic])) gapNotices.lostOutbound(topic);
		}
	});

	// UTF-8 uses at most three bytes per UTF-16 code unit. Short strings
	// fit without another scan of the common small-message path.
	const safeEnvelopeChars = Math.floor(validator.maxBytes / 3);
	let envelopeOversized = false;
	function scheduleRelay(channel, msg, topics, checked = false) {
		if (!checked && msg.length > safeEnvelopeChars && !validator.acceptRaw(msg)) {
			relayMetrics?.dropped('envelope_oversized', 1, topics.length);
			if (!envelopeOversized) {
				envelopeOversized = true;
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.PUBSUB_ENVELOPE_OVERSIZED, {
					attributes: { maxEnvelopeBytes: validator.maxBytes }
				});
			}
			gapNotices.lostOutbound(topics);
			return false;
		}
		envelopeOversized = false;
		if (relayQueue.push(msg, topics.length, channel, topics)) return true;
		gapNotices.lostOutbound(topics);
		return false;
	}

	// Relay one envelope on its shard channel from inside a producer operation,
	// carrying its trace context when the encoded result still fits under
	// maxEnvelopeBytes. Every receiving instance enforces that cap before
	// parsing, so an envelope the trace fields push over it would be dropped by
	// every peer; the message goes without them instead. An envelope over the
	// cap on its own is reported and dropped by scheduleRelay.
	let traceOmissionReported = false;
	function relayTraced(channel, env, topics, traceContext, dataJson) {
		return relaySerialized(channel, stringifyRelayEnvelope(env, dataJson), topics, traceContext);
	}
	function relaySerialized(channel, plain, topics, traceContext) {
		if (traceContext === null) {
			return scheduleRelay(channel, plain, topics);
		}
		const traced = appendRelayTrace(plain, traceContext);
		if (validator.acceptRaw(traced)) {
			return scheduleRelay(channel, traced, topics);
		}
		if (!traceOmissionReported && validator.acceptRaw(plain)) {
			traceOmissionReported = true;
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.SHARDED_TRACE_OMITTED, {
				attributes: { maxEnvelopeBytes: validator.maxBytes }
			});
		}
		return scheduleRelay(channel, plain, topics);
	}

	function acceptInboundEnvelope({ topic, event, data, processId: origin }, receivedShard) {
		return acceptInbound(topic, event, data, origin, receivedShard);
	}

	// Read single events and batch entries at separate sites. Mixing their
	// plain, stored and legacy shapes slows down field access on V8.
	function acceptInbound(topic, event, data, origin, receivedShard) {
		const signal = !validator.acceptEnvelope(topic, event);
		if ((signal ? !isSignal(topic, event) : topic === HEALTH_TOPIC && !isHealthEvent(event, data))
			|| String(shardKey(topic)) !== receivedShard) {
			mParseErrors?.inc();
			return false;
		}
		// A signal this bus declines, or the adapter's relay already
		// delivered here, is not malformed.
		return !signal || signals.admits(origin, activePlatform?.processId);
	}

	let lastInboundRefetchAt = -Infinity;
	// On a bus with a breaker, peer refetch requests merge through `hints`.
	// On a bus without a breaker, space inbound refetch requests by at least
	// HINT_MAX_HOLD_MS so repeated peer frames cannot trigger unbounded reloads.
	function admitInboundRefetch(topic, event, data) {
		if (topic !== HEALTH_TOPIC || !isRefetchRequest({ event, data })) return true;
		if (hintShard !== null) {
			hints?.peerLost();
			return false;
		}
		const at = monotonicNow();
		if (at - lastInboundRefetchAt < HINT_MAX_HOLD_MS) return false;
		lastInboundRefetchAt = at;
		return true;
	}

	// Local delivery of one envelope relayed by another instance. The untraced
	// receive path calls it directly; on a Platform with a tracing provider it
	// runs inside a consumer operation parented on the producer's context.
	function deliverEnvelope(parsed, receivedShard, platform) {
		// Coalesced relay: re-coalesce onto local subscribers (latest-value-
		// wins per ws+key), mirroring the publishing instance's sendCoalesced.
		// Precedes the batch/single branches so a coalesced frame is never
		// broadcast.
		if (parsed.coalesced === true) {
			if (!acceptInboundEnvelope(parsed, receivedShard)) return;
			if (!admitInboundRefetch(parsed.topic, parsed.event, parsed.data)) return;
			mReceived?.inc({ topic: mt(parsed.topic) });
			// A platform without sendCoalesced cannot coalesce per key at all, so
			// the value goes out as a plain publish: every subscriber still gets
			// it, as the wire branch below falls back to JSON. Unsequenced, like the
			// coalesced send it stands in for.
			if (!receiving.coalesced) {
				platform[receiving.receive](parsed.topic, parsed.event, parsed.data, UNSEQUENCED_DELIVERY);
				return;
			}
			const fullKey = parsed.topic + '\0' + (parsed.coalesceKey == null ? '' : parsed.coalesceKey);
			platform.forEachSubscriber(parsed.topic, (ws) => {
				platform.sendCoalesced(ws, { key: fullKey, topic: parsed.topic, event: parsed.event, data: parsed.data });
			});
			// Once per value: sendCoalesced runs per socket, or not at all.
			platform[RECEIVED_COALESCED]?.(parsed.topic, parsed.event, parsed.data);
			return;
		}
		// Shared binary fan-out relay: a stateless `shared: true` codec
		// published on another instance. Re-derive the codec by capability and
		// re-run publishWire locally so THIS instance does its own native cohort
		// split (its own server-wide wire-id, its own subscribers); relay: false
		// stops a re-relay loop. Falls back to a plain JSON publish when the
		// codec is not registered here (a pure-subscriber instance) - still a
		// correct delivery. Precedes the batch/single branches.
		if (parsed.wire === true) {
			if (typeof parsed.capability !== 'string') {
				mParseErrors?.inc();
				return;
			}
			if (!acceptInboundEnvelope(parsed, receivedShard)) return;
			if (!admitInboundRefetch(parsed.topic, parsed.event, parsed.data)) return;
			mReceived?.inc({ topic: mt(parsed.topic) });
			const codec = wireCodecs.codecs.get(parsed.capability);
			if (codec && (receiving.publishWire || receiving.receive === 'deliverReceived')) {
				wireCodecs.receiving(platform, parsed.topic);
				const opts = receivedOptions(parsed.s, undefined, parsed.compress === true ? true : undefined, parsed.epoch);
				if (receiving.receive === 'deliverReceived') platform.deliverReceived(parsed.topic, parsed.event, parsed.data, { ...opts, wire: codec });
				else platform.publishWire(parsed.topic, parsed.event, parsed.data, codec, opts);
			} else {
				const opts = receivedOptions(parsed.s, undefined, parsed.compress === true, parsed.epoch);
				platform[receiving.receive](parsed.topic, parsed.event, parsed.data, opts);
			}
			return;
		}
		if (Array.isArray(parsed.batch)) {
			const local = [];
			for (let i = 0; i < parsed.batch.length; i++) {
				const m = parsed.batch[i] ?? {};
				const { topic, event, data } = m;
				if (!acceptInbound(topic, event, data, m.processId, receivedShard)) continue;
				if (!admitInboundRefetch(topic, event, data)) continue;
				mReceived?.inc({ topic: mt(topic) });
				const options = receivedOptions(m.s, m.j, parsed.compress === true ? true : undefined, m.epoch);
				if (m.epoch !== undefined && m.r !== 0 && topic !== notedTopic && notePeerReplay(platform, topic, options)) notedTopic = topic;
				local.push({ topic, event, data, options });
			}
			if (local.length === 0) return;
			// A peer's platform batched these; this one may not have the batched
			// lane, and then each message goes out on its own. So does a batch of
			// one: `publishBatched` counts against this instance's own egress
			// limits, `deliverReceived` does not.
			if (receiving.receiveBatch && (local.length > 1 || receiving.receive !== 'deliverReceived')) {
				platform.deliverReceivedBatch(local, parsed.compress === true ? { compress: true } : undefined);
			} else if (receiving.batch && (local.length > 1 || receiving.receive !== 'deliverReceived')) {
				platform.publishBatched(local, parsed.compress === true ? { compress: true } : undefined);
			} else {
				for (let i = 0; i < local.length; i++) {
					platform[receiving.receive](local[i].topic, local[i].event, local[i].data, { ...local[i].options, compress: parsed.compress === true });
				}
			}
		} else {
			const { topic, event, data, epoch } = parsed;
			if (!acceptInbound(topic, event, data, parsed.processId, receivedShard)) return;
			if (!admitInboundRefetch(topic, event, data)) return;
			mReceived?.inc({ topic: mt(topic) });
			// A gap notice of a peer's bus or replay store: the topic is owed a notice here, which
			// goes out in this instance's next round, merged with every other
			// report for it. Any other event of that name is delivered as is.
			if (event === GAP_EVENT && gapNotices.isPeerNotice(parsed)) {
				gapNotices.peerLost(topic, data);
				return;
			}
			// Re-apply the de-herd window (`j`) and the origin's seq choice (`s`);
			// `relay: false` stops the re-relay.
			const opts = receivedOptions(parsed.s, parsed.j, parsed.compress, epoch);
			if (epoch !== undefined && topic !== notedTopic && parsed.r !== 0 && notePeerReplay(platform, topic, opts)) notedTopic = topic;
			platform[receiving.receive](topic, event, data, opts);
		}
	}

	function deliverTraced(parsed, receivedShard, platform) {
		const parent = carriedTraceContext(parsed);
		// Clear the subscriber's inherited context, including async descendants
		// of delivery, when no remote parent was carried.
		if (parent === null) return clearIncomingContext(() => deliverEnvelope(parsed, receivedShard, platform));
		runTraceOperation(platform, 'redis.sharded-pubsub.receive', 'consumer', parent, REDIS_TRACE_ATTRIBUTES,
			() => deliverEnvelope(parsed, receivedShard, platform));
	}

	// One publish as the bus relays it. The de-herd window (`j`) and the seq
	// choice (`s`: an authoritative number, or `false` for a publish without a
	// seq) ride along when set; the common publish's envelope stays byte-identical.
	function singleEnvelope(topic, event, data, opts) {
		const env = { instanceId, topic, event, data };
		if (opts && typeof opts.jitterMs === 'number' && opts.jitterMs > 0) {
			/** @type {any} */ (env).j = opts.jitterMs;
		}
		const s = opts ? carriedSeq(opts.seq) : undefined;
		if (s !== undefined) /** @type {any} */ (env).s = s;
		if (s !== false && opts?.epoch != null) carryEpoch(env, opts);
		if (typeof opts?.compress === 'boolean') /** @type {any} */ (env).compress = opts.compress;
		return signals.stamps ? signals.stamp(env, processId) : env;
	}

	function batchEnvelope(batch, options) {
		const env = { instanceId, batch };
		if (options?.compress === true) /** @type {any} */ (env).compress = true;
		return env;
	}

	const encodeBatch = mBatchRejected ? (env) => {
		try { return JSON.stringify(env); } catch (err) {
			mBatchRejected.inc({ reason: 'serialize' });
			throw err;
		}
	} : JSON.stringify;

	function oversizedBatch(plain) {
		if (plain !== null && (plain.length <= safeEnvelopeChars || validator.acceptRaw(plain))) {
			if (!traceOmissionReported) {
				traceOmissionReported = true;
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.SHARDED_TRACE_OMITTED, {
					attributes: { maxEnvelopeBytes: validator.maxBytes }
				});
			}
			return plain;
		}
		mBatchRejected?.inc({ reason: 'oversized' });
		throw operationError('RELAY_ENVELOPE_TOO_LARGE', 'sharded bus: batched relay envelope exceeds maxEnvelopeBytes', RangeError);
	}

	// Reserve every shard envelope before delivering any part of the call locally.
	function admitBatch(prepared) {
		// Every entry relay:false: nothing to relay, nothing to charge.
		if (prepared.length === 0) return null;
		const first = relayQueue.admit(prepared);
		if (first === null) {
			mBatchRejected?.inc({ reason: 'queue_full' });
			throw operationError('RELAY_QUEUE_FULL', 'sharded bus: relay queue is full; the batched publish was not delivered', RangeError);
		}
		envelopeOversized = false;
		return first;
	}

	function prepareBatch(batch, options, traceContext = null) {
		const plain = encodeBatch(batchEnvelope(batch, options));
		const msg = traceContext === null ? plain : appendRelayTrace(plain, traceContext);
		if (msg.length <= safeEnvelopeChars || validator.acceptRaw(msg)) return msg;
		return oversizedBatch(traceContext === null ? null : plain);
	}

	function wireEnvelope(topic, event, data, wire, opts) {
		const env = { instanceId, wire: true, capability: wire.capability, topic, event, data };
		if (opts && opts.compress === true) /** @type {any} */ (env).compress = true;
		const s = opts ? carriedSeq(opts.seq) : undefined;
		if (s !== undefined) /** @type {any} */ (env).s = s;
		if (s !== false && opts?.epoch != null) /** @type {any} */ (env).epoch = opts.epoch;
		return signals.stamps ? signals.stamp(env, processId) : env;
	}

	/** @returns {Map<string, Array<{topic: string, event: string, data: unknown}>>} */
	function batchesByChannel(messages) {
		const byChannel = new Map();
		for (let i = 0; i < messages.length; i++) {
			const mes = messages[i];
			if (mes.options && mes.options.relay === false) continue;
			const ch = channelFor(mes.topic);
			let arr = byChannel.get(ch);
			if (!arr) {
				arr = [];
				byChannel.set(ch, arr);
			}
			arr.push(relayedEntry(mes));
		}
		return byChannel;
	}

	function batchTopics(batch) {
		const topics = new Array(batch.length);
		for (let i = 0; i < batch.length; i++) topics[i] = batch[i].topic;
		return topics;
	}

	function drainShardedChunk(batch, deadline, lostTopics) {
		return flushRelay(batch, { deadline }, lostTopics);
	}

	// Written at once, past any calls waiting for the client's execution slots:
	// after the deadline nothing is left to send these.
	async function flushLostOnDeactivate(topics, data, jitterMs, deadlineMs) {
		const commands = [];
		for (let i = 0; i < topics.length; i++) {
			const topic = topics[i];
			const msg = JSON.stringify({ instanceId, topic, event: GAP_EVENT, data, s: false, j: jitterMs });
			if (!validator.acceptRaw(msg)) continue;
			try { commands.push(['spublish', channelFor(topic), msg]); } catch { /* invalid or unroutable topic */ }
		}
		if (commands.length === 0) return;
		let release;
		try { release = guardBreaker(b); } catch { return; }
		const onSuccess = () => { try { b?.success(); } catch { /* best-effort on deactivation */ } };
		const onFailure = (err) => { try { b?.failure(err); } catch { /* best-effort on deactivation */ } };
		let sending;
		try { sending = execMultiSlotNow(client.redis, commands); }
		catch (err) { onFailure(err); return; }
		try {
			const results = await raceDeadline(sending, deadlineMs);
			if (results === DEADLINE_EXCEEDED) { release(); return; }
			const err = firstCommandError(results);
			if (err) onFailure(err);
			else onSuccess();
		} catch (err) {
			onFailure(err);
		}
	}

	// Both a live submission and a shutdown chunk can wait behind unrelated
	// work on the same client. Check each command again when it is sent then,
	// and on redirects. Those sent in this turn share one clock read.
	async function flushRelay(batch, flight, lostTopics = null) {
		const submitted = gapNotices.generation;
		const failedTopics = lostTopics ?? new Set();
		const lost = entry => {
			collectApplicationTopics(entry.topics, failedTopics);
			if (!lostTopics) gapNotices.lostOutbound(entry.topics, submitted);
		};
		const notifyLoss = () => {
			if (!lostTopics && submitted === gapNotices.generation) hints?.lostOutbound();
		};
		let release;
		try { release = guardBreaker(b); } catch {
			notifyLoss();
			if (relayMetrics) relayMetrics.dropped('breaker_open', batch.length, batch.reduce((sum, entry) => sum + entry.count, 0));
			for (const entry of batch) lost(entry);
			return lostTopics ? false : [...failedTopics];
		}
		const commands = batch.map(entry => ['spublish', entry.channel, entry.msg]);
		const started = relayMetrics?.start();
		let turn = monotonicNow();
		const current = (_command, index) => {
			const entry = batch[index];
			const now = turn ?? monotonicNow();
			if (now >= flight.deadline) entry.skipped = 'deactivated';
			else if (now >= entry.enqueued + MAX_PENDING_RELAY_MS) entry.skipped = 'expired';
			else return true;
			return false;
		};
		let results;
		try {
			const sending = execMultiSlot(client.redis, commands, current);
			turn = null;
			results = lostTopics ? await raceDeadline(sending, flight.deadline - monotonicNow()) : await sending;
		} catch (error) {
			results = commands.map(() => [error, undefined]);
		}
		if (results === DEADLINE_EXCEEDED) {
			flight.deadline = -Infinity;
			release();
			if (relayMetrics) relayMetrics.dropped('deactivated', batch.length, batch.reduce((sum, entry) => sum + entry.count, 0));
			for (const entry of batch) lost(entry);
			return DEADLINE_EXCEEDED;
		}
		let skipped = 0, expired = 0, expiredMessages = 0, failed = 0, failedMessages = 0, err = null;
		const relayed = mRelayed ? [] : null;
		for (let i = 0; i < batch.length; i++) {
			const entry = batch[i], reply = results?.[i];
			if (entry.skipped) {
				skipped++;
				lost(entry);
				relayMetrics?.dropped(entry.skipped, 1, entry.count);
				if (entry.skipped === 'expired') { expired++; expiredMessages += entry.count; }
			} else if (!Array.isArray(reply) || reply.length !== 2 || reply[0] !== null) {
				err ??= reply?.[0] ?? operationError('REDIS_PIPELINE_INCOMPLETE', 'incomplete pipeline reply');
				failed++; failedMessages += entry.count;
				lost(entry);
			} else relayed?.push(entry);
		}
		if (expired) relayQueue.reportExpiry(monotonicNow() - MAX_PENDING_RELAY_MS, expired, expiredMessages);
		if (skipped || failed) notifyLoss();
		if (skipped === batch.length) release();
		else {
			relayMetrics?.settled(started, batch.length - skipped, failed, failedMessages);
			try {
				if (failed) b?.failure(err);
				else b?.success();
			} catch { /* a breaker observer cannot change delivery */ }
			// mapTopic belongs to the application and can throw. The breaker has
			// its verdict by now.
			if (relayed) for (const { topics } of relayed) for (const topic of topics) {
				try { mRelayed.inc({ topic: mt(topic) }); } catch { /* the relay itself succeeded */ }
			}
			if (!failed && !lostTopics) relayedOk(submitted);
		}
		if (lostTopics) return failed === 0;
		return failedTopics.size ? [...failedTopics] : null;
	}
	function handleSMessage(ch, message) {
			if (!ch.startsWith(wirePrefix) || !validator.acceptRaw(message)) {
				mParseErrors?.inc();
				return;
			}
			try {
				const parsed = JSON.parse(message);
				// An envelope without a string instanceId cannot be echo-checked or
				// delivered. It is input from a shared transport, not a broken
				// invariant of this package, so it is counted and dropped like any
				// other malformed envelope, as the pubsub bus does.
				if (!(typeof parsed === 'object' && parsed !== null && typeof parsed.instanceId === 'string')) {
					mParseErrors?.inc();
					return;
				}
				// One echo check per envelope; batched envelopes carry
				// one instanceId for the whole batch.
				if (parsed.instanceId === instanceId || (typeof parsed.processId === 'string' && parsed.processId === activePlatform?.processId)) {
					mEchoSuppressed?.inc();
					return;
				}
				if (!activePlatform) return;
				if (parsed.topic === HEALTH_TOPIC && !isHealthEvent(parsed.event, parsed.data)) {
					mParseErrors?.inc();
					return;
				}
				// A peer's refetch request: requests from several peers merge into
				// one frame, published once this instance's breaker is healthy.
				if (ch === wireHint && parsed.topic === HEALTH_TOPIC && isRefetchRequest(parsed)) {
					hints?.peerLost();
					return;
				}
				// Local delivery runs no application code, so a carried trace
				// context only matters to a tracing provider: with one, delivery is a
				// consumer operation parented on the producer's context; without one
				// the trace fields are ignored and nothing is allocated for them.
				const shard = ch.slice(wirePrefix.length);
				// The whole envelope goes to the platform active when it arrived: a
				// local publish may deactivate and reactivate the bus mid-envelope.
				// The empty batch a peer's breaker probe sends delivers nothing,
				// so it opens no consumer operation.
				if (activeTracing) {
					if (!(Array.isArray(parsed.batch) && parsed.batch.length === 0)) deliverTraced(parsed, shard, activePlatform);
				}
				else deliverEnvelope(parsed, shard, activePlatform);
			} catch {
				// Malformed envelope; counted so a stream of bad messages
				// is observable instead of silently swallowed.
				mParseErrors?.inc();
			}
	}

	function subOnError(err) {
		noteSubscriberFailure();
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.SHARDED_SUBSCRIBER, { error: err });
		// A subscriber error can signal a slot move. Refresh before
		// resolving the next owner and repair any dropped channels.
		if (isCluster(client.redis)) {
			topologyDirty = true;
			scheduleReconcile();
		}
	}

	// Build (or extend) the per-master subscriber connections and the slot ->
	// owner-node-id map. Refreshed lazily and when a channel's owner is unknown.
	// Single-flight: concurrent callers (a batch subscribe in a dirty window, many
	// unknown-owner resolutions, a retry storm) share one CLUSTER SLOTS refresh
	// instead of each issuing its own.
	function subRefreshTopology() {
		if (!topologyRefresh) {
			// Clear only this refresh: subClose drops a stale one, and a newer
			// refresh may already be in the slot when this one settles.
			const refresh = refreshTopologyNow().finally(() => {
				if (topologyRefresh === refresh) topologyRefresh = null;
			});
			topologyRefresh = refresh;
		}
		return topologyRefresh;
	}

	async function refreshTopologyNow() {
		if (!subOpen) return;
		const generation = subGeneration;
		const masters = client.redis.nodes('master');
		/** @type {unknown} why the first master that did not give its id did not */
		let unread = null;
		// A master that answered, which the slot map is read from: one sent to
		// any node could land on the one that does not.
		/** @type {any} */
		let reader = null;
		await Promise.all(masters.map(async (node) => {
			let id;
			try {
				id = await withSubTimeout(node.cluster('MYID'), 'CLUSTER MYID', 'the master did not answer');
				reader ??= node;
			} catch (err) {
				// The channels on the other masters need nothing from this one;
				// those on its slots find no connection and fail with this error
				// until it answers or the slot map moves them.
				unread ??= err;
				// Not answering, unlike refusing the command, may mean the master
				// moved or left.
				if (!isReplyError(err)) refreshSlotMap();
				return;
			}
			if (generation !== subGeneration) return;
			if (!subByNodeId.has(id)) {
				// The bus replaces a lost socket on the current slot owner.
				// The permit and command identity must be recorded in the
				// same turn. An automatic pipeline queues its commands later.
				const s = node.duplicate({ enableReadyCheck: false, retryStrategy: null, enableAutoPipelining: false, keyPrefix: driverPrefix });
				s.once?.('connect', () => watchUnsubscribes(id, s));
				keepCommandDataOutOfErrors(s);
				s.on('error', (err) => {
					if (subByNodeId.get(id) === s) subOnError(err);
				});
				s.on('smessage', (ch, message) => {
					if (subByNodeId.get(id) === s || (retired.has(s) && !channelNode.has(ch.slice(driverPrefix.length)))) handleSMessage(ch, message);
				});
				s.on('end', () => masterEnded(id, s));
				watchRedirects(id, s);
				subByNodeId.set(id, s);
				subIdOf.set(s, id);
			}
		}));
		// No master gave its id: nothing could be subscribed anywhere.
		if (reader === null && unread !== null) throw unread;
		const readSlots = (/** @type {any} */ from) => withSubTimeout(from.cluster('SLOTS'), 'CLUSTER SLOTS', 'the node did not answer');
		let slots;
		try {
			slots = await readSlots(reader ?? client.redis);
		} catch (err) {
			// That node's connection may have closed since it answered; the client
			// sends it on to another.
			if (reader === null) throw err;
			slots = await readSlots(client.redis);
		}
		for (const id of uncheckedRequests.keys()) {
			if (!subByNodeId.get(id)?.stream) continue;
			await readArrived();
			break;
		}
		if (generation !== subGeneration) return;
		// Each entry: [startSlot, endSlot, [ip, port, nodeId], ...replicas].
		const former = new Set(slotRanges?.map(range => range.nodeId));
		slotRanges = slots.map((e) => ({ start: e[0], end: e[1], nodeId: e[2][2] }));
		ownersReadAt = monotonicNow();
		for (const range of slotRanges) former.delete(range.nodeId);
		masterUnread = unread;
		topologyDirty = false;
		// A failed refresh left these sockets delivering existing channels,
		// but no new commands could be sent until ownership was known.
		for (const [id, unchecked] of uncheckedRequests) {
			for (const request of unchecked) {
				const owner = ownerIdForSlot(request.slot);
				if (owner === null) continue;
				unchecked.delete(request);
				if (owner !== id) continue;
				const conn = subByNodeId.get(id);
				if (!conn) break;
				if (request.heard()) {
					// The master answers, so only this request is dropped. It may
					// have subscribed unnoticed after its caller was refused.
					unsubscribeOnConnection(conn, request.slot, request.channels).catch(() => {});
					continue;
				}
				masterEnded(id, conn);
				closeConnection(conn);
				break;
			}
			if (!unchecked.size) uncheckedRequests.delete(id);
		}
		for (const id of former) retire(id);
	}

	// Stop using the connection to a node that lost its last slot. As a replica
	// it would keep its shard channels, also those released meanwhile.
	function retire(id) {
		const conn = subByNodeId.get(id);
		if (!conn) return;
		subByNodeId.delete(id);
		uncheckedRequests.delete(id);
		retired.add(conn);
		for (const [channel, nodeId] of channelNode) {
			if (nodeId === id) lostChannel(channel);
		}
		cancelQueuedSubscriptions(conn);
		scheduleReconcile();
	}

	function closeRetired() {
		for (const conn of retired) closeConnection(conn);
		retired.clear();
	}

	// Ask any node who owns the slots. A new owner goes to the reconciliation,
	// once ioredis lists it as a master.
	async function checkOwners() {
		const generation = subGeneration;
		ownersReadAt = monotonicNow();
		let slots;
		try {
			slots = await withSubTimeout(client.redis.cluster('SLOTS'), 'CLUSTER SLOTS', 'the node did not answer');
		} catch {
			return; // the next check asks again
		}
		if (generation !== subGeneration || slots.every((e) => ownerIdForSlot(e[0]) === e[2][2])) return;
		topologyDirty = true;
		const redis = /** @type {any} */ (client.redis);
		if (typeof redis.refreshSlotsCache !== 'function') return scheduleReconcile();
		slotMapReadAt = monotonicNow();
		redis.refreshSlotsCache(() => { if (generation === subGeneration) scheduleReconcile(); });
	}

	// A channel awaiting rollback can be taken over without subscribing only
	// while the connection still holds it. Recovery owns the wanted ones.
	function lostChannel(channel) {
		channelNode.delete(channel);
		if (!channelRefcounts.has(channel)) forgetChannel(channel);
	}

	// A master connection that ended took its shard channels with it. It is
	// dropped, so the next topology refresh opens a fresh one for the master,
	// and its channels go to the reconciliation, which subscribes each on its
	// slot's current owner with a timeout, a slot-map refresh and a retry (an
	// SSUBSCRIBE for a slot the master no longer owns is never answered, so the
	// old owner is not assumed).
	function masterEnded(id, conn) {
		if (retired.delete(conn)) return;
		if (subByNodeId.get(id) !== conn) return;
		subByNodeId.delete(id);
		cancelQueuedSubscriptions(conn);
		uncheckedRequests.delete(id);
		// The master may have restarted, moved or failed over.
		refreshSlotMap();
		let lost = false;
		for (const [channel, nodeId] of channelNode) {
			if (nodeId !== id) continue;
			lostChannel(channel);
			lost = true;
		}
		if (!lost) return;
		// Nothing peers publish on those channels arrives until they are
		// subscribed again, and no refetch is announced before.
		hints?.restoreStarted();
		reportSubscriberEnded({ master: id });
		scheduleReconcile();
	}

	// The node id owning a slot, from the cached slot map (null if unknown). The
	// slot is computed client-side (CRC16 of the channel's hash-tag) - identical
	// to CLUSTER KEYSLOT but with no per-channel round trip.
	function ownerIdForSlot(slot) {
		if (!slotRanges) return null;
		for (const r of slotRanges) {
			if (slot >= r.start && slot <= r.end) return r.nodeId;
		}
		return null;
	}

	// ioredis reads the slot map again after MOVED or a failed command, and the
	// bus sends its masters nothing else, so a master that failed over, restarted
	// or moved can stay off ioredis's node list, which the topology refresh reads.
	// Each read opens a connection, so they are at least this far apart.
	function refreshSlotMap(interval = SHARD_SUBSCRIBE_TIMEOUT_MS) {
		const now = monotonicNow();
		if (now - slotMapReadAt < interval) return;
		slotMapReadAt = now;
		const redis = /** @type {any} */ (client.redis);
		if (typeof redis.refreshSlotsCache === 'function') redis.refreshSlotsCache();
	}

	/**
	 * The error for a slot whose owner has no connection here: ioredis does not
	 * list it as a master yet, which a slot map read fixes, or it is a master
	 * that did not give its id, which the error mentions without telling which.
	 */
	function noOwner(slot) {
		refreshSlotMap();
		const unread = /** @type {any} */ (masterUnread);
		return operationError('SHARDED_OWNER_UNAVAILABLE', 'sharded bus: no owning node for slot ' + slot +
			(unread === null ? '' : ' (a master did not give its id: ' + (unread?.message ?? String(unread)) + ')'));
	}

	// Bound a shard (un)subscribe so a stale-owner hang cannot wedge the caller
	// forever (see SHARD_SUBSCRIBE_TIMEOUT_MS), and CLUSTER MYID so a master that
	// stopped answering cannot hold every topology refresh.
	function withSubTimeout(promise, label, reason = 'stale slot owner') {
		let timer;
		const timeout = new Promise((_, reject) => {
			timer = setTimer(
				() => reject(operationError('SHARDED_OPERATION_TIMEOUT', 'sharded bus: ' + label + ' timed out (' + reason + ')')),
				SHARD_SUBSCRIBE_TIMEOUT_MS
			);
			if (timer.unref) timer.unref();
		});
		return Promise.race([promise, timeout]).finally(() => clearTimer(timer));
	}

	// A timer runs before the sockets are read in the same turn, so what already
	// arrived counts only after one more turn of the event loop.
	function readArrived() {
		return new Promise(resolve => { setImmediateTimer(resolve); });
	}

	/** Group channels by CRC16 slot, splitting large same-slot groups into bounded chunks. */
	function groupChannelsBySlot(channels) {
		/** @type {Map<number, string[]>} */
		const bySlot = new Map();
		for (const channel of channels) {
			const slot = channelSlot(channel);
			let list = bySlot.get(slot);
			if (!list) {
				list = [];
				bySlot.set(slot, list);
			}
			list.push(channel);
		}
		/** @type {Array<{ slot: number, channels: string[] }>} */
		const groups = [];
		for (const [slot, list] of bySlot) {
			for (let i = 0; i < list.length; i += MAX_SHARD_SUB_CHUNK) {
				groups.push({ slot, channels: list.slice(i, i + MAX_SHARD_SUB_CHUNK) });
			}
		}
		return groups;
	}

	/** Run async work over `items` with at most `concurrency` in flight. */
	async function runBounded(items, concurrency, fn) {
		let next = 0;
		const workers = Math.min(concurrency, items.length);
		await Promise.all(Array.from({ length: workers }, async () => {
			while (next < items.length) {
				const idx = next++;
				await fn(items[idx]);
			}
		}));
	}

	// Each batch has its own workers. Share a physical command limit across
	// all batches, retries and recovery on the same Cluster master. Standalone
	// Redis needs none: its subscriber never waits on a slot owner.
	async function sendSubscription(conn, slot, send) {
		let limit = subscribeLimits.get(conn);
		if (!limit) {
			limit = { active: 0, head: 0, waiting: new Map() };
			subscribeLimits.set(conn, limit);
		}
		const { waiting } = limit;
		const generation = subGeneration;
		if (limit.active === MAX_SHARD_SUB_CONCURRENCY) {
			await new Promise(resolve => waiting.set(limit.head + waiting.size, resolve));
			if (generation !== subGeneration || subscribeLimits.get(conn) !== limit) {
				throw operationError('SHARDED_OWNER_CLOSED', 'sharded bus: subscriber closed before sending command');
			}
		} else limit.active++;
		try {
			// A failed ownership lookup can leave SSUBSCRIBE queued after
			// its caller settled. Check again on each wake, since several
			// workers may be waiting for the same reply.
			while (conn.commandQueue?.length >= MAX_SHARD_SUB_CONCURRENCY) {
				await waitForQueueSpace(conn, slot);
				if (generation !== subGeneration || subscribeLimits.get(conn) !== limit) {
					throw operationError('SHARDED_OWNER_CLOSED', 'sharded bus: subscriber closed before sending command');
				}
			}
			return await send();
		} finally {
			// Hand the permit directly to the oldest waiter. A new caller
			// cannot take it while the waiter is resuming.
			const next = waiting.get(limit.head);
			if (next) {
				waiting.delete(limit.head++);
				next();
			} else limit.active--;
		}
	}

	function cancelQueuedSubscriptions(conn) {
		const limit = subscribeLimits.get(conn);
		if (limit) {
			subscribeLimits.delete(conn);
			for (const wake of limit.waiting.values()) wake();
			limit.waiting.clear();
		}
		const active = shardRequests.get(conn);
		if (active) {
			for (const request of active) request.ended();
		}
	}

	// In ioredis 5 the RESP2 handler removes a channel from the subscription
	// set just before shifting the command queue, even for an unsolicited
	// SUNSUBSCRIBE. Give that frame its own queue entry so it cannot settle
	// the next command (which may still receive an error). Hook only this
	// dedicated duplicate. Each transition into subscriber mode creates a
	// new set, including when both transitions arrive in a single read.
	function watchUnsubscribes(id, conn) {
		const condition = conn.condition;
		if (!condition || typeof conn.commandQueue?.peekAt !== 'function' ||
			typeof conn.commandQueue.unshift !== 'function') return;
		const notification = { command: { args: [''], resolve() {} } };
		const offsets = new WeakMap();
		let subscriber = condition.subscriber;
		Object.defineProperty(condition, 'subscriber', {
			configurable: true,
			enumerable: true,
			get() { return subscriber; },
			set(value) {
				// The last channel is gone. Stay in subscriber mode with an empty
				// set, or ioredis takes a later unsubscribe frame as the reply to
				// the next command. Redis 8.12 also acknowledges each channel of
				// a slot that moved away, which older versions answer with MOVED.
				if (value === false && typeof subscriber?.del === 'function') return;
				subscriber = value;
				if (typeof value?.del !== 'function') return;
				const remove = value.del;
				value.del = function (kind, name) {
					remove.call(this, kind, name);
					if (kind !== 'sunsubscribe') return;
					const queue = conn.commandQueue;
					const head = queue.peekAt(0)?.command;
					if (head?.name === 'sunsubscribe') {
						const index = offsets.get(head) ?? 0;
						if (head.args[index] === name) {
							offsets.set(head, index + 1);
							return;
						}
					}
					queue.unshift(notification);
					if (subByNodeId.get(id) !== conn) return;
					const channel = name.slice(driverPrefix.length);
					if (channelNode.get(channel) === id) lostChannel(channel);
					topologyDirty = true;
					scheduleReconcile();
				};
			}
		});
	}

	// ioredis dequeues a redirected SSUBSCRIBE and emits 'moved' without
	// settling its promise or identifying the command. A single listener
	// per master checks only that socket's outstanding slots. Other slots
	// keep receiving messages throughout the topology refresh.
	function watchRedirects(ownerId, conn) {
		const requests = new Set();
		shardRequests.set(conn, requests);
		let checking = false;
		conn.on('moved', async () => {
			if (checking || !requests.size || subByNodeId.get(ownerId) !== conn) return;
			checking = true;
			topologyDirty = true;
			try {
				await subRefreshTopology();
			} catch {
				// The command deadline still bounds every pending subscription.
				return;
			} finally {
				checking = false;
			}
			if (subByNodeId.get(ownerId) !== conn) return;
			for (const request of requests) {
				const owner = ownerIdForSlot(request.slot);
				if (owner !== null && owner !== ownerId) request.redirect();
			}
		});
	}

	// After a client timeout the reply can no longer settle the command.
	// Recheck the queue as bytes arrive with one listener per socket.
	// The bus deadline covers a silent connection.
	function wakeOnAnswer(conn, requests) {
		const stream = conn.stream;
		if (typeof stream?.once !== 'function') {
			if (typeof conn.once === 'function' && !answerWaits.has(conn)) {
				answerWaits.add(conn);
				conn.once('connect', () => {
					answerWaits.delete(conn);
					if (requests.size > 0) wakeOnAnswer(conn, requests);
				});
			}
			return;
		}
		if (answerWaits.has(stream)) return;
		answerWaits.add(stream);
		stream.once('data', () => {
			answerWaits.delete(stream);
			for (const request of requests) request.answered?.();
		});
	}

	async function waitForQueueSpace(conn, slot) {
		const requests = shardRequests.get(conn);
		const { promise, resolve } = Promise.withResolvers();
		const answered = () => {
			if (conn.commandQueue.length < MAX_SHARD_SUB_CONCURRENCY) resolve();
			else wakeOnAnswer(conn, requests);
		};
		const request = { slot, answered, ended: resolve, redirect: answered };
		requests.add(request);
		wakeOnAnswer(conn, requests);
		try {
			await withSubTimeout(promise, 'subscriber queue', 'no replies');
		} catch (error) {
			if (conn.stream) await readArrived();
			const ownerId = subIdOf.get(conn);
			if (subByNodeId.get(ownerId) !== conn || conn.commandQueue.length < MAX_SHARD_SUB_CONCURRENCY) return;
			masterEnded(ownerId, conn);
			closeConnection(conn);
			throw error;
		} finally {
			requests.delete(request);
		}
	}

	function clientTimedOut(error) {
		return error?.message === 'Command timed out' || error?.code === 'OPERATION_TIMEOUT';
	}

	// On a dedicated master subscriber the tail after sending is our command.
	// Without a readable queue, only a reply or closing the socket proves it
	// is gone. Checking identity also handles a redirect ioredis dequeued
	// without settling the promise.
	function stillQueued(queue, command) {
		if (!command) return true;
		for (let i = 0; i < queue.length; i++) {
			if (queue.peekAt(i).command === command) return true;
		}
		return false;
	}

	// Combine writes in a burst without deferring command queue insertion.
	function corkSubscriptions(stream) {
		if (stream?.writableCorked === 0 && typeof stream.cork === 'function' && typeof stream.uncork === 'function') {
			stream.cork();
			microtask(() => stream.uncork());
		}
	}

	// ioredis can reject at commandTimeout without removing the command.
	// Keep its permit until the reply leaves the queue. If the bus deadline
	// expires first, retire the socket before waking any queued work.
	function unsubscribeOnConnection(conn, slot, channels, take = null) {
		return sendSubscription(conn, slot, async () => {
			const ownerId = subIdOf.get(conn);
			if (subByNodeId.get(ownerId) !== conn) return 0;
			if (take) {
				channels = take(channels.filter(channel => channelNode.get(channel) === ownerId));
				if (!channels.length) return 0;
				for (const channel of channels) channelNode.delete(channel);
			}
			const requests = shardRequests.get(conn);
			corkSubscriptions(conn.stream);
			const queue = conn.commandQueue;
			// A slot move can drop the exact channel at the queue head.
			// Redis acknowledges every argument, including a repeated one,
			// but sends only one notification per dropped channel. Keep the
			// command queued for the last acknowledgement or MOVED.
			const reply = queue?.unshift
				? conn.sunsubscribe(...channels, channels.at(-1))
				: conn.sunsubscribe(...channels);
			const command = queue?.peekAt?.(queue.length - 1)?.command;
			let request;
			try {
				const done = reply.catch(error => {
					if (!clientTimedOut(error)) throw error;
					if (subByNodeId.get(ownerId) !== conn || !stillQueued(queue, command)) return;
					const { promise, resolve } = Promise.withResolvers();
					const answered = () => stillQueued(queue, command) ? wakeOnAnswer(conn, requests) : resolve();
					request = { slot, answered, ended: resolve, redirect: answered };
					requests.add(request);
					wakeOnAnswer(conn, requests);
					return promise;
				});
				await withSubTimeout(done, 'sunsubscribe on slot ' + slot);
				return channels.length;
			} catch (error) {
				if (error?.code !== 'SHARDED_OPERATION_TIMEOUT') throw error;
				if (conn.stream) await readArrived();
				if (subByNodeId.get(ownerId) === conn && stillQueued(queue, command)) {
					masterEnded(ownerId, conn);
					closeConnection(conn);
				}
				throw error;
			} finally {
				if (request) requests.delete(request);
			}
		});
	}

	function deleteUncheckedRequest(ownerId, request) {
		const set = uncheckedRequests.get(ownerId);
		if (!set?.delete(request)) return false;
		if (set.size === 0) uncheckedRequests.delete(ownerId);
		return true;
	}

	async function subscribeOnConnection(ownerId, conn, slot, channels, label, attempt) {
		// The map can include this slot while still missing another one
		// with a parked command on this same subscriber.
		if (topologyDirty || ownerIdForSlot(slot) !== ownerId || uncheckedRequests.get(ownerId)?.size) {
			throw operationError('SHARDED_OWNER_UNAVAILABLE', 'sharded bus: awaiting slot ownership check before ' + label);
		}
		const requests = shardRequests.get(conn);
		const { promise, resolve, reject } = Promise.withResolvers();
		const request = {
			slot,
			channels,
			heard: heardSince(conn),
			/** @type {(() => void) | null} set once only an answering socket can end the wait */
			answered: null,
			ended: () => reject(operationError('SHARDED_OWNER_CLOSED', 'sharded bus: the connection to the owner of slot ' + slot + ' ended during ssubscribe')),
			redirect: () => reject(operationError('SHARDED_OWNER_UNAVAILABLE', 'sharded bus: slot ' + slot + ' moved during ssubscribe'))
		};
		requests.add(request);
		let pending = true;
		try {
			corkSubscriptions(conn.stream);
			if (attempt) attempt.sent = true;
			const reply = conn.ssubscribe(...channels);
			const queue = conn.commandQueue;
			const command = queue?.peekAt?.(queue.length - 1)?.command;
			if (command) {
				// A paused stream can count bytes before the parser sees them.
				// A dequeued command proves the owner replied, even if the
				// promise already timed out. Unrelated traffic proves neither
				// that this command finished nor that its permit is free.
				const heard = () => !stillQueued(queue, command);
				request.heard = heard;
			}
			reply.then(
				result => {
					pending = false;
					// Admission has already failed if the ownership check
					// failed. Undo a late success before another follow.
					if (deleteUncheckedRequest(ownerId, request)) {
						unsubscribeOnConnection(conn, slot, channels).catch(() => {});
					}
					resolve(result);
				},
				error => {
					// Wait through a client timeout until the reply leaves the
					// queue or our own deadline expires. Without a readable
					// queue, count only traffic after the client timeout.
					if (clientTimedOut(error)) {
						if (!command) request.heard = heardSince(conn);
						request.answered = () => {
							if (command && stillQueued(queue, command)) return wakeOnAnswer(conn, requests);
							reject(operationError('SHARDED_OPERATION_TIMEOUT', 'sharded bus: ' + label + ' timed out (client deadline)'));
						};
						if (command && request.heard()) request.answered();
						else wakeOnAnswer(conn, requests);
						return;
					}
					pending = false;
					deleteUncheckedRequest(ownerId, request);
					reject(error);
				}
			);
			await withSubTimeout(promise, label);
		} catch (error) {
			if (error?.code === 'SHARDED_OPERATION_TIMEOUT' && subByNodeId.get(ownerId) === conn) {
				// A redirect can race a stale topology read. Retire a socket
				// only if the command still hangs on the confirmed owner.
				// A redirect or late reply proves that the master answers.
				topologyDirty = true;
				try {
					await subRefreshTopology();
					if (subByNodeId.get(ownerId) === conn && ownerIdForSlot(slot) === null) throw noOwner(slot);
				} catch (refreshError) {
					if (subByNodeId.get(ownerId) !== conn) throw refreshError;
					if (!pending) return promise;
					// This could still be a redirect. Keep delivering the other
					// channels but require a successful check before another
					// batch or retry can queue work on this connection.
					let unchecked = uncheckedRequests.get(ownerId);
					if (!unchecked) {
						uncheckedRequests.set(ownerId, unchecked = new Set());
						if (!reconciling) scheduleReconcile();
					}
					unchecked.add(request);
					throw refreshError;
				}
				if (pending && conn.stream && !request.heard()) await readArrived();
				if (ownerIdForSlot(slot) === ownerId && subByNodeId.get(ownerId) === conn) {
					if (!pending) return promise;
					if (!request.heard()) {
						masterEnded(ownerId, conn);
						closeConnection(conn);
					} else {
						// The queued SSUBSCRIBE may still execute on this kept
						// connection. Undo it in FIFO order so a failed follow
						// never leaves an orphaned server-side subscription; a
						// subsequent retry on this connection runs after it.
						const orphan = channels.filter(ch => channelNode.get(ch) !== ownerId);
						if (orphan.length) unsubscribeOnConnection(conn, slot, orphan).catch(() => {});
					}
				}
			}
			throw error;
		} finally {
			requests.delete(request);
		}
	}

	// Subscribe one or more same-slot channels on the master that currently owns
	// their slot, recording the owner so a later reshard can be detected and
	// reconciled. A redirect or timeout triggers a retry on the current owner.
	// `attempt.sent` tells the caller whether any SSUBSCRIBE went out.
	async function subscribeSlotBatchOnOwner(slot, channels, admission = null, attempt = null) {
		const generation = subGeneration;
		let ownerId = ownerIdForSlot(slot);
		// Once the owner's subscriber has ended, new followers need not
		// wait for CLUSTER MYID or CLUSTER SLOTS on a failing master.
		// Reconciliation does discovery for all of them together.
		if (admission === 'follow' && ownerId !== null && !subByNodeId.has(ownerId)) throw noOwner(slot);
		if (topologyDirty) {
			await subRefreshTopology();
			if (generation !== subGeneration) return;
			ownerId = ownerIdForSlot(slot);
		}
		for (let attempt = 0; attempt < 2 && (ownerId === null || !subByNodeId.has(ownerId)); attempt++) {
			await subRefreshTopology();
			if (generation !== subGeneration) return;
			ownerId = ownerIdForSlot(slot);
		}
		let conn = ownerId !== null ? subByNodeId.get(ownerId) : null;
		if (!conn) throw noOwner(slot);
		// Recheck on each dispatch, including retries. A repair can
		// wait behind a full master after its last follower leaves.
		const send = label => sendSubscription(conn, slot, () => {
			if (!admission) {
				channels = channels.filter(channel => subscribedChannels.has(channel) &&
					channelRefcounts.has(channel) && channelNode.get(channel) !== ownerId);
				if (!channels.length) return;
			}
			return subscribeOnConnection(ownerId, conn, slot, channels, label, attempt);
		});
		try {
			await send('ssubscribe on slot ' + slot);
		} catch (error) {
			if (refusedShardSubscription(error)) throw error;
			if (generation !== subGeneration) return;
			if (topologyDirty || ownerIdForSlot(slot) === ownerId) await subRefreshTopology();
			if (generation !== subGeneration) return;
			ownerId = ownerIdForSlot(slot);
			conn = ownerId !== null ? subByNodeId.get(ownerId) : null;
			if (!conn) throw noOwner(slot);
			await send('ssubscribe on slot ' + slot + ' (retry)');
		}
		if (generation !== subGeneration) return;
		if (subByNodeId.get(ownerId) !== conn) {
			if (admission) return;
			throw operationError('SHARDED_OWNER_CLOSED', 'sharded bus: the connection to the owner of slot ' + slot + ' ended during ssubscribe');
		}
		let released;
		for (const channel of channels) {
			if (!admission && !channelRefcounts.has(channel)) {
				lostChannel(channel);
				(released ??= []).push(channel);
				continue;
			}
			channelNode.set(channel, ownerId);
		}
		if (released) unsubscribeOnConnection(conn, slot, released).catch(() => {});
	}

	// Re-establish every wanted channel on its current owner. A slot migration
	// makes the source master drop that slot's shard subscriptions, so on a
	// subscriber error this refreshes the topology and re-subscribes the channels
	// whose owner moved. Debounced (a reshard fans out errors across connections)
	// and refreshes first, so resolution is never stale. Resolves false when a
	// wanted channel is left unsubscribed, which schedules a retry. The breaker
	// neither delays this nor hears of it: its probe is a publish on one shard,
	// and the other shards can deliver while Redis fails or refuses that one.
	async function subReconcile() {
		if (!isCluster(client.redis) || !subReady) return true;
		const generation = subGeneration;
		try {
			await subRefreshTopology();
		} catch (err) {
			if (generation !== subGeneration) return true;
			if (!refreshFailing) {
				refreshFailing = true;
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.SHARDED_RECONCILE, { error: err });
			}
			return false;
		}
		if (generation !== subGeneration) return true;
		awaitingMaster = false;
		const moved = [];
		for (const channel of subscribedChannels) {
			const ownerId = ownerIdForSlot(channelSlot(channel));
			// A slot with no owner in the map is retried like a refused one.
			if (ownerId !== null && channelNode.get(channel) === ownerId) continue;
			// The old master cannot serve a returning follower, even
			// while a previous close is still draining its other slots.
			if (ownerId !== null) lostChannel(channel);
			if (channelRefcounts.has(channel)) moved.push(channel);
		}
		// What peers published on a moved channel until it is subscribed again
		// never arrives.
		if (moved.length > 0) hints?.restoreStarted();
		// Re-subscribe moved channels grouped by slot with bounded concurrency
		// so large reshard events cannot flood client or server command queues.
		let restored = 0;
		let failed = 0;
		let first = null;
		async function reconcileSlice(slot, slice) {
			if (generation !== subGeneration) return;
			const wanted = slice.filter(channel => subscribedChannels.has(channel) && channelRefcounts.has(channel));
			if (wanted.length === 0) return;
			try {
				// This pass just read the map. A master missing from ioredis's
				// pool cannot come back until the pool itself refreshes. Ask
				// once per second across all slots, instead of reading MYID
				// twice more for each channel on the absent master.
				const owner = ownerIdForSlot(slot);
				if (owner === null || !subByNodeId.has(owner)) {
					if (!isReplyError(masterUnread)) awaitingMaster = true;
					throw noOwner(slot);
				}
				await subscribeSlotBatchOnOwner(slot, wanted);
				if (generation !== subGeneration) return;
				for (const channel of wanted) {
					if (!subscribedChannels.has(channel) || !channelNode.has(channel)) continue;
					mResubscribes?.inc();
					gapChannels.add(channel);
					restored++;
				}
			} catch (err) {
				if (generation !== subGeneration) return;
				if (wanted.length === 1 || !refusedShardSubscription(err)) {
					failed += wanted.length;
					first ??= { err, channel: wanted[0] };
					return;
				}
				const mid = wanted.length >> 1;
				await reconcileSlice(slot, wanted.slice(0, mid));
				await reconcileSlice(slot, wanted.slice(mid));
			}
		}
		await runBounded(groupChannelsBySlot(moved), MAX_SHARD_SUB_CONCURRENCY, ({ slot, channels }) => reconcileSlice(slot, channels));
		// A close during the reconciliation ends it; nothing is left to report,
		// and the report latches belong to whatever bus is active now.
		if (generation !== subGeneration) return true;
		// Only trigger a gap-notice sweep when at least one channel actually
		// resubscribed, so a permanently refused channel cannot drive empty
		// sweeps on every retry pass or block notices for restored channels.
		if (restored > 0) {
			reconcileRestored = true;
			gapNotices.lostInbound();
		}
		if (first === null) {
			refreshFailing = false;
			channelsFailing = false;
			return uncheckedRequests.size === 0;
		}
		noteSubscriberFailure();
		if (channelsFailing) return false;
		channelsFailing = true;
		// The channel is built from a topic; cut it should the error repeat it.
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.SHARDED_CHANNEL_RECONCILE, {
			error: first.err,
			redact: [first.channel],
			attributes: { slot: channelSlot(first.channel), failed }
		});
		return false;
	}

	function scheduleReconcile(delayMs = 0) {
		// Slot moves during SSUBSCRIBE invalidate the current snapshot.
		// Share one concurrency budget and refresh once after it drains.
		if (reconciling) {
			reconcileAgain = true;
			return;
		}
		const dueAt = monotonicNow() + delayMs;
		if (reconcileTimer !== null) {
			// A subscriber error does not wait out a pending retry's backoff.
			if (dueAt >= reconcileDueAt) return;
			clearTimer(reconcileTimer);
		}
		reconcileDueAt = dueAt;
		reconcileTimer = setTimer(async () => {
			reconcileTimer = null;
			const generation = subGeneration;
			reconciling = true;
			let complete = false;
			try {
				complete = await subReconcile();
			} catch (err) {
				if (generation === subGeneration) {
					noteSubscriberFailure();
					emitRegisteredFailure(EXTENSIONS_ERROR_IDS.SHARDED_RECONCILE, { error: err });
				}
			}
			// A pass that outlived a close must not unlock a new generation.
			if (generation !== subGeneration) return;
			reconciling = false;
			if (reconcileAgain) {
				reconcileAgain = false;
				scheduleReconcile();
				return;
			}
			if (complete) {
				closeRetired();
				reconcileRetryMs = 0;
				subscriberEndReported = false;
				hints?.restoreEnded();
				const reloaded = reconcileRestored;
				reconcileRestored = false;
				reportSubscriberRecovered(reloaded);
				return;
			}
			if (!subReady) return;
			reconcileRetryMs = reconcileRetryMs === 0
				? RECONCILE_RETRY_FIRST_MS
				: Math.min(reconcileRetryMs * 2, RECONCILE_RETRY_MAX_MS);
			scheduleReconcile(reconcileRetryMs);
		}, delayMs);
		if (reconcileTimer.unref) reconcileTimer.unref();
	}

	/** @type {IterableIterator<[string, string]> | null} */
	let shardStateCursor = null;
	/** @type {(() => void) | null} */
	let detachClusterEvents = null;

	function watchShardState(generation) {
		if (!subOpen || generation !== subGeneration || shardStateTimer !== null) return;
		function tick() {
			if (!subOpen || generation !== subGeneration) return;
			shardStateTimer = null;
			if (awaitingMaster && !reconciling) {
				// A replica can be promoted in place without a +node event.
				// Check the new role even when the pool kept the same nodes.
				refreshSlotMap(RECONCILE_RETRY_FIRST_MS);
				scheduleReconcile();
			} else if (channelNode.size > 0 && !reconciling && reconcileTimer === null && monotonicNow() - ownersReadAt >= OWNER_CHECK_MS) {
				void checkOwners();
			}
			// A sweep that outlasted the last second goes on rather than starting over.
			if (shardStateCursor === null && channelNode.size > 0) {
				shardStateCursor = channelNode.entries();
				sweep();
			}
			shardStateTimer = setTimer(tick, SHARD_STATE_CHECK_MS);
			shardStateTimer.unref?.();
		}
		// Every channel is checked on each sweep, a slice per event-loop turn.
		// Membership is read again on every slice, because a connection can end
		// or its subscription set be replaced between turns. What a sweep finds
		// goes to one reconciliation when it ends.
		let sweepLost = false;
		function sweep() {
			if (!subOpen || generation !== subGeneration || shardStateCursor === null) return;
			/** @type {Map<string, (channel: string) => boolean>} */
			const reported = new Map();
			let limit = SHARD_STATE_SLICE;
			for (const [id, conn] of subByNodeId) {
				if (conn.status !== 'ready' || !conn.condition) continue;
				const state = conn.condition.subscriber;
				const channels = state?.set?.ssubscribe;
				if (state === false) {
					reported.set(id, () => false);
				} else if (channels instanceof Map) {
					// ioredis 6 stores the display name under the channel's bytes
					// interpreted as Latin-1. ASCII names usually need no conversion.
					reported.set(id, channel => channels.get(channel) === channel ||
						channels.has(Buffer.from(channel).toString('latin1')));
				} else if (channels && typeof channels === 'object') {
					reported.set(id, channel => Object.hasOwn(channels, channel));
				} else if (typeof state?.channels === 'function') {
					// A driver that only lists its channels is read from a copy. The
					// copy already costs a pass over all of them, so this sweep ends
					// in this turn instead of copying again on every slice.
					const snapshot = new Set(state.channels('ssubscribe'));
					reported.set(id, channel => snapshot.has(channel));
					limit = Infinity;
				}
			}
			if (reported.size === 0) {
				shardStateCursor = null;
			} else {
				for (let checked = 0; checked < limit; checked++) {
					const step = shardStateCursor.next();
					if (step.done) {
						shardStateCursor = null;
						break;
					}
					const [channel, id] = step.value;
					if (!subscribedChannels.has(channel)) continue;
					const hasChannel = reported.get(id);
					if (hasChannel && !hasChannel(driverPrefix + channel)) {
						lostChannel(channel);
						sweepLost = true;
					}
				}
			}
			if (shardStateCursor !== null) {
				setImmediateTimer(sweep);
				return;
			}
			if (!sweepLost) return;
			sweepLost = false;
			refreshSlotMap();
			scheduleReconcile();
		}
		shardStateTimer = setTimer(tick, SHARD_STATE_CHECK_MS);
		shardStateTimer.unref?.();
	}

	async function subEnsure() {
		if (subReady) return;
		subOpen = true;
		const generation = subGeneration;
		if (isCluster(client.redis)) {
			if (subLiveness === null) subLiveness = watchLiveness('sharded-pubsub', () => subByNodeId.values(), closeConnection, { identify: (s) => subIdOf.get(s) });
			if (detachClusterEvents === null && typeof client.redis.on === 'function') {
				const onTopologyChange = () => {
					if (!subOpen || generation !== subGeneration) return;
					topologyDirty = true;
					scheduleReconcile();
				};
				client.redis.on('-node', onTopologyChange);
				client.redis.on('+node', onTopologyChange);
				client.redis.on('node error', onTopologyChange);
				detachClusterEvents = () => {
					const remove = typeof client.redis.off === 'function'
						? client.redis.off.bind(client.redis)
						: (typeof client.redis.removeListener === 'function' ? client.redis.removeListener.bind(client.redis) : null);
					if (remove) {
						remove('-node', onTopologyChange);
						remove('+node', onTopologyChange);
						remove('node error', onTopologyChange);
					}
				};
			}
			await subRefreshTopology();
			// A deactivate() during the refresh closed what this opened.
			if (generation !== subGeneration) return;
			watchShardState(generation);
		} else {
			openStandalone();
		}
		subReady = true;
	}

	function openStandalone() {
		const sub = openSubscriber(client, 'sharded-pubsub', undefined, channel => {
			if (channelRefcounts.has(channel) || pendingChannels.has(channel)) return true;
			// The old socket lost the subscription. A returning follower
			// must subscribe again even before cleanup reaches this chunk.
			forgetChannel(channel);
			return false;
		});
		subStandalone = sub;
		standaloneReady ||= sub.status === 'ready';
		sub.on('error', (err) => {
			if (subStandalone === sub) subOnError(err);
		});
		sub.on('smessage', (ch, message) => {
			if (subStandalone === sub) handleSMessage(ch, message);
		});
		sub.on('end', () => standaloneEnded(sub));
		sub.on(SUBSCRIBER_FAILED, () => {
			if (subStandalone !== sub) return;
			noteSubscriberFailure();
		});
		// The guarded subscriber restores only previously acknowledged
		// channels. Track that work separately so a refusal or another
		// disconnect cannot block gaps for newly admitted channels.
		sub.on(SUBSCRIBER_RESTORING, () => {
			if (subStandalone !== sub) return;
			hints?.restoreStarted();
			restoringStandalone = new Set(subscribedChannels);
			for (const channel of missingStandalone.keys()) restoringStandalone.delete(channel);
		});
		const restored = (refused = []) => {
			if (subStandalone !== sub || !restoringStandalone) return;
			const remaining = new Set(refused.map(entry => entry.channel));
			let recovered = false;
			for (const channel of restoringStandalone) {
				if (remaining.has(channel)) continue;
				restoringStandalone.delete(channel);
				gapChannels.add(channel);
				recovered = true;
			}
			if (recovered) gapNotices.lostInbound();
			if (restoringStandalone.size > 0) return;
			restoringStandalone = null;
			if (subscriberEndReported) return;
			hints?.restoreEnded();
			reportSubscriberRecovered(recovered);
		};
		sub.on(SUBSCRIBER_PARTIAL, restored);
		sub.on(SUBSCRIBER_RESTORED, restored);
		sub.on('ready', () => {
			if (subStandalone !== sub) return;
			standaloneReady = true;
			// A second cut can leave nothing for the guard to restore.
			if (restoringStandalone?.size === 0) restored();
			if (!repairCuts) reopenRetryMs = 0;
			if (missingStandalone.size) scheduleReopen(repairCuts < 2);
			if (subscribedChannels.size > 0 || reopenAttempt) return;
			if (subscriberEndReported) restoredStandalone(false);
			else reportSubscriberRecovered(false);
		});
		return sub;
	}

	// A subscriber connection ended with channels on it: reported once per
	// streak, which a restore that completes ends.
	function reportSubscriberEnded(attributes) {
		noteSubscriberFailure();
		if (subscriberEndReported) return;
		subscriberEndReported = true;
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.SHARDED_SUBSCRIBER_ENDED, attributes ? { attributes } : undefined);
	}

	// The standalone subscriber ended for good: its retry strategy gave up, or
	// something closed it. Keep the demand, including any new follows while
	// waiting for the replacement. Its own ready event wakes a pending retry.
	function standaloneEnded(sub) {
		if (subStandalone !== sub || !subReady) return;
		cancelReopen();
		for (const channel of subscribedChannels) missingStandalone.set(channel, { sent: false });
		hints?.restoreStarted();
		restoringStandalone = null;
		reportSubscriberEnded(null);
		scheduleReopen();
	}

	function scheduleReopen(immediate = false) {
		if (reopenAttempt !== null) return;
		if (reopenTimer !== null) {
			if (!immediate) return;
			clearTimer(reopenTimer);
		}
		if (!immediate) reopenRetryMs = reopenRetryMs === 0 ? RECONCILE_RETRY_FIRST_MS : Math.min(reopenRetryMs * 2, RECONCILE_RETRY_MAX_MS);
		const generation = subGeneration;
		reopenTimer = setTimer(() => {
			reopenTimer = null;
			if (generation === subGeneration && subReady) reopenStandalone();
		}, immediate ? 0 : reopenRetryMs);
		reopenTimer.unref?.();
	}

	function cancelReopen() {
		const pending = reopenAttempt;
		reopenAttempt = null;
		pending?.release();
	}

	function reopenStandalone() {
		if (!subscriberEndReported && !missingStandalone.size) {
			reopenRetryMs = 0;
			channelsFailing = false;
			return;
		}
		// An open breaker does not delay the repair, which then has no verdict
		// for it: its probe can fail on a refused publish while this works.
		let release = noCancellation, admitted = false;
		try {
			release = guardBreaker(b);
			admitted = true;
		} catch { /* open, or another caller holds the probe */ }
		const verdict = () => admitted ? admittedBreaker(b, release) : undefined;
		const generation = subGeneration;
		const self = { release };
		reopenAttempt = self;
		let sub;
		try {
			sub = subStandalone?.status === 'end' || !subStandalone ? openStandalone() : subStandalone;
		} catch {
			// No command reached Redis, so return the admission without a verdict.
			cancelReopen();
			scheduleReopen();
			return;
		}
		if (sub.status !== 'end' && typeof sub.status === 'string' && sub.status !== 'ready' && !subscriberEndReported) {
			cancelReopen();
			scheduleReopen();
			return;
		}
		const channels = new Map(missingStandalone);
		if (channels.size === 0) {
			cancelReopen();
			if (typeof sub.status !== 'string' || sub.status === 'ready') {
				restoredStandalone(false);
			}
			return;
		}
		// A refused channel must not keep the others silent. Keep this connection
		// and retry the current desired channels, so an unfollow is never undone.
		resubscribeStandalone(sub, channels, generation).then(({ sent, accepted, refused }) => {
			if (reopenAttempt !== self) return;
			reopenAttempt = null;
			if (generation !== subGeneration || subStandalone !== sub || sub.status === 'end') {
				release();
				return;
			}
			if (typeof sub.status === 'string' && sub.status !== 'ready') {
				repairCuts++;
				release();
				scheduleReopen();
				return;
			}
			repairCuts = 0;
			const failed = refused.find(entry => missingStandalone.get(entry.channel) === channels.get(entry.channel));
			if (accepted) {
				mResubscribes?.inc(accepted);
				gapNotices.lostInbound();
			}
			if (failed) {
				if (!channelsFailing) {
					channelsFailing = true;
					emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REDIS_RESUBSCRIBE, {
						error: failed.reason,
						redact: [failed.channel],
						attributes: { owner: 'sharded-pubsub', kind: 'ssubscribe', refused: refused.length }
					});
				}
				if (sent) verdict()?.failure(failed.reason);
				else release();
			} else if (accepted) verdict()?.success();
			else release();
			if (generation !== subGeneration || subStandalone !== sub || sub.status === 'end') return;
			if (missingStandalone.size || (typeof sub.status === 'string' && sub.status !== 'ready')) {
				scheduleReopen();
				return;
			}
			restoredStandalone(accepted > 0);
		});
	}

	// Subscribe missing channels on the current subscriber in batches of at most
	// MAX_SHARD_SUB_CHUNK, one after another. Redis refuses a whole SSUBSCRIBE
	// for one channel it refuses, so a refused batch is split until the
	// channels it accepts are held and each refused one is named. A channel
	// released meanwhile is skipped. `sent` says whether any command reached
	// the connection; a connection that closed or went down stops the rest.
	async function resubscribeStandalone(sub, snapshot, generation) {
		const channels = [...snapshot.keys()];
		const outcome = { sent: false, accepted: 0, refused: /** @type {Array<{ channel: string, reason: unknown }>} */ ([]) };
		const current = () => generation === subGeneration && subStandalone === sub;
		const up = () => typeof sub.status !== 'string' || sub.status === 'ready';
		async function restoreSlice(slice) {
			// A release and a new follow can reuse the same channel name
			// while a previous command is still awaiting its answer.
			const wanted = slice.filter(channel => channelRefcounts.has(channel) && missingStandalone.get(channel) === snapshot.get(channel));
			if (wanted.length === 0) return;
			const unsent = wanted.filter(channel => !snapshot.get(channel).sent);
			try {
				for (const channel of unsent) snapshot.get(channel).sent = true;
				const reply = sub.ssubscribe(...wanted);
				outcome.sent = true;
				await reply;
				if (!current() || !up()) return;
				for (const channel of wanted) {
					if (missingStandalone.get(channel) !== snapshot.get(channel)) continue;
					missingStandalone.delete(channel);
					gapChannels.add(channel);
					outcome.accepted++;
				}
				return;
			} catch (reason) {
				// A refused command established nothing. Preserve uncertainty
				// only for an earlier command whose reply never arrived.
				if (isReplyError(reason)) for (const channel of unsent) {
					const state = snapshot.get(channel);
					state.sent = false;
					if (missingStandalone.get(channel) === state && !channelRefcounts.has(channel)) forgetChannel(channel);
				}
				if (wanted.length === 1 || !refusedShardSubscription(reason)) {
					for (const channel of wanted) outcome.refused.push({ channel, reason });
					return;
				}
			}
			if (!current() || !up()) return;
			const mid = wanted.length >> 1;
			await restoreSlice(wanted.slice(0, mid));
			if (!current() || !up()) return;
			await restoreSlice(wanted.slice(mid));
		}
		for (let i = 0; i < channels.length; i += MAX_SHARD_SUB_CHUNK) {
			if (!current() || (i > 0 && !up())) break;
			await restoreSlice(channels.slice(i, i + MAX_SHARD_SUB_CHUNK));
		}
		return outcome;
	}

	function restoredStandalone(reloaded) {
		reopenRetryMs = 0;
		channelsFailing = false;
		if (!subscriberEndReported) {
			reportSubscriberRecovered(reloaded);
			return;
		}
		subscriberEndReported = false;
		if (reloaded) hints?.lostInbound();
		hints?.restoreEnded();
		reportSubscriberRecovered(reloaded);
	}

	// Allow the initial connection to queue its first subscription. Once
	// disconnected, wait for the next ready event before assuming delivery.
	function standaloneOffline(sub) {
		return sub.status === 'end' || (standaloneReady && typeof sub.status === 'string' && sub.status !== 'ready');
	}

	// Return the unconfirmed part on an outage, with `sent` when `error` is the
	// outcome of a command. Without it Redis was never asked. A refusal still
	// rejects the whole admission, including any successful earlier chunks or slots.
	async function subSubscribe(channels, admission = 'follow', onChunk) {
		if (channels.length === 0) return;
		const generation = subGeneration;
		if (!isCluster(client.redis)) {
			const sub = subStandalone;
			for (let i = 0; i < channels.length; i += MAX_SHARD_SUB_CHUNK) {
				if (generation !== subGeneration || !sub) return;
				if (sub !== subStandalone || standaloneOffline(sub)) {
					const missing = sub === subStandalone && sub.status !== 'end' ? channels.slice(i) : channels;
					return { error: operationError('REDIS_CONNECTION_CLOSED', 'sharded bus: subscriber is offline'), missing };
				}
				const chunk = channels.slice(i, i + MAX_SHARD_SUB_CHUNK);
				try {
					await sub.ssubscribe(...chunk);
					onChunk?.(i + chunk.length);
				} catch (error) {
					if (refusedShardSubscription(error)) throw error;
					if (sub !== subStandalone || sub.status === 'end') return { error, sent: true, missing: channels };
					// A timeout may hide a successful command. Later chunks were
					// never sent and a temporary Redis error confirms no change.
					return { error, sent: true, missing: channels.slice(i), uncertain: isReplyError(error) ? [] : chunk };
				}
			}
			return;
		}
		// On a cluster, SSUBSCRIBE requires every channel in one call to share a
		// slot (same owning node is not enough), and node.ssubscribe only resolves
		// on the slot's owning master (Cluster.ssubscribe hangs). Group by slot
		// and bound concurrent slot subscriptions.
		let firstError = null, sent = false;
		await runBounded(groupChannelsBySlot(channels), MAX_SHARD_SUB_CONCURRENCY, async ({ slot, channels: batch }) => {
			if (generation !== subGeneration || firstError !== null) return;
			const attempt = { sent: false };
			try {
				await subscribeSlotBatchOnOwner(slot, batch, admission, attempt);
			} catch (err) {
				if (generation !== subGeneration) return;
				if (firstError === null || (attempt.sent && !sent) || refusedShardSubscription(err)) firstError = err;
				sent ||= attempt.sent;
			}
		});
		if (generation === subGeneration && firstError !== null) {
			if (refusedShardSubscription(firstError)) throw firstError;
			return { error: firstError, sent, missing: channels.filter(channel => !channelNode.has(channel)) };
		}
	}

	// Drop recovery state along with the last reservation. A missing channel
	// needs a physical undo only if Redis could have accepted a command.
	function forgetChannel(channel) {
		if (!subscribedChannels.delete(channel)) return false;
		gapChannels.delete(channel);
		restoringStandalone?.delete(channel);
		const missing = missingStandalone.get(channel);
		if (!missing) return true;
		missingStandalone.delete(channel);
		return missing.sent;
	}

	// Standalone Redis accepts a prefix in socket order. On Cluster each slot
	// completes independently, so use the recorded owner of each channel.
	// During admission, active tracks the channels a concurrent follower
	// can still use. After admission, subscribedChannels serves that role.
	async function releaseChannels(fresh, generation, { admitted = false, active = null } = {}) {
		// A batch waiting on an earlier call can have admitted its own channels
		// before that call fails. Keep those live until their turn to unsubscribe:
		// a new follower can take one while the previous group is in flight.
		const take = channels => {
			if (admitted) return channels.filter(channel => !channelRefcounts.has(channel) && forgetChannel(channel));
			if (active) return channels.filter(channel => !channelRefcounts.has(channel) && active.delete(channel));
			return channels;
		};
		if (!isCluster(client.redis)) {
			for (let i = 0; i < fresh.length; i += MAX_SHARD_SUB_CHUNK) {
				if (generation !== subGeneration || !subStandalone) return;
				const chunk = take(fresh.slice(i, i + MAX_SHARD_SUB_CHUNK));
				if (chunk.length === 0) continue;
				try {
					await subStandalone.sunsubscribe(...chunk);
					if (admitted) mUnfollows?.inc(chunk.length);
				} catch (error) {
					if (!active) continue;
					if (refusedShardSubscription(error)) throw error;
					// Only the last undo may have lost its reply. A follower
					// returning to an earlier chunk also needs repair.
					return { error, uncertain: chunk };
				}
			}
			return;
		}
		const groups = groupChannelsBySlot(admitted ? fresh : fresh.filter(channel => channelNode.has(channel)));
		await runBounded(groups, MAX_SHARD_SUB_CONCURRENCY, async ({ slot, channels }) => {
			if (generation !== subGeneration) return;
			const owners = new Map();
			for (const channel of channels) {
				const conn = subByNodeId.get(channelNode.get(channel));
				if (!conn) {
					take([channel]);
					continue;
				}
				if (!owners.has(conn)) owners.set(conn, []);
				owners.get(conn).push(channel);
			}
			for (const [conn, names] of owners) {
				if (generation !== subGeneration) return;
				try {
					const released = await unsubscribeOnConnection(conn, slot, names, take);
					if (admitted && released) mUnfollows?.inc(released);
				} catch { /* keep the original subscription error */ }
			}
		});
	}

	async function subUnsubscribe(channel) {
		if (!isCluster(client.redis)) {
			if (subStandalone) await subStandalone.sunsubscribe(channel);
			return;
		}
		const ownerId = channelNode.get(channel);
		channelNode.delete(channel);
		const conn = ownerId !== undefined ? subByNodeId.get(ownerId) : null;
		if (!conn) return;
		// Best-effort: a channel whose slot already migrated is gone from this
		// node, and sunsubscribe on a non-owner would hang, so cap and ignore.
		await unsubscribeOnConnection(conn, channelSlot(channel), [channel]).catch(() => {});
	}

	function detachSubscribers() {
		subOpen = false;
		subGeneration++;
		cancelReopen();
		if (shardStateTimer !== null) { clearTimer(shardStateTimer); shardStateTimer = null; }
		shardStateCursor = null;
		if (detachClusterEvents !== null) {
			detachClusterEvents();
			detachClusterEvents = null;
		}
		if (reopenTimer !== null) { clearTimer(reopenTimer); reopenTimer = null; }
		reopenRetryMs = 0;
		repairCuts = 0;
		subscriberEndReported = false;
		topologyRefresh = null;
		reconciling = false;
		reconcileAgain = false;
		if (reconcileTimer !== null) {
			clearTimer(reconcileTimer);
			reconcileTimer = null;
		}
		if (subLiveness !== null) {
			subLiveness.stop();
			subLiveness = null;
		}
		refreshFailing = false;
		channelsFailing = false;
		reconcileRetryMs = 0;
		const all = isCluster(client.redis)
			? [...subByNodeId.values(), ...retired]
			: (subStandalone ? [subStandalone] : []);
		subByNodeId.clear();
		retired.clear();
		uncheckedRequests.clear();
		channelNode.clear();
		masterUnread = null;
		awaitingMaster = false;
		subStandalone = null;
		standaloneReady = false;
		restoringStandalone = null;
		missingStandalone.clear();
		slotRanges = null;
		subReady = false;
		return all;
	}

	function subClose() {
		// Closed at once: a QUIT waits forever on a master that stopped answering.
		for (const s of detachSubscribers()) {
			cancelQueuedSubscriptions(s);
			closeConnection(s);
		}
	}

	// No open hook here. Either the worker or a connection may have
	// installed a bound cache reader after activation.
	function coordinateAck(ctx) {
		try { answerAcks(ctx?.platform); }
		catch { /* An optional epoch getter must not reject a subscription. */ }
	}

	async function activateOnce(platform) {
		if (platform !== activePlatform || !platform) receiving.assertWorker(platform);
		startDashboard();
		activePlatform = platform;
		notedTopic = null;
		answerAcks(platform);
		activeTracing = traceEnabled(platform);
		clearIncomingContext = activeTracing ? bindTraceContext(platform, null) : null;
		// quit() closes the subscriber as well, so the bus stops before that.
		forgetQuit ??= beforeQuit(client.redis, () => deactivate());
		if (active) {
			attachTo(platform);
			return;
		}
		// Overlapping calls share one activation, so only one subscriber set is
		// opened.
		if (activation) return activation;
		// Socket callbacks inherit this boundary, so normal carrier-less delivery
		// can reuse the cleared context instead of replacing an activation parent.
		const current = activeTracing
			? clearIncomingContext(startActivation)
			: startActivation();
		activation = current;
		const settled = () => {
			if (activation === current) activation = null;
		};
		current.then(settled, settled);
		return current;
	}

	const starting = startingActivation(client.redis, activateOnce);

	// One activation, which deactivate() cancels while it is in flight: the
	// attempt settles on that signal rather than on Redis, which may not answer
	// a closed connection's commands at all. The breaker hears one outcome for
	// the activation: the INFO and subscriber setup's when they settled first,
	// otherwise the admission is given back without a verdict.
	async function startActivation() {
		const self = { cancelled: false, cancel: () => {} };
		const cancelled = new Promise((resolve) => {
			self.cancel = () => {
				self.cancelled = true;
				resolve(CANCELLED);
			};
		});
		attempt = self;
		let release;
		try {
			release = guardBreaker(b);
		} catch (err) {
			if (attempt === self) attempt = null;
			throw err;
		}
		const failed = (err, localRefusal = false) => {
			if (localRefusal) release();
			else b?.failure(err);
			if (self.cancelled) throw deactivatedError();
			activationFailed = true;
			attempt = null;
			activePlatform = null;
			activeTracing = false;
			clearIncomingContext = null;
			throw err;
		};
		let info;
		try {
			info = await Promise.race([client.redis.info('server'), cancelled]);
		} catch (err) {
			failed(err);
		}
		if (info === CANCELLED) {
			release();
			throw deactivatedError();
		}
		const major = parseRedisVersion(info);
		if (major === null) {
			failed(operationError('SHARDED_REDIS_VERSION_INVALID', 'sharded bus: could not parse Redis version from INFO server'), true);
		}
		if (major < 7) {
			failed(operationError('SHARDED_REDIS_VERSION_UNSUPPORTED', `sharded bus: requires Redis 7 or newer (server reports ${major}). Use createPubSubBus for older servers.`), true);
		}
		if (self.cancelled) {
			b?.success();
			throw deactivatedError();
		}

		let ensured;
		try {
			ensured = await Promise.race([subEnsure(), cancelled]);
		} catch (err) {
			// On a cluster subEnsure opens a subscriber per master before it reads
			// the slot map, so a CLUSTER SLOTS failure leaves those connections
			// open. deactivate() does nothing for a bus that never became active,
			// so close them here.
			if (!self.cancelled) subClose();
			failed(err);
		}
		if (self.cancelled) {
			// deactivate() closed what subEnsure opened.
			if (ensured === CANCELLED) release();
			else b?.success();
			throw deactivatedError();
		}
		attempt = null;
		active = true;
		activation = null;
		if (healthSource !== null && hintShard !== null) {
			attachTo(activePlatform);
			// Held while active, so an unfollow of a topic on the same shard
			// channel keeps it.
			channelRefcounts.set(hintShard, (channelRefcounts.get(hintShard) || 0) + 1);
			holdHealthChannel();
		}
		if (activationFailed) {
			activationFailed = false;
			hints?.lostInbound();
			gapEverywhere = true;
			gapNotices.lostInbound();
		}
		b?.success();
		// The breaker's `recovered` frame carries the hint if it recovered here.
		hints?.announce();
	}

	// Subscribe the health topic's shard channel, where peer requests arrive.
	// Not part of the activation, which subscribes no channel of its own: a
	// failure is reported once per streak and retried while the bus is active.
	// Coordinates through pendingChannels so concurrent follow() calls on the
	// same shard channel share one subscription attempt instead of racing.
	function holdHealthChannel() {
		healthRetry = null;
		if (hintShard === null || !active) return;
		if (subscribedChannels.has(hintShard)) {
			healthRetryMs = 0;
			healthFailing = false;
			return;
		}
		const generation = subGeneration;
		const onFailure = (err) => {
			if (generation !== subGeneration || !active) return;
			if (!healthFailing) {
				healthFailing = true;
				// The channel is built from a topic; cut it should the error repeat it.
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.SHARDED_HEALTH_CHANNEL, {
					error: err,
					redact: [hintShard],
					attributes: { slot: channelSlot(hintShard) }
				});
			}
			healthRetryMs = healthRetryMs === 0 ? RECONCILE_RETRY_FIRST_MS : Math.min(healthRetryMs * 2, RECONCILE_RETRY_MAX_MS);
			healthRetry = setTimer(holdHealthChannel, healthRetryMs);
			healthRetry.unref?.();
		};
		const existing = pendingChannels.get(hintShard);
		if (existing) {
			existing.then(() => {
				if (generation !== subGeneration || !active) return;
				if (subscribedChannels.has(hintShard)) {
					healthRetryMs = 0;
					healthFailing = false;
				} else {
					holdHealthChannel();
				}
			}, onFailure);
			return;
		}
		const pending = (async () => {
			try {
				const outage = await subSubscribe([hintShard]);
				if (generation !== subGeneration) throw operationError('BUS_DEACTIVATED', 'sharded bus: closed during health channel follow');
				if (outage) {
					if (channelRefcounts.get(hintShard) > 1) {
						return keepDuringOutage([hintShard], outage);
					}
					throw outage.error;
				}
				if (!isCluster(client.redis) || channelNode.has(hintShard)) {
					subscribedChannels.add(hintShard);
				} else {
					throw operationError('SHARDED_OWNER_CLOSED', 'sharded bus: health channel owner closed during ssubscribe');
				}
			} finally {
				if (pendingChannels.get(hintShard) === pending) pendingChannels.delete(hintShard);
			}
		})();
		pendingChannels.set(hintShard, pending);
		pending.then(() => {
			if (generation !== subGeneration) return;
			healthRetryMs = 0;
			healthFailing = false;
		}, onFailure);
	}

	function deactivatedError() {
		return operationError('BUS_DEACTIVATED', 'sharded bus: deactivated during activation');
	}

	const deactivate = joinDeactivations(async () => {
		// Synchronously snapshot pending relay work and reset all bus state
		// before any await, so an activate() meanwhile starts from a clean
		// slate and new publishes never enter the draining snapshot.
		stopDashboard?.();
		stopDashboard = null;
		starting.cancel(deactivatedError());
		const stopped = forgetQuit;
		forgetQuit = null;
		const inFlight = relayQueue.inFlight();
		const stolen = relayQueue.steal();
		let pendingLostTopics = [];
		let gapData = { source: GAP_SOURCE, reason: 'relay-dropped' };
		let gapJitterMs = GAP_MAX_JITTER_MS;
		gapNotices.flushOutbound((topics, data, jitterMs) => {
			pendingLostTopics = topics;
			gapData = data;
			gapJitterMs = jitterMs;
		});
		wireCodecs.reset();
		gapNotices.stop();
		lastInboundRefetchAt = -Infinity;
		gapEverywhere = false;
		gapChannels.clear();
		const pending = attempt;
		attempt = null;
		activation = null;
		if (pending) pending.cancel();
		hints?.detach();
		hints = null;
		healthPlatform = null;
		stopReadyListener();
		activationFailed = false;
		if (healthRetry !== null) {
			clearTimer(healthRetry);
			healthRetry = null;
		}
		healthRetryMs = 0;
		healthFailing = false;
		subscriberFailedAt = null;
		reconcileRestored = false;
		let subsToClose = [];
		if (active || pending) {
			active = false;
			activePlatform = null;
			activeTracing = false;
			clearIncomingContext = null;
			subscribedChannels.clear();
			// All of it before anything is awaited: an activate() meanwhile starts
			// from a clean slate.
			subsToClose = detachSubscribers();
			follows.clear();
			channelRefcounts.clear();
			pendingChannels.clear();
			// A connection from before this deactivate() must not unfollow a topic
			// that a connection after the next activate() follows.
			wsFollows = new WeakMap();
		}

		try {
			if (stolen.length === 0 && pendingLostTopics.length === 0 && !inFlight) return;
			const lostTopics = new Set();
			collectApplicationTopics(pendingLostTopics, lostTopics);
			await relayQueue.drainSnapshot(stolen, inFlight, lostTopics, relayMetrics, drainShardedChunk);

			if (lostTopics.size > 0) {
				await flushLostOnDeactivate([...lostTopics], gapData, gapJitterMs, DEACTIVATE_GAP_DEADLINE_MS);
			}
		} finally {
			// Closed at once: a QUIT waits forever on a master that stopped answering.
			for (const s of subsToClose) {
				cancelQueuedSubscriptions(s);
				closeConnection(s);
			}
			stopped?.();
		}
	});

	// An end before admission finishes cannot have included these channels
	// in the replacement's snapshot.
	function endedDuringFollow(sub, channels) {
		if (!sub || (sub === subStandalone && sub.status !== 'end')) return;
		return { error: operationError('REDIS_CONNECTION_CLOSED', 'sharded bus: subscriber ended'), missing: channels };
	}

	// Publish the result without yielding. A socket may already have left
	// during SSUBSCRIBE. Release its channels like any other last departure,
	// so another follower can take one until its turn to unsubscribe.
	function keepDuringOutage(fresh, outage) {
		const cluster = isCluster(client.redis);
		const missing = new Set(outage.missing);
		const uncertain = new Set(outage.uncertain);
		const released = [];
		for (const channel of fresh) {
			if (!channelRefcounts.has(channel)) {
				if (missing.has(channel) && !uncertain.has(channel)) continue;
				released.push(channel);
			}
			subscribedChannels.add(channel);
			if (!cluster && missing.has(channel)) missingStandalone.set(channel, { sent: uncertain.has(channel) });
		}
		const cleanup = released.length ? releaseChannels(released, subGeneration, { admitted: true }) : undefined;
		if (cluster) scheduleReconcile(RECONCILE_RETRY_FIRST_MS);
		else if (missingStandalone.size) scheduleReopen();
		return cleanup;
	}

	// Reserve the shared promise before starting I/O, so every caller waits for
	// the same admission even when it follows an already-reserved topic.
	function admitChannels(channels) {
		const waits = new Set();
		const fresh = [];
		for (const channel of new Set(channels)) {
			const pending = pendingChannels.get(channel);
			if (pending) waits.add(pending);
			else if (!subscribedChannels.has(channel)) fresh.push(channel);
		}
		if (fresh.length) {
			let resolve, reject;
			const admission = new Promise((yes, no) => { resolve = yes; reject = no; });
			for (const channel of fresh) pendingChannels.set(channel, admission);
			waits.add(admission);
			const generation = subGeneration;
			(async () => {
				// Closing the subscriber replaces `outage`, so the error of a
				// failed command is kept apart for the breaker.
				let cancel, commandError, stuckProbe = false, confirmed = 0;
				try {
					let outage;
					try {
						cancel = guardBreaker(b);
						stuckProbe = keepsProbe(b, cancel);
					} catch (error) {
						outage = { error, missing: fresh };
					}
					const subscriber = subStandalone;
					outage ??= await subSubscribe(fresh, 'follow', end => { confirmed = end; });
					if (outage?.sent) commandError = outage.error;
					if (generation !== subGeneration) throw operationError('BUS_DEACTIVATED', 'sharded bus: closed during follow');
					outage = endedDuringFollow(subscriber, fresh) ?? outage;
					let needsCleanup = false;
					if (!outage) for (const channel of fresh) {
						if (channelRefcounts.has(channel) && (!isCluster(client.redis) || channelNode.has(channel))) subscribedChannels.add(channel);
						else needsCleanup = true;
					}
					if (needsCleanup) {
						// Ownership can change during cleanup I/O. Keep all these
						// channels pending until physical subscriptions and reservations
						// agree, then publish flags and release admission without yielding.
						for (const channel of fresh) subscribedChannels.delete(channel);
						const active = new Set(fresh);
						for (;;) {
							outage = endedDuringFollow(subscriber, fresh);
							if (outage) break;
							if (isCluster(client.redis)) {
								for (const channel of active) if (!channelNode.has(channel)) active.delete(channel);
							}
							const release = fresh.filter(channel => active.has(channel) && !channelRefcounts.has(channel));
							const restore = fresh.filter(channel => !active.has(channel) && channelRefcounts.has(channel));
							if (release.length === 0 && restore.length === 0) break;
							if (release.length) {
								const failed = await releaseChannels(release, generation, { active });
								if (generation !== subGeneration) throw operationError('BUS_DEACTIVATED', 'sharded bus: closed during follow');
								if (failed) {
									commandError = failed.error;
									outage = { ...failed, missing: fresh.filter(ch => !active.has(ch)) };
									break;
								}
							}
							if (restore.length) {
								outage = await subSubscribe(restore, 'cleanup');
								if (generation !== subGeneration) throw operationError('BUS_DEACTIVATED', 'sharded bus: closed during follow');
								if (outage) {
									if (outage.sent) commandError = outage.error;
									const missing = new Set(outage.missing);
									for (const channel of restore) if (!missing.has(channel)) active.add(channel);
									outage.missing = fresh.filter(channel => !active.has(channel));
									break;
								}
								for (const channel of restore) active.add(channel);
							}
						}
						if (generation !== subGeneration) throw operationError('BUS_DEACTIVATED', 'sharded bus: closed during follow');
						outage = endedDuringFollow(subscriber, fresh) ?? outage;
						if (!outage) for (const channel of active) subscribedChannels.add(channel);
					}
					if (outage) {
						const cleanup = keepDuringOutage(fresh, outage);
						if (commandError) admittedBreaker(b, cancel)?.failure(commandError);
						// Redis was not asked, which is no verdict on it. A probe that
						// cannot be handed back needs one, or no other call gets it.
						else if (stuckProbe && keepsProbe(b, cancel)) b.failure(outage.error);
						else cancel?.();
						// Let new callers use the published state during cleanup.
						return cleanup?.then(() => {
							if (generation !== subGeneration) throw operationError('BUS_DEACTIVATED', 'sharded bus: closed during follow');
						});
					}
					admittedBreaker(b, cancel)?.success();
					mFollows?.inc(fresh.length);
				} catch (err) {
					if (generation !== subGeneration) cancel?.();
					else {
						if (cancel) admittedBreaker(b, cancel)?.failure(err);
						for (const channel of fresh) subscribedChannels.delete(channel);
						if (cancel && generation === subGeneration) {
							await releaseChannels(isCluster(client.redis) ? fresh : fresh.slice(0, confirmed), generation);
						}
					}
					throw err;
				} finally {
					for (const channel of fresh) {
						if (pendingChannels.get(channel) === admission) pendingChannels.delete(channel);
					}
				}
			})().then(resolve, reject);
		}
		return waits.size ? Promise.all(waits) : null;
	}

	// Remember the exact channel until the last release. Rollback must not
	// call application code again after it has started dropping reservations.
	function countFollow(topic, held, resolved) {
		if (held) {
			held.count++;
			// A refused socket can still own its count until its hook
			// resumes. Only an admitted channel can skip admission.
			held.admitted ||= subscribedChannels.has(held.channel);
			return held.admitted ? null : held.channel;
		}
		const channel = resolved ? resolved.get(topic) : channelFor(topic);
		const count = channelRefcounts.get(channel) || 0;
		// A redirect on another connection can refresh the slot map
		// before reconciliation or the old master's notification.
		if (!count && channelNode.size && channelNode.has(channel) && subscribedChannels.has(channel)) {
			const owner = ownerIdForSlot(channelSlot(channel));
			if (owner !== null && owner !== channelNode.get(channel)) lostChannel(channel);
		}
		follows.set(topic, { count: 1, channel, admitted: false });
		channelRefcounts.set(channel, count + 1);
		return channel;
	}

	/**
	 * Synchronously reserve one follow count for `topic` (and its shard channel
	 * if this is the topic's first follower), without yielding. Returns the
	 * shard channel to admit when an SSUBSCRIBE is still pending, or `null`
	 * when the channel is already live.
	 * @param {string} topic
	 * @returns {string | null}
	 */
	function reserveTopic(topic) {
		if (!subReady) throw operationError('BUS_NOT_ACTIVE', 'sharded bus: activate() must be called before follow()');
		const held = follows.get(topic);
		if (!held && follows.size >= MAX_SHARDED_BUS_TOPICS) {
			throw operationError('SHARDED_TOPIC_CAPACITY_EXCEEDED', 'sharded bus: distinct topic count exceeded ' + MAX_SHARDED_BUS_TOPICS + ' on this instance');
		}
		const channel = countFollow(topic, held, null);
		if (channel !== null && subscribedChannels.has(channel) && !pendingChannels.has(channel)) return null;
		return channel;
	}

	async function admitTopic(topic, channel, generation, releaseOnFailure = true) {
		try {
			await admitChannels([channel]);
		} catch (err) {
			if (releaseOnFailure && generation === subGeneration) await unfollow(topic);
			throw err;
		}
	}

	async function follow(topic) {
		const channel = reserveTopic(topic);
		if (channel === null) return;
		await admitTopic(topic, channel, subGeneration, true);
	}

	/**
	 * Bulk follow. Each SSUBSCRIBE includes up to 512 new channels,
	 * grouped by slot on Redis Cluster. On Redis Cluster, all callers and
	 * recovery share a limit of 64 in-flight commands per master subscriber.
	 * Refcount semantics for individual topics match `follow`:
	 * each call to `followBatch` bumps every input topic's refcount by 1,
	 * and only the channel transitions trigger Redis traffic.
	 *
	 * Pairs with the adapter's `subscribeBatch` hook on initial mount
	 * and reconnect.
	 *
	 * Empty arrays no-op. Duplicate topics in the input collapse to one
	 * refcount bump. A batch that would take the distinct-topic count past
	 * the cap is refused whole with `SHARDED_TOPIC_CAPACITY_EXCEEDED`, as
	 * `follow` refuses a single topic, and none of its topics is counted.
	 *
	 * @param {string[]} topics
	 */
	async function followBatch(topics) {
		if (!subReady) {
			throw operationError('BUS_NOT_ACTIVE', 'sharded bus: activate() must be called before followBatch()');
		}
		if (!Array.isArray(topics)) {
			throw new TypeError('sharded bus: followBatch requires an array of topics');
		}
		if (topics.length === 0) return;
		await admitFollowBatch(reserveBatch(topics));
	}

	/**
	 * Count a batch of topics without yielding, so a caller can record
	 * exactly the topics counted before anything else interleaves. Throws
	 * before counting any of them when the bus is inactive or the batch
	 * would take the distinct-topic count past the cap.
	 *
	 * @param {Iterable<unknown>} topics
	 */
	function reserveBatch(topics) {
		if (!subReady) {
			throw operationError('BUS_NOT_ACTIVE', 'sharded bus: activate() must be called before followBatch()');
		}
		const touchedTopics = new Set();
		let added = 0;
		for (const topic of topics) {
			if (typeof topic !== 'string' || topic.length === 0 || touchedTopics.has(topic)) continue;
			touchedTopics.add(topic);
			if (!follows.has(topic)) added++;
		}
		if (added > 0 && follows.size + added > MAX_SHARDED_BUS_TOPICS) {
			throw operationError('SHARDED_TOPIC_CAPACITY_EXCEEDED', 'sharded bus: distinct topic count exceeded ' + MAX_SHARDED_BUS_TOPICS + ' on this instance');
		}
		const channels = new Set();
		// Resolve every shard channel before mutating refcounts so a throwing
		// shardKey leaves follows and channelRefcounts clean.
		/** @type {Map<string, string>} */
		const resolvedChannels = new Map();
		for (const topic of touchedTopics) {
			if (!follows.has(topic)) resolvedChannels.set(topic, channelFor(topic));
		}
		for (const topic of touchedTopics) {
			const channel = countFollow(topic, follows.get(topic), resolvedChannels);
			if (channel === null) continue;
			channels.add(channel);
		}
		return { touchedTopics, channels };
	}

	/**
	 * @param {ReturnType<typeof reserveBatch>} reservation
	 * @param {boolean} [releaseOnFailure=true]
	 */
	async function admitFollowBatch({ touchedTopics, channels }, releaseOnFailure = true) {
		if (channels.size === 0) return;
		const generation = subGeneration;
		try {
			const admission = admitChannels(channels);
			if (admission) await admission;
		} catch (err) {
			// Each caller releases exactly its own reservation. A channel remains
			// owned until the final topic's final reservation is released.
			if (releaseOnFailure && generation === subGeneration) await releaseTopics(touchedTopics);
			throw err;
		}
	}

	/**
	 * Admit one socket's batch together with the pending topics it skipped
	 * because the socket had already counted them. On any failure, release
	 * only the topics still mapped to this batch's owner record: one that was
	 * unsubscribed, or re-counted by a later hook call, stays as it is.
	 *
	 * @param {object} ws
	 * @param {Map<string, { pending: Promise<void> | null }>} wsTopics
	 * @param {{ pending: Promise<void> | null }} owner
	 * @param {ReturnType<typeof reserveBatch>} reservation
	 * @param {Set<Promise<void>> | null} waits
	 */
	async function admitSocketBatch(ws, wsTopics, owner, reservation, waits) {
		try {
			await admitFollowBatch(reservation, false);
			if (waits) await Promise.all(waits);
		} catch (err) {
			const releases = [];
			if (wsFollows.get(ws) === wsTopics) {
				for (const topic of reservation.touchedTopics) {
					if (wsTopics.get(topic) !== owner) continue;
					wsTopics.delete(topic);
					releases.push(topic);
				}
				if (wsTopics.size === 0) wsFollows.delete(ws);
			}
			await releaseTopics(releases);
			throw err;
		}
	}

	async function releaseTopics(topics, closing = false) {
		const channels = [];
		for (const topic of topics) {
			const channel = releaseTopic(topic);
			if (channel !== undefined) channels.push(channel);
		}
		if (!channels.length) return;
		const generation = subGeneration;
		// A socket may hold channels on several independent subscribers.
		// Let each drain at its own rate on close. A failed admission
		// still shares one group of workers across the entire rollback.
		if (closing && subByNodeId.size > 1 && channels.length > MAX_SHARD_SUB_CONCURRENCY) {
			const byOwner = new Map();
			for (const channel of channels) {
				const id = channelNode.get(channel);
				if (!byOwner.has(id)) byOwner.set(id, []);
				byOwner.get(id).push(channel);
			}
			await Promise.all([...byOwner.values()].map(names => releaseChannels(names, generation, { admitted: true })));
		} else await releaseChannels(channels, generation, { admitted: true });
	}

	function releaseTopic(topic) {
		const held = follows.get(topic);
		if (!held) return;
		held.count--;
		if (held.count > 0) return;
		follows.delete(topic);
		const { channel } = held;
		const chCount = channelRefcounts.get(channel) || 0;
		const newChCount = chCount - 1;
		if (newChCount > 0) {
			channelRefcounts.set(channel, newChCount);
			return;
		}
		channelRefcounts.delete(channel);

		if (!subReady || !subscribedChannels.has(channel)) return;
		// Cancel demand immediately when there is no physical subscription
		// to release. A later follower must start a fresh admission even if
		// an earlier chunk of this socket's cleanup is still in flight.
		if (isCluster(client.redis) ? !channelNode.has(channel) : missingStandalone.get(channel)?.sent === false) {
			forgetChannel(channel);
			return;
		}
		return channel;
	}

	async function unfollow(topic) {
		const channel = releaseTopic(topic);
		if (channel !== undefined && forgetChannel(channel)) {
			try {
				await subUnsubscribe(channel);
				mUnfollows?.inc();
			} catch {
				// SUNSUBSCRIBE failure is non-fatal - the connection
				// will be torn down on deactivate anyway.
			}
		}
	}

	/**
	 * Snapshot every topic this bus is currently following with its
	 * local subscriber count from the supplied platform. Use as the
	 * `subjects` callback on `createPublishRateAggregator` so the
	 * aggregator can broadcast subscriber counts cluster-wide:
	 *
	 *     const bus = createShardedBus(client);
	 *     const aggregator = createPublishRateAggregator(client, {
	 *       subjects: () => bus.localSubjects(platform)
	 *     });
	 *
	 * Topics with 0 local subscribers are omitted - they have nothing
	 * to contribute. Topics subscribed outside the bus's hooks (raw
	 * `ws.subscribe` bypass) are not enumerated; they will not propagate
	 * cluster-wide via this path.
	 *
	 * @param {import('#adapter').Platform} platform
	 * @returns {Array<{topic: string, count: number}>}
	 */
	function localSubjects(platform) {
		// A publish-rate aggregator can ask before the application has its platform.
		if (!platform || typeof platform.subscribers !== 'function') return [];
		const out = [];
		for (const topic of follows.keys()) {
			const count = platform.subscribers(topic) | 0;
			if (count > 0) out.push({ topic, count });
		}
		return out;
	}

	const bus = {
		resolvePublishData: originalReceiptData,
		[FOLLOW_SIGNALS]: () => signals.accepted,
		wrap(platform) {
			processId = platform.processId;
			// The relaying methods below are the untraced relay: they read no
			// trace context and allocate nothing for tracing. When the Platform
			// has a tracing provider, the traced versions defined here replace
			// them on the returned object (see the end of wrap), and each call
			// becomes one producer operation, parented on the Platform's live
			// context, around the local delivery and the relay; the envelope
			// carries the operation's own context. The adapter configures its
			// provider at build time, so whether a Platform traces is fixed for
			// its lifetime and the choice is made once, here.
			const traced = (fn) => runTraceOperation(platform, 'redis.sharded-pubsub.publish', 'producer',
				liveTraceContext(platform), REDIS_TRACE_ATTRIBUTES, fn);
			function publishWithReceipt(topic, event, data, wire, options, traceContext) {
				let queued = false;
				const local = relayedLocally(options, MULTI_WORKER_RUNTIME && reachesSiblings(topic, event));
				const delivery = { ...local };
				const report = delivery.onCommit;
				// A frame carried only by the native worker relay must keep its
				// original structured-clone payload for the sibling worker codec.
				const nativeWireRelay = wire && MULTI_WORKER_RUNTIME && local?.relay !== false;
				const capturedData = nativeWireRelay ? data : receiptData(data);
				const envelope = wire ? wireEnvelope(topic, event, capturedData, wire, delivery) : singleEnvelope(topic, event, capturedData, delivery);
				// The platform serializes a JSON publish itself before it stamps
				// one. A wire frame can reach binary readers without a JSON form,
				// so the relay JSON is built first and a value without one is
				// refused before anything is stamped or delivered.
				const serialized = wire ? stringifyRelayEnvelope(envelope) : undefined;
				// A name of its own, so that V8 does not keep it and the data of the
				// event until a full collection, as it does with a function that is
				// written into the assignment.
				const relayCommitted = receipt => {
					queued = serialized === undefined
						? relayTraced(channelFor(topic), envelope, [topic], traceContext)
						: relaySerialized(channelFor(topic), serialized, [topic], traceContext);
					reportCommit(report, receipt);
				};
				delivery.onCommit = relayCommitted;
				const result = wire
					? platform.publishWire(topic, event, capturedData, capturedData === data ? wire : receiptWire(wire), delivery)
					: platform.publish(topic, event, capturedData, delivery);
				return !wire && queued && (MULTI_WORKER_RUNTIME || event === GAP_EVENT) ? true : result;
			}
			const publishTraced = (topic, event, data, opts) => {
				if (opts && opts.relay === false) return platform.publish(topic, event, data, opts.onCommit === undefined ? opts : containCommit(opts));
				return traced((traceContext) => {
					if (receiving.commitReceipts && typeof opts?.onCommit === 'function') {
						return publishWithReceipt(topic, event, data, null, opts, traceContext);
					}
					const result = platform.publish(topic, event, data, relayedLocally(opts, MULTI_WORKER_RUNTIME && reachesSiblings(topic, event)));
					const scheduled = relayTraced(channelFor(topic), singleEnvelope(topic, event, data, opts), [topic], traceContext);
					if (result === false && scheduled && event === GAP_EVENT) gapNotices.refused(topic, data);
					return scheduled && (MULTI_WORKER_RUNTIME || event === GAP_EVENT) ? true : result;
				});
			};
			// A batch with nothing to relay opens no operation, like a publish
			// with relay: false. A non-array or a null entry counts as relaying, so
			// it takes the traced path and the platform rejects it there exactly
			// as it does untraced.
			const relaysAny = (messages) => {
				if (!Array.isArray(messages)) return true;
				for (let i = 0; i < messages.length; i++) {
					const m = messages[i];
					if (!m || !m.options || m.options.relay !== false) return true;
				}
				return false;
			};
			const batchTraced = (messages, options) => {
				return !relaysAny(messages) ? platform.batch(containBatchCommits(messages), containCommit(options)) : traced((traceContext) => {
					if (receiving.commitReceipts && hasBatchReceipts(messages, options)) {
						return relayBatchWithReceipts(platform, messages, options, entryReachesSiblings,
							m => relayTraced(channelFor(m.topic), singleEnvelope(m.topic, m.event, m.data, m.options), [m.topic], traceContext));
					}
					const results = platform.batch(relayedBatchLocally(messages, entryReachesSiblings), options);
					for (let i = 0; i < messages.length; i++) {
						const mes = messages[i];
						if (!mes.options || mes.options.relay !== false) {
							relayTraced(channelFor(mes.topic), singleEnvelope(mes.topic, mes.event, mes.data, mes.options), [mes.topic], traceContext);
						}
					}
					return results;
				});
			};
			const publishBatchedTraced = (messages, options) => {
				if (!Array.isArray(messages)) return;
				if (messages.length === 0) return;
				messages = collapseByCoalesceKey(messages);
				if (!relaysAny(messages)) { platform.publishBatched(containBatchCommits(messages), containCommit(options)); return; }
				traced((traceContext) => {
					// Preserve the platform's malformed-entry error without touching shard routing.
					for (let i = 0; i < messages.length; i++) {
						if (!messages[i]) return platform.publishBatched(messages, options);
					}
					const byChannel = batchesByChannel(messages);
					// Keep channel, checked bytes and topics together until every channel passes.
					const prepared = new Array(byChannel.size * 4);
					let index = 0;
					for (const [channel, batch] of byChannel) {
						const topics = batchTopics(batch);
						prepared[index++] = prepareBatch(batch, options, traceContext);
						prepared[index++] = topics.length;
						prepared[index++] = channel;
						prepared[index++] = topics;
					}
					const local = relayedBatchLocally(messages, entryReachesSiblings);
					const admitted = admitBatch(prepared);
					if (receiving.commitReceipts && hasBatchReceipts(messages, options)) {
						return deliverAdmittedBatch(platform, local, options, () => relayQueue.withdraw(admitted, prepared.length / 4));
					}
					try { platform.publishBatched(local, options); }
					catch (err) { relayQueue.withdraw(admitted, prepared.length / 4); throw err; }
				});
			};
			const relayCoalescedTraced = (topic, event, data, coalesceKey) => {
				const prepared = prepareCoalescedEnvelope(instanceId, topic, event, data, coalesceKey);
				return traced((traceContext) => relayTraced(channelFor(topic), prepared.env, [topic], traceContext, prepared.json));
			};
			const publishWireTraced = (topic, event, data, wire, opts) => {
				if (!(wire && wire.shared === true && (!opts || opts.relay !== false))) {
					if (opts?.onCommit !== undefined) opts = containCommit(opts);
					return platform.publishWire(topic, event, data, wire, opts);
				}
				return traced((traceContext) => {
					if (receiving.commitReceipts && typeof opts?.onCommit === 'function') {
						return publishWithReceipt(topic, event, data, wire, opts, traceContext);
					}
					// Serialized before the local call, as in publishWithReceipt.
					const serialized = stringifyRelayEnvelope(wireEnvelope(topic, event, data, wire, opts));
					const result = platform.publishWire(topic, event, data, wire, relayedLocally(opts, MULTI_WORKER_RUNTIME && reachesSiblings(topic, event)));
					relaySerialized(channelFor(topic), serialized, [topic], traceContext);
					return result;
				});
			};
			// Per-event loop. Mirrors `platform.batch` semantics: N submitted
			// messages produce N wire frames per subscriber. Use
			// `publishBatched` instead when you want one wire frame per
			// subscriber per call.
			const batchUntraced = (messages, options) => {
				if (receiving.commitReceipts && hasBatchReceipts(messages, options)) {
					return relayBatchWithReceipts(platform, messages, options, entryReachesSiblings,
						m => scheduleRelay(channelFor(m.topic), stringifyRelayEnvelope(singleEnvelope(m.topic, m.event, m.data, m.options)), [m.topic]));
				}
				const results = platform.batch(relayedBatchLocally(messages, entryReachesSiblings), options);
				for (let i = 0; i < messages.length; i++) {
					const mes = messages[i];
					if (!mes.options || mes.options.relay !== false) {
						const channel = channelFor(mes.topic);
						scheduleRelay(channel, stringifyRelayEnvelope(singleEnvelope(mes.topic, mes.event, mes.data, mes.options)), [mes.topic]);
					}
				}
				return results;
			};
			// Wire-batched publish. One SPUBLISH envelope per shard channel
			// per call. Receivers fan out via local `platform.publishBatched`
			// for one wire frame per subscriber. Empty arrays no-op.
			const publishBatchedUntraced = (messages, options) => {
				if (!Array.isArray(messages)) return;
				if (messages.length === 0) return;
				messages = collapseByCoalesceKey(messages);
				for (let i = 0; i < messages.length; i++) {
					if (!messages[i]) return platform.publishBatched(messages, options);
				}
				const byChannel = batchesByChannel(messages);
				// Keep channel, checked bytes and topics together until every channel passes.
				const prepared = new Array(byChannel.size * 4);
				let index = 0;
				for (const [channel, batch] of byChannel) {
					const topics = batchTopics(batch);
					prepared[index++] = prepareBatch(batch, options);
					prepared[index++] = topics.length;
					prepared[index++] = channel;
					prepared[index++] = topics;
				}
				const local = relayedBatchLocally(messages, entryReachesSiblings);
				const admitted = admitBatch(prepared);
				if (receiving.commitReceipts && hasBatchReceipts(messages, options)) {
					return deliverAdmittedBatch(platform, local, options, () => relayQueue.withdraw(admitted, prepared.length / 4));
				}
				try { platform.publishBatched(local, options); }
				catch (err) { relayQueue.withdraw(admitted, prepared.length / 4); throw err; }
			};
			const tracing = traceEnabled(platform);
			const batch = tracing ? batchTraced : batchUntraced;
			const publishBatched = tracing ? publishBatchedTraced : publishBatchedUntraced;
			// A method the platform does not have is undefined on the wrap too, so a
			// caller's feature check (`if (!platform.batch)`) gives the same answer
			// through it. Which methods are there is decided here, when wrap() runs;
			// batch, publishBatched and topicEpoch read the platform's member (and
			// topicEpoch its replay tracker) when called.
			const wrapped = {
				get processId() { return platform.processId; },
				deliverReceived: receiving.receive === 'deliverReceived' && typeof platform.deliverReceived === 'function'
					? (...args) => platform.deliverReceived(...args) : undefined,
				deliverReceivedBatch: receiving.receiveBatch && typeof platform.deliverReceivedBatch === 'function'
					? (...args) => platform.deliverReceivedBatch(...args) : undefined,
				publish(topic, event, data, opts) {
					if (opts && opts.relay === false) return platform.publish(topic, event, data, opts.onCommit === undefined ? opts : containCommit(opts));
					// The bus is this publish's fan-out to every other worker and
					// instance, so a multi-worker adapter's in-process relay stays off.
					if (receiving.commitReceipts && typeof opts?.onCommit === 'function') {
						return publishWithReceipt(topic, event, data, null, opts, null);
					}
					const result = platform.publish(topic, event, data, relayedLocally(opts, MULTI_WORKER_RUNTIME && reachesSiblings(topic, event)));
					const scheduled = scheduleRelay(channelFor(topic), stringifyRelayEnvelope(singleEnvelope(topic, event, data, opts)), [topic]);
					// Recovery notices retry only when neither local delivery nor relay admission occurred.
					if (result === false && scheduled && event === GAP_EVENT) gapNotices.refused(topic, data);
					return scheduled && (MULTI_WORKER_RUNTIME || event === GAP_EVENT) ? true : result;
				},
				batch: typeof platform.batch === 'function' ? batch : undefined,
				publishBatched: typeof platform.publishBatched === 'function' ? publishBatched : undefined,
				send: typeof platform.send === 'function' ? platform.send.bind(platform) : undefined,
				sendTo: typeof platform.sendTo === 'function' ? platform.sendTo.bind(platform) : undefined,
				// Relay-only coalesce (mirrors the pubsub bus): the local sendCoalesced
				// fan-out already ran on the publishing instance; this carries the
				// latest value to OTHER instances on the topic's shard channel, where
				// each re-coalesces onto its own subscribers. Echo-suppressed by
				// instanceId.
				relayCoalesced(topic, event, data, coalesceKey) {
					const prepared = prepareCoalescedEnvelope(instanceId, topic, event, data, coalesceKey);
					return scheduleRelay(channelFor(topic), stringifyRelayEnvelope(prepared.env, prepared.json), [topic]);
				},
				sendCoalesced: typeof platform.sendCoalesced === 'function' ? platform.sendCoalesced.bind(platform) : undefined,
				request: typeof platform.request === 'function' ? platform.request.bind(platform) : undefined,
				// Single-instance topic broadcast-with-reply, forwarded as-is so the
				// realtime layer can serve THIS instance's subscribers; the cluster
				// fan-out rides the `topicBroadcast` coordinator (getter below).
				requestTopic: typeof platform.requestTopic === 'function' ? platform.requestTopic.bind(platform) : undefined,
				// Binary wire methods. Forwarded for local fan-out. A STATELESS
				// `shared: true` codec additionally relays its logical event across the
				// cluster on the topic's shard channel: the byte-identical 0x03 frame's
				// only per-connection-varying byte is a per-process server-wide wire-id,
				// so the frame and id never cross the bus - each receiving instance
				// re-derives the codec by capability and runs its OWN native cohort split
				// with its own id and subscribers (mirrors the adapter's worker-thread
				// relay). Stateful codecs (cursor/presence) carry `shared` falsy and drive
				// their own per-plugin relay, so they never double-relay here. `undefined`
				// when the underlying platform lacks per-frame binary wire, so the
				// plugins' typeof guard degrades gracefully.
				publishWire: typeof platform.publishWire === 'function' ? (topic, event, data, wire, opts) => {
					if (!(wire && wire.shared === true && (!opts || opts.relay !== false))) {
						if (opts?.onCommit !== undefined) opts = containCommit(opts);
						return platform.publishWire(topic, event, data, wire, opts);
					}
					if (receiving.commitReceipts && typeof opts?.onCommit === 'function') {
						return publishWithReceipt(topic, event, data, wire, opts, null);
					}
					// excludeWs is NOT carried: the excluded socket is local to this
					// origin instance; other instances have no such socket and fan out
					// fully (the adapter relays on its excludeWs walk path too).
					// Serialized before the local call, as in publishWithReceipt.
					const msg = JSON.stringify(wireEnvelope(topic, event, data, wire, opts));
					const result = platform.publishWire(topic, event, data, wire, relayedLocally(opts, MULTI_WORKER_RUNTIME && reachesSiblings(topic, event)));
					scheduleRelay(channelFor(topic), msg, [topic]);
					return result;
				} : undefined,
				sendWire: typeof platform.sendWire === 'function' ? platform.sendWire.bind(platform) : undefined,
				prepareSend: typeof platform.prepareSend === 'function' ? platform.prepareSend.bind(platform) : undefined,
				// Register a shared/stateful codec by capability on THIS instance.
				// Stores the codec locally (so an inbound shared relay can re-encode
				// binary without the codec crossing the bus) AND forwards to the
				// underlying platform so the adapter's intra-process worker-thread relay
				// registry is populated. A shared-codec author must register at activate
				// on every instance for a pure-subscriber instance to re-encode binary
				// (an unregistered instance degrades a shared relay to JSON, which is
				// still a correct delivery). Version-gated like publishWire.
				registerWireCodec: typeof platform.registerWireCodec === 'function' ? (...args) => {
					// (codec) or (prefix, codec); the platform gets them as given.
					const wire = typeof args[0] === 'string' ? args[1] : args[0];
					if (wire && typeof wire.capability === 'string') wireCodecs.register(wire);
					platform.registerWireCodec(...args);
				} : undefined,
				get connections() { return platform.connections; },
				get ready() { return platform.ready; },
				get requestId() { return platform.requestId; },
				get traceContext() { return platform.traceContext ?? null; },
				get trace() { return platform.trace; },
				get pressure() { return platform.pressure; },
				// Forward the live protection posture through the wrapped seam so
				// cluster-side admission code (per-IP upgrade buckets, capability
				// cookies) reads the same level as the source platform. Live getter:
				// a posture transition after wrap propagates. The `?? 'normal'`
				// fallback degrades gracefully when the underlying platform omits
				// the posture property, mirroring the closedWsAborts `?? 0` guard.
				get protection() { return platform.protection ?? 'normal'; },
				// Forward the injectable clock and RNG the adapter projects onto its
				// Platform from the runtime module. Cluster-side per-message handlers
				// read these off the wrapped seam (the caller's reference IS the wrap
				// result), so a seeded harness clock / RNG must propagate through.
				// Forward the live reference - the projected `now` / `monotonic`
				// functions and the `random` object - rather than rebinding, so a
				// wrapped platform exposes the same source the adapter installed. The
				// `?? <native>` fallback degrades gracefully when the underlying
				// platform omits the projection. A cluster handler still gets a working clock / RNG
				// from this package's own runtime seam instead of reading `undefined`,
				// and that seam stays seedable in a simulation harness. Same
				// live-getter + nullish-fallback contract the protection forwarder uses.
				get now() { return platform.now ?? now; },
				get monotonic() { return platform.monotonic ?? monotonicNow; },
				get random() { return platform.random ?? fallbackRandom; },
				// Forward the hybrid logical clock the adapter projects onto its
				// Platform. Cluster-side handlers that causally stamp an event read
				// it off the wrapped platform, so the reference must propagate live;
				// the fallback is a process-local HLC of the same shape for adapters
				// that omit the projection.
				get hlc() { return platform.hlc ?? fallbackHlc; },
				onPressure: typeof platform.onPressure === 'function' ? platform.onPressure.bind(platform) : undefined,
				onPublishRate: typeof platform.onPublishRate === 'function' ? platform.onPublishRate.bind(platform) : undefined,
				subscribers: typeof platform.subscribers === 'function' ? platform.subscribers.bind(platform) : undefined,
				forEachSubscriber: typeof platform.forEachSubscriber === 'function' ? platform.forEachSubscriber.bind(platform) : undefined,
				subscribe: typeof platform.subscribe === 'function' ? platform.subscribe.bind(platform) : undefined,
				unsubscribe: typeof platform.unsubscribe === 'function' ? platform.unsubscribe.bind(platform) : undefined,
				checkSubscribe: typeof platform.checkSubscribe === 'function' ? platform.checkSubscribe.bind(platform) : undefined,
				// Forwarded so a framework arming wire-subscribe authorization at init
				// reaches the real adapter flag through the wrapped platform. Alternate
				// adapters can omit this member.
				authorizeWireSubscribe: typeof platform.authorizeWireSubscribe === 'function' ? platform.authorizeWireSubscribe.bind(platform) : undefined,
				// Preserve capability detection and the source platform receiver.
				authorizeDelivery: typeof platform.authorizeDelivery === 'function' ? platform.authorizeDelivery.bind(platform) : undefined,
				// Asked on this worker about what is published here and what the bus
				// delivers here. A refused event is still relayed.
				observeDelivery: typeof platform.observeDelivery === 'function' ? platform.observeDelivery.bind(platform) : undefined,
				adviseReconnect: typeof platform.adviseReconnect === 'function' ? platform.adviseReconnect.bind(platform) : undefined,
				bumpTopicEpoch: typeof platform.bumpTopicEpoch === 'function' ? platform.bumpTopicEpoch.bind(platform) : undefined,
				diagnostic: typeof platform.diagnostic === 'function' ? platform.diagnostic.bind(platform) : undefined,
				grantPublish: typeof platform.grantPublish === 'function' ? platform.grantPublish.bind(platform) : undefined,
				introspect: typeof platform.introspect === 'function' ? platform.introspect.bind(platform) : undefined,
				isWarmupRequest: typeof platform.isWarmupRequest === 'function' ? platform.isWarmupRequest.bind(platform) : undefined,
				metricsSnapshot: typeof platform.metricsSnapshot === 'function' ? platform.metricsSnapshot.bind(platform) : undefined,
				publishGame: typeof platform.publishGame === 'function' ? platform.publishGame.bind(platform) : undefined,
				publishGrant: typeof platform.publishGrant === 'function' ? platform.publishGrant.bind(platform) : undefined,
				revokePublish: typeof platform.revokePublish === 'function' ? platform.revokePublish.bind(platform) : undefined,
				publishWireBatch: typeof platform.publishWireBatch === 'function'
					? (topic, event, entries, wire, options) => platform.publishWireBatch(topic, event, entries, wire,
						options?.onCommit === undefined ? options : containCommit(options)) : undefined,
				sendWireBatch: typeof platform.sendWireBatch === 'function' ? platform.sendWireBatch.bind(platform) : undefined,
				get assertions() { return platform.assertions; },
				get metrics() { return platform.metrics; },
				setMetrics: platform.setMetrics?.bind(platform),
				get maxPayloadLength() { return platform.maxPayloadLength; },
				bufferedAmount: typeof platform.bufferedAmount === 'function' ? platform.bufferedAmount.bind(platform) : undefined,
				get closedWsAborts() { return platform.closedWsAborts ?? 0; },
				// There when a replay tracker or the platform can answer it.
				topicEpoch: wrapTopicEpoch(platform),
				get [WRAPPED_PLATFORM]() { return platform[WRAPPED_PLATFORM] ?? platform; },
				get [RECEIVED_COALESCED]() { return platform[RECEIVED_COALESCED]; },
				set [RECEIVED_COALESCED](notify) { platform[RECEIVED_COALESCED] = notify; },
				// Framework conventions stashed on the source platform by
				// app init code (e.g. `platform.replay = createReplay(...)`,
				// `platform.redis = ioredisClient`) must survive the wrap so
				// downstream framework auto-routing can discover them on the
				// wrapped seam too. Live getters so post-wrap reassignment
				// propagates.
				get replay() { return platform.replay; },
				get redis() { return platform.redis; },
				get presence() { return platform.presence; },
				get crdt() { return platform.crdt; },
				get smooth() { return platform.smooth; },
				// Clock-fence convention (attachClockFence); live getter so
				// post-wrap attachment propagates.
				get clockFence() { return platform.clockFence; },
				// Cluster-clock convention (attachClusterClock); live getter so
				// post-wrap attachment propagates.
				get clusterClock() { return platform.clusterClock; },
				// The topic-broadcast cluster coordinator; live getter so realtime
				// detects it on the wrapped seam to fan live.push({ topic }) cluster-wide.
				get topicBroadcast() { return platform.topicBroadcast; },
				// The health announcers of the platform this wraps, so a bus
				// activated with this wrapped platform announces with the buses
				// activated with the platform itself.
				get [HEALTH_ANNOUNCERS]() { return announcersOf(platform); },
				// The adapter's scoped helpers, published through this wrap so they
				// relay: each forwards its options, the counters default to 1, and
				// each returns the publish result.
				topic(t) {
					return {
						publish: (event, data, opts) => wrapped.publish(t, event, data, opts),
						created: (data, opts) => wrapped.publish(t, 'created', data, opts),
						updated: (data, opts) => wrapped.publish(t, 'updated', data, opts),
						deleted: (data, opts) => wrapped.publish(t, 'deleted', data, opts),
						set: (value, opts) => wrapped.publish(t, 'set', value, opts),
						increment: (amount = 1, opts) => wrapped.publish(t, 'increment', amount, opts),
						decrement: (amount = 1, opts) => wrapped.publish(t, 'decrement', amount, opts)
					};
				}
			};
			if (tracing) {
				wrapped.publish = publishTraced;
				wrapped.relayCoalesced = relayCoalescedTraced;
				if (wrapped.publishWire) wrapped.publishWire = publishWireTraced;
			}
			passSlots(platform, wrapped);
			return wrapped;
		},
		activate: starting.activate,
		deactivate,
		follow,
		followBatch,
		unfollow,
		localSubjects,
		/**
		 * Cluster-wide subscriber count for a topic. Returns the local
		 * count (`platform.subscribers(topic)`) plus the remote sum from
		 * the wired aggregator's `subscribersOf(topic)`. When no
		 * aggregator is wired, returns the local count only.
		 *
		 * Eventually-consistent within the aggregator's `publishInterval`
		 * for the remote contribution; the local read is always live.
		 *
		 * @param {string} topic
		 * @returns {number}
		 */
		subscribers(topic) {
			const local = activePlatform ? activePlatform.subscribers(topic) | 0 : 0;
			if (!subscribersAggregator) return local;
			// Aggregator's subscribersOf already includes self (via its
			// own `subjects()` callback wired to bus.localSubjects).
			// Trust it as the cluster total.
			return clusterSubscribersOf(topic);
		},
		// subscribe and subscribeBatch follow a shard channel and never decide a
		// topic: they resolve undefined or reject when Redis refuses the
		// follow. Marked as side effects so that exporting them does not make
		// the adapter believe the app took over the topic decision and disarm
		// the server-grant gate for every application topic.
		hooks: markSideEffectHooks({
			async subscribe(ws, logicalTopic, ctx) {
				if (ctx?.authorizationOnly) return;
				const topic = ctx?.wireTopic ?? logicalTopic;
				if (topic.startsWith('__') || closedSockets.has(ws)) return;
				coordinateAck(ctx);
				const held = wsFollows.get(ws)?.get(topic);
				if (held) {
					// The socket counts a topic once; until that count is admitted,
					// this call succeeds or fails with it.
					if (held.pending) await held.pending;
					return;
				}
				// Reserve synchronously before recording the socket entry, so a
				// synchronous refusal (inactive bus, capacity cap, bad shardKey)
				// leaves neither a follow count nor an empty wsFollows entry.
				const generation = subGeneration;
				const channel = reserveTopic(topic);
				let topics = wsFollows.get(ws);
				if (!topics) {
					topics = new Map();
					wsFollows.set(ws, topics);
				}
				/** @type {{ pending: Promise<void> | null }} */
				const owner = { pending: null };
				topics.set(topic, owner);
				if (channel === null) return;
				owner.pending = admitTopic(topic, channel, generation, false);
				try {
					await owner.pending;
					owner.pending = null;
				} catch (err) {
					// Only release our count if close() or unsubscribe() has not
					// already detached this socket's ownership while SSUBSCRIBE was
					// in flight; otherwise a second unfollow would drop another
					// live socket's shard subscription.
					if (wsFollows.get(ws) === topics && topics.get(topic) === owner) {
						topics.delete(topic);
						if (topics.size === 0) wsFollows.delete(ws);
						if (generation === subGeneration) await unfollow(topic);
					}
					throw err;
				}
			},
			async subscribeBatch(ws, topics, ctx) {
				if (ctx?.authorizationOnly || !Array.isArray(topics) || topics.length === 0 || closedSockets.has(ws)) return;
				coordinateAck(ctx);
				const held = wsFollows.get(ws);
				const fresh = new Set();
				/** @type {Set<Promise<void>> | null} */
				let waits = null;
				for (let i = 0; i < topics.length; i++) {
					const topic = ctx?.wireTopics?.[i] ?? topics[i];
					if (typeof topic !== 'string' || topic.startsWith('__')) continue;
					const prior = held?.get(topic);
					if (!prior) fresh.add(topic);
					else if (prior.pending) (waits ??= new Set()).add(prior.pending);
				}
				// Counting does not yield, so the socket records exactly the topics
				// counted before a close or another batch can run. A refused batch
				// throws here with nothing counted and nothing recorded.
				const reservation = fresh.size ? reserveBatch(fresh) : null;
				if (!reservation || reservation.touchedTopics.size === 0) {
					if (waits) await Promise.all(waits);
					return;
				}
				let wsTopics = held;
				if (!wsTopics) {
					wsTopics = new Map();
					wsFollows.set(ws, wsTopics);
				}
				/** @type {{ pending: Promise<void> | null }} */
				const owner = { pending: null };
				for (const topic of reservation.touchedTopics) wsTopics.set(topic, owner);
				owner.pending = admitSocketBatch(ws, wsTopics, owner, reservation, waits);
				await owner.pending;
				owner.pending = null;
			},
			async unsubscribe(ws, topic) {
				const topics = wsFollows.get(ws);
				if (!topics || !topics.has(topic)) return;
				topics.delete(topic);
				if (topics.size === 0) wsFollows.delete(ws);
				await unfollow(topic);
			},
			async close(ws) {
				closedSockets.add(ws);
				const topics = wsFollows.get(ws);
				if (!topics) return;
				wsFollows.delete(ws);
				await releaseTopics(topics.keys(), true);
			}
		}, ['subscribe', 'subscribeBatch'], { observerCheck: true })
	};
	return bus;
}
