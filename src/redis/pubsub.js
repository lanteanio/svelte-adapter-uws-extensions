import { originalReceiptData } from '../shared/receipt-data.js';
import { containBatchCommits, containCommit, deliverAdmittedBatch, hasBatchReceipts, receiptData, receiptWire, relayBatchWithReceipts, reportCommit } from './_publish-receipts.js';
import { createClusterPublisher, publisherStartupCancelled } from './_cluster-publisher.js';
import { keepClientCommandDataOutOfErrors } from '../shared/command-errors.js';
import { operationError } from '../shared/errors.js';
import { registerClusterHealth, redisConnectionState } from '../shared/cluster-dashboard.js';
import { collapseByCoalesceKey } from '../shared/_coalesce-batch.js';
import { RECEIVED_COALESCED, prepareCoalescedEnvelope, stringifyRelayEnvelope, appendRelayTrace } from '../shared/coalesced-envelope.js';
/**
 * Redis pub/sub bus for svelte-adapter-uws.
 *
 * Distributes WebSocket publishes across multiple server instances via Redis.
 * Each instance publishes to Redis AND locally. Incoming Redis messages are
 * forwarded to the local platform.publish() with a flag to prevent re-publishing
 * back to Redis (relay loop prevention).
 *
 * @module svelte-adapter-uws-extensions/redis/pubsub
 */

import { assert } from '../shared/assert.js';
import { randomBytes, now, monotonicNow, setImmediateTimer, setTimer, clearTimer } from '../shared/runtime.js';
import { fallbackRandom, fallbackHlc } from '../shared/platform-fallback.js';
import {
	createRelayQueue,
	DEACTIVATE_GAP_DEADLINE_MS,
	DEADLINE_EXCEEDED,
	joinDeactivations,
	raceDeadline
} from './_relay-queue.js';
import { createRelayCodecs } from './_relay-codec.js';
import { resolvePlatformContract, PLATFORM_ACTIVATION_FAILED } from '../shared/platform-contract.js';
import { createGapNotices, collectApplicationTopics, GAP_EVENT, GAP_MAX_JITTER_MS, GAP_MAX_LOST_TOPICS, GAP_SLICE } from './_gap-notices.js';
import { countedOn, startsOn } from '../shared/late-start.js';
import { createBusValidator } from '../shared/bus-validate.js';
import { createSignalRouting, isSignal } from './_signals.js';
import { isHealthEvent } from '../shared/health-envelope.js';
import { createRelayMetrics } from './_relay-metrics.js';
import { isCluster } from '../shared/cluster.js';
import {
	REDIS_TRACE_ATTRIBUTES,
	carriedTraceContext,
	liveTraceContext,
	runTraceOperation,
	bindTraceContext,
	traceEnabled
} from '../shared/trace-context.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { PACKAGE_SOURCE, emitOperationalEvent, emitRegisteredFailure, formatAwayDuration } from '../shared/diagnostic.js';
import { openSubscriber, closeConnection, SUBSCRIBER_FAILED, SUBSCRIBER_RESTORING, SUBSCRIBER_RESTORED } from '../shared/redis-subscriber.js';
import { guardBreaker } from '../shared/breaker-admission.js';
import { addWsSubscription, WS_SUBSCRIPTIONS } from '../shared/ws-subscriptions.js';
import { MULTI_WORKER_RUNTIME, UNSEQUENCED_DELIVERY, carriedSeq, receivedOptions, relayedLocally, relayedBatchLocally, relayEntry } from '../shared/sequence-authority.js';
import { passSlots } from '../shared/platform-slots.js';
import { WRAPPED_PLATFORM, answerAcks, markReplayPlatform, wrapTopicEpoch } from '../shared/topic-generation.js';
import { defineOptions, option } from '../shared/options.js';
import { attachHealth, announcersOf, isRefetchRequest, HEALTH_ANNOUNCERS, HINT_MAX_HOLD_MS } from '../shared/delivery-hints.js';
import { notify } from '../shared/callbacks.js';

// How an activation's SUBSCRIBE race ended.
const SUBSCRIBED = Symbol('subscribed');
const CANCELLED = Symbol('cancelled');

// The retry of a failed activation backs off between these.
const ACTIVATE_RETRY_MIN_MS = 1000;
const ACTIVATE_RETRY_MAX_MS = 30000;

// What a gap notice of this bus names as its source.
const GAP_SOURCE = 'redis-pubsub';
const MAX_PENDING_RELAY_MS = 5000;

/**
 * @typedef {Object} PubSubBusOptions
 * @property {import('#adapter/platform-contract').PlatformContract} [platformContract] - The receiving adapter's worker capabilities. Defaults to the active adapter's production contract.
 * @property {string} [channel='uws:pubsub'] - Redis channel name for pub/sub messages
 * @property {string | null | false} [systemChannel='__realtime'] - Topic used for auto-emitted `degraded` / `recovered` events on the local platform. Set to `null` or `false` to disable auto-emission.
 * @property {() => void} [onDegraded] - Called once when the breaker leaves the healthy state. Requires a `breaker` to be passed.
 * @property {() => void} [onRecovered] - Called once when the breaker returns to the healthy state. Requires a `breaker` to be passed.
 * @property {number} [maxEnvelopeBytes=1048576] - Bound inbound JSON and outbound relay bytes. Oversized publishBatched calls, and calls the relay queue cannot admit, throw RangeError before delivery; other oversized relays are withheld and reported while local delivery remains intact.
 * @property {boolean} [allowSystemTopics] - By default accept `__signal:<userId>` and this bus's own `systemChannel` from Redis and drop every other `__` topic, so that a foreign publisher on a shared Redis cannot inject `__rpc` or plugin-internal frames. `false` drops signals too, `true` admits every `__` topic.
 */

/**
 * @typedef {Object} PubSubBusHooks
 * @property {(ws: import('#adapter').WebSocket<any>, ctx: { platform: import('#adapter').Platform }) => Promise<void>} open -
 *   Drop-in `hooks.ws.open` that subscribes `ws` to the bus's `systemChannel`
 *   (so `degraded` / `recovered` events reach this connection) and activates
 *   the Redis subscriber. Both calls are idempotent: per-connection subscribe
 *   is a no-op on repeat; activate early-outs after the first call. When
 *   `systemChannel` is `null` or `false`, only the activate step runs.
 *   A failed activation does not reject the hook: it is reported once per
 *   failure streak and retried, and the connection stays open.
 */

/**
 * @typedef {Object} PubSubBus
 * @property {(platform: import('#adapter').Platform) => import('#adapter').Platform} wrap -
 *   Returns a new Platform whose publish() sends to Redis + local.
 *   Use this wrapped platform everywhere you call publish().
 * @property {(platform: import('#adapter').Platform) => Promise<void>} activate -
 *   Start the Redis subscriber. Incoming messages are forwarded to the
 *   original platform.publish(). Call this once at startup (e.g. in your open hook).
 * @property {() => Promise<void>} deactivate -
 *   Stop the Redis subscriber and clean up.
 * @property {PubSubBusHooks} hooks -
 *   Ready-made hooks for `hooks.ws.js`. Destructure `const { open } = bus.hooks`
 *   for a one-line wiring that activates the bus AND puts every connection in
 *   `systemChannel`'s subscriber set so `degraded` / `recovered` events are
 *   delivered.
 */

const validateOptions = defineOptions({
	factory: 'createPubSubBus',
	label: 'pubsub bus',
	types: 'PubSubBusOptions in redis/pubsub.d.ts'
}, {
	// Compared with the string channel ioredis delivers.
	channel: option.string,
	platformContract: option.known,
	// null turns the health events off, so it is not "not set" here.
	systemChannel: option.nullable,
	onDegraded: option.known,
	onRecovered: option.known,
	degradationPolicy: option.known,
	maxEnvelopeBytes: option.known,
	allowSystemTopics: option.boolean,
	breaker: option.collaborator,
	metrics: option.collaborator
});

/**
 * Create a Redis-backed pub/sub bus.
 *
 * @param {import('./index.js').RedisClient | import('./index.js').RedisClusterClient} client
 * @param {PubSubBusOptions} [options]
 * @returns {PubSubBus}
 *
 * @example
 * ```js
 * import { createRedisClient } from 'svelte-adapter-uws-extensions/redis';
 * import { createPubSubBus } from 'svelte-adapter-uws-extensions/redis/pubsub';
 *
 * const redis = createRedisClient({ url: 'redis://localhost:6379' });
 * const bus = createPubSubBus(redis);
 *
 * // Drop-in open hook: activates the bus AND subscribes every connection
 * // to the systemChannel so degraded / recovered events are delivered.
 * export const { open } = bus.hooks;
 *
 * // Use the wrapped platform for publishing:
 * const distributed = bus.wrap(platform);
 * distributed.publish('chat', 'message', { text: 'hello' });
 * ```
 */
export function createPubSubBus(client, options = {}) {
	keepClientCommandDataOutOfErrors(client);
	options = validateOptions(options);
	const receiving = resolvePlatformContract(options.platformContract, 'pubsub bus', ['publish']);
	const channel = options.channel || 'uws:pubsub';
	const instanceId = randomBytes(8).toString('hex');

	const b = options.breaker;
	const m = options.metrics;
	const relayMetrics = createRelayMetrics(m, 'pubsub');
	const mRelayed = m?.counter('pubsub_messages_relayed_total', 'Messages relayed to Redis');
	const mReceived = m?.counter('pubsub_messages_received_total', 'Messages received from Redis');
	const mEchoSuppressed = m?.counter('pubsub_echo_suppressed_total', 'Messages dropped by echo suppression');
	const mBatchRejected = m?.counter('pubsub_batch_rejected_total', 'Batched publishes refused before local or remote delivery', ['reason']);
	const mParseErrors = m?.counter('pubsub_parse_errors_total', 'Malformed envelopes dropped on receive');
	const mBatchSize = m?.histogram('pubsub_relay_batch_size', 'Relay batch size per flush', [],
		[1, 5, 10, 25, 50, 100, 250, 500, 1000]);
	const mDegraded = m?.counter('pubsub_degraded_total', 'Auto-emitted degraded events');
	const mRecovered = m?.counter('pubsub_recovered_total', 'Auto-emitted recovered events');

	const systemChannel = options.systemChannel === undefined ? '__realtime' : options.systemChannel;
	const onDegraded = options.onDegraded;
	const onRecovered = options.onRecovered;
	if (onDegraded !== undefined && typeof onDegraded !== 'function') {
		throw new Error('pubsub bus: onDegraded must be a function');
	}
	if (onRecovered !== undefined && typeof onRecovered !== 'function') {
		throw new Error('pubsub bus: onRecovered must be a function');
	}
	const degradationPolicy = options.degradationPolicy;
	if (degradationPolicy !== undefined && (degradationPolicy === null || typeof degradationPolicy.onDegraded !== 'function' || typeof degradationPolicy.onRecovered !== 'function')) {
		throw new Error('pubsub bus: degradationPolicy must be a createDegradationPolicy() result');
	}
	if (systemChannel && typeof systemChannel !== 'string') {
		throw new Error('pubsub bus: systemChannel must be a string, null, or false');
	}

	const validator = createBusValidator({
		label: 'pubsub bus',
		maxBytes: options.maxEnvelopeBytes,
		allowSystemTopics: options.allowSystemTopics === true,
		allowedSystemTopics: systemChannel ? [systemChannel] : []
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
	// `shared: true` stateless codec relays its logical event over the bus; a
	// receiving instance re-derives the codec from this map and re-runs its own
	// native cohort split locally (the codec object never crosses the bus, only
	// the capability token). Populated by the wrap's registerWireCodec. A
	// stateless codec is handed to the platform contained: a failing encode
	// sends the frame as JSON and is reported (see _relay-codec.js).
	const wireCodecs = createRelayCodecs(attributes => emitRegisteredFailure(EXTENSIONS_ERROR_IDS.PUBSUB_RELAY_CODEC_FAILED, { attributes }));

	/** @type {import('ioredis').Redis | import('ioredis').Cluster | null} */
	let subscriber = null;

	/** @type {boolean} */
	let active = false;
	let stopDashboard = null;
	function startDashboard() {
		if (stopDashboard) return;
		stopDashboard = registerClusterHealth('pubsub', () => ({
			backend: 'redis',
			connection: redisConnectionState(client.redis),
			attached: active,
			subscriber: redisConnectionState(subscriber),
			queue: relayQueue.state.snapshot()
		}));
	}

	// The activation in flight, which overlapping activate() calls share, and
	// the handle deactivate() cancels it with.
	/** @type {Promise<void> | null} */
	let activation = null;
	/** @type {{ cancelled: boolean, cancel: () => void } | null} */
	let attempt = null;

	/** @type {import('#adapter').Platform | null} */
	let activePlatform = null;
	let platformActivationFailing = false;
	// Whether activePlatform has a tracing provider, read once at activate.
	let activeTracing = false;
	let clearIncomingContext = null;

	/** @type {(() => void) | null} */
	let unsubscribeBreaker = null;

	// degraded / recovered and refetch hints go through the announcer this
	// bus shares with every other bus on its platform and systemChannel (see
	// shared/delivery-hints.js), from activate() until deactivate(). The peer
	// request is a plain `recovered` envelope on systemChannel.
	const healthSource = b && typeof b.subscribe === 'function' && systemChannel ? {
		breaker: b,
		policy: degradationPolicy,
		relay: (data) => scheduleRelay(JSON.stringify({ instanceId, topic: systemChannel, event: 'recovered', data, s: false }), 1),
		// An empty batch: peers parse it and deliver nothing.
		probe: () => {
			const publish = redis => redis.publish(channel, JSON.stringify({ instanceId, batch: [] }));
			return clusterPublisher ? clusterPublisher.submit(publish) : publish(client.redis);
		},
		probeCancelled: publisherStartupCancelled,
		gone: () => client.redis.status === 'end',
		detached: () => {
			if (readyListener !== null || typeof client.redis.once !== 'function') return;
			readyListener = reattach;
			client.redis.once('ready', readyListener);
		},
		counters: { degraded: mDegraded, recovered: mRecovered }
	} : null;
	/** @type {ReturnType<typeof attachHealth> | null} */
	let hints = null;
	/** @type {any} */
	let healthPlatform = null;
	function attachTo(platform) {
		if (healthSource === null || (healthPlatform === platform && hints?.live)) return;
		hints?.detach();
		healthPlatform = platform;
		hints = attachHealth(platform, /** @type {string} */ (systemChannel), healthSource);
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

	// From activate() until deactivate(): a failed activation is retried, on a
	// timer that backs off, and at once when the breaker lets a probe through or
	// recovers. One report per failure streak.
	let wanted = false;
	let activateFailing = false;
	// Whether connections could count on this bus when its activation began,
	// and the entry it is listed in while it is up (see late-start.js).
	let counted = false;
	/** @type {import('../shared/late-start.js').Starts | null} */
	let starts = null;
	/** @type {import('../shared/late-start.js').Starts | null} */
	let ranOn = null;
	/** @type {number | null} */
	let subscriberFailedAt = null;
	/** @type {ReturnType<typeof setTimeout> | null} */
	let retryTimer = null;
	let retryDueAt = 0;
	let retryMs = 0;

	function noteSubscriberFailure() {
		if (subscriberFailedAt === null) subscriberFailedAt = monotonicNow();
	}

	function reportSubscriberRecovered(clientsReloaded) {
		if (subscriberFailedAt === null) return;
		const awayMs = Math.max(0, Math.round(monotonicNow() - subscriberFailedAt));
		subscriberFailedAt = null;
		emitOperationalEvent({
			source: PACKAGE_SOURCE,
			component: 'runtime.redis.pubsub',
			event: 'redis.pubsub.subscriber.recovered',
			severity: 'info',
			dataClass: 'operational',
			message: clientsReloaded
				? `The pub/sub bus subscriber connection is back after ${formatAwayDuration(awayMs)}; clients were asked to reload.`
				: `The pub/sub bus subscriber connection is back after ${formatAwayDuration(awayMs)}.`,
			attributes: { awayMs, clientsReloaded }
		});
	}

	// Bounded FIFO relay batching: coalesce Redis publishes within a single
	// event-loop iteration into bounded pipelined round trips. Each envelope
	// tracks its underlying message count so the relayed-messages counter
	// stays accurate when batch envelopes carry many messages each.
	const relayQueue = createRelayQueue({
		submit: flushRelay, metrics: m, prefix: 'pubsub', maxEnvelopeBytes: validator.maxBytes,
		maxPendingMs: MAX_PENDING_RELAY_MS,
		expired: batch => lostEntries(batch, gapNotices.generation),
		dropped: (reason, envelopes, messages) => {
			if (reason === 'queue_full' || reason === 'expired') hints?.lostOutbound();
			relayMetrics?.dropped(reason, envelopes, messages);
		},
		overflow: attributes => emitRegisteredFailure(EXTENSIONS_ERROR_IDS.PUBSUB_RELAY_BURST, { attributes })
	});

	// The application topics this instance's connections hold, each with the
	// number of connections holding it. The platform does not list its topics,
	// so this collects every local connection's subscription-set reference via
	// sendTo() (whose false-returning filter sends nothing) and iterates and
	// deduplicates lazily across GAP_SLICE-bounded timer turns so a round over
	// many connections yields to I/O.
	function* localTopics(platform) {
		if (!receiving.sendTo) return;
		/** @type {Set<string>[]} */
		const sets = [];
		platform.sendTo((userData) => {
			const topics = userData?.[WS_SUBSCRIPTIONS];
			if (topics instanceof Set && topics.size > 0) sets.push(topics);
			return false;
		}, GAP_SOURCE, GAP_EVENT, null);
		if (sets.length === 0) return;
		if (receiving.subscribers) {
			/** @type {Set<string>} */
			const seen = new Set();
			let skipped = 0;
			for (let i = 0; i < sets.length; i++) {
				for (const topic of sets[i]) {
					if (seen.has(topic)) {
						if (++skipped >= GAP_SLICE) { skipped = 0; yield null; }
						continue;
					}
					seen.add(topic);
					if (typeof topic === 'string' && !(topic.charCodeAt(0) === 95 && topic.charCodeAt(1) === 95) && validator.acceptEnvelope(topic, GAP_EVENT)) {
						const count = platform.subscribers(topic) | 0;
						if (count > 0) {
							yield /** @type {[string, number]} */ ([topic, count]);
							continue;
						}
					}
					if (++skipped >= GAP_SLICE) { skipped = 0; yield null; }
				}
			}
			return;
		}
		/** @type {Map<string, number>} */
		const held = new Map();
		let inspected = 0;
		for (let i = 0; i < sets.length; i++) {
			for (const topic of sets[i]) {
				if (++inspected > GAP_SLICE) { inspected = 1; yield null; }
				// Only a topic this bus delivers can have missed a frame.
				if (typeof topic === 'string' && !(topic.charCodeAt(0) === 95 && topic.charCodeAt(1) === 95) && validator.acceptEnvelope(topic, GAP_EVENT)) {
					held.set(topic, (held.get(topic) || 0) + 1);
				}
			}
		}
		yield* held;
	}

	// This bus started after connections had subscribed. They are listed now
	// and their topics read a slice per turn, like a round reads them. More
	// than a round can name are read when it is due.
	function startedLate(starts) {
		const sub = subscriber;
		const topics = localTopics(activePlatform);
		let found = 0;
		function read() {
			// Lost again, or deactivated: the restore or nobody needs it.
			if (subscriber !== sub || !active) return;
			const names = [];
			let done = true;
			try {
				for (let next; !(next = topics.next()).done;) {
					if (next.value === null) { done = false; break; }
					names.push(next.value[0]);
					if (names.length === GAP_SLICE) { done = false; break; }
				}
			} catch { /* a platform that cannot be listed */ }
			if (found + names.length > GAP_MAX_LOST_TOPICS) {
				gapNotices.lostInbound();
				return;
			}
			if (names.length > 0) {
				gapNotices.startedLate(names, starts.waiting);
				if (found === 0) {
					hints?.lostInbound();
					hints?.announce();
				}
				found += names.length;
			}
			if (!done) setImmediateTimer(read);
		}
		read();
	}

	// Gap notices (see _gap-notices.js): the adapter's `__realtime.gap` event
	// on each application topic whose subscribers may have missed frames. A
	// notice for the other instances goes straight to the relay queue: it is
	// not delivered here, and it does not end an oversized streak.
	const gapNotices = createGapNotices({
		source: GAP_SOURCE,
		platform: () => activePlatform,
		localTopics,
		relay: (topic, data, jitterMs) => {
			const msg = JSON.stringify({ instanceId, topic, event: GAP_EVENT, data, s: false, j: jitterMs });
			// Every peer would drop a notice over the envelope bound unread.
			if (!validator.acceptRaw(msg)) return;
			if (!relayQueue.push(msg, 1, undefined, topic)) gapNotices.lostOutbound(topic);
		}
	});
	function lostEntries(batch, submitted) {
		for (let i = 0; i < batch.length; i++) gapNotices.lostOutbound(batch[i].topics, submitted);
	}

	// UTF-8 uses at most three bytes per UTF-16 code unit. Short strings
	// fit without another scan of the common small-message path.
	const safeEnvelopeChars = Math.floor(validator.maxBytes / 3);
	let envelopeOversized = false;
	// `topics` names what the envelope carries, for the gap notice owed when
	// it does not reach Redis: a topic, or the entries of a batch.
	function scheduleRelay(msg, count, topics, checked = false) {
		if (!checked && msg.length > safeEnvelopeChars && !validator.acceptRaw(msg)) {
			relayMetrics?.dropped('envelope_oversized', 1, count);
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
		assert(count >= 1, 'pubsub.relay-batch.count-positive', { count });
		if (relayQueue.push(msg, count, undefined, topics)) return true;
		gapNotices.lostOutbound(topics);
		return false;
	}

	// Relay one envelope from inside a producer operation, carrying its trace
	// context when the encoded result still fits under maxEnvelopeBytes. Every
	// receiving instance enforces that cap before parsing, so an envelope the
	// trace fields push over it would be dropped by every peer; the message
	// goes without them instead. An envelope over the cap on its own is
	// reported and dropped by scheduleRelay.
	let traceOmissionReported = false;
	function relayTraced(env, count, traceContext, dataJson) {
		return relaySerialized(stringifyRelayEnvelope(env, dataJson), count, env.topic, traceContext);
	}
	function relaySerialized(plain, count, topics, traceContext) {
		if (traceContext === null) {
			return scheduleRelay(plain, count, topics);
		}
		const traced = appendRelayTrace(plain, traceContext);
		if (validator.acceptRaw(traced)) {
			return scheduleRelay(traced, count, topics);
		}
		if (!traceOmissionReported && validator.acceptRaw(plain)) {
			traceOmissionReported = true;
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.PUBSUB_TRACE_OMITTED, {
				attributes: { maxEnvelopeBytes: validator.maxBytes }
			});
		}
		return scheduleRelay(plain, count, topics);
	}

	// Only a bus with a breaker publishes degraded / recovered, so only there
	// does a refused systemChannel subscription lose health events.
	const announcesHealth = !!(b && typeof b.subscribe === 'function');
	// The topic of a peer's refetch request this bus answers itself, if any.
	const hintChannel = healthSource ? systemChannel : null;
	let systemChannelRefusalReported = false;
	function reportSystemChannelFailure() {
		if (!announcesHealth || systemChannelRefusalReported) return;
		systemChannelRefusalReported = true;
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.PUBSUB_SYSTEM_CHANNEL_REFUSED, {
			attributes: { reason: 'INTERNAL_ERROR' }
		});
	}

	function acceptInboundEnvelope({ topic, event, data, processId: origin }) {
		const signal = !validator.acceptEnvelope(topic, event);
		if (signal ? !isSignal(topic, event) : (topic === '__realtime' || topic === systemChannel) && !isHealthEvent(event, data)) {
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
		if (!(topic === '__realtime' || topic === systemChannel) || !isRefetchRequest({ event, data })) return true;
		if (hintChannel !== null && topic === hintChannel) {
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
	function deliverEnvelope(parsed, platform) {
		// Coalesced relay: re-coalesce the latest value onto this
		// instance's local subscribers (latest-value-wins per ws+key),
		// mirroring the publishing instance's sendCoalesced fan-out. Must
		// precede the batch/single branches - a plain publish would
		// broadcast and defeat the per-key coalesce.
		if (parsed.coalesced === true) {
			if (!acceptInboundEnvelope(parsed)) return;
			if (!admitInboundRefetch(parsed.topic, parsed.event, parsed.data)) return;
			mReceived?.inc();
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
		// relay: false prevents the adapter from IPC-relaying to
		// sibling workers, since each worker has its own Redis
		// subscriber already receiving this envelope.
		// Shared binary fan-out relay: a stateless `shared: true` codec
		// published on another instance. Re-derive the codec by capability
		// and re-run publishWire locally so THIS instance does its own
		// native cohort split (its own server-wide wire-id, its own
		// subscribers); relay: false stops a re-relay loop. Falls back to a
		// plain JSON publish when the codec is not registered here (a
		// pure-subscriber instance that never registered it) - still a
		// correct delivery. Precedes the batch/single branches.
		if (parsed.wire === true) {
			if (typeof parsed.capability !== 'string') {
				mParseErrors?.inc();
				return;
			}
			if (!acceptInboundEnvelope(parsed)) return;
			if (!admitInboundRefetch(parsed.topic, parsed.event, parsed.data)) return;
			mReceived?.inc();
			const codec = wireCodecs.codecs.get(parsed.capability);
			if (codec && (receiving.publishWire || receiving.receive === 'deliverReceived')) {
				wireCodecs.receiving(platform, parsed.topic);
				const opts = receivedOptions(parsed.s, undefined, parsed.compress === true ? true : undefined, parsed.epoch);
				if (opts.epoch !== undefined) markReplayPlatform(platform);
				if (receiving.receive === 'deliverReceived') platform.deliverReceived(parsed.topic, parsed.event, parsed.data, { ...opts, wire: codec });
				else platform.publishWire(parsed.topic, parsed.event, parsed.data, codec, opts);
			} else {
				const opts = receivedOptions(parsed.s, undefined, parsed.compress === true, parsed.epoch);
				if (opts.epoch !== undefined) markReplayPlatform(platform);
				platform[receiving.receive](parsed.topic, parsed.event, parsed.data, opts);
			}
			return;
		}
		if (Array.isArray(parsed.batch)) {
			const local = [];
			for (let i = 0; i < parsed.batch.length; i++) {
				const m = parsed.batch[i];
				if (!acceptInboundEnvelope(m ?? {})) continue;
				if (!admitInboundRefetch(m.topic, m.event, m.data)) continue;
				local.push({
					topic: m.topic,
					event: m.event,
					data: m.data,
					options: receivedOptions(m.s, m.j, parsed.compress === true ? true : undefined, m.epoch)
				});
			}
			if (local.length === 0) return;
			for (let i = 0; i < local.length; i++) {
				if (local[i].options?.epoch !== undefined) { markReplayPlatform(platform); break; }
			}
			mReceived?.inc(local.length);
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
			if (!acceptInboundEnvelope(parsed)) return;
			if (!admitInboundRefetch(parsed.topic, parsed.event, parsed.data)) return;
			mReceived?.inc();
			// A peer bus's gap notice: the topic is owed a notice here, which
			// goes out in this instance's next round, merged with every other
			// report for it. Any other event of that name is delivered as is.
			if (parsed.event === GAP_EVENT && gapNotices.isPeerNotice(parsed)) {
				gapNotices.peerLost(parsed.topic);
				return;
			}
			// Re-apply the de-herd window (carried as `j`) and the origin's seq
			// choice (carried as `s`) so this node's subscribers stagger AND dedup
			// against the origin's seq space; `relay: false` stops the re-relay.
			const opts = receivedOptions(parsed.s, parsed.j, parsed.compress, parsed.epoch);
			if (opts.epoch !== undefined) markReplayPlatform(platform);
			platform[receiving.receive](parsed.topic, parsed.event, parsed.data, opts);
		}
	}

	function deliverTraced(parsed, platform) {
		const parent = carriedTraceContext(parsed);
		// Clear the subscriber's inherited context, including async descendants
		// of delivery, when no remote parent was carried.
		if (parent === null) return clearIncomingContext(() => deliverEnvelope(parsed, platform));
		runTraceOperation(platform, 'redis.pubsub.receive', 'consumer', parent, REDIS_TRACE_ATTRIBUTES,
			() => deliverEnvelope(parsed, platform));
	}

	// The traced publish's envelope; the untraced publish builds the same
	// fields inline (see wrap().publish for why each optional one is there).
	function singleEnvelope(topic, event, data, options) {
		const env = { instanceId, topic, event, data };
		if (options && typeof options.jitterMs === 'number' && options.jitterMs > 0) {
			/** @type {any} */ (env).j = options.jitterMs;
		}
		const s = options ? carriedSeq(options.seq) : undefined;
		if (s !== undefined) /** @type {any} */ (env).s = s;
		if (s !== false && options?.epoch != null) /** @type {any} */ (env).epoch = options.epoch;
		if (typeof options?.compress === 'boolean') /** @type {any} */ (env).compress = options.compress;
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
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.PUBSUB_TRACE_OMITTED, {
					attributes: { maxEnvelopeBytes: validator.maxBytes }
				});
			}
			return plain;
		}
		mBatchRejected?.inc({ reason: 'oversized' });
		throw operationError('RELAY_ENVELOPE_TOO_LARGE', 'pubsub bus: batched relay envelope exceeds maxEnvelopeBytes', RangeError);
	}

	// Refuse a full queue before delivering any part of the call locally.
	function admitBatch(msg, count, entries) {
		const entry = relayQueue.admitOne(msg, count, undefined, entries.map(message => message.topic));
		if (entry === null) {
			mBatchRejected?.inc({ reason: 'queue_full' });
			throw operationError('RELAY_QUEUE_FULL', 'pubsub bus: relay queue is full; the batched publish was not delivered', RangeError);
		}
		envelopeOversized = false;
		return entry;
	}

	function prepareBatch(batch, options, traceContext = null) {
		const plain = encodeBatch(batchEnvelope(batch, options));
		const msg = traceContext === null ? plain : appendRelayTrace(plain, traceContext);
		if (msg.length <= safeEnvelopeChars || validator.acceptRaw(msg)) return msg;
		return oversizedBatch(traceContext === null ? null : plain);
	}

	function wireEnvelope(topic, event, data, wire, options) {
		const env = { instanceId, wire: true, capability: wire.capability, topic, event, data };
		if (options && options.compress === true) /** @type {any} */ (env).compress = true;
		const s = options ? carriedSeq(options.seq) : undefined;
		if (s !== undefined) /** @type {any} */ (env).s = s;
		if (s !== false && options?.epoch != null) /** @type {any} */ (env).epoch = options.epoch;
		return signals.stamps ? signals.stamp(env, processId) : env;
	}

	function relayableBatch(messages) {
		const relayable = [];
		for (let i = 0; i < messages.length; i++) {
			const m = messages[i];
			if (!m) return null;
			if (!m.options || m.options.relay !== false) {
				relayable.push(relayedEntry(m));
			}
		}
		return relayable;
	}

	const clusterPublisher = isCluster(client.redis) ? createClusterPublisher(client.redis, MAX_PENDING_RELAY_MS) : null;

	async function drainPubSubChunk(redis, chunk, remainingMs, lostTopics) {
		let totalMessages = 0;
		for (let i = 0; i < chunk.length; i++) totalMessages += chunk[i].count;
		let release;
		try { release = guardBreaker(b); } catch {
			relayMetrics?.dropped('breaker_open', chunk.length, totalMessages);
			for (let i = 0; i < chunk.length; i++) collectApplicationTopics(chunk[i].topics, lostTopics);
			return false;
		}
		const onSuccess = () => { try { b?.success(); } catch { /* best-effort on deactivation */ } };
		const onFailure = (err) => { try { b?.failure(err); } catch { /* best-effort on deactivation */ } };
		const started = relayMetrics?.start();
		if (chunk.length === 1) {
			let sending;
			try { sending = redis.publish(channel, chunk[0].msg); }
			catch (err) {
				relayMetrics?.settled(started, 1, 1, totalMessages);
				onFailure(err);
				collectApplicationTopics(chunk[0].topics, lostTopics);
				return false;
			}
			try {
				const res = await raceDeadline(sending, remainingMs);
				if (res === DEADLINE_EXCEEDED) {
					release();
					relayMetrics?.dropped('deactivated', 1, totalMessages);
					collectApplicationTopics(chunk[0].topics, lostTopics);
					return DEADLINE_EXCEEDED;
				}
				mBatchSize?.observe(1);
				mRelayed?.inc(totalMessages);
				relayMetrics?.settled(started, 1, 0, 0);
				onSuccess();
				return true;
			} catch (err) {
				relayMetrics?.settled(started, 1, 1, totalMessages);
				onFailure(err);
				collectApplicationTopics(chunk[0].topics, lostTopics);
				return false;
			}
		}
		let sending;
		try {
			const pipe = redis.pipeline();
			for (let i = 0; i < chunk.length; i++) pipe.publish(channel, chunk[i].msg);
			sending = pipe.exec();
		} catch (err) {
			relayMetrics?.settled(started, chunk.length, chunk.length, totalMessages);
			onFailure(err);
			for (let i = 0; i < chunk.length; i++) collectApplicationTopics(chunk[i].topics, lostTopics);
			return false;
		}
		try {
			const results = await raceDeadline(sending, remainingMs);
			if (results === DEADLINE_EXCEEDED) {
				release();
				relayMetrics?.dropped('deactivated', chunk.length, totalMessages);
				for (let i = 0; i < chunk.length; i++) collectApplicationTopics(chunk[i].topics, lostTopics);
				return DEADLINE_EXCEEDED;
			}
			mBatchSize?.observe(chunk.length);
			let relayed = 0, failedEnvelopes = 0;
			let err = null;
			for (let i = 0; i < chunk.length; i++) {
				const reply = results?.[i];
				if (Array.isArray(reply) && reply.length === 2 && reply[0] === null) relayed += chunk[i].count;
				else {
					err ??= reply?.[0] ?? operationError('REDIS_PIPELINE_INCOMPLETE', 'incomplete pipeline reply');
					failedEnvelopes++;
					collectApplicationTopics(chunk[i].topics, lostTopics);
				}
			}
			if (relayed > 0) mRelayed?.inc(relayed);
			relayMetrics?.settled(started, chunk.length, failedEnvelopes, totalMessages - relayed);
			if (failedEnvelopes > 0) { onFailure(err); return false; }
			onSuccess();
			return true;
		} catch (err) {
			relayMetrics?.settled(started, chunk.length, chunk.length, totalMessages);
			onFailure(err);
			for (let i = 0; i < chunk.length; i++) collectApplicationTopics(chunk[i].topics, lostTopics);
			return false;
		}
	}

	async function flushFinalGapNotices(redis, topics, data, jitterMs, deadlineMs) {
		const msgs = [];
		for (let i = 0; i < topics.length; i++) {
			const msg = JSON.stringify({ instanceId, topic: topics[i], event: GAP_EVENT, data, s: false, j: jitterMs });
			if (validator.acceptRaw(msg)) msgs.push(msg);
		}
		if (msgs.length === 0) return;
		const deadline = monotonicNow() + deadlineMs;
		for (let offset = 0; offset < msgs.length; offset += 256) {
			const remaining = deadline - monotonicNow();
			if (remaining <= 0) return;
			const slice = msgs.slice(offset, offset + 256);
			let release;
			try { release = guardBreaker(b); } catch { return; }
			let sending;
			try {
				if (slice.length === 1) {
					sending = redis.publish(channel, slice[0]);
				} else {
					const pipe = redis.pipeline();
					for (let i = 0; i < slice.length; i++) pipe.publish(channel, slice[i]);
					sending = pipe.exec();
				}
			} catch (err) {
				try { b?.failure(err); } catch { /* best-effort on deactivation */ }
				return;
			}
			try {
				const res = await raceDeadline(sending, remaining);
				if (res === DEADLINE_EXCEEDED) { release(); return; }
				if (slice.length > 1) {
					let err = null;
					for (let i = 0; i < slice.length; i++) {
						const reply = res?.[i];
						if (!Array.isArray(reply) || reply.length !== 2 || reply[0] !== null) {
							err = reply?.[0] ?? operationError('REDIS_PIPELINE_INCOMPLETE', 'incomplete pipeline reply');
							break;
						}
					}
					if (err) { try { b?.failure(err); } catch { /* best-effort */ } return; }
				}
				try { b?.success(); } catch { /* best-effort */ }
			} catch (err) {
				try { b?.failure(err); } catch { /* best-effort */ }
				return;
			}
		}
	}

	function flushRelay(batch) {
		const submitted = gapNotices.generation;
		let totalMessages = 0;
		for (let i = 0; i < batch.length; i++) totalMessages += batch[i].count;
		let release;
		try { release = guardBreaker(b); } catch {
			if (submitted === gapNotices.generation) hints?.lostOutbound();
			relayMetrics?.dropped('breaker_open', batch.length, totalMessages);
			lostEntries(batch, submitted);
			return;
		}
		const allBatchTopics = () => {
			const out = new Set();
			for (let i = 0; i < batch.length; i++) collectApplicationTopics(batch[i].topics, out);
			return [...out];
		};
		const started = relayMetrics?.start();
		const failed = (err) => {
			if (publisherStartupCancelled(err)) {
				release();
				relayMetrics?.dropped('deactivated', batch.length, totalMessages);
				return allBatchTopics();
			}
			if (submitted === gapNotices.generation) hints?.lostOutbound();
			relayMetrics?.settled(started, batch.length, batch.length, totalMessages);
			b?.failure(err);
			lostEntries(batch, submitted);
			return allBatchTopics();
		};
		const publish = redis => {
			if (batch.length === 1) {
				return redis.publish(channel, batch[0].msg).then(() => {
					mBatchSize?.observe(1);
					mRelayed?.inc(totalMessages);
					relayMetrics?.settled(started, 1, 0, 0);
					b?.success();
					relayedOk(submitted);
					return null;
				});
			}
			const pipe = redis.pipeline();
			for (let i = 0; i < batch.length; i++) pipe.publish(channel, batch[i].msg);
			return pipe.exec().then((results) => {
				mBatchSize?.observe(batch.length);
				let relayed = 0, failedEnvelopes = 0;
				let err = null;
				const failedTopics = new Set();
				for (let i = 0; i < batch.length; i++) {
					const reply = results?.[i];
					if (Array.isArray(reply) && reply.length === 2 && reply[0] === null) relayed += batch[i].count;
					else {
						err ??= reply?.[0] ?? operationError('REDIS_PIPELINE_INCOMPLETE', 'incomplete pipeline reply');
						failedEnvelopes++;
						gapNotices.lostOutbound(batch[i].topics, submitted);
						collectApplicationTopics(batch[i].topics, failedTopics);
					}
				}
				if (relayed > 0) mRelayed?.inc(relayed);
				relayMetrics?.settled(started, batch.length, failedEnvelopes, totalMessages - relayed);
				if (failedEnvelopes > 0) {
					if (submitted === gapNotices.generation) hints?.lostOutbound();
					b?.failure(err);
					return [...failedTopics];
				}
				b?.success();
				relayedOk(submitted);
				return null;
			});
		};
		try {
			const sending = clusterPublisher ? clusterPublisher.submit(publish, batch[0].enqueued) : publish(client.redis);
			return sending.catch(failed);
		} catch (err) { return failed(err); }
	}

	// Runs the server-side callbacks from activate() until deactivate(), and
	// lets a failed activation try again once the breaker admits a probe.
	function breakerChanged(from, to) {
		if (!active && to !== 'broken') scheduleRetry(0);
		if (from === 'healthy' && to !== 'healthy') {
			if (onDegraded) notify(onDegraded);
		} else if (from !== 'healthy' && to === 'healthy') {
			if (onRecovered) notify(onRecovered);
		}
	}

	// One message on the subscriber `sub`.
	function receive(sub, ch, message) {
		// A replaced subscriber can still receive until it closes.
		if (subscriber !== sub || ch !== channel) return;
		// Pre-parse size guard. A bus subscriber that JSON.parses an
		// arbitrarily large attacker payload pays parsing CPU + V8
		// heap before any further validation can fire.
		if (!validator.acceptRaw(message)) {
			mParseErrors?.inc();
			return;
		}
		try {
			const parsed = JSON.parse(message);
			// An envelope without a string instanceId cannot be echo-checked
			// or delivered. It is input from a shared transport, not a broken
			// invariant of this package, so it is counted and dropped like any
			// other malformed envelope: a line per message would let anyone who
			// can publish on the channel flood the log.
			if (!(typeof parsed === 'object' && parsed !== null && typeof parsed.instanceId === 'string')) {
				mParseErrors?.inc();
				return;
			}
			// Skip messages from this instance (echo suppression).
			// One check per envelope; batched envelopes carry one
			// instanceId for the whole batch.
			if (parsed.instanceId === instanceId || (typeof parsed.processId === 'string' && parsed.processId === activePlatform?.processId)) {
				mEchoSuppressed?.inc();
				return;
			}
			if ((parsed.topic === '__realtime' || parsed.topic === systemChannel) && !isHealthEvent(parsed.event, parsed.data)) {
				mParseErrors?.inc();
				return;
			}
			// A peer's refetch request is not forwarded as it came on a bus with
			// a breaker: that breaker decides whether its clients hear it now,
			// they must not read a peer's recovery as this instance's, and
			// requests from several peers merge into one frame.
			if (hintChannel !== null && parsed.topic === hintChannel && isRefetchRequest(parsed)) {
				hints?.peerLost();
				return;
			}
			// Local delivery runs no application code, so a carried trace
			// context only matters to a tracing provider: with one, delivery is
			// a consumer operation parented on the producer's context; without
			// one the trace fields are ignored and nothing is allocated for them.
			// The whole envelope goes to the platform active when it arrived: a
			// local publish may deactivate and reactivate the bus mid-envelope.
			// The empty batch a peer's breaker probe sends delivers nothing,
			// so it opens no consumer operation.
			if (activeTracing) {
				if (!(Array.isArray(parsed.batch) && parsed.batch.length === 0)) deliverTraced(parsed, activePlatform);
			}
			else deliverEnvelope(parsed, activePlatform);
		} catch {
			// Malformed envelope; counted so a stream of bad messages
			// is observable instead of silently swallowed.
			mParseErrors?.inc();
		}
	}

	// One activation: subscribe a fresh subscriber connection. A failure is
	// reported once per failure streak and retried until deactivate().
	// deactivate() cancels one in flight: it closes the connection at once,
	// and the attempt settles on that signal, since a SUBSCRIBE that waits in
	// the offline queue of a connection closed between two reconnect attempts
	// never settles. The breaker hears exactly one outcome for each admission:
	// the SUBSCRIBE's when it settled first, otherwise the admission is given
	// back without a verdict.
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
			if (b && typeof b.subscribe === 'function' && !unsubscribeBreaker) {
				unsubscribeBreaker = b.subscribe(breakerChanged);
			}
			release = guardBreaker(b);
		} catch (err) {
			if (attempt === self) attempt = null;
			activationFailed(err);
			throw err;
		}

		let sub;
		try {
			sub = openSubscriber(client, 'pubsub');
		} catch (err) {
			// Nothing reached Redis, so the admission goes back without a verdict.
			release();
			if (attempt === self) attempt = null;
			activationFailed(err);
			throw err;
		}
		subscriber = sub;
		sub.on('error', (err) => {
			if (subscriber !== sub) return;
			noteSubscriberFailure();
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.PUBSUB_SUBSCRIBER, { error: err });
		});
		sub.on('message', (ch, message) => receive(sub, ch, message));
		sub.on('end', () => subscriberEnded(sub));
		// A reconnect drops the subscription without an 'end': whatever peers
		// published until the channel is restored never arrives.
		sub.on(SUBSCRIBER_FAILED, () => {
			if (subscriber !== sub) return;
			noteSubscriberFailure();
		});
		sub.on(SUBSCRIBER_RESTORING, () => {
			if (subscriber !== sub) return;
			hints?.restoreStarted();
			gapNotices.restoreStarted();
		});
		sub.on(SUBSCRIBER_RESTORED, () => {
			if (subscriber !== sub) return;
			hints?.restoreEnded();
			gapNotices.restoreEnded();
			reportSubscriberRecovered(true);
		});

		let outcome;
		try {
			outcome = await Promise.race([sub.subscribe(channel).then(() => SUBSCRIBED), cancelled]);
			if (!self.cancelled && typeof sub.status === 'string' && sub.status !== 'ready') {
				throw operationError('REDIS_CONNECTION_CLOSED', 'pubsub bus: subscriber disconnected during activation');
			}
		} catch (err) {
			b?.failure(err);
			if (self.cancelled) throw deactivatedError();
			attempt = null;
			activation = null;
			if (subscriber === sub) subscriber = null;
			closeConnection(sub);
			activationFailed(err);
			throw err;
		}
		if (self.cancelled) {
			if (outcome === SUBSCRIBED) b?.success();
			else release();
			throw deactivatedError();
		}
		// Settle the shared state before the breaker runs its listeners,
		// which may call activate() or deactivate() synchronously.
		attempt = null;
		active = true;
		activation = null;
		// Connections served while activation kept failing, or while no
		// subscriber held the channel after one ended, missed what peers
		// published meanwhile.
		const wasFailing = activateFailing;
		if (wasFailing) {
			hints?.lostInbound();
			hints?.restoreEnded();
			gapNotices.lostInbound();
			gapNotices.restoreEnded();
		} else {
			// So did connections that subscribed before a bus they count on
			// started. Whoever subscribes from now on missed nothing.
			if (counted) startedLate(starts ?? startsOn(activePlatform, 'pubsub'));
		}
		if (starts === null) {
			starts = ranOn = startsOn(activePlatform, 'pubsub');
			starts.up++;
		}
		activateFailing = false;
		stopRetry();
		retryMs = 0;
		b?.success();
		// The breaker's `recovered` frame carries the hint if it recovered here.
		hints?.announce();
		reportSubscriberRecovered(wasFailing);
	}

	function deactivatedError() {
		return operationError('BUS_DEACTIVATED', 'pubsub bus: deactivated during activation');
	}

	// The active subscriber ended for good: its retry strategy gave up, or
	// something closed it. ioredis does not reconnect it, so the bus is no
	// longer active and activates again on the retry timer, with a fresh
	// connection. Until one holds the channel, nothing peers publish arrives,
	// and no refetch is announced; the activation that succeeds asks for one.
	// An end during an activation is that activation's failure.
	function subscriberEnded(sub) {
		if (subscriber !== sub || !active) return;
		subscriber = null;
		active = false;
		hints?.restoreStarted();
		gapNotices.restoreStarted();
		if (!activateFailing) {
			activateFailing = true;
			noteSubscriberFailure();
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.PUBSUB_SUBSCRIBER_ENDED);
		}
		retryMs = retryMs === 0 ? ACTIVATE_RETRY_MIN_MS : Math.min(retryMs * 2, ACTIVATE_RETRY_MAX_MS);
		scheduleRetry(retryMs);
	}

	// Start an activation that overlapping activate() calls share.
	function beginActivation() {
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

	function activationFailed(err) {
		noteSubscriberFailure();
		if (!activateFailing) {
			activateFailing = true;
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.PUBSUB_SUBSCRIBE, { error: err });
		}
		retryMs = retryMs === 0 ? ACTIVATE_RETRY_MIN_MS : Math.min(retryMs * 2, ACTIVATE_RETRY_MAX_MS);
		scheduleRetry(retryMs);
	}

	// Activate again after `delayMs`, unless the bus is active, activating or
	// no longer wanted by then. A sooner request replaces a later one.
	function scheduleRetry(delayMs) {
		if (!wanted) return;
		const dueAt = monotonicNow() + delayMs;
		if (retryTimer !== null) {
			if (dueAt >= retryDueAt) return;
			clearTimer(retryTimer);
		}
		retryDueAt = dueAt;
		retryTimer = setTimer(() => {
			retryTimer = null;
			if (!wanted || active || activation || !activePlatform) return;
			// Reported and rescheduled by the activation itself.
			beginActivation().catch(() => {});
		}, delayMs);
		if (retryTimer.unref) retryTimer.unref();
	}

	function stopRetry() {
		if (retryTimer !== null) {
			clearTimer(retryTimer);
			retryTimer = null;
		}
	}

	const bus = {
		resolvePublishData: originalReceiptData,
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
			const traced = (fn) => runTraceOperation(platform, 'redis.pubsub.publish', 'producer',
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
				delivery.onCommit = receipt => {
					queued = serialized === undefined
						? relayTraced(envelope, 1, traceContext)
						: relaySerialized(serialized, 1, topic, traceContext);
					reportCommit(report, receipt);
				};
				const result = wire
					? platform.publishWire(topic, event, capturedData, capturedData === data ? wire : receiptWire(wire), delivery)
					: platform.publish(topic, event, capturedData, delivery);
				return !wire && queued && (MULTI_WORKER_RUNTIME || event === GAP_EVENT) ? true : result;
			}
			const publishTraced = (topic, event, data, options) => {
				if (options?.epoch != null) markReplayPlatform(platform);
				if (options && options.relay === false) return platform.publish(topic, event, data, options.onCommit === undefined ? options : containCommit(options));
				return traced((traceContext) => {
					if (receiving.commitReceipts && typeof options?.onCommit === 'function') {
						return publishWithReceipt(topic, event, data, null, options, traceContext);
					}
					const result = platform.publish(topic, event, data, relayedLocally(options, MULTI_WORKER_RUNTIME && reachesSiblings(topic, event)));
					const scheduled = relayTraced(singleEnvelope(topic, event, data, options), 1, traceContext);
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
			const markBatchEpochs = (messages) => {
				if (!Array.isArray(messages)) return;
				for (let i = 0; i < messages.length; i++) {
					if (messages[i]?.options?.epoch != null) { markReplayPlatform(platform); return; }
				}
			};
			const batchTraced = (messages, options) => {
				markBatchEpochs(messages);
				return !relaysAny(messages) ? platform.batch(containBatchCommits(messages), containCommit(options)) : traced((traceContext) => {
					if (receiving.commitReceipts && hasBatchReceipts(messages, options)) {
						return relayBatchWithReceipts(platform, messages, options, entryReachesSiblings,
							m => relayTraced(singleEnvelope(m.topic, m.event, m.data, m.options), 1, traceContext));
					}
					const results = platform.batch(relayedBatchLocally(messages, entryReachesSiblings), options);
					for (let i = 0; i < messages.length; i++) {
						const m = messages[i];
						if (!m.options || m.options.relay !== false) {
							relayTraced(singleEnvelope(m.topic, m.event, m.data, m.options), 1, traceContext);
						}
					}
					return results;
				});
			};
			const publishBatchedTraced = (messages, options) => {
				if (!Array.isArray(messages)) return;
				if (messages.length === 0) return;
				markBatchEpochs(messages);
				messages = collapseByCoalesceKey(messages);
				if (!relaysAny(messages)) { platform.publishBatched(containBatchCommits(messages), containCommit(options)); return; }
				traced((traceContext) => {
					const relayable = relayableBatch(messages);
					if (relayable === null) return platform.publishBatched(messages, options);
					if (relayable.length === 0) return platform.publishBatched(relayedBatchLocally(messages, entryReachesSiblings), options);
					const msg = prepareBatch(relayable, options, traceContext);
					const local = relayedBatchLocally(messages, entryReachesSiblings);
					const admitted = admitBatch(msg, relayable.length, relayable);
					if (receiving.commitReceipts && hasBatchReceipts(messages, options)) {
						return deliverAdmittedBatch(platform, local, options, () => relayQueue.withdraw(admitted, 1));
					}
					try { platform.publishBatched(local, options); }
					catch (err) { relayQueue.withdraw(admitted, 1); throw err; }
				});
			};
			const relayCoalescedTraced = (topic, event, data, coalesceKey) => {
				const prepared = prepareCoalescedEnvelope(instanceId, topic, event, data, coalesceKey);
				return traced((traceContext) => relayTraced(prepared.env, 1, traceContext, prepared.json));
			};
			const publishWireTraced = (topic, event, data, wire, options) => {
				if (options?.epoch != null) markReplayPlatform(platform);
				if (!(wire && wire.shared === true && (!options || options.relay !== false))) {
					if (options?.onCommit !== undefined) options = containCommit(options);
					return platform.publishWire(topic, event, data, wire, options);
				}
				return traced((traceContext) => {
					if (receiving.commitReceipts && typeof options?.onCommit === 'function') {
						return publishWithReceipt(topic, event, data, wire, options, traceContext);
					}
					// Serialized before the local call, as in publishWithReceipt.
					const serialized = stringifyRelayEnvelope(wireEnvelope(topic, event, data, wire, options));
					const result = platform.publishWire(topic, event, data, wire, relayedLocally(options, MULTI_WORKER_RUNTIME && reachesSiblings(topic, event)));
					relaySerialized(serialized, 1, topic, traceContext);
					return result;
				});
			};
			// Per-event loop. Mirrors `platform.batch` semantics: N submitted
			// messages produce N wire frames per subscriber. Use
			// `publishBatched` instead when you want one wire frame per
			// subscriber per call.
			const batchUntraced = (messages, options) => {
				markBatchEpochs(messages);
				if (receiving.commitReceipts && hasBatchReceipts(messages, options)) {
					return relayBatchWithReceipts(platform, messages, options, entryReachesSiblings,
						m => scheduleRelay(stringifyRelayEnvelope(singleEnvelope(m.topic, m.event, m.data, m.options)), 1, m.topic));
				}
				const results = platform.batch(relayedBatchLocally(messages, entryReachesSiblings), options);
				for (let i = 0; i < messages.length; i++) {
					const m = messages[i];
					if (!m.options || m.options.relay !== false) {
						scheduleRelay(stringifyRelayEnvelope(singleEnvelope(m.topic, m.event, m.data, m.options)), 1, m.topic);
					}
				}
				return results;
			};
			// Wire-batched publish. One Redis envelope per call carries the
			// whole list; receivers fan out via local `platform.publishBatched`
			// for one wire frame per subscriber. Empty arrays no-op.
			const publishBatchedUntraced = (messages, options) => {
				if (!Array.isArray(messages)) return;
				if (messages.length === 0) return;
				markBatchEpochs(messages);
				messages = collapseByCoalesceKey(messages);
				const relayable = new Array(messages.length);
				let count = 0;
				for (let i = 0; i < messages.length; i++) {
					const m = messages[i];
					if (!m) return platform.publishBatched(messages, options);
					if (!m.options || m.options.relay !== false) relayable[count++] = relayedEntry(m);
				}
				if (count === 0) return platform.publishBatched(containBatchCommits(messages), containCommit(options));
				if (count !== messages.length) relayable.length = count;
				const env = batchEnvelope(relayable, options);
				const msg = encodeBatch(env);
				if (msg.length > safeEnvelopeChars && !validator.acceptRaw(msg)) oversizedBatch(null);
				const local = relayedBatchLocally(messages, entryReachesSiblings);
				const admitted = admitBatch(msg, relayable.length, relayable);
				if (receiving.commitReceipts && hasBatchReceipts(messages, options)) {
					return deliverAdmittedBatch(platform, local, options, () => relayQueue.withdraw(admitted, 1));
				}
				try { platform.publishBatched(local, options); }
				catch (err) { relayQueue.withdraw(admitted, 1); throw err; }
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
				publish(topic, event, data, options) {
					if (options?.epoch != null) markReplayPlatform(platform);
					if (options && options.relay === false) return platform.publish(topic, event, data, options.onCommit === undefined ? options : containCommit(options));
					// The bus is this publish's fan-out to every other worker and
					// instance, so a multi-worker adapter's in-process relay stays off.
					if (receiving.commitReceipts && typeof options?.onCommit === 'function') {
						return publishWithReceipt(topic, event, data, null, options, null);
					}
					const result = platform.publish(topic, event, data, relayedLocally(options, MULTI_WORKER_RUNTIME && reachesSiblings(topic, event)));

					// Carry the de-herd window across the cluster so subscribers on
					// OTHER nodes also stagger; the receiving worker re-stamps `j` on
					// its local frame. Omitted when absent so the relay wire is
					// byte-identical for the common (non-jittered) publish.
					const env = { instanceId, topic, event, data };
					if (options && typeof options.jitterMs === 'number' && options.jitterMs > 0) {
						/** @type {any} */ (env).j = options.jitterMs;
					}
					// Carry the seq choice across the cluster: an authoritative number
					// so a subscriber on ANOTHER node dedups against the SAME seq space
					// (the replay buffer's) instead of a fresh local counter, which would
					// read as cross-instance non-monotonic on resume; `false` so a frame
					// published without a seq goes out without one there too. Omitted for
					// the common counter-stamped publish (byte-identical relay wire).
					const s = options ? carriedSeq(options.seq) : undefined;
					if (s !== undefined) /** @type {any} */ (env).s = s;
					if (s !== false && options?.epoch != null) /** @type {any} */ (env).epoch = options.epoch;
					if (typeof options?.compress === 'boolean') /** @type {any} */ (env).compress = options.compress;
					if (signals.stamps) signals.stamp(env, processId);
					const scheduled = scheduleRelay(stringifyRelayEnvelope(env), 1, topic);
					// Recovery notices retry only when neither local delivery nor relay admission occurred.
					return scheduled && (MULTI_WORKER_RUNTIME || event === GAP_EVENT) ? true : result;
				},
				batch: typeof platform.batch === 'function' ? batch : undefined,
				publishBatched: typeof platform.publishBatched === 'function' ? publishBatched : undefined,
				send: typeof platform.send === 'function' ? platform.send.bind(platform) : undefined,
				sendTo: typeof platform.sendTo === 'function' ? platform.sendTo.bind(platform) : undefined,
				// Relay-only coalesce: realtime's coalesceBy branch has already fanned
				// out to THIS instance's sockets via sendCoalesced; this carries the
				// latest value to OTHER instances, which re-coalesce it onto their own
				// subscribers. Echo-suppressed by instanceId, so the publishing
				// instance never double-delivers.
				relayCoalesced(topic, event, data, coalesceKey) {
					const prepared = prepareCoalescedEnvelope(instanceId, topic, event, data, coalesceKey);
					return scheduleRelay(stringifyRelayEnvelope(prepared.env, prepared.json), 1, topic);
				},
				sendCoalesced: typeof platform.sendCoalesced === 'function' ? platform.sendCoalesced.bind(platform) : undefined,
				request: typeof platform.request === 'function' ? platform.request.bind(platform) : undefined,
				// Single-instance topic broadcast-with-reply. Forwarded as-is (no
				// cross-instance fan-out here): the realtime layer uses this to serve
				// THIS instance's subscribers, and routes the cluster fan-out through
				// the `topicBroadcast` coordinator below. `undefined` when the
				// underlying platform omits requestTopic, so realtime's typeof guard
				// degrades to single-instance.
				requestTopic: typeof platform.requestTopic === 'function' ? platform.requestTopic.bind(platform) : undefined,
				// Binary wire methods. Forwarded for local fan-out. A STATELESS
				// `shared: true` codec additionally relays its logical event across the
				// cluster: the byte-identical 0x03 frame's only per-connection-varying
				// byte is a per-process server-wide wire-id, so the frame and id never
				// cross the bus - each receiving instance re-derives the codec by
				// capability and runs its OWN native cohort split with its own id and
				// subscribers (mirrors the adapter's worker-thread relay). Stateful
				// codecs (cursor/presence) carry `shared` falsy and drive their own
				// per-plugin relay, so they never double-relay here. `undefined` when the
				// underlying platform lacks per-frame binary wire, so the plugins'
				// typeof guard degrades gracefully.
				publishWire: typeof platform.publishWire === 'function' ? (topic, event, data, wire, options) => {
					if (options?.epoch != null) markReplayPlatform(platform);
					if (!(wire && wire.shared === true && (!options || options.relay !== false))) {
						if (options?.onCommit !== undefined) options = containCommit(options);
						return platform.publishWire(topic, event, data, wire, options);
					}
					if (receiving.commitReceipts && typeof options?.onCommit === 'function') {
						return publishWithReceipt(topic, event, data, wire, options, null);
					}
					// excludeWs is NOT carried: the excluded socket is local to this
					// origin instance; other instances have no such socket and fan out
					// fully (the adapter relays on its excludeWs walk path too).
					// Serialized before the local call, as in publishWithReceipt.
					const msg = JSON.stringify(wireEnvelope(topic, event, data, wire, options));
					const result = platform.publishWire(topic, event, data, wire, relayedLocally(options, MULTI_WORKER_RUNTIME && reachesSiblings(topic, event)));
					scheduleRelay(msg, 1, topic);
					return result;
				} : undefined,
				sendWire: typeof platform.sendWire === 'function' ? platform.sendWire.bind(platform) : undefined,
				prepareSend: typeof platform.prepareSend === 'function' ? platform.prepareSend.bind(platform) : undefined,
				// Register a shared/stateful codec by capability on THIS instance.
				// Stores the codec object locally (so an inbound shared relay can
				// re-encode binary without the codec crossing the bus) AND forwards to
				// the underlying platform so the adapter's intra-process worker-thread
				// relay registry is populated. A shared-codec author must register at
				// activate on every instance for a pure-subscriber instance to re-encode
				// binary (an unregistered instance degrades a shared relay to JSON,
				// which is still a correct delivery). Version-gated like publishWire.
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
				// Forwarded so a framework that arms wire-subscribe authorization at
				// init reaches the real adapter flag through the wrapped platform in a
				// cluster deployment. An adapter without this member
				// degrades to a no-op (the framework optional-chains the call).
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
				// Clock-fence convention (attachClockFence): layers that stamp
				// or order by this instance's clock read it to stand down while
				// the clock is fenced. Live getter so post-wrap attachment
				// propagates.
				get clockFence() { return platform.clockFence; },
				// Cluster-clock convention (attachClusterClock): cluster-consistent
				// / leader-stamped time for layers that order or expire across
				// instances. Live getter so post-wrap attachment propagates.
				get clusterClock() { return platform.clusterClock; },
				// The topic-broadcast cluster coordinator (createTopicBroadcast),
				// attached by app init like the other plugins. Live getter so
				// post-wrap assignment propagates; realtime detects it on the wrapped
				// seam to fan `live.push({ topic })` across instances.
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
						publish: (event, data, options) => wrapped.publish(t, event, data, options),
						created: (data, options) => wrapped.publish(t, 'created', data, options),
						updated: (data, options) => wrapped.publish(t, 'updated', data, options),
						deleted: (data, options) => wrapped.publish(t, 'deleted', data, options),
						set: (value, options) => wrapped.publish(t, 'set', value, options),
						increment: (amount = 1, options) => wrapped.publish(t, 'increment', amount, options),
						decrement: (amount = 1, options) => wrapped.publish(t, 'decrement', amount, options)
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

		async activate(platform) {
			if (platform !== activePlatform || !platform) receiving.assertWorker(platform);
			platformActivationFailing = false;
			startDashboard();
			// Always update the platform reference so remote messages
			// are forwarded through the latest platform, even if a
			// previous activate() already started the subscriber.
			activePlatform = platform;
			answerAcks(platform);
			attachTo(platform);
			activeTracing = traceEnabled(platform);
			clearIncomingContext = activeTracing ? bindTraceContext(platform, null) : null;
			wanted = true;
			if (active) return;
			// Connections that open together share one activation. A second
			// subscriber would deliver every remote message again.
			if (activation) return activation;
			counted = countedOn(platform, startsOn(platform, 'pubsub'), ranOn);
			return beginActivation();
		},

		deactivate: joinDeactivations(async () => {
			// Synchronously snapshot pending relay work and reset all bus state
			// before any await, so a back-to-back activate() starts from a clean
			// slate and new publishes never enter the draining snapshot.
			stopDashboard?.();
			stopDashboard = null;
			wanted = false;
			stopRetry();
			retryMs = 0;
			activateFailing = false;
			subscriberFailedAt = null;
			platformActivationFailing = false;
			hints?.detach();
			hints = null;
			healthPlatform = null;
			stopReadyListener();
			if (unsubscribeBreaker) {
				unsubscribeBreaker();
				unsubscribeBreaker = null;
			}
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
			const discoveryCancelled = !!clusterPublisher?.cancel();
			wireCodecs.reset();
			gapNotices.stop();
			lastInboundRefetchAt = -Infinity;
			// An activation in flight settles as cancelled, and a later activate()
			// starts its own.
			const pending = attempt;
			attempt = null;
			activation = null;
			if (pending) pending.cancel();
			active = false;
			if (starts !== null) starts.up--;
			starts = null;
			activePlatform = null;
			activeTracing = false;
			clearIncomingContext = null;
			const sub = subscriber;
			subscriber = null;

			try {
				if (stolen.length === 0 && pendingLostTopics.length === 0 && (!inFlight || discoveryCancelled)) return;
				const lostTopics = new Set();
				collectApplicationTopics(pendingLostTopics, lostTopics);
				const publisher = () => clusterPublisher ? clusterPublisher.readyMaster() : client.redis;
				const send = discoveryCancelled || (inFlight && !publisher()) ? null : (chunk, deadline, lost) => {
					const target = publisher();
					const remaining = deadline - monotonicNow();
					if (!target || remaining <= 0) return null;
					return drainPubSubChunk(target, chunk, remaining, lost);
				};
				await relayQueue.drainSnapshot(stolen, inFlight, lostTopics, relayMetrics, send);

				if (lostTopics.size > 0 && !discoveryCancelled) {
					const target = publisher();
					if (target) {
						await flushFinalGapNotices(target, [...lostTopics], gapData, gapJitterMs, DEACTIVATE_GAP_DEADLINE_MS);
					}
				}
			} finally {
				// Closed at once rather than with UNSUBSCRIBE and QUIT: those wait in
				// the offline queue while Redis is unreachable, and closing the
				// connection ends its subscriptions anyway.
				if (sub) closeConnection(sub);
			}
		}),

		hooks: {
			async open(ws, ctx) {
				const platform = ctx && ctx.platform;
				if (!platform) return;
				// The bus owns systemChannel, so server-side tracked subscription
				// bypasses application authorization while charging the adapter's
				// registry, cap, codec cohort and subscription counter. A refusal
				// is reported on a bus with a breaker and never stops activation.
				if (systemChannel && !addWsSubscription(ws, systemChannel)) {
					reportSystemChannelFailure();
				}
				// Local delivery does not need the bus, so a failed activation
				// leaves the connection open: adapters do not await this hook, and
				// a rejection would end the process on one that leaves it
				// unhandled or close the connection on one that catches it. The
				// activation reported the failure and retries it.
				try {
					await bus.activate(platform);
				} catch (error) {
					// Redis failures are reported by activation and retried.
					// A mismatched platform needs a configuration change.
					if (error?.code === PLATFORM_ACTIVATION_FAILED && !platformActivationFailing) {
						platformActivationFailing = true;
						emitRegisteredFailure(EXTENSIONS_ERROR_IDS.PUBSUB_ACTIVATION, { error });
					}
				}
			}
		}
	};
	return bus;
}
