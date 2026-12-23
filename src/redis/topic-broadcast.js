/**
 * Cluster coordinator for topic broadcast-with-reply (`svelte-realtime`
 * `live.push({ topic })` / `live.notify({ topic })`).
 *
 * The adapter's `platform.requestTopic(topic, ...)` fans a request out to every
 * LOCAL subscriber socket of a topic and aggregates the per-subscriber replies.
 * In a cluster a topic's subscribers are spread across instances, so this module
 * fans the request out to every instance, has each run its OWN local
 * `requestTopic`, and aggregates all instances' replies back at the origin.
 *
 * The model, and why it differs from the smooth coordinator and the connection
 * registry:
 *
 *   - **Fan-in, not single-owner.** The smooth sync reaches exactly one owner
 *     and correlates exactly one reply; a userId request routes to exactly one
 *     owning instance. A topic broadcast is scatter-gather: EVERY instance is a
 *     potential responder, and the origin must aggregate ALL of their replies,
 *     not pick one. So the request rides a single shared channel that every
 *     instance subscribes to, and each instance answers with its own local
 *     aggregate (an empty array when it has no subscribers).
 *   - **Correct early-completion via an instance-presence set.** The origin does
 *     not know how many instances exist, so a naive collector would have to wait
 *     out the whole `timeoutMs` on every call - a multi-second floor on a
 *     primitive that usually resolves in milliseconds. Instead each coordinator
 *     records itself in a heartbeated Redis sorted set (`{prefix}{...}:instances`,
 *     score = Redis server time). The origin ALWAYS publishes the request, and reads the
 *     live instance set only to decide WHEN to stop waiting: with known peers it
 *     finishes as soon as every one has answered (or at `timeoutMs`); with no
 *     known peers it still waits a short grace window for a peer whose presence
 *     write has not yet landed, rather than concluding instantly that it is alone.
 *     The set is a completion HINT, never a publish gate or a reply filter: every
 *     instance receives the broadcast over the shared channel and any reply that
 *     arrives before completion is collected. To participate in the first
 *     broadcast, await ready() before admitting traffic. It confirms both
 *     the subscription and the presence write on this worker.
 *   - **Single-slot presence on Redis Cluster.** The presence key carries a
 *     `{...}` hash tag so its ZADD / ZRANGEBYSCORE land on one slot on a Cluster
 *     client (the pub/sub channel needs no tag - classic PUBLISH/SUBSCRIBE
 *     broadcasts cluster-wide). Requests take the master that owns the channel's
 *     slot, so two requests from one instance arrive in the order they were sent.
 *
 * The replies carried back are the opaque per-subscriber outcomes the adapter
 * already produced (`{ ok, reply } | { ok: false, error }`), so nothing here
 * authorizes or re-checks them - the same trusted-peer model the other relays
 * use. Defense against a foreign publisher on a shared Redis is the bus
 * validator's pre-parse size cap plus the app-key-prefixed channel name.
 *
 * @module svelte-adapter-uws-extensions/redis/topic-broadcast
 */

import { monotonicNow, randomBytes, setTimer, clearTimer, setImmediateTimer, setIntervalTimer, clearIntervalTimer } from '../shared/runtime.js';
import { evalCached } from '../shared/eval-cached.js';
import { keySlot, followSlotOwners } from '../shared/cluster.js';
import { publishOnSlot } from '../shared/topic-publish.js';
import { createBusValidator } from '../shared/bus-validate.js';
import { MAX_REGISTRY_PENDING_REQUESTS } from '../shared/caps.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { emitRegisteredFailure } from '../shared/diagnostic.js';
import { keepClientCommandDataOutOfErrors, reportCommandError, withoutCommandData } from '../shared/command-errors.js';
import {
	openSubscriber, closeConnection, createSubscriberRecovery, connectionReady, subscriberConnected, reconnectSubscriber,
	SUBSCRIBER_FAILED, SUBSCRIBER_DISCONNECTED, SUBSCRIBER_RESTORING, SUBSCRIBER_RESTORED
} from '../shared/redis-subscriber.js';
import { isCluster } from '../shared/cluster.js';
import { ConnectionError, TimeoutError, operationError } from '../shared/errors.js';
import { admittedBreaker, guardBreaker } from '../shared/breaker-admission.js';
import { defineOptions, interval, MAX_TIMER_INTERVAL_MS, option, renewedLifetime } from '../shared/options.js';

/** Relay message kinds (the `k` field on every envelope). */
const KIND_REQUEST = 'treq';
const KIND_REPLY = 'trep';

// Each operation reads TIME from the master that owns the presence set.
const SERVER_NOW = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
`;
// Cluster retries can deliver a write or a disconnect after the next
// subscription. A member's score therefore also counts this worker's
// subscriptions, as 1/1024 ms each below its time. Scores hold that exactly,
// and peers of any version still read them as times.
const GENERATIONS = 1024;
const SUPERSEDED = `
local function superseded(absent)
  local members = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', '+inf', 'WITHSCORES')
  for i = 1, #members, 2 do
    if members[i] == ARGV[1] then
      local ahead = (-tonumber(members[i + 1]) * ${GENERATIONS} - tonumber(ARGV[2])) % ${GENERATIONS}
      return ahead > 0 and ahead < ${GENERATIONS / 2}
    end
  end
  return absent
end
`;
// Readers leave out members that are older than their own window. Removing
// one only cleans up after a crash, and a worker with a longer lifetime may
// still be alive, so it waits far longer than this worker's window.
const REMOVE_CRASHED_AFTER_MS = 600_000;
const REFRESH_PRESENCE = `
pcall(redis.replicate_commands)
${SERVER_NOW}${SUPERSEDED}
if superseded(false) then return 0 end
redis.call('ZADD', KEYS[1], now - tonumber(ARGV[2]) / ${GENERATIONS}, ARGV[1])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - tonumber(ARGV[4]))
if redis.call('PTTL', KEYS[1]) < tonumber(ARGV[3]) then
  redis.call('PEXPIRE', KEYS[1], ARGV[3])
end
return 1
`;
const REMOVE_PRESENCE = SUPERSEDED + `
if superseded(true) then return 0 end
return redis.call('ZREM', KEYS[1], ARGV[1])
`;
const READ_PRESENCE = SERVER_NOW + "return redis.call('ZRANGEBYSCORE', KEYS[1], now - tonumber(ARGV[1]), '+inf')";
const validateTimeout = interval({ min: 0, exclusiveMin: true });

const destroyedError = () => operationError('TOPIC_BROADCAST_DESTROYED', 'topic-broadcast: coordinator destroyed');

const commandError = () => new ConnectionError('redis', 'topic-broadcast command connection changed during confirmation');

function trackCommandConnection(redis) {
	const stream = redis.stream;
	// PUBLISH can use any master. Ignore unopened pool connections.
	const masters = isCluster(redis) ? redis.nodes('master').filter(node => node.status === 'ready') : null;
	return () => connectionReady(redis) && redis.stream === stream &&
		(!masters || (masters.length > 0 && masters.every(connectionReady)));
}

// Pause before a listening instance opens a failed subscriber again. It
// doubles up to a few seconds, so requests arrive again soon after Redis does.
const REOPEN_FIRST_MS = 1000;
const REOPEN_MAX_MS = 5000;

const DEFAULT_TIMEOUT_MS = 5000;
const DEFAULT_HEARTBEAT_MS = 10000;
/** An instance is considered live within `heartbeat * PRESENCE_TTL_MULT`. */
const PRESENCE_TTL_MULT = 3;
/**
 * When the presence set shows no peers, the origin still publishes and waits
 * this brief window (capped by the call's timeoutMs) for a peer whose presence
 * write has not yet landed, instead of concluding instantly that it is alone.
 * Short so a genuinely single-instance deployment stays fast.
 */
const NO_KNOWN_PEER_GRACE_MS = 50;

// requestTopic resolves the whole array only after the slowest socket settles.
// Leave up to 50 ms for its timeout results and the return trip through Redis.
function subscriberBudget(timeoutMs) {
	return Math.max(1, Math.floor(timeoutMs - Math.min(50, timeoutMs / 5)));
}

/** Coerce a positive-number option, else the default. */
function positive(v, fallback) {
	return typeof v === 'number' && Number.isFinite(v) && v > 0 ? v : fallback;
}

/**
 * @typedef {Object} TopicBroadcastOptions
 * @property {string} [keyPrefix=''] - Prefix prepended to the coordinator's channel and presence key (stacks with the client's own `keyPrefix`). Lets two logical coordinators on one ioredis client stay separate.
 * @property {number} [requestTimeoutMs=5000] - Default reply budget for `broadcast(...)`. Local socket timers can settle later by up to one extra budget.
 * @property {number} [heartbeat=10000] - Presence refresh interval in ms. Each tick re-stamps this instance's score and removes instances that crashed long ago. Shorter than `presenceTtlMs`; a third of it when only `presenceTtlMs` is set and the default does not fit.
 * @property {number} [presenceTtlMs] - How long (ms) an instance counts as live after its last heartbeat. Default `heartbeat * 3` so a GC pause inside one missed beat does not drop a live instance from the early-completion set.
 * @property {number} [maxEnvelopeBytes=1048576] - Bound inbound envelopes before JSON.parse and outbound encoded bytes. Oversized requests reject with RangeError before serving local subscribers; oversized replies are withheld and reported, so the requester may wait until its timeout.
 * @property {import('../shared/breaker.js').CircuitBreaker} [breaker] - Optional circuit breaker; when open, outbound publishes and presence writes are skipped.
 * @property {import('../prometheus/index.js').MetricsRegistry} [metrics] - Optional Prometheus metrics registry.
 * @property {(err: unknown) => void} [onError] - Observe a relay-subscriber failure (the subscriber is torn down; while a request handler is registered it is opened again after a growing pause, otherwise by the next broadcast).
 */

const validateOptions = defineOptions({
	factory: 'createTopicBroadcast',
	label: 'topic-broadcast',
	types: 'TopicBroadcastOptions in redis/topic-broadcast.d.ts'
}, {
	// Joined into the channel and the presence key: a number or an object would be used as its string form.
	keyPrefix: option.string,
	// Both pace a timer: the presence refresh and the per-request deadline.
	heartbeat: interval({ min: 0, exclusiveMin: true }),
	requestTimeoutMs: interval({ min: 0, exclusiveMin: true }),
	presenceTtlMs: option.positiveNumber,
	maxEnvelopeBytes: option.known,
	breaker: option.collaborator,
	metrics: option.collaborator,
	onError: option.function
});

/**
 * Create the topic-broadcast cluster coordinator. Attach it to the platform the
 * way the other Redis plugins are wired (`platform.topicBroadcast =
 * createTopicBroadcast(client)`); `bus.wrap` forwards it, and the realtime
 * `live.push({ topic })` layer detects `platform.topicBroadcast` and routes the
 * fan-out through it. Without it, `live.push({ topic })` runs single-instance
 * (correct only when every subscriber of a topic lands on one instance).
 *
 * @param {import('./index.js').RedisClient} client
 * @param {TopicBroadcastOptions} [options]
 *
 * @example
 * ```js
 * // hooks.ws.js (init)
 * import { createRedisClient } from 'svelte-adapter-uws-extensions/redis';
 * import { createTopicBroadcast } from 'svelte-adapter-uws-extensions/redis/topic-broadcast';
 *
 * const redis = createRedisClient({ url: process.env.REDIS_URL });
 * export async function init({ platform }) {
 *   platform.topicBroadcast = createTopicBroadcast(redis);
 *   await platform.topicBroadcast.ready();
 *   // realtime detects platform.topicBroadcast and wires its onRequest handler.
 * }
 * ```
 */
export function createTopicBroadcast(client, options = {}) {
	keepClientCommandDataOutOfErrors(client);
	options = validateOptions(options);
	const redis = client.redis;
	const instanceId = randomBytes(8).toString('hex');
	// Stacks on the client's own keyPrefix (mirrors the connection registry) so
	// two logical coordinators sharing one ioredis client can keep separate
	// channels + presence sets.
	const keyPrefix = options.keyPrefix ?? '';
	const channel = client.key(keyPrefix + 'topic-broadcast:events');
	// Replies are matched by ref and need no order, so any master may carry them.
	const requestSlot = followSlotOwners(redis) ? keySlot(channel) : null;
	function publishRequest(raw) {
		return requestSlot === null ? redis.publish(channel, raw) : publishOnSlot(redis, channel, raw, requestSlot);
	}
	// Hash-tagged so ZADD / ZRANGEBYSCORE stay on one slot on a Cluster client.
	const presenceKey = client.key(keyPrefix + '{topic-broadcast}:instances');
	let presenceGeneration = 0;
	const [lifetimeMs, heartbeatMs] = renewedLifetime(
		'topic-broadcast',
		{ name: 'presenceTtlMs', given: options.presenceTtlMs, fallback: (options.heartbeat ?? DEFAULT_HEARTBEAT_MS) * PRESENCE_TTL_MULT },
		{ name: 'heartbeat', given: options.heartbeat, fallback: DEFAULT_HEARTBEAT_MS }
	);
	const presenceTtlMs = Math.min(Number.MAX_SAFE_INTEGER, Math.ceil(lifetimeMs));
	const defaultTimeoutMs = positive(options.requestTimeoutMs, DEFAULT_TIMEOUT_MS);
	// `allowSystemTopics` is deliberate here, unlike the data-plane buses.
	// requestTopic is a SERVER-initiated fan-out and the framework's own
	// coordination topics are `__`-prefixed (`__signal:{userId}` and
	// friends), so denying them at the boundary would not stop an attacker -
	// it would break the feature, and silently: the origin blocks for the
	// full timeout while every peer drops a request it was supposed to
	// serve. Shape, length and control-byte validation still apply, and
	// those are what protect the adapter's publish path.
	const validator = createBusValidator({ label: 'topic-broadcast', maxBytes: options.maxEnvelopeBytes, allowSystemTopics: true });
	const b = options.breaker;

	const m = options.metrics;
	const mBroadcasts = m?.counter('topic_broadcasts_total', 'Topic broadcasts by completion', ['result']);
	const mReplies = m?.counter('topic_broadcast_replies_total', 'Per-instance reply envelopes collected');
	const mServed = m?.counter('topic_broadcast_served_total', 'Inbound topic requests served locally');

	/**
	 * Local-serve handler registered by the realtime layer:
	 * `(topic, event, data, { timeoutMs }) => Promise<Array<{ ok, reply } | { ok: false, error }>>`.
	 * Runs this instance's `platform.requestTopic` over its own subscriber set.
	 * @type {((topic: string, event: string, data: any, opts: { timeoutMs: number }) => Promise<any[]>) | null}
	 */
	let handler = null;
	/** @type {any} */
	let subscriber = null;
	let listening = false;
	// One report per failure streak: every broadcast retries a failed subscribe.
	let subscribeFailing = false;
	/** @type {any} */
	let heartbeatTimer = null;
	let destroyed = false;
	let destroyPromise = null;

	/**
	 * In-flight outbound broadcasts, including discovery and local collection.
	 * @type {Map<string, { collect: (from: string, replies: any[]) => void, finish: () => void }>}
	 */
	const pending = new Map();

	// The peers as last known, for a broadcast whose presence read fails: from
	// the last successful read, or from who answered a broadcast that waited
	// out `knownFor` ms without one. Replies add a peer and keep it on the list.
	/** @type {Map<string, number>} instance id -> monotonic time it was last seen */
	const knownPeers = new Map();
	let knownAt = -Infinity;
	let knownFor = 0;

	function rememberPeers(ids, coversMs) {
		const now = monotonicNow();
		if (knownAt < now - presenceTtlMs || coversMs >= knownFor) {
			knownAt = now;
			knownFor = coversMs;
		}
		for (const id of ids) sawPeer(id);
	}

	function sawPeer(id) {
		if (knownPeers.has(id) || knownPeers.size < MAX_REGISTRY_PENDING_REQUESTS) knownPeers.set(id, monotonicNow());
	}

	/** The peers to wait for within `timeoutMs`, or null when nothing recent says. */
	function recallPeers(timeoutMs) {
		const oldest = monotonicNow() - presenceTtlMs;
		for (const [id, seen] of knownPeers) if (seen < oldest) knownPeers.delete(id);
		if (knownAt < oldest || timeoutMs > knownFor) return null;
		return [...knownPeers.keys()];
	}

	/** @type {Set<() => void>} requests waiting for their reply subscription */
	const waitingPublishes = new Set();

	let envelopeOversized = false;
	function publish(msg, deadline = Infinity, encodeRequest = null, discover = null) {
		if (destroyed) return;
		if (!validator.acceptRaw(msg)) {
			if (!envelopeOversized) {
				envelopeOversized = true;
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.TOPIC_BROADCAST_ENVELOPE_OVERSIZED, {
					attributes: { maxEnvelopeBytes: validator.maxBytes }
				});
			}
			return;
		}
		envelopeOversized = false;
		let release;
		try { release = guardBreaker(b); } catch { return; }
		let settled = false;
		const send = () => {
			if (settled) return;
			settled = true;
			waitingPublishes.delete(send);
			if (destroyed) { release(); return; }
			if (b && !admittedBreaker(b, release)) {
				// Another successful probe can retire ours while SUBSCRIBE waits.
				release();
				if (!b.isHealthy) return;
				try { release = guardBreaker(b); } catch { return; }
				if (!admittedBreaker(b, release)) { release(); return; }
			}
			const left = deadline - monotonicNow();
			try {
				const ack = (encodeRequest ? publishRequest(encodeRequest(left)) : redis.publish(channel, msg)).then(
					() => { admittedBreaker(b, release)?.success(); return true; },
					err => { admittedBreaker(b, release)?.failure(err); return false; }
				);
				if (left > 0) discover?.(ack, left);
			} catch (err) {
				admittedBreaker(b, release)?.failure(err);
			}
		};
		// One removable entry per parked publish. A stalled subscription
		// must not retain every expired request via promise callbacks.
		// A reply already being served when the subscriber disconnects can
		// still go out over the command connection during restoration.
		if (subscriber && !listening && (encodeRequest || cancelSubscribe)) waitingPublishes.add(send);
		else send();
		return send;
	}

	// Only explicit ready() calls own a promise. Heartbeats also run for
	// synchronous onRequest callers and may fail without a waiter.
	let readiness = null;
	let stamp = null;
	let cancelSubscribe = null;

	function takeReadiness() {
		const wait = readiness;
		readiness = null;
		if (wait) clearTimer(wait.timer);
		return wait;
	}

	function failReady(error) {
		takeReadiness()?.reject(withoutCommandData(error));
	}

	function takeStamp() {
		const current = stamp;
		stamp = null;
		if (current) clearTimer(current.timer);
		return current;
	}

	function stopListening() {
		if (listening && heartbeatTimer) void removePresence();
		listening = false;
		takeStamp()?.release();
	}

	function retryConfirmation() {
		stopListening();
		reconnectSubscriber(subscriber);
	}

	function registrationTimedOut() {
		const error = new TimeoutError('redis', 'topic-broadcast readiness', defaultTimeoutMs);
		failReady(error);
		// Retire a stuck initial SUBSCRIBE so the next call can start fresh.
		// A reconnect already has a guard that retries the held channel.
		cancelSubscribe?.(error);
		const current = takeStamp();
		if (current?.confirming) retryConfirmation();
		if (current) admittedBreaker(b, current.release)?.failure(error);
	}

	/** Stamp only an acknowledged subscription. Concurrent checks share the write. */
	async function refreshPresence() {
		if (destroyed || !listening || stamp) return;
		let release;
		try { release = guardBreaker(b); } catch (err) { failReady(err); return; }
		// Bound a heartbeat even without a waiter: it can own the only probe.
		const generation = presenceGeneration;
		const current = { release, confirming: false, timer: setTimer(registrationTimedOut, defaultTimeoutMs) };
		current.timer.unref?.();
		stamp = current;
		// Redis stamps the member sometime after dispatch. Leave at least
		// a third of its lifetime for discovery and the next heartbeat.
		const freshUntil = monotonicNow() + presenceTtlMs * 2 / 3;
		let commandsReady;
		try {
			const written = await evalCached(redis, REFRESH_PRESENCE, 1, presenceKey, instanceId, generation,
				presenceTtlMs, Math.max(presenceTtlMs, REMOVE_CRASHED_AFTER_MS));
			if (written === 0) throw new ConnectionError('redis', 'topic-broadcast registration superseded');
			// A dead socket can still look ready until its close event runs.
			// An idempotent SUBSCRIBE confirms this channel on the subscriber
			// itself, even if the command connection stayed up throughout.
			if (stamp === current && readiness && monotonicNow() < freshUntil) {
				if (monotonicNow() >= readiness.deadline) return registrationTimedOut();
				if (!subscriberConnected(subscriber)) return stopListening();
				commandsReady = trackCommandConnection(redis);
				current.confirming = true;
				await subscriber.subscribe(channel);
				current.confirming = false;
				if (!commandsReady()) throw commandError();
			}
		} catch (err) {
			if (stamp !== current) return;
			takeStamp();
			if (current.confirming) retryConfirmation();
			failReady(err);
			admittedBreaker(b, release)?.failure(err);
			return;
		}
		// The command connection can outlive the subscriber. An old reply
		// cannot confirm a new subscription or leave a stopped worker listed.
		if (stamp !== current) {
			if (destroyed || !listening) void removePresence(generation);
			return;
		}
		if (readiness && monotonicNow() >= readiness.deadline) return registrationTimedOut();
		if (!subscriberConnected(subscriber)) return stopListening();
		takeStamp();
		const admitted = admittedBreaker(b, release);
		// A sibling probe may already have closed the breaker. Only a
		// current admission can change its state.
		if (b && !admitted && !b.isHealthy) {
			failReady(new ConnectionError('redis', 'topic-broadcast presence admission expired'));
			return;
		}
		const wait = readiness;
		admitted?.success();
		if (!wait || readiness !== wait || !listening) return;
		// Breaker listeners can close a socket or outlast the deadline.
		if (admitted) {
			if (!subscriberConnected(subscriber)) return stopListening();
			if (commandsReady && !commandsReady()) return failReady(commandError());
		}
		const now = monotonicNow();
		if (now >= wait.deadline) return registrationTimedOut();
		if (now >= freshUntil) {
			// Keep the original deadline across renewals.
			void refreshPresence();
			return;
		}
		takeReadiness()?.resolve();
	}

	async function removePresence(generation = presenceGeneration) {
		try { await evalCached(redis, REMOVE_PRESENCE, 1, presenceKey, instanceId, generation); }
		catch { /* TTL evicts us anyway */ }
	}

	/**
	 * Read the live instance ids (those stamped within the TTL window). On a
	 * failed lookup the number of peers remains unknown.
	 * @returns {Promise<string[] | null>}
	 */
	async function liveInstances() {
		let admission;
		try { admission = guardBreaker(b); } catch { return null; }
		try {
			const members = await evalCached(redis, READ_PRESENCE, 1, presenceKey, presenceTtlMs);
			admittedBreaker(b, admission)?.success();
			if (!Array.isArray(members)) return null;
			knownPeers.clear();
			rememberPeers(members, Infinity);
			return members;
		} catch (err) {
			admittedBreaker(b, admission)?.failure(err);
			return null;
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

	// An instance that only answers requests never broadcasts, so nothing else
	// would open its subscriber again.
	function scheduleReopen() {
		if (!handler || destroyed || reopenTimer !== null) return;
		reopenMs = reopenMs === 0 ? REOPEN_FIRST_MS : Math.min(reopenMs * 2, REOPEN_MAX_MS);
		reopenTimer = setTimer(() => {
			reopenTimer = null;
			// A client that was shut down stays that way. duplicate() on a bare
			// ioredis client would still open a connection nobody closes.
			if (!handler || redis.status === 'end') return;
			try { ensureSubscriber(); } catch (err) {
				subscribeFailed(err);
				scheduleReopen();
			}
		}, reopenMs);
		reopenTimer.unref?.();
	}

	/** @param {unknown} err */
	function subscribeFailed(err) {
		void reportCommandError(options, err);
		if (!subscribeFailing) {
			subscribeFailing = true;
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.TOPIC_BROADCAST_SUBSCRIBE, { error: err });
		}
	}

	function start() {
		ensureSubscriber();
		if (!heartbeatTimer && !destroyed) {
			heartbeatTimer = setIntervalTimer(refreshPresence, heartbeatMs);
			heartbeatTimer.unref?.();
		} else if (!readiness) return;
		void refreshPresence();
	}

	function ensureSubscriber() {
		if (subscriber || destroyed) return;
		const sub = openSubscriber(client, 'topic-broadcast', subscriberRecovery);
		subscriber = sub;
		cancelReopen();
		let generation = 0;
		const offline = () => {
			if (subscriber !== sub) return;
			generation++;
			stopListening();
		};
		const subscribed = () => {
			if (destroyed || subscriber !== sub) return;
			cancelSubscribe = null;
			subscribeFailing = false;
			reopenMs = 0;
			presenceGeneration = (presenceGeneration + 1) % GENERATIONS;
			listening = true;
			for (const send of waitingPublishes) send();
			if (heartbeatTimer) void refreshPresence();
		};
		const ended = (err) => {
			if (subscriber !== sub) return;
			const starting = !!cancelSubscribe;
			offline();
			cancelSubscribe = null;
			subscriber = null;
			failReady(err);
			for (const send of waitingPublishes) send();
			scheduleReopen();
			// The terminal event can precede the SUBSCRIBE rejection.
			if (starting) subscribeFailed(err);
		};
		// Cluster subscriptions live on a separate node socket. A ready
		// connection alone says nothing about Redis accepting the channel.
		sub.on(isCluster(sub) ? SUBSCRIBER_DISCONNECTED : 'close', offline);
		sub.on(SUBSCRIBER_FAILED, offline);
		sub.on(SUBSCRIBER_RESTORING, offline);
		sub.on(SUBSCRIBER_RESTORED, subscribed);
		sub.on('end', () => ended(new ConnectionError('redis', 'topic-broadcast subscriber ended')));
		sub.on('error', (err) => emitRegisteredFailure(EXTENSIONS_ERROR_IDS.TOPIC_BROADCAST_SUBSCRIBER, { error: err }));
		sub.on('message', (ch, message) => {
			if (ch !== channel || subscriber !== sub) return;
			if (!validator.acceptRaw(message)) return; // size cap before parse
			let parsed;
			try { parsed = JSON.parse(message); } catch { return; }
			if (!parsed || typeof parsed !== 'object') return;
			if (parsed.i === instanceId) return; // echo suppression
			if (parsed.k === KIND_REQUEST) handleInboundRequest(parsed);
			else if (parsed.k === KIND_REPLY) handleInboundReply(parsed);
		});
		cancelSubscribe = (err) => {
			ended(err);
			closeConnection(sub);
		};
		async function subscribe() {
			const attempt = generation;
			try { await sub.subscribe(channel); }
			catch (err) {
				if (subscriber === sub) cancelSubscribe?.(err);
				return;
			}
			if (subscriber !== sub || !cancelSubscribe) return;
			// A reconnect can precede bookkeeping for the first successful
			// reply, leaving the guard with no channel to restore.
			if (generation !== attempt) void subscribe();
			else subscribed();
		}
		void subscribe();
	}

	/** Another instance asked us to serve a topic request over our local subscribers. */
	async function handleInboundRequest(env) {
		const { ref, t: topic, e: event, d: data, i: origin, ms } = env;
		if (typeof ref !== 'string' || typeof event !== 'string' || typeof origin !== 'string') return;
		// Same predicate the sender applies, so a malformed topic cannot
		// reach the adapter's publish path (where a control byte or a
		// backslash throws inside esc(topic)) from a foreign publisher.
		if (!validator.acceptEnvelope(topic, event)) return;
		let replies = [];
		if (handler) {
			try {
				const r = await handler(topic, event, data, { timeoutMs: Math.min(MAX_TIMER_INTERVAL_MS, positive(ms, defaultTimeoutMs)) });
				if (Array.isArray(r)) replies = r;
			} catch {
				// A failed local serve contributes nothing; it never breaks the
				// broadcast (partial-success is the contract end to end).
				replies = [];
			}
		}
		mServed?.inc();
		// `to: origin` targets the reply at the asking instance.
		publish(JSON.stringify({ i: instanceId, k: KIND_REPLY, ref, to: origin, r: replies }));
	}

	/** A remote instance answered one of our broadcasts. */
	function handleInboundReply(env) {
		const { ref, to, r: replies, i: from } = env;
		if (typeof ref !== 'string') return;
		if (to !== instanceId) return; // targeted: only the origin collects
		if (typeof from !== 'string' || from.length === 0 || !Array.isArray(replies)) return;
		sawPeer(from);
		pending.get(ref)?.collect(from, replies);
	}

	return {
		/** This coordinator's relay identity (stable for its life). */
		instanceId,

		/**
		 * Register the local-serve handler and bring up the relay subscriber +
		 * presence heartbeat. The realtime layer calls this once with a handler
		 * that runs `platform.requestTopic` over this instance's subscribers.
		 * @param {(topic: string, event: string, data: any, opts: { timeoutMs: number }) => Promise<any[]>} fn
		 */
		onRequest(fn) {
			if (destroyed) return;
			handler = typeof fn === 'function' ? fn : null;
			if (!handler) {
				cancelReopen();
				// Removing the handler of a running coordinator opens nothing.
				if (heartbeatTimer) return;
			}
			start();
		},

		/**
		 * Start the subscriber and heartbeat independently of onRequest.
		 * Allow requestTimeoutMs for subscription, presence and confirmation.
		 * @returns {Promise<void>}
		 */
		ready() {
			if (readiness) return readiness.promise;
			const wait = Promise.withResolvers();
			// Shutdown may reject the check before its caller awaits it.
			wait.promise.catch(() => {});
			if (destroyed) {
				wait.reject(destroyedError());
				return wait.promise;
			}
			const deadline = monotonicNow() + defaultTimeoutMs;
			readiness = { ...wait, deadline, timer: setTimer(registrationTimedOut, defaultTimeoutMs) };
			try { start(); } catch (err) { failReady(err); }
			return wait.promise;
		},

		/**
		 * Broadcast a request to every subscriber of `topic` across the cluster
		 * and resolve with the FLAT list of per-subscriber outcomes
		 * (`Array<{ ok, reply } | { ok: false, error }>`) - this instance's own
		 * subscribers first, then every other live instance's. The deadline ends
		 * peer collection. Allow local socket timers a bounded interval to settle
		 * if the handler started them at different times.
		 *
		 * @param {string} topic @param {string} event @param {any} [data]
		 * @param {{ timeoutMs?: number }} [opts]
		 * @returns {Promise<any[]>}
		 */
		async broadcast(topic, event, data, opts = {}) {
			// Validate on the way OUT with the same predicate the receivers
			// apply on the way in. Checking only one end is what makes a
			// rejected topic look like a slow network: every peer drops the
			// request, `remaining` never drains, and the caller waits out the
			// whole timeout for a local-only result. Fail fast instead.
			if (!validator.acceptEnvelope(topic, event)) {
				throw new Error(
					`topic-broadcast: invalid topic or event (topic must be 1-256 chars with no control bytes, ` +
					`'"' or '\\'; event must be 1-256 chars) - peers would drop this request on receipt`
				);
			}
			const timeoutMs = positive(opts && opts.timeoutMs, defaultTimeoutMs);
			validateTimeout('topic-broadcast: timeoutMs', timeoutMs);
			const ref = randomBytes(12).toString('hex');
			// Only the numeric budget can shrink while SUBSCRIBE is pending.
			// Check the largest envelope now and project user data exactly once.
			const body = JSON.stringify({ i: instanceId, k: KIND_REQUEST, ref, t: topic, e: event, d: data });
			const encodeRequest = left => body.slice(0, -1) + ',"ms":' + subscriberBudget(left) + '}';
			const encodedRequest = encodeRequest(timeoutMs);
			if (!validator.acceptRaw(encodedRequest)) {
				throw new RangeError('topic-broadcast: request exceeds maxEnvelopeBytes (' + validator.maxBytes + ')');
			}
			ensureSubscriber();

			// Discovery, local dispatch and peer replies share one deadline.
			// Discovery is a completion hint, so a stalled read cannot delay
			// publication or prevent collecting the replies already available.
			const deadline = monotonicNow() + timeoutMs;
			const overflow = pending.size >= MAX_REGISTRY_PENDING_REQUESTS;
			const received = new Set();
			const collected = [];
			let remaining = null;
			let localReplies = null, localTimer = null;
			let settleUntil = deadline;
			let peerResult = overflow ? 'overflow' : null;
			let finished = false;
			let expiring = false;
			let peersUnknown = false;
			let publishedAt = Infinity;
			let sentLeft = 0;
			let resolveDone, grace, send;
			const done = new Promise((resolve) => { resolveDone = resolve; });
			const timer = setTimer(expire, timeoutMs);
			if (timer.unref) timer.unref();

			// A busy event loop can pass the deadline with replies already in
			// the socket, and timers run before sockets are read. Finish after
			// one more turn, which collects what has arrived.
			function expire() {
				if (finished || expiring) return;
				expiring = true;
				setImmediateTimer(() => {
					if (finished) return;
					// Discovery ends with peer collection. The replies already
					// updated knownPeers as they arrived. Never re-add a peer
					// removed by a newer presence read while local timers settle.
					if (peersUnknown && publishedAt < deadline) {
						const waited = Math.min(timeoutMs, sentLeft, deadline - publishedAt);
						if (waited > 0) rememberPeers([], waited);
					}
					const left = Math.min(MAX_TIMER_INTERVAL_MS, Math.ceil(settleUntil - monotonicNow()));
					if (localReplies || left <= 0) return finish('timeout');
					peerResult = 'timeout';
					send?.();
					localTimer = setTimer(() => setImmediateTimer(() => finish('timeout')), left);
					localTimer.unref?.();
				});
			}

			function finish(result) {
				if (finished) return;
				finished = true;
				clearTimer(timer);
				if (localTimer !== null) clearTimer(localTimer);
				if (grace) clearTimer(grace);
				if (!overflow) pending.delete(ref);
				// The deadline bounds reply collection. A slow SUBSCRIBE must
				// not suppress delivery, including live.notify's one-way request.
				// The same send runs at most once, even if SUBSCRIBE resolves later.
				send?.();
				mBroadcasts?.inc({ result: overflow ? 'overflow' : result });
				resolveDone((localReplies || []).concat(collected));
			}

			function peersDone(result) {
				peerResult = result;
				if (localReplies) finish(result);
			}

			function collect(from, replies) {
				if (peerResult || received.has(from)) return;
				received.add(from);
				for (const item of replies) collected.push(item);
				mReplies?.inc();
				if (remaining?.delete(from) && !remaining.size) peersDone('complete');
				else if (monotonicNow() >= deadline) expire();
			}

			const serve = handler;
			Promise.resolve().then(() => {
				const left = deadline - monotonicNow();
				if (finished || left <= 0) return [];
				const budget = Math.max(1, Math.floor(left));
				// requestTopic returns one array after the last socket timer
				// fires. A handler can await work before starting those timers,
				// even after copying timeoutMs. Only allow the extra interval
				// if the handler actually takes the supplied timer budget.
				const limit = deadline + timeoutMs;
				const replies = serve?.(topic, event, data, {
					get timeoutMs() {
						settleUntil = limit;
						return budget;
					}
				});
				// For a handler that ignores timeoutMs, allow only the time
				// spent synchronously starting its own subscriber requests.
				if (replies && settleUntil === deadline) settleUntil = Math.min(limit, monotonicNow() + budget);
				return replies;
			}).catch(() => []).then(replies => {
				if (finished) return;
				// An event-loop stall may have delayed the timeout callback.
				// Keep the socket results already in hand when we finish.
				localReplies = Array.isArray(replies) ? replies : [];
				if (peerResult) finish(peerResult);
				else if (monotonicNow() >= deadline) expire();
			});
			if (overflow) return done;

			pending.set(ref, { collect, finish: () => finish('complete') });
			send = publish(encodedRequest, deadline, encodeRequest, discover);
			if (!send) peersDone('complete'); // Breaker refused the request.
			// Discover alongside the send. If PUBLISH took the only probe,
			// retry discovery once it closes the breaker. While a read is open, or
			// failed with no recent list of peers to fall back on, keep collecting
			// through the deadline, even after the 50 ms grace.
			async function discover(ack, left) {
				if (finished) return;
				sentLeft = left;
				ack.then(ok => { if (ok) publishedAt = monotonicNow(); });
				let live = await liveInstances();
				if (live === null && await ack && !finished && monotonicNow() < deadline) {
					live = await liveInstances();
				}
				if (finished || monotonicNow() >= deadline) return;
				// Compare against the peer reply budget rather than the outer
				// timeout so normal PUBLISH round-trip latency does not defeat
				// the fallback on subsequent calls with the same timeoutMs.
				live ??= recallPeers(subscriberBudget(timeoutMs));
				if (live === null) { peersUnknown = true; return; }
				remaining = new Set(live.filter(id => id !== instanceId));
				if (remaining.size) {
					for (const id of received) remaining.delete(id);
					if (!remaining.size) peersDone('complete');
				} else if (timeoutMs > NO_KNOWN_PEER_GRACE_MS) {
					// Do not finish on the first reply from an unlisted peer.
					grace = setTimer(() => peersDone('timeout'), NO_KNOWN_PEER_GRACE_MS);
					grace.unref?.();
				}
			}
			return done;
		},

		/** Tear down the subscriber + heartbeat and drop this instance's presence. Idempotent. */
		destroy() {
			if (destroyPromise) return destroyPromise;
			destroyed = true;
			subscriberRecovery.reset();
			cancelReopen();
			let finishDestroy;
			destroyPromise = new Promise((resolve) => { finishDestroy = resolve; });
			for (const send of waitingPublishes) send(); // Releases admission without sending.
			for (const slot of pending.values()) slot.finish();
			pending.clear();
			knownPeers.clear();
			if (heartbeatTimer) {
				clearIntervalTimer(heartbeatTimer);
				heartbeatTimer = null;
			}
			if (readiness) failReady(destroyedError());
			cancelSubscribe = null;
			takeStamp()?.release();
			handler = null;
			if (subscriber) {
				const sub = subscriber;
				subscriber = null;
				closeConnection(sub);
			}
			// A command connection still trying to connect may never drain.
			const timer = setTimer(finishDestroy, defaultTimeoutMs);
			removePresence().then(() => {
				clearTimer(timer);
				finishDestroy();
			});
			return destroyPromise;
		}
	};
}
