import type { Platform, WebSocket } from '#adapter';
import type { PlatformContract } from '#adapter/platform-contract';
import type { RedisClient } from './index.js';
import type { MetricsRegistry } from '../prometheus/index.js';
import type { CircuitBreaker } from '../shared/breaker.js';
import type { DegradationPolicy } from '../shared/degradation.js';

export interface PubSubBusOptions {
	/** Receiving adapter's worker capabilities. Defaults to the active adapter's production contract. */
	platformContract?: PlatformContract;
	/** Redis channel name for pub/sub messages. @default 'uws:pubsub' */
	channel?: string;
	/**
	 * Topic used for auto-emitted `degraded` / `recovered` events on the
	 * local platform when the breaker leaves or returns to the healthy
	 * state. Set to `null` or `false` to disable auto-emission. Requires
	 * a `breaker` to do anything.
	 *
	 * When messages may have been lost, a `recovered` event carries
	 * `recovery: { refetch: true }`: on this instance after its subscriber
	 * missed messages (also without a preceding `degraded`), and on the
	 * other instances after this one's relays were dropped, through one
	 * `recovered` envelope it relays on this topic when its breaker recovers
	 * or after its next successful relay. Such an event waits one second,
	 * extended by each request that arrives meanwhile, up to ten seconds, and
	 * refetch events are at least ten seconds apart.
	 *
	 * Every bus with a breaker on the same platform and topic, a sharded bus
	 * included, announces through one shared announcer: one `degraded` when
	 * the first of their breakers leaves healthy, one `recovered` when the
	 * last is healthy again.
	 *
	 * @default '__realtime'
	 */
	systemChannel?: string | null | false;
	/**
	 * Called once when the breaker leaves the healthy state. Useful when
	 * you want to react server-side (log, alert) without parsing the
	 * auto-emitted event. Requires a `breaker`.
	 */
	onDegraded?: () => void;
	/**
	 * Called once when the breaker returns to the healthy state. Requires
	 * a `breaker`.
	 */
	onRecovered?: () => void;
	/** Prometheus metrics registry. */
	metrics?: MetricsRegistry;
	/** Circuit breaker instance. */
	breaker?: CircuitBreaker;
	/**
	 * A `createDegradationPolicy()` result. When the breaker degrades, the bus ships the
	 * policy's precomputed client mitigation alongside the `degraded` event and de-herds
	 * the push, so connected clients act on the recommendation (go read-only, retry after
	 * N ms, show a banner) spread across the cooldown instead of all retrying at t+0.
	 * Requires a `breaker`. When several buses announce on one platform and
	 * topic, the policy of the most recently activated one with a policy shapes
	 * every event until that bus is deactivated.
	 */
	degradationPolicy?: DegradationPolicy;

	/**
	 * Bound inbound bus envelopes before `JSON.parse` and outbound relays
	 * after encoding. `publishBatched` throws RangeError before any delivery
	 * when a relay envelope exceeds this cap or the relay queue cannot admit
	 * it. Other oversized outbound
	 * relays are withheld and reported while local delivery remains intact.
	 * @default 1048576 (1 MB)
	 */
	maxEnvelopeBytes?: number;

	/**
	 * When `false` (default), inbound envelopes addressed to `__`-prefixed
	 * topics are dropped; the configured `systemChannel` remains in an
	 * explicit allowlist so the bus's own degraded / recovered events
	 * still flow. Closes the bus-injection class in shared-Redis
	 * deployments where a foreign publisher could otherwise inject
	 * forged `__signal:*` / `__rpc` / plugin-internal frames. Apps that
	 * legitimately bus-relay user-defined `__`-prefixed topics (rare)
	 * can opt back in via `allowSystemTopics: true`.
	 * @default false
	 */
	allowSystemTopics?: boolean;
}

export interface PubSubBus {
	/**
	 * Recover the exact application input of a publish that carries a commit
	 * callback, for local observers, without serializing it. Other values pass
	 * through unchanged. Forward the received data to the adapter.
	 */
	resolvePublishData(data: unknown): unknown;

	/**
	 * Returns a new Platform whose `publish()` / `batch()` / `publishBatched()`
	 * send to Redis + local. Other Platform methods (`send`, `sendCoalesced`,
	 * `request`, `pressure`, etc.) pass through unchanged. A method the
	 * platform does not have is `undefined` on the wrapped platform too.
	 *
	 * `publishBatched` ships one Redis envelope per call regardless of batch
	 * size; receivers fan out via local `platform.publishBatched` so each
	 * subscriber sees one wire frame per batch (post-coalesce). A receiver
	 * without `publishBatched` publishes the messages one by one.
	 *
	 * Use this wrapped platform everywhere you call `publish()` or
	 * `publishBatched()`.
	 *
	 * Batched relay envelopes are serialized and size-checked before any delivery.
	 * `publishBatched` throws RangeError when any relay envelope exceeds
	 * maxEnvelopeBytes; serialization errors also precede local delivery.
	 * A batch whose entries all set relay:false is local-only and skips this cap.
	 * The call then reserves relay queue room for all of its envelopes before
	 * delivering locally, and throws RangeError (code RELAY_QUEUE_FULL) without
	 * delivering anything when the queue cannot admit them all.
	 */
	wrap(platform: Platform): Platform & {
		readonly processId?: string;
		relayCoalesced(topic: string, event: string, data?: unknown, coalesceKey?: string | null): boolean;
	};

	/**
	 * Start the Redis subscriber. Incoming messages from other instances
	 * are forwarded to the local platform.publish(). Call once at startup.
	 * Idempotent; overlapping calls share one activation. Rejects when the
	 * activation fails, which the bus then retries until deactivate(): on a
	 * timer that backs off from 1 to 30 seconds, on the next call, and as soon
	 * as its breaker admits a probe or recovers.
	 *
	 * Also installs subscribe-ack generation coordination on `platform`: when a
	 * replay store is attached (`platform.replay`) or participates in publishes
	 * or resumes, initial `subscribed` acknowledgements omit `epoch` without
	 * reading the replay store, and reconnect acknowledgements carry the
	 * generation confirmed by `resumeHook()`.
	 */
	activate(platform: Platform): Promise<void>;

	/**
	 * Stop the Redis subscriber and clean up. Closes its connection at once,
	 * without waiting for Redis, and an activation still in flight rejects
	 * instead of activating the bus.
	 */
	deactivate(): Promise<void>;

	/**
	 * Ready-made WebSocket hooks. Destructure `const { open } = bus.hooks`
	 * into your `hooks.ws.js` for a one-line wiring that:
	 *   1. activates the Redis subscriber (idempotent; only the first call
	 *      opens the subscriber), and
	 *   2. subscribes the connection to the bus's `systemChannel` via the
	 *      platform-trust path, so `degraded` / `recovered` events reach
	 *      it. Skipped when `systemChannel` is `null` or `false`.
	 *
	 * Subscribing through `platform.subscribe` (server-trust) intentionally
	 * bypasses the wire-level `__`-prefix gate that the adapter enforces
	 * on client-sent subscribe frames. It still runs the app's subscribe /
	 * subscribeBatch hook; on a bus with a breaker, a refusal is reported once as
	 * `EXTENSIONS-ERR-PUBSUB-SYSTEM-CHANNEL-REFUSED`.
	 *
	 * The hook resolves when the bus cannot activate, so the connection stays
	 * open with local delivery; the failure is reported once per failure
	 * streak as `EXTENSIONS-ERR-PUBSUB-SUBSCRIBE` and retried as `activate()`
	 * describes.
	 */
	hooks: {
		open(ws: WebSocket<any>, ctx: { platform: Platform }): Promise<void>;
	};
}

/**
 * Create a Redis-backed pub/sub bus for cross-instance message distribution.
 */
export function createPubSubBus(client: RedisClient, options?: PubSubBusOptions): PubSubBus;
