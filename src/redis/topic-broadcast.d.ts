import type { RedisClient, RedisClusterClient } from './index.js';
import type { MetricsRegistry } from '../prometheus/index.js';
import type { CircuitBreaker } from '../shared/breaker.js';

/** One per-subscriber outcome carried back from an instance's local fan-out. */
export type TopicReplyOutcome<TReply = unknown> =
	| { ok: true; reply: TReply }
	| { ok: false; error: string };

export interface TopicBroadcastOptions {
	/**
	 * Prefix prepended to the coordinator's channel and presence key (stacks
	 * with the client's own `keyPrefix`). Lets two logical coordinators on
	 * one ioredis client stay separate.
	 * @default ''
	 */
	keyPrefix?: string;

	/**
	 * Default reply budget for `broadcast(...)` when the call omits
	 * `timeoutMs`. Covers presence lookup, local subscribers and remote
	 * replies together. Also bounds ready() and presence removal on shutdown.
	 * Values above 2147483647 ms are rejected.
	 * @default 5000
	 */
	requestTimeoutMs?: number;

	/**
	 * Presence refresh interval in ms. Each tick re-stamps this instance's
	 * score in the presence set and removes instances that crashed long ago.
	 * Must be shorter than `presenceTtlMs`. If only `presenceTtlMs` is set and
	 * 10 s does not fit, it is a third of it.
	 * @default 10000
	 */
	heartbeat?: number;

	/**
	 * How long (ms) an instance counts as live after its last heartbeat.
	 * Default `heartbeat * 3` so a GC pause inside one missed beat does not
	 * drop a live instance from the early-completion set.
	 */
	presenceTtlMs?: number;

	/**
	 * Bound inbound envelopes before JSON.parse and outbound encoded bytes.
	 * Oversized requests reject with RangeError before serving any local
	 * subscribers. Oversized replies are withheld and reported, so the
	 * requester may wait until its timeout.
	 * @default 1048576
	 */
	maxEnvelopeBytes?: number;

	breaker?: CircuitBreaker;
	metrics?: MetricsRegistry;

	/**
	 * Observe a relay-subscriber failure. The subscriber is torn down. While a
	 * request handler is registered it is opened again after a growing pause,
	 * otherwise by the next broadcast. Called for every failed attempt.
	 */
	onError?(err: unknown): void;
}

export interface TopicBroadcast {
	/** Stable id for this coordinator (this instance's relay identity). */
	readonly instanceId: string;

	/**
	 * Synchronously register the local handler and start the subscriber and
	 * heartbeat. Use ready() to wait for Redis. The handler runs
	 * `platform.requestTopic` over this instance's own subscribers and
	 * returns their per-subscriber outcomes.
	 */
	onRequest(
		fn: (
			topic: string,
			event: string,
			data: unknown,
			opts: { timeoutMs: number }
		) => Promise<Array<TopicReplyOutcome>>
	): void;

	/**
	 * Start the subscriber and heartbeat independently of onRequest. Wait
	 * for fresh presence and a final SUBSCRIBE acknowledgement on the
	 * current socket. The command connection must stay up during
	 * confirmation. Concurrent callers share one requestTimeoutMs deadline.
	 * Rejects on failure, breaker refusal, timeout or destruction. A stalled
	 * confirmation triggers subscriber recovery. After a disconnect, waits
	 * for restoration and a fresh presence write.
	 */
	ready(): Promise<void>;

	/**
	 * Broadcast a request to every subscriber of `topic` across the cluster
	 * and resolve with the flat list of per-subscriber outcomes - this
	 * instance's own subscribers first, then every other live instance's.
	 * Resolves once every live instance answers. At `timeoutMs`, peer collection
	 * ends after one turn to read buffered replies. Local socket timers may
	 * settle later, including when dispatch starts asynchronously. The total
	 * timer budget is at most twice `timeoutMs`, plus a final event-loop turn.
	 * When presence reads fail, the coordinator
	 * falls back to peers known within `presenceTtlMs`, or waits out one full
	 * `timeoutMs` to discover who answers. The budget includes discovery and
	 * local replies. If the reply subscription is still starting at the
	 * deadline, the coordinator still publishes the request and finishes
	 * without waiting for more replies. A `timeoutMs` above 2147483647 ms
	 * is rejected.
	 * Rejects with RangeError for an oversized request, or Error for an invalid
	 * topic or event, before serving local subscribers or publishing to Redis.
	 */
	broadcast<TReply = unknown>(
		topic: string,
		event: string,
		data?: unknown,
		opts?: { timeoutMs?: number }
	): Promise<Array<TopicReplyOutcome<TReply>>>;

	/** Reject pending readiness checks, stop the subscriber and heartbeat and remove presence. Idempotent. */
	destroy(): Promise<void>;
}

/**
 * Create the topic-broadcast cluster coordinator. Attach it to the platform
 * (`platform.topicBroadcast = createTopicBroadcast(client)`); `bus.wrap`
 * forwards it and the realtime `live.push({ topic })` layer detects it to fan a
 * broadcast-with-reply across the cluster.
 */
export function createTopicBroadcast(
	client: RedisClient | RedisClusterClient,
	options?: TopicBroadcastOptions
): TopicBroadcast;
