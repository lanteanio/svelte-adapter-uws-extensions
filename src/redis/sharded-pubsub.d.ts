import type { Platform, SubscribeContext, WebSocket } from '#adapter';
import type { PlatformContract } from '#adapter/platform-contract';
import type { RedisClient, RedisClusterClient } from './index.js';
import type { MetricsRegistry } from '../prometheus/index.js';
import type { CircuitBreaker } from '../shared/breaker.js';

export interface SubscribersAggregatorLike {
	subscribersOf(topic: string): number;
}

export interface ShardedBusOptions {
	/** Receiving adapter's worker capabilities. Defaults to the active adapter's production contract. */
	platformContract?: PlatformContract;
	/**
	 * Prefix for sharded pub/sub channels. Each topic maps to
	 * `channelPrefix + shardKey(topic)`.
	 *
	 * @default 'uws:sharded:'
	 */
	channelPrefix?: string;
	/**
	 * Map a topic to a shard label. The channel is
	 * `channelPrefix + shardKey(topic)`. Default is identity --
	 * each topic gets its own channel. Use a coarser shardKey
	 * (e.g. `(topic) => topic.split(':')[0]`) when you want
	 * multiple topics to share a single channel.
	 */
	shardKey?: (topic: string) => string;
	/**
	 * Optional aggregator (typically from `redis/publish-rate`) that
	 * provides cluster-wide subscriber counts. When wired,
	 * `bus.subscribers(topic)` returns the cluster-wide count;
	 * otherwise it returns the local count only.
	 *
	 * Wire `bus.localSubjects(platform)` as the aggregator's
	 * `subjects` source so this bus's followed topics contribute to
	 * the cluster broadcast.
	 */
	subscribersAggregator?: SubscribersAggregatorLike;
	/** Prometheus metrics registry. */
	metrics?: MetricsRegistry;
	/**
	 * Circuit breaker instance. With one, the bus publishes `degraded` /
	 * `recovered` events for it on the `__realtime` topic, local to this
	 * worker, through the announcer it shares with every other bus on the
	 * platform and topic (one event per transition of all their breakers,
	 * shaped by a pub/sub bus's `degradationPolicy`), and a `recovered` event carries `recovery: { refetch: true }`
	 * when messages may have been lost here or on another instance. It
	 * follows the shard channel of `__realtime` for the requests the
	 * instances exchange. Subscribe connections to `__realtime` yourself,
	 * for example with `platform.subscribe(ws, '__realtime')` in `open`.
	 */
	breaker?: CircuitBreaker;

	/**
	 * Bound inbound bus envelopes before `JSON.parse` and outbound relays
	 * after encoding. `publishBatched` throws RangeError before any delivery
	 * when any shard envelope exceeds this cap or the relay queue cannot
	 * admit them all. Other oversized outbound
	 * relays are withheld and reported while local delivery remains intact.
	 * @default 1048576 (1 MB)
	 */
	maxEnvelopeBytes?: number;

	/**
	 * By default, the bus accepts signals (`__signal:<userId>`) from Redis
	 * and drops envelopes for every other `__`-prefixed topic, so that a
	 * foreign publisher on a shared Redis cannot inject `__rpc` or
	 * plugin-internal frames. `false` drops signals too, `true` admits every
	 * `__` topic.
	 */
	allowSystemTopics?: boolean;
}

export interface ShardedBus {
	/**
	 * Recover the exact application input of a publish that carries a commit
	 * callback, for local observers, without serializing it. Other values pass
	 * through unchanged. Forward the received data to the adapter.
	 */
	resolvePublishData(data: unknown): unknown;

	/**
	 * Returns a Platform whose `publish()` / `batch()` / `publishBatched()`
	 * send to Redis via SPUBLISH (and to the local platform). Other Platform
	 * methods (`send`, `sendCoalesced`, `request`, `pressure`, etc.) pass
	 * through unchanged, and one the platform does not have is `undefined` on
	 * the wrapped platform too. Mirrors the shape of
	 * `createPubSubBus().wrap(platform)`.
	 *
	 * `publishBatched` groups its message list by shard channel and ships one
	 * SPUBLISH envelope per channel per call. Receivers fan out via local
	 * `platform.publishBatched` so each subscriber sees one wire frame per
	 * batched envelope; a receiver without it publishes the messages one by
	 * one.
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
	 * Open the subscriber connection. Runs `INFO server` and throws
	 * if the Redis version is older than 7. Idempotent; overlapping calls
	 * share one activation. While `init` runs it waits for a Redis that is
	 * not there yet.
	 */
	activate(platform: Platform): Promise<void>;

	/**
	 * Cancel pending activation and release tracked topics immediately. Drain
	 * queued relays and send final gap notices within a deadline, then close
	 * the old subscribers.
	 */
	deactivate(): Promise<void>;

	/**
	 * Increment the follower count for `topic` and SSUBSCRIBE the
	 * underlying channel if this is the first follower for that
	 * channel. Must be called after `activate()`. Resolves with the local
	 * count retained during an outage or open circuit. The bus repairs
	 * missing subscriptions and signals gaps to local viewers. A confirmed
	 * Redis refusal such as NOPERM rejects and rolls back this call.
	 */
	follow(topic: string): Promise<void>;

	/**
	 * Bulk follow. Each SSUBSCRIBE includes up to 512 new channels,
	 * grouped by slot on Redis Cluster. On Redis Cluster, all callers and
	 * recovery share a limit of 64 in-flight commands per master subscriber.
	 * Refcount semantics for individual topics match `follow`: each call bumps
	 * every input topic's refcount by 1, and only channel transitions trigger
	 * Redis traffic. Empty arrays no-op; duplicate topics in the input collapse
	 * to one refcount bump. During an outage, acknowledged channels stay
	 * live and the bus retries missing channels. A Redis refusal during
	 * admission rejects the entire batch and releases its counts.
	 *
	 * Pairs with the adapter's `subscribeBatch` hook on initial mount
	 * and reconnect.
	 */
	followBatch(topics: string[]): Promise<void>;

	/**
	 * Decrement the follower count for `topic`. SUNSUBSCRIBE the
	 * channel if this was the last follower of any topic mapping to
	 * it.
	 */
	unfollow(topic: string): Promise<void>;

	/**
	 * Snapshot every topic this bus is currently following with its
	 * local subscriber count from the supplied platform. Topics with 0
	 * local subscribers are omitted. Use as the `subjects` callback on
	 * `createPublishRateAggregator` so the aggregator can broadcast
	 * subscriber counts cluster-wide.
	 *
	 * Topics subscribed outside the bus's hooks (raw `ws.subscribe`
	 * bypass) are not enumerated; they will not propagate cluster-wide
	 * via this path.
	 */
	localSubjects(platform: Platform): Array<{ topic: string; count: number }>;

	/**
	 * Cluster-wide subscriber count for a topic. Returns
	 * `aggregator.subscribersOf(topic)` when a `subscribersAggregator`
	 * was wired; otherwise returns the local count
	 * (`platform.subscribers(topic)`).
	 *
	 * Eventually-consistent within the aggregator's `publishInterval`
	 * for the remote contribution; the local read is always live. For
	 * exact counts, track a Redis SET cluster-wide and `SCARD` it.
	 */
	subscribers(topic: string): number;

	/**
	 * Ready-made WebSocket hooks. `subscribe` calls `follow`,
	 * `subscribeBatch` calls `followBatch` (skipping `__`-prefixed
	 * topics like `subscribe` does), `unsubscribe` calls `unfollow`,
	 * `close` unfollows every topic the connection had subscribed to.
	 * Both subscribe hooks keep local follows during an outage or open
	 * circuit and share the outcome of a pending channel subscription.
	 * A confirmed Redis refusal during admission rejects the hook.
	 * When a prefix gate rewrites a topic, the bus follows the original
	 * wire topic carried in the subscribe context. Subscribe hooks never read
	 * a replay store, so replay-store outages do not reject subscriptions;
	 * `activate()` coordinates subscribe-ack generations with `platform.replay`
	 * and `resumeHook()`.
	 *
	 * `subscribe` and `subscribeBatch` are marked as plugin side effects,
	 * so exporting them as-is does not count as the app taking over the
	 * topic decision: with `authorizeWireSubscribe` armed, the server-grant
	 * gate stays in force for every application topic. A wrapper function
	 * is app code and is not marked; the gate steps aside for it as the
	 * adapter documents. An app that exports `upgrade` arms the gate by
	 * default, so it decides in such a wrapper or grants topics with
	 * `platform.subscribe`.
	 */
	hooks: {
		subscribe(ws: WebSocket<any>, topic: string, ctx: SubscribeContext): Promise<void>;
		subscribeBatch(ws: WebSocket<any>, topics: string[], ctx: SubscribeContext): Promise<void>;
		unsubscribe(ws: WebSocket<any>, topic: string, ctx: SubscribeContext): Promise<void>;
		close(ws: WebSocket<any>, ctx: { platform: Platform }): Promise<void>;
	};
}

/**
 * Create a sharded pub/sub bus. SPUBLISH and SSUBSCRIBE require Redis 7+
 * or Valkey 7.2+. Use `createPubSubBus` on older servers.
 */
export function createShardedBus(client: RedisClient | RedisClusterClient, options?: ShardedBusOptions): ShardedBus;
