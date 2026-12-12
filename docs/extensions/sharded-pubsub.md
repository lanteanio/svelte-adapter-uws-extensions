# Sharded pub/sub bus

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

`createPubSubBus` uses one channel for every message. Redis Cluster forwards each publish to the other nodes over the cluster bus. With many fine-grained topics such as chat rooms or per-user feeds, most nodes spend bandwidth on messages their subscribers do not need. An interrupted cluster link can also cause [delivery gaps](../redis-outages.md#gap-notices-after-lost-pubsub-delivery).

`createShardedBus` (`svelte-adapter-uws-extensions/redis/sharded-pubsub`) is the SPUBLISH/SSUBSCRIBE variant: per-topic channels, dynamic subscription via `follow(topic)` / `unfollow(topic)`, no wildcards. In Redis Cluster, messages stay on the shard that owns each channel rather than fanning out to every node. Pass the adapter's subscription context to the sharded bus hooks so they follow the original wire topic after a prefix gate rewrite.

**Requires Redis 7+ or Valkey 7.2+.** `activate()` runs `INFO server` and
throws on older servers. Use `createPubSubBus` on Redis 6.2.

> **Authorization:** same as the unsharded bus - the sharded variant is a delivery optimization, not an access gate. Gate `follow(topic)` calls and publishes in your handler. See [Authorize every extension call](../operations/authorization.md).

### Setup

<!-- doc-code: ambient names="redis" -->
```js
import { createShardedBus } from 'svelte-adapter-uws-extensions/redis/sharded-pubsub';

export const bus = createShardedBus(redis, {
  shardKey: (topic) => topic.split(':')[0]  // optional grouping
});
```

### Usage

```js
// src/hooks.ws.js
import { bus } from '#lib/server/bus.js';

let distributed;

export async function init({ platform }) {
  await bus.activate(platform);
  distributed = bus.wrap(platform);
}

// Wire follow / unfollow against WebSocket subscribe / unsubscribe:
export const { subscribe, unsubscribe, close } = bus.hooks;

// Or manually:
// await bus.follow('chat:room-7');
// distributed.publish('chat:room-7', 'msg', { text: 'hi' });
// await bus.unfollow('chat:room-7');
```

Activate in `init`, which the adapter runs once at startup, so an activation failure fails startup. In the WebSocket `open` hook, the adapter closes every connection with 1011 for as long as activation fails, and the sharded bus does not retry on its own. `bus.hooks` is the recommended subscription path - it tracks per-`ws` subscription state and refcounts so the bus only `SSUBSCRIBE`s on the first follower per channel and `SUNSUBSCRIBE`s on the last one out. The exported `subscribe` and `subscribeBatch` follow a channel and never decide a topic. Both are marked as plugin side effects, so they do not disarm an armed `authorizeWireSubscribe` server-grant gate: with the gate armed, a client subscribe to an application topic the server did not grant is refused before the hook runs, and a `resume` frame is served only for topics the connection holds. The hooks run, and follow the channel, for the topics the server grants with `platform.subscribe`. A wrapper function such as `(ws, topic, ctx) => bus.hooks.subscribe(ws, topic, ctx)` is app code: the gate steps aside for it, and that function then decides every topic.

### Bulk follow (`followBatch`, `bus.hooks.subscribeBatch`)

`bus.followBatch(topics)` groups the input topics by shard channel and `SSUBSCRIBE`s any new channels in one round trip. Pairs with the adapter's `subscribeBatch` hook (`hooks.ws.subscribeBatch`) so an N-topic subscribe batch lands as one round-trip-per-channel rather than one round-trip-per-topic. The adapter coalesces subscriptions on both initial mount and reconnect.

<!-- doc-code: ambient names="bus" -->
```js
// Sequential calls use one round trip per topic:
const subscribeIndividually = async (ws, topics) => {
  for (const topic of topics) await bus.follow(topic);
};

// Recommended - one round trip per shard channel:
export const { subscribeBatch } = bus.hooks;
```

Single `follow` / `unfollow` keep their existing semantics; `followBatch` is purely additive. Refcount semantics for individual topics match `follow`: each call to `followBatch` bumps every input topic's refcount by 1, and only channel transitions trigger Redis traffic. Empty arrays no-op; duplicate topics in the input collapse to one refcount bump. A batch that would take the instance past `MAX_SHARDED_BUS_TOPICS` distinct topics is refused whole with `SHARDED_TOPIC_CAPACITY_EXCEEDED` and counts none of its topics; topics the instance already follows never count against the cap.

`bus.hooks.subscribeBatch` skips `__`-prefixed topics like the per-topic `subscribe` hook does, and skips topics this `ws` is already following so a duplicate batch from a flaky reconnect doesn't leak refcount. While the call that first counted such a topic is still waiting for Redis, a later `subscribe` or `subscribeBatch` on the same `ws` that skips it waits for that call and fails if it fails. A refused batch rejects the hook and records nothing on the socket, so the adapter denies the batch the way it denies a single subscribe whose hook throws. Both hooks do nothing for a socket whose `close` hook already ran.

### Wire-batched publish (`publishBatched`)

`distributed.publishBatched(messages)` ships **one** SPUBLISH envelope per shard channel per call. Receivers fan out via `platform.publishBatched` so each follower sees **one** WebSocket frame per call.

<!-- doc-code: ambient names="a,b,c,distributed" -->
```js
distributed.publishBatched([
  { topic: 'chat:room1', event: 'msg',     data: a },
  { topic: 'chat:room2', event: 'msg',     data: b },
  { topic: 'audit:org1', event: 'created', data: c }
]);
// With shardKey: (t) => t.split(':')[0], this is two SPUBLISH envelopes
// (one to the 'chat' shard channel, one to 'audit') instead of three.
```

Options are the unsharded bus's: compression defaults off, `{ compress: true }` applies to all peers, and `coalesceKey` selects the last value across the whole call before shard splitting or `relay: false` filtering. Use `publishBatched` for bulk operations; `wrapped.batch(messages)` keeps N separate publishes and their individual compression choices. Every shard envelope is serialized and size-checked before any local delivery or Redis publish; an oversized envelope throws `RangeError` atomically and serialization errors propagate. All-local `relay: false` batches bypass the relay cap. The call then reserves relay queue room for all of its shard envelopes at once before delivering locally. It also throws `RangeError`, before any delivery, when the bus's relay queue cannot admit the whole call: when queued work leaves too little of the queue's 8,192 envelopes or 8 MiB for it, or, even on an idle queue, when its envelopes together exceed `max(8 MiB, maxEnvelopeBytes)` or number more than 8,192. The first kind clears once the queue drains; the second repeats on every attempt, so split such a call. Rejections increment `sharded_pubsub_batch_rejected_total{reason="oversized"|"serialize"|"queue_full"}`.

### Options

| Option | Default | Description |
|---|---|---|
| `channelPrefix` | `'uws:sharded:'` | Prefix for sharded pub/sub channels |
| `shardKey` | `(topic) => topic` | Map a topic to a shard label. The channel is `channelPrefix + shardKey(topic)`. Default: identity (one channel per topic). |
| `maxEnvelopeBytes` | `1048576` (1 MB) | Bound inbound bus envelopes before `JSON.parse` and outbound relays after encoding. Oversized ordinary outbound relays are withheld and reported; local delivery remains intact. `publishBatched` preflights all shard envelopes and throws `RangeError` before any delivery if one exceeds the cap or the relay queue cannot admit them all. Must be a positive integer; an invalid value throws at construction. |
| `breaker` | - | Circuit breaker. With one, the bus publishes `degraded` / `recovered` on `__realtime` for it, shared with any pub/sub bus on the same platform and topic, and exchanges refetch requests on the `__realtime` shard channel, which the Redis user must be allowed (`&uws:sharded:__realtime` with the defaults). Subscribe connections to `__realtime` yourself, e.g. `platform.subscribe(ws, '__realtime')` in `open`; see [Refetch after lost pub/sub delivery](../redis-outages.md#refetch-after-lost-pubsub-delivery) |
| `allowSystemTopics` | `false` | When `false` (default), inbound envelopes addressed to `__`-prefixed topics are dropped. Closes the bus-injection class in shared-Redis deployments. Apps that legitimately bus-relay user-defined `__`-prefixed topics (rare) can opt back in with `true`. |

### When to use which bus

| | `createPubSubBus` | `createShardedBus` |
|---|---|---|
| Supported servers | Redis 6.2+ or Valkey 7.2+ | Redis 7+ or Valkey 7.2+ |
| Topology | standalone or cluster | meaningful only in cluster |
| Channel model | one shared channel | per-topic (or per shard) |
| Subscription | every instance auto-subscribes | dynamic via `follow` / `hooks` |
| Best fit | most apps; broad-interest topics | many fine-grained topics with narrow audiences |

If you don't have a concrete cluster + fine-grained-topics use case, `createPubSubBus` is simpler and sufficient.

**Binary wire across the cluster.** Both buses forward the adapter's binary wire methods (`publishWire` / `sendWire` / `registerWireCodec`), so the cluster-backed cursor and presence plugins keep their compact binary frames instead of falling back to JSON. A stateless codec marked `shared: true` (the byte-identical world-snapshot tier, where every binary subscriber gets the same frame) additionally fans out cluster-wide automatically: a shared `publishWire` relays only the logical `{capability, event, data}` as JSON over the bus, and each receiving instance re-derives the codec by capability and runs its own native fan-out locally with its own per-process wire-id - the binary frame never crosses the bus. Register the codec on every instance through the bus-wrapped platform (`bus.wrap(platform).registerWireCodec(codec)`) at activate, so a relay-receiving instance can re-encode; one that registered it only on the bare platform, or not at all, delivers a correct JSON frame instead. On a multi-worker adapter every worker is such an instance. A registered codec whose `encode` throws on a relayed frame, or returns something other than a `Uint8Array`, `null` or `undefined`, does not lose the frame: every subscriber on that instance receives its JSON envelope, the next frame is encoded again, and the failure is reported as `EXTENSIONS-ERR-PUBSUB-RELAY-CODEC-FAILED` (`EXTENSIONS-ERR-SHARDED-RELAY-CODEC-FAILED` on the sharded bus) once per codec and failure kind per minute, with the rest of that minute counted in one summary event. Each bus tracks up to 1,024 active codec and failure-kind pairs. Further pairs receive JSON with failure reports dropped until a window opens. With that one registration a `shared: true` codec behaves the same on a single instance, across worker threads, and across a Redis-bus cluster, with no per-codec relay wiring. `publishWireBatch`, `sendWireBatch` and `publishGame` pass straight to the adapter, with the adapter's semantics, and are not relayed over Redis, so other instances do not receive them.

**Adapter platform contracts.** `createPubSubBus`, `createShardedBus`, `createNotifyBridge`, and `createPublishRateAggregator` validate the worker platform against an explicit capability contract during `activate(platform)` before opening any Redis subscriber or PostgreSQL `LISTEN` connection. Production uWS uses the default `PLATFORM_CONTRACT` from `svelte-adapter-uws/platform-contract`. For `createTestServer`, pass `platformContract: TEST_PLATFORM_CONTRACT`. For `svelte-adapter-bunserve` or another adapter, pass its declared contract. If a required capability is missing or has the wrong kind, `activate()` rejects with one `PLATFORM_ACTIVATION_FAILED` `TypeError` listing all failures. On the buses, batched, binary-wire, and coalesced receive lanes follow the declared contract instead of per-frame method probes, and relays for undeclared lanes fall back to plain publishes. `wrap()` preserves available methods and provides its own `topic()`, clock, RNG, HLC, `protection`, `closedWsAborts`, and `traceContext` fallbacks (plus `topicEpoch` when a replay tracker is attached before wrapping).

### Distributed tracing

Tracing follows the Platform's tracing provider, the same condition under
which the adapter itself does trace work. When the Platform passed to
`wrap(platform)` / `activate(platform)` has one, a publish runs as a producer
operation, stores the validated W3C `traceparent` / optional `tracestate` of
that operation on the relay envelope, and the receiving instance delivers
locally inside a consumer operation parented on it. `batch` and
`publishBatched` are one producer operation per call; a publish that is not
relayed (`relay: false`, or a `publishWire` whose codec is not shared) opens
none. The context always comes from the Platform: the buses take no
`traceContext` publish option.

Without a provider the buses do no trace work at all: a publish reads no
context and relays an envelope without trace fields, and trace fields on an
inbound envelope are ignored. Envelopes without trace fields remain
valid, so mixed-version clusters interoperate. Even with a provider, delivery
without a valid carried context clears the subscriber's inherited context
for delivery and its async descendants, and creates no consumer operation. Trace fields stay outside
`data`: an application payload property named `traceparent` remains ordinary
application data and is never trusted as transport context.

Every instance drops an inbound envelope above `maxEnvelopeBytes` before
parsing, so when an envelope fits without its trace fields but not with them,
the bus relays it untraced and reports
`redis.pubsub.trace-context.omitted` (`redis.sharded-pubsub.trace-context.omitted`
on the sharded bus) once; the message is delivered, only the correlation is
lost.
