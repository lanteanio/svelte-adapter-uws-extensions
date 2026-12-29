# Sharded pub/sub bus

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

A batch on either Redis bus keeps the sequence and epoch of each stored event. The receiver can reuse the last replay topic it recognized without skipping any of its events. An application-supplied epoch on another entry does not mark its topic as replay-backed.

`createPubSubBus` uses one channel for every message. Redis Cluster forwards each publish to the other nodes over the cluster bus. With many fine-grained topics such as chat rooms or per-user feeds, most nodes spend bandwidth on messages their subscribers do not need. An interrupted cluster link can also cause [delivery gaps](../redis-outages.md#gap-notices-after-lost-pubsub-delivery). A link that is too slow [fills the memory of the nodes](../redis-outages.md#memory-of-the-cluster-links) unless you set a limit.

`createShardedBus` (`svelte-adapter-uws-extensions/redis/sharded-pubsub`) is the SPUBLISH/SSUBSCRIBE variant: per-topic channels, dynamic subscription via `follow(topic)` / `unfollow(topic)`, no wildcards. In Redis Cluster, messages stay on the shard that owns each channel rather than fanning out to every node. Pass the adapter's subscription context to the sharded bus hooks so they follow the original wire topic after a prefix gate rewrite.

Like the [pub/sub bus](pubsub.md), the sharded bus keeps its `setImmediate` referenced until the flush runs. An otherwise idle server can send a batch queued by a timer without waiting for more traffic. Ready sockets can still share a pipeline.

**Requires Redis 7+ or Valkey 7.2+.** `activate()` runs `INFO server` and
throws on older servers. Use `createPubSubBus` on Redis 6.2.

For Redis Cluster or Valkey Cluster, [wrap an ioredis Cluster](redis.md#redis-cluster-and-valkey-cluster) and pass it to `createShardedBus`.

> **Authorization:** same as the unsharded bus - the sharded variant is a delivery optimization, not an access gate. Gate `follow(topic)` calls and publishes in your handler. See [Authorize every extension call](../operations/authorization.md).

### Setup

<!-- doc-code: ambient names="redis" -->
```js
import { createShardedBus } from 'svelte-adapter-uws-extensions/redis/sharded-pubsub';

export const bus = createShardedBus(redis, {
  shardKey: (topic) => topic.split(':')[0]  // optional grouping
});
```

If the ioredis client has a `keyPrefix` of its own, Redis sees it in front of
`channelPrefix`. Topics stay as they are.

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
export const { unsubscribe, close } = bus.hooks;

export function subscribe(ws, topic, ctx) {
  // The topics clients may join. bus.hooks.subscribe only follows them.
  if (!topic.startsWith('chat:')) return 'FORBIDDEN';
  return bus.hooks.subscribe(ws, topic, ctx);
}

// Or manually:
// await bus.follow('chat:room-7');
// distributed.publish('chat:room-7', 'msg', { text: 'hi' });
// await bus.unfollow('chat:room-7');
```

Activate in `init`. There it [waits for a Redis that is not there
yet](../redis-outages.md#starting-while-redis-is-away), and until then `follow()`
and the subscribe hooks reject with `BUS_NOT_ACTIVE`. Any other failure, such as
Redis 6 or a wrong password, stops the start. If you activate in the WebSocket
`open` hook, the adapter closes each connection with 1011 while activation
fails, and the sharded bus does not try again on its own.

Call `await bus.deactivate()` to [drain queued relays and send final gap
notices](../relay-metrics.md) within a deadline before closing the subscribers.
[`redis.quit()`](../operations/shutdown.md) calls it as well.

**Subscriptions.** Use `bus.hooks` to track subscriptions per `ws` and
maintain reference counts. The first follower triggers `SSUBSCRIBE` and
the last departure triggers `SUNSUBSCRIBE`. The bus remembers the channel
selected by `shardKey` on first follow, so releasing a topic during cleanup
does not call the mapping function again. The subscribe hooks never read a
replay store, so replay-store outages do not reject subscriptions; `activate()`
coordinates subscribe-ack generations when `platform.replay` is attached (see
[Session resumption](redis-replay.md#session-resumption-resumehook)).

**Redis outages after activation.** A resolved `follow(topic)` means the bus
counted the topic locally. If Redis is unreachable, a command times out,
the slot owner is unavailable, or the breaker is open, local delivery
continues. The bus keeps the channel wanted. Further followers of that
channel are admitted immediately. A known disconnect, a slot without a
reachable owner or an open breaker skips the command. A follow counts as a
breaker failure if its command was sent and failed or timed out. A follow
that sends nothing is no failure: it says nothing about Redis, so it leaves
the breaker as it is and gives back a probe it took. If a custom breaker's
`guard()` returns no [release function](breaker.md#custom-redis-observers), the
probe cannot be given back and counts as failed. An outage still opens the
breaker through the publishes, replay writes and heartbeats that fail.

The bus tries missing channels again when the subscriber or breaker recovers
and on a timer starting at one second, doubling up to 30 seconds. An open
breaker does not hold this up. Its probe publishes on the `__realtime` shard
channel, and rooms return even if Redis refuses that channel. On Cluster the
bus checks the slot owner and restores only the affected channels. A channel
Redis refuses during repair is reported once per failure streak and retried.
The last `unfollow` or socket departure cancels the demand. Do not retry a
resolved follow. Each call adds a count.

Peers' messages during the gap are not replayed. After repair, the bus
sends [gap notices](../redis-outages.md#gap-notices-after-lost-pubsub-delivery)
on affected topics so viewers can reload current state. A standalone
reconnect covers all followed topics as their channels return. A channel
that remains unavailable does not delay notices for restored channels.
A Redis refusal such as `NOPERM` during initial admission still rejects
and rolls back that call's counts.
An inactive bus, the topic limit, a throwing `shardKey` and deactivation
during the command still reject.

**Failover.** A master that a failover turns into a replica still accepts
shard subscriptions. The bus reads the slot owners from one node about every
ten seconds while it holds a channel, moves its channels to the new master and
closes the connection to the old one. Until a channel has moved, the old
connection keeps delivering it. Messages published while Redis itself changes
the master can be lost, and the bus sends a gap notice for each channel then.

**Slot moves.** If the first follow of a channel reaches its old master,
the bus refreshes the slot map and retries on the new owner. Other slots
on the old connection stay subscribed. When a client `commandTimeout`
rejects an `SSUBSCRIBE` early while the command stays queued, the bus
keeps the command counted until its reply arrives. Neither a message nor
a server-initiated `SUNSUBSCRIBE` for a moved slot frees its place or
settles a waiting follow. The bus checks the slot owner,
undoes any unconfirmed subscription and retries. If the command is still
queued on the confirmed owner after five seconds, the bus replaces that
connection and restores its subscriptions.

If the slot map cannot be read, the bus keeps existing subscriptions live
and checks the timed-out slots before sending more subscribe commands.
Cleanup still counts unanswered commands against the same limit. If the
queue stays full for five seconds while cleanup needs space, the bus
replaces that connection. A temporary reply such as `CLUSTERDOWN` leaves
the follow counted for automatic repair.

**Authorization.** The exported `subscribe` and `subscribeBatch` follow
channels as plugin side effects. An armed `authorizeWireSubscribe` gate
still refuses ungranted topics before the hook runs. The gate is armed by
default [behind an `upgrade` hook](../operations/authorization.md#client-subscriptions-behind-an-upgrade-hook).
A `resume` frame covers only held topics. The hooks follow channels granted
through `platform.subscribe`. With public topics, viewers can request the
presence list and cursor positions of a room without joining it.

A wrapper such as `(ws, topic, ctx) => bus.hooks.subscribe(ws, topic, ctx)`
is application code. The gate steps aside, so that function must authorize
every topic. If you export `subscribeBatch`, the adapter calls it for single
subscriptions too and never calls `subscribe`, so check the topics there:

```js
// src/hooks.ws.js
import { bus } from '#lib/server/bus.js';

export async function init({ platform }) {
  await bus.activate(platform);
}

export async function subscribeBatch(ws, topics, ctx) {
  const allowed = topics.map((topic) => topic.startsWith('chat:'));
  const keep = (_value, i) => allowed[i];
  // Follow only the allowed topics.
  await bus.hooks.subscribeBatch(ws, topics.filter(keep), {
    ...ctx, wireTopics: ctx.wireTopics?.filter(keep)
  });
  return Object.fromEntries(topics.map((topic, i) => [topic, allowed[i] || 'FORBIDDEN']));
}

export const { unsubscribe, close } = bus.hooks;
```

### Bulk follow (`followBatch`, `bus.hooks.subscribeBatch`)

`bus.followBatch(topics)` groups topics by shard channel. Each `SSUBSCRIBE`
includes up to 512 new channels. Standalone Redis receives the chunks in
sequence. Redis Cluster requires a separate command for each slot, so a
batch spanning 140 slots needs at least 140 commands. On Redis Cluster,
each master subscriber connection runs up to 64 subscription and cleanup
commands at once across all callers, retries and recovery. Those
dedicated connections never use automatic pipelining. Your own connections
keep their settings. The adapter's `subscribeBatch` hook groups
subscriptions on both initial mount and reconnect.

A timeout leaves the follow counted. The bus keeps acknowledged channels
and retries only unconfirmed and unsent channels. A confirmed refusal such
as `NOPERM` rejects the whole call, including a call waiting on an earlier
follow that Redis refused. Each caller releases only its own counts.
A new follower retries a refused channel even if a previous socket is
still releasing its count. A pending follow rejects with `BUS_DEACTIVATED`
if the bus shuts down while that follow waits for cleanup.

Closing a socket or rolling back a refused call releases the channels no
other follower needs and cancels their repair. Standalone Redis receives up
to 512 channels per `SUNSUBSCRIBE`, in order. On Cluster the bus groups them
by owner and slot within the same 64-command limit. When a socket closes,
one slow master does not hold up the others. A follower that returns during
cleanup keeps its subscription or gets a new one on the current slot owner.

Redis may still run a command after its client timeout. The command keeps
its place in the limit until the reply arrives, and cleanup covers its
channels. If it is still queued after five seconds, the bus replaces that
connection and restores the channels still in use.

<!-- doc-code: ambient names="bus" -->
```js
// Sequential calls wait for each follow.
const subscribeIndividually = async (ws, topics) => {
  for (const topic of topics) await bus.follow(topic);
};

// Let the bus group new channels and schedule the commands.
// Wrap the hook as shown above to decide which topics clients may join.
export const { subscribeBatch } = bus.hooks;
```

Each `followBatch` adds one count per distinct input topic. Only channel
transitions trigger Redis traffic. An empty array changes nothing. A batch
that would exceed `MAX_SHARDED_BUS_TOPICS` distinct topics on this instance
rejects with `SHARDED_TOPIC_CAPACITY_EXCEEDED` and adds no counts. Existing
topics consume no additional capacity.

`bus.hooks.subscribeBatch` skips `__`-prefixed topics and topics already
counted for that socket. Both subscribe hooks share the result of a pending
subscription on the same channel. A rejected batch leaves no new topics on
the socket. Both hooks ignore a socket whose `close` hook already ran.

### Wire-batched publish (`publishBatched`)

`distributed.publishBatched(messages)` ships **one** SPUBLISH envelope per shard channel per call. Receivers deliver a shard envelope of one message outside the receiver's egress limits, and fan out a shard batch of two or more via `platform.publishBatched` so each follower sees **one** WebSocket frame per call (which counts against the receiver's egress limits).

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

Use `publishBatched` for bulk operations. Compression defaults off and
`{ compress: true }` applies to all peers. `coalesceKey` selects the last
value across the whole call before shard splitting or `relay: false`
filtering. `wrapped.batch(messages)` keeps separate publishes and
individual compression choices.

The bus serializes and checks every shard envelope and reserves room for
the whole call before local or Redis delivery. Serialization errors
propagate. A call with only `relay: false` messages bypasses the relay cap.
If local delivery throws, the call's relays are withdrawn, also when the bus
[shuts down](../relay-metrics.md) during that delivery.

| Reason for `RangeError` | What to do |
| --- | --- |
| A shard envelope exceeds `maxEnvelopeBytes`. | Reduce that envelope's payload. |
| Queued work leaves too little of the 8192 envelopes or 8 MiB. | Retry after the queue drains. |
| The call alone exceeds 8192 envelopes or `max(8 MiB, maxEnvelopeBytes)`. | Split the call. Retrying unchanged also fails on an idle queue. |

Rejections increment `sharded_pubsub_batch_rejected_total{reason="oversized"|"serialize"|"queue_full"}`.

### Options

| Option | Default | Description |
|---|---|---|
| `channelPrefix` | `'uws:sharded:'` | Prefix for sharded pub/sub channels |
| `shardKey` | `(topic) => topic` | Map a topic to a shard label. The channel is `channelPrefix + shardKey(topic)`. Default: identity (one channel per topic). |
| `maxEnvelopeBytes` | `1048576` (1 MB) | Bound inbound bus envelopes before `JSON.parse` and outbound relays after encoding. Oversized ordinary outbound relays are withheld and reported; local delivery remains intact. `publishBatched` preflights all shard envelopes and throws `RangeError` before any delivery if one exceeds the cap or the relay queue cannot admit them all. Must be a positive integer; an invalid value throws at construction. |
| `breaker` | - | Circuit breaker. With one, the bus publishes `degraded` / `recovered` on `__realtime` for it, shared with any pub/sub bus on the same platform and topic, and exchanges refetch requests on the `__realtime` shard channel, which the Redis user must be allowed (`&uws:sharded:__realtime` with the defaults). Subscribe connections to `__realtime` yourself, e.g. `platform.subscribe(ws, '__realtime')` in `open`; see [Refetch after lost pub/sub delivery](../redis-outages.md#refetch-after-lost-pubsub-delivery) |
| `allowSystemTopics` | - | By default, the bus accepts [signals](pubsub.md#signals) from Redis and drops envelopes for every other `__`-prefixed topic, so that a foreign publisher on a shared Redis cannot inject `__rpc` or plugin-internal frames. `false` drops signals too. `true` admits every `__` topic. |

### When to use which bus

| | `createPubSubBus` | `createShardedBus` |
|---|---|---|
| Supported servers | Redis 6.2+ or Valkey 7.2+ | Redis 7+ or Valkey 7.2+ |
| Topology | standalone or cluster | meaningful only in cluster |
| Channel model | one shared channel | per-topic (or per shard) |
| `systemChannel` option | Controls automatic `degraded` and `recovered` notifications | Unsupported, omit this option |
| Subscription | every instance auto-subscribes | dynamic via `follow` / `hooks` |
| Best fit | most apps; broad-interest topics | many fine-grained topics with narrow audiences |

If you don't have a concrete cluster + fine-grained-topics use case, `createPubSubBus` is simpler and sufficient.

### Binary wire across the cluster

Both buses forward `publishWire`, `sendWire` and `registerWireCodec`.
Clustered cursor and presence plugins keep their compact binary frames.

Mark a stateless codec `shared: true` when all binary subscribers receive
the same frame. A shared `publishWire` sends only `{capability, event, data}`
as JSON over the bus. Each receiver looks up its codec by capability and
encodes locally with its own process wire ID.

At activation, register the codec through the wrapped platform on every
worker: `bus.wrap(platform).registerWireCodec('ticks:', codec)`, or
`registerWireCodec(codec)` for a codec that names its own `sharedPrefix`. A
worker that registered the codec only on the bare platform or skipped
registration delivers JSON instead.

**Encoding failures on a receiving worker.** When a worker re-encodes a
Redis frame, its local subscribers receive JSON if `encode` throws or returns
anything other than `Uint8Array`, `null` or `undefined`. The next frame gets
another encoding attempt. On the originating worker, `publishWire` can
throw before the bus queues a Redis message.

The regular bus reports `EXTENSIONS-ERR-PUBSUB-RELAY-CODEC-FAILED` and
the sharded bus reports `EXTENSIONS-ERR-SHARDED-RELAY-CODEC-FAILED`.
Each reports once per codec and failure kind per minute and summarizes
the rest. A bus tracks up to 1024 active pairs. Additional pairs still
receive JSON, with failure reports dropped until a window opens.

`publishWireBatch`, `sendWireBatch` and `publishGame` pass straight to
the adapter. Redis does not relay them to other instances.

### Adapter platform contracts

`createPubSubBus`, `createShardedBus`, `createNotifyBridge`, and `createPublishRateAggregator` validate the worker platform against an explicit capability contract during `activate(platform)` before opening any Redis subscriber or PostgreSQL `LISTEN` connection. Production uWS uses the default `PLATFORM_CONTRACT` from `svelte-adapter-uws/platform-contract`. For `createTestServer`, pass `platformContract: TEST_PLATFORM_CONTRACT`. For `svelte-adapter-bunserve` or another adapter, pass its declared contract. If a required capability is missing or has the wrong kind, `activate()` rejects with one `PLATFORM_ACTIVATION_FAILED` `TypeError` listing all failures. If the listed members are missing on a platform returned by `wrap()`, the adapter is newer than this package: update both together. On the buses, batched, binary-wire, and coalesced receive lanes follow the declared contract instead of per-frame method probes, and relays for undeclared lanes fall back to plain publishes. `wrap()` preserves available methods and provides its own `topic()`, clock, RNG, HLC, `protection`, `closedWsAborts`, and `traceContext` fallbacks (plus `topicEpoch` when a replay tracker is attached before wrapping).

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
