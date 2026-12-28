# Pub/sub bus

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

[Use the bus with presence and the registry in one hooks file](combined-hooks.md).

For Redis Cluster or Valkey Cluster, [wrap an ioredis Cluster](redis.md#redis-cluster-and-valkey-cluster) and pass it to `createPubSubBus`.

Both Redis buses distinguish events from a replay store from ordinary publishes. When you supply a positive sequence number and a valid epoch, both travel with the event. They do not, on their own, mark its topic as replay-backed. Use the replay store to save the event and publish it.

When a replay store is attached to `platform.replay`, `activate()` coordinates subscribe-ack generations automatically without reading the replay store on subscribe; see [Session resumption](redis-replay.md#session-resumption-resumehook).

Distributes `platform.publish()` calls across multiple server instances via Redis pub/sub. Each instance publishes locally AND to Redis. Incoming Redis messages are forwarded to the local platform with echo suppression (messages originating from the same instance are dropped on receive, keyed by an instance ID each bus picks when it is created, so every worker of a multi-worker adapter is an instance of its own).

The bus combines publishes from the same turn into bounded Redis pipelines. A referenced immediate flushes the queue after socket handlers run, so an event published by a timer can leave an idle server without waiting for more traffic. Within one activation, the queue waits for the current flush to finish before starting the next one.

> **Authorization:** the bus delivers whatever publishes arrive to whoever is subscribed. It does not gate topic-subscribe or topic-publish. If a topic should be limited to a subset of users, enforce that in your subscribe / message handler. See [Authorize every extension call](../operations/authorization.md).

### Setup

```js
// src/lib/server/bus.js
import { redis } from './redis.js';
import { createPubSubBus } from 'svelte-adapter-uws-extensions/redis/pubsub';

export const bus = createPubSubBus(redis);
```

### Usage

```js
// src/hooks.ws.js
import { bus } from '#lib/server/bus.js';

let distributed;

export async function open(ws, ctx) {
  // Activates the Redis subscriber (idempotent) AND subscribes the
  // connection to the bus's systemChannel so degraded / recovered
  // events reach it. One line, zero ceremony.
  await bus.hooks.open(ws, ctx);
  // Wrapped platform: publish() reaches local clients AND every other instance.
  distributed = bus.wrap(ctx.platform);
}

export function message(ws, { data, platform }) {
  const msg = JSON.parse(Buffer.from(data).toString());
  distributed.publish('chat', 'message', msg);
}
```

If your open hook does nothing else, drop the ceremony entirely:

```js
// src/hooks.ws.js
import { bus } from '#lib/server/bus.js';

export const { open } = bus.hooks;
```

The platform returned by `bus.wrap()` on either bus also has `relayCoalesced(topic, event, data?, coalesceKey?)`, which sends a latest-value update to other instances and workers without delivering it on this worker. It returns `true` when the relay queue accepts the value and `false` when the envelope cap or the queue refuses it. Names are validated like `publish`, nullish data is sent as `null`, and data with no JSON form throws `TypeError`.

A receiving instance sends each local subscriber the latest value per key. It
also hands every received value once to `svelte-realtime`, with or without a
local subscriber, so effects, derived streams, aggregates and outbound webhooks
can see all of them. This needs a `svelte-realtime` version that watches
coalesced relays. On the sharded bus the instance has to follow the topic.

### Signals

`ctx.signal(userId, event, data)` of `svelte-realtime` publishes on
`__signal:<userId>`. Both buses carry it to the other instances. The other
workers of the same process get it through the adapter, which works without an
active bus and while Redis is down, and they ignore the copy from Redis. On the
sharded bus an instance has to follow the topic, which needs a
`svelte-realtime` version that does so.

Whoever can publish on the bus channel can send a signal to a user, as it can
any event on an application topic. With `allowSystemTopics: false` the bus
drops signals from Redis, and they stay within the sending process. It does not
count them as parse errors.

### Local publish middleware

Middleware on the platform passed to `bus.wrap(platform)` receives the
application's own `data`. Only a publish with an `onCommit` callback hands it
a stand-in that keeps one JSON form for local delivery and the Redis relay.
`bus.resolvePublishData(data)` returns the application value by identity in
both cases, without calling getters or `toJSON`. Use the result for local
observers and authorization checks.

Forward the incoming `data` unchanged to the adapter.
For batches, resolve each entry's data separately. Use the same bus that
wrapped the platform, including during nested publications.

### Metering deliveries

An observer installed with `platform.observeDelivery`, on the wrapped platform
or on the one below it, is asked on its own worker: about events published
there and about events the bus brings from other instances. An event it
refuses is still sent to the other instances. Install one on every worker.

### Multi-worker adapters

Both buses reach the other workers of a process through Redis, as they reach other instances. The wrapped platform exposes the adapter's `platform.processId` when it has one, and the buses drop incoming envelopes stamped with this process's id. A multi-worker adapter refuses a publish that would draw its per-worker sequence counter, so pass `{ seq: false }` for volatile events or the seq an ordered source allocated. See [worker and process delivery](../worker-delivery.md) for batching, oversized envelopes, replay and the presence, cursor and groups modules.

<!-- doc-code: ambient names="distributed,pos,todo" -->
```js
distributed.publish('cursor:42', 'move', pos, { seq: false });
distributed.topic('todos').created(todo, { seq: false });
```

### Wire-batched publish (`publishBatched`)

When a single request publishes many events at once - bulk imports, room state resets, audit fanouts - use `publishBatched` instead of a `publish` loop. It ships **one** Redis envelope for the whole batch. A receiver delivers multiple events together through `platform.deliverReceivedBatch`, falling back to `platform.publishBatched`. An adapter with neither method delivers each event separately.

<!-- doc-code: ambient names="a,b,c,distributed" -->
```js
distributed.publishBatched([
  { topic: 'org:42:items', event: 'updated', data: a },
  { topic: 'org:42:items', event: 'updated', data: b },
  { topic: 'org:42:audit',  event: 'created', data: c }
]);
```

Trade-offs vs `wrapped.publish` in a tight loop:

- **Redis publish count drops linearly with batch size.** A 50-message batch is one PUBLISH on the wire instead of 50 - around 50x reduction on the bulk-import profile, ~3x on small disjoint batches (measured in `bench/01-publish-batched-bus.mjs`).
- **Per-subscriber wire frames drop too.** A subscriber receives one frame containing N events instead of N frames containing one event each.
- **Per-message `relay: false` is honored.** Flagged messages still publish locally but are excluded from the Redis envelope.
- **Egress limits apply on the receiver unless its adapter has `deliverReceivedBatch`.** Without it, a receiver's own topic or tenant egress limit can refuse a relayed batch of two or more messages. Relayed `publish` calls, batches of one, and every relayed batch on an adapter with `platform.deliverReceivedBatch` are exempt. Raise the limit, or use `publish` when every instance must deliver.

`publishBatched(messages, { compress: true })` opts the whole batch into
compression locally and on peers. Omitted or false stays uncompressed,
including individual-publish fallbacks. The last occurrence of each
`coalesceKey` survives at its original position before relay filtering or
shard splitting.

The bus serializes, size-checks and reserves room for the relay envelope
before any local delivery or Redis publish. Serialization errors propagate.
Oversized envelopes and a full queue throw `RangeError` without delivering
anything. Retry a full queue once it drains. Messages all marked
`relay: false` bypass this relay cap. Rejections increment
`pubsub_batch_rejected_total{reason="oversized"|"serialize"|"queue_full"}`.

If local delivery throws, the call's relay is withdrawn, also when the bus
[shuts down](../relay-metrics.md) during that delivery.

`wrapped.batch(messages)` keeps N independent publishes and each entry's compression choice, as ordinary `publish` does. Upgrade all receivers before relying on cross-instance `compress: false`. Use `publishBatched` for wire batching.

### Options

| Option | Default | Description |
|---|---|---|
| `channel` | `'uws:pubsub'` | Redis channel name |
| `systemChannel` | `'__realtime'` | Topic for auto-emitted `degraded` / `recovered` events. `null` or `false` to disable. Requires a `breaker` |
| `onDegraded` | - | Server-side handler invoked once when the breaker leaves the healthy state |
| `onRecovered` | - | Server-side handler invoked once when the breaker returns to the healthy state |
| `degradationPolicy` | - | A `createDegradationPolicy()` result (from `svelte-adapter-uws-extensions/degradation`). When the breaker degrades, the bus ships the policy's precomputed client mitigation alongside the `degraded` event and de-herds the push, so clients act on the recommendation spread across the cooldown instead of all retrying at t+0. See [Proactive degradation policy](#proactive-degradation-policy) |
| `maxEnvelopeBytes` | `1048576` (1 MB) | Bound inbound bus envelopes before `JSON.parse` and outbound relays after encoding. Oversized ordinary outbound relays are withheld and reported; local delivery remains intact. `publishBatched` preflights every relay envelope and throws `RangeError` before any delivery if one exceeds the cap or the relay queue cannot admit the call. Also available on `createConnectionRegistry`, `createGroup` and `createPresence`, where it bounds both directions: registry and groups throw; presence warns and drops. Must be a positive integer; an invalid value throws at construction. |
| `allowSystemTopics` | - | By default, the bus accepts [signals](#signals) and the configured `systemChannel` (default `__realtime`) from Redis and drops envelopes for every other `__`-prefixed topic, so that a foreign publisher on a shared Redis cannot inject `__rpc` or plugin-internal frames. `false` drops signals too. `true` admits every `__` topic. |

See [Notifying clients of degradation](../operations/failure-handling.md#notifying-clients-of-degradation) for the full pattern.

### API

| Method | Description |
|---|---|
| `bus.wrap(platform)` | Returns a new Platform whose `publish()`, `batch()`, and `publishBatched()` send to Redis + local. Other Platform members (`send`, `prepareSend`, `sendCoalesced`, `request`, `observeDelivery`, `pressure`, `ready`, etc.) pass through unchanged, and a method the platform does not have is `undefined` on the wrapped platform too. App-stashed convention slots (`platform.replay` for svelte-realtime's auto-replay routing) are forwarded as live getters so framework discovery survives the wrap on the cron seam |
| `bus.hooks` | Ready-made WebSocket hooks. `open(ws, ctx)` activates the Redis subscriber (idempotent) AND subscribes `ws` to the bus's `systemChannel` so `degraded` / `recovered` events are delivered. That server-side tracked subscribe bypasses application authorization and charges the adapter's registry, cap, codec cohort and subscription counter; on a bus with a `breaker` a refusal is reported once as `EXTENSIONS-ERR-PUBSUB-SYSTEM-CHANNEL-REFUSED`. When the bus cannot activate (Redis refuses the SUBSCRIBE, or the breaker is open) the hook still resolves and the connection stays open with local delivery; the failure is reported once per failure streak as `EXTENSIONS-ERR-PUBSUB-SUBSCRIBE`. Destructure for one-line `hooks.ws.js` wiring: `export const { open } = bus.hooks;` |
| `bus.activate(platform)` | Start the Redis subscriber (idempotent; overlapping calls share one activation). While `init` runs it [waits for a Redis that is not there yet](../redis-outages.md#starting-while-redis-is-away). Otherwise it rejects when the activation fails, which the bus then retries until `deactivate()`: on a timer that backs off from 1 to 30 seconds, on the next call, and as soon as its breaker admits a probe or recovers. Equivalent to the subscriber half of `bus.hooks.open`; prefer `bus.hooks.open` for new code |
| `bus.deactivate()` | Cancel any pending activation, [drain queued relays and send final gap notices](../relay-metrics.md) within a deadline, then close the old subscriber. [`redis.quit()`](../operations/shutdown.md) calls it as well |

## Proactive degradation policy

When the breaker trips, the bus already emits a `degraded` event - but on its own each client just learns "something is degraded" and typically retries immediately, the worst response under load. A degradation policy precomputes the recommended client action for the failure and ships it WITH the event, de-herded so the resulting client retries spread across the cooldown:

<!-- doc-code: ambient names="breaker,redis" -->
```js
import { createPubSubBus } from 'svelte-adapter-uws-extensions/redis/pubsub';
import { createDegradationPolicy } from 'svelte-adapter-uws-extensions/degradation';

const bus = createPubSubBus(redis, {
  breaker,
  degradationPolicy: createDegradationPolicy({
    mitigation: {
      rpcs: ['orders/create'],     // treat these as unavailable while degraded
      retryAfterMs: 8000,          // how long the client should hold off
      messageKey: 'orders.unavailable', messageParams: { service: 'Redis' }
    }
    // jitterMs defaults to min(retryAfterMs / 4, 5000); override to tune the spread
  })
});
```

The `degraded` event carries the mitigation to the svelte-realtime `degradation` store. Mitigation and recovery notices accept bounded `messageKey` and `messageParams` for application-owned display-language catalogs. See [Degradation notices](../degradation-notices.md) for field limits and observable transitions. The application renders the affected capability and follows the supplied retry guidance. `mitigation` may be a function `(transition) => envelope` for dynamic policies, and an optional `recovery` envelope tells the clients what to do afterwards. `jitterMs` and `recoveryJitterMs` spread the `degraded` and the `recovered` event over that many milliseconds. Each works on its own, without `mitigation` or `recovery`: set `recoveryJitterMs` when the clients of a large app must not all load their data again at once. A throwing policy never breaks the degraded/recovered emit, and with no policy the event is unchanged.
