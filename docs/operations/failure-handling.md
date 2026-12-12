# Failure handling

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Every Redis and Postgres extension accepts an optional `breaker` option - a shared [circuit breaker](../extensions/breaker.md) that tracks backend health across all extensions wired to it. When the breaker trips, each extension degrades differently depending on whether the operation is critical or best-effort:

| Extension | Awaited operations (join, consume, publish) | Fire-and-forget operations |
|---|---|---|
| **Pub/sub bus** | `wrap().publish()` keeps local delivery | Relay flush is skipped; configured metrics record breaker refusal and affected messages |
| **Presence** | `join()` / `leave()` throw `CircuitBrokenError` | Heartbeat refresh and stale cleanup are skipped |
| **Replay buffer** | `publish()` / `replay()` / `seq()` throw `CircuitBrokenError` | - |
| **Rate limiting** | `consume()` throws `CircuitBrokenError` (fail-closed - requests are blocked, not allowed through) | - |
| **Broadcast groups** | `join()` throws `CircuitBrokenError`; `leave()` ends the local membership and leaves the roster removal to the heartbeat after recovery | Heartbeat refresh is skipped |
| **Cursor** | `purgeUser()` can finish pending deletions even when the circuit is open. It leaves breaker state unchanged and reports unconfirmed erasure as `ERASURE_INCOMPLETE`. | Hash writes and cross-instance relay are skipped; local throttle continues |
| **LISTEN/NOTIFY** | `activate()` throws; auto-reconnect retries on its own interval | - |

A **healthy** breaker admits requests. After `failureThreshold` consecutive failures, it becomes **broken** and throws `CircuitBrokenError` on new requests. After `resetTimeout`, it starts **probing** with up to `probeConcurrency` concurrent requests (default 1). A successful probe restores normal traffic. See [Circuit breaker](../extensions/breaker.md) for configuration.

A relay, snapshot, heartbeat or erasure batch that Redis answers with a refused command (READONLY after a failover, OOM, NOPERM) counts as a failure even though the pipeline itself resolves: the pub/sub and sharded relay flushes, cursor snapshot writes and removals, the registry and presence heartbeats and presence `purgeUser` report it to the breaker; the groups heartbeat reports a failed beat; presence and cursor `purgeUser` do not count what Redis refused to delete as erased; and relayed-message counters count only what went out. The group join TTL refresh stays best-effort.

### Subscriptions across a reconnect

Every subscriber connection a module opens through the client's `duplicate()` restores its own channels after a reconnect instead of leaving that to ioredis. Redis disconnects a client that loses access to a channel it is subscribed to, so an ACL change is itself a reconnect, and the re-subscribe that follows is refused with `NOPERM`; left to ioredis, that refusal is an unhandled rejection, which ends a Node process in the default mode. Here the channels Redis still accepts come back at once, the refusal is reported once per failure streak as `redis.subscriber.resubscribe.failed` with the owning module and a count (never a channel name), and refused channels are retried with a backoff from 1 to 30 seconds while the connection stays up, so restoring the grant restores delivery without waiting for another reconnect. Connections you open yourself with `redis.duplicate()` keep ioredis's own behaviour.

On a Redis Cluster the client's `duplicate()` returns a Cluster, and the module keeps that Cluster (quitting it closes everything), but its subscriptions live on a connection the package opens to one cluster node instead of on ioredis's cluster subscriber, which re-subscribes each kind as one command when it moves to another node and drops a refusal without reporting or retrying it. A classic publish reaches every node, so any node serves; when that connection ends (an ACL change ends it too), or the Cluster refreshes its slot map and no longer lists the node, the subscriptions move to a new connection to a sampled node and are restored there exactly as above. The per-master connections of the sharded bus and of presence keyspace cleanup never reconnect (ioredis gives cluster node connections no retry strategy), so one the master drops is replaced: the sharded bus subscribes its channels again on whichever master owns each slot now, and presence opens a fresh keyspace subscriber. A master that refuses the keyspace subscription is retried with a backoff from 1 to 30 seconds, and each kind of failure is reported once per streak; a keyspace subscriber is dropped only once a refreshed slot map no longer lists its master. A subscriber connection that ends for good, because the client's `retryStrategy` (or a Cluster's `clusterRetryStrategy`) gave up or the connection was closed, is replaced by the pub/sub and sharded buses rather than left silent. The pub/sub bus reports itself inactive and activates again with a fresh connection after 1 second, backing off to 30 seconds while activations fail; the sharded bus opens a fresh subscriber on the same backoff and subscribes every channel it holds there. The end is reported once per streak (`redis.pubsub.subscriber.ended`, `redis.sharded-pubsub.subscriber.ended`, the latter also for a cluster master connection that held channels), and on a bus with a `breaker` the clients get a `recovered` event asking them to refetch once the channels are held again.

### Notifying clients of degradation

When Redis pub/sub fails, live streams on other replicas stop receiving updates. Connected clients continue showing stale data with no indication that the stream is degraded. The pub/sub bus emits this directly: when the shared breaker leaves the healthy state, a `degraded` event fires on the bus's `systemChannel` (default `'__realtime'`); when it returns to healthy, a `recovered` event fires.

<!-- doc-code: ambient names="redis" -->
```js
// src/lib/server/bus.js
import { createCircuitBreaker } from 'svelte-adapter-uws-extensions/breaker';
import { createPubSubBus } from 'svelte-adapter-uws-extensions/redis/pubsub';

export const breaker = createCircuitBreaker({ failureThreshold: 5, resetTimeout: 30000 });

export const bus = createPubSubBus(redis, {
  breaker,
  // optional handlers for server-side reactions (logging, alerts):
  onDegraded: () => console.warn('pubsub bus degraded'),
  onRecovered: () => console.info('pubsub bus recovered')
});
```

```js
// src/hooks.ws.js
import { bus } from '#lib/server/bus.js';

// bus.hooks.open subscribes every connection to the systemChannel.
// Without this wiring, degraded / recovered events publish into an
// empty subscriber set and clients never hear about the outage.
// Your subscribe / subscribeBatch hook decides that subscribe too, so
// it must allow __realtime.
export const { open } = bus.hooks;
```

On the client, subscribe to the `__realtime` topic and identify the affected capability when `degraded` fires, for example "Live order updates are temporarily unavailable." This is a Redis-backed capability failure; the browser WebSocket may remain connected. Use the transport's own state to describe its connection. On `recovered`, update the notice and refetch stale data as required by your application.

The event's `at` field is an epoch timestamp for that breaker transition, not the last successful application operation. Store it as the capability's degraded-at time. A mitigation's `streams` and `rpcs` identify affected operations. If `retryAfterMs` is supplied, record a retry deadline once when the event arrives; it is a retry delay, not a recovery promise. Without that hint, show no countdown or estimated recovery time. Track last-success time from successful application operations, separately from breaker transitions.

Keep one persistent polite status region (`role="status"`) mounted before the event. Announce a meaningful capability change once, using the same notice shown visually. Keep focus where it is; associate unavailable controls with the notice using `aria-describedby`, and prevent activation while unavailable. A control kept focusable with `aria-disabled="true"` also needs its action handler to refuse activation. On recovery, restore availability without moving focus and announce the change once.

Any elapsed-time display belongs outside the live region. Prefer a static semantic `<time datetime="...">` timestamp; if relative time updates, update coarsely and offer pause, stop, or hide. Never rewrite the status region every second. An elapsed degradation time must not be labeled as a lost client connection.

Both the topic name and the auto-emission are configurable:

| Option | Default | Description |
|---|---|---|
| `systemChannel` | `'__realtime'` | Topic used for `degraded` / `recovered` events. Set to `null` or `false` to disable auto-emission. |
| `onDegraded` | - | Server-side handler invoked once on the healthy -> non-healthy transition |
| `onRecovered` | - | Server-side handler invoked once on the non-healthy -> healthy transition |

Auto-emission is local-only - Redis is what's degraded, so the event reaches local clients via the underlying platform without attempting a relay. Each instance reports its own breaker state to its own clients. If you need different semantics (cross-instance forwarding, custom payload, filtering by failure type), use `breaker.subscribe(handler)` to register your own listener and emit through whichever channel you prefer. Nothing lost during an outage is replayed. When messages may have been lost, on this instance or, through one relayed request, on others, a `recovered` event carries `recovery: { refetch: true }` so clients reload the affected state; the sharded bus does the same on `__realtime` when it has a breaker. Buses on one platform and topic announce together: one `degraded` when the first of their breakers opens, one `recovered` when the last is healthy, shaped by the most recently activated bus's degradation policy. See [Refetch after lost pub/sub delivery](../redis-outages.md#refetch-after-lost-pubsub-delivery). With or without a breaker, both buses also raise the adapter's `__realtime.gap` event on each application topic whose subscribers may have missed frames: on this instance after its subscriber reconnected (`reason: 'reconnected'`), and on the other instances for the topics whose relay this one could not get to Redis (`reason: 'relay-dropped'`); svelte-realtime streams on those topics load their state again on their own. See [Gap notices after lost pub/sub delivery](../redis-outages.md#gap-notices-after-lost-pubsub-delivery).
