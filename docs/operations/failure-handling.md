# Failure handling

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Every Redis and Postgres extension accepts an optional `breaker` option - a shared [circuit breaker](../extensions/breaker.md) that tracks backend health across all extensions wired to it. When the breaker trips, each extension degrades differently depending on whether the operation is critical or best-effort:

| Extension | Awaited operations (join, consume, publish) | Fire-and-forget operations |
|---|---|---|
| **Pub/sub bus** | `wrap().publish()` keeps local delivery | Relay flush is skipped; configured metrics record breaker refusal and affected messages |
| **Presence** | `join()` / `leave()` throw `CircuitBrokenError` | Heartbeat refresh and stale cleanup are skipped |
| **Replay buffer** | `replay()` and `seq()` throw `CircuitBrokenError`. `publish()` returns a [storage rejection or local fallback outcome](../replay-publish-outcomes.md). | - |
| **Rate limiting** | `consume()` throws `CircuitBrokenError` (fail-closed - requests are blocked, not allowed through) | - |
| **Broadcast groups** | `join()` throws `CircuitBrokenError`; `leave()` ends the local membership and leaves the roster removal to the heartbeat after recovery | Heartbeat refresh is skipped |
| **Cursor** | `purgeUser()` can finish pending deletions even when the circuit is open. It leaves breaker state unchanged and reports unconfirmed erasure as `ERASURE_INCOMPLETE`. | Hash writes and cross-instance relay are skipped; local throttle continues |
| **LISTEN/NOTIFY** | `activate()` throws; auto-reconnect retries on its own interval | - |

A **healthy** breaker admits requests. After `failureThreshold` consecutive failures, it becomes **broken** and throws `CircuitBrokenError` on new requests. After `resetTimeout`, it starts **probing** with up to `probeConcurrency` concurrent requests (default 1). A successful probe restores normal traffic. See [Circuit breaker](../extensions/breaker.md) for configuration.

A relay, snapshot, heartbeat or erasure batch that Redis answers with a refused command (READONLY after a failover, OOM, NOPERM) counts as a failure even though the pipeline itself resolves: the pub/sub and sharded relay flushes, cursor snapshot writes and removals, the registry and presence heartbeats and presence `purgeUser` report it to the breaker; the groups heartbeat reports a failed beat; presence and cursor `purgeUser` do not count what Redis refused to delete as erased; and relayed-message counters count only what went out. The group join TTL refresh stays best-effort.

### Subscriptions across a reconnect

Every subscriber connection a module opens through the client's `duplicate()` restores its own channels after a reconnect instead of leaving that to ioredis. Redis disconnects a client that loses access to a channel it is subscribed to, so an ACL change is itself a reconnect, and the re-subscribe that follows is refused with `NOPERM`; left to ioredis, that refusal is an unhandled rejection, which ends a Node process in the default mode. Here the channels Redis still accepts come back at once, the refusal is reported once per failure streak as `redis.subscriber.resubscribe.failed` with the owning module and a count (never a channel name), and refused channels are retried with a backoff from 1 to 30 seconds while the connection stays up, so restoring the grant restores delivery without waiting for another reconnect. Connections you open yourself with `redis.duplicate()` keep ioredis's own behaviour.

#### Cluster subscriptions

On Redis Cluster, `duplicate()` returns a Cluster. The package keeps it so
quitting the duplicate closes all its connections. It manages subscriptions
on individual nodes because ioredis can drop a refused resubscription
without reporting or retrying it when its cluster subscriber changes nodes.

| Subscriber | Recovery |
| --- | --- |
| Classic pub/sub | A publish reaches every node. If the connection ends, including after an ACL change, or a refreshed slot map drops its node, the package samples a new node and restores the channels there. |
| Sharded pub/sub | Per-master connections have no retry strategy. When one ends, the bus replaces it and subscribes on the current master of each slot. |
| Presence cleanup | Opens a fresh keyspace subscriber after disconnect. A refused subscription retries with backoff from 1 to 30 seconds. Each failure kind is reported once per streak. The subscriber is retired when a refreshed slot map drops its master. |

#### Order of messages after a failover

On Redis Cluster the connection registry, topic broadcasts, groups and document
syncs send related messages through the master that owns one hash slot, so they
arrive in order. When the client loses a node, the package has it read the slot
map again until a replica has taken over, at most once a second and also while
the application sends nothing. ioredis adds reads of its own while it retries
commands. With `clusterNodeRetryStrategy` ioredis keeps a lost node and tries to
reach it again, so the package does not read the map: the messages of the
registry and topic broadcasts stay on one other master until a command that fails
or is redirected finds the new owner.

Until the new master is known, the order can break:

- The registry and topic broadcasts send through one other master that is ready
  as soon as the connection is lost. Messages that the old one still held arrive
  late, after newer ones, or are lost.
- Groups and document syncs send through any live master once ioredis has given
  up the connection. With `clusterNodeRetryStrategy` their messages wait for
  the old one like every other command.
- Cursors find the new master with their next snapshot write.

A master that hangs without closing its connections keeps the messages sent to
it, because newer ones would overtake them. They arrive in order when it answers
again, and later ones wait as well. `commandTimeout` ends the wait of the caller
but not of the message.

Redis can lose the link between two nodes at any time during a failover, and a
new master needs a moment to reach every other node. While a link is down Redis
drops a `PUBLISH` for the clients of a node it is not linked to, whoever sends it.

#### Work that has to reach every master

On Redis Cluster these jobs go to each master in turn: `purgeUser()` of replay,
presence, cursors and the rooms of `live.forget`, every `clear()`, `load()` and
`delete()` of a function library, `migrateReplayToStream()`, and the index of the
connection registry. ioredis lists only the masters it is connected to and learns
of a new shard only when a command is redirected there. So each job first reads
the slot map, and a master it names has to be connected. Jobs that start together
share the read. While a master is missing, reads are at least a second apart.

While a master has failed and no replica has taken over, these calls reject and
change nothing or only a part. Those that scan keys also reject while a new shard
is still receiving its first slot. `load()` and `delete()` of a function library
leave that shard out, so call them again when it has the slot.
Repeat what rejected: an erasure that resolves has covered every master. The
registry keeps the people it knows and completes its index with a later heartbeat.

A job that scans keys also compares the slot owners before and after with
`CLUSTER NODES`. If a slot moved meanwhile or is still moving, it scans every
master a second time, so that it finds the keys that changed place. Only a slot
that moves twice during one job can escape it. While slots are being moved,
`clear()` can reject with a `MOVED` or `ASK` error. Repeat it.

Allow the Redis user `+cluster|nodes`. Without it every job scans twice, and it
cannot see a new shard before its first slot has arrived. An erasure can then
resolve although data on that shard is left, so run it again once the slots have
moved.

#### When a subscriber stops reconnecting

If a connection closes or `retryStrategy` or `clusterRetryStrategy` gives
up, both buses replace the subscriber. The pub/sub bus becomes inactive
and tries to activate again after one second. The sharded bus opens a fresh
subscriber and restores every channel it holds. Both back off to 30 seconds
on repeated failures.

The bus reports `redis.pubsub.subscriber.ended` or
`redis.sharded-pubsub.subscriber.ended` once per streak. The latter also
covers a cluster master connection that held channels. With a `breaker`,
clients receive a `recovered` event asking them to refetch once the channels
are held again.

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
// Your subscribe / subscribeBatch hook is not asked about it.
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

Each worker uses the underlying platform to notify its own clients, so
notifications work even while Redis is unavailable. For cross-instance
delivery, custom payloads or failure filtering, register a listener with
`breaker.subscribe(handler)` and choose the delivery channel.

### Refetching after recovery

Pub/sub does not replay messages lost during an outage. If messages may
have been lost locally or on other instances, `recovered` carries
`recovery: { refetch: true }`. The sharded bus with a breaker sends the same
notice on `__realtime`.

Buses on one platform and topic announce `degraded` when the first breaker
opens and `recovered` when the last becomes healthy. The most recently
activated bus supplies the degradation policy. See
[Refetch after lost pub/sub delivery](../redis-outages.md#refetch-after-lost-pubsub-delivery).

### Topic-level gaps

Both buses also raise `__realtime.gap` on affected application topics,
even without a breaker. Realtime streams on those topics reload automatically.

| Reason | Where the notice appears |
| --- | --- |
| `reason: 'reconnected'` | Locally, after this instance's subscriber reconnects. |
| `reason: 'relay-dropped'` | On other instances when this worker could not relay their topics to Redis. |

See [Gap notices after lost pub/sub delivery](../redis-outages.md#gap-notices-after-lost-pubsub-delivery).
