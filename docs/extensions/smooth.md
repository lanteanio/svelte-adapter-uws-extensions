# Smooth entities (cluster coordinator)

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

`createSmoothCluster` makes `svelte-realtime`'s server-authoritative `live.smooth` entities (prediction / reconciliation) work across a cluster. With one server and one worker they are correct without it. Behind a load balancer the clients of one topic land on different instances, and without coordination each instance ticks its own authority, so players on different instances do not see each other and one-shot events fire twice. The same happens on a single server with `CLUSTER_WORKERS` above 1: every worker thread is an instance of its own and needs the coordinator. Wire the coordinator onto the platform the same way as the other Redis plugins and the realtime layer detects it and routes through it automatically:

<!-- doc-code: ambient names="platform,redis" -->
```js
// hooks.server.js (or wherever you wire the Redis bus)
import { createSmoothCluster } from 'svelte-adapter-uws-extensions/redis/smooth';

platform.smooth = createSmoothCluster(redis);   // bus.wrap forwards it; realtime picks it up
```

The smooth authority applies commands in order. `apply(state, command)`
reseeds per command and fires one-shot events, so running it on each
replica would repeat effects.

The coordinator implements Realtime's `SmoothCluster` contract with
`ownershipVersion: 1`. Earlier coordinators use different keys and cannot
see the current leases. Stop every old instance before new ones take traffic.

## Ownership and epochs

Each topic has one Redis lease at `smooth:lease:{<topic>}` holding
`<epoch> <instanceId>`. The Lua call that grants it assigns a decimal-string
epoch. It takes the larger of the last epoch (`smooth:epoch:{<topic>}`)
plus one and Redis time in microseconds.

The clock helps preserve ordering if Redis loses the counter through
eviction, restart without persistence or failover. After failover this
depends on clock differences being smaller than the time failover takes.

The owner ticks the topic, renews while it holds live entities and releases
when its last local subscriber leaves. Renewal and release require the
matching epoch. When the owner dies, its lease expires. A successor acquires
a new epoch and clients resynchronize.

| Acquisition | Result |
| --- | --- |
| `acquireOwner(topic, heldEpoch)` | Keep a matching live lease without extending it. |
| `acquireOwner(topic, null)` | Request a fresh epoch even if the caller's prior lease is still live. Realtime uses this after demotion, expiry, forgetting a topic or hot reload. |
| `acquireOwner(topic)` | Infer ownership from the coordinator's local deadline. |

A stalled tick can resume after another worker takes over. Redis checks
epochs for relayed output and snapshot writes. Both processes can still
execute local application code. Keep external effects in `apply` idempotent.

## Routing commands and replies

A non-owner forwards a client's command batch to the owner in one envelope without waiting
for a reply. This preserves order within the batch. A joining client's
sync request carries a correlation ID for the owner's targeted catalog reply.

Each player can send 256 batches per room every 400 ms this way, about ten
times what the client sends by default. That leaves room for the input that
arrives at once after a connection or server stalled for up to four seconds.
The server drops the rest and reports
[`EXTENSIONS-ERR-SMOOTH-COMMANDS-DROPPED`](../errors.md#extensions-err-smooth-commands-dropped).
Other players and rooms keep their full rate.

Shots have the same limit and a count of their own, so firing never uses up a
player's movement. The server reports dropped shots as
[`EXTENSIONS-ERR-SMOOTH-SHOTS-DROPPED`](../errors.md#extensions-err-smooth-shots-dropped).

The owner publishes each update, event and removal once. Upgraded peers
receive acknowledgements and sync replies through their own inbox. The
coordinator uses the legacy channel for older recipients. See the
[smooth channel rollout](../../MIGRATION.md#smooth-room-and-inbox-channels)
for per-room routing with `roomTopics` and Redis 7+ shard routing with
`shardedRooms`.

When the relay connection comes back, the coordinator calls the optional
`onRelayGap()` handler passed to `onMessage()`, because broadcasts sent in the
meantime are lost. It calls it once, after Redis has confirmed every channel
again, also when a Redis Cluster lost several connections at the same time. A
caller can then ask the owners for their current state. A first subscribe that
succeeds makes no call.

A subscribe that fails, for example because Redis was away when the server
started, is tried again after a pause that grows from one to five seconds for as
long as handlers are registered. A server whose visitors only watch therefore
receives broadcasts again soon after Redis is back.

### Ordering and backlog

For broadcasts, acknowledgements, sync replies and snapshot writes, a
single Lua call checks the lease epoch and instance at execution time.
This rejects stale output even when an owner stalls or ioredis queues
a write through a disconnect.

A cell topic (`__smoothcell:<name>#<cell>`) uses the lease of
`__smooth:<name>`. Base and cell frames share one epoch, key slot and
ordered stream. Receivers use the epoch and per-topic sequence on each
owner frame to drop duplicates, older frames and output from replaced owners.

| Per-topic limit | Behavior |
| --- | --- |
| One script call in flight | A resend after failover cannot be overtaken. |
| 1024 frames or 512 KiB per call | A call carries queued frames since the previous call up to these limits. |
| 64 calls waiting behind a stalled call | Further arrivals drop the oldest queued call and report [`EXTENSIONS-ERR-SMOOTH-RELAY-BACKLOG`](../errors.md#extensions-err-smooth-relay-backlog). |

> **Trust model (read this before a shared-Redis deployment):** the relay channel carries **entity state and client commands in cleartext** between trusted instances - the same trust boundary the pub/sub bus and the cursor / presence / document relays already assume. A forwarded command is enqueued without re-running the per-topic guard (the forwarding peer authorized its client's command first), so anyone who can publish forged frames can drive an authority; anyone who can subscribe can read entity state, and a forged sync request pulls a topic's catalog on demand. The coordinator hardens the channel with a pre-parse size cap and an envelope-shape check and namespaces it under your key prefix, but it cannot make a shared Redis private. **Run the relay on a Redis you control** (dedicated instance, ACL, or network isolation) - exactly as you would for any bus carrying application data.

## Options

| Option | Default | Behavior |
| --- | --- | --- |
| `leaseMs` | `10000` | Per-topic lease duration in milliseconds. A full grant reserves about 2% for clock rate differences. |
| `roomTopics` | Unset (all rooms) | Exact logical wire topics (for example `['__smooth:arena']`) this server owns and subscribes to; a base topic covers its cells. Fixed at construction. List every topic a visitor of this server can join. An unlisted topic is neither owned nor received here, so its visitors get an empty world, and the server reports [`EXTENSIONS-ERR-SMOOTH-ROOM-UNLISTED`](../errors.md#extensions-err-smooth-room-unlisted). Topics created at run time (per board, match or tenant) cannot be listed, so leave `roomTopics` unset on every server whose visitors can join such worlds. |
| `shardedRooms` | Unset | Redis 7+ shard subscriptions (`'receive'` or `'publish'`). Requires `roomTopics`; deploy `'receive'` on every participant of each room before switching publishers to `'publish'`. See the [smooth channel rollout](../../MIGRATION.md#smooth-room-and-inbox-channels). |
| `maxEnvelopeBytes` | `1048576` | Maximum relay message size. |
| `snapshotTtlMs` | `3 * leaseMs` | Warm handoff snapshot lifetime in milliseconds. |
| `breaker` and `onError` | Optional | Circuit breaker and error callback for subscription and relay handler failures. |

Each relay handler that throws or rejects triggers `onError` once. The
listener keeps delivering frames even if `onError` itself throws or rejects.
The redacted [`redis.smooth.handler.failed`](../errors.md#extensions-err-smooth-handler)
diagnostic appears on the first failure and again after a quiet minute.

Realtime detects `platform.smooth` automatically. The coordinator refuses
calls without epochs and reports [`EXTENSIONS-ERR-SMOOTH-EPOCH-MISSING`](../errors.md#extensions-err-smooth-epoch-missing)
once. Grant `+time` alongside scripting and `smooth:*` access because
acquisition calls `TIME`. Failed acquisition or renewal reports
[`EXTENSIONS-ERR-SMOOTH-LEASE-FAILED`](../errors.md#extensions-err-smooth-lease-failed)
once per failure streak.

**Failover.** Realtime renews a live owner's lease within a third of its
grant or three seconds, whichever comes first. Redis replicates
asynchronously, so failover can lose a recent grant and allow another
owner. The new primary refuses the first owner's relays. Its local clients
can still see frames until the next renewal fails.

## Warm handoff (opt-in)

`createSmoothCluster` also exposes `writeSnapshot(topic, catalog, epoch)` / `readSnapshot(topic)`, the persistence behind `svelte-realtime`'s `live.smooth({ snapshot: true })`. With the opt-in on, the topic owner debounce-writes its catalog to `smooth:snap:{<topic>}` while it ticks, and the instance that takes over after the owner dies reads it on acquire and resumes each entity from its last state instead of resetting to `initial`. A write lands only while the tenure its epoch names holds the lease, so a replaced owner cannot overwrite its successor's state. Best-effort (breaker-guarded) and self-expiring via `snapshotTtlMs` - a live owner's snapshot never lapses because each write refreshes the TTL, and a dead topic's clears itself. Off unless the realtime layer enables it; the default `live.smooth` path never calls these.
