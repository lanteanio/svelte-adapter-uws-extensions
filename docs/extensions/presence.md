# Presence

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Redis-backed counterpart to the core `createPresence` plugin. Backend operations, including `join`, `leave`, `list`, and `count`, are asynchronous; adapt synchronous in-memory callers to await them and handle failures. Presence state is shared across instances with cross-instance join/leave notifications via Redis pub/sub. Valkey (BSD-3) is the recommended cache backend; everything here is wire-compatible with both.

**Requires Redis 7.4+ or Valkey 9.0+.** Uses the per-field hash TTL primitive (`HEXPIRE` family) so staleness is enforced atomically by the server rather than by an application-side cleanup script. Redis shipped these commands in 7.4; Valkey shipped them in 9.0 (and pins `redis_version` at `7.2.4` forever while reporting its real version in `valkey_version`, so the activation probe is server-aware - a Valkey 9.0 server is accepted even though its `redis_version` reads `7.2.4`). `createPresence` runs `INFO server` on first use and throws on older servers; fall back to the in-memory `createPresence` from `svelte-adapter-uws/plugins/presence` for single-instance deployments on older servers.

> **Authorization:** same as the in-memory presence plugin - the plugin shows whoever subscribes to the topic. Gate topic-subscribe in your handler. The `select` callback only chooses which fields of `ws.getUserData()` to publish; it does not gate identity. See [Authorize every extension call](../operations/authorization.md).

With no `select`, presence copies only the configured `key` field into a roster entry, and only when its value is a string or a finite number; cursor copies only an own `id` the same way. Display names, avatars, profiles, the client address and everything else the upgrade hook returned stay on the server until a `select` names them. An explicit `select` is the application's own policy and its result is used as-is, so write it as an allowlist: `select: (ud) => ({ id: ud.id, name: ud.name })`. It receives the connection's userData unchanged, and what it returns is what peers see and what Redis stores. The in-memory plugins follow the same rule, so a roster keeps its shape when an app moves from one process to a cluster. The one exception is presence, which drops top-level `__`-prefixed, `constructor` and `prototype` names from the result: its cross-instance relay and its read-back from Redis drop them too, so the local join does the same and a user looks alike on every instance.

The `key` is part of the wire and storage shape: it becomes the property/hash-field name for the roster entry. It is therefore resolved from the selected data. Any selected key starting with `__conn:` is stored and broadcast under `__conn:user:<key>` so it can never equal a generated key. The default `select` never copies a credential-shaped or transport name such as `sessionId`, `email` or `ip`; with one of those as `key`, presence warns at construction and gives each connection its own `__conn:<factory scope>:<counter>` key instead of leaking the value through the roster key. Choose a non-secret identifier for multi-tab dedup, or use an explicit `select` only when the configured key is intentionally public.

### Wire shape

Clients see three event types on `__presence:{topic}`. Mirrors the adapter's bundled `createPresence` plugin so a single client decoder handles both single-instance and cluster deployments:

| Event | When | Payload | Direction |
|---|---|---|---|
| `state` | Once on subscribe | `{[userKey]: data}` - flat snapshot of current presence | Server -> single connection |
| `diff` | Microtask-batched after joins / leaves / updates | `{joins: {[key]: data}, leaves: {[key]: data}, updates?: {[key]: changedFields}}` | Server -> topic subscribers |
| `heartbeat` | Per heartbeat interval | `{[userKey]: data}` - map of currently-known users (durable fields included, transient excluded) | Server -> topic subscribers |

`diff` collapses by key per-tick: if the same user joins and leaves in the same microtask, only the latest op survives on the wire. An identity-data change (same user re-joins with different `select()` output) appears as a `joins` entry carrying the new data, since clients overwrite their `Map.set` on the same key. A field-level `update()` (see below) appears under `updates[key]` carrying only the changed fields, which clients merge into the existing user; an `update` that collapses against a same-tick join is folded into the join roster instead (the roster already carries the durable fields).

Each replica sends only the members it hosts to the room's presence channel.
A receiving replica refreshes its own clients using their negotiated codec.
It never renews the sender's Redis leases or rebroadcasts those entries to
other replicas. Clients merge each heartbeat into the roster. A missing key
in one heartbeat does not mean the user left.

Large rooms split at member boundaries under `maxEnvelopeBytes`. A single
member over that limit is reported and skipped. A pending publish skips the
next relay for that room while local delivery and TTL renewal continue.
After worker loss, clients age out that worker's entries and Redis expires
their fields. Keep the heartbeat interval below the client's `maxAge`.

Cross-instance traffic on the dedicated `presence:events:{topic}` Redis pub/sub channel is `{instanceId, topic, event, payload}` with `event` in `'join' | 'leave' | 'updated' | 'fields' | 'heartbeat'` (`fields` carries a field-level `update()` delta as `{key, durable, transient}`). Member-hosting workers use private membership and revision fields on modern relays to keep their heartbeat and durable cache in commit order. A sync-only observer forwards live diffs and heartbeats without retaining a remote roster. After lost or reordered diffs, a fresh authorized `sync()` snapshot returns current membership and durable fields.

Joins are staged with full rollback on failure: local state is set up first, then the Redis hashes are written, then the WebSocket is subscribed. If any step fails (circuit breaker trips, Redis is down, WebSocket closed during an async gap), all prior steps are undone - local maps, the Redis state, and any buffered diff entry are reversed. Compensating join+leave ops on the same key in the same tick collapse to nothing on the wire.

**Storage layout.** `presence:topic:{topic}` is a hash keyed by `userKey` -> JSON `{data, ts}`; one field per unique user on the topic. It backs `list()` and `count()`. `presence:user:{topic}:{userKey}` is a hash keyed by `instanceId` (or generation-specific `instanceId:seq` and `grace:<owner>` fields when `grace > 0`) -> an opaque membership token; one field per live or held generation presenting this user. It is what `LEAVE_SCRIPT` consults to decide whether to broadcast a leave (no live or held field left after the script's `HDEL` means this instance was the last one). `presence:pending:{topic}` is a private hash keyed by `userKey` containing identity generations and committed-identity fences; it is excluded from public roster reads. When `grace > 0`, `presence:grace:{topic}:{userKey}` stores a colocated lease witness per held generation so a late expiry timer can announce the final departure once even after Redis auto-expires the public roster row, and reconnects or intentional leaves on any worker retire held leases atomically. Redis ACL key patterns must permit all four key families (`presence:*`) before upgrading. The per-field TTL on all hashes is set with `HPEXPIRE`, so a crashed instance's entries and expired grace leases auto-expire field-by-field without an application-side cleanup pass. Whole-key TTL is intentionally NOT set; the key implicitly disappears when its last field expires. The `{topic}` segment is a Redis hash tag, so all four hashes for a topic co-locate on one cluster slot and the join / leave / update / grace Lua scripts stay atomic on a Redis Cluster.

Leaves use an atomic Lua script (`LEAVE_SCRIPT`) that does `HDEL instanceId` on the per-user hash and counts the live fields left with `HKEYS`, which costs O(instances presenting that user). If none remain, it also `HDEL`s the userKey from the per-topic hash, publishes the leave event on the topic's event channel and returns 1, so peers learn of the leave in the same atomic step. Mass disconnect of N users is therefore O(N) Redis-blocked Lua time, regardless of the topic's total user count. `HLEN` is used neither here nor by `count()`: it keeps counting a field whose TTL has passed until the server's background expiry reclaims it, so a crashed instance's membership could suppress a leave or inflate the count. `count(topic)` counts the live fields of the per-topic hash on the server, O(users on the topic), and returns only the number. A closing connection writes its leaves before its close hook first awaits, outside the Redis client's shared in-flight pipeline budget, so a shutdown that closes every connection at once and exits without waiting still removes each entry and notifies peers.

Crashed-instance cleanup is implicit: the heartbeat refreshes per-field TTLs via `HPEXPIRE` on every tick, so an instance that stops heartbeating loses its presence entries field-by-field as Redis expires them. The previous heartbeat-driven CLEANUP_SCRIPT pass is no longer needed - the server (Redis 7.4+ / Valkey 9.0+) does the work in its background expiry task. Zombie cleanup of locally-dead WebSockets still runs on the heartbeat interval: each tick probes every tracked WebSocket via `getBufferedAmount()` and synchronously purges any whose call throws before the HPEXPIRE refresh runs. The heartbeat timer starts on the tracker's first `join` or `sync`, so a tracker created at startup and never used runs no timer.

### Setup

```js
// src/lib/server/presence.js
import { redis } from './redis.js';
import { createPresence } from 'svelte-adapter-uws-extensions/redis/presence';

export const presence = createPresence(redis, {
  key: 'id',
  select: (userData) => ({ id: userData.id, name: userData.name }),
  heartbeat: 30000,
  ttlSeconds: 90
});
```

### Usage

```js
// src/hooks.ws.js
import { presence } from '#lib/server/presence.js';

export async function subscribe(ws, topic, { platform }) {
  await presence.join(ws, topic, platform);
}

export async function close(ws, context) {
  await presence.hooks.close(ws, context);
}
```

### Options

| Option | Default | Description |
|---|---|---|
| `key` | `'id'` | Field in the selected data for user dedup (multi-tab). The default `select` never copies a credential-shaped or transport name; with one here, presence warns and gives each connection its own key, so the value cannot leak as the roster property name. |
| `select` | the `key` field only | Extract the public roster data from userData; must return an object (`join()` throws a `TypeError` otherwise). The default copies only the `key` field, and only a string or finite-number value. An explicit `select` is used as-is apart from top-level `__`-prefixed, `constructor` and `prototype` names, so make it an allowlist. |
| `heartbeat` | `30000` | TTL refresh interval in ms; any value above 0. Unlike the in-memory plugin, `0` cannot turn it off, since without it every entry would expire after `ttlSeconds`. |
| `ttlSeconds` | `90` | Per-entry expiry in seconds. Entries from crashed instances expire individually after this period, even if other instances are still active on the same topic. |
| `maxFieldsBytes` | `8192` | Maximum serialized bytes in one update; oversized or unserializable updates are dropped. |
| `maxTotalFieldsBytes` | `65536` | Cumulative field budget per user, including serialized names and framing. An update exceeding it is dropped as a whole. |
| `maxTopicsPerConnection` | `100` | Maximum presence topics tracked per connection. Excess joins are ignored. For `grace`, `maxConnections`, `maxTopics` and `releaseHeld`, see [Redis presence grace and capacity](../factory-options.md#redis-presence-grace-and-capacity). |
| `topicThrottle` | `16` | Minimum diff batching interval in milliseconds; `0` flushes on the next timer turn. |
| `clientUpdateFields` | unset | Field names a client may write through a wire `presence-update` frame. Unset, a client frame writes nothing. Set, only the listed names are taken, and the list is also the whole rule for direct `update()` calls in place of the reserved-name guard; every listed name is one clients can write, and prototype and `__`-prefixed names are always left out. A non-array value throws at construction. See [Field-level updates](#field-level-updates). |
| `transient` | `[]` | Dynamic field names (set via `update()`) broadcast live but NEVER persisted to Redis and NEVER included in the `state` snapshot or heartbeat roster. A (re)joining or swept-then-readded client never inherits a stale value (e.g. a disconnected typer). Durable `update()` fields not listed here persist and ride the snapshot. See [Field-level updates](#field-level-updates). |
| `keyspaceNotifications` | `false` | Subscribe to the server's `__keyevent@*__:del`. When a per-topic presence hash is removed (its last field's TTL lapsed - the instance-died scenario), this instance's local subscribers receive an empty `state` event. See [Keyspace cleanup mode](#keyspace-cleanup-mode). |
| `binary` | `true` | Send presence frames as compact binary `0x03` frames to clients that negotiated `presence.protocol:1`, and the identical JSON frames to everyone else, as the adapter's presence plugin does. `false` forces JSON for every client. |
| `consistencyAuditIntervalMs` | `5000` | Interval in ms (`0` up to 2147483647) for the per-instance consistency auditor, a slow unref'd background check that this instance's per-topic member-count map and local reverse index agree on their distinct-user cardinality. Never runs on the hot path. A desync logs and counts under `redis.presence.local-index-desync` (soft); only one that persists across two consecutive audits of the same bounded window escalates to a deferred process restart. Set `0` to disable entirely; a negative or non-number value throws. |

### API

| Method | Description |
|---|---|
| `join(ws, topic, platform)` | Add connection to presence. Rejects with `TypeError`, before retaining state, for a topic containing double quotes, backslashes or control characters. |
| `leave(ws, platform, topic?)` | Remove from a specific topic, or all topics if omitted |
| `sync(ws, topic, platform)` | Send list without joining. Ignores an invalid topic name before authorization or reads. |
| `update(ws, topic, fields, platform)` | Set dynamic fields on the present user as a field-level delta. See [Field-level updates](#field-level-updates). |
| `list(topic)` | Get current users |
| `count(topic)` | Count unique users |
| `metrics()` | Synchronous snapshot: `{ totalOnline, heartbeatLatencyMs, staleCleanedTotal }`. See [Metrics snapshot](#metrics-snapshot). |
| `flushDiffs()` | Drain the pending `diff` buffer synchronously. Use in graceful-shutdown paths or tests that need the diff to land before the await chain continues. |
| `clear()` | Deletes every instance's presence entries under this client's `keyPrefix`. Other instances keep tracking their members locally, but heartbeats cannot recreate deleted entries. Members must leave and rejoin to appear in the shared roster again. Use `destroy()` for [per-instance shutdown](../operations/shutdown.md). |
| `destroy()` | Stop heartbeat and subscriber |
| `hooks` | `{ subscribe, message, unsubscribe, close }` - ready-made WebSocket hooks. Destructure for one-line `hooks.ws.js` setup. |

### Field-level updates

`update(ws, topic, fields, platform)` sets dynamic fields on the present user (typing, a selection range, a lock map) as a field-level delta - only fields whose value actually changed are merged and broadcast, in the next `diff` under `updates[key]`. The update applies to the *user* (per dedup key), so any of a multi-tab user's connections, on any instance, may call it; a connection that is not present on the topic is a silent no-op.

<!-- doc-code: ambient names="platform,presence,ws" -->
```js
// typing on
await presence.update(ws, 'room', { typing: true }, platform);
// later: typing off + a durable color, in one delta
await presence.update(ws, 'room', { typing: false, color: '#f0a' }, platform);
```

Fields split into two kinds:

- **Durable** (the default) - persisted into the per-topic hash value (`{data, fields, ts}`), so a client that joins or reconnects later reconstructs them from the `state` snapshot, and the heartbeat roster carries them. Survives across instances; cleared only when the user fully leaves the topic.
- **Transient** (listed in the `transient` option) - broadcast live in the `updates` diff but NEVER persisted and NEVER included in the `state` snapshot or heartbeat. A (re)joining or swept-then-readded client therefore never inherits a stale transient value - a disconnected typer leaves no stuck `typing: true` anywhere in the fleet.

<!-- doc-code: ambient names="createPresence,redis" -->
```js
const presence = createPresence(redis, {
  key: 'id',
  select: (ud) => ({ id: ud.id, name: ud.name }),
  transient: ['typing']   // broadcast live, never snapshotted
});
```

A client sends its own field updates as `{ type: 'presence-update', topic, fields }` frames; `hooks.message` routes a parsed frame to `update()`. Such a frame writes nothing unless the app lists the names clients may write:

<!-- doc-code: ambient names="createPresence,redis" -->
```js
const presence = createPresence(redis, {
  key: 'id',
  select: (ud) => ({ id: ud.id, name: ud.name }),
  clientUpdateFields: ['typing', 'selection'],
  transient: ['typing']
});
```

A direct `update()` from server code can write any other name except the identity peers see (the key field, `id`, `userId`, `role`, `roles`, `userRole`, in any case or separator spelling; a configured key with no ASCII letters or digits after lowercasing reserves only its exact spelling), `__`-prefixed and prototype names, credential-shaped, personal-data and transport names such as `apiKey`, `email` or `ip`, and names longer than 64 characters. Outside production the first refusal of each identity name logs a warning. When `clientUpdateFields` is set it is the whole rule for server calls too: a server call then writes only listed names, and every listed name is one any client can also write for itself, so there is no way to let only the server write an identity name such as `role`. The identity in `select` is read once per connection, when it joins. A server-owned value that changes during a session, such as a promoted host, goes under a name of its own that is not reserved (`isHost`, say) and is written with `update()`; that works while `clientUpdateFields` is unset, because a server call may then write any unreserved name and a client none. With `clientUpdateFields` set, a server call writes only listed names, and clients can write those too. A dynamic field relayed by another instance or read back from Redis gets the same rule, so a forged relay message or a value written straight into Redis cannot add a dynamic field `update()` refuses. The identity data on those paths is screened like the local join's: only `__`-prefixed, `constructor` and `prototype` names are dropped from it. `list()` returns the same value as the `state` snapshot: the identity plus the durable fields.

Additive and wire-compatible: a deployment that never calls `update()` sends the byte-identical `{joins, leaves}` diff as before, and an old client ignores `updates`. The behavior mirrors the bundled in-memory `presence.update` / `transient` in `svelte-adapter-uws`, so the same client store handles both single-instance and clustered deployments.

### Metrics snapshot

`presence.metrics()` returns a synchronous snapshot of in-memory state:

| Field | Description |
|---|---|
| `totalOnline` | Sum of unique-users-per-topic across all topics this instance is locally tracking. The same user in two topics counts twice; per-topic counts sum cleanly. |
| `heartbeatLatencyMs` | Duration of the most recent heartbeat tick in milliseconds, including Redis completion. While a refresh from an earlier tick is still outstanding on some Redis owner, the age of the oldest such refresh, so a stalled owner shows as a growing value. Useful as a rough Redis-health indicator. |
| `staleCleanedTotal` | Reserved for backward compatibility. Always `0` since per-field staleness is now enforced atomically by Redis via `HPEXPIRE` rather than by an application-side cleanup script. The field stays for callers that read it.|

With a `metrics` registry, `presence_total_online{topic="all"}` sums per-topic online user counts by mapped class; a user on two topics counts twice. `presence_heartbeat_latency_ms` is a gauge. The former `presence_stale_cleaned_total` counter is no longer registered.

Two additional counters track the diff-protocol behavior:

| Metric | Description |
|---|---|
| `presence_diff_frames_total{topic="..."}` | `diff` frames published to topic subscribers. Compared against `presence_joins_total` + `presence_leaves_total` it tells you how much per-tick coalescing the buffer is doing - the bigger the gap, the more bandwidth saved versus per-event broadcast. |
| `presence_diff_coalesced_total{topic="..."}` | Buffered diff entries overwritten by a later op in the same tick. A non-zero rate confirms the same-key collapse is working (e.g. a user reconnecting fast enough to leave-then-join in one tick). Zero is also a valid state under steady traffic. |

### Self-preservation (mass-disconnect guard)

A correlated mass disconnect - an upstream network blip, a proxy restart, a
load-balancer hiccup - kills a large share of an instance's sockets in the
same instant. Those users are not gone; they are already reconnecting. Without
a guard, the next heartbeat tick would broadcast a leave for every one of them
and every roster in the fleet would flap empty and refill seconds later.

The guard is ON by default: when one heartbeat tick finds **`threshold`**
(default 15%) or more of the tracked sockets simultaneously dead - and at
least **`minPopulation`** (default 8) sockets are tracked, so a small
population cannot read as a ratio - the tick treats it as a network event and
**holds** those evictions: no leave is broadcast, and the held members'
cluster TTLs keep being refreshed, so a reconnecting client lands on an
unbroken roster entry instead of a leave/join flap. A held socket whose user
never reconnects is evicted for real when its hold expires (**`holdMaxMs`**,
default 90000). Individually-dying sockets below the threshold evict
immediately, exactly as before.

<!-- doc-code: ambient names="createPresence,log,redis" -->
```js
const presence = createPresence(redis, {
  key: 'id',
  selfPreservation: {           // true (defaults) | false | options
    threshold: 0.15,
    minPopulation: 8,
    holdMaxMs: 90000,
    onChange: (active, { held, total }) => log.warn('presence self-preservation', { active, held, total })
  }
});

presence.selfPreservation();    // { enabled, active, since, held } - sync, poll-safe
```

The deliberate trade: during a real mass departure that somehow arrives as
silent socket deaths (not clean closes - those bypass the guard entirely),
rosters show the departed for up to `holdMaxMs` longer. Stale-for-a-minute
beats flapping the whole fleet, and `selfPreservation: false` restores
unconditional immediate eviction. Observability: the
`presence_self_preservation_active` / `presence_self_preservation_held` gauges,
the `presence_self_preservation_activations_total` counter, the `onChange`
callback, and the synchronous accessor.

### Keyspace cleanup mode

By default a sync-only observer (a connection that called `presence.sync()` to watch a room without joining it) only learns about leaves when the tracking instance broadcasts a `diff` with the user in `leaves`. If the tracking instance crashes, the broadcast never fires and the observer's UI shows stale data until the page is reloaded.

`keyspaceNotifications: true` closes that gap by `psubscribe`-ing to `__keyevent@*__:del`. The per-topic hash carries only per-field TTLs (no whole-key TTL), so the server removes the key the moment its last field's TTL lapses - i.e. once no instance is heartbeating the topic anymore (typically because the only tracker crashed). On that deletion this instance emits an empty `state` event on `__presence:<topic>` so local subscribers can replace their entire local map with "no one here." A deletion can race a fresh join that re-creates the key, so the handler re-checks that the key is still gone before emitting - a re-populated topic is never wrongly cleared.

<!-- doc-code: ambient names="createPresence,redis" -->
```js
const presence = createPresence(redis, {
  key: 'id',
  keyspaceNotifications: true
});
```

**Operator burden:** the server must be configured to publish keyevent notifications for deletions:

```
CONFIG SET notify-keyspace-events Eg
```

(or any flagset that includes both `E`, the keyevent channels, and the generic class `g` - e.g. `Eg`, `KEA`. `K` alone publishes only the keyspace channels, which this cleanup does not listen on.) Key deletion is the generic (`g`) class on BOTH Redis 7.4+ and Valkey 9.0+, so one flag works on either server. Redis accepts the `psubscribe` whether or not notifications are enabled, so the tracker reads the setting (`CONFIG GET notify-keyspace-events`) when it subscribes and reports `EXTENSIONS-ERR-PRESENCE-KEYSPACE-EVENTS-OFF` if the flags cannot deliver the deletion. A server that refuses `CONFIG`, as many managed services do, is not checked, and there a missing flag means the cleanup never fires. A `psubscribe` that fails - an ACL that denies `PSUBSCRIBE` or the `__keyevent@*__:del` pattern, or a dropped connection - is reported as `EXTENSIONS-ERR-PRESENCE-KEYSPACE-SUBSCRIBE`, and the rest of the tracker keeps working without the keyspace branch.

**Scope:** this fires when the per-topic hash `presence:topic:{topic}` is deleted - which the server does the instant its last field's TTL lapses (no live instances presenting any user on this topic). Per-field expiry that still leaves other users on the topic does NOT fire it (the topic is not empty); those stale entries simply drop out of `list()` / `count()` on the next query. Portability note: the hash-field-expiry event itself (`hexpired`) is class `h` on Redis but class `x` on Valkey, so this cleanup deliberately keys on the resulting key deletion (`del`, class `g` on both) rather than the field-expiry event.

### Zero-config hooks

Instead of writing presence handlers manually, destructure `presence.hooks`:

```js
// src/hooks.ws.js
import { presence } from '#lib/server/presence.js';
export const { subscribe, message, unsubscribe, close } = presence.hooks;
```

`subscribe` handles both regular topics (calls `join`) and `__presence:*` topics (sends the current list, and resolves the denial reason when the caller may not observe the topic). `close` calls `leave`. The exported `subscribe` is marked as a plugin side effect, so it does not disarm an armed `authorizeWireSubscribe` server-grant gate for application topics; a wrapper function like the one below is app code, and the gate steps aside for it.

If you need custom logic (auth gating, logging), wrap the hooks:

```js
import { presence } from '#lib/server/presence.js';

export async function subscribe(ws, topic, ctx) {
  // Return a REASON to deny. A bare `return` yields `undefined`, which the
  // adapter reads as ALLOW - so a gate written that way lets every
  // unauthenticated socket straight through.
  if (!ws.getUserData()?.authenticated) return 'UNAUTHENTICATED';
  // RETURN the hook's result. It resolves to the platform's denial reason
  // when the topic is refused; discarding it subscribes the socket to a topic
  // the platform said no to and withholds only the roster.
  return presence.hooks.subscribe(ws, topic, ctx);
}

export const { close } = presence.hooks;
```
