# Presence

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

[Wire presence, the bus and the registry together](combined-hooks.md).

Redis-backed counterpart to the core `createPresence` plugin. Backend operations, including `join`, `leave`, `list`, and `count`, are asynchronous; adapt synchronous in-memory callers to await them and handle failures. Presence state is shared across instances with cross-instance join/leave notifications via Redis pub/sub. Valkey (BSD-3) is the recommended cache backend; everything here is wire-compatible with both.

**Requires Redis 7.4+ or Valkey 9.0+.** Uses the per-field hash TTL primitive (`HEXPIRE` family) so staleness is enforced atomically by the server rather than by an application-side cleanup script. Redis shipped these commands in 7.4; Valkey shipped them in 9.0 (and pins `redis_version` at `7.2.4` forever while reporting its real version in `valkey_version`, so the activation probe is server-aware - a Valkey 9.0 server is accepted even though its `redis_version` reads `7.2.4`). `createPresence` runs `INFO server` on first use and throws on older servers; fall back to the in-memory `createPresence` from `svelte-adapter-uws/plugins/presence` for single-instance deployments on older servers.

> **Authorization:** same as the in-memory presence plugin - the plugin shows whoever subscribes to the topic. Gate topic-subscribe in your handler. The `select` callback only chooses which fields of `ws.getUserData()` to publish; it does not gate identity. See [Authorize every extension call](../operations/authorization.md).

With no `select`, presence copies only the configured `key` field into a
roster entry. Cursor copies only an own `id`. Both accept strings and
finite numbers. Display names, avatars, profiles and the client address
stay on the server unless you include them explicitly.

An explicit `select` receives the connection's userData unchanged. Return
a JSON-serializable plain object. Redis `join()` serializes the projection
before reserving membership and throws a `TypeError` if `select` returns an
array or if a custom `toJSON` returns a scalar, an array, or omits the
projection (the in-memory plugin keeps the returned object directly without
this check). Peers see the selected data and Redis stores it, so use an
allowlist such as `select: (ud) => ({ id: ud.id, name: ud.name })`.

Both the Redis and in-memory presence plugins share the default `select`
rule above and drop top-level `__`-prefixed, `constructor` and `prototype`
names from the result at local join, across the relay and when reading back
from Redis.

Presence resolves the roster key from the selected data. The same key
names the roster property on the wire and the hash field in Redis. A
well-formed selected key starting with `__conn:` becomes `__conn:user:<key>`
so it cannot collide with a generated connection key. The ids `__proto__`,
`constructor` and `prototype` get the same prefix, because clients use the key
as the name of an object property. Pass the original id to `purgeUser()`.

A `select` that leaves out the `key` field gives each tab an entry of its own,
so a person with two tabs counts twice. The key is read from the selected data
because every peer can read it. Outside production the first such join logs a
warning with the field to add.

The default `select` never copies a credential or transport field such
as `sessionId`, `email` or `ip`. Choosing one as the key triggers a warning
at construction and gives each connection a separate
`__conn:<factory scope>:<counter>` key. Use a non-secret identifier for
multi-tab deduplication, or supply an explicit `select` only when the
configured key is intentionally public.

An ID with an unpaired UTF-16 surrogate would become indistinguishable
from a literal replacement character (U+FFFD) in a UTF-8 Redis key.
For that ID only, the roster key is `__conn:json:` followed by the
unpadded base64url encoding of the UTF-8 bytes of `JSON.stringify(key)`.
The selected value keeps the original ID. Tabs with the same ID still
share one membership. Pass the original ID to `purgeUser()` and the
roster key to `releaseHeld()`. An ordinary ID that looks like this
encoding gets the usual `__conn:user:` escape.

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

Cross-instance traffic on the dedicated `presence:events:{topic}` Redis pub/sub channel is `{instanceId, topic, event, payload}` with `event` in `'join' | 'leave' | 'updated' | 'fields' | 'heartbeat'` (`fields` carries a field-level `update()` delta as `{key, durable, transient}`). Member-hosting workers use private membership and revision fields on modern relays to keep their heartbeat and durable cache in commit order. A sync-only observer forwards live diffs and heartbeats without retaining a remote roster. After lost or reordered field changes, the next heartbeat or a fresh authorized `sync()` snapshot brings the current durable fields.

Joins are staged with full rollback on failure: local state is set up first, then the Redis hashes are written, then the WebSocket is subscribed. If any step fails (circuit breaker trips, Redis is down, WebSocket closed during an async gap), all prior steps are undone - local maps, the Redis state, and any buffered diff entry are reversed. Compensating join+leave ops on the same key in the same tick collapse to nothing on the wire.

A `join()` for a connection that is already in the room does nothing. While
the first one is still waiting for Redis, a second one waits with it and gets
the same result or the same error. After a `leave()`, a join starts anew.

**Storage layout.** Permit all four key families (`presence:*`) in Redis
ACLs before upgrading. The `{topic}` hash tag places each topic's hashes
in one Cluster slot so join, leave, update and grace scripts stay atomic.

| Redis hash | Fields and purpose |
| --- | --- |
| `presence:topic:{topic}` | One field per `userKey` holding JSON `{data, ts, fields?}`. The optional `fields` object holds durable updates. Backs `list()` and `count()`. |
| `presence:user:{topic}:{userKey}` | Membership tokens keyed by `instanceId` or, with grace, `instanceId:seq` and `grace:<owner>`. One field per live or held generation. |
| `presence:pending:{topic}` | Private identity generations, the committed JSON text in `identity` and erasure receipts named by a digest of the key. Roster reads exclude this hash. |
| `presence:grace:{topic}:{userKey}` | With `grace > 0`, one lease witness per held generation lets a late timer announce final departure once after the public row expires. Reconnects or intentional leaves on any worker retire held leases atomically. |

Redis keeps the JSON text that `JSON.stringify` produced for the selected
member data and each durable field value. Empty arrays, full-precision
numbers and strings cut between the two halves of a surrogate pair survive
joins, updates and roster repairs. Each `update()` merges just the changed
durable fields atomically, so concurrent writes to different fields survive.
The patch travels as one JSON object regardless of field count. The byte
limits still apply. Transient fields stay out of Redis storage.

If the command connection drops, the next heartbeat after reconnect retries
unconfirmed durable changes for members still here. It keeps the last local
change to each field and leaves a different value written by another worker
alone. The retry belongs to that membership and ends when the worker loses it.

Presence takes a JSON snapshot at join and update time. If you mutate a
nested array, call `update()` again to publish the change. Arrays and
objects compare differently even when empty. Reordering object keys alone
does not change an identity or trigger a field update. An update property
omitted by `JSON.stringify` leaves its stored value alone.

Rows may contain JSON whitespace and additional top-level properties.
Writes keep those properties and treat a missing or non-object `fields`
value, including an array, as an empty set of fields.

After a [coordinated upgrade](../../MIGRATION.md#prerequisites-and-upgrade-order),
the next write to a retained private row converts its old `data` value to
`identity`. This preserves the value present at upgrade time.

`HPEXPIRE` expires fields individually after a crash or a grace period.
The last field's expiry removes the hash without a whole-key TTL or an
application cleanup pass.

**Leaving a room.** `LEAVE_SCRIPT` removes the departing field with `HDEL instanceId`
and counts live fields with `HKEYS`, costing O(instances presenting that user).
When none remain, the script also removes the user from the topic hash,
publishes the leave and returns 1 in the same atomic step.

Disconnecting N users takes O(N) Redis-blocked Lua time regardless of
roster size. `HLEN` can include expired fields until background expiry
reclaims them. Both the leave script and `count(topic)` count live fields
instead. `count(topic)` scans O(users on the topic) on the server and
returns only the number.

The close hook writes leaves before its first await, outside the Redis
client's shared in-flight pipeline budget, so simultaneous shutdown can
remove each entry and notify peers.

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
  ttlSeconds: 90,
  grace: 5000 // a reload or a short loss of the network is no leave
});
```

### Usage

```js
// src/hooks.ws.js
import { presence } from '#lib/server/presence.js';

export async function subscribe(ws, topic, ctx) {
  // The topics clients may join. Return a reason to refuse the others.
  if (!topic.startsWith('room:')) return 'FORBIDDEN';
  return presence.hooks.subscribe(ws, topic, ctx);
}

export const { message, unsubscribe, close } = presence.hooks;
```

Your own `subscribe` hook decides about every topic a client asks for, not
only about those with a roster. See [who may subscribe](../operations/authorization.md#client-subscriptions-behind-an-upgrade-hook).

### Options

| Option | Default | Description |
|---|---|---|
| `key` | `'id'` | Field in the selected data for user dedup (multi-tab). The default `select` never copies a credential-shaped or transport name; with one here, presence warns and gives each connection its own key, so the value cannot leak as the roster property name. |
| `select` | the `key` field only | Extract the public roster data from userData; must return an object (`join()` throws a `TypeError` otherwise). The default copies only the `key` field, and only a string or finite-number value. An explicit `select` is used as-is apart from top-level `__`-prefixed, `constructor` and `prototype` names, so make it an allowlist. |
| `heartbeat` | `30000` | TTL refresh interval in ms; any value above 0 and [shorter than `ttlSeconds`](../factory-options.md#a-lifetime-and-its-heartbeat). Alone it raises `ttlSeconds` to three heartbeats if 90 s would not be longer: with `heartbeat: 120000`, the people of a crashed server stay on the list for up to 360 s. Unlike the in-memory plugin, `0` cannot turn it off, since without it every entry would expire after `ttlSeconds`. |
| `ttlSeconds` | `90` | Per-entry expiry in seconds. Entries from crashed instances expire individually after this period, even if other instances are still active on the same topic. For a shorter time set only this value: where 30 s is too long for a heartbeat, it becomes [a third of the lifetime](../factory-options.md#a-lifetime-and-its-heartbeat). With `ttlSeconds: 20` every room gets its list every 6.7 s instead of every 30 s. |
| `maxFieldsBytes` | `8192` | Maximum serialized bytes in one update; oversized or unserializable updates are dropped. |
| `maxTotalFieldsBytes` | `65536` | Cumulative field budget per user, including serialized names and framing. An update exceeding it is dropped as a whole. |
| `maxTopicsPerConnection` | `100` | Maximum presence topics tracked per connection. Excess joins are ignored. For `maxConnections`, `maxTopics` and `releaseHeld`, see [Redis presence grace and capacity](../factory-options.md#redis-presence-grace-and-capacity). |
| `grace` | `0` | How long in ms people stay on the list after their last connection closed. Whoever is back in time causes no leave and no join on any server, for example after a reload, a short loss of the network or a restart of the proxy. The server cannot tell a closed tab from a reload, so whoever closes the tab stays on the list for this time too. `5000` covers the first retry of the client (after 2.25 to 3.75 s); if your proxy needs longer to restart, set more. Needs [`presence.hooks.close`](#usage) with the whole close context. Holds after close codes 1000, 1001, 1005, 1006, 1011, 1012 and 1014, and after a 1013 that the adapter itself sends so that the client recovers. Does not hold after any other 1013, a leave of the client, an unsubscribe, a refusal or an erasure, and not for people without a key. [More about held members](../factory-options.md#redis-presence-grace-and-capacity). |
| `topicThrottle` | `16` | Minimum diff batching interval in milliseconds; `0` flushes on the next timer turn. |
| `clientUpdateFields` | unset | Field names a client may write through a wire `presence-update` frame. Unset, a client frame writes nothing. Set, only the listed names are taken, and the list is also the whole rule for direct `update()` calls in place of the reserved-name guard; every listed name is one clients can write, and prototype and `__`-prefixed names are always left out. A non-array value throws at construction. See [Field-level updates](#field-level-updates). |
| `transient` | `[]` | Dynamic field names (set via `update()`) broadcast live but NEVER persisted to Redis and NEVER included in the `state` snapshot or heartbeat roster. A (re)joining or swept-then-readded client never inherits a stale value (e.g. a disconnected typer). Durable `update()` fields not listed here persist and ride the snapshot. See [Field-level updates](#field-level-updates). |
| `keyspaceNotifications` | `false` | Subscribe to the server's `__keyevent@*__:del`. When a per-topic presence hash is removed (its last field's TTL lapsed - the instance-died scenario), this instance's local subscribers receive an empty `state` event. See [Keyspace cleanup mode](#keyspace-cleanup-mode). |
| `binary` | `true` | Send presence frames as compact binary `0x03` frames to clients that negotiated `presence.protocol:1`, and the identical JSON frames to everyone else, as the adapter's presence plugin does. `false` forces JSON for every client. |
| `snapshotRateLimit` | `{ cooldownMs: 250, burst: 240, refillPerSec: 40 }` | Pace the snapshot requests of the client store and [repeated joins](#repeated-joins) per socket. `false` turns it off. See [Snapshot requests](#snapshot-requests). |
| `consistencyAuditIntervalMs` | `5000` | Interval in ms (`0` up to 2147483647) for the per-instance consistency auditor, a slow unref'd background check that this instance's per-topic member-count map and local reverse index agree on their distinct-user cardinality. Never runs on the hot path. A desync logs and counts under `redis.presence.local-index-desync` (soft); only one that persists across two consecutive audits of the same bounded window escalates to a deferred process restart. Set `0` to disable entirely; a negative or non-number value throws. |

### API

| Method | Description |
|---|---|
| `join(ws, topic, platform)` | Add connection to presence. Rejects with `TypeError`, before retaining state, for a topic containing double quotes, backslashes or control characters. |
| `leave(ws, platform, topic?)` | Leave one room as a participant, or stop observing it if the connection only watches. Omit the topic to release both roles in every room. |
| `sync(ws, topic, platform)` | Send the roster and observe changes without joining. Ignores an invalid topic name before authorization or reads. |
| `update(ws, topic, fields, platform)` | Set dynamic fields on the present user as a field-level delta. See [Field-level updates](#field-level-updates). |
| `list(topic)` | Get current users |
| `count(topic)` | Count unique users |
| `purgeUser(tenantId, userId)` | Remove the selected user from every matching topic. A null tenant selects unscoped topics. The user ID is literal, including glob characters. Every worker discards the member's local tabs from before the erasure and stops their heartbeats. A join after it is a new membership. A failed removal or announcement rejects with `ERASURE_INCOMPLETE` and the confirmed count in `removed`. Retry to finish the erasure. |
| `metrics()` | Synchronous snapshot: `{ totalOnline, heartbeatLatencyMs, staleCleanedTotal }`. See [Metrics snapshot](#metrics-snapshot). |
| `flushDiffs()` | Drain the pending `diff` buffer synchronously. Use in graceful-shutdown paths or tests that need the diff to land before the await chain continues. |
| `clear()` | Deletes every instance's presence entries under this client's `keyPrefix`. Members connected to this instance leave its roster and must rejoin. Other instances keep theirs and write the rows again on their next heartbeat. Use `destroy()` for [per-instance shutdown](../operations/shutdown.md). |
| `destroy()` | Stop heartbeat and subscriber |
| `hooks` | `{ subscribe, message, unsubscribe, close }` - ready-made WebSocket hooks. Destructure for one-line `hooks.ws.js` setup. |

### Participants and observers

A participant appears in the roster. An observer receives the roster and
subsequent changes on `__presence:<topic>`: a connection becomes one through
`sync()`, a tap subscribe or the `presence-snapshot` frame of the client
store. A connection can hold both roles. The hooks check the room grant before
sending a snapshot. A page that `join()` has put in the room may ask without
holding the topic, also when its store is mounted after the call. It gets the
list, stays a participant only, and hears nothing more once it has left. A call to
`platform.checkSubscribe(ws, topic, { requireGrant: true })` checks access
without joining, opening a tap or sending a roster. Pass the full hook
context through custom wrappers so they preserve `authorizationOnly`.

- `leave(ws, platform, topic)` ends the participant role. A connection that
  also observes keeps receiving the roster.
- Unsubscribing or revoking the room ends both roles on that connection.
- Losing `__presence:<topic>` stops the roster on that connection, whether the
  client unsubscribes or the server calls `platform.unsubscribe`, also while
  `join()` is still waiting for Redis. The observer role ends with it. A
  participant stays listed, and its next `presence-snapshot` opens the tap
  again.
- Closing the connection and `clear()` end every role.

Ending the observer role also cancels its pending snapshots, even while the
grant check or the roster read is outstanding, and so does `destroy()`. A
cancelled request sends no `state` frame and opens no tap. This also works in
an app that does not export the `unsubscribe` hook or runs it late. Export
the hook all the same: only it removes a participant who leaves the room from
the roster. The room's Redis channel closes when no participant and no
observer needs it.

#### Changes during a roster read

A connection hears live changes only after its `state` frame is on the way.
The worker therefore keeps the last join, leave or durable field change of
each member that arrives while the roster is read from Redis and applies it to
that roster. A member erased during the read is left out, and a rejoin after
the erasure appears with its new data. If the Redis subscription drops during
the read, an erasure can go unnoticed. The roster then holds only members that
Redis returned, and the [recovered roster](#redis-subscriber-recovery) brings
the others. The first diff after a `state` frame can repeat a change the
roster already has.

#### One user on several servers

When a user joins on two servers with different data, for example a new
display name, every server ends with the data Redis holds: that of the join it
confirmed last. Redis numbers the writes of a member, and events carry that
number, so a worker drops the lower one when two arrive in the other order. A
field update leaves the selected data alone, and a row written back after a
data loss gives way to any join.

The numbers follow the clock of the server that writes. They keep rising when
Redis restarts empty or a failover loses the last writes, so the next change
of name wins. Keep the server clocks in sync. If a clock is further behind
than the time since a lost write, the other servers ignore that change until a
later one. If a clock ran ahead before the failover, viewers can see both
names in turn until the next change.

A failover can also lose a leave. The other servers have heard it, so when the
user joins again, viewers who are already there miss them for up to one roster
TTL. A viewer who opens the room sees them at once.

Events without a number, from an older version, apply in the order they arrive
until a numbered one is known for that member.

#### Snapshot requests

The client store asks for a snapshot with a `presence-snapshot` frame on every
open. Each socket may send 240 of them at once and earns 40 more per second,
so a reconnect to 100 rooms loads them all right away. The same topic is
served at most every 250 ms: if a store remounts sooner, its requests share
one pending refresh with the latest state. A socket can have twice the burst
in distinct topics waiting, at least 512 and at most 4096; further ones are
dropped. Leaving the room gives up its waiting request. A wire subscribe to
`__presence:<topic>` counts as a snapshot request too.

A request that arrives while `platform.subscribe(ws, topic)` still waits for a
subscribe hook gets the outcome of that call. This needs an adapter that
exports `afterServerGrant` from its `subscriptions` entry. With an older one
the request is refused, and a page that only watches the room stays empty.

Set `snapshotRateLimit: { cooldownMs, burst, refillPerSec }` to change any
of the three. A zero cooldown leaves the socket budget in place. Direct
calls to `sync()` are never delayed.

#### Repeated joins

Every join sends the whole roster to the client, and the join and the leave go
through Redis to every instance. `snapshotRateLimit` therefore also paces the
joins of `presence.hooks.subscribe`. They have a budget of their own with the
same settings, and its burst is at least `maxTopicsPerConnection`, so a page or
a reconnect joins all its topics at once. A client that leaves a topic and joins
it again within 250 ms joins when that time is over: the answer to that
subscribe, or to its `subscribe-batch`, and the roster arrive up to 250 ms later.
Fields that `update()` sets for it in that time appear with the join, as many as one
update may hold (`maxFieldsBytes`).
When it leaves before that, nobody hears of the second join. All subscribes that
wait for one topic share the same turn.

A subscribe whose join did not happen is refused with `RATE_LIMITED`, so a
connection is never in a topic without a place in its roster. That is the case
when the topic is taken back while the join waits, and for every subscribe while
512 joins already wait. The bundled client asks again by itself.
A direct `join()` is not paced, so a `subscribe` hook of your own should
return `presence.hooks.subscribe(ws, topic, ctx)` instead.

**Erasure.** `purgeUser` deletes a member's rows and publishes the leave in one
atomic step per topic. It also leaves a receipt in Redis for the roster
lifetime. The receipt holds a digest of the key and a stamp, never the user
ID. Joins and erasures of a member carry stamps in the order Redis ran them,
whatever the workers' clocks say:

- A worker drops heartbeats, joins and field changes that come from before
  the erasure, even when they arrive after it.
- A join that follows the erasure stays, even when the leave reaches that
  worker late. Calling `join()` as soon as `purgeUser()` resolves is safe.
- A worker that missed the leave finds the receipt on its next successful
  heartbeat and retires the member then. Running `purgeUser` there works at
  once, also for topics Redis no longer knows.

Each worker remembers recent erasures on its active channels for one roster
TTL, as fingerprints and at most one million.

**Rejoining and leaving.** On Redis and Valkey Cluster, the primary that owns
the roster publishes joins, identity and field changes, heartbeats, leaves
and erasures. This keeps a leave from overtaking a join on another node.
Redis assigns a stamp to the membership that all tabs and workers share.
Redis reserves the highest membership stamp in one private field per topic
and refreshes it for two roster TTLs on joins and topic heartbeats. Grace
holds extend it to the grace window plus two TTLs. After an ordinary final
departure it remains for one to two TTLs when the heartbeat is at most one
third of the TTL. A cold departure restores a missing watermark without
lowering an existing one. The field contains no user ID. A new membership
gets a higher stamp even if its worker's clock runs behind.

Workers check the stamp on joins, updates, heartbeats and leaves, including
the replies to their own leave requests. Late frames from a previous
membership cannot replace the new one or bring back a departed member.
Each worker remembers up to one million member fingerprints and their
latest stamps for one roster TTL. These stamps stay off the client connection.

Workers of 0.6.0-next.66 send no stamp. Their joins and updates name the
membership instead, and a leave ends whichever one is active, so members who
join or leave there appear and disappear here at once. A late join or update
of a membership that has ended is still dropped. An unstamped heartbeat after
a departure or replacement refreshes only an existing client key, without
replacing its data or adding a member that is absent. In two cases a user who
joins on such a worker shows up here only after one roster TTL: after
`purgeUser`, and when the user's last join before that was given up before
Redis had confirmed it to the worker. Frames of older versions, without a
stamp or a name, are ignored after a known departure for the same time.

**Lost rows.** Missing rows without a receipt are not a departure. After a
Redis restart without persistence, an outage longer than `ttlSeconds` or
another instance's `clear()`, connected members keep their place and their
subscription. The next successful heartbeat, or an earlier durable field
change of the member, writes their rows back, durable fields included. Until then `list()` and new snapshots can lack them. A grace
hold Redis never recorded still ends with its timer and announces the leave.

### Field-level updates

`update(ws, topic, fields, platform)` sets dynamic fields on the present user (typing, a selection range, a lock map) as a field-level delta - only fields whose value actually changed are merged and broadcast, in the next `diff` under `updates[key]`. The update applies to the *user* (per dedup key), so any of a multi-tab user's connections, on any instance, may call it; a connection that is not present on the topic is a silent no-op. While its join is on the way, the fields wait for it.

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

**Updates from server code.** The store reads `select` each time a connection
joins a topic. While `clientUpdateFields` is unset, a direct `update()` cannot
change the key field or any other reserved name below. It can overwrite every
other selected field: if `select` returns `name`,
`update(ws, topic, { name })` changes the name everyone sees. Check values that
come from a user before you pass them on. With a list, `update()` writes exactly
the listed names, including the key field or `role` if you list them.

| `clientUpdateFields` | Server writes | Client writes |
| --- | --- | --- |
| Unset | Any unreserved name, including a server-owned value like `isHost`. | None. |
| Configured | Only listed names. | The same names for the client's own entry. |

Keep `clientUpdateFields` unset for server-only updates. Every listed
name is client-writable, so it cannot make `role` a server-only field.

**Reserved names.** While `clientUpdateFields` is unset, the key field, `id`,
`userId`, `role`, `roles` and `userRole` are reserved regardless of case or
separators. A configured key without ASCII letters or digits after lowercasing
reserves only its exact spelling. Outside production, the first refusal of each
identity name logs a warning. While the list is unset, the store also rejects
credential, personal-data and transport names such as `apiKey`, `email` or `ip`,
and names longer than 64 UTF-16 code units. The presence update rule and
the shared field-name rule both reject longer names before their cache lookups.
At exactly 64 units the usual field checks still apply.

A configured `clientUpdateFields` list replaces those checks. If it contains
`role` or `email`, every client can write that field for its own entry.
`__`-prefixed names, `constructor` and `prototype` are always refused.

Relayed updates and Redis reads apply the same dynamic field checks.
Identity data follows the local join rules above. `list()` returns the
same identity and durable fields as the `state` snapshot.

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

Some connections end without presence hearing about it: the runtime drops the
close event, or your app does not pass its closes to `presence.hooks.close`.
The heartbeat finds these dead sockets and removes their people from the list.
The guard is for a heartbeat that finds many of them at once.

It is on by default. If one heartbeat finds that **`threshold`** (15%) or more
of the tracked sockets have died, and at least **`minPopulation`** (8) are
tracked, it holds their people on the list for up to **`holdMaxMs`** (90000):
no leave is sent and their entries in Redis stay alive. Whoever has not come
back by then is removed. While it holds anybody, it also holds every socket that
dies later, each for its own `holdMaxMs`. Otherwise dead sockets below the
threshold are removed at once.

The guard does nothing for a connection whose close arrives, however many close
at the same time. There the person leaves at once, or after
[`grace`](#options) if you set it. Use `grace` to keep people on the list while
they reconnect.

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

If the people behind the dead sockets have really left, the list shows them for
up to `holdMaxMs` longer. `selfPreservation: false` removes them at the
heartbeat that finds them. Observability: the
`presence_self_preservation_active` / `presence_self_preservation_held` gauges,
the `presence_self_preservation_activations_total` counter, the `onChange`
callback, and the synchronous accessor.

### Leaves during an outage

When a leave gets no answer from Redis, or the circuit breaker is open, the
worker keeps it and sends it again after each heartbeat. The user disappears
from the room with the first heartbeat after Redis is back, and every other
worker hears one leave. The same holds for a member whose `grace` window ends
during the outage, and for a join that failed after Redis had stored it.

A user who comes back first stays present, on the same worker or another one.
The worker keeps up to 100,000 such leaves, each for `ttlSeconds`. A leave
beyond that, one that Redis refuses, and one still waiting when the process
stops are not sent again, and the entry expires after `ttlSeconds`.

### Redis subscriber recovery

When Redis restores the subscription, the worker reads one roster for each topic with local members or observers. Up to eight topics recover at once. The worker publishes a local `state` on `__presence:<topic>` using the same field rules as `sync()`. A room held open only for a reconnect grace period needs no snapshot.

Clients keep receiving live changes while Redis answers. A join, departure, erasure or durable field change during the read marks that member for a fresh read. The worker uses `HMGET` on the same topic hash to check just those members. Allow that command alongside `HGETALL` in Redis ACLs. The snapshot uses the stored identities and allowed fields, so a delayed join cannot restore an erased member and an old update cannot overwrite a newer value.

The snapshot replaces queued diffs for that topic, including changes waiting for `topicThrottle` before the interruption. Pending transient updates received during recovery still go out as a diff for members who remain present, including across a retry. Transient updates never enter the snapshot. A local durable update whose Redis write was not confirmed also stays queued behind the snapshot. A later update for that field supersedes the unconfirmed value, so a committed replacement is not replayed again.

Each read tracks up to 4096 member keys and changed field names combined. Repeated writes to the same field take one slot. If members change during a recheck, the worker checks them again, up to three rechecks per roster. On overflow or continued changes after the third check it starts one fresh roster read. If that attempt also exceeds either bound, the worker skips the snapshot. A member who left during the interruption then stays visible until the client ages it out or receives a later snapshot. When Redis cannot answer the read, for example because the connection for commands is not back yet, the worker reads the roster again as soon as it is, or after the next heartbeat. A skipped snapshot, failed read or failed publication leaves queued diffs available for the usual flush. A further interruption invalidates the unfinished read.

### Keyspace cleanup mode

If a worker crashes, it cannot publish leave diffs. A sync-only observer can keep showing the previous roster until the client ages it out or receives a fresh snapshot.

With `keyspaceNotifications: true`, the worker subscribes to `__keyevent@*__:del`. Redis removes the topic hash when its last field expires. The worker checks that the key is still absent before publishing an empty `state`. It matches both the driver's and the application's key prefixes and lets the driver add its own prefix to the existence check. A new join supersedes a pending check. A confirmed deletion supersedes an older recovery read and any queued diff for that topic.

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

Instead of writing presence handlers manually, destructure `presence.hooks`.
This is enough for public topics in an app without an `upgrade` hook:

```js
// src/hooks.ws.js
import { presence } from '#lib/server/presence.js';
export const { subscribe, message, unsubscribe, close } = presence.hooks;
```

`subscribe` handles both regular topics (calls `join`) and `__presence:*` topics (sends the current list, and resolves the denial reason when the caller may not observe the topic). `close` calls `leave`. With public topics, a client that asks for the list of a room it has not joined receives it and is not listed. With the server-grant gate armed, or with a `subscribe` hook of your own, the client must hold the room first. The exported `subscribe` is marked as a plugin side effect, so it does not disarm an armed `authorizeWireSubscribe` server-grant gate for application topics; a wrapper function like the one below is app code, and the gate steps aside for it.

Behind an `upgrade` hook that gate is armed by default, and the exported hooks
alone let no client into a topic. Decide in a `subscribe` hook of your own, or
see the [other ways to allow a topic](../operations/authorization.md#client-subscriptions-behind-an-upgrade-hook).
The same wrapper is the place for logging and other custom logic:

```js
// src/hooks.ws.js
import { presence } from '#lib/server/presence.js';

export async function subscribe(ws, topic, ctx) {
  // Return a REASON to deny. A bare `return` yields `undefined`, which the
  // adapter reads as ALLOW - so a gate written that way lets every
  // unauthenticated socket straight through.
  if (!ws.getUserData()?.authenticated) return 'UNAUTHENTICATED';
  // Name the topics too, or every signed-in user can join any topic.
  if (!topic.startsWith('room:')) return 'FORBIDDEN';
  // RETURN the hook's result. It resolves to the platform's denial reason
  // when the topic is refused; discarding it subscribes the socket to a topic
  // the platform said no to and withholds only the roster.
  return presence.hooks.subscribe(ws, topic, ctx);
}

export const { message, unsubscribe, close } = presence.hooks;
```
