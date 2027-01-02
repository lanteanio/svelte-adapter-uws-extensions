# Connection registry

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

[Register connections alongside the bus and presence](combined-hooks.md).

The adapter's `platform.request(ws, ...)` is single-instance: it takes a local `ws` reference, so it only works against connections owned by the calling instance. `createConnectionRegistry` is the cluster-routed counterpart - a `userId -> {instanceId, sessionId, ts}` map in Redis plus a per-instance push channel that lets any instance route a request to whichever one currently owns a given user's WebSocket. To close every matching socket and fence late arrivals across replicas, use [Redis identity revocation](../redis-revocation.md).

### Setup

```js
// src/lib/server/registry.js
import { redis } from './redis.js';
import { createConnectionRegistry } from 'svelte-adapter-uws-extensions/redis/registry';

export const registry = createConnectionRegistry(redis, {
  identify: (ws) => ws.getUserData()?.userId
});
```

Wire the open / close hooks so each connection is tracked cluster-wide:

```js
// src/hooks.ws.js
import { registry } from '#lib/server/registry.js';

export const open = registry.hooks.open;
export const close = registry.hooks.close;
```

The `identify` function returns the user identity for a WebSocket (return `null` / `undefined` for anonymous connections; the registry skips them).

Ids are registered as text. A finite number or bigint, such as a serial primary key, becomes its decimal text, so 42, `42n` and `'42'` are one user and 0 is the user `'0'`. Return a string or bigint for ids above 2^53, because a JavaScript number is rounded there. Targets are always strings: reach that user with `registry.send('42', ...)`. `''` and `false` mean anonymous as well. Any other value, for example a MongoDB `ObjectId` or `NaN`, registers nothing and is reported once as [`EXTENSIONS-ERR-REGISTRY-ID-INVALID`](../errors.md#extensions-err-registry-id-invalid). Return its text instead, `String(user._id)`. The same rules apply to [`sessionIdentify`](#registry-request-session).

The registry reads the per-connection `WS_SESSION_ID` slot the adapter stamps on userData, so no other configuration is required.

### Cluster-routed request/reply

<!-- doc-code: ambient names="actuallyDelete,registry" -->
```js
// From any instance:
const reply = await registry.request('user-123', 'confirm-action', { op: 'delete' }, {
  timeoutMs: 5000
});
if (reply.confirmed) await actuallyDelete();
```

The lookup resolves which instance currently owns `user-123`'s connection. If that's the calling instance, the request short-circuits to a local `platform.request(ws, ...)` - no Redis hop. Otherwise the request envelope ships across the per-instance push channel, the owning instance calls `platform.request` locally, and the reply ships back on the origin's push channel.

Wire envelopes (internal):

| Direction | Channel | Payload |
|---|---|---|
| Origin -> owner | `{prefix}__push:{ownerInstanceId}` | `{type:'request', ref, sessionId, event, data, replyTo, timeoutMs}` |
| Owner -> origin | `{prefix}__push:{originInstanceId}` | `{type:'reply', ref, data}` or `{type:'reply', ref, error}` |

`request(...)` rejects on:

- the target user being offline (no entry in Redis): `REGISTRY_TARGET_OFFLINE`
- the lookup failing, because Redis did not answer or the circuit breaker is open: `REGISTRY_LOOKUP_FAILED`. See [Lookups that fail](#registry-failed-lookups)
- the request timing out (`timeoutMs` exceeded)
- the owning instance reporting a handler error from its `platform.request`

Mid-flight migration (user reconnects to a different instance between lookup and reply) surfaces as a timeout on the origin; the owning instance's late reply lands on a missing pending entry and is dropped with a `push_late_replies_total` increment. See [Edge cases](#registry-edge-cases) below.

<a id="registry-failed-lookups"></a>

### Lookups that fail

While Redis or the circuit breaker refuses the lookup, the registry cannot know whether a user is connected to another instance. It then delivers to the user's socket on the calling instance if there is one. Without such a socket:

- `request` and `requestSession` reject with `REGISTRY_LOOKUP_FAILED`. `err.cause` is the Redis error or the `CircuitBrokenError`. Do not treat the user as offline; ask again after a few seconds.
- `send` and `sendCoalesced` drop the message, count `result="error"` and resolve.

`lookup` and `lookupSession` return `null` in this case, as they do for a user without an entry. `sendTo` reads the index in memory and is not affected.

<a id="registry-after-an-outage"></a>

### Connections during a Redis outage

A user who connects, reloads the page, or opens or closes a second tab while Redis is down can be reported as offline until the next heartbeat of that server after Redis is back. Until then the server that holds the socket does not use it either, because the same user can have a newer tab on another server. The heartbeat writes the open tab into the entry, also over a closed tab the same server could not remove, and puts the user back into the index of `sendTo`.

If the page reconnects to another server while neither of the two reaches Redis, the entry of the closed tab stays until `ttlSeconds` have passed. The next heartbeat of the new server then writes its own.

### Storage shape

| Key | Shape | Notes |
|---|---|---|
| `{prefix}conns:{userId}` | Hash `{instanceId, sessionId, ts, attrs?, __after__?}` or `{__erased__}` | The most recent connection owns the route for `request(...)`. The row stores `attrs` as JSON when `attributes(ws)` returns at least one value. |
| `{prefix}__push:{instanceId}` | Pub/sub channel | Each instance subscribes to its own channel. Inbound messages dispatch by `envelope.type`. |
| `{prefix}__registry-events` | Pub/sub channel | Every instance listens for `forget` events. With `attributes`, `open` and `close` events maintain the secondary index for `sendTo(...)`. |

When the newest tab closes, the registry immediately tries to restore the most recently opened tab still connected to that instance. Opening order holds even if the app session writes finish out of order. The restored tab keeps its original transport session and attributes. Closing an older tab leaves the current one alone. `size()` counts users.

Each retained tab counts against the [registration limit](../reference/capacity.md). At the limit a new connection can replace the active one, but the registry cannot retain the displaced tab. Erasing a user discards all of that user's saved registrations.

When several instances still have live tabs, the first one to restore a missing row wins. That tab can be older than a tab on another instance. A broken connection can also win before its idle timeout, in which case a request may time out.

Compare-and-delete on `close` removes a routing row only when its stored `instanceId` still matches this instance, preserving a connection that migrated to a peer. Each heartbeat refreshes the row of the newest tab on this instance. If the row is absent, a still-connected local user restores its captured registration, including attributes. This restores `request`, `send` and `sendCoalesced` routing within one heartbeat after a newer owner disconnects or expires, including registries without `attributes`. A connection never overwrites or renews the row of another instance. A queued refresh is discarded if its local connection closes, is replaced, or is erased before Redis dispatch.

`purgeUser()` removes the registration and leaves a numeric `__erased__` stamp in the same Redis hash with a `ttlSeconds` expiry. Lookups ignore this marker. A fresh login can register immediately, even in the same millisecond. Each new owner records which erasure it followed in `__after__`. When the owner closes, the hash keeps the stamp and its remaining expiry. Losing the entire hash also loses the stamp.

A worker that missed `forget` checks the stamp when restoring a tab, on heartbeat and on subscriber reconnect. A fresh login also discards saved tabs from before the erasure. A delayed `forget` leaves newer tabs in their original opening order. If a tab is still waiting for its Redis transaction reply when the worker learns of an erasure, delivery to that tab stops until the reply proves it opened after the erasure. A closed tab cannot regain the route through a late reply.

After resubscribing, a registry with `attributes` keeps routing through the current index while it scans Redis. It applies the scan results after the scan finishes, preserving live changes received in the meantime. A `close` that arrives during a scan discards only a row of the instance that sent it. If a Cluster master cannot be read, the entries it holds stay as they are and the next heartbeat scans again. Erasure checks compare the local socket and the indexed route separately, so a newer remote login stays reachable when an older local socket retires.

### Options

| Option | Default | Description |
|---|---|---|
| `identify` | (required unless `identifyIdentity`) | `(ws) => userId | null`, where the id is a string, finite number or bigint. Anonymous connections are skipped. `identifyIdentity: (ws) => ({ tenantId, userId }) | null` replaces it (configuring both throws): users are keyed by the exact tenant-qualified identity and `lookup`, `send`, `sendCoalesced` and `request` take that object ([tenant-qualified erasure identity](../tenant-erasure-identity.md)). |
| `attributes` | - | `(ws) => Record<string, string | number | boolean>`. Required for `sendTo(...)`. Captures per-user attributes at registration time for tenant- / role- / cohort-scoped broadcasts. Numbers and booleans are coerced to strings for index-key consistency; nested objects, arrays, and `null` values are dropped (shallow values only). |
| `keyPrefix` | `''` | Prefix prepended to all registry keys and channels. Stacks with the underlying client's `keyPrefix`. |
| `ttlSeconds` | `90` | Expiry in seconds. For a shorter time set only this value: where 30 s is too long for a heartbeat, it becomes [a third of the lifetime](../factory-options.md#a-lifetime-and-its-heartbeat). If you set both, allow at least three heartbeats. The default covers three 30-second intervals. After two missed beats the next refresh is due at expiry, so add headroom for delays. |
| `heartbeat` | `30000` | TTL refresh interval in ms, [shorter than `ttlSeconds`](../factory-options.md#a-lifetime-and-its-heartbeat). Each tick `EXPIRE`s every locally-owned entry. Alone it raises `ttlSeconds` to three heartbeats if 90 s would not be longer. |
| `requestTimeoutMs` | `5000` | Default timeout for `request(...)` calls. Overridable per call via `options.timeoutMs`. |
| `breaker` | - | Gates lookups, heartbeats, index refreshes and erasure. Registrations (`hooks.open`), disconnect cleanup and replies to accepted requests still run without changing the breaker; after a failed registration, the next heartbeat restores missing user and app-session routes for connected sockets, including anonymous sessions, while another owner's row keeps its own expiry. `sendTo` and post-lookup deliveries still send while open, reporting outcomes only when admitted. A refused tenant-qualified erasure still announces `forget` so owning peers drop their local rows. |
| `metrics` | - | Optional Prometheus metrics registry. |

### API

| Method | Description |
|---|---|
| `lookup(userId)` | Resolve a userId to its current entry (`{instanceId, sessionId, ts}`) or `null`. `null` means no entry, or one that [could not be read](#registry-failed-lookups). |
| `request(target, event, data?, opts?)` | Cluster-routed request/reply. Resolves with the reply. |
| `send(target, topic, event, data?)` | Cluster-routed `platform.send` counterpart. Fire-and-forget. See [Targeted sends](#registry-targeted-sends) below. |
| `sendCoalesced(target, message)` | Cluster-routed coalesce-by-key send. Fire-and-forget. See [Coalesced sends](#registry-coalesced-sends) below. |
| `sendTo(criteria, topic, event, data?)` | Attribute-targeted broadcast across the cluster; resolves to the dispatched recipient count. Requires `attributes` option. See [Attribute-targeted broadcast](#registry-sendto) below. |
| `size()` | Count of users registered to THIS instance (local view, scrape-time). |
| `instanceId` | Stable id for this instance, also the name of its push channel. |
| `hooks.open` / `hooks.close` | Wire as ready-made WebSocket hooks. |
| `destroy()` | Stop the heartbeat timer and Redis subscriber. Once shutdown starts, `request`, `requestSession`, `send`, `sendCoalesced` and `sendTo` reject new calls with `REGISTRY_DESTROYED`. |

<a id="registry-targeted-sends"></a>

### Targeted sends

`registry.send(target, topic, event, data)` is the cluster-routed counterpart to the adapter's `platform.send(ws, topic, event, data)`. Lookup resolves the owning instance, self-targeting short-circuits to a local `platform.send`, otherwise a fire-and-forget envelope `{type:'send', sessionId, topic, event, data}` ships on the owner's push channel.

<!-- doc-code: ambient names="registry" -->
```js
registry.send('user-123', 'notifications', 'incoming', { id: 42 });
```

Fire-and-forget: no Promise<reply>, no acknowledgement. Callers who need a delivery signal should use `request(...)` instead. A user offline at lookup-time silently drops with `push_sends_total{result="offline"}`. Mid-flight migration (user disconnects between lookup and arrival) drops on the receiver with `push_sends_total{result="late"}`.

<a id="registry-coalesced-sends"></a>

### Coalesced sends

`registry.sendCoalesced(target, { key, topic, event, data })` is the cluster-routed counterpart to the adapter's `platform.sendCoalesced(ws, ...)` - one slot per `(connection, key)` tuple, latest-value-wins. Fire-and-forget; no reply path, no `Promise<reply>`.

<!-- doc-code: ambient names="registry" -->
```js
registry.sendCoalesced('user-123', {
  key: 'cursor:doc-7',
  topic: 'doc:7',
  event: 'cursor',
  data: { x: 410, y: 220 }
});
```

Routing follows the same shape as `request(...)`: lookup the owning instance, self-target short-circuits to a local `platform.sendCoalesced(ws, ...)`, otherwise a fire-and-forget envelope `{type:'coalesced', sessionId, key, topic, event, data}` ships on the owner's push channel and the receiver calls `platform.sendCoalesced` locally.

Per-`(connection, key)` replacement happens on the receiver via the adapter's existing coalesce semantics: the value that arrives last wins. Values sent one after the other arrive in that order, so the newest one stays, with the exceptions under [Order of messages](#registry-message-order).

Best fit: targeted latest-value streams where the target is a *user*, not a topic. Cursor positions inside a doc, typing indicators between two users, presence-state pushes from a moderator to a single subscriber. Topic-broadcast coalesce (every subscriber sees the same stream) already works cluster-wide via `bus.wrap(platform).publish(...)` on either bus with per-receiver aggregation; this method covers the remaining gap.

<a id="registry-message-order"></a>

### Order of messages

Messages from one instance to one user arrive in the order they were sent. This covers `request`, `requestSession`, `send`, `sendCoalesced` and `sendTo`, on a single Redis and on a Redis Cluster. On a Cluster all messages for one instance go through the master that owns the hash slot of its push channel.

The methods find the user in different ways, so await one call before the next when you mix them. Do the same with a Cluster client that reads from replicas (`scaleReads`), because two lookups can then take different nodes.

The order is not guaranteed:

- while the user moves to another instance,
- while the connection to that Cluster master is lost or its slots change owner. The instance then sends through one other master that is ready. A message whose answer was lost can arrive twice, and one that the old master still held arrives late, after newer ones, or is lost. Once the client knows the new owner, about a second after the takeover, the order holds again without a restart.
- after a master hung until a replica took over. While it hangs with its connections open, every message to the instances whose channel it owns waits, and `request` to their users can time out. The held messages then arrive late, after newer ones.
- between messages from different instances.

If an older value must never replace a newer one in these cases either, put a counter into the data and drop lower values in the client.

<a id="registry-sendto"></a>

### Attribute-targeted broadcast

`registry.sendTo(criteria, topic, event, data)` is the cluster-routed counterpart to the adapter's `platform.sendTo(filter, ...)`. Captures per-user attributes at registration time via the `attributes(ws)` option, indexes them in memory on every instance, and resolves a match into one envelope per owning instance. Keys are entirely user-defined - whatever you return from `attributes(ws)` is what `sendTo` can match against. Own scalar keys named `__proto__`, `constructor` and `prototype` work like any other key; inherited keys are ignored. `lookup().attrs` is a null-prototype record, including when empty, so inspect it with `Object.keys`, `Object.entries` or `Object.hasOwn`. The adapter's `platform.sendTo` examples use `userData.role === 'admin'`; the cluster version follows the same shape:

<!-- doc-code: ambient names="payload,redis" -->
```js
import { createConnectionRegistry } from 'svelte-adapter-uws-extensions/redis/registry';

const registry = createConnectionRegistry(redis, {
  identify: (ws) => ws.getUserData()?.userId,
  attributes: (ws) => {
    const ud = ws.getUserData();
    return { role: ud.role, region: ud.region };
  }
});

// Broadcast to every connection where attributes.role === 'admin':
registry.sendTo({ role: 'admin' }, 'alerts', 'warning', { message: 'High load' });

// Compound match (AND across keys):
registry.sendTo({ role: 'admin', region: 'eu' }, 'audit', 'created', payload);
```

`platform.sendTo(filter, topic, event, data)` accepts a filter function - functions don't serialize across instances, so the filter-function escape hatch is deliberately not lifted here. The cluster shape is shallow equality only: one literal value per attribute key, AND across keys. No regex, no array containment, no nested-object queries. Apps that need richer queries should publish to a dedicated topic and route their own broadcasts.

How it works:

1. Each instance maintains an in-memory secondary index with `Map<attrKey, Map<attrValue, Set<userId>>>` plus `userId -> attrs` and `userId -> instanceId` maps. Remote entries become due for revalidation `ttlSeconds` seconds after their last open event or authoritative Redis read. The next heartbeat revalidates them in groups of at most 100. `sendTo` uses the current index without awaiting Redis reads. An entry stays in use while it is checked and while Redis reads fail, so an outage does not hide users who are still connected. Remote attributes can therefore stay in memory for as long as Redis is unreachable. A confirmed absent `lookup` removes the cached entry immediately for users with no local connection. A foreign owner retains its lease even during overlapping local connections. Prefer opaque cohort identifiers over raw email or phone attributes.
2. Every event on `{prefix}__registry-events` goes through the Redis node that owns the user's `conns:` row. The open and restore announcements run with the row writes. The erasure stamp identifies a later login even when the `forget` announcement arrives after it.
   - **Open.** `hooks.open` publishes `{type:'open', userId, instanceId, attrs, after?}` in the same command that writes the row. A socket that closes while waiting for the subscriber skips registration. If the writes are already in flight, the close follows them.
   - **Erasure.** After removing a registration, `purgeUser()` publishes `{type:'forget', userId, instanceId, stamp}`. A delayed event leaves a login that followed that stamp in place. A `forget` without a stamp, including one from an older worker, withdraws the route unconditionally.
   - **Close.** Compare-and-delete protects against a stale close from a previous owner. Successful closes publish `{type:'close', userId, instanceId}`.
   - **Restore.** After a close, the same instance and peers with a surviving socket can immediately try to restore a missing row. A newer owner's row stays intact. The script announces a restored row and also announces a renewal triggered by a close. If the open exceeds `maxEnvelopeBytes`, the owning instance still matches the tab's attributes locally, but peers receive no open event.
   - **Overlapping connections.** A local socket stays authoritative unless Redis confirms during a local close that another instance owns the row. While Redis checks a displaced tab for erasure, `sendTo` skips that tab. If Redis confirms a peer, `sendTo` follows that peer's indexed opens, including delayed opens and subsequent tabs on the same peer. An announcement alone cannot redirect a new local connection.
3. The first `hooks.open`, `sendTo`, or call that needs another instance subscribes and then fills the index by SCAN-ing the existing `{prefix}conns:*` hashes and calling HGETALL on each. Events that arrive during the scan are applied as well. Until that scan has finished, `sendTo` waits for it, at most 5 seconds, so it also reaches users from an instance without sockets of its own. If Redis refuses the subscription or the scan, `sendTo` uses what the index holds, and the next heartbeat tries again.
4. `sendTo(criteria, ...)` resolves matching userIds via the local index, groups them by their owning instance, fires once per owning instance on the existing `{prefix}__push:` channel: `{type:'sendTo', criteria, topic, event, data}`.
5. Each receiving instance re-resolves matches against its own authoritative local index and calls `platform.send(ws, topic, event, data)` for each match. Authoritative-on-receiver matching tolerates one round of sender-index staleness from a fast user migration.

`sendTo` resolves to a recipient count: local sends that do not throw plus users in the sender index for each owner whose Redis publish succeeds. Zero means no recipient was dispatched. Remote counts describe dispatched targets, without acknowledgement: the receiving index can change and peers can disconnect before delivery. `push_sendto_recipients_total` records the same count, including local sends completed before an oversized remote envelope throws. `push_sendto_total` records one sender-side outcome per call:

| `result` label | Meaning |
|---|---|
| `ok` | At least one match resolved; envelopes published successfully (or only self-matches that delivered locally without Redis traffic). |
| `empty` | No matches resolved by the local index. The call no-ops. |
| `error` | At least one Redis publish failed; partial delivery still occurred for the successful publishes and any local self-matches. |

Eventual consistency caveats:

- **Mid-flight migration.** A user reconnecting on a different instance between the sender's index lookup and the receive can produce a single best-effort missed delivery while the registry-events channel propagates the migration.
- **Pub/sub disconnect.** The index can miss events while the subscriber is offline. `lookup(userId)` reads the Redis hash directly. After resubscribing, the registry checks local registrations and reconciles the index with a new scan.
- **Topics outside the bus.** Only topics published via `platform.send`/`platform.publish` reach the receiving connections; matched users with no active subscription on the targeted topic still receive the event since `platform.send` is per-connection, not per-topic.

For exact targeting (audit log, billing, transactional broadcasts), use `request(...)` per userId or fan out via topic subscribers with the bus.

### Metrics

| Metric | Description |
|---|---|
| `push_requests_total{result="ok|offline|timeout|error"}` | Outcomes for `request(...)` calls. `ok` is a successful reply; `offline` is a missing or local-ws-gone entry; `timeout` is no reply within `timeoutMs`; `error` is a handler-thrown error, a failed lookup or a Redis publish failure. |
| `push_reply_latency_ms` | Histogram of request-publish to reply-receive in milliseconds (success path). |
| `push_registry_size` | Gauge: connections registered to this instance. Scrape-time, no continuous accounting. |
| `push_late_replies_total` | Counter: replies that arrived after their request expired or migrated. |
| `push_coalesced_total{result="ok|self|offline|late|error"}` | Outcomes for `sendCoalesced(...)`. `ok` is a successful cross-instance publish; `self` is a successful self-target; `offline` is a missing entry or local-ws-gone; `late` is a receive-side miss (sessionId not in the local map - target migrated/closed between dispatch and arrival); `error` is a failed lookup, a Redis publish failure or a thrown `platform.sendCoalesced` on either side. |
| `push_sends_total{result="ok|self|offline|late|error"}` | Outcomes for `send(...)`. Same result space as `push_coalesced_total` - `ok` cross-instance, `self` short-circuited locally, `offline` entry missing or local-ws-gone, `late` receive-side miss after migration, `error` lookup or Redis publish failed or local `platform.send` threw. |
| `push_sendto_total{result="ok|empty|error|refused"}` | Outcomes for `sendTo(...)`. `ok` is "at least one match resolved, all publishes succeeded (or only self-matches)"; `empty` is "no matches resolved by the local index"; `error` is "at least one Redis publish failed." Per-call counter, not per-target - one `sendTo` produces exactly one increment regardless of how many matches it fans out to. `refused` counts an oversized remote envelope after local delivery. |
| `push_bus_dropped_total{reason="instance_id|type|shape|reply_to"}` | Counter: messages from other instances dropped because a field was malformed: the sender's id, the event type, the request itself or the reply address. |
| `push_sendto_recipients_total` | Dispatched recipients: completed local sends plus sender-index users on owners with successful Redis publishes. Excludes throwing local sends and failed publishes; includes local sends before an envelope refusal. Remote delivery is unacknowledged. No user, cohort or topic labels. |

### Registry edge cases

- **User reconnects to a different instance mid-request.** The origin's pending entry waits on the OLD instance's reply channel. The user's new connection won't reply on that channel; the request times out. Any late reply from the old instance after teardown lands on a missing pending entry and is silently dropped (`push_late_replies_total` increments).
- **Owning instance crashes between request publish and local `platform.request`.** Same shape as above - request times out. The Redis entry remains until the TTL expires (sliding heartbeat cleared by the dead instance), after which subsequent `request(...)` calls see `result="offline"` from the lookup.
- **Self-targeting** (the origin instance owns the user). Short-circuits to a local `platform.request(ws, ...)` without round-tripping Redis. One conditional in the dispatcher; not a special case at the API surface.
- **Anonymous connections.** `identify(ws)` returning `null` / `undefined` makes the open / close hooks no-op. Anonymous users are not addressable through the registry by design (unless they carry an app session - see below).

<a id="registry-request-session"></a>

### Routing by app session

Pass a `sessionIdentify(ws)` option and the registry also tracks a `sessionId -> instance` owner map (a `regsess:{sessionId}` hash beside `conns:{userId}`, apart from the session store's `sess:` keys, so a `sessionIdentify` that returns the session-store token is safe), so `requestSession(sessionId, ...)` routes to whichever instance currently owns that session - the resume-aware counterpart of `request(userId, ...)`. It backs svelte-realtime's `live.push({ sessionId })` cluster routing.

<!-- doc-code: ambient names="createConnectionRegistry,redis" -->
```js
export const registry = createConnectionRegistry(redis, {
  identify: (ws) => ws.getUserData()?.userId,
  sessionIdentify: (ws) => ws.getUserData()?.sid   // opt-in
});

// From any instance, reach the exact session wherever it lives:
const reply = await registry.requestSession('sess-abc', 'reauth-required', { reason: 'rotated' });
```

When several tabs on one instance share an app session, closing the newest redirects `requestSession` to the previous live tab. The instance keeps its session row until its last registered tab for that session closes. The registry records the session ID at open, so a change to the socket's session data before disconnect cannot leave the old session registered.

The session map is **independent of userId**: a connection may carry a userId, a session, both, or neither, and an anonymous-but-sessioned connection (no userId) still registers and is reachable by session. It is **opt-in** - with no `sessionIdentify` option the registry writes no `regsess:` keys and the userId path is unchanged. Resume-aware by the same last-open-wins lifecycle as the userId path. Wire it into svelte-realtime with `live.configurePush({ remoteRegistry: registry })` - the realtime layer detects `requestSession` and routes `live.push({ sessionId })` / `live.notify({ sessionId })` cluster-wide; without it the sessionId target stays single-instance.
