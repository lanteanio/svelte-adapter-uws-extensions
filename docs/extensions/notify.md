# LISTEN/NOTIFY bridge

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

With a tracing provider, notifications carrying a valid trace context start a
consumer operation under that parent. Notifications without one clear the
listener's inherited context for delivery and any bus relay or async work.

The bridge listens on a Postgres channel and forwards notifications to WebSocket subscribers. You provide the trigger on your table.

Uses a dedicated session outside the pool. Await initialization and shutdown; use a direct or session-pooled DSN. Startup confirms the session with a probe notification sent through the client's query route, and rejects with code `PG_NOTIFY_SESSION_UNSTABLE` behind transaction or statement pooling, or when the query route reaches a different database or a read-only standby. See [notification lifecycle and session budgets](../postgres-support.md#notification-sessions-and-shutdown).

> **Authorization.** The trigger controls what leaves the database. If it fires on every tenant's rows, include the tenant in each topic and enforce membership at subscription and delivery. Check access again when a client reloads a snapshot. See [Authorize every extension call](../operations/authorization.md).

### Stream projections

When the active platform supplies the `svelte-realtime.project-notify.v1`
hook, the bridge applies the stream's transform and redaction once after
`parse`. The hook receives the topic, the row and the event name, so it can tell
a new page (`refreshed`) from one row. In `all` mode this happens on each
listener before local delivery. In `advisory` mode it happens on the leader
before Redis sees the row.
Effects, derived streams and aggregates receive the projected value too.
Load the stream declaration on each listener, including potential leaders.
A policy failure drops the notification and increments
`notify_projection_dropped_total` when metrics are enabled.

Upgrade both packages together for this protection. Extensions through
`0.6.0-next.66`, svelte-realtime through `0.6.0-next.93`, and standalone
platforms without the hook pass the parsed data through unchanged. Keep
sensitive columns out of notifications until every listener uses the new
pair. When switching, pass the original stream input from the trigger and
`parse`. Remove duplicate projections such as field renames or hashing
before enabling the same operation on the stream.

### Setup

```js
// src/lib/server/notify.js
import { pg } from './pg.js';
import { createNotifyBridge } from 'svelte-adapter-uws-extensions/postgres/notify';

export const bridge = createNotifyBridge(pg, {
  channel: 'table_changes',
  parse: (payload) => {
    const row = JSON.parse(payload);
    return { topic: row.table, event: row.op, data: row.data };
  }
});
```

### Usage

```js
// src/hooks.ws.js
import { bridge } from '#lib/server/notify.js';

export async function init({ platform }) {
  await bridge.activate(platform);
}
```

### Setting up the trigger

Create a trigger function and attach it to your table:

```sql
CREATE OR REPLACE FUNCTION notify_table_change() RETURNS trigger AS $$
BEGIN
  PERFORM pg_notify('table_changes', json_build_object(
    'table', TG_TABLE_NAME,
    'op', CASE TG_OP
      WHEN 'INSERT' THEN 'created'
      WHEN 'UPDATE' THEN 'updated'
      WHEN 'DELETE' THEN 'deleted'
    END,
    'data', CASE TG_OP
      WHEN 'DELETE' THEN row_to_json(OLD)
      ELSE row_to_json(NEW)
    END
  )::text);
  RETURN COALESCE(NEW, OLD);
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER messages_notify
  AFTER INSERT OR UPDATE OR DELETE ON messages
  FOR EACH ROW EXECUTE FUNCTION notify_table_change();
```

Now any INSERT, UPDATE, or DELETE on the `messages` table will fire a notification. The bridge parses it and forwards the event to subscribers of the topic.

The client side needs no changes - the core `crud('messages')` store already handles `created`, `updated`, and `deleted` events.

### Distributed tracing

The default parser accepts top-level W3C `traceparent` and optional
`tracestate` fields beside `topic`, `event`, and `data`. A
custom parser may return those carrier fields or an explicit
`traceContext`. When the activated Platform has a tracing provider, the
bridge validates the carrier and publishes inside a
`postgres.notify.receive` consumer operation parented on it; without one the
carrier is ignored. Invalid carriers are ignored without dropping the
notification. Transport fields never become part of `data`.

### Options

| Option | Default | Description |
|---|---|---|
| `channel` | *required* | Postgres LISTEN channel matching `^[a-zA-Z_][a-zA-Z0-9_]*$`, at most 63 bytes. Prefixes `pg_` and `information_schema` are reserved regardless of case. |
| `parse` | JSON with `{ topic, event, data }` | Parse notification payload into a publish call. Return null to skip. |
| `autoReconnect` | `true` | Reconnect on connection loss |
| `reconnectInterval` | `3000` | Reconnect baseline in ms; jittered retries wait from this value up to twice it. |
| `multiListener` | `'all'` | `'all'`: every replica opens its own LISTEN (current default). `'advisory'`: leader-elected via `pg_try_advisory_lock`. See [Single-listener mode](#single-listener-mode). |
| `lockId` | - | Advisory lock id. Required when `multiListener: 'advisory'`. |
| `gapTopics` | - | In `'all'` mode, override [local recovery](#recovery-after-a-lost-connection) with an array or a function of the combined subscription and forwarding history. In `'advisory'` mode, provide a complete list or a zero-argument provider. |
| `pollInterval` | `5000` | ms between leader-election polls (advisory mode only). |
| `maxEnvelopeBytes` | `1048576` (1 MB) | Reject inbound `NOTIFY` payloads larger than this before `JSON.parse` runs. Defends against a buggy or hostile trigger flooding the bridge with oversized payloads. Must be a positive integer; an invalid value throws at construction. |
| `allowSystemTopics` | `false` | When `false` (default), parsed envelopes addressed to `__`-prefixed topics are dropped before the publish call. Closes the NOTIFY-injection class where a foreign publisher (or hostile DBA) could inject forged `__signal:*` / `__rpc` / plugin-internal frames via `pg_notify`. Apps that legitimately bridge user-defined `__`-prefixed topics (rare) can opt back in with `true`. |

### Recovery after a lost connection

PostgreSQL sends a notification only to sessions listening at commit. If a
customer's first order arrives during a disconnect, the next order cannot
tell the page what it missed. Load current state when a client subscribes
or resumes. After LISTEN recovers, the bridge sends an unsequenced
`__realtime.gap` with `{ source: 'postgres-notify', reason: 'reconnect' }`.
svelte-realtime streams discard their resume offsets and load a fresh snapshot.
A page that reads the topic with `on(topic)` receives the notice as an event
with `sourceGap: true` and [skips it or loads its data again](../../MIGRATION.md#topics-can-carry-the-__realtimegap-notice).
This also covers a page opened after
`activate()` rejected and before the first successful LISTEN.

The server accepts connections while an `init` that awaits other setup has
not activated the bridge yet. In `'all'` mode the first LISTEN then sends the
notice for the application topics those connections hold at that moment,
as far as `gapTopics` names them too, whether it is a list, a filter or a
provider of its own list. If nobody had subscribed there is no notice, and a
client that subscribes afterwards has missed nothing. A platform without
`sendTo` cannot list its connections and sends none.

This applies to a bridge activated while no other one listens on the worker, to
every one activated before `init` has finished, and to one that you deactivate
and activate again. A new bridge added while another one listens, such as one
per tenant, sends none. Activate it before the clients it serves can subscribe.

In the default `'all'` mode, only the affected worker sends notices
(`relay: false`). Each application topic gets one notice if it appears
in either of two lists. Topics starting with `__` never get notices.

- When LISTEN resumes, the bridge saves its last 8192 distinct forwarded
  topics. This covers direct `ws.subscribe()` subscriptions missing from
  the connection record if the bridge has seen their topic. New traffic
  cannot evict topics from a pending round. Further recoveries add their
  own snapshots until the round completes, capped at 16384 distinct
  topics.
- When the round runs, the bridge reads current local subscriptions in
  slices. This covers topics with no prior notifications. Without `sendTo`
  on a custom platform, only the forwarding history is available.

The adapter delivers local notices through `deliverReceived`, just like
incoming NOTIFY events. It checks `authorizeDelivery` for each recipient
and leaves the application publish allowance intact. If a custom contract
omits this method, the bridge uses `publish` with `relay: false` and
`seq: false`, subject to that platform's publish limits.

Each bridge starts its first round when LISTEN resumes. Reconnects within
ten seconds of a round share a follow-up once the interval has elapsed
and LISTEN is active again. Activating a fresh wrapper keeps the deadline
and uses the current platform for the scan. Deactivation cancels recovery.
The reload window is 1 ms per open connection on the worker, with a minimum
of one second and a maximum of two. If the platform cannot supply a finite
number, the window is one second.

When several bridges scan the **same platform object**, they wait up to
one second to combine recoveries. A successful notice on a topic covers
every channel in that window that selected the topic. The ten-second
interval applies per bridge. A channel that recovers after the window
closes can send another notice sooner. Reuse one `bus.wrap(platform)`
result across channels to share the window. Separate wrappers, workers
and fixed arrays recover independently.

To limit reloads to the streams a channel feeds, pass a function. It gets
the combined list with duplicates removed, including observed topics even
on a platform without `sendTo`. Only the list it returns gets notices.

<!-- doc-code: ambient names="pg" -->
```js
import { createNotifyBridge } from 'svelte-adapter-uws-extensions/postgres/notify';

const bridge = createNotifyBridge(pg, {
  channel: 'order_changes',
  gapTopics: topics => topics.filter(topic => topic.startsWith('orders:'))
});
```

A fixed array or a provider that ignores its argument can supply its own
list of concrete topics. Providers can return a promise. Use `[]` to disable
notices. In `'advisory'` mode a leader cannot see subscriptions on other
workers. Supply the complete list, including peer-only topics, on every
contender. Each leader acquisition, including the first, relays notices
with reason `'leader-handover'`. A provider receives no arguments in this mode.

### Single-listener mode

By default each replica in an N-replica deployment opens its own LISTEN connection. `multiListener: 'advisory'` elects a single leader via Postgres advisory locks: one replica wins `pg_try_advisory_lock(lockId)` and holds the LISTEN connection; every contender still owns one dedicated session and polls for the lock every `pollInterval` ms. This reduces LISTEN consumers, not database session count. If the leader's connection drops, the session-scoped lock auto-releases and another replica picks it up on its next poll.

<!-- doc-code: ambient names="pg,redis" -->
```js
import { createPubSubBus } from 'svelte-adapter-uws-extensions/redis/pubsub';
import { createNotifyBridge } from 'svelte-adapter-uws-extensions/postgres/notify';

const bus = createPubSubBus(redis);

const bridge = createNotifyBridge(pg, {
  channel: 'table_changes',
  parse: (payload) => {
    const row = JSON.parse(payload);
    return { topic: row.table, event: row.op, data: row.data };
  },
  multiListener: 'advisory',
  lockId: 0x6e6f7466,  // any stable 32-bit id; e.g. CRC32 of the channel name
  gapTopics: ['messages'] // concrete topics this channel can affect (or () => [...])
});

export async function init({ platform }) {
  await bus.activate(platform);
  await bridge.activate(bus.wrap(platform));
}
```

**Requires a cross-instance pub/sub bus.** In `'all'` mode the bridge passes `relay: false` because every replica's local LISTEN already delivers the notification. In `'advisory'` mode only the leader has LISTEN active, so the leader publishes *with* relay - the bus fans out to non-leader replicas via Redis. Without a bus the leader's local clients receive notifications but other replicas' clients don't. A notification carries no seq: a single worker stamps its own counter on it, and a multi-worker adapter, which refuses that counter, delivers it with `seq: false`.

**Choosing a `lockId`.** Pick a stable 32-bit signed integer that's unique per channel within your deployment. CRC32 of the channel name is a reasonable hash; multiple channels in the same database need distinct ids.

### API

| Method | Description |
|---|---|
| `activate(platform)` | Await setup. A healthy advisory follower resolves. Connection failures and unstable sessions reject, but while `init` runs it [waits for a PostgreSQL that is not there yet](#starting-while-postgresql-is-away). Concurrent calls share startup. In `'all'` mode a replacement platform takes over pending recovery. |
| `deactivate()` | Await timer cancellation and dedicated session closure. Owned `pg.end()` calls this before closing the pool. |

### Starting while PostgreSQL is away

While `init` runs, `activate()` waits for a PostgreSQL that does not answer or is
still starting. The server answers requests in the meantime, and its readiness
check says `503`. The log says once that the bridge waits, with the reason
([`postgres.notify.start.waiting`](../errors.md#extensions-err-postgres-notify-start-waiting)),
and once that the connection is there. A wrong address waits too. A wrong
password or a missing database rejects and ends the start. So does every failure
with `autoReconnect: false`. `SIGTERM` and `SIGINT` end the wait, and the server
shuts down as always.

Stores connect with their first call and need no wait. Their `ready()` rejects
while PostgreSQL is away, so [do not await
it](../redis-outages.md#starting-while-redis-is-away) in `init` if the server
should start anyway.

### Limitations

- **Payload is hard-limited to ~8000 bytes by Postgres.** Above it `pg_notify` raises `payload string too long`, which aborts the transaction that sent it: with the trigger above, the application's own INSERT or UPDATE fails. This is a Postgres constraint, not a library limitation. The bridge warns at 7500 bytes. For large rows, send the row ID in the notification and let the client fetch the full row via an API call.
- **Retries.** A gap notice admitted to the Redis relay queue counts as a successful publish even without local subscribers. Each refused topic is offered up to five times with backoff. A failed provider reports `EXTENSIONS-ERR-POSTGRES-NOTIFY-GAP-TOPICS` after five attempts and keeps retrying with backoff capped at 30 seconds while the bridge listens.
- Only fires from triggers. Changes made outside your app (manual SQL, migrations) are invisible unless you add triggers for those tables too.
- This is not logical replication. It is simpler, works on every Postgres provider, and needs no extensions or superuser access.

### When to use this instead of Redis pub/sub

If your real-time events are driven by database writes and you do not need Redis for other extensions (presence, rate limiting, groups, cursors), the LISTEN/NOTIFY bridge is a simpler deployment: no Redis infrastructure, no separate pub/sub channel management, and your notifications are inherently tied to committed transactions. Use the Redis pub/sub bus when you need to broadcast events that do not originate from database writes, or when you are already running Redis for other extensions.
