# Prometheus metrics

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Exposes extension metrics in Prometheus text exposition format. No external dependencies. Zero overhead when not enabled - every metric call uses optional chaining on a nullish reference, so V8 short-circuits on a single pointer check. Jobs, task attempts and durable dead-letter backlog share the [background work metric schema](../background-metrics.md) with svelte-realtime.

Built-in topic, group, tenant and lock/leader key labels collapse to `all` by default. Supply `mapTopic` (or the lock/leader `mapKey`) only when you can map identifiers to a small set of non-identifying classes. An explicit identity mapper restores raw labels and makes their privacy and retention your responsibility. Application-defined metric labels are also your responsibility. Erasing replay or other payloads cannot delete previously scraped time series; avoid recording personal identifiers in labels. Publish-rate gauges sum sampled topics in each mapped class; presence gauges sum per-topic user memberships in each class.

Registering a name again requires the same help text, labels, series cap and histogram configuration. Label order and bucket order do not matter; conflicting registrations throw before observations can use the wrong instrument. The name `prometheus_series_dropped_total` is reserved for registry drop accounting, including when a registry prefix is configured.

### Setup

```js
// src/lib/server/metrics.js
import { createMetrics } from 'svelte-adapter-uws-extensions/prometheus';

export const metrics = createMetrics({
  prefix: 'myapp_',
  mapTopic: (topic) => topic.startsWith('room:') ? 'room' : 'other'
});
```

Pass the `metrics` object to any extension via its options:

```js
import { metrics } from './metrics.js';
import { redis } from './redis.js';
import { createPresence } from 'svelte-adapter-uws-extensions/redis/presence';
import { createPubSubBus } from 'svelte-adapter-uws-extensions/redis/pubsub';
import { createReplay } from 'svelte-adapter-uws-extensions/redis/replay';
import { createRateLimit } from 'svelte-adapter-uws-extensions/redis/ratelimit';
import { createGroup } from 'svelte-adapter-uws-extensions/redis/groups';
import { createCursor } from 'svelte-adapter-uws-extensions/redis/cursor';

export const bus = createPubSubBus(redis, { metrics });
export const presence = createPresence(redis, { metrics, key: 'id' });
export const replay = createReplay(redis, { metrics });
export const limiter = createRateLimit(redis, { points: 10, interval: 1000, metrics });
export const lobby = createGroup(redis, 'lobby', { metrics });
export const cursors = createCursor(redis, { metrics });
```

### Mounting the endpoint

In SvelteKit 3, pass the metrics module path to the adapter inside
`sveltekit(...)`. Adapter options are serialized during the build, so
the registry itself belongs in `src/lib/server/metrics.js`. For SvelteKit 2,
see the [quick start](../../README.md#quick-start).

```js
// vite.config.js
import adapter from 'svelte-adapter-uws';
import { sveltekit } from '@sveltejs/kit/vite';
import uws from 'svelte-adapter-uws/vite';

export default {
  plugins: [
    sveltekit({
      adapter: adapter({ websocket: { metrics: './src/lib/server/metrics.js' } })
    }),
    uws()
  ]
};
```

Read the populated registry from `platform.metrics` to include adapter
metrics such as `upgrade_admitted_total`, `upgrade_rejected_total{reason}`
and `upgrade_inflight`. Restrict this route to your scraper.

```js
// src/routes/metrics/+server.js
export const GET = ({ platform }) =>
  new Response(platform.metrics.serialize(), {
    headers: { 'content-type': 'text/plain; version=0.0.4' }
  });
```

On a standalone uWebSockets.js server you hold the raw `app`, so mount the bundled handler directly:

<!-- doc-code: ambient names="app,metrics" -->
```js
app.get('/metrics', metrics.handler);
```

Or use `metrics.serialize()` to get the raw text and serve it however you like.

Gauge `collect()` runs at scrape time. An async callback contributes only the samples it sets before its first `await`. A later rejection is observed. If the callback throws synchronously or returns a promise without setting any samples, the scrape omits that gauge and includes the other metrics. The next scrape retries the callback. The first failure in a streak reports `EXTENSIONS-ERR-PROMETHEUS-COLLECTOR` with the metric name. Fetch remote values outside the callback and use the latest snapshot during collection.

**Recommended deployment shape:** mount the metrics endpoint behind a network barrier whenever possible - a private scrape-only port, an internal load balancer, or a sidecar scrape target. The default `metrics.handler` does no auth; the assumption is that your scraper is the only thing that can reach the listener.

When same-listener mount is unavoidable (the metrics endpoint shares its port with public traffic), use `metrics.authedHandler(predicate)`:

<!-- doc-code: ambient names="app,metrics" -->
```js
// Token-based auth, token from env. Compare with `metrics.tokenEquals`,
// never `===`: comparing a secret with `===` exits at the first differing
// byte, which is a timing oracle for the token.
const expectedToken = process.env.METRICS_SCRAPE_TOKEN;
app.get('/metrics', metrics.authedHandler(
  (res, req) => metrics.tokenEquals(req.getHeader('x-scrape-token'), expectedToken)
));
```

`metrics.tokenEquals(presented, expected)` is a constant-time string comparison (also exported as `tokenEquals` from the module). It compares fixed-width digests, so the work done does not depend on either side's length and the timing reveals nothing about the expected token - including its length. It returns `false` for any non-string input, and `false` whenever either side is the **empty string**: `process.env.METRICS_SCRAPE_TOKEN` is `''` when the variable is set-but-empty and `req.getHeader()` returns `''` for an absent header, so an empty-vs-empty comparison would otherwise authorize every unauthenticated scrape at exactly the moment you believed you had enabled auth. Set the variable to a real generated token, and treat "unset" as a deploy error rather than relying on this.

The predicate receives `(res, req)` and returns truthy to allow or falsy to deny. Async predicates are awaited. Predicate exceptions are caught and treated as denial. Denials return `401 Unauthorized` with no metrics body and no internal error info leaked.

### Options

| Option | Default | Description |
|---|---|---|
| `prefix` | `''` | Prefix for all metric names |
| `mapTopic` | `() => 'all'` | Map topic, group and tenant identifiers to bounded, non-identifying label classes. |
| `defaultBuckets` | `[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1]` | Duration buckets in seconds. Built-in Redis relay and PostgreSQL operation durations declare their own bounds through 10 and 60 seconds respectively. For count, byte or millisecond observations, supply explicit buckets (or retain the former `[1, 5, 10, 25, 50, 100, 250, 500, 1000]` via this option). Historical bucket counts cannot be converted to the new layout. |
| `maxSeries` | `10_000` | Per-metric series cap; past this, new labelsets are dropped and `prometheus_series_dropped_total{metric}` counts them. Pass `Infinity` to disable. |
| `maxBuckets` | `32` | Maximum buckets a histogram may declare. Throws at registration if exceeded. Pass `Infinity` to disable. |

Metric names must match `[a-zA-Z_:][a-zA-Z0-9_:]*` and label names must match `[a-zA-Z_][a-zA-Z0-9_]*` (no `__` prefix). Invalid names throw at registration time. HELP text containing backslashes or newlines is escaped automatically.

Use `gauge.remove(labels?)` when a sample becomes unavailable. It removes only the matching validated label set, leaves the metric family registered, and is safe to repeat. A later `set` recreates the sample; missing data is never published as zero or `NaN`.

### Cardinality control

Identifier labels default to `all`. To distinguish a bounded set of non-identifying classes, use `mapTopic` with a safe fallback for every unmatched topic:

<!-- doc-code: ambient names="createMetrics" -->
```js
const metrics = createMetrics({
  mapTopic: (topic) => {
    if (topic.startsWith('room:')) return 'room:*';
    if (topic.startsWith('user:')) return 'user:*';
    return 'other';
  }
});
```

### WebSocket observability helpers

Two drop-in wirers for adapter telemetry:

<!-- doc-code: ambient names="platform" -->
```js
import {
  createMetrics,
  wirePublishRateMetrics,
  connectionMetricsHook
} from 'svelte-adapter-uws-extensions/prometheus';

export const metrics = createMetrics({ prefix: 'myapp_' });

// In setup, once you have a `platform`:
wirePublishRateMetrics(platform, metrics, { topN: 10 });

// In hooks.ws.js:
export const close = connectionMetricsHook(metrics);
```

`wirePublishRateMetrics` registers `ws_topic_publish_rate{topic="..."}` and `ws_topic_publish_bytes{topic="..."}` gauges that read `platform.pressure.topPublishers` at scrape time - no continuous accounting on the publish hot path. The `topN` cap (default 10) bounds gauge cardinality; topic labels default to `all`, including custom registries without `mapTopic`. An explicit `mapTopic` (on the registry or inline) can opt into bounded topic categories.

When used alone, `connectionMetricsHook(metrics, userClose?)` records connection lifetime in the unlabelled `ws_connection_duration_seconds` histogram. If you also use adapter transport metrics, register both on the same registry at startup, in either order. The adapter then records duration once per connection with the `outcome` label. The registry refuses to change labels once the standalone histogram has samples or an application has explicitly registered it.

In both configurations the hook records messages and bytes per connection and increments `ws_connection_close_total{code}` before calling your close handler. The adapter can record its duration after your handler starts.

If you wrap the registry, pass through the original label array and use the same prefix for positional and options-based calls. Prefer `createMetrics({ prefix })` for namespacing. Copy a label object before you change it, because some are shared and frozen. If adapter registration fails partway through, create a fresh registry before retrying.

<!-- doc-code: ambient names="connectionMetricsHook,metrics" -->
```js
export const close = connectionMetricsHook(metrics, async (ws, ctx) => {
  // your own teardown, with the same ctx
});
```

The adapter provides `topPublishers` on the pressure snapshot and duration, message and byte counts in the close context.

### Metrics reference

**Pub/sub bus** ([relay outcomes, delivery gaps and durations](../relay-metrics.md))

| Metric | Type | Description |
|---|---|---|
| `pubsub_messages_relayed_total` | counter | Messages relayed to Redis |
| `pubsub_messages_received_total` | counter | Messages received from Redis |
| `pubsub_echo_suppressed_total` | counter | Messages dropped by echo suppression |
| `pubsub_parse_errors_total` | counter | Malformed envelopes dropped on receive |
| `pubsub_relay_batch_size` | histogram | Relay batch size per flush |
| `pubsub_degraded_total` | counter | Auto-emitted `degraded` events |
| `pubsub_recovered_total` | counter | Auto-emitted `recovered` events, including the ones that only ask clients to refetch after lost delivery, so it can exceed `pubsub_degraded_total` |

**Sharded pub/sub bus**

| Metric | Type | Labels | Description |
|---|---|---|---|
| `sharded_pubsub_messages_relayed_total` | counter | `topic` | Messages SPUBLISHed |
| `sharded_pubsub_messages_received_total` | counter | `topic` | Messages received via SSUBSCRIBE |
| `sharded_pubsub_echo_suppressed_total` | counter | | Sharded messages dropped by echo suppression |
| `sharded_pubsub_parse_errors_total` | counter | | Malformed envelopes dropped on receive |
| `sharded_pubsub_ssubscribes_total` | counter | | SSUBSCRIBE calls (first follower per channel) |
| `sharded_pubsub_sunsubscribes_total` | counter | | SUNSUBSCRIBE calls (last follower out) |
| `sharded_pubsub_resubscribes_total` | counter | | Channels subscribed again after their slot moved to another master or a lost subscription was repaired |

**Adapter telemetry (`wirePublishRateMetrics` + `connectionMetricsHook`)**

| Metric | Type | Labels | Description |
|---|---|---|---|
| `ws_topic_publish_rate` | gauge | `topic` | Messages per second sampled from `platform.pressure.topPublishers` (top N) |
| `ws_topic_publish_bytes` | gauge | `topic` | Bytes per second sampled from `platform.pressure.topPublishers` (top N) |
| `ws_connection_duration_seconds` | histogram | `outcome` with transport metrics | Connection lifetime in seconds. The adapter reports `clean` for codes 1000/1001 and `abnormal` otherwise. Standalone hooks use no labels. |
| `ws_connection_messages_in` | histogram | | Messages received per connection at close |
| `ws_connection_messages_out` | histogram | | Messages sent per connection at close |
| `ws_connection_bytes_in` | histogram | | Bytes received per connection at close |
| `ws_connection_bytes_out` | histogram | | Bytes sent per connection at close |
| `ws_connection_close_total` | counter | `code` | Connections closed by close code (codes 3000-4999 share the label `app`) |

**Presence**

| Metric | Type | Labels | Description |
|---|---|---|---|
| `presence_joins_total` | counter | `topic` | Join events |
| `presence_joins_aborted_total` | counter | `topic`, `reason` | Joins rolled back or skipped (`ws_closed`, `rate_limited`, `subscription_refused`) |
| `presence_leaves_total` | counter | `topic` | Leave events |
| `presence_heartbeats_total` | counter | | Heartbeat refresh cycles |
| `presence_total_online` | gauge | `topic` | Sum of per-topic online user counts by mapped class on this instance |
| `presence_heartbeat_latency_ms` | gauge | | Duration of the most recent heartbeat tick in ms, or the age of the oldest refresh still outstanding |
| `presence_keyspace_cleanups_total` | counter | | Topic hash removals that triggered an empty-list emit (keyspace mode only) |

**Replay buffer (Redis and Postgres)** - [Redis corrupt-input counters and diagnostics](../input-drops.md)

| Metric | Type | Labels | Description |
|---|---|---|---|
| `replay_publishes_total` | counter | `topic` | Messages published |
| `replay_messages_replayed_total` | counter | `topic` | Messages replayed to clients |
| `replay_truncations_total` | counter | `topic` | Truncation events detected |
| `replay_resume_topic_overflows_total` | counter | | Resume frames whose topic set exceeded `MAX_RESUME_TOPICS`; increments per frame even while the warning is throttled |
| `replay_replications_total` | counter | | Publishes confirmed replicated within timeout (Redis only, `durability: 'replicated'` mode) |
| `replay_replication_timeouts_total` | counter | | Publishes that did not reach `minReplicas` within timeout |
| `replay_idmp_hits_total` | counter | `topic` | `publishIdempotent` calls served from the dedup cache (no XADD) |
| `replay_idmp_writes_total` | counter | `topic` | `publishIdempotent` calls that produced a new entry |
| `replay_corruptions_total` | counter | `topic` | Stored entries dropped on read as corrupt or an unknown envelope version (Redis only) |

**Rate limiting**. With a `tenant` function or a budget per tenant the first three carry the label `tenant_id`.

| Metric | Type | Description |
|---|---|---|
| `ratelimit_allowed_total` | counter | Requests allowed |
| `ratelimit_denied_total` | counter | Requests denied |
| `ratelimit_bans_total` | counter | Bans applied |
| `ratelimit_composite_allowed_total` | counter | Checks of a [composite limiter](../extensions/ratelimit.md#composite-limits-createcompositeratelimit) that passed every dimension |
| `ratelimit_composite_denied_total{dimension}` | counter | Checks of a composite limiter that were denied, by the name of the dimension that denied them |

**Broadcast groups**

| Metric | Type | Labels | Description |
|---|---|---|---|
| `group_joins_total` | counter | `group` | Join events |
| `group_joins_rejected_total` | counter | `group` | Joins rejected (full) |
| `group_leaves_total` | counter | `group` | Leave events |
| `group_publishes_total` | counter | `group` | Publish events |

**Cursor** - [Input and background failure counters](../input-drops.md)

| Metric | Type | Labels | Description |
|---|---|---|---|
| `cursor_updates_total` | counter | `topic` | Cursor update calls |
| `cursor_broadcasts_total` | counter | `topic` | Broadcasts actually sent |
| `cursor_throttled_total` | counter | `topic` | Updates deferred by throttle |
| `cursor_attaches_aborted_total` | counter | `topic`, `reason` | `attach()` calls that ended because the connection had closed (`ws_closed`) |

**LISTEN/NOTIFY bridge**

| Metric | Type | Labels | Description |
|---|---|---|---|
| `notify_received_total` | counter | `channel` | Notifications received |
| `notify_parse_errors_total` | counter | `channel` | Parse failures |
| `notify_projection_dropped_total` | counter | `channel` | Notifications withheld by stream projection or redaction |
| `notify_reconnects_total` | counter | | Reconnect attempts |

**Admission control**

| Metric | Type | Labels | Description |
|---|---|---|---|
| `admission_accepted_total` | counter | `class` | `shouldAccept` calls that returned `true` |
| `admission_rejected_total` | counter | `class`, `reason` | `shouldAccept` calls that returned `false`, labeled with the pressure reason that caused rejection |

**Per-IP upgrade bucket**

| Metric | Type | Labels | Description |
|---|---|---|---|
| `upgrade_bucket_admitted_total` | counter | | Upgrades admitted by the per-IP bucket |
| `upgrade_bucket_rejected_total` | counter | - | All per-IP bucket refusals |
| `upgrade_bucket_capacity_rejected_total` | counter | - | Subset of refusals caused by a lack of eligible slots in the local bucket |
| `upgrade_bucket_fail_open_total` | counter | | Upgrades admitted because the Redis bucket was unavailable |
| `upgrade_bucket_evicted_total` | counter | | LRU evictions under the entry cap (local variant) |

**Capability cookie**

| Metric | Type | Labels | Description |
|---|---|---|---|
| `capability_cookie_misses_total` | counter | `reason` | Failed verifications: `missing` (absent while required) or `invalid` (presented but failed to verify; includes expired) |

The adapter's own upgrade-path counters and gauges (`upgrade_admitted_total`, `upgrade_rejected_total{reason}`, `upgrade_inflight`, `waiting_room_queue_depth`, `protection_posture_state`, `protection_posture_transitions_total{from,to}`) register through the same registry when you point the adapter at the metrics module by path - `adapter({ websocket: { metrics: './src/lib/server/metrics.js' } })`, see [Mounting the endpoint](#mounting-the-endpoint) and the adapter README's admission section. (Passing an inline registry object here is a silent no-op: adapter options are serialized into the build, so a live object never crosses into the bundled runtime.) One registry, one `/metrics` endpoint, the whole admission stack on one dashboard.

**Job queue**

| Metric | Type | Labels | Description |
|---|---|---|---|
| `jobs_enqueued_total` | counter | `queue` | Jobs enqueued |
| `jobs_claimed_total` | counter | `queue` | Jobs claimed (rows returned by `claim`) |
| `jobs_completed_total` | counter | `queue` | Jobs completed (deleted) |
| `jobs_failed_total` | counter | `queue` | Jobs released via `fail()` for retry |

**[Tasks](../extensions/tasks.md)**. `name` is the task name, or what `mapTask` returns for it.

| Metric | Type | Labels | Description |
|---|---|---|---|
| `tasks_enqueued_total` | counter | `name` | Tasks stored by `enqueue()` and `enqueueOnce()` |
| `tasks_enqueue_capacity_rejections_total` | counter | `limit` | Submissions refused by a pending limit; `limit` is the option that refused, such as `maxPending` |
| `tasks_dispatched_total` | counter | `name` | Pending tasks this process claimed for a handler |
| `tasks_recovered_total` | counter | `name` | Running tasks this process took over because their worker had stopped renewing them |
| `tasks_started_total` | counter | `name` | Attempts started, retries included |
| `tasks_retried_total` | counter | `name` | Failed attempts that are tried again |
| `tasks_committed_total` | counter | `name` | Tasks that ended with a stored result. An attempt that lost its fence and found the result of another worker counts too, so a task can count on two instances |
| `tasks_failed_total` | counter | `name` | Tasks that failed for good, after the last retry. Counted like `tasks_committed_total` |
| `tasks_fence_lost_total` | counter | `name` | Attempts that lost their fence to another worker, or could not renew it in time. A loss that shows only when the result is stored is not counted |
| `tasks_idempotency_hits_total` | counter | | `run()` calls answered with the cached result of their `idempotencyKey` |

**[Idempotency store](../extensions/idempotency.md) (Redis and Postgres)**

| Metric | Type | Labels | Description |
|---|---|---|---|
| `idempotency_acquired_total` | counter | | Keys acquired, so the caller does the work |
| `idempotency_hits_total` | counter | | Calls answered with a stored result |
| `idempotency_pending_total` | counter | | Calls told that another caller is still working on the key |
| `idempotency_commits_total` | counter | | `commit()` calls that succeeded, also with a TTL of zero, where the result is only handed to waiting callers |
| `idempotency_aborts_total` | counter | | `abort()` calls that succeeded, also when the key had been released already |

**[Alarm store](../extensions/alarm-store.md) (Redis and Postgres)**

| Metric | Type | Labels | Description |
|---|---|---|---|
| `alarm_store_set_total` | counter | | Alarms stored or moved to another time |
| `alarm_store_claimed_total` | counter | | Alarms claimed to be run |
| `alarm_store_due_total` | counter | | Due alarms returned to a poll. One that nobody claims counts at every poll |

**[Topic broadcast](../extensions/topic-broadcast.md)**

| Metric | Type | Labels | Description |
|---|---|---|---|
| `topic_broadcasts_total` | counter | `result` | Requests sent by this instance: `complete` when every known peer replied or an open circuit breaker kept the request on this instance, `timeout` when a reply was missing, `overflow` when too many requests were waiting, so that no peer was asked |
| `topic_broadcast_replies_total` | counter | | Replies received from other instances |
| `topic_broadcast_served_total` | counter | | Requests of other instances answered here |

**[Shared documents](../extensions/crdt.md)**

| Metric | Type | Labels | Description |
|---|---|---|---|
| `crdt_sync_window_incomplete_total` | counter | | Synchronizations that ended before every other instance had replied |
| `crdt_persist_lease_renewals_total` | counter | | Renewals of the lease to save a document |
| `crdt_persist_lease_lost_total` | counter | | Leases lost before the document was saved |

**Redis Functions**

| Metric | Type | Labels | Description |
|---|---|---|---|
| `redis_function_loads_total` | counter | `library` | `FUNCTION LOAD` calls |
| `redis_function_calls_total` | counter | `library`, `function` | `FCALL` calls, failed ones and those an open circuit breaker refused included |
| `redis_function_errors_total` | counter | `library`, `function` | The calls among them that threw |

**On the page of their feature**

| Page | Metrics |
|---|---|
| [Relay outcomes](../relay-metrics.md) | `pubsub_relay_*`, `sharded_pubsub_relay_*`, `*_messages_local_only_total`, `*_batch_rejected_total` |
| [Presence](../extensions/presence.md#metrics-snapshot) | `presence_diff_*`, `presence_self_preservation_*` |
| [Connection registry](../extensions/registry.md#metrics) | `push_*` |
| [Sessions](../extensions/session.md#metrics) | `session_*` |
| [Locks](../extensions/lock.md#metrics), [leader](../extensions/leader.md#metrics) | `lock_*`, `leader_*` |
| [Clock](../extensions/clock.md), [clock skew](../extensions/clock-skew.md) | `platform_clock_*` |
| [Publish rate across instances](../extensions/publish-rate.md) | `cluster_*` |
| [Dead letters](../extensions/dead-letter.md) | `dead_letter_*` |
| [Circuit breaker](../breaker-metrics.md) | `circuit_breaker_*` |
| [Dropped input](../input-drops.md) | `replay_input_dropped_total`, `cursor_input_dropped_total` |
| [Background work](../background-metrics.md), [task worker threads](../task-workers.md) | `svelte_realtime_background_*`, `tasks_worker_*`, `tasks_pending_input_bytes` |
| [PostgreSQL pool](../postgres-support.md), [retention](../postgres-retention.md) | `postgres_*` |
| [Replay topic limits](../replay-topics.md) | `replay_topic_evictions_total` |
