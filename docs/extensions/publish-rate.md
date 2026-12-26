# Cluster publish-rate aggregator

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

`createPublishRateAggregator` (`svelte-adapter-uws-extensions/redis/publish-rate`) gives every instance a cluster-wide view of which topics are hottest across the whole deployment. Each instance broadcasts its own `platform.pressure.topPublishers` slice on a Redis pub/sub channel; every instance maintains a sliding-window view of all instances' slices and merges them into a cluster-wide top-N. No leader election - each instance is its own aggregator. Storage cost is `O(instances * topN)` per instance, bounded and small.

### Setup

```js
// src/lib/server/publish-rate.js
import { redis } from './redis.js';
import { createPublishRateAggregator } from 'svelte-adapter-uws-extensions/redis/publish-rate';

export const aggregator = createPublishRateAggregator(redis, {
  publishInterval: 5000,
  staleAfter: 12000,
  topN: 20
});

// In the `init` hook of src/hooks.ws.js, which runs once at startup (a failed activation in `open` closes that connection with 1011):
export async function init({ platform }) {
  await aggregator.activate(platform);
}
```

### API

| Member | Description |
|---|---|
| `instanceId` | Stable id for this instance, used as the from-tag on outbound slice envelopes. |
| `topPublishers` | Cluster-wide top publishers, merged from this instance's local slice (read fresh from `platform.pressure.topPublishers`) and the cached remote slices (stale entries dropped). Sorted descending by `messagesPerSec`, capped at `topN`. Each entry is `{topic, messagesPerSec, bytesPerSec, contributingInstances}`. Pure memory computation. |
| `rateOf(topic)` | Sampled messagesPerSec for a topic in the merged top-N, or 0 outside that display. A zero does not establish that the topic is idle. |
| `subscribersOf(topic)` | Cluster-wide subscriber count for a topic, summed across this instance's live local count (from the optional `subjects` callback) and cached non-stale remote contributions. Returns 0 when no `subjects` is wired and no remote instance has reported the topic. The sharded bus's `bus.subscribers(topic)` delegates here when an aggregator is wired. |
| `onPublishRate(cb)` | Register a callback that fires when topics cross the configured cluster-wide `topicPublishRatePerSec` threshold (the cluster mirror of the adapter's per-instance `platform.onPublishRate(cb)`). Evaluated once per broadcast tick over the merged view, **edge-triggered**: a topic fires the tick it rises to or above the threshold and re-arms only after it drops below and rises again, so a persistently-hot topic fires once rather than every tick. `cb` receives the array of crossing `{topic, messagesPerSec, bytesPerSec, contributingInstances}` entries; a throwing callback is contained (logged, never breaks the timer or sibling subscribers). Returns an unsubscribe function. No-op when `topicPublishRatePerSec` is `false`. The admission rule sheds continuously; this is the event-push hook for acting on a crossing (alert, scale, targeted backpressure). |
| `activate(platform)` | Open the subscriber and start the broadcast timer. Idempotent; overlapping calls share one activation. While `init` runs it [waits for a Redis that is not there yet](../redis-outages.md#starting-while-redis-is-away). Otherwise it rejects when the SUBSCRIBE fails, and the next call tries again; rejects with `BUS_DEACTIVATED` when `deactivate()` runs first. |
| `deactivate()` | Stop the timer, close the subscriber at once without waiting for Redis, clear cached slices. |

### Wire envelope (internal)

```
Channel: {channel}                          (default: 'uws:pressure:rates')
Payload: {instanceId, ts, slice: [{topic, messagesPerSec, bytesPerSec}, ...], subs?: [{topic, count}, ...]}
```

Receivers merge into a per-`instanceId` map keyed on the broadcasting instance; entries older than `staleAfter` are dropped on the next merge. The `subs` field is omitted when no `subjects` callback is configured. Aggregators on either side of a version skew tolerate envelopes with or without `subs` (forward and backward compatible).

### Options

| Option | Default | Description |
|---|---|---|
| `channel` | `'uws:pressure:rates'` | Redis channel for slice broadcasts. |
| `publishInterval` | `5000` | How often this instance broadcasts its slice (ms), [shorter than `staleAfter`](../factory-options.md#a-lifetime-and-its-heartbeat). Alone it raises `staleAfter` to three intervals if 12 s would not be longer. |
| `staleAfter` | `12000` | Drop a remote instance's slice if no fresher one arrives within this window (ms). Alone it lowers `publishInterval` to a third if 5 s would not be shorter. If you set both, allow three intervals. |
| `topN` | `20` | Cap on per-instance slice and merged result. Bounds storage cost. Also caps the `subs` slice (sorted descending by `count`). |
| `topicPublishRatePerSec` | `5000` | Cluster-wide per-topic messages/sec threshold for `onPublishRate` crossings (the cluster-wide SUM across instances, mirroring the adapter's `pressure.topicPublishRatePerSec`). Set `false` to disable crossing callbacks. Does not affect `topPublishers` / `rateOf`. |
| `subjects` | - | Optional `() => Array<{topic, count}>` contributor for cluster-wide subscriber counts. Called fresh on every broadcast tick. When wired, the envelope grows a `subs` field and `subscribersOf(topic)` returns the merged sum. Pair with the sharded bus via `subjects: () => bus.localSubjects(platform)`. |
| `breaker` | - | Broadcasts continue while the circuit is open so peers can still count this worker's traffic. Only admitted publishes report outcomes. |
| `metrics` | - | Optional Prometheus metrics registry. |

### Pairing with admission control

`createAdmissionControl({ aggregator, classes: { hot: { clusterTopPublisher: { threshold } } } })` uses a separate conservative bound from the built-in aggregator. Each instance contributes its sampled topic rate when present. When it omits the topic, it contributes the smaller of its sampled `publishRate` and the rate of the slowest topic it lists: the adapter lists its fastest topics in descending order, so an omitted one published no faster than that. Missing or inconsistent totals, and a list that is not in descending order, have no finite bound and cause rejection. The display cap cannot turn a hot omitted topic into zero. See [Cluster-aware shedding](admission.md#cluster-aware-shedding-clustertoppublisher-rule).

### Pairing with the sharded bus (cluster subscriber counts)

The aggregator's `subjects` option is the channel for cluster-wide subscriber counts. Wire the sharded bus's `localSubjects(platform)` helper as the contributor; the bus exposes a matching `bus.subscribers(topic)` that delegates to `aggregator.subscribersOf(topic)`:

<!-- doc-code: ambient names="platform,redis" -->
```js
import { createShardedBus } from 'svelte-adapter-uws-extensions/redis/sharded-pubsub';
import { createPublishRateAggregator } from 'svelte-adapter-uws-extensions/redis/publish-rate';

const bus = createShardedBus(redis);
const aggregator = createPublishRateAggregator(redis, {
  subjects: () => bus.localSubjects(platform)
});

// One option to also pass subscribersAggregator into the bus so
// bus.subscribers(topic) returns the cluster-wide count rather than
// just the local one:
const busWithCluster = createShardedBus(redis, { subscribersAggregator: aggregator });

await bus.activate(platform);
await aggregator.activate(platform);

const cluster = busWithCluster.subscribers('chat:room-7');
// Local count + sum from non-stale remote instances.
```

Without an aggregator wired, `bus.subscribers(topic)` returns the local count only - same number `platform.subscribers(topic)` reports. Each remote instance broadcasts its `topN` topics by subscriber count every `publishInterval`; expired samples are ignored. Local lookups read all topics from the live `subjects()` result, including those omitted from the broadcast. For exact counts (audit log, billing), track a Redis SET cluster-wide on subscribe / unsubscribe and `SCARD` it.

The unsharded `createPubSubBus` does not track per-topic state (it forwards every topic through a single Redis channel), so it does not expose `localSubjects` / `subscribers`. Apps that need cluster-wide subscriber counts on the unsharded bus thread their own per-topic state into the aggregator's `subjects` callback.

### Pairing with prometheus

`wireClusterPublishRateMetrics(aggregator, metrics, { topN })` registers two gauges that scrape the merged top-N at collect time:

- `cluster_topic_publish_rate{topic}` - cluster-wide messagesPerSec, summed across instances
- `cluster_topic_publish_bytes{topic}` - cluster-wide bytesPerSec, summed across instances

Both wirers (per-instance via `wirePublishRateMetrics`, cluster via `wireClusterPublishRateMetrics`) can be active simultaneously. The local view shows hot-shard pressure; the cluster view shows global capacity.

### Aggregator metrics

| Metric | Description |
|---|---|
| `cluster_publish_rate_broadcasts_total` | Slice envelopes published by this instance. |
| `cluster_publish_rate_received_total` | Slice envelopes received from sibling instances. |
| `cluster_publish_rate_parse_errors_total` | Malformed envelopes dropped on receive. |
| `cluster_publish_rate_instance_count` | Gauge: sibling instances contributing slices (excluding self) at scrape time. Useful for cluster-size monitoring. |
