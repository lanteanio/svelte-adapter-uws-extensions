# Capacity model

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Every internal `Map` / `Set` / queue of factory-or-module-level scope declares an explicit upper bound and a documented saturation behavior, so a runaway publisher, a subscribe-in-loop bug, or a topic-cardinality leak can no longer exhaust process memory silently. The adapter caps entries **per connection** at 1M. Extensions cap entries **per instance** at 10M (an instance can hold ~1M concurrent uWS connections with ~10 entries of state per connection on average), and **cluster-wide** warn-only caps land at 100M (beyond which the in-memory index itself becomes a real memory concern, ~3.2GB on each instance maintaining the index).

Saturation behavior is matched to each data structure's contract:

- **State the protocol depends on** (`userToInstance` for `sendTo` routing, the secondary index buckets, the cluster-wide user index): **warn-only**. Eviction would corrupt routing or matching, so a single structured `console.warn` fires the first time the cap is crossed - surfacing the leak shape - and the index keeps growing.
- **State with overwrite-by-key contract**: not currently used in extensions (this saturation shape lives in the adapter's `WS_COALESCED` and the throttle/debounce plugins).
- **State bounded by the caller** (registry pending requests, presence ws, cursor ws, sharded bus topics, groups local members): **reject new** - the adding caller surfaces an explicit error, and the saturated entry is not added.
- **Redis relay queues** (standard and sharded buses): **withhold newest relay** beyond 8,192 retained envelopes or 8 MiB encoded bytes, including unsettled submissions. One envelope above 8 MiB and within `maxEnvelopeBytes` can occupy an empty queue alone until it settles. Both buses also drop relay work that waited five seconds before submission. Local delivery remains intact for `publish`, `batch` and wire relays; a `publishBatched` call that does not fit throws `RangeError` before any delivery; bounded FIFO chunks yield between submissions. See [relay limits and metrics](../relay-metrics.md#bounded-admission-and-draining).

General caps live in `shared/caps.js`; relay queue limits are internal to the queue. These limits are not configurable per instance.

| Cap | Default | Saturation | Notes |
|---|---|---|---|
| `MAX_REGISTRY_SESSIONS_PER_INSTANCE` | 10_000_000 | reject new | includes retained tabs per user and per app session. At the cap a replacement drops the displaced tab and new registrations are skipped |
| `MAX_REGISTRY_PENDING_REQUESTS` | 10_000_000 | reject new | `request(...)` rejects with "pending requests exceeded" |
| `MAX_REGISTRY_USER_INDEX` | 100_000_000 | warn-only | cluster-wide; eviction would mis-route `sendTo` |
| `MAX_REGISTRY_INDEX_VALUES_PER_KEY` | 10_000_000 | warn-only | per-attribute-key bucket in the secondary index |
| `MAX_SHARDED_BUS_TOPICS` | 10_000_000 | reject new | `follow` / `followBatch` reject distinct-new past the cap; a batch is refused whole |
| Redis relay envelopes per bus | 8_192 | withhold new relay | queued plus unsettled submissions; local delivery remains intact |
| Redis relay encoded bytes per bus | 8 MiB, or one larger allowed envelope | withhold new relay | exact UTF-8 bytes; chunks yield between submissions |
| `MAX_PRESENCE_WS` | 10_000_000 | reject new | per-instance ws joins |
| `MAX_PRESENCE_TOPICS` | 10_000_000 | reject new | per-instance topic count |
| `MAX_CURSOR_WS` | 10_000_000 | reject new | per-instance ws cursor activity |
| `MAX_CURSOR_TOPICS` | 10_000_000 | reject new | per-instance cursor topic count |
| `MAX_GROUPS_LOCAL_MEMBERS` | 10_000_000 | reject new | treated as "group full" |
| `MAX_TASK_HANDLERS` | 10_000 | reject new | bootstrap-time `register(name, handler)` calls |
| `MAX_REDIS_DUPLICATES_PER_CLIENT` | 1_000 | warn-only | duplicate ioredis connections per client wrapper |
| `MAX_AGGREGATOR_REMOTE_INSTANCES` | 10_000 | reject new | publish-rate aggregator; drops the forged newcomer (with a metric) unless a genuinely stale entry can be evicted |
| `MAX_REMOTE_SLICE_ENTRIES` | 1_000 | drop envelope | slice/subs entries accepted from one remote publish-rate instance |
| `MAX_RESUME_TOPICS` | 10_000 | truncate | topics accepted from one client resume frame; enumeration stops on overflow, every overflow is metriced, and its operator log is throttled |
| `MAX_REPLAY_EPOCH_CACHE_TOPICS` | 50_000 | evict LRU | per-store memoized topic epochs; sized against real deployments, not Map capacity |
| `MAX_BREAKER_LISTENERS` | 10_000 | reject new | listeners on a single breaker |

Aggregate-memory protection still belongs to the adapter's `upgradeAdmission.maxConcurrent` (see the adapter's "Layered admission" section); per-instance caps are not the right place to defend against a 10M-connection DoS.
