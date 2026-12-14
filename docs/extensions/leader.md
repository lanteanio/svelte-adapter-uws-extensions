# Leader election

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Cluster-wide leader-election primitive via Redis lease. One worker across the cluster holds the lease at any moment; the synchronous `isLeader()` getter is microsecond-cost and cached. Use for cluster-wide singletons (cron schedulers, periodic cleanup, health probes that should run from one place) where firing N times across N workers would be wrong. Designed to plug into `svelte-realtime`'s `live.configureCron({ leader })` hook.

### Setup

```js
// src/lib/server/leader.js
import { redis } from './redis.js';
import { createLeader } from 'svelte-adapter-uws-extensions/redis/leader';

export const leader = createLeader(redis);
```

### Use

```js
// src/hooks.ws.js
import { leader } from '#lib/server/leader.js';
import { configureCron } from 'svelte-realtime/server';

export function init() {
  configureCron({ leader: leader.isLeader });
}

export async function shutdown() {
  // Best-effort release so a sibling takes over within `renewMs`
  // instead of waiting for the full lease to expire.
  await leader.stop();
}
```

`isLeader()` checks the cached lease against a monotonic deadline without Redis I/O. The deadline runs from the time the acquire or renewal was sent, so a pause cannot extend the lease. Skip the job when the check returns false. Missed intervals during a stalled command are discarded, and the next interval resumes normal operation.

### How it works

1. **Acquire.** `SET <fullKey> <instanceId> NX PX <leaseMs>` on construction. If the key was free, this worker holds the lease and `_isLeader` flips true.
2. **Renew.** Every `renewMs` (default `leaseMs / 3`), Lua-atomic `if get == instanceId then pexpire end`. Returns 1 -> still ours, refreshed; returns 0 -> we lost it (force-takeover or TTL elapsed before renewal could land), `_isLeader` flips false.
3. **Re-acquire.** After a failed or late renewal, while this worker's own lease may still be live in Redis (bounded to `leaseMs`), ticks retry the compare-and-pexpire script first and fall through to `SET NX` if the key vanished, without waiting for the circuit breaker. Once another worker owns the key or that window elapses, non-leader ticks attempt a gated `SET NX` and wait for the breaker if open. As soon as the holder releases or the lease expires server-side, the next admitted non-leader to tick wins.
4. **Release.** `stop()` runs Lua-atomic `if get == instanceId then del end`. Skipped if we already lost ownership; the compare guard means we never accidentally delete a sibling's lease.

The compare-on-mutate guard on both renew and release means a stale tick from a worker that already lost leadership cannot extend or release somebody else's lease. Same shape and the same shared Lua scripts as `redis/lock`'s heartbeat - intentionally identical so the two primitives can't drift on lease semantics.

### Failure model: fail-closed

A renewal that throws (Redis disconnect or network partition) drops `_isLeader` to false and surfaces the error to `onError`. On the following ticks within `leaseMs`, the worker retries compare-and-pexpire (and falls back to `SET NX` if the key vanished) so it can reclaim its own lease on the next tick after a transient blip even when the shared breaker is open. Once another worker claims the key or the `leaseMs` window passes, further acquisition ticks respect the breaker. Errors never escape the interval - a Redis blip cannot crash the worker.

Across the cluster, a partitioned Redis means the lease expires server-side and no worker holds leadership until the partition heals - jobs miss ticks rather than double-fire. Better-safe-than-double-fire is the deliberate choice: across most cron consumers, missing one tick is acceptable while running a job twice is not.

GC-pause caveat: a long stop-the-world pause on the leader can cause brief overlap with a freshly-elected successor. Make jobs idempotent at the consumer; this primitive does not provide fencing tokens (consumer sinks for cron-style work rarely have the machinery to consume them anyway).

### Options

| Option | Default | Description |
|---|---|---|
| `key` | `'leader'` | Redis key for the lease (prefixed by the client `keyPrefix`). |
| `instanceId` | random hex | This worker's identity. Override only if you want a stable identity for diagnostics; correctness does not depend on it. |
| `leaseMs` | `30000` | TTL on the lease in milliseconds. Worst-case window between leader death and successor takeover. |
| `renewMs` | `leaseMs / 3` | Renewal interval, also the interval at which non-leaders attempt fresh acquire. Must be `< leaseMs`. |
| `onError` | - | Called on every Redis failure. Use for structured logging. Errors never escape the renewal interval regardless. |
| `mapKey` | `() => 'all'` | Map the lease key to a bounded label value for cardinality control on the four `leader_*` counters. |
| `breaker` | - | Gates initial acquisition and leader lookup. An existing holder keeps renewing and releasing its lease, and may reclaim its own lease within `leaseMs` after a failed or late renewal, even when the circuit is open. None of those operations change the breaker. |
| `metrics` | - | Optional Prometheus metrics registry. |

### API

| Method | Description |
|---|---|
| `isLeader()` | Synchronous cached check. Microsecond-cost. Call at the top of every scheduled-job entry. |
| `currentLeader()` | Single-GET diagnostic read of the current owner's `instanceId`. Returns `null` if unowned or on Redis failure. |
| `stop()` | Stop the renewal interval and best-effort release the lease via compare-and-delete. Idempotent. Never throws. |
| `instanceId` | This worker's identity (provided or generated). |
| `key` | The fully-prefixed lease key (useful for diagnostics). |

### Metrics

| Metric | Description |
|---|---|
| `leader_acquired_total{key_class}` | Counter of successful acquires (transitions to leader). |
| `leader_lost_total{key_class}` | Counter of leadership losses (transitions to non-leader, including renewal failure). |
| `leader_renewals_total{key_class}` | Counter of successful renewals. |
| `leader_renewal_failures_total{key_class}` | Counter of renewal calls that threw or returned 0 (lease vanished or taken over). |

### When to use which

The leader is a long-lived observer for "exactly one of N workers fires this scheduled job"; [`createDistributedLock`](lock.md) serializes one function for "at most one worker runs this critical section". Both run the same lease scripts. The [coordination guide](../distributed-locks.md#choosing-a-coordination-primitive) compares them with the task runner and idempotency store.
