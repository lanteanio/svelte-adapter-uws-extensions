# Leader election

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Cluster-wide leader-election primitive via Redis lease. At most one worker across the cluster leads for as long as [Redis keeps the lease key](#redis-has-to-keep-the-key); the synchronous `isLeader()` getter is microsecond-cost and cached. Use for cluster-wide singletons (cron schedulers, periodic cleanup, health probes that should run from one place) where firing N times across N workers would be wrong. Pass `leader.isLeader` to `configureCron({ leader })` or `realtime({ leader })` from `svelte-realtime/server`.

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
```

The lease is released when the Redis client closes; see [shutdown and takeover](#shutdown-and-takeover).

`isLeader()` checks the cached lease against a monotonic deadline without Redis I/O. The deadline runs from the time the acquire or renewal was sent, so a pause cannot extend the lease. Skip the job when the check returns false. Missed intervals during a stalled command are discarded, and the next interval resumes normal operation.

### How it works

Each worker writes its own owner value into the lease. A generated `instanceId` is already unique. When you pass one, the value is `<instanceId>:<random token>`, so workers that share a host or service name still elect one leader, and a restarted worker with the same name waits for the old lease to end. `currentLeader()` cuts the token off again. During an upgrade, workers on an earlier version show the full value.

1. **Acquire.** On construction and on every tick without the lease, a Lua script claims a free key or extends this worker's own value, which also covers a lost reply. If another worker holds the key, it returns the remaining TTL.
2. **Renew.** Every `renewMs` (default `leaseMs / 3`), a Lua script extends the TTL only if the stored owner matches. A mismatch ends leadership at once, and the same tick claims the key again if it is free.
3. **Re-acquire.** For up to `leaseMs` after a failed or late renewal the worker first tries to extend its own key. If the key vanished it claims it on the same tick, and leads at once while its last confirmed lease still runs. Once another worker holds the key or the window ends, normal acquisition resumes.
4. **Release.** `stop()` replaces this worker's value with a marker that lasts `leaseMs`. It is `cron` if the worker recorded its jobs and empty otherwise. The next worker to tick takes it over and leads at once. `currentLeader()` returns `null` meanwhile.

The compare-on-mutate guard on both renew and release means a stale tick from a worker that already lost leadership cannot extend or release somebody else's lease.

### Shutdown and takeover

`redis.quit()` stops the leaders of its client before it closes the connection, also those of which you kept only `isLeader` and those on a `redis.duplicate()`. A client from `createRedisClient` or `createRedisClusterClient` calls it on `sveltekit:shutdown`. With `autoShutdown: false`, call it yourself.

| The leader | Nobody leads for |
|---|---|
| shuts down cleanly | up to `renewMs` (10 seconds by default) |
| crashes, or cannot reach Redis while it shuts down | up to `leaseMs + renewMs` (40 seconds by default) |

`isLeader()` is false everywhere in that time, and work that depends on it is skipped, not made up for. Cron jobs of svelte-realtime are the exception after a clean stop, see [cron jobs and a change of leader](#cron-jobs-and-a-change-of-leader).

Call `leader.stop()` yourself in two cases:

- To release the lease as soon as the server has drained: `onShutdown(() => leader.stop())` with `onShutdown` from `svelte-realtime/server`. A later `redis.quit()` does not release it again.
- When `quit()` does not do it: with a connection you opened without one of these two, and with `0.6.0-next.66` and earlier, 0.5 included. For svelte-realtime 0.5, which has no `onShutdown`, export `async function shutdown() { await leader.stop(); }` from `src/hooks.ws.js`.

### Cron jobs and a change of leader

When you pass `leader.isLeader` itself to svelte-realtime, a cron job runs once per minute across a change of leader. The leader notes each job in Redis as it starts it, in the key `<key>:cron:<job>` for two minutes, and a server that begins to lead asks for that note.

- A job that the old leader has started does not run again on the new one, neither after a clean stop nor after a crash.
- A job that came due after the old leader stopped runs on the new one, if that leads before the minute ends. For example, if the leader stops at 08:59:59 and its successor takes over at 09:00:05, the successor runs a `0 9 * * *` job at 09:00:05. After a crash a waiting follower skips that job because a note can be missing. A newly started leader still checks the current minute.
- A job with seconds in its schedule is never made up for.
- A job counts as started when Redis records it. If the server dies or loses leadership before the reply, the job can be left undone. No other server repeats it.
- During a rolling upgrade, a worker that does not recognize the `cron` release marker can wait for the lease to expire, as after a crash.
- If Redis does not answer within half a second, the job runs without a note, and [`EXTENSIONS-ERR-LEADER-CLAIM`](../errors.md#extensions-err-leader-claim) reports it. A change of leader in the same minute can then repeat it.

This costs one script call for each job that runs, and nothing for a tick without one. It needs this release and the svelte-realtime release that goes with it on both the old and the new server, so the deploy that brings them can still run a job twice. A function of your own such as `() => leader.isLeader()`, or a leader of your own, elects a server as before but leaves no notes.

### Failure model: fail-closed

A renewal that throws (Redis disconnect or network partition) drops `_isLeader` to false and surfaces the error to `onError`. Election continues on subsequent ticks even when another store opens the circuit, so a reachable Redis can still elect a successor. Errors never escape the interval.

Across the cluster, a partitioned Redis means the lease expires server-side and no worker holds leadership until the partition heals - jobs miss ticks rather than double-fire. Better-safe-than-double-fire is the deliberate choice: across most cron consumers, missing one tick is acceptable while running a job twice is not.

GC-pause caveat: a long stop-the-world pause on the leader can cause brief overlap with a freshly-elected successor. Make jobs idempotent at the consumer; this primitive does not provide fencing tokens (consumer sinks for cron-style work rarely have the machinery to consume them anyway).

### Redis has to keep the key

Run Redis with persistence, and with `maxmemory-policy noeviction` or another setup that never evicts the lease key. A restart without persistence, an eviction or a flush removes the key while the leader still counts on it. Its `isLeader()` stays true until its next renewal, at most `renewMs` later.

- If the leader ticks first, it takes the key back and goes on leading.
- If a follower ticks first, it takes the key but `isLeader()` stays false for `leaseMs`, because the old leader may still count on its lease. No job runs in that time, and `currentLeader()` already names the waiting worker. If that worker stops first, its lease runs out before the next one leads.
- A worker that could not reach Redis for too long cannot tell an expired lease from a lost one, so it waits `leaseMs` as well when it finds the key gone. That includes a former leader. After a Redis outage longer than `leaseMs`, jobs resume up to `leaseMs` after Redis is back.
- A worker that starts after the key was lost never saw the old leader. It leads at once, so both can run a job until the old leader's next renewal.

A crashed leader is not affected: its key ends on time and a follower takes it on its next look. The follower leads once 6% of `leaseMs` (at most `renewMs`) have passed since the old lease ended, because a Redis clock that runs faster than the worker's ends the lease a little early. When `renewMs` is more than a third of `leaseMs`, followers look at the key more often than every `renewMs`. Use the same `leaseMs` and `renewMs` on every worker.

A Redis user with restricted commands needs `EVALSHA`, `EVAL`, `GET`, `SET`, `PEXPIRE` and `PTTL` on the lease key, and all but the last two on `<key>:cron:*` for [cron jobs](#cron-jobs-and-a-change-of-leader).

### Options

| Option | Default | Description |
|---|---|---|
| `key` | `'leader'` | Redis key for the lease (prefixed by the client `keyPrefix`). |
| `instanceId` | random hex | This worker's identity. Override only if you want a stable identity for diagnostics; correctness does not depend on it. |
| `leaseMs` | `30000` | TTL on the lease in milliseconds. After a crash nobody leads for up to `leaseMs + renewMs`. |
| `renewMs` | `leaseMs / 3` | Renewal interval. Non-leaders attempt a fresh acquire at least this often. Must be `< leaseMs`. |
| `onError` | - | Called on every Redis failure. Use for structured logging. Errors never escape the renewal interval regardless. |
| `mapKey` | `() => 'all'` | Map the lease key to a bounded label value for cardinality control on the four `leader_*` counters. |
| `breaker` | - | New claims and leader lookups report results only when admitted. Renewal, reclaim and release bypass the breaker without a verdict. |
| `metrics` | - | Optional Prometheus metrics registry. |

### API

| Method | Description |
|---|---|
| `isLeader()` | Synchronous cached check. Microsecond-cost. Call at the top of every scheduled-job entry. |
| `currentLeader()` | Single-GET diagnostic read of the current owner's `instanceId`. Returns `null` if unowned or on Redis failure. |
| `stop()` | Stop the renewal interval and best-effort release the lease so that another worker takes over within `renewMs`. `redis.quit()` calls it as well. Idempotent. Never throws. |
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

The leader is a long-lived observer for "one of N workers fires this scheduled job"; [`createDistributedLock`](lock.md) serializes one function for "at most one worker runs this critical section". Both need a Redis that keeps their keys. The [coordination guide](../distributed-locks.md#choosing-a-coordination-primitive) compares them with the task runner and idempotency store.
