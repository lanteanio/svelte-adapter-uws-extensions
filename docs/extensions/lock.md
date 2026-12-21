# Distributed lock

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

The adapter's `createLock` waits indefinitely unless you set `maxWaitMs`.
On timeout it rejects with `LOCK_TIMEOUT` and the configured `maxWaitMs`.
Redis `createDistributedLock` waits 5000 ms by default. It rejects with
`LOCK_ACQUIRE_TIMEOUT` and the elapsed time in `waitedMs`.

Cluster-wide **cooperative** locking primitive. The adapter ships an in-memory `Lock` plugin that serializes `withLock(key, fn)` per key on a single instance via a `Map<string, Promise>`; the Redis implementation coordinates multiple instances. Both implementations return promises from `withLock` and can fail acquisition. Redis additionally uses `ttlMs` leases, can lose a lease, and passes an `AbortSignal` to the callback. It does not expose the in-memory `held`, `size`, or `clear` operations. Distinct from `redis/fence`: the fence module is task-runner-specific (one fence per `taskId`, paired with the Postgres state machine); this is a general-purpose cooperative lock any user code can grab. It gives mutual exclusion while every holder stays responsive to its lease and Redis retains the lock keys - but it is a TTL lease with cooperative release, not a hard fencing mutex under a process stall or Redis key loss. See [Cooperative, not a hard mutex](#cooperative-not-a-hard-mutex).

> **Authorization:** `withLock(key, fn)` serializes whoever calls it under that key; it does not check whether the caller owns the resource the key represents. A wire-supplied lock key lets an attacker grab a lock on a resource they don't own and stall any legitimate owner. Derive lock keys from a trusted prefix - e.g. `` `account:${assertedAccountId(ctx, payload.accountId)}` ``. See [Authorize every extension call](../operations/authorization.md).

### Setup

```js
import { redis } from './redis.js';
import { createDistributedLock } from 'svelte-adapter-uws-extensions/redis/lock';

export const lock = createDistributedLock(redis, {
  defaultTtlMs: 30_000,
  maxWaitMs: 5000
});
```

### Raw lease scripts (advanced)

Tooling that deliberately calls `redis.eval` can import the value-guarded Lua scripts the lock, leader and smooth-cluster primitives run ([arguments and results](../distributed-locks.md#raw-lease-scripts)):

```js
import {
  LEASE_RENEW_SCRIPT,
  LEASE_RELEASE_SCRIPT
} from 'svelte-adapter-uws-extensions/redis/lease-scripts';
```

### Use

```js
import { lock } from '#lib/server/lock.js';

await lock.withLock('order-42', async (signal) => {
  // serialized cluster-wide. Bail when `signal.aborted` if the heartbeat
  // detects we lost ownership mid-flight.
  if (signal.aborted) return;
  await processOrder(42);
});
```

`withLock(key, fn, options?)` runs `fn` while holding a cluster-wide cooperative lease on `key`. The user fn cannot forget to release - the lock module owns the release path. `fn`'s return value is forwarded only without lease loss; callback errors retain precedence after cleanup.

### How it works

Redis receives the full TTL. The holder sets an earlier [local deadline](../distributed-locks.md#local-deadline) to allow for clock drift and timer delays. For a 1000 ms TTL, the holder needs a confirmed renewal within 908 ms of the last successful send. If the callback finishes in time, [cleanup](../distributed-locks.md#cleanup) can still observe a pending heartbeat verdict through the full TTL.

### Cooperative, not a hard mutex

`withLock` is a TTL lease with cooperative release. A holder that stalls past `ttlMs` (a long GC pause, a blocked event loop) loses the lease while still executing, and a successor can run the same critical section concurrently; the `AbortSignal` tells the holder to stop but cannot halt code that ignores it.

The same happens when Redis loses the lock key: a restart without persistence, an eviction or a flush. A waiting caller then enters while the holder is still running, and the holder learns of it at its next heartbeat, up to `heartbeatMs` later. Run Redis with persistence and `maxmemory-policy noeviction`, or make sure it never evicts lock keys.

When the protected resource must be single-writer even across a stall or key loss, keep the operation idempotent, have the resource reject stale writes with a [monotonic fence](#monotonic-fencing), or use `createTaskRunner`, whose Postgres fence enforces at-most-once commits. See [stalled holders and key loss](../distributed-locks.md#stalled-holders).

### Monotonic fencing

Set `fence: true` on the factory or an individual call to receive a monotonically increasing integer as the callback's second argument:

<!-- doc-code: ambient names="createDistributedLock,redis,saveOrderWithFence" -->
```js
const fencedLock = createDistributedLock(redis, { fence: true }); // fence: number
await fencedLock.withLock('order-42', async (signal, fence) => {
  if (!signal.aborted) await saveOrderWithFence(42, fence);
});
```

The resource must store that integer atomically with the write and reject any value not greater than its last accepted fence; the fence cannot stop a stalled holder, only let the resource refuse its writes. Counters are durable Redis keys with no TTL under the reserved `lock-fences:` namespace. Read the [fencing contract](../distributed-locks.md#monotonic-fencing) for key layout, eviction, failover and restore requirements before enabling it.

### Options

| Option | Default | Description |
|---|---|---|
| `keyPrefix` | `'lock:'` | Prefix prepended (after the client `keyPrefix`) to every lock key. |
| `defaultTtlMs` | `30000` | TTL on a held lock in milliseconds. The heartbeat refreshes this back to the original value before it elapses; if the holder dies and stops heartbeating, the lock auto-expires after at most `ttlMs` so cluster work is not permanently blocked. |
| `retryDelayMs` | `50` | Sleep between acquire retries when the key is held by another instance. Constant retry; no exponential backoff. |
| `maxWaitMs` | `5000` | Total time to wait before throwing `LockAcquireTimeoutError`. Override per call via `withLock(key, fn, { maxWaitMs })`. |
| `heartbeatMs` | `defaultTtlMs / 3` | Maximum delay before the next heartbeat after acquisition or a heartbeat reply. Capped at half the usable time left (1 ms minimum). |
| `mapKey` | `() => 'all'` | Map lock key names to bounded label values for metric cardinality. |
| `fence` | `false` | Pass a durable monotonic fence as the callback's second argument. Requires atomic stale-write rejection by the protected sink. |
| `breaker` | - | Acquisition and fencing still contact Redis when another store opens the circuit, so callers can coordinate on a healthy lease key. Only admitted calls report results. Renewal and release bypass the breaker. |
| `metrics` | - | Optional Prometheus metrics registry. |

### Per-call options

| Option | Description |
|---|---|
| `ttlMs` | Override the holder TTL for this call. |
| `fence` | Override monotonic fencing for this call. |
| `maxWaitMs` | Override the maximum acquire wait for this call. |
| `signal` | External cancellation signal. Aborts the acquire loop and the inner-`fn` execution; the lock is still released cleanly on the way out (we held it; we give it back). |

### Errors

- **`LockAcquireTimeoutError`** - a direct `withLock` call rejects with `code: 'LOCK_ACQUIRE_TIMEOUT'` when acquisition times out. The error carries `key` and the actual delay in `waitedMs`. Keep the key and message server-side.
- **`LockLostError`** - surfaced via `signal.reason` (and `controller.abort(...)` on the user fn's signal) when a heartbeat or release detects loss, or the local renewal deadline expires. The user fn keeps running through this; it must react to prevent further effects. An otherwise successful `withLock()` rejects with this error after confirmed loss or an expired renewal deadline, including uncertainty at release. Property: `key`.

When you supply this lock to Realtime's `live.lock`, an acquisition timeout
before the handler starts reaches the client as `LOCK_TIMEOUT`. The client
receives `params.maxWaitMs` only if you configured `maxWaitMs` on `live.lock`.
Otherwise the distributed lock's wait budget applies (5000 ms by default),
and the message reports the elapsed time. Waiters retry with jitter, so
they can acquire the lock out of arrival order.

### Metrics

| Metric | Description |
|---|---|
| `lock_acquired_total{key_class}` | Counter of successful acquires, recorded when the lease `SET` succeeds (before any fence allocation). `key_class` is `mapKey(key)`. |
| `lock_acquire_wait_seconds` | Histogram of successful acquisition wait in seconds, up to the lease `SET` and excluding fence allocation, with explicit fractional buckets. Replaces `lock_acquire_wait_ms`: migrate queries and thresholds by dividing milliseconds by 1000. |
| `lock_acquire_timeouts_total{key_class}` | Counter of `withLock` calls that exceeded `maxWaitMs` without acquiring. |
| `lock_lost_total{key_class}` | Counter of locks lost through heartbeat/release detection, an expired renewal deadline, or a failed ownership check before a fenced callback starts. A non-zero rate signals operator force-takeover or holder TTL elapsing - both indicate `defaultTtlMs` should be raised or work should be split into smaller chunks. |

### When to use which

Use the lock for "at most one responsive instance runs this critical section", [`createLeader`](leader.md) for "which one worker fires this scheduled job", `createTaskRunner` for durable results and retries, and `createIdempotencyStore` for replaying one result. The [coordination guide](../distributed-locks.md#choosing-a-coordination-primitive) compares their guarantees.
