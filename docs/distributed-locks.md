# Distributed lock internals

[Package overview](../README.md) | [Public entry points](public-entries.md)

This guide describes how `createDistributedLock` holds its lease, what it guarantees when a holder stalls, the opt-in monotonic fence, and the shared lease scripts. Setup, options, errors and metrics are in the [Distributed lock](extensions/lock.md) section of the package overview.

## Lease protocol

1. **Acquire.** `SET <fullKey> <leaseToken> NX PX <ttlMs>` is an atomic test-and-set with a TTL. The lease token is a per-call random value, so a stale heartbeat or release from a previous holder can never affect a new holder.
2. **Retry.** When another holder has the key, the call sleeps `retryDelayMs` (with +/-25% jitter) and tries again. After `maxWaitMs` of total wait it throws `LockAcquireTimeoutError`.
3. **Hold.** While `fn` runs, a heartbeat refreshes the full TTL with a Lua-atomic `if get == leaseToken then pexpire end`. After acquisition and each heartbeat reply, the next delay is the shorter of `heartbeatMs` (default `defaultTtlMs / 3`) and half the usable time left, rounded down with a 1 ms minimum. A failed request leaves the previous deadline in force. Only one heartbeat can be in flight.
4. **Release.** When `fn` settles, the lock stops scheduling renewals and releases the key with a Lua-atomic `if get == leaseToken then del end`. After a loss this runs [in the background](#interrupted-releases), where the token keeps it away from a new holder. A confirmed loss rejects the call with `LockLostError`. An error thrown by `fn` keeps precedence.

### Local deadline

Redis receives the full TTL, including a per-call `ttlMs`. The holder starts
a monotonic deadline at the send time of the successful acquisition or
last confirmed renewal. It reserves 6% of the TTL (rounded up) for clock
drift plus up to 32 ms for timer delays. Timer slack is 2 ms for leases
up to 100 ms and 32 ms from 300 ms on. Between those lengths it is
`2 + floor((ttlMs - 100) * 0.15)` ms. The total reserve is capped at a
quarter of the TTL.

| TTL | Local deadline from send | Expiry with a 5% faster Redis clock | Time to react |
|---|---|---|---|
| 100 ms | 92 ms | about 95 ms | about 3 ms |
| 300 ms | 250 ms | about 286 ms | about 36 ms |
| 500 ms | 438 ms | about 476 ms | about 38 ms |
| 1000 ms | 908 ms | about 952 ms | about 44 ms |

An acquisition acknowledged at or after the local deadline fails before
`fn` starts. While `fn` runs, a loss of ownership or reaching that deadline
without a confirmed renewal fires the `AbortSignal` with `LockLostError`.
A late reply cannot revive the holder. Listen for `abort` or check
`signal.aborted` before making changes. Timer delays and the time it takes
to stop must fit within the time to react. Clock steps, a stalled event
loop or a very short TTL can exhaust that margin.

### Cleanup

If `fn` finishes within the local deadline with a heartbeat pending, the
lock waits for its verdict until the **full TTL** from the last confirmed
send. A reply of `0` during that wait means ownership was lost, even in
the reserved margin. If the heartbeat is still unanswered when the TTL
ends, the lock sends a best-effort release without waiting for a reply.

A release that finds the key missing before the full TTL also reports
loss. After the full TTL, natural expiry can explain a missing key.
Cleanup delays or a transport error alone do not invalidate work finished
inside the local deadline. If the callback ran past that deadline before
the timer fired, release must confirm ownership for the call to succeed.

### Circuit breaker

Acquisition and fencing report results to the optional circuit breaker only when admitted. An open circuit still allows lock commands, including heartbeats and release. The usual ownership and deadline checks apply.

### Interrupted releases

A connection that drops at the wrong moment can leave a key behind that nobody holds: Redis ran the `SET` but its reply never arrived, or the release failed. `withLock` still settles at once. The release is then repeated in the background after 250 ms and at doubling intervals up to 5 seconds, until Redis has answered or `ttlMs` has passed. It compares the token every time, so it never frees a key that somebody else took in the meantime, and it neither asks the circuit breaker nor reports to it.

Up to 1,000 releases per process can wait, counted together with those of the [idempotency stores](extensions/idempotency.md#interrupted-operations). Their timers do not keep the process running, and closing the client ends its repeats. Beyond that limit, after the client was closed or the process has ended, or if Redis runs a delayed `SET` only after the release, the key lasts until its TTL ends. The same applies to a `SET` that was issued while the client was still connecting.

A Redis Cluster client sends an unanswered `SET` again. If the first one took the key, the call recognizes its own token and holds the lock.

## Stalled holders

`withLock` is a TTL lease with cooperative release, not a fencing mutex. The lease expires after `ttlMs` so a crashed holder cannot block the cluster forever, and that same expiry means a holder that stalls past `ttlMs` (a long GC pause, a blocked event loop, a paused debugger) loses the lease while still executing. A successor can then acquire it and run the same critical section concurrently. The `AbortSignal` tells the stalled holder to stop, but it is advisory: code that ignores the signal, or is blocked and never observes it, keeps running.

A lock key that Redis loses has the same effect. A restart without persistence, an eviction under a `volatile-*` or `allkeys-*` policy, or a flush lets a waiting caller in while the holder is still running. The holder finds out at its next heartbeat, at most `heartbeatMs` later, when `signal` aborts with `LockLostError`. Run Redis with persistence and `maxmemory-policy noeviction`, or make sure it never evicts lock keys.

The lease token is internal and never passed to `fn`; it guards only the release and the heartbeat, so a stale holder cannot free or refresh a new holder's key. It does not protect the resource `fn` changes. `withLock` therefore gives mutual exclusion while Redis keeps the lock key and holders respond to loss before a successor acquires it. When a critical section must be single-writer even across a stall or key loss, the protected resource itself has to reject stale writes: keep the operation idempotent, have the resource check a [monotonic fence](#monotonic-fencing), or use `createTaskRunner`, whose Postgres fence enforces at-most-once commits at the database.

## Monotonic fencing

With `fence: true` on the factory or on one call, the callback receives a monotonically increasing integer as its second argument. A per-call `fence: false` overrides a factory default of `true`, and callbacks without fencing receive only the signal.

The fence protects data only when the resource you write to enforces it. That resource must store the fence atomically with each write and reject any write whose fence is not greater than the last one it accepted. A single conditional `UPDATE ... WHERE fence < $1`, a compare-and-set script, or a version column checked in the same transaction all qualify. The integer cannot stop a stalled holder from executing code; it lets the resource refuse that holder's writes once a newer holder has written.

**Allocation.** After the lease is acquired, Redis increments a counter for that lease key. The callback starts only after the call has confirmed it still owns the lease and is still inside the deadline it computed before acquiring, so a former holder whose increment arrives late never sees a fence greater than its successor's and still runs. Allocation failures reject with the Redis error and counter values outside the positive safe-integer range with `RangeError`, both before user code is called and after a best-effort release of the lease; a lost ownership check rejects with `LockLostError`. A failed attempt can leave a gap in the sequence; the resource only needs the values to increase.

**Keys.** Counters live at `<clientPrefix>lock-fences:<base64url(fullLeaseKey)>`, where the full lease key includes the client and factory prefixes. The client-relative `lock-fences:` namespace is reserved: a lock key that would resolve under it rejects with `TypeError`, even for calls without fencing. Factories whose prefixes resolve to the same physical lease key share one counter. Every holder protecting the same resource must use the same Redis client `keyPrefix`, or they draw from different counters.

**Storage.** Each distinct fenced lease key keeps one counter forever; counters have no TTL. Fencing a high-cardinality key space, such as one lock per order id, keeps one small string per key ever fenced, so size Redis memory for it or fence a bounded set of keys. Counters must not be evicted: under an `allkeys-*` `maxmemory-policy` Redis can drop them, and a counter that restarts at 1 makes the resource reject every write until the counter passes the last fence it accepted. Use `noeviction` on the database that holds them. A `volatile-*` policy keeps the counters but can evict the lock keys, which have a TTL.

**Failover and restore.** A replica promoted after an asynchronous failover can lack the most recent increments, and a restored backup can be older than the resource's history. In both cases the next fences can be at or below one the resource already accepted. The resource then rejects those writes rather than accepting a stale one, but fenced work is refused until the counter passes that value. Keep counters with the resource's accepted-fence history through backup, restore and failover. Never delete or roll them back while that history survives, and after a restore set any lagging counter to at least the highest fence the resource accepted before fenced writers resume. The [storage recovery guide](recovery.md#restore-scope) lists them in the restore scope.

## Choosing a coordination primitive

- **`createDistributedLock`** when business logic needs "at most one responsive instance runs this critical section at a time": dedicated lookups against rate-limited APIs, periodic cluster work that should not overlap while holders observe their leases, transactional state machines that do not fit the task runner's shape. The lease is held while one function runs, and its return value is forwarded only without lease loss. It is cooperative, not a hard mutex across a [holder stall](#stalled-holders); strict single-writer effects require downstream fencing or idempotency.
- **`createLeader`** when the question is "which one of N workers should fire this scheduled job right now", not "who runs this critical section". The leader holds a long-lived lease, and the consumer polls the synchronous `isLeader()` at every tick.
- **`createTaskRunner`** when work needs durable result tracking and retries across crashes. Handler execution is at least once after lease expiry: the Postgres fence rejects a stale canonical-result commit, but it cannot undo an external effect already started by that attempt. Observe the abort signal and pass the stable `idempotencyKey` or a fencing token to the downstream system.
- **`createIdempotencyStore`** when the contract is "this operation has a result, and a retry within the TTL must return the same result". Mutual exclusion is not the goal; caching the outcome is.

The lock and the leader renew their leases with the same Lua script. They differ in consumer shape: a scoped serializer around one function versus a long-lived observer. The leader also remembers the lease it last saw on another worker, so that [a lost key](extensions/leader.md#redis-has-to-keep-the-key) does not give two leaders.

## Raw lease scripts

`svelte-adapter-uws-extensions/redis/lease-scripts` exports the value-guarded Lua scripts that the lock, leader and smooth-cluster primitives run, for tooling that deliberately calls `redis.eval`. Most applications should use `createDistributedLock`, `createLeader` or another lease-backed primitive instead.

`LEASE_RENEW_SCRIPT` takes one key, the expected holder value and a TTL in milliseconds. `LEASE_RELEASE_SCRIPT` takes one key and the expected holder value. Each returns `1` only when the stored value still belongs to that holder, otherwise `0`, so a direct caller shares the primitives' value-guarded semantics.
