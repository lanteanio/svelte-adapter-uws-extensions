# Circuit breaker

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

The circuit breaker limits retries during Redis or Postgres outages and tracks recovery across extensions. See [breaker metrics wiring](../breaker-metrics.md) for aggregate state and transitions.

- **healthy** - everything works, requests go through
- **broken** - too many failures, gated requests fail fast via `CircuitBrokenError`
- **probing** - up to `probeConcurrency` requests at a time test recovery (default 1). A success restores healthy operation. A failure during probing breaks the circuit again.

### Setup

```js
// src/lib/server/breaker.js
import { createCircuitBreaker } from 'svelte-adapter-uws-extensions/breaker';

export const breaker = createCircuitBreaker({
  failureThreshold: 5,
  resetTimeout: 30000,
  onStateChange: (from, to) => console.log(`circuit: ${from} -> ${to}`)
});
```

Pass the same breaker to all extensions that share a backend:

```js
import { breaker } from './breaker.js';

export const bus = createPubSubBus(redis, { breaker });
export const presence = createPresence(redis, { breaker, key: 'id' });
export const replay = createReplay(redis, { breaker });
export const limiter = createRateLimit(redis, { points: 10, interval: 1000, breaker });
```

These extensions share a failure count. A failed operation can open the circuit for all of them.

PostgreSQL stores exclude local pool capacity refusals and nonfatal data
exceptions reported by PostgreSQL (SQLSTATE class 22), whatever language
the server reports them in. The caller still receives the error, including
in the storage outcome of `replay.publish`. These refusals leave the
failure count unchanged and free a probe for the next call. Timeouts,
connection failures, fatal errors, resource limits and missing tables still
count. So do failed rollbacks and notification session failures. SQLSTATE
22023 is excluded only with the untranslated severity `ERROR`, because a
connection setting the server refuses reports the same code. The general-purpose `withBreaker` helper counts all thrown
errors, including data exceptions.

### Options

| Option | Default | Description |
|---|---|---|
| `failureThreshold` | `5` | Consecutive failures before breaking |
| `resetTimeout` | `30000` | Ms before transitioning from broken to probing |
| `probeConcurrency` | `1` | Maximum simultaneous probes per breaker key during recovery. Must be a positive integer. |
| `probeTimeout` | - | Ms an admitted half-open probe may stay unsettled before the circuit re-opens and tests again. Set it above your longest guarded operation: one that always takes longer never closes the circuit. Without it the result of a slow probe always counts, and one more call may probe after each minute, in case a probe was lost. With `0` a probe that is never settled or given back keeps the circuit in `probing` for good |
| `onStateChange` | - | Called on state transitions: `(from, to, key) => void`, where `key` is the partition (`''` for the default) |

### API

For an asynchronous backend call, use `await withBreaker(breaker, operation, key)`
from the same module. It admits the operation and records the result for that
key. If the probe times out or another probe decides the window first, the
original caller still gets its result or error. Its late verdict cannot settle
the replacement probe. A timeout does not cancel the underlying work.

| Method / Property | Description |
|---|---|
| `breaker.state` | `'healthy'`, `'broken'`, or `'probing'`, for the default key |
| `breaker.isHealthy` | `true` only when that state is `'healthy'` |
| `breaker.failures` | Current consecutive failure count of the default key |
| `breaker.stateOf(key?)` | State of one key |
| `breaker.failuresOf(key?)` | Current consecutive failure count of one key |
| `breaker.guard(key?)` | Throws `CircuitBrokenError` when admission is refused. An admitted call returns a release function. Call it when the operation supplies no backend verdict. It returns one probe slot only in its original probing window and is safe to call again or after destroy. |
| `breaker.success(key?)` | Record a successful operation |
| `breaker.failure(error?, key?)` | Record a failed operation. The key comes second. |
| `breaker.reset(key?)` | Force back to healthy |
| `breaker.subscribe(handler)` | Call `(from, to, key) => void` on every state change. Returns a function that ends it. |
| `breaker.destroy()` | Clear internal timers, drop every state-change listener (including `onStateChange` and metrics wiring) and stop re-probing for good |

`success`, `failure` and `reset` need the key that was given to `guard`. Without
it they act on the default circuit, which every call and every store without a
key shares. The outage of one tenant would then refuse all of those, and the
tenant's own circuit would never open.

<!-- doc-code: ambient names="breaker,loadOrders" -->
```js
export async function ordersOf(shop) {
  breaker.guard(shop);
  try {
    const orders = await loadOrders(shop);
    breaker.success(shop);
    return orders;
  } catch (error) {
    breaker.failure(error, shop);
    throw error;
  }
}
```

### How extensions use it

Gated operations such as group joins call `guard()` before contacting the backend. When the circuit is broken, `guard()` throws `CircuitBrokenError` and the operation stops there. Replay `publish()` does not throw it: it returns a [publish outcome](../replay-publish-outcomes.md) such as `storage-rejected`.

Redis sessions, distributed locks, leader election, clock samples, skew checks and publish-rate broadcasts keep running even when a different store trips the breaker. These operations only report `success()` or `failure()` for an admission they still hold. A refused call still reaches Redis and can encounter a driver timeout, but its result cannot settle another caller's probe. Owned lease renewals and releases and session disconnect writes always run without a verdict.

Fire-and-forget operations (heartbeat refresh, relay flush, cursor broadcast) are skipped entirely while the circuit is broken. This prevents piling up commands on a dead connection. While it is probing, the presence and registry heartbeats, cursor snapshot flushes, relay flushes, cursor broadcasts and the dispatch and recovery sweeps of the PostgreSQL task runner take a probe through `guard()` like awaited operations, so that work can close the circuit by itself; one that ends without an answer from the backend returns its probe. So does a task sweep that PostgreSQL refuses for its schema or permissions, because it would fail on every tick and keep the circuit open for the other stores. The groups heartbeat and the PostgreSQL retention passes wait until the circuit is healthy.

### Custom Redis observers

The six Redis components above accept a `BreakerObserver` from
`svelte-adapter-uws-extensions/breaker`. An object with just `success()` and
`failure(error)` receives the outcomes directly. If you add `guard()`, throwing
from it silences both callbacks for that operation. Redis still gets the command.

The methods of a custom breaker may be async, here and in every other module
that takes a `breaker`. Nobody waits for them. A rejection is
[logged](../errors.md#extensions-err-breaker-callback) once, until a promise of
the same breaker resolves again. An async `guard()` admits every call.

When wrapping a shared circuit breaker, return its release function unchanged
with `guard(key) { return circuit.guard(key); }`. The function identifies the
admission even if a probe times out and another starts before Redis replies.
An independent guard can return `void`. For older wrappers that discard the
function, these components check `stateOf()` or the live `state` property and
use `subscribe()` to distinguish consecutive probe windows when available.
State alone cannot distinguish two probing windows. A wrapper that hides
these transitions must forward the original token to share a breaker safely.
Without the function a probe cannot be given back. If the operation then ends
without a verdict, for example because the socket closed, the shared breaker
refuses its other callers for a minute, or for `probeTimeout` plus
`resetTimeout` if you set a `probeTimeout`.

### Replay publish outcomes

The replay buffer reports an open circuit as a confirmed storage rejection.
With `localFanoutOnStorageFailure: true`, the buffer can try one unsequenced
delivery itself. Check the [publish outcome](../replay-publish-outcomes.md)
before retrying a write or delivering the event again.

<!-- doc-code: ambient names="data,platform,replay" -->
```js
const result = await replay.publish(platform, 'chat', 'msg', data);
if (result.outcome !== 'committed') {
  console.warn('Replay publish', result.outcome, result.phase, result.persisted);
}
```
