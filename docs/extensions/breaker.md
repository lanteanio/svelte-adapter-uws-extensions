# Circuit breaker

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Prevents thundering herd when a backend goes down. When Redis or Postgres becomes unreachable, every extension that uses the breaker fails fast instead of queueing up timeouts, and fire-and-forget operations (heartbeats, relay flushes, cursor broadcasts) are skipped entirely. See [breaker metrics wiring](../breaker-metrics.md) for aggregate state and transitions. It has three states:

- **healthy** - everything works, requests go through
- **broken** - too many failures, requests fail fast via `CircuitBrokenError`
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

Failures from any extension contribute to the same breaker. When one trips it, all others fail fast.

### Options

| Option | Default | Description |
|---|---|---|
| `failureThreshold` | `5` | Consecutive failures before breaking |
| `resetTimeout` | `30000` | Ms before transitioning from broken to probing |
| `probeConcurrency` | `1` | Maximum simultaneous probes per breaker key during recovery. Must be a positive integer. |
| `probeTimeout` | `0` | Ms an admitted half-open probe may stay unsettled before the circuit re-opens; `0` disables the timeout |
| `onStateChange` | - | Called on state transitions: `(from, to, key) => void`, where `key` is the partition (`''` for the default) |

### API

For an asynchronous backend call, use `await withBreaker(breaker, operation, key)`
from the same module. It admits the operation and records the result for that
key. If the probe times out or another probe decides the window first, the
original caller still gets its result or error. Its late verdict cannot settle
the replacement probe. A timeout does not cancel the underlying work.

| Method / Property | Description |
|---|---|
| `breaker.state` | `'healthy'`, `'broken'`, or `'probing'` |
| `breaker.isHealthy` | `true` only when state is `'healthy'` |
| `breaker.failures` | Current consecutive failure count |
| `breaker.guard(key?)` | Throws `CircuitBrokenError` when admission is refused. An admitted call returns a release function. Call it when the operation supplies no backend verdict. It returns one probe slot only in its original probing window and is safe to call again or after destroy. |
| `breaker.success()` | Record a successful operation |
| `breaker.failure()` | Record a failed operation |
| `breaker.reset()` | Force back to healthy |
| `breaker.destroy()` | Clear internal timers, drop every state-change listener (including `onStateChange` and metrics wiring) and stop re-probing for good |

### How extensions use it

Awaited operations (join, consume, publish) call `guard()` before the Redis/Postgres call, `success()` after, and `failure()` in the catch block. When the circuit is broken, `guard()` throws `CircuitBrokenError` and the operation never reaches the backend.

Fire-and-forget operations (heartbeat refresh, relay flush, cursor broadcast) are skipped entirely while the circuit is broken. This prevents piling up commands on a dead connection. While it is probing, the presence and registry heartbeats, cursor snapshot flushes, relay flushes and cursor broadcasts take a probe through `guard()` like awaited operations, so that work can close the circuit by itself; a heartbeat or snapshot flush that reaches no Redis owner returns its probe. The groups heartbeat waits until the circuit is healthy.

### Replay publish outcomes

The replay buffer reports an open circuit as a confirmed storage rejection.
With `localFanoutOnStorageFailure: true`, the buffer can try one unsequenced
local delivery itself. Check the [publish outcome](../replay-publish-outcomes.md)
before retrying a write or delivering the event again.

<!-- doc-code: ambient names="data,platform,replay" -->
```js
const result = await replay.publish(platform, 'chat', 'msg', data);
if (result.outcome !== 'committed') {
  console.warn('Replay publish', result.outcome, result.phase, result.persisted);
}
```
