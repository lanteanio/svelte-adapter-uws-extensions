# Clock-skew sampling

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

A background sampler that measures this instance's wall clock against the Redis server clock and exposes it as the `platform_clock_skew_ms` gauge. Features that order or expire events across workers - HLC stamps, lease TTLs, replay windows - assume the fleet's wall clocks agree to within a small bound. A drifting clock is silent until it corrupts ordering; this sampler makes the drift observable before it does. Opt-in and zero-config: nothing wires it automatically.

### Setup

```js
// src/lib/server/clock-skew.js
import { redis } from './redis.js';
import { metrics } from './metrics.js';
import { createClockSkewSampler } from 'svelte-adapter-uws-extensions/redis/clock-skew';

export const clockSkew = createClockSkewSampler(redis, {
  metrics,
  onTrip: (ms) => console.error(`[clock] skew ${ms}ms exceeds threshold - check NTP on this host`)
});
```

### Use

```js
// src/hooks.ws.js
import { clockSkew } from '#lib/server/clock-skew.js';

export async function shutdown() {
  await clockSkew.stop();
}
```

It starts sampling on construction; there is nothing to call on the hot path. Read the latest value with `clockSkew.current()` (signed milliseconds, positive = local clock ahead of Redis, `null` before the first sample) or force a one-off reading with `await clockSkew.sample()`.

### How it works

1. **Sample.** Every `intervalMs` (default 30s), issue Redis `TIME` `samples` times (default 5). Each read brackets the call with two local wall-clock reads and estimates the local time at the server instant as their midpoint (round-trip compensation, the standard NTP first-order estimate assuming symmetric latency).
2. **Reduce.** Take the median of the per-read skew estimates, so a single jittery round-trip cannot move the gauge.
3. **Publish.** Set `platform_clock_skew_ms` to the signed median and fire `onWarn` / `onTrip` if the absolute skew crosses the thresholds. A failed sample keeps the last good value (no misleading zero) and surfaces via `onError`.

It reads the exact wall clock through the package's runtime seam - not the coarsely-cached clock the hot path uses, whose ~1 Hz refresh lag would otherwise register as phantom skew on a perfectly synchronized host. Because both the local clock and (in a simulation harness) the Redis double's `TIME` resolve through that seam, the skew is reproducible or deliberately injectable under a seeded harness. The timer is `unref`'d, so the sampler never holds the event loop open.

### Options

| Option | Default | Description |
|---|---|---|
| `intervalMs` | `30000` | How often to sample, in milliseconds. |
| `samples` | `5` | Redis `TIME` reads per sample; reduced by median to reject jitter. Must be `>= 1`. |
| `warnMs` | `100` | Absolute skew (ms) at or above which `onWarn` fires (and below `tripMs`). |
| `tripMs` | `500` | Absolute skew (ms) at or above which `onTrip` fires. |
| `immediate` | `true` | Take the first sample at construction instead of waiting one interval. |
| `onSkew` | - | Called after every successful sample with the signed median skew. |
| `onWarn` | - | Called when `warnMs <= |skew| < tripMs`. |
| `onTrip` | - | Called when `|skew| >= tripMs`. |
| `onError` | - | Called when a sample fails (Redis error). The last good gauge value is retained. |
| `fence` | `false` | Opt-in self-fencing: `true` or `{ tripSamples?: 2, releaseSamples?: 3 }`. Turns the trip threshold from an alert into a state (see below). |
| `onFence` | - | Called on every fence-state transition with the new boolean state. |
| `breaker` | - | Skew checks continue while the circuit is open so the clock fence can still trip and recover. Only admitted checks report outcomes. |
| `metrics` | - | Optional Prometheus metrics registry. |

### API

| Method | Description |
|---|---|
| `current()` | The most recent signed skew in milliseconds, or `null` before the first successful sample. |
| `fenced()` | Whether the sampler is in the FENCED state (always `false` with the `fence` option off). |
| `sample()` | Run one sample immediately and return the signed median skew (or `null` on failure). Also updates the gauge and fires callbacks. |
| `stop()` | Stop the interval and await any in-flight sample. Idempotent. Never throws. |

### Self-fencing (`fence`)

Measurement alone leaves a drifted clock free to keep corrupting whatever it stamps. With `fence` set, the sampler holds a FENCED state with hysteresis: it enters after `tripSamples` (default 2) **consecutive** trip-level samples - one bad sample never sheds authority - and releases after `releaseSamples` (default 3) consecutive below-warn samples; a warn-level sample holds the current state, so the warn..trip band is the deliberate hysteresis gap. A failed sample never changes fence state (losing the measurement is not evidence of drift).

Set `fence: true` or supply a fence configuration object. `attachClockFence` throws if the sampler has fencing disabled, leaving any existing platform fence in place.

<!-- doc-code: ambient names="metrics,platform,redis" -->
```js
import { createClockSkewSampler, attachClockFence } from 'svelte-adapter-uws-extensions/redis/clock-skew';

const skew = createClockSkewSampler(redis, { metrics, fence: true });
attachClockFence(platform, skew); // platform.clockFence = { fenced }
```

`bus.wrap` forwards `platform.clockFence`, and clustered `live.smooth` reads it at every authority tick: a fenced owner stands down exactly as if it had crashed - it releases its ownership lease (so a healthy-clocked sibling claims immediately) and stops stamping, riding the already-shipped takeover machinery instead of a new failure mode. Single-instance deployments have no sibling to hand off to; there the fence surfaces only through the gauge and `onFence` - which is also the escalation hook if you want a hard shed (`onFence: (f) => { if (f) process.exit(1); }` under a supervisor that restarts, or flip your load balancer's health check).

### Metrics

| Metric | Description |
|---|---|
| `platform_clock_skew_ms` | Gauge of the signed clock skew of this instance's wall clock relative to the Redis server clock (positive = local ahead). The median of several round-trip-compensated Redis `TIME` reads. |
| `platform_clock_fenced` | Gauge (0/1): whether this instance has self-fenced on clock skew (registered only with the `fence` option on). |

> On a Redis Cluster client, `TIME` carries no key and is routed to an arbitrary node, so successive reads may sample different nodes. For a coarse drift gauge that is fine; pin to one node upstream if you need per-node attribution.
