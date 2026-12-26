# Cluster clock

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Where the clock-skew sampler *measures*, the cluster clock is a *time source*: multi-source fused time with a non-decreasing clamp, a cluster-consistent reading anchored on the shared Redis server clock, and an optional leader-stamped timestamp authority for clustered event ordering. Opt-in and zero-config beyond a Redis client; NTP and leader mode are opt-in on top.

### Setup

```js
// src/lib/server/clock.js
import { redis } from './redis.js';
import { metrics } from './metrics.js';
import { createClusterClock, attachClusterClock } from 'svelte-adapter-uws-extensions/redis/clock';

export const clock = createClusterClock(redis, {
  metrics,
  onTrip: (ms) => console.error(`[clock] ${ms}ms off the cluster reference - check NTP on this host`)
});
// Optional platform convention (bus.wrap forwards it, like clockFence):
// attachClusterClock(platform, clock); // platform.clusterClock = { now, consistent, stamp, ready, tripped }
```

### The three readings

| Reading | What it is | Use it for |
|---|---|---|
| `clock.now()` | The robust wall estimate: the median of the available sources {local wall, Redis, NTP}, clamped so a returned value never regresses. One wrong source cannot swing the median when three vote. | Local timestamps that must be robust and never step backward. |
| `clock.consistent()` | The shared Redis server clock, clamped non-decreasing. Every instance's `consistent()` converges to the same reference within round-trip error. | Cross-instance lease/expiry/window math - the property a per-instance `now()` cannot give. |
| `clock.stamp()` | The event-timestamp authority. In leader mode only the leader assigns timestamps from its own clock; followers reproduce it through the shared reference (below). Without a leader: `consistent()`. | Ordering events published from many instances in one time domain. |

The first sample runs at construction - the automatic startup drift check: a local clock more than `warnMs` (default 100 ms) off the Redis reference fires `onWarn` immediately, past `tripMs` (default 500 ms) fires `onTrip` and flips `tripped()`. Until that sample has landed, `ready()` is `false` and all three readings are the local wall clock.

### When the server clock is set

Between samples, the Redis and NTP times run on the server's monotonic clock, which nobody can set. When the wall clock of a server jumps, for example because the time service corrects it:

| Reading | While NTP answers | Without NTP |
|---|---|---|
| `consistent()` | keeps the right time | keeps the right time |
| `now()`, and `stamp()` on the leader | keep the right time: Redis and NTP outvote the wall clock | go to the middle between the wall clock and Redis, so half of the jump shows |
| `stamp()` on a follower | follows the leader | follows the leader, after its next sample |

If the NTP read of a sample fails, the column "Without NTP" applies until a later sample reads it again.

Without NTP, `now()` and the leader's `stamp()` are half as wrong as the wall clock. When a clock that was ahead is put right, they stand still until the true time has caught up, because a reading never goes back. When it was behind, they are right at once. Configure [NTP](#ntp-third-source) if you use either of them.

On Linux the monotonic clock does not count the time a machine was suspended, so the readings are behind right after it wakes up. A reading that finds the two clocks 100 ms or more further apart than at the last sample starts a new sample at once. Once that sample has landed, the readings are right again. One jump starts one sample; if it fails, the next one comes after `intervalMs`.

`skew()`, `drift()`, `tripped()`, the callbacks and the gauges keep comparing the wall clock with Redis and NTP, so they report a wrong clock even while the readings are right.

### Leader-stamped timestamps

In clustered mode each instance's wall clock drifts independently, so "worker A stamped 12:00:00.001, worker B stamped 12:00:00.000, A's event was earlier" bugs are structural. With a leader handle, one instance owns the timestamp domain:

<!-- doc-code: ambient names="redis" -->
```js
import { createLeader } from 'svelte-adapter-uws-extensions/redis/leader';
import { createClusterClock } from 'svelte-adapter-uws-extensions/redis/clock';

const leader = createLeader(redis, { key: 'clock-leader' });
const clock = createClusterClock(redis, { leader });

const ts = clock.stamp(); // leader-authoritative epoch ms on every instance
```

The leader publishes its clock as an *offset relative to the shared Redis reference* (refreshed every sampling round, expiring after `leaderTtlMs`); a follower applies that offset to its own Redis time - both sides compensate their network skew independently and meet at the reference, so no per-stamp round trip exists. A follower whose cached offset goes stale falls back to `consistent()`; a (re)elected leader stamps from its own clock immediately.

### NTP third source

<!-- doc-code: ambient names="createClusterClock,redis" -->
```js
import { createNtpSource } from 'svelte-adapter-uws-extensions/redis/ntp-source';

const clock = createClusterClock(redis, {
  ntp: createNtpSource({ host: 'pool.ntp.org' })
});
```

Off by default. One IPv4 or IPv6 SNTP read per sampling round joins the median, so a lone wrong source - a stepped local clock, a drifting Redis host - is outvoted. A failed NTP read drops the source from the median until it reads again (stale offsets never keep voting) and surfaces via `onError`. Built on `node:dgram`: no new dependency.

The default transport accepts a reply only from the address and port the host resolved to, and only if it echoes the transmit timestamp this read sent; other datagrams are ignored and do not extend the timeout. An accepted reply that is not from a synchronized NTPv3 or NTPv4 server (leap indicator 0-2, stratum 1-15) fails the read.

With a custom `transport`, the reply it resolves with must carry request bytes 40-47 in bytes 24-31 (a real server echoes them; a canned reply must copy them), and the transport does its own peer filtering and timeout.

When two sources disagree by `driftThresholdMs` (default 100 ms) or more, `onDrift` fires with a structured `{ driftMs, sources }` event and the `platform_clock_drift_ms` gauge moves.

### Admission trip

A clock skewed past its trip threshold is about to mint stale leases and corrupted orderings. Wire it into [admission control](admission.md) so the machine stops admitting new work until the skew clears:

<!-- doc-code: ambient names="clock" -->
```js
// src/hooks.ws.js
import { createAdmissionControl } from 'svelte-adapter-uws-extensions/admission';

const admission = createAdmissionControl({
  classes: {
    critical: ['MEMORY'],
    upgrades: { clockTripped: true }
  },
  clock
});

let platform;

export function init(ctx) {
  platform = ctx.platform;
}

export function upgrade() {
  if (platform && !admission.shouldAccept('upgrades', platform)) return false;
  return {}; // an object accepts; returning nothing refuses
}
```

If your app had no `upgrade` hook before, adding one also means that your app has to [allow the topics clients subscribe to](../operations/authorization.md#client-subscriptions-behind-an-upgrade-hook).

Rejections count under `admission_rejected_total{reason="CLOCK_TRIPPED"}`. Any object with a `tripped(): boolean` surface satisfies the `clock` option.

### Options

| Option | Default | Description |
|---|---|---|
| `intervalMs` | `30000` | Background sampling cadence. |
| `samples` | `5` | Redis `TIME` reads per round, median-reduced to reject jitter. |
| `warnMs` / `tripMs` | `100` / `500` | Redis-skew thresholds for `onWarn` / `onTrip` and `tripped()`. |
| `driftThresholdMs` | `100` | Max pairwise source disagreement at or above which `onDrift` fires. |
| `immediate` | `true` | Take the startup sample at construction (the automatic drift check). |
| `ntp` | - | Optional third source from `createNtpSource`. |
| `leader` | - | Leader handle (`createLeader(...)` or any `{ isLeader() }`) enabling leader-stamped `stamp()`. `isLeader()` has to answer at once: a promise counts as no and is [logged once](../errors.md#extensions-err-clock-leader-promise). |
| `leaderKey` | `'clock:leader-offset'` | Key the leader publishes its offset under, **relative to the client's key prefix**. Pass the bare name; the prefix is applied for you, so two apps sharing one Redis cannot collide on this well-known key. |
| `legacyLeaderKeyFallback` | `false` | Read the **unprefixed** `leaderKey` when the prefixed one is empty, for one key lifetime during a rolling upgrade off a build that wrote it raw. Off by default, because the unprefixed key is exactly the shared name the prefixing escapes: a follower that reads it adopts whatever other app on the same Redis is publishing there. Enable it only while you know the Redis hosts this app alone. Left off, a follower ahead of its leader degrades to `consistent()` until the leader publishes. |
| `leaderTtlMs` | `intervalMs * 3` | Freshness bound for the published offset and a follower's cache. With a `leader` it has to be [longer than `intervalMs`](../factory-options.md#a-lifetime-and-its-heartbeat), or followers lose the offset between two samples. |
| `onSample` / `onWarn` / `onTrip` / `onDrift` / `onError` | - | Round callbacks; failures retain the last good state. |
| `breaker` / `metrics` | - | Redis samples and leader offsets keep updating while the circuit is open to avoid stale clock estimates. Only admitted calls report outcomes. Optional Prometheus registry. |

### API

| Method | Description |
|---|---|
| `now()` / `consistent()` / `stamp()` | The three readings above; each independently clamped non-decreasing. |
| `ready()` | `true` once the first successful sample landed. |
| `skew()` | Most recent signed Redis skew (ms), `null` before the first sample. |
| `tripped()` | `true` while the last sampled skew is at or past `tripMs`. |
| `drift()` | Most recent max pairwise source disagreement (ms). |
| `sample()` | Run one round now (returns the signed Redis skew, `null` on failure). |
| `stop()` | Stop the interval and await any in-flight round. Idempotent. |

### Metrics

| Metric | Description |
|---|---|
| `platform_clock_skew_ms` | Gauge of the signed skew against the Redis reference (shared with the clock-skew sampler; registry-deduplicated). |
| `platform_clock_drift_ms` | Gauge of the max pairwise disagreement between this instance's clock sources. High drift means at least one source is wrong. |

> The cluster clock and the clock-skew sampler can run side by side: the sampler stays the minimal observability tool (gauge, warn/trip alerts, the fence hysteresis `live.smooth` consumes); the clock is the time source. Determinism: every wall read goes through the runtime seam and both the mock Redis `TIME` and the NTP transport are injectable, so simulations reproduce or inject skew exactly.
