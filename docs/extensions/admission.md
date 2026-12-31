# Admission control

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Pressure-aware companion to the [circuit breaker](breaker.md). Where the breaker answers "is the backend up?", admission control answers "are we OK to take more work right now?" - using the adapter's `platform.pressure` signal (memory, protection capacity, host stalls/quota, publish rate, and subscriber ratio) to gate non-critical work before it ever reaches a backend.

Admission reads all seven `platform.pressure` reasons from `svelte-adapter-uws/observability`.

### Setup

```js
// src/lib/server/admission.js
import { createAdmissionControl, PRESSURE_REASONS } from 'svelte-adapter-uws-extensions/admission';

const ACTIVE_PRESSURE_REASONS = PRESSURE_REASONS.filter((reason) => reason !== 'NONE');

export const ac = createAdmissionControl({
  classes: {
    critical:   ['MEMORY'],                              // refuse only on memory pressure
    normal:     ['MEMORY', 'PUBLISH_RATE'],              // refuse on memory or publish rate
    background: ACTIVE_PRESSURE_REASONS                   // refuse on any active pressure
  }
});
```

### Usage

```js
// In a server endpoint or RPC handler:
import { ac } from '#lib/server/admission.js';

export async function POST({ platform, request }) {
  if (!ac.shouldAccept('background', platform)) {
    return new Response('busy', { status: 503 });
  }
  // ...proceed with the request...
}
```

Each class is independently configured. The adapter has already collapsed concurrent signals into a single most-urgent `reason` - this controller just maps the resolved reason to a per-class accept/reject decision. `PRESSURE_REASONS` is the frozen, least-to-most-severe contract shared by validation and the exported `PressureReason` type.

### Class rule shapes

A class rule is either an array of pressure reasons that should block this class, or a predicate function:

```js
const classes = {
  // Array form: block when reason is in this list
  critical: ['MEMORY'],

  // Predicate form: block when the predicate returns truthy
  streaming: (snapshot) => snapshot.subscriberRatio > 50
}
```

Predicates receive the full `PressureSnapshot` so they can apply custom thresholds (e.g. block above a specific publish-rate that's tighter than the adapter's). Array form is the simple-case shorthand and is what 90% of callers should use.

Valid reason strings: `'NONE'`, `'SUBSCRIBERS'`, `'PUBLISH_RATE'`, `'PSI'`, `'CPU_QUOTA'`, `'CAPACITY'`, `'MEMORY'`. Including `'NONE'` in a block list means "always block this class," which is occasionally useful for kill-switching a class without removing the wiring. For "any active pressure," use `PRESSURE_REASONS.filter((reason) => reason !== 'NONE')` so future call sites do not silently omit the host-pressure reasons.

### Options

| Option | Default | Description |
|---|---|---|
| `classes` | (required) | Map of class name to admission rule. Must define at least one class. |
| `metrics` | - | Prometheus metrics registry. |

### API

| Method | Description |
|---|---|
| `shouldAccept(className, platform)` | Returns `true` to admit, `false` to shed. Throws on unknown class name (typo defense) or missing `platform.pressure`. |

`shouldAccept` reads `platform.pressure` via a property access - no I/O, safe to call on every request hot path. The reason-precedence math (memory > publish rate > subscribers > none) lives in the adapter; this method only checks the resolved `reason` against the configured rule.

### Composition with the breaker

Admission control and the circuit breaker check independent signals. Use them together:

<!-- doc-code: ambient names="ac,replay" -->
```js
export async function POST({ platform, request }) {
  // Local pressure check first - cheaper, no Redis call.
  if (!ac.shouldAccept('normal', platform)) {
    return new Response('busy', { status: 503 });
  }
  const data = await request.json();
  // Then attempt the backend call. When the breaker is open,
  // replay.publish() resolves 'storage-rejected' instead of throwing.
  const result = await replay.publish(platform, 'chat', 'msg', data);
  if (result.outcome === 'storage-rejected') {
    return new Response('backend unavailable', { status: 503 });
  }
  if (result.outcome !== 'committed') {
    console.warn('Replay publish', result.outcome, result.phase, result.persisted);
    return new Response('publish not confirmed', { status: 500 });
  }
  return new Response(null, { status: 204 });
}
```

Only `storage-rejected` proves the write was not persisted and no live delivery was issued, so it is safe to answer `503` and let callers retry. Other non-committed outcomes (`indeterminate`, `fanout-failed`, `retention-failed`, `degraded`) mean the write may already have persisted or been delivered locally; do not retry them blindly or answer `503` as if nothing happened. See the [replay publish outcomes](../replay-publish-outcomes.md) table for the caller action on each outcome.

The two layers complement each other: admission control prevents new work from piling up under server-local pressure; the breaker prevents thundering-herd retries against a dead backend.

### Cluster-aware shedding (`clusterTopPublisher` rule)

`platform.pressure.topPublishers` is per-instance. In an N-instance cluster, a topic that's hot across every instance simultaneously looks the same locally as one that's only hot here - but it warrants a different response. The `clusterTopPublisher` rule consults a `createPublishRateAggregator` (`redis/publish-rate`) to shed at the cluster layer:

<!-- doc-code: fragment reason="Request-handler body: redis and platform come from setup; the early return rejects this request." -->
```js
import { createPublishRateAggregator } from 'svelte-adapter-uws-extensions/redis/publish-rate';
import { createAdmissionControl } from 'svelte-adapter-uws-extensions/admission';

const aggregator = createPublishRateAggregator(redis);
await aggregator.activate(platform);

export const ac = createAdmissionControl({
  aggregator,
  classes: {
    nonCritical: { clusterTopPublisher: { threshold: 5000 } }
  }
});

// In a request handler that publishes to a hot topic:
if (!ac.shouldAccept('nonCritical', platform, { topic: 'org:42:audit' })) {
  return new Response('busy', { status: 503 });
}
```

The built-in aggregator sums sampled rates and, for an instance that omits the topic, the smaller of that instance's total and its slowest listed rate; a cold topic is charged at most what the slowest listed topic published, so it is shed only when listed topics are near the threshold themselves. Legacy peers without a total fail closed for topics they omit until upgraded. Bounds use only the current local sample and non-stale remote samples, so this remains sampled load shedding, not a distributed quota or a guarantee during delivery gaps. Reads use memory only; cached topic entries are limited to the bounded sample, so unknown-topic lookups cannot grow it. Custom aggregators still supply their own `rateOf(topic)` and must return conservative enforcement values. Rejected admissions surface in `admission_rejected_total{class, reason="CLUSTER_TOP_PUBLISHER"}`. See [Cluster publish-rate aggregator](publish-rate.md) for setup.

### Two-tier admission (handshake + message)

The adapter checks `websocket.upgradeAdmission` before accepting a WebSocket
upgrade. In a test harness pass `upgradeAdmission` to `createTestServer`.
Use an independent check for messages on an established connection.

| Layer | Where | Sheds | Configured via |
|---|---|---|---|
| Handshake | Adapter, before `res.upgrade()` | Concurrent in-flight upgrades and per-tick handshake budget | `websocket.upgradeAdmission` on the adapter |
| Message / RPC | Extensions, in your handler | Per-class load-shedding against `platform.pressure` | `createAdmissionControl({ classes })` plus a `shouldAccept(...)` check |

In SvelteKit 3, configure the production handshake limits in the existing
`sveltekit(...)` call. Keep `uws()` in the Vite plugin list so the build
includes your WebSocket hooks. The [quick start](../../README.md#quick-start)
shows the `#lib/*` import map and the SvelteKit 2 alternative.

```js
// vite.config.js
import adapter from 'svelte-adapter-uws';
import { sveltekit } from '@sveltejs/kit/vite';
import uws from 'svelte-adapter-uws/vite';

export default {
  plugins: [
    sveltekit({
      adapter: adapter({
        websocket: {
          upgradeAdmission: { maxConcurrent: 200, perTickBudget: 50 }
        }
      })
    }),
    uws()
  ]
};
```

```js
// src/hooks.ws.js
import { ac } from '#lib/server/admission.js';

export function message(ws, { data, platform }) {
  if (!ac.shouldAccept('background', platform)) {
    ws.send(JSON.stringify({ error: 'overloaded' }));
    return;
  }
  // ...handle the message...
}
```

Connections that make it past the handshake are not exempt from message-tier shedding, and message-tier shedding cannot rescue a connection that lost the handshake race - the layers compose without overlap. See the adapter's [Layered admission](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/docs/adapter-options.md#layered-admission-upgrade-path--message-path) section for the handshake-tier reference.
