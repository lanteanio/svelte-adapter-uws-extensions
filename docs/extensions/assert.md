# Production assertions

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Critical invariants across the extensions are checked at runtime via a tiered assertion helper that mirrors the adapter's shape. Three helpers - `assert(cond, category, context)`, `fatal(cond, category, context)`, and `devAssert(cond, message, context)` - live in `shared/assert.js`. `assert` fires at a handful of invariant sites: the lock heartbeat-vs-signal-aborted invariant, publish-rate echo suppression, the pub/sub relay batch count, the registry's pending-request entry shape and its session-shadow consistency. Malformed input from a shared transport is not an invariant of this package and is never asserted: the pub/sub and sharded buses drop a relay envelope that fails validation and count it in their parse-error metric when `metrics` is configured.

### How violations surface

| Mode | `assert` behavior (SOFT) | `fatal` behavior (HARD) | `devAssert` behavior |
|---|---|---|---|
| **Production** (`NODE_ENV === 'production'`) | counter++, package-attributed diagnostic with `severity=warn`, **does NOT throw** - a thrown exception inside a Redis pubsub callback or a publish hot-path microtask could leave a half-applied transaction or a corrupted local index | counter++, package-attributed diagnostic with `severity=fatal`, then a **deferred `process.exit(78)`** scheduled after the current callback frame unwinds (never a synchronous exit inside a callback) | full no-op |
| **Test** (`process.env.VITEST` or `NODE_ENV === 'test'`) | counter++, log, and throws so vitest surfaces the failure as a test error | counter++, log, and throws (the deferred exit is suppressed so the runner is not killed) | log, then throws |
| **Development** (otherwise) | counter++, log, no throw | counter++, log, then deferred `process.exit(78)` | log, then throws |

`devAssert` is for DX-shape checks that should stop a development run or a test; like the adapter's, it is a no-op in production and throws everywhere else, and the Error's `context` is the context with internal keys stripped. `assert` is for invariants whose violation indicates corrupted-but-recoverable internal state; `fatal` is the hard tier for genuinely unrecoverable state, where continuing would propagate the corruption (it terminates the worker with exit code 78 so a supervisor can restart it from a clean slate). The deferred exit is injectable via `setFatalSink` / `resetFatalSink` so a simulation harness can capture fatals instead of exiting. The DX framing matches the adapter's: hard assertions never fire on healthy code; if they fire, something is genuinely wrong.

All three helpers emit the ecosystem grammar the adapter prints, byte for byte:
`[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.assertion event=invariant.violated severity=...] <category> {json}`.
Collectors should use `parseDiagnostic()` from
`svelte-adapter-uws/observability`; it parses these canonical lines and still
recognizes the former `[extensions/*]`, `[redis/*]`, and `[postgres/*]`
families during the 0.6 compatibility window.

Diagnostic `message` text is fixed package-owned English. Redis groups,
Postgres channels, error details, and other external values remain in
structured `attributes` under stable `event` identities. The physical
console line uses visible ASCII escapes for controls, bidirectional formatting
characters, and non-ASCII text; parsing restores the exact attribute values.
HTML dashboards must escape each decoded value and wrap it in
`<bdi dir="auto">` before display.

### Operational event sink

Every operational failure this package reports - connection and subscriber,
clock, leader, replay-storage, rate-limit, task-sweep, task-listener, bound and
metrics failures - is emitted through the process-wide operational event sink that
`svelte-adapter-uws/observability` owns. Configure it once, from the adapter's
entry point; every record this package emits arrives there, alongside the
adapter's and `svelte-realtime`'s. Without a sink, events are canonical
one-line JSON console diagnostics:

```js
import { setOperationalEventSink } from 'svelte-adapter-uws/observability';

const restore = setOperationalEventSink((record) => {
  logger[record.severity]({ operationalEvent: record });
});
```

Optional feature callbacks such as `onError` still run, but no longer
determine whether the framework-owned root-cause event exists. A throwing or rejecting custom
sink falls back to console so it cannot erase the original failure. The
returned disposer unregisters only its own installation: nested registrations
resume the newest sink that is still active, and disposing an older
registration out of order can never resurrect it later.

Assertion violations
(`event=invariant.violated`) are the exception: as in the adapter, they are
written straight to the console with `console.error` and never reach an
installed sink. The three one-shot configuration advisories and the
diagnostic pipeline's own last-resort lines are console-only too.

A caught error is reported with its own text, connection-string passwords removed.
Where a backend error repeats what was sent or received - an unknown
command's arguments, or a reply ioredis could not match to a command - that
part is cut, as is a channel or key built from a topic or a client identity
where the reporting code knows it. A custom NOTIFY parser's error is reported
by name and code only, since its text can quote the payload. What an application callback
throws is reported as the application wrote it.

Every failure event
this package can emit is indexed in the [error reference](../errors.md)
with its cause, consequence, recovery, and next action, and `npm run check`
fails on a console failure line that is neither indexed nor recorded as a
deliberate exception.

### Wiring the metric

```js
import { createMetrics } from 'svelte-adapter-uws-extensions/prometheus';
import { wireAssertionMetrics } from 'svelte-adapter-uws-extensions/prometheus';

const metrics = createMetrics();
wireAssertionMetrics(metrics);
```

After wiring, every `assert` violation increments `extensions_assertion_violations_total{category,severity="soft"}` and every `fatal` violation increments `extensions_assertion_violations_total{category,severity="fatal"}`. The label cardinality is bounded by the number of distinct categories declared in the source (times the two severities) - not user-input-driven.

If a counter goes non-zero in production: file an issue with the category name, the log entries, and a description of the workload. The category names follow the convention `<module>.<invariant>` (e.g. `registry.session-shadow.consistency`, `lock.heartbeat.signal-aborted-iff-lost`).

### Reading counters in process

`getAssertionCounters()` from `shared/assert.js` returns the live counter Map. Mirrors the adapter's `platform.assertions` shape - the Map is the live state, not a snapshot, so consumers holding the reference see updates automatically.

```js
import { getAssertionCounters } from 'svelte-adapter-uws-extensions/assert';

if (getAssertionCounters().size > 0) {
  console.warn('extensions: invariant violations detected', getAssertionCounters());
}
```
