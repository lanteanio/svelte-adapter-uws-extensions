# Task runner

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Wraps an effectful operation in a state machine that survives process crashes and naturally fans across cluster instances. Use it for background work that needs durable retry and result tracking: charging a customer, sending a transactional email, posting to a webhook, or kicking off a long-running pipeline. Handler execution is at least once after a lease expires, so externally visible effects must be idempotent or fenced.

Uses the PostgreSQL baseline in the [supported subpath matrix](../postgres-support.md#postgresql-support). Run the version preflight and await schema readiness before starting task workers.

**Task names must match `/^[a-zA-Z][a-zA-Z0-9_-]*$/`** - start with a letter, then letters/digits/underscores/hyphens. Names starting with `_` or a digit are rejected at `register()` time. Trips test fixtures most often (`__noop` -> `noop`).

> **Authorization:** `run(taskName, args)` executes the registered handler with whatever args the caller passes. If your message handler forwards a wire payload straight to `run(...)` without validating that the caller is allowed to invoke this task and own the inputs, an attacker can drive arbitrary registered tasks with arbitrary inputs - charge an account they don't own, send a webhook on someone else's behalf. The handler is server-trusted; the args are not. Validate at the handler boundary, treat args server-side as untrusted input. See [Authorize every extension call](../operations/authorization.md).

Three guarantees:

- **Caller-retry idempotency.** Pair the runner with the idempotency store via the `idempotency` option. For `run()`, repeating the same task name and `idempotencyKey` within the store TTL returns the cached result. `enqueue()` does not use this result cache.
  Include trusted tenant and user identifiers in the key when sharing a store. The cache matches on task name and key alone. Erasure metadata does not partition cache hits.
  With a cache slot the runner saves the task and a retry receipt together before starting the handler. A lost task commit reply leaves that receipt intact. Retry with the same key after a backoff to read the committed result. See [retry receipts](#retry-receipts) for ownership, cache failures and retention.
- **Worker-crash recovery.** Every attempt holds a fence UUID and a `fence_expires_at` timestamp. The conditional commit `UPDATE ... WHERE fence = $current_fence` is atomic, so a stuck attempt that comes back from the dead cannot overwrite a completed attempt's result. A periodic recovery sweep reclaims rows whose fence has expired and re-drives the handler on a live instance where that name is registered.
- **External-service idempotency.** The `idempotencyKey` is forwarded to the handler, where you pass it on to Stripe / SendGrid / S3 so the side-effect target de-duplicates retries too.

**Guarantee:** exactly one fenced attempt can commit the canonical task result;
expired attempts are reclaimed and retried. **Requires:** the handler observes its
abort signal, and every external effect uses the stable `idempotencyKey` or an
equivalent downstream fence. An expired or paused handler may overlap its
successor, so handler execution itself is not exactly once. **Verified:** run
`npm exec vitest -- run test/postgres/tasks.test.js
test/postgres/tasks-fence-lost.test.js`; the reclaim and stale-commit cases bind
the result-state guarantee, not downstream effect uniqueness.

### Retry receipts

A receipt points to a task in the same PostgreSQL database. All runners for a key must share the task table and the cache. Use a distinct key prefix for independent deployments, including on separate clusters with identical database and table names or Redis prefixes. The runner distinguishes PostgreSQL caches by database and table identity (including the table OID), and Redis caches by logical database and full key. Recreating a cache table changes its identity. Drain outstanding retries before replacing it or changing prefixes.

The receipt also matches the extracted tenant and user. Switching from `forgetUserId` to `forgetIdentity` with the same user and a null tenant keeps the same reservation. Existing rows keep their original erasure metadata. During an upgrade, stop older runners before admitting new work. A live receipt without a cache namespace blocks a cache miss with `TaskInFlightError` until the task expires or is erased. Its result cannot safely be attributed to a cache.

The supplied stores verify ownership before dispatch, including through wrappers forwarding `acquire` for the same key and returning only `acquired`, `commit` and `abort`. A superseded caller gets `TaskInFlightError` even if another runner already finished. With separate services the check is a snapshot. A lease can still be revoked after the check. Custom stores that implement only the public slot methods supply no owner check or namespace. Give them disjoint keys and ensure they return a current lease. Keep external effects idempotent.

- **Shared PostgreSQL pool.** The reservation locks the pending cache row. Publication deletes the receipt in the cache write statement. If deletion is refused or silently skipped, the runner tries to expire the receipt atomically. Purge and TTL expiry then take effect even with the reply outstanding. If PostgreSQL refuses both operations, `operation: "release"` warns that a retained result may outlive invalidation. Restore receipt permissions and erase both stores before reusing the key.
- **Redis or a separate pool.** Before publishing, the runner marks the receipt in PostgreSQL. Cache misses during publication get `TaskInFlightError`. After a lost write reply the runner makes one owner-token check, even if the write opened the cache breaker. A confirmed write releases the receipt. An inconclusive reply (`operation: "confirm"`), a crash during publication or a failed release leaves misses blocked until task erasure or `rowTtl` expiry. A missing cache entry alone cannot distinguish a rejected write from a purged result.
- **Rejected write.** If the cache refuses a result, for example because of a size limit, `run()` still returns the committed result and reports `EXTENSIONS-ERR-POSTGRES-TASKS-RESULT-CACHE`. After the lease expires, a matching retry can recover a retained result until `rowTtl` from commit. Purging just the cache does not erase this fallback. Use `createForgetStore({ tasks, idempotency }).purgeUser(tenantId, userId)` to erase both stores. With `forgetUserId`, a tenant-specific purge also clears the paired store's untenanted slots for that globally unique user. Use `forgetIdentity` for tenant-local ids. The task count includes retained receipts.

Separate breakers account for cache ownership reads and task SQL independently. If both stores use one breaker, the task insert decides the outcome of an acquired slot. Successful cache acquisition and abort cannot reset consecutive insert failures.

### Setup

```js
// src/lib/server/tasks.js
import { pg } from './pg.js';
import { idempotency } from './idempotency.js';
import { createTaskRunner } from 'svelte-adapter-uws-extensions/postgres/tasks';

export const tasks = createTaskRunner(pg, {
  idempotency,           // optional but recommended
  fenceTtl: 60,          // seconds; per-attempt fence lifetime
  recoveryInterval: 30000,
  cleanupInterval: 3600000,
  rowTtl: 7 * 24 * 3600  // keep terminal rows for 7 days
});

tasks.register('charge-customer', async ({ input, idempotencyKey, requestId, traceContext, signal }) => {
  log.info({ requestId, traceContext, customerId: input.customerId }, 'charging customer');
  return await stripe.paymentIntents.create(
    { amount: input.amount, customer: input.customerId },
    { idempotencyKey, signal }
  );
}, {
  retry: {
    maxAttempts: 5,
    backoff: (attempt) => Math.min(1000 * 2 ** (attempt - 1), 60000),
    on: (err) => err.type === 'StripeAPIError'
  }
});
```

### Usage

The `idempotencyKey` must be unique per payment and stable across retries of that payment. Here it comes from the order, which the checkout form names in a hidden `orderId` field:

```js
// src/routes/checkout/+page.server.js
import { fail } from '@sveltejs/kit';
import { getOrder } from '#lib/server/orders.js';
import { tasks } from '#lib/server/tasks.js';

export const actions = {
  pay: async ({ request, locals, platform }) => {
    const orderId = (await request.formData()).get('orderId');
    // Returns the order only if it belongs to this user.
    const order = orderId && await getOrder(orderId, locals.user.id);
    if (!order) return fail(400, { message: 'Unknown order' });

    const result = await tasks.run('charge-customer', {
      input: { amount: order.amount, customerId: locals.user.stripeCustomerId },
      idempotencyKey: `charge:${locals.user.id}:${order.id}`,
      platform   // captures requestId + live trace context onto the durable row
    });
    return { success: true, paymentIntentId: result.id };
  }
};
```

The amount is read from the order, not from the form. Do not build the key from a request header: a form post sends no custom headers, so every payment of a user would get the same key and return the first payment's result.

Pass `platform` (the SvelteKit `event.platform`) to capture the
originating request id and live W3C trace context automatically. They land on the durable task row and surface as `ctx.requestId` and
`ctx.traceContext` in every handler attempt, including dispatch and
recovery on another instance. Override explicitly via `requestId` or
`traceContext`; explicit `traceContext: null` suppresses Platform
fallback. Configure a default `platform` on `createTaskRunner` when
background dispatch/recovery should start structural consumer operations.
Attempts without a valid stored parent start in a cleared context, so their
consumer operation and nested work never inherit the worker timer's context.

### Schema

Automatic migration creates the base table below and its versioned constraints/indexes. Use `migrate()` for the complete schema when managing DDL separately:

```sql
CREATE TABLE IF NOT EXISTS svti_tasks (
  svti_tasks_id        UUID         PRIMARY KEY,
  name                 TEXT         NOT NULL,
  input                JSONB,
  svti_idempotency_key TEXT,
  user_id              TEXT,                    -- application erasure identity, or null
  request_id           TEXT,                    -- originating platform.requestId, or null
  traceparent          TEXT,                    -- validated W3C context, or null
  tracestate           TEXT,
  status               TEXT         NOT NULL,  -- 'pending' | 'running' | 'committed' | 'failed'
  result               JSONB,
  error                JSONB,
  fence                UUID         NOT NULL,
  fence_expires_at     TIMESTAMPTZ  NOT NULL,
  attempts             INT          NOT NULL DEFAULT 1,
  created_at           TIMESTAMPTZ  NOT NULL DEFAULT now(),
  updated_at           TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_svti_tasks_running_fence
    ON svti_tasks (fence_expires_at) WHERE status = 'running';
CREATE INDEX IF NOT EXISTS idx_svti_tasks_terminal_updated
    ON svti_tasks (updated_at) WHERE status IN ('committed', 'failed');
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_svti_tasks_pending_age
    ON svti_tasks (created_at) WHERE status = 'pending';
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_svti_tasks_list_recent
    ON svti_tasks (created_at NULLS FIRST);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_svti_tasks_list_named
    ON svti_tasks (hashtext(name), created_at);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_svti_tasks_list_failed
    ON svti_tasks (created_at) WHERE status = 'failed';
```

With `autoMigrate: false`, run `migrate(client, { store: 'tasks' })` with the deployment role before deploying. It adds the nullable trace and erasure columns, the user index, and the versioned CHECK constraints and indexes that `ready()` requires; the nullable columns alone do not pass readiness. `postgresMigrations({ store: 'tasks' })` lists the exact SQL; see [schema transitions and readiness](../postgres-support.md#schema-transitions-and-readiness). Old rows retain null trace context and erasure identity; backfill `user_id` from trusted application identity when historical task erasure is required. The [pending queue limits](../../MIGRATION.md#postgresql-task-enqueue-capacity) cover global and trusted identity counts, retained bytes, and capacity refusals.

### Options

| Option | Default | Description |
|---|---|---|
| `table` | `'svti_tasks'` | Table name |
| `idempotency` | - | An idempotency store ([above](idempotency.md)). Caches `run()` results per task name and `idempotencyKey`; `enqueue()` does not consult it. |
| `fenceTtl` | `60` | Per-attempt fence lifetime in seconds. Heartbeat extends it while the handler runs. |
| `heartbeatInterval` | `fenceTtl * 1000 / 3` | Positive integer ms below the fence lifetime; zero uses the default, slow renewals coalesce and a missed confidence deadline aborts the handler |
| `recoveryInterval` | `30000` | ms between recovery sweeps. 0 disables. |
| `recoveryBatchSize` | `10` | Max rows reclaimed per sweep |
| `dispatchInterval` | `5000` | ms between dispatch sweeps that claim `enqueue`d pending rows. 0 disables. |
| `dispatchBatchSize` | `10` | Max pending rows claimed per dispatch sweep |
| `awaitPollInterval` | `500` | ms between row reads while `await()` waits |
| `awaitTimeout` | `60000` | ms after which `await()` rejects if the task is still not terminal. 0 = no timeout. |
| `cleanupInterval` | `3600000` | Maximum jitter delay between bounded cleanup passes in ms. 0 disables; [retention limits](../postgres-retention.md). |
| `rowTtl` | `604800` (7 days) | Seconds to keep terminal rows before deletion |
| `autoMigrate` | `true` | Apply the versioned schema migrations automatically; `false` only validates an externally migrated schema on `ready()` ([readiness](../postgres-support.md#schema-transitions-and-readiness)). Migration is kicked off at construction; `await tasks.ready()` to block until it lands. |
| `serializeErrorCause` | `false` | Persist `error.cause` alongside name/message/stack/code on a failed task. Off by default: handlers routinely attach config-bearing causes (a connection error carries its DSN) and the stored row is re-served by `await()`, `list({ includeStack: true })`, and `onStateChange` when `includeStack: true` is set. |
| `includeStack` | `false` | Include the stored `stack` (and any saved `cause`) on failed `onStateChange` events instead of the default safe summary. Does not change `list()`, which takes its own `{ includeStack: true }`. |
| `maxPayloadBytes` | `262144` (256KB) | Byte ceiling on an encoded task `input` and `result`, and the point at which a persisted error is truncated to fit. Minimum 80 bytes, so a failed row can retain a valid terminal error shape. Worth setting deliberately, because the two sides fail differently - see below. |
| `onStateChange` | - | Local-worker callback fired AFTER each state-machine transition commits. See [Live observation](#live-observation) below. |
| `platform` | - | Default structural Platform request/tracing surface for background dispatch and recovery. Per-call `platform` wins. |
| `breaker` | - | Circuit breaker. While it is open, calls reject and the dispatch and recovery sweeps wait. The first sweep after `resetTimeout` [probes it](breaker.md#how-extensions-use-it) |
| `metrics` | - | Prometheus registry for the [task counters](../reference/metrics.md#metrics-reference) |

**On `maxPayloadBytes`.** The input and result sides of the bound fail in different places, and only one of them is free:

- An oversized **input** is refused by `enqueue` / `run` before a row exists. Nothing has happened yet; the caller gets an error and can retry smaller.
- An oversized **result** is **terminal and not retried**. The result is
  deterministic, so a retry would produce the same bytes and the recovery sweep
  would hand the handler back to a worker once per fence expiry forever. By the
  time the cap is met the handler has already run and its side effects have
  landed, so the task reports failure for work that actually happened.

That asymmetry is why the default is a starting point rather than a setting to leave alone. A task that returns a report, an export, or a batch of rows can sit under 256KB on an ordinary run and pass it on a large one - the failure arrives in production, on the big customer, after the work is done. Either raise the bound to cover the largest result the task can produce, or return a **reference** (an object-store key, a row id) and keep the bytes out of the task row. The refusal message names the option so the lever is findable from the error alone. Values below 80 bytes are rejected: no smaller ceiling can retain the required `name` / `message` fields on a terminal error row.

PostgreSQL preserves NUL and unpaired surrogates in task inputs and results
using the [stored JSON format](../../MIGRATION.md#postgresql-json-values).
The byte limit and enqueue receipts use the original JSON. In displayed
error names, messages and stacks, each such character becomes U+FFFD after
truncation. The runner stores affected `code` and `cause` fields separately
so `error->>'message'` stays searchable. Worker retry predicates still see
the original characters.

If the outcome write throws or an update is suppressed, the runner reports
[`postgres.tasks.outcome.failed`](../errors.md#extensions-err-postgres-tasks-outcome)
once per task name until a terminal write succeeds for that name. The report
contains the task name and SQLSTATE when available. Check the row before
retrying. A running row can be reclaimed after fence expiry even if the
handler already completed its work.

Application triggers and row policies must allow terminal updates with
wrapped results. If an update affects zero rows and the same fence still
owns the running row, the report sets `suppressed: true` and `run()`
rejects with `err.code === 'TASK_OUTCOME_NOT_RECORDED'`. Check for a
`BEFORE UPDATE` trigger returning `NULL` or a policy filtering the row.
A changed fence still directs the caller to the winning worker's outcome.

### Live observation

The runner owns every state-machine transition; expose what it knows via the `onStateChange` callback or read directly with `list()` / `counts()`. Both work without standing up `postgres/notify`.

```js
// src/lib/server/tasks.js
import { pg } from './pg.js';
import { metrics } from './metrics.js';
import { createTaskRunner } from 'svelte-adapter-uws-extensions/postgres/tasks';

const transitions = metrics.counter('tasks_transitions_total', 'Task state transitions', ['name', 'status']);
let realtime;

export function publishTasksTo(platform) {
  realtime = platform;
}

export const tasks = createTaskRunner(pg, {
  onStateChange(event) {
    // event.{ taskId, name, oldStatus, newStatus, attempt, requestId, traceContext, result?, error? }
    transitions.inc({ name: event.name, status: event.newStatus });
    if (event.newStatus === 'committed') {
      realtime?.publish(`task:${event.taskId}`, 'committed', { result: event.result }, { seq: false });
    }
  }
});
```

The callback fires on the worker that ran the transition. Give it the [bus-wrapped platform](pubsub.md) so that subscribers on every instance receive the event:

```js
// src/hooks.ws.js
import { bus } from '#lib/server/bus.js';
import { publishTasksTo, tasks } from '#lib/server/tasks.js';

export async function init({ platform }) {
  await bus.activate(platform);
  publishTasksTo(bus.wrap(platform));
  await tasks.ready();
}
```

A dashboard or admin endpoint can poll instead:

<!-- doc-code: ambient names="tasks" -->
```js
// On each dashboard tick, use the query for the active view.
const recent = await tasks.list({ limit: 30 });
const charges = await tasks.list({ name: 'charge-customer' });
const running = await tasks.list({ status: 'running' });
const failures = await tasks.list({ status: 'failed' });

// Refresh totals less often than recent rows.
const summary = await tasks.counts({ name: 'charge-customer' });
// summary = { pending, running, committed, failed, total }
```

`list()` returns the newest rows first by `createdAt`, including `input` and
`result`. Rows created at the same instant have no guaranteed order. Name
and status filters apply together before `limit` (default 50, maximum 1000)
and `offset`. Large offsets still require walking past earlier matches.

The first page is read from an index without a filter, with a name and with
the status `pending` or `failed`. With the status `running` it reads all
running rows from their index and sorts them. The name index stores a hash,
because an index entry has a size limit and a task name has none.

`counts()` reads every retained row, or every matching row when given a
name. Poll totals less often than the first page, or update local counters
from `onStateChange` and reconcile them periodically with the database.

Transitions fired:

- `null -> pending` - `enqueue()` inserts the row.
- `null -> running` - `run()` inserts the first attempt directly.
- `pending -> running` - the dispatch sweep claims the row.
- `running -> pending` - shutdown or a circuit breaker opening during dispatch returns an unstarted claim and restores its previous attempt count.
- `running -> running` - retry rearm or a recovery sweep increments `attempt`. When the runner returns an unstarted recovery or retry attempt, the count goes back down and the fence expires immediately.
- `running -> committed` - handler succeeded. `event.result` carries the value.
- `running -> failed` - handler errored past `retry.maxAttempts`. `event.error` (like `tasks.list()`) carries the summary `{ name, message, code?, truncated?, unserialisable? }` (string or finite numeric `code`, no `stack` or `cause`) by default; pass `includeStack: true` to `createTaskRunner` (for `onStateChange`) or `tasks.list({ includeStack: true })` to include the stored `stack` and any saved `cause`.

Errors thrown from the callback (sync or via promise rejection) are caught and `console.warn`ed; they do NOT roll back the state machine. Listeners run on the same tick as the SQL commit but are awaited fire-and-forget; the runner never blocks on them.

The callback itself does not run on other instances. Use `postgres/notify` if every instance needs to react.

### Operator force-takeover

<!-- doc-code: ambient names="taskId,tasks" -->
```js
// Drain this instance: kick its in-flight tasks off so the recovery sweep
// on a healthy instance picks them up faster than waiting for the
// fence_expires_at deadline.
const took = await tasks.takeover(taskId);
// took === true if a row was running and got taken over.
```

`takeover(taskId)` replaces the fence in the task row and expires it. The old attempt can no longer renew, retry, commit or fail the task, and its next heartbeat aborts the handler's `signal` (within `heartbeatInterval`, 20 s by default). The next recovery sweep of a live instance runs the task again. That can happen before the old handler has stopped, so side effects need the same care as after any expired fence. A `run()` that still waits for the old attempt returns what the successor stores, or rejects with `TASK_FENCE_LOST` after `awaitTimeout`.

### Per-handler retry config

Retry is declared at registration so the policy travels with the handler, not with each call site:

<!-- doc-code: ambient names="PermanentError,handler,tasks" -->
```js
tasks.register('flaky-webhook', handler, {
  retry: {
    maxAttempts: 5,
    backoff: (attempt, err) => Math.min(1000 * 2 ** (attempt - 1), 60000),
    on: (err) => !(err instanceof PermanentError)
  }
});
```

Default is no retry on handler-thrown errors - safe for non-idempotent tasks. Stuck recovery (fence-expired-while-running) is always on; it is not the same thing as retry-on-failure.

### Handler context

<!-- doc-code: ambient names="context" -->
```ts
import type { TaskHandlerContext } from 'svelte-adapter-uws-extensions/postgres/tasks';
declare const context: TaskHandlerContext<{ userId: string }>;
context.input;           // typed input passed to run()
context.idempotencyKey;  // string | undefined; forward to external services
context.requestId;       // string | null; originating request correlation
context.traceContext;    // TraceContext | null; restored for this attempt
context.fence;           // string; this attempt's fence UUID
context.signal;          // AbortSignal; aborts when the fence is lost
context.attempt;         // number; 1-based attempt counter
```

The `signal` fires when the heartbeat detects another worker has reclaimed the row (your fence_expires_at passed and the recovery sweep took over). Pass it to `fetch`, Stripe, anything that supports cancellation - the handler should bail gracefully when it fires rather than racing the new owner.

### Errors

`enqueue()` and `enqueueOnce()` reject with `TaskEnqueueCapacityError` (`TASK_ENQUEUE_CAPACITY`) when a new task would exceed a pending count or byte limit. Check `error.limit` and `pendingStats()` before retrying. The rejected submission creates no task or receipt. You can still recover an existing matching receipt with `enqueueOnce()`.

`run()` throws five error shapes:

- `UnknownTaskError` - no handler registered for that name in this process. Dispatch and recovery skip unknown names before claiming because the handler may live on a different deployment.
- `TaskInFlightError` - The cache slot is pending, the caller lost the slot, or another runner is executing the task or publishing its result. Retry after a backoff or return HTTP 409 to the caller.
- `TaskFenceLostError` (`err.code === 'TASK_FENCE_LOST'`) - this worker's fence was superseded by another worker before it could record its outcome, and the canonical result did not become terminal within `awaitTimeout`. `run()` reports the durable outcome the winning worker commits, never this worker's stale local attempt; if that outcome is not yet available it throws this rather than the local value (which the idempotency store would otherwise cache). Retry, or `await(taskId)`, to read the canonical result once it lands. On a lost fence `run()` polls the durable row up to `awaitTimeout` (default 60s) - the same bound as `await()`; `awaitTimeout: 0` polls until the winning worker's outcome lands rather than giving up. `run()` throws the same error without that wait when the worker could not renew its fence in time, for example while PostgreSQL stalled. The task has not failed then, recovery runs it again once the fence expires, and `err.cause` holds the handler's error or the reason for the abort.
- An `Error` with `err.code === 'TASK_NOT_FOUND'`, `err.taskId` and `err.taskName` - the row was deleted while the task ran, for example because `purgeUser()` erased its user. The outcome is discarded and nothing reaches the idempotency store. Do not call `run()` again: the handler may have done its work already, and a second run would store data of the erased user.
- The handler's own thrown error, after retries are exhausted. Errors are serialised to `{name, message, stack, code, cause}` for the failed-row record and reconstructed as a plain `Error` if a sibling caller reads the row.

### Async path: `enqueue` + `await`

`run()` blocks the calling process until the handler finishes. Use these methods to submit work and collect the result separately.

- **`enqueue(name, opts)`** - inserts a fresh pending row and resolves after insertion with its new `taskId`. Reusing `idempotencyKey` still creates another task, even with an idempotency store configured: the key is persisted and forwarded to the handler for downstream deduplication only. A dispatch sweep runs each row independently. Keep the returned task ID to inspect or await that submission; a lost insert reply leaves its outcome unknown, so blindly retrying can duplicate work.
- **`enqueueOnce(name, { tenantId, idempotencyKey, input?, dedupTtlMs?, ... })`** - inserts at most one pending task per tenant, task name and key while its receipt is live, and resolves `{ taskId, dedupExpiresAt }`.
- **Retries.** A retry with the same input bytes returns the original receipt; different input rejects with `TaskEnqueueConflictError` (`TASK_ENQUEUE_CONFLICT`); a lost reply the primary cannot settle rejects with `TaskEnqueueOutcomeUnknownError` (`TASK_ENQUEUE_OUTCOME_UNKNOWN`), after which you retry the same submission. Both errors carry `tenantId`, `taskName` and `idempotencyKey`, never a task id.
- **Receipts.** `dedupTtlMs` defaults to 24 hours, at most 30 days, fixed at first insertion. `lookupEnqueueReceipt(name, { tenantId, idempotencyKey })` reads the live receipt or null. Pass `tenantId` from trusted server context, never from the request ([durable enqueue receipts](../durable-enqueue-receipts.md)).
- **`await(taskId, opts?)`** - block until the task reaches a terminal status. Returns the committed result, throws the stored error, or rejects with a timeout if the task is still pending/running past `awaitTimeout`. A read that a full client refuses (`PG_CAPACITY_EXCEEDED`) does not end the wait; if the client stays full, the timeout error carries that refusal as its `cause`.

```js
import { tasks } from '#lib/server/tasks.js';

// Submit a job that will be processed elsewhere
const taskId = await tasks.enqueue('send-welcome-email', {
  input: { userId: locals.user.id },
  idempotencyKey: `welcome-${locals.user.id}` // forwarded to the handler; enqueue does not deduplicate
});

// Optionally block on completion (or fire-and-forget by skipping this)
const result = await tasks.await(taskId, { timeout: 30000 });
```

Use cases:

- **HTTP handler returns 202 quickly**: `enqueue` and respond with the `taskId`. The client polls a status endpoint that reads the row.
- **Cross-instance work distribution**: enqueue from a web tier; a worker tier with the handlers registered picks the row up via dispatch.
- **Decoupling submission from result**: dispatch and recovery select only locally registered names before applying the batch limit. Unsupported rows keep their status, fence and attempt count, so a missing handler cannot repeatedly consume another worker's recovery slots.

The dispatch loop runs every `dispatchInterval` ms (default 5000) and claims up to `dispatchBatchSize` pending rows per sweep via `FOR UPDATE SKIP LOCKED`, taking the oldest row of each tenant scope before a second row of any scope, so one tenant's backlog does not delay the others ([fair dispatch](../task-workers.md#fair-dispatch-across-tenants)). Set `dispatchInterval: 0` to disable dispatch entirely (use only `run()` paths). Neither sweep queries for work when this runner has no registered handlers. Inspect stranded work with `list({ name, status: 'pending' })` or `list({ name, status: 'running' })` and `counts({ name })`; an expired `fenceExpiresAt` distinguishes abandoned running attempts. Restore or register the intended handler under its persisted name on a compatible worker to resume those same task IDs on the next sweep, without re-enqueueing or changing their input. A permanently removed handler requires an explicit operator retention decision; unrelated workers do not fail its rows.

`await` polls the task row every `awaitPollInterval` ms (default 500) until terminal or `awaitTimeout` ms (default 60000). For most use cases the runner-level defaults are fine; per-call overrides are available:

<!-- doc-code: ambient names="taskId,tasks" -->
```js
await tasks.await(taskId, { pollInterval: 100, timeout: 10000 });
```

Errors thrown by the handler are reconstructed from the stored row (`name`, `message`, `stack`, `code`, `cause`) when `await` reads a `failed` row. The reconstructed error is a plain `Error`; the original prototype chain does not survive the JSON round-trip.

### Worker thread execution

By default the handler runs in the current process. For CPU-bound work that would otherwise block the event loop - image resize, hashing, large JSON parse, anything that genuinely consumes a CPU core for long enough to matter - you can opt in to running the handler in a worker thread.

The handler lives in a separate file whose default export is the handler. Pass the handler's file URL to `worker.path`, either as a `URL` object or as its `file://` href. To use a filesystem path, convert it with Node's `pathToFileURL`. The runner spawns a thread pool per task; each thread imports the handler file once at startup and reuses the import across runs. Database and Redis clients cannot be shared across worker threads (native handles do not cross thread boundaries), so the worker file boots its own.

Keep worker files in a folder of their own in the project directory, outside `src`. `vite build` does not include a file that server code names with `new URL('./resize.js', import.meta.url)`: that works under `vite dev`, but after a build the path points next to the built chunk, where nothing was written. `pathToFileURL('workers/resize.js')` starts from the working directory and names the same file in both. For this to work in production:

- Deploy `workers/` next to `build/` and start the server from the project directory, as `node build` does.
- Write the worker and what it imports as plain JavaScript with relative imports. Vite does not process these files, so `$env` modules are not available. Read settings from `process.env`.
- List `svelte-adapter-uws-extensions` and the packages that the worker imports in `dependencies`. The adapter bundles every other package into the server, and a bundled runner cannot start its threads.

`register()` logs [`EXTENSIONS-ERR-POSTGRES-TASKS-WORKER-FILE`](../errors.md#extensions-err-postgres-tasks-worker-file) when the file does not exist. It does not throw, because SvelteKit already runs this code during a build, when a later step may still have to compile or copy the file.

Worker input and output go through the task row as JSON, within `maxPayloadBytes`. Pass and return references such as object-store keys, not a `Buffer`.

```js
// workers/resize.js
import sharp from 'sharp';
import { readObject, writeObject } from './storage.js';

export default async function resize({ input, signal }) {
  const image = await readObject(input.key);
  const thumbnail = await sharp(image)
    .resize(input.width, input.height)
    .toBuffer();
  signal.throwIfAborted();
  const key = 'thumbs/' + input.key;
  await writeObject(key, thumbnail);
  return { key };
}
```

```js
// src/lib/server/thumbnails.js
import { pathToFileURL } from 'node:url';
import { tasks } from './tasks.js';

tasks.register('resize-image', null, {
  worker: {
    path: pathToFileURL('workers/resize.js'),
    pool: { size: 4, idleTimeout: 30000 }  // optional: `worker` also takes the URL itself
  }
});

/** Resolves to { key: 'thumbs/uploads/123.jpg' } for the upload 'uploads/123.jpg'. */
export function createThumbnail(key) {
  return tasks.run('resize-image', { input: { key, width: 320, height: 320 } });
}
```

When `worker` is set, the `handler` argument to `register` must be `null` or omitted - the handler argument exists in the worker file, not at the registration site. Pool defaults: `size: 1`, `idleTimeout: 30000` ms (set to `0` to keep workers warm forever). Workers spawn lazily on first run; idle workers past `idleTimeout` are terminated. Admission has finite job/byte limits and a 30-second queue deadline; saturated inline calls reject before insertion, while durable sweeps wait for capacity. See [task worker admission](../task-workers.md) for cancellation, retries and metrics.

The `signal` in the handler context fires when the runner detects a fence loss, exactly as for in-process handlers. The runner forwards an abort message to the worker; the worker translates it into a local `AbortController.abort()` so the handler can bail.

When *not* to use this:

- I/O-bound tasks (HTTP, database, Stripe). Workers add startup cost (~10ms cold, ~50MB memory) and connection-pool duplication; the event loop already handles I/O concurrency natively.
- Anything that needs to share in-memory state with the main process. Workers have separate memory.

When this *is* the right tool: a single handler that synchronously consumes the event loop for tens of milliseconds or more, where blocking the cluster instance's other work is unacceptable.

### Redis fence provider (force-takeover detection)

Pass an optional `fence` provider to add a second source of truth for "is this attempt's fence still alive". The Postgres row remains the canonical record of task state; the provider mirrors the fence value to an external store with a short TTL refreshed by heartbeat. On every heartbeat tick the runner consults both sources - either reporting "lost" aborts the handler.

This lets you stop an attempt from outside PostgreSQL: once the fence key is deleted, the next heartbeat aborts the handler even though the Postgres lease is still valid. The row keeps its lease, so recovery runs the task again only after `fenceTtl`. To move a task to another instance at once, call [`takeover()`](#operator-force-takeover), which works with and without a provider.

<!-- doc-code: ambient names="idempotency,pg,redis" -->
```js
import { createRedisFence } from 'svelte-adapter-uws-extensions/redis/fence';
import { createTaskRunner } from 'svelte-adapter-uws-extensions/postgres/tasks';

export const tasks = createTaskRunner(pg, {
  idempotency,
  fence: createRedisFence(redis, { keyPrefix: 'fence:' })
});
```

The provider exposes `acquire`/`heartbeat`/`release`. The runner pairs each with the matching Postgres operation: `acquire` runs after the row is inserted/rearmed; `heartbeat` runs before the Postgres heartbeat each tick and short-circuits the abort path on its own; `release` is best-effort after a terminal commit/fail.

`createRedisFence` options:

| Option | Default | Description |
|---|---|---|
| `keyPrefix` | `'fence:'` | Prefix prepended (after the client keyPrefix) to every fence key |

The runner passes the row's increasing generation as the fourth argument to `acquire`. Redis atomically rejects an older generation, or the same generation with a different owner. A direct call with three arguments overwrites the key unconditionally. Heartbeat and release compare the full owner string and never touch a key that belongs to another owner.
