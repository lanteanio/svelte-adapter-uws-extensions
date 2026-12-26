# Job queue

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

`createJobQueue` (`svelte-adapter-uws-extensions/postgres/jobs`) is a minimal `SELECT ... FOR UPDATE SKIP LOCKED` queue for vanilla Postgres 16+ - no extensions required. The UTF-8 JSON payload limit defaults to 256 KiB and is configurable with `maxPayloadBytes`. A producer sets `maxAttempts` (default 10) per new job. After the last claim fails or expires, the row stays in PostgreSQL for inspection and workers skip it. Older rows retain their original retry range. See the [PostgreSQL support matrix and read-only preflight](../postgres-support.md) before initializing stores.

Enqueue jobs into a named queue and claim them atomically. Completing a claim deletes the job. A failed or expired claim releases it for retry while attempts remain. Each claim reports `attempts`. The queue leaves exhausted rows out of `pending()` and the queue depth gauge.

> **Authorization:** the queue does not check who is allowed to enqueue. If your handler calls `queue.enqueue('emails', payload)` with a wire-supplied payload, an attacker can enqueue arbitrary background work for your workers to execute. Validate every enqueue at the handler boundary; treat the `claimed` payload server-side as untrusted input. See [Authorize every extension call](../operations/authorization.md).

### Setup

```js
// src/lib/server/jobs.js
import { pg } from './pg.js';
import { createJobQueue } from 'svelte-adapter-uws-extensions/postgres/jobs';

export const jobs = createJobQueue(pg, {
  visibilityTimeout: 30000,  // the 30 s default; per-call override on claim()
  maxAttempts: 5             // stored with each job when it is enqueued
});
```

### Producer

<!-- doc-code: ambient names="jobs,platform" -->
```js
// In a request handler:
const id = await jobs.enqueue(
  'email',
  { to: 'user@example.com', subject: 'Welcome' },
  { platform }   // captures requestId + current trace context on the durable row
);
```

The third argument is an options bag; `platform` (the SvelteKit
`event.platform`) auto-captures the originating request id and its live W3C
trace context. Pass `requestId` or `traceContext` explicitly to override
either value; explicit `traceContext: null` suppresses Platform fallback.
The values surface as `job.requestId` and `job.traceContext` when
claimed, so a worker can correlate logs and continue the distributed trace.

`enqueue()` returns the row id verbatim from `pg`, which serialises `BIGINT`/`BIGSERIAL` columns as **strings** by default to avoid precision loss past `Number.MAX_SAFE_INTEGER`. Keep it as-is for correlation; if you want a JS number for logging or comparison, coerce explicitly with `Number(id)` (safe up to 2^53 - still ~9 quadrillion rows of headroom).

### Consumer (worker loop)

<!-- doc-code: ambient names="jobs,running,sendEmail" -->
```js
// In a separate worker process or background loop:
export async function workerLoop() {
  while (running) {
    try {
      const [job] = await jobs.claim('email', { visibilityTimeoutMs: 30000 });
      if (!job) {
        await new Promise((r) => setTimeout(r, 1000));
        continue;
      }
      // Stop waiting after 20 s, well before the 30 s claim runs out.
      const controller = new AbortController();
      const { signal } = controller;
      let timer;
      const timeout = new Promise((_, reject) => {
        // AbortSignal.timeout() would not keep a process alive that only waits here.
        timer = setTimeout(() => {
          controller.abort(new Error('sendEmail took longer than 20 s'));
          reject(signal.reason);
        }, 20000);
      });
      const send = async () => sendEmail(job.payload, { idempotencyKey: String(job.id), signal });
      try {
        await Promise.race([send(), timeout]);
      } catch (err) {
        console.error(`email job ${job.id}, attempt ${job.attempts}`, err);
        // Keep the claim, so the retry waits for the timeout plus this time.
        await jobs.extend(job, job.attempts * 5000);
        continue;
      } finally {
        clearTimeout(timer);
      }
      await jobs.complete(job);
    } catch (err) {
      console.error('email worker', err);
      await new Promise((r) => setTimeout(r, 1000));
    }
  }
}
```

`sendEmail` is your function. Pass its `signal` on, for example to `fetch`, so that it stops at the deadline. A send that ignores the signal can still deliver after the loop has given up, and the loop then sends again; the provider drops the repeat by the `idempotencyKey`.

A failed job stays claimed, so its attempts are 35 to 50 seconds apart and the fifth comes about three minutes after the first. Raise `maxAttempts` to cover longer provider outages. `jobs.fail(job)` would release the job for an immediate retry instead, and a loop can spend every attempt that way within a second. When the database fails, the loop logs the error, pauses and goes on. It claims one job at a time because the jobs of a batch share one timeout; run several loops for more throughput.

After its last attempt the queue never hands a job out again. The row stays in PostgreSQL until you delete it, so nothing is lost, but nothing reports it either. List these jobs with SQL and alert on them:

```sql
SELECT svti_jobs_id, payload, attempts FROM svti_jobs
 WHERE queue = 'email' AND attempts >= max_attempts
   AND (claimed_until IS NULL OR claimed_until < now());
```

The reason of each failure is only in the log. Attempts count claims, so a listed email may have been delivered if the worker crashed or `complete` failed after the send.

Every claim writes a new opaque `claimToken` on the row, and `complete`, `fail` and `extend` take the claimed job (or `{ id, claimToken }`, or an array of them) and act only on rows whose current token matches. A worker whose visibility timeout ran out and whose job another worker claimed since therefore changes nothing: each method resolves the number of rows it changed, and `0` means the job was completed, released or claimed again.

Expiry alone does not revoke a token; until another claim replaces it, the late worker can still complete or release its job. In a bulk call, each handle must pair the job's id with its current token. Repeated matches count once. A bare id throws.

For long-running jobs that need more visibility headroom, call `jobs.extend(job, additionalMs)` periodically while processing. A job it extends is held until at least `additionalMs` past the moment the statement read its row; a longer wait on another transaction's row lock can leave that deadline already past when the call resolves. When it resolves `0`, stop work that depends on holding the job.

Each call adds to the later of the current deadline and now, so the amounts add up. Pass the time since the last call, not the visibility timeout. A crashed worker's job is then free again within one visibility timeout.

<!-- doc-code: ambient names="job,jobs" -->
```js
let last = performance.now();  // right after the claim

export async function extendClaim() {  // call it every few seconds while working
  const now = performance.now();
  if (await jobs.extend(job, now - last) === 0) throw new Error('claim lost');
  last = now;
}
```

The token fences queue rows only: a handler can run again after its claim expired, so key external side effects on the stable `job.id`, never on the token, which changes on every claim.

### Schema

Automatic migration creates the base table below and its versioned constraints/indexes. Use `migrate()` for the complete schema when managing DDL separately:

```sql
CREATE TABLE IF NOT EXISTS svti_jobs (
  svti_jobs_id  BIGSERIAL   PRIMARY KEY,
  queue         TEXT        NOT NULL,
  payload       JSONB,
  request_id    TEXT,                       -- originating platform.requestId, or null
  traceparent   TEXT,                       -- validated W3C context, or null
  tracestate    TEXT,
  claimed_at    TIMESTAMPTZ,
  claimed_until TIMESTAMPTZ,
  claim_token   UUID,                       -- written by every claim; version 3
  attempts      INTEGER     NOT NULL DEFAULT 0,
  created_at    TIMESTAMPTZ DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_svti_jobs_queue_pending
    ON svti_jobs (queue, svti_jobs_id) WHERE claimed_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_svti_jobs_visibility
    ON svti_jobs (claimed_until) WHERE claimed_at IS NOT NULL;
```

Existing deployments forward-migrate the `request_id`, `traceparent`, and `tracestate` columns via `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`
on first use; bounded DDL can fail on busy tables. Rows created by older releases
claim with `traceContext: null`. Version 3 adds `claim_token`; stop workers of an earlier release before it applies, because they acknowledge by id ([migration guide](../../MIGRATION.md#job-queue-acknowledgements-take-claim-handles)).

With `autoMigrate: false`, run `migrate(client, { store: 'jobs' })` with the
deployment role before deploying this reader. Its claim/list queries select the
trace columns even for older rows, and `ready()` also requires the versioned
CHECK constraints and indexes, so applying only the nullable columns is not
enough. `postgresMigrations({ store: 'jobs' })` lists the exact SQL; see
[schema transitions and readiness](../postgres-support.md#schema-transitions-and-readiness).

### Options

| Option | Default | Description |
|---|---|---|
| `table` | `'svti_jobs'` | Table name |
| `autoMigrate` | `true` | Apply the versioned schema migrations automatically; `false` only validates an externally migrated schema on `ready()` ([readiness](../postgres-support.md#schema-transitions-and-readiness)) |
| `visibilityTimeout` | `30000` | Default ms a claim is held before another worker can re-claim |
| `maxAttempts` | `10` | Claims a new job gets before the queue stops handing it out |

### API

| Method | Description |
|---|---|
| `enqueue(queue, payload, opts?)` | Insert a job; returns the job id. Opts: `{ requestId?, traceContext?, platform? }` - the Platform's request and trace context are captured automatically |
| `claim(queue, opts?)` | `SELECT ... FOR UPDATE SKIP LOCKED` claim; opts: `{ batchSize?, visibilityTimeoutMs? }`. `batchSize` is capped at 1000, the same per-call claim limit `complete` / `fail` / `extend` enforce - a larger claim could never be finished, so the batch would only expire and be redelivered. Each returned job carries `id, claimToken, queue, payload, requestId, traceContext, attempts, created_at` |
| `complete(claimOrClaims)` | Delete the job(s) on success; resolves the number deleted |
| `fail(claimOrClaims)` | Release the claim for retry; resolves the number released |
| `extend(claimOrClaims, ms)` | Move the visibility deadline `ms` past the later of the deadline and now; resolves the number extended |
| `pending(queue?)` | Count of unclaimed jobs |
| `clear(queue?)` | Delete all jobs (useful for tests) |

### When to use this vs createTaskRunner

| | `createJobQueue` | `createTaskRunner` |
|---|---|---|
| Surface | minimal: claim / complete / fail | full state machine: idempotency + fence + retry + result tracking |
| Best fit | "ingest event, defer work" with caller-driven retry | durable result tracking and at-least-once execution with cross-instance recovery |
| Result tracking | none (caller tracks via DB writes) | yes (`run` / `await`) |

If your handler needs durable result tracking and crash recovery, and its effects are idempotent across retries, reach for `createTaskRunner`. If you want a lighter producer/consumer split with caller-driven retry, this is the simpler shape.
