# Durable alarm generations

[Package overview](../README.md) | [Public entry points](public-entries.md)

Redis and PostgreSQL alarm stores reserve an ordered generation before each
schedule. Keep generation values as strings; converting them to JavaScript
numbers loses precision. The supported range is `1` through
`9223372036854775807`. Allocation rejects at exhaustion and never wraps.

```js
const generation = await store.nextGeneration(topic);
const committed = await store.set(topic, at, meta, generation);
const current = await store.get(topic); // { topic, at, meta, generation } or null
if (current) await store.delete(topic, current.generation);
```

Reservation leaves the current alarm unchanged. `set` returns true only when its
generation is the latest reservation and exceeds the committed/deleted watermark.
A newer reservation fences an older pending writer even before the newer writer
commits. Repeated or stale writes return false. A failed write does not commit its
generation, so the latest reservation can be retried after correcting the cause.

`get` and `due` return the payload and its generation together. `delete` claims
only the matching current generation and returns true to one claimant. A stale
timer cannot delete a replacement. Deletion preserves watermarks and permits a
newer pending reservation to commit; it cannot resurrect an old committed alarm.
`clear` removes current alarms and invalidates all reservations observed before
its commit, retaining allocation history. Neither operation resets counters.

`delete` is cancellation. Timers and the recovery poll claim through `claim`
(below), so a cancellation never consumes a running or failed execution.

## Retained executions and explicit retry

```js
const claimed = await store.claim(topic, generation); // { attempt } or null
if (claimed) {
  try { await run(); await store.complete(topic, generation, claimed.attempt); }
  catch { await store.fail(topic, generation, claimed.attempt, { errorClass: 'handler', failedAt: Date.now() }); }
}
```

A scheduled row and a retained execution are separate records. `claim` atomically
moves the matching schedule into execution storage and returns `{ attempt }`,
starting at 1, or null when the generation is absent, replaced or already
claimed. A lost claim reply therefore leaves a `claimed` record and a retrying
caller gets null; the handler is not run twice. A newer generation scheduled
afterwards coexists with the older execution.

Each execution keeps the original `topic`, `at`, `meta` and `generation`, plus
`attempt`, `status` (`claimed` or `failed`), `claimedAt`, `failedAt` (null
until failure) and `errorClass` (null or `handler`). No error text or callback
payload is stored. `complete` removes only the exact attempt and `fail` marks
only the exact attempt failed; both return false for an obsolete attempt. A
repeated `fail` for the same attempt returns true and keeps the first
`failedAt`. `complete` on a failed record is the operator's way to discard it
after inspection.

Both stores refuse a claim once 100000 unresolved executions are retained in
their namespace: `claim` rejects with code `ALARM_CAPACITY`, the schedule stays
in place, and the claim can be retried after executions are resolved. Retained
records are never evicted to make room. Redis checks the size of its execution
index inside the claim script, so its bound is exact. A PostgreSQL claim counts
retained rows in the claim statement, stopping at the bound, so the check reads
at most min(retained, 100000) rows. The count comes from the statement
snapshot, which does not include executions that concurrent claims have not yet
committed, so concurrent claims can pass the bound by fewer than the number of
claims in flight at that moment. The check writes no shared row: claims and
outcomes on different topics never wait for each other's commit. Failed
executions still count until they are completed or requeued; resolve or
discard them rather than letting them accumulate.

`getExecution(topic, generation)` reads one record; `executions({ limit, after })`
pages them by topic, then generation, in byte order of their text (so generation
`10` sorts before `9`). `limit` defaults to 100 and is capped at 1000; `after`
and the returned `next` are exclusive `{ topic, generation }` cursors, and `next`
is null on the last page.

Retry is explicit. `requeue(topic, generation, attempt, { at })` moves a failed
execution back to the schedule at `at`, keeping its generation; the next claim
receives `attempt + 1`. It returns false and changes nothing when the attempt
does not match, a schedule already exists or a newer generation has been
reserved. A `claimed` record (a crash or an unconfirmed outcome) needs
`{ at, allowAbandoned: true }`; confirm its worker stopped and inspect the
application's effects first. There is no lease expiry and no automatic replay.
`requeue` writes a schedule only; the realtime recovery poll (`due`) dispatches
it. Cancelling a requeued schedule with `delete` discards that retry, and a newer
schedule replacing it starts again at attempt 1.

Callback side effects are not transactional with `complete`. Deduplicate them
with the realtime idempotency key, `JSON.stringify([topic, generation])`, scoped
to this store's namespace.

## Storage layout

- **Redis.** The due-index ZSET (`{alarms}:due`) and metadata hash (`{alarms}:meta`) share a slot with three generation hashes (`{alarms}:reserved`, `{alarms}:committed`, `{alarms}:current`), the retry attempt hash `{alarms}:attempt`, the retained execution hash `{alarms}:executions` and its lexical index ZSET `{alarms}:execution-order`. Atomic scripts reserve generations, conditionally commit, cancel or claim a schedule, and fence execution outcomes by attempt. All eight keys are checked for the same slot at construction. Run the alarm namespace under a `noeviction` memory policy so Redis never evicts retained work.
- **Postgres.** Version 3 adds `generation` to `svti_alarms` and retains allocation/commit watermarks in `svti_alarms_generations`. Version 4 adds `attempt` to `svti_alarms(topic, fire_at, meta, tenant, generation, attempt)` and the `svti_alarms_executions` table keyed by `(topic, generation)`. Every operation is a single statement; schedule writes, claims and retries serialize through the topic's authority row, and outcomes lock only their exact execution row; `due(now)` uses the `fire_at` range index. A claim counts retained executions up to the 100000 bound from its statement snapshot, so the check reads at most min(retained, 100000) rows and writes no shared row; concurrent claims can pass the bound by fewer than the number in flight. Restore all three tables with the migration ledger.

## PostgreSQL rollout and recovery

Stop all old topic-only writers before migration and restart only realtime
builds implementing this generation contract. Old three-argument `set` and
topic-only `delete` are incompatible. Await the store's `ready()` gate.

Migration version 3 preserves versions 1 and 2 and adds `generation BIGINT NOT
NULL` to the alarm table without a default. Its `${table}_generations` companion
has `topic TEXT PRIMARY KEY`, `reserved BIGINT NOT NULL DEFAULT 0` and `committed
BIGINT NOT NULL DEFAULT 0`. Valid authority satisfies
`reserved >= committed >= 0`; current alarm generations are positive. Existing
alarms receive generation 1, with both watermarks set to 1. Empty topics first
reserve 1. Backfill takes bounded locks and refuses incompatible existing
authority instead of resetting it. Rehearse the migration on a restored copy.

Migration version 4 adds `attempt BIGINT NOT NULL DEFAULT 1` to the alarm table
and the `${table}_executions` table keyed by `(topic, generation)`. Existing
schedules keep their rows and next claim at attempt 1. Stop workers of the previous generation-aware release before
applying version 4: they claim through `delete`, so their handlers run without a
retained execution, and their `set` keeps the attempt of a requeued schedule it
replaces.

Grant runtime SELECT, INSERT, UPDATE and DELETE on the alarm and executions
tables and SELECT, INSERT and UPDATE on its authority table, plus schema USAGE and ledger SELECT
as described in [PostgreSQL readiness](./postgres-support.md). With
`autoMigrate: false`, deployment must apply versions 3 and 4 before runtime readiness.
Administrative `clear()` uses a dedicated `READ COMMITTED` transaction, including
writes that commit while it waits even if the connection defaults to stronger
isolation. Authority is locked before the alarm table, checkout is bounded to ten seconds, lock waits to five seconds,
and each statement to ten seconds. Failure rolls back and discards the checkout;
rollback waits at most one second before the connection is discarded.
Clear scans retained authority but updates only outstanding reservations, avoiding
row rewrites and WAL for settled history. Its scan cost still grows with lifetime
topic cardinality; run it during planned maintenance rather than request handling.

Restore the alarm table, authority table, executions table and migration ledger
from the same recovery point. Retained authority includes deleted topics and reservations that
have not yet committed, so an empty alarm table does not mean its authority can
be discarded. Do not truncate or expire generation records during cleanup.
Restoring alarms without their authority can otherwise reuse old tokens. Rehearse
that a deleted topic's next reservation exceeds its restored watermark. Mutations
refuse an active alarm whose generation disagrees with its retained authority;
repair a partial restore from a consistent backup rather than resetting counters.

There is no safe mixed-writer rollout or destructive downgrade. Stop producers
and timers before changing binaries; preserve both tables and reconcile pending
alarms and external handler effects before reverting a scheduler.

## Redis rollout and recovery

For Redis upgrades, stop older writers that call topic-only `set` or `delete` before starting the generation-aware store. Workers on the previous generation-aware release must also be stopped before workers with retained executions start: they claim through `delete`, so their handlers run without a retained execution and outside the attempt fence. A requeued schedule that such a worker cancels or replaces leaves its retry attempt entry in `{alarms}:attempt`. The store applies an entry only to a current schedule of exactly its generation, and that generation is never scheduled again by `set`, so the entry is inert: the recovery verifier accepts entries naming a committed generation of their topic. A `set` from this release removes the entry when it commits a schedule for the topic; a `set` from the previous release does not, so the entry then stays until this release's `set`, `claim` or `delete` acts on a current schedule of the topic, or `clear()` runs. Existing scheduled rows acquire generation `1` atomically on first use, including `get()` and `due()`; these reads can write authority fields during adoption, while preserving metadata bytes. Keep all eight keys together in backups and restores, and use a `noeviction` memory policy: an evicted execution record is lost work. `clear()` removes schedules and pending retry attempts and invalidates outstanding reservations, but retains generation authority and retained executions. Deleted topics keep their counters so delayed calls and restarted processes cannot reuse a generation; this history has no automatic expiry. `clear()` traverses that full history synchronously in Redis, so its cost grows with lifetime topic cardinality. Use it for planned maintenance, away from request handling. Do not erase the authority hashes while any old calls can still arrive. Rolling back to a topic-only writer requires quiescing writers and coordinating the matching realtime version.
