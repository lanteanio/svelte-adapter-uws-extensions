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
its commit. Both operations preserve the allocation watermark.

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

Redis allows 100000 unresolved executions per namespace. PostgreSQL allows
100000 per wire-topic tenant, with a separate allowance for untenanted topics.
At capacity, `claim` rejects with code `ALARM_CAPACITY` and keeps the schedule.
PostgreSQL sums up to 32 indexed counters per tenant. Its statement snapshot
can admit concurrent claims beyond the limit by fewer than the number in
flight. Completion and requeue release capacity. Failed executions count
until an operator resolves them.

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

- **Redis.** The due-index ZSET (`{alarms}:due`) and metadata hash (`{alarms}:meta`) share a slot with three generation hashes (`{alarms}:reserved`, `{alarms}:committed`, `{alarms}:current`), the retry attempt hash `{alarms}:attempt`, the retained execution hash `{alarms}:executions` and its lexical index ZSET `{alarms}:execution-order`. Atomic scripts reserve generations, conditionally commit, cancel or claim a schedule, and fence execution outcomes by attempt. The durable `{alarms}:floors` hash carries up to 256 retired allocation watermarks. All keys, including temporary clear state, are checked for the same slot at construction. Run the alarm namespace under a `noeviction` memory policy so Redis never evicts retained work.
- **Postgres.** Version 3 adds `generation` to `svti_alarms` and retains allocation/commit watermarks in `svti_alarms_generations`. Version 4 adds `attempt` to `svti_alarms(topic, fire_at, meta, tenant, generation, attempt)` and the `svti_alarms_executions` table keyed by `(topic, generation)`. Every operation is a single statement; schedule writes, claims and retries serialize through the topic's authority row, and outcomes lock only their exact execution row; `due(now)` uses the `fire_at` range index.

  Version 5 adds `<table>_counts` and statement triggers that charge every execution insertion and release every removal to its wire-topic tenant. Restore the counts, triggers, execution, authority and schedule tables with the migration ledger.

  Version 6 creates 256 durable allocation watermarks in `${table}_floors`.
  When cancellation or completion retires the latest settled generation, the
  store folds its watermark into the bucket selected by the first byte of the
  MD5 digest of the wire topic. A fresh topic starts above that bucket's
  watermark, so generation values can skip.

  Pending reservations and retained
  executions eligible for retry keep their individual authority. Topics whose
  watermark reaches 2^62 keep their own row to isolate exhaustion. Migration
  compacts historical settled rows under the authority lock. Stop older writers
  before migrating because they do not consult the floor table.

Grant runtime SELECT, INSERT, UPDATE and DELETE on schedules, authority,
executions and counts. Grant SELECT, INSERT and UPDATE on the floors table,
schema USAGE and ledger SELECT. Apply all seven versions before deploying with
`autoMigrate: false`.

Administrative `clear()` uses a dedicated `READ COMMITTED` transaction, including
writes that commit while it waits even if the connection defaults to stronger
isolation. Authority is locked before the alarm table, checkout is bounded to ten seconds, lock waits to five seconds,
and each statement to ten seconds. Failure rolls back and discards the checkout;
rollback waits at most one second before the connection is discarded.
Clear folds cancelled records and invalidated reservations into the bucket
watermarks. Retained executions that can still be requeued keep their authority.
Use a consistent backup of schedules, authority, floors, counts, executions,
triggers and migration ledger. Restore them together and verify that a deleted
topic's next reservation exceeds its previous token.

There is no safe mixed-writer rollout or destructive downgrade. Stop producers
and timers before changing binaries; preserve both tables and reconcile pending
alarms and external handler effects before reverting a scheduler.

## Redis rollout and recovery

For Redis upgrades, stop older writers that call topic-only `set` or `delete` before starting the generation-aware store. Workers on the previous generation-aware release must also be stopped before workers with retained executions start: they claim through `delete`, so their handlers run without a retained execution and outside the attempt fence. A requeued schedule that such a worker cancels or replaces leaves its retry attempt entry in `{alarms}:attempt`.

The store applies an entry only to a current schedule of exactly its generation, and that generation is never scheduled again by `set`, so the entry is inert: the recovery verifier accepts entries naming a committed generation of their topic. A `set` from this release removes the entry when it commits a schedule for the topic; a `set` from the previous release does not, so the entry then stays until this release's `set`, `claim` or `delete` acts on a current schedule of the topic, or `clear()` runs. Existing scheduled rows acquire generation `1` atomically on first use, including `get()` and `due()`; these reads can write authority fields during adoption, while preserving metadata bytes.

Keep the schedule, metadata, active authority, bucket floors, retry attempts and both retained-execution keys together in backups and restores. Use a `noeviction` memory policy.

`clear()` removes schedules and pending retry attempts and invalidates outstanding reservations, but retains generation authority and retained executions. Each retired generation advances its durable bucket floor.

Allocation for a topic with no individual authority starts above that floor, so tokens can skip. Pending reservations, retryable executions and topics at or above 2^62 retain individual authority.

Stop all older alarm-store writers before the floor-aware version starts. Older binaries ignore retired watermarks and can reuse a generation after compaction. Preserve the floor hash and use a floor-aware binary for recovery. To reclaim historical settled rows after upgrading, run `await store.compactHistory()`. This scans the reservation hash in pages and checks each candidate against the current schedule and latest retained execution before retiring it.

Administrative `clear()` prepares up to 64 topics per script while other operations on the same alarm namespace await its lease. It validates existing authority, retains retryable executions and high counters, and publishes the change atomically. An interrupted preparation leaves the original schedules active. Its 30-second renewable lease expires automatically, and its temporary hashes expire after 60 seconds.

Exclude `:clear-lock`, `:clear-reserved` and `:clear-committed` from logical backups. After a full snapshot restore, keep writers stopped until the three temporary keys have expired or remove them explicitly.

The runtime needs `HSCAN` on authority, `HGET`, `HSET`, `HLEN` and `HKEYS` on the floor hash, and `GET`, `SET`, `PEXPIRE`, `PERSIST`, `RENAME` and `UNLINK` for clear preparation and publication. Grant access to the three temporary keys under the alarm namespace. Grant `PERSIST` on both live authority hashes as well. Redis 6.2 checks permissions with reversible operations on temporary state before publishing the clear. Membership in the same Redis Cluster slot is required for every key.
