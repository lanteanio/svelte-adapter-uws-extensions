# PostgreSQL erasure jobs

[Package overview](../README.md) | [Public entry points](public-entries.md) | [Recovery](recovery.md)

For in-memory state across processes, use [`createForgetClusterStore` and worker receipts](extensions/erasure.md#confirm-erasure-on-every-worker) from the same package entry. The shared job store below tracks resumable shared steps.

```js
import { configureForget } from 'svelte-realtime/server';
import { createPgClient } from 'svelte-adapter-uws-extensions/postgres';
import { createForgetJobStore } from 'svelte-adapter-uws-extensions/postgres/forget-jobs';

const pg = createPgClient({ connectionString: process.env.DATABASE_URL });
const jobs = createForgetJobStore(pg);
await jobs.ready();
configureForget({ jobs, hashKey: process.env.ERASURE_HASH_KEY });
```

The store implements `begin`, `renew`, `claim`, `complete`, `fail`, `abandon`,
`get`, `list` and `due`, plus `clear`, readiness and `destroy`. It stores an
intent before `begin` resolves. Independent processes share the same table;
row locks and a fresh database clock make each transition atomic. Lease expiry
permits another run to claim the job. Until takeover, the existing run may
renew or settle it even after expiry. A replaced run's renewal, completion or
failure leaves the job with its new owner. Calling `abandon` as a nonholder
requests cancellation of the run that currently holds the lease.

Cancellation immediately nulls the raw user id, audit hash and cascade while
allowing the holder to stop or finish already completed work. An abandonment
through cancellation retains its run id, including abandonment by a claim,
due scan, failed outcome or the holder. That run receives `'cancelled'` from
renewal and outcome writes until the terminal record expires. `claim` and
`due` each settle up to 100 expired cancellations, independently of their result
limit. They skip rows locked by other operations and revisit them on later calls.
A claim also settles its own expired cancellation.

A completed or abandoned job stores SQL NULL for its raw user id, audit hash,
cascade and step list. Open jobs retain the information a resume needs. Identifiers,
strings and opaque cascade values use JSON text, so NUL and lone UTF-16
surrogates round-trip without UTF-8 replacement aliases. `get`, `list` and
`due` never return raw user ids, cascade values or the shared step list.

`max` defaults to 10000; non-positive or non-integer values retain that
reference default. New intents evict the oldest completed or abandoned job
first, then the oldest exhausted job. Pending and failed work is never
evicted. If no settled space is available, `begin` rejects atomically before
any erasure starts. Settled rows currently locked by another transition can
cause the same bounded refusal; retry after that transition finishes.
Completed and abandoned jobs expire after 30 days; reads exclude expired
rows and write/idle maintenance removes at most 100 per pass. Keep that
window longer than expected run stalls, since a removed cancellation record
can no longer distinguish cancellation from lost ownership. `destroy()` stops
idle maintenance, and closing the PostgreSQL client stops it too.

Use `migrate(pg, { store: 'forget-jobs' })` with a deployment role. Runtime
connections use `autoMigrate: false`, schema USAGE, table SELECT/INSERT/UPDATE/
DELETE and USAGE on its serial sequence. Preserve rows, the sequence and the
migration ledger together during backup and recovery. Reconcile erasures and
external side effects before resuming restored jobs: a retry after a lost
reply can repeat a shared step, so downstream operations must be idempotent.
Each store call has a ten-second caller deadline, five-second query/lock
bounds and no new business statement after its deadline. A request already
sent to PostgreSQL can have an ambiguous transport outcome.
