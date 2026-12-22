# Dead-letter store (Redis)

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

A Redis-backed store for `svelte-realtime`'s outbound-webhook dead-letter queue. When an outbound webhook exhausts its retries, `svelte-realtime` retains the undeliverable event so an operator can inspect and replay it; by default that store is in-memory (per-instance). Use this one to make it **durable and shared across the cluster** - the dead-lettered events survive restarts and any instance's admin route can list and replay them.

```js
import { createDeadLetter } from 'svelte-adapter-uws-extensions/redis/dead-letter';
import { configureWebhooks } from 'svelte-realtime/server';

// hooks.ws.js init({ platform }) (or realtime({ webhooks: { deadLetter: createDeadLetter(redisClient) } }))
configureWebhooks({ deadLetter: createDeadLetter(redisClient, { max: 1000 }) });
```

## Upgrading and reading a queue

Stop all writers before upgrading a Redis queue. Await `store.ready()` before
serving `page()` or `count({ topic })` on an existing queue. Readiness
rebuilds untrusted indexes from retained data and invalidates stale cursors.
The Realtime admin route calls `ready()` before listing.

Both backends implement Realtime's asynchronous `DeadLetterStore` interface.

- **Capture.** Both declare `keyedAdd: true`. A `key` of 1 to 256 characters
  identifies one record per webhook and tenant. A repeat returns the same
  ID while the record is retained. Records expose `key` and `add` settles
  within five seconds.
- **Pagination.** `page({ topic?, limit?, maxBytes?, after? })` returns
  `{ records, next }` in descending failure time and numeric ID order.
  Continue through empty pages until `next === null`. See the
  [dead-letter migration guide](../../MIGRATION.md#dead-letter-continuation).
- **Erasure.** With `forgetUserId: (record) => userId` configured, `purgeUser` removes the user's
  records for `live.forget` and blocks in-flight deliveries during the
  erasure window. If a Redis record cannot be decoded or has no string
  `topic`, its owner or tenant is unknown. Every purge then removes the
  readable records and rejects with `ERASURE_INCOMPLETE` until that record is
  repaired or removed. The error message names the numeric queue ID of the
  first such record. Repair it and retry the purge even when `removed` is
  positive.

## Shared outbound webhooks

Both stores support Realtime's `scope: 'shared'` webhooks. Install both
extractors on every worker before registering a shared webhook.

```js
import { createDeadLetter } from 'svelte-adapter-uws-extensions/redis/dead-letter';
import { configureWebhooks } from 'svelte-realtime/server';

const deadLetter = createDeadLetter(redisClient, {
	forgetUserId: ({ data }) => data.authorId,
	forgetTenantId: ({ data }) => data.tenantId
});
configureWebhooks({ deadLetter });
```

The store reports `sharedParticipantKeys: true` when both extractors are
configured. For an `@s/` topic they receive only `{ topic, event, data }`. Use
server-verified values from the published event. A worker handling a remote
event may have no connection to the author.

Return a nonempty user ID, or explicit `null` for an event with no owner.
A finite number or bigint counts as its text.
Only an identified user needs a tenant. Return 1 to 64 ASCII letters, digits,
underscores or hyphens, or explicit `null` for an untenanted user. Invalid
results, including `undefined`, and extractor errors throw synchronously.
PostgreSQL requires well-formed Unicode user IDs without NUL.
Ordinary topics retain their best-effort user extraction.

Keep both extractors configured when reopening the queue, including on
workers that run erasure. Without `forgetUserId`, erasure is disabled.
The participant key is saved at capture. After a restart, `purgeUser(tenantId,
userId)` removes both ordinary and shared records for that identity and
fences late deliveries in both scopes. A literal untenanted ID such as
`@t/acme/1` stays distinct from tenant `acme`'s user `1`. Shared topics have
their own retention and receipt scope, so a webhook must use distinct
capture keys for distinct shared deliveries across all participants.

## Redis options

| Option | Default | Description |
| --- | --- | --- |
| `max` | `1000` | Max retained records. Above it the oldest record of the tenant holding the most records is evicted, so no tenant's failures can evict another tenant's share (see below). |
| `ttlMs` | `0` | Drop records older than this many ms (0 = no TTL). Enforced on each write against the **server clock**, with a key-TTL backstop so an idle queue still self-cleans within `ttlMs` of its last write. Reads exclude expired records immediately. After a change to `0` the first write removes the backstop. Until then the queue still expires, and while workers with both settings write, the last write decides. |
| `forgetUserId` | Optional | Supply `(record) => userId` to enable erasure. |
| `forgetTenantId` | Optional | Supply the tenant of a shared event alongside `forgetUserId`. |
| `forgetTombstoneMs` | `600000` | Keep the erasure window longer than the longest delivery retry budget. |
| `breaker` | - | Circuit breaker for fault isolation (`createCircuitBreaker`). |
| `metrics` | - | Counts additions (`dead_letter_added_total{topic}`), evictions (`dead_letter_evicted_total`) and reads of malformed Redis records (`dead_letter_corrupt_reads_total`). Each skipped read counts, including repeats. The counter has no record or payload labels. |

### Sharing space across tenants

Above `max`, each eviction removes the oldest record from the tenant with
the most records. When several tenants have the same count, the oldest
record among them goes first. A tenant at or below its share (`max` divided
by the number of tenants present) does not lose records to another tenant's
overflow.

The scope comes from the record's topic, just as for `purgeUser` and
erasure tombstones.

| Topic | Scope |
| --- | --- |
| `@t/<tenant>/...` | `<tenant>` |
| `@s/...` | `@s` |
| Untenanted | `~` |
| Malformed tenant topic | `''` |

`dead_letter_evicted_total` counts evictions without labels. TTL expiry
does not increment it.

### Redis storage and maintenance

The `{dlq}` hash tag keeps this bounded collection on one Redis Cluster slot.
Capture inserts the record and its receipt atomically. Each script handles
up to 100 removals when expiry or a lower cap creates a backlog.

When a capture encounters old records without tenant accounting, it rebuilds
their scopes from the stored topics. It uses cursor pages and a short-lived
repair token so interrupted work can resume and concurrent removals hold.

With `ttlMs: 0`, captures and removals run `PERSIST`. A restricted Redis user
needs it besides the [other maintenance commands](../../MIGRATION.md#redis-dead-letter-maintenance).

Retention never trusts the producer's `failedAt` stamp: eviction clocks off Redis's own `TIME`, and an implausible stamp (missing, zero, or in the server's future) is stored as the server's now. A producer with a skewed clock can neither mass-evict healthy records nor pin its own past the window - undelivered payloads can carry user data, so `ttlMs` is a real retention bound, not advisory.

## PostgreSQL dead letters

Use this variant to keep the queue in PostgreSQL.

<!-- doc-code: ambient names="configureWebhooks,pgClient" -->
```js
import { createDeadLetter } from 'svelte-adapter-uws-extensions/postgres/dead-letter';
configureWebhooks({ deadLetter: createDeadLetter(pgClient, { max: 1000 }) });
```

The PostgreSQL store shares `max`, `ttlMs`, `breaker`, `metrics`,
`forgetUserId` and `forgetTenantId` with Redis. It also accepts these options.

| Option | Default | Behavior |
| --- | --- | --- |
| `table` | `svti_dead_letter` | Base name for stored records and companion tables. |
| `autoMigrate` | `true` | Run migrations automatically. With `autoMigrate: false`, apply them before startup. |
| `cleanupInterval` | `60000` | Maximum jitter delay in milliseconds. Use `0` to disable idle cleanup. |

### Erasure while delivery is running

Migration version 3 adds `svti_dead_letter_purges` (`<table>_purges`).
`purgeUser` writes one fence per tenant and user in the same transaction
that deletes the records. `add()` resolves `null` for that user's deliveries
in that scope that began before the purge.

Capture and purge share a transaction-scoped advisory lock for the tenant
and user. A capture either commits before deletion or sees the fence.
Both operations use READ COMMITTED regardless of server or role defaults,
so each sees changes committed while it waited.

Both read the database clock after taking the lock. The capture subtracts
the delivery's monotonic duration to find its start time, so differences
between worker clocks do not matter. The fence lasts 10 minutes, as in the
in-memory store. A delivery whose retries outlast it can still be captured.

### Tenant counts and grants

Migration version 4 derives a `scope` column from each existing topic and
indexes `(scope, svti_dead_letter_id)`. The `svti_dead_letter_scopes`
(`<table>_scopes`) table holds counts and oldest IDs per scope. Statement
triggers update it on INSERT, UPDATE, DELETE and TRUNCATE, including writes
from outside the store.

The triggers run as the writing role. Grant SELECT, INSERT, UPDATE and DELETE
on `<table>_scopes` in the same step as the
[migration](../../MIGRATION.md#dead-letter-eviction-is-fair-share-across-tenants).
Each INSERT adds one count upsert. Each DELETE adds one update per affected
scope. `ready()` checks the triggers and their function, and rebuilds counts
that disagree with stored rows.

Capture, `remove`, `clear`, purge and cleanup all use READ COMMITTED so
concurrent changes to a tenant's count wait for each other even when the
database defaults to `repeatable read`.

### Retention and retries

Retention uses database time and clamps `failedAt` at insert. Reads exclude
expired rows immediately. Write and idle cleanup use
[bounded transactions](../postgres-retention.md) to remove expired rows and
fences. With idle cleanup disabled, fences expiring after the last write
wait for another write.

Above `max` the store applies the Redis fair-share rule. It reads scope
counts, then uses the scope index and a bound row limit to delete the
largest scope's oldest IDs. `dead_letter_evicted_total` increments on commit.
A pass schedules another if it saw later writes, exhausted its budget,
found a competing pass or timed out on a lock. Physical counts can exceed
the cap while a backlog drains. Call `destroy()` to stop maintenance.

`add()` returns the committed row ID even if cleanup fails or another
replica owns cleanup. After a lost insert reply, retrying a keyed capture
returns the retained ID. An unkeyed retry may duplicate the record.
Migration version 5 adds `capture_key`, `capture_identity`, `capture_hash`,
`data_bytes` and a unique partial index on `capture_hash`.

## Reading summaries

`summary().byTopic` is a null-prototype record on both backends, so a topic named `__proto__`, `constructor` or `prototype` gets its own count. Read it with `Object.keys`, `Object.entries` or `Object.hasOwn`.
