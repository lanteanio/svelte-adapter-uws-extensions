# Idempotency store

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Both durable stores honor `acquire(key, ttlSec)`: omit `ttlSec` to use the store's default retention, or pass a non-negative integer number of seconds. Zero retains the pending lease while work runs, then `commit()` releases it without caching the result. Concurrent `acquire(key, 0)` calls on the same store instance wait for that owner, at most `acquireTtl`, and receive the value it commits (the same object, not a copy), or `pending` if it aborts, fails to commit or is still running after `acquireTtl`; when the owner's own `acquire` fails, one waiter acquires the slot for the others, and a waiter rejects with the error of the second failed `acquire` it waits through instead of trying again itself, so a burst of duplicates against a failing backend costs two attempts. Callers on other instances or worker threads see `pending` and can acquire again once the owner releases the slot; use a `ttlSec` of at least 1 when duplicates can reach another instance. A stale owner cannot release or overwrite its successor's lease.

Caches the result of an effectful operation under a stable key so retries within `ttlSeconds` return the original outcome rather than re-executing. Use it for HTTP/RPC retries, webhook redeliveries, and any handler where the caller may legitimately repeat a request that must execute at most once - charge-customer, send-email, create-order.

The store exposes three states via `acquire(key)`:

- **acquired** - you own the slot. Run the work, then call `commit(result)` on success or `abort()` if the work failed.
- **pending** - another caller acquired the slot and has not committed yet. Decide locally whether to return a 409, retry later, or wait.
- **result** - a previous run committed. The cached value is returned.

Committed values are stored as JSON. A retry receives that JSON form, so a `Date` is a string and a top-level `undefined` is `null`; class instances and object identity are not preserved.

`acquireTtl` (default 60 seconds) bounds how long a pending slot holds the key after acquisition or the last successful renewal. Each `acquire` stamps the pending slot with a distinct owner token, and `commit`/`abort` act only on the slot they still own (see [Lease loss](#lease-loss-commit-after-expiry)). On `commit` the longer `ttlSeconds` (default 48 hours) governs the cache lifetime. In PostgreSQL that lifetime starts after the committing statement obtains the pending row lock. The maximum for either TTL, including a per-acquire override, is 2,251,799,813,685 seconds on both Redis and PostgreSQL.

The Redis and Postgres idempotency stores share the same contract, but the Redis store remembers a result only for as long as Redis keeps the key. After a restart without persistence, an eviction or a flush, a retry runs the operation again, and an owner that is still running gets `IDEMPOTENCY_LEASE_LOST` from `commit()`. Run Redis with persistence and `maxmemory-policy noeviction`, or use the Postgres store when a repeated operation is not acceptable. The adapter's in-memory `Dedup` plugin is a separate process-local message-ID deduplicator with a different contract; see [Pairing with the Dedup plugin](#pairing-with-the-dedup-plugin).

> **Authorization:** the idempotency key is whatever the caller passes. If your handler builds the key from a wire field without prefixing the trusted userId (e.g. `key: payload.clientOrderId`), one user can collide with another's slot and block their next legitimate request - or read their cached result if `acquire` returns the prior commit. Always encode trusted identity and validated input as separate key components - e.g. `JSON.stringify(['order', userId, payload.clientOrderId])`. See [Authorize every extension call](../operations/authorization.md).

### Setup (Redis)

```js
// src/lib/server/idempotency.js
import { redis } from './redis.js';
import { createIdempotencyStore } from 'svelte-adapter-uws-extensions/redis/idempotency';

export const idempotency = createIdempotencyStore(redis, {
  keyPrefix: 'idem:',
  ttlSeconds: 48 * 3600,    // result cache lifetime (48h)
  acquireTtl: 60     // pending-slot lifetime (60s)
});
```

Backed by a single Redis string per key. The acquire path is one Lua-script round trip.

### Setup (Postgres)

```js
// src/lib/server/idempotency.js
import { pg } from './pg.js';
import { createIdempotencyStore } from 'svelte-adapter-uws-extensions/postgres/idempotency';

export const idempotency = createIdempotencyStore(pg, {
  table: 'svti_idempotency',
  ttlSeconds: 48 * 3600,
  acquireTtl: 60,
  autoMigrate: true
});
```

The Postgres backend drains expired rows in bounded, jittered passes (maximum delay `cleanupInterval`, default 60s, 0 to disable). Stale pending rows clear over successive passes without manual intervention; [ownership, budgets and metrics](../postgres-retention.md).

PostgreSQL keys must fit both the 1,024 UTF-16 code unit limit and 2,692 UTF-8 bytes for the primary index on standard 8 KiB pages. User and tenant IDs together can use up to 2,684 UTF-8 bytes. Older compressed rows above the byte limits can still be read and purged. Use shorter inputs before renewing an expired entry. Keys and IDs must be well-formed Unicode without NUL characters. For composite keys use `JSON.stringify([tenant, user, requestId])` to keep components distinct. Invalid text is rejected before the database call and does not count against the circuit breaker.

Automatic migration creates the base table below; the versioned migrations add its constraints and later columns:

```sql
CREATE TABLE IF NOT EXISTS svti_idempotency (
  svti_idempotency_key TEXT        PRIMARY KEY,
  status               TEXT        NOT NULL,
  result               JSONB,
  expires_at           TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_svti_idempotency_expires_at ON svti_idempotency (expires_at);
```

The migration also adds `owner_token` (lease-token safety, below) and `user_id` / `tenant_id` (right-to-erasure) via `ADD COLUMN IF NOT EXISTS`, so an existing table forward-migrates on next boot.

### Usage

<!-- doc-code: ambient names="db,idempotency" -->
```js
// Wrap an effectful handler.  The caller passes a stable key per logical
// operation; identical retries return the cached result.
export async function placeOrder(input, ctx) {
  const idempotencyKey = JSON.stringify(['order', ctx.user.id, input.clientOrderId]);

  // The user and tenant let purgeUser() erase the result later.
  const slot = await idempotency.acquire(idempotencyKey, undefined, {
    user: ctx.user.id,
    tenant: null // or the tenant's ID
  });
  if (slot.acquired) {
    let order;
    try {
      order = await db.createOrder(input);
    } catch (err) {
      await slot.abort();
      throw err;
    }
    try {
      await slot.commit(order);
    } catch {
      console.warn('Order placed but caching the reply could not be confirmed');
    }
    return order;
  }
  if (slot.pending) {
    throw new Error('duplicate request in flight');
  }
  return slot.result;
}
```

Call `abort()` only when the work failed. Once the order exists, return it
even if `commit()` fails. Releasing the key could let an immediate retry
create a second order. Enforce uniqueness on the user and client order ID
in the database as well, since a pending lease eventually expires.

### Options

| Option | Default | Description |
|---|---|---|
| `keyPrefix` (Redis) | `'idem:'` | Prepended to every Redis key after the client keyPrefix; caller keys starting with `byuser:` are reserved ([key rules and existing data](../idempotency-keys.md) and [ownership migration](../idempotency-erasure.md)) |
| `table` (Postgres) | `'svti_idempotency'` | Table name |
| `ttlSeconds` | `172800` (48h) | Result cache lifetime in seconds, for an `acquire` without `ttlSec`. `live.idempotent` of svelte-realtime always passes its own, so set it [there](https://github.com/lanteanio/svelte-realtime/blob/dev/docs/idempotency.md#how-long-a-key-is-remembered) |
| `acquireTtl` | `60` | Pending-slot lifetime in seconds (anti-deadlock) |
| `maxResultBytes` | `262144` | Maximum JSON-encoded result size in bytes; `commit()` rejects larger values with `IDEMPOTENCY_RESULT_TOO_LARGE` without committing the slot |
| `autoMigrate` (Postgres) | `true` | Apply the versioned schema migrations automatically; `false` only validates an externally migrated schema on `ready()` ([readiness](../postgres-support.md#schema-transitions-and-readiness)) |
| `cleanupInterval` (Postgres) | `60000` | Maximum jitter delay between bounded expired-row passes in ms (0 disables); [retention limits](../postgres-retention.md) |
| `breaker` | - | Circuit breaker; bypassed when broken |
| `metrics` | - | Prometheus registry for the [idempotency counters](../reference/metrics.md#metrics-reference) |

### API

| Method | Description |
|---|---|
| `acquire(key, ttlSec?, { user, tenant }?)` | Returns `{acquired: true, commit, abort, renewAfterMs, renew}` or `{acquired: false, pending: true}` or `{acquired: false, result}` |
| `purge(key)` | Drop a single cached result |
| `purgeUser(tenantId, userId)` | Erase the results acquired with this user and tenant; `null` is the untenanted scope ([tenant rules](erasure.md#tenant-scope-and-store-configuration)) |
| `clear()` | Drop every key under the configured prefix / table |
| `destroy()` (Postgres only) | Stop the cleanup timer |

### Choosing acquireTtl

An acquired slot exposes `renewAfterMs` and `await slot.renew()`. A raw store
never starts a timer. If you do not renew, choose an `acquireTtl` longer than
the whole operation. For longer jobs, schedule the first renewal from the
start of acquisition and the next from the start of the previous renewal.
Use `renewAfterMs` (about one third of the lease, capped at 2,147,483,647 ms).
Allow for event-loop pauses and database latency when choosing the lease.

Renew only while the work or its commit is in progress. Stop on completion,
abort or a `false` reply. A false reply means the pending claim is gone.
A rejected renewal leaves ownership uncertain. Retrying `renew()` on that
same slot cannot revive an expired claim or extend another owner's lease.
A renewal does not change result retention or the local wait limit for
zero-retention calls.

### Lease loss (commit after expiry)

If the owner goes a full `acquireTtl` without a successful renewal, the pending slot expires and a **successor** retry can re-acquire the same key. The original owner must not then overwrite the successor's slot on `commit` or delete it on `abort` - that would re-run an at-most-once effect or resurface a stale result. Each `acquire` mints a distinct owner token (stored in the pending slot on Redis, an `owner_token` column on Postgres), and:

- **`commit()` compare-and-sets against it.** If the lease was lost, it rejects with `IdempotencyLeaseLostError` (`err.code === 'IDEMPOTENCY_LEASE_LOST'`) and writes nothing, leaving the successor's slot intact.
- **`abort()` compare-and-deletes against it.** If the lease was lost, it is a silent no-op - there is nothing of this owner's left to release.

Redis removes expired slots. In PostgreSQL, a first commit can still finish
after expiry if the row remains untouched. A second commit attempt after a
refused answer requires a live claim in both stores. Catch lease loss by
`code` on either backend.

<!-- doc-code: fragment reason="Handler body: slot and result come from the surrounding idempotent operation; return exits that handler." -->
```js
try {
  await slot.commit(result);
} catch (err) {
  if (err.code === 'IDEMPOTENCY_LEASE_LOST') {
    console.warn('The cache lease expired before the result could be saved');
  } else {
    console.warn('Could not confirm the cache write');
  }
}
return result;
```

### Interrupted operations

When the reply to `acquire()` is lost or `abort()` fails, the call rejects at once and the store releases the slot in the background, so that a retry does not have to wait for `acquireTtl`. The release is repeated [like that of a lock](../distributed-locks.md#interrupted-releases) and only removes a pending slot with the same owner token. A PostgreSQL store repeats one release at a time, so that an outage with many open slots does not use up the `maxInFlight` of its client. On Redis the [erasure registration](../idempotency-erasure.md#retention-and-failures) stays, because a delayed write could still arrive.

Once `commit()` was called, nothing is released in the background, not even after a failed `abort()`: the work may be done, and an early release would let a retry run it again.

### Pairing with the Dedup plugin

The adapter's in-memory `createDedup` plugin (`svelte-adapter-uws/plugins/dedup`) synchronously claims message IDs and exposes `claim` / `has` / `delete` / `size` / `clear`. This distributed idempotency store has a different contract: await `acquire` and handle its pending, cached-result, or acquired slot; acquired slots require `commit` or `abort`. Moving between them requires adapting the caller's control flow. Use the bundled plugin for process-local message deduplication and this store for cross-instance operation results.
