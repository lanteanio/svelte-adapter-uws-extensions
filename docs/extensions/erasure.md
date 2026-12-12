# Right to erasure (`live.forget` durable layer)

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Erasure leaves sockets connected. To end access as well, invalidate the credentials
and explicitly [revoke the identity](../redis-revocation.md#erasure-and-revocation)
before calling `live.forget`. The revocation registry tracks every matching socket,
including devices that no longer own the connection registry's routing entry.

svelte-realtime's `live.forget(userId)` erases a user from the framework's in-memory state on its own; to erase the user's DURABLE rows across a cluster, compose the backend stores you already wired into one store via `createForgetStore` and hand it to `configureForget`. Aggregates declared with `forget: 'reset'` also need one reset generation shared by every worker, or each worker re-keys its privacy noise on its own and two workers' values can be differenced: pass `createAggregateGenerationStore(redis, { namespace })` from `svelte-adapter-uws-extensions/redis/aggregate-generations` or its PostgreSQL counterpart from `svelte-adapter-uws-extensions/postgres/aggregate-generations` as `realtime({ aggregateGenerationStore })`, and see [aggregate reset generations](../aggregate-generations.md) for issuing erasure tokens, capacity and durability. Configure `jobs: createForgetJobStore(client)` to retain erasure requests and resume interrupted shared steps. See [Redis erasure jobs](../redis-erasure-jobs.md) or [PostgreSQL erasure jobs](../postgres-erasure-jobs.md).

```js
import { createForgetStore } from 'svelte-adapter-uws-extensions/forget-store';
import { configureForget } from 'svelte-realtime/server';

configureForget({
  store: createForgetStore(
    { registry, idempotency, presence, cursor, session },
    { redis: platform.redis }
  ),
  platform   // the Redis handle the presence purge needs
});
```

`createForgetStore` attempts every store even if one fails, then rejects if any failed (svelte-realtime maps that to `FORGET_STORE_FAILED` - retry the erasure), and returns a per-store removal-count breakdown. Each store exposes `purgeUser(tenantId, userId)`:

Session erasure reads only the purged user's reverse index. Every session write and TTL refresh updates that index before the record, so it covers every session written or refreshed before the purge reads the index, and the purge never scans the keyspace; a session written while its user's purge runs can survive that purge, and when it reuses a token the purge was erasing it also loses its index field until its next refresh or expiry. An indexed record is deleted only while its stored value still names that user, which needs Redis scripting permission. Redis failures, unreadable or unattributable records in that user's index, and records that keep changing during the purge reject with `code: 'ERASURE_INDEX_INCOMPLETE'` and `erasureIndexIncomplete: true` after the user's other reachable sessions are revoked (none are when the index read itself fails); retry after repair. With `forgetUserId`, session user IDs remain globally unique and `tenantId` does not partition this store; `forgetIdentity` erases exactly `(tenantId, userId)` instead ([tenant-qualified erasure identity](../tenant-erasure-identity.md)).

**`tenantId` format.** Use `null` for the untenanted scope. For svelte-realtime, choose 1 to 64 ASCII letters, digits, `_` or `-`. Direct store calls also accept `.` and `:` within this limit, including `acme.com` and `acme:eu`. The scope is decided by a prefix match on the wire topic (`@t/<tenantId>/<topic>`), which is why `/` is refused: it would make tenant `a` and tenant `a/b` both match `@t/a/b/x`, and one tenant's erasure would reach another's rooms. A non-string is refused rather than coerced - on an erasure path a silent miss is worse than a loud failure, because the data was written under whatever representation the writer used. Stringify at the call site with that same representation.

- **Connection registry, idempotency, rate-limit, presence, cursor** are keyed by (or derive) the userId directly, so `purgeUser` works with no extra configuration. Registry deletes `conns:{userId}` unconditionally and broadcasts a `forget` event so every replica drops the user (a replica that held the user also deletes any row it still owns, so a restore racing the erasure does not survive it); presence and cursor scan their per-topic keys cluster-correctly (per-node scans, `execMultiSlot`), restricting erasure to `@t/<tenantId>/` topics for a tenant or to topics outside `@t/` for null.
- **Stores whose payload is app-defined** - the distributed session, the dead-letter DLQ, the replay buffer, and the Postgres task runner - cannot see the userId inside your value, so each takes an optional `forgetUserId(payload) => userId`:

<!-- doc-code: ambient names="createDeadLetter,createDistributedSession,createReplay,createTaskRunner,pg,redis" -->
```js
const session = createDistributedSession(redis, { forgetUserId: (data) => data.userId });
const dlq     = createDeadLetter(redis,         { forgetUserId: (rec) => rec.data?.userId });
const replay  = createReplay(redis,             { forgetUserId: ({ data }) => data.userId });
const tasks   = createTaskRunner(pg,            { forgetUserId: (input) => input.userId });
```

With the extractor, the session indexes each token per user at write time, the Redis DLQ / replay buffers scan their bounded collections at purge time, and the Postgres dead-letter / replay / task stores stamp a `user_id` column at write time and `DELETE WHERE` (tables forward-migrate via `ADD COLUMN IF NOT EXISTS`). Without it, those stores are a documented no-op. The session store and the task runner also accept `forgetIdentity(payload) => ({ tenantId, userId })` instead, and the registry `identifyIdentity`: these store the exact tenant-qualified identity, erase only it, and reject with `legacyResidue: true` while records written without it may still hold the user ([tenant-qualified erasure identity](../tenant-erasure-identity.md)). A replay buffer or dead-letter store created with neither a TTL (`ttlSeconds`, or `ttlMs` for dead letters) nor `forgetUserId` keeps payloads it can neither expire nor erase, and reports that once per process per store kind as a warning (see the [error reference](../errors.md#extensions-err-redis-replay-retention-unbounded)).

The Redis and Postgres dead-letter stores also close the in-flight-delivery race (the Postgres store under a per-user lock with a fixed 10-minute window, see [Dead-letter store](dead-letter.md); the rest of this paragraph describes Redis): a webhook whose delivery was already running when `purgeUser` swept the store would otherwise re-insert the erased payload when it fails moments later. `purgeUser` writes a forget tombstone for the user in the purged tenant scope (server time at purge, a window set by `forgetTombstoneMs`, default 10 minutes) before deleting, and `add` drops a record of that user whose topic is in that scope and whose delivery started before that purge; another tenant's capture for the same user id is kept. Both dead-letter stores require the direct store tenant format above and throw a `TypeError` for invalid ids, including the empty string. The purge time and the delivery start are compared on the shared Redis server clock, so it holds across a cluster where the delivering and purging instances differ. A delivery started after the purge is unaffected. The residual: a single delivery whose total retry duration outlives the tombstone window resurrects the payload once the tombstone expires - raise `forgetTombstoneMs` above your max retry budget to close it.

The session and idempotency per-user indexes stay in lockstep with their entries, with per-field `HPEXPIRE` on Redis 7.4+ / Valkey 9.0+ and a whole-key sliding TTL fallback on older servers. Qualified session erasure extends its index fence atomically without shortening a longer index TTL; this fallback also works on Redis 6.2. Every path that slides an entry's TTL - `set`, `get`, `touch`, a lifecycle load - refreshes its index field too. A session index field is written or refreshed before its record is written or slid and lives one minute longer than the record; `set`, `create` and `touch` reject rather than store or extend a session whose index write failed, while `get` and lifecycle loads return the session without extending it. A session kept alive by activity therefore always remains addressable by `purgeUser`, at the cost of one extra index write per refresh, one read per `touch`, and one parse of the serialized value per `set` or `create`, when the extractor is configured. CRDT documents are not purgeable here - merged edits in a shared document are not surgically erasable; use svelte-realtime's `onForget` hook to delete app-owned documents. Needs `svelte-realtime >= 0.6.0-next.51`.

## Confirm erasure on every worker

Use a Realtime build that exports `startForgetCluster`. A shared purge can remove stored rows while a replica still holds a connection or a pending push. Give every process that holds user state a stable slot. Configure the same stores, tenant rules and aggregate generations on each process. Use one backend for the whole deployment and await catch-up before accepting traffic.

For PostgreSQL, pass your existing `createPgClient` result as `pg`.

```js
import { createForgetClusterStore } from 'svelte-adapter-uws-extensions/postgres/forget-jobs';
import { startForgetCluster } from 'svelte-realtime/server';

const inbox = createForgetClusterStore(pg, {
  namespace: 'accounts_prod',
  workers: ['east_1', 'east_2']
});
await inbox.ready();
const cluster = await startForgetCluster({ store: inbox, worker: process.env.WORKER_SLOT });
```

By default the `forget-cluster` migration creates `svti_forget_cluster` for ownership and `svti_forget_cluster_requests` for pending work and receipts. Set `table` to change the base name. For a runtime role without DDL privileges, run `migrate(pg, { store: 'forget-cluster' })` as the owner with the same table option and set `autoMigrate: false` on the store. Grant the runtime role SELECT, INSERT and UPDATE on both tables and USAGE on the request sequence. Keep both tables logged and the sequence ascending with NO CYCLE and CACHE 1 so pooled connections preserve admission order.

For Redis or Valkey, pass the ioredis handle from `createRedisClient` (or a compatible Cluster handle) to Realtime. Enable persistence, disable eviction and allow scripting. The keys for one namespace share a hash slot.

```js
import { createRedisForgetClusterStore, startForgetCluster } from 'svelte-realtime/server';

const inbox = createRedisForgetClusterStore(client.redis, {
  namespace: 'accounts_prod',
  workers: ['east_1', 'east_2']
});
const cluster = await startForgetCluster({ store: inbox, worker: process.env.WORKER_SLOT });
```

Use 2 to 128 distinct worker names. Each name and the namespace take 1 to 64 ASCII letters, digits, underscores or hyphens. To change the roster, stop new work, complete outstanding jobs, retire the old processes and start with a fresh namespace.

1. Stop the user's access and writes before calling `await live.forget(userId, { tenantId })`. The origin persists the request, handles shared steps and waits for all workers. Make those steps idempotent in case a worker stops between purging and confirming.
2. Save `result.job` and `result.workers` for audit. On `FORGET_INCOMPLETE`, keep writes blocked. If the error carries a job ID, check `await cluster.status(error.job)` before starting another request. A timeout leaves work pending. A null result can mean a missing or expired receipt and cannot establish success.
3. Workers poll every 250 ms by default. Call `await cluster.drain()` after reconnect for an immediate pass. Stop traffic and writers before `await cluster.close()`. A crashed process keeps its slot. Only after confirming it has stopped, read `await inbox.owner(slot)` and pass that UUID as `replace` to the successor's `startForgetCluster`. A disconnected worker may still be running.

Protect storage and backups as sensitive data. Pending requests include the raw user, tenant and cascade until every slot confirms. Missing workers stay pending indefinitely. `maxPending` defaults to 1000 open requests. Final confirmation clears the payload. Receipt lookup expires after `receiptTtlSeconds` (default 86400). Each PostgreSQL poll clears up to 100 expired receipt details. Both backends permanently reserve each request UUID for deduplication, so budget for growth.

## Cluster room state: owner succession and presence rosters

`live.forget` runs on ONE instance, but svelte-realtime's clustered room state lives in Redis for every instance: `__live-room-owner:<topic>` hashes (the owner role, the join order that decides succession, per-identity connection counts) and `__live-presence:<topic>` rosters. An erased user who owned a room through ANOTHER instance - or was merely a member there - is invisible to the forgetting instance's local purge: the room would keep the erased user as owner both live and on resume, and a leftover join-sequence field could even elect the erased user as a LATER succession's winner.

Pass the same client to `platform.redis` and `createForgetStore`. With
`createRedisClient({ keyPrefix: 'app:' })`, pass the wrapper to both so room
writes and erasures use `app:`. If your rooms use a raw ioredis instance,
pass that instance to both. Its own `keyPrefix` still applies.

Changing the prefix selects a different set of rooms. Stop the old workers
and handle any outstanding erasures in the old namespace before switching.
Restart workers together and have members rejoin to populate the new keys.

`purgeUser` scans each Redis master for both key families. It restricts
both operations to the purged tenant.

- **force-evicts the user from every room-owner hash** with one atomic per-room script: the membership fields are removed unconditionally, and where the user held the owner role the script picks the successor by the same rule as a normal leave (the remaining member with the lowest join sequence) or clears the role when the room emptied. The ownership check runs inside the script, so a room whose owner already changed concurrently is skipped without a conflicting handoff.
- **removes the user's presence-roster fields** from every roster, so remote-instance refs stop appearing in snapshots. A roster a still-connected remote instance later decrements self-heals to empty. Cursor-only publishers live in the same key family under the reserved control topic `__live-presence:\0cursors:<topic>` and are erased by the same sweep; the tenant scope applies to the wire topic behind the control prefix.

With `{ redis }` the resolved shape becomes the envelope `{ rowsAffected, ownerSuccessions, presenceTopics, cursorTopics }`: the counts carry two extra labels (`roomOwners`, `presenceRoster`) and each `ownerSuccessions` entry is `{ topic, owner, reason }` (`owner` null with reason `'vacated'` when the room emptied). `presenceTopics` and `cursorTopics` are sorted, deduplicated wire topic names (tenant prefix included, control prefix stripped) whose roster or cursor-publisher entry the sweep actually erased - a topic whose HDEL failed or removed nothing is not listed. They tell a caller which topics still need a presence leave or a cursor removal sent to peers; no released svelte-realtime version reads them yet. svelte-realtime `>= 0.6.0-next.87` publishes each owner entry on the room's `:owner` stream through the replay buffer, so live subscribers on every replica and resumers see the successor; on older versions the erasure still runs but the counts report as 0 and no successor is announced, so pair the option with the matching realtime floor. GDPR forgets are rare, so the O(rooms) scan needs no reverse index; without `{ redis }` nothing changes - the plain breakdown stays byte-identical.

Each room's eviction is independent and retry-safe: if one room hands off but a sibling room's transient error aborts the sweep, `purgeUser` still rejects (so the erasure retries) yet carries the already-committed successions (and the erased `presenceTopics` / `cursorTopics`) on the thrown error, so svelte-realtime announces the successions even on the failure path. The retry re-drives only the work that failed - committed work reports nothing the second time - so each succession reaches the wire exactly once and no owner change is lost under partial failure.
