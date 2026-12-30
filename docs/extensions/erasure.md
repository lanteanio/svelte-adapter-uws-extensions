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
    { redis }   // the client platform.redis uses
  ),
  platform   // the Redis handle the presence purge needs
});
```

Each store exposes `purgeUser(tenantId, userId)`. `createForgetStore`
attempts every store and returns removal counts by store on success.
If any store fails, the operation rejects. Realtime reports
`FORGET_STORE_FAILED`. Retry the erasure.

### Session erasure

Session erasure reads only the user's reverse index. Writes and TTL
refreshes update the index before the record, so the purge sees sessions
written or refreshed before its index read without scanning the keyspace.

A concurrent write can survive the purge. If it reuses a token being
erased, the session can lose its index field until its next refresh or expiry.

Redis scripting permission is required to check that each record still
belongs to the user before deleting it. A Redis failure, an unreadable or
unattributable indexed record, or a record that keeps changing causes
`code: 'ERASURE_INDEX_INCOMPLETE'` with `erasureIndexIncomplete: true`.
The purge revokes other reachable sessions first. If reading the index
itself fails, it revokes none. Repair the cause and retry.

With `forgetUserId`, session user IDs remain globally unique and `tenantId` does not partition this store; `forgetIdentity` erases exactly `(tenantId, userId)` instead ([tenant-qualified erasure identity](../tenant-erasure-identity.md)).

### Tenant scope and store configuration

Use `null` for the untenanted scope. For svelte-realtime, choose 1 to 64 ASCII letters, digits, `_` or `-`. Direct store calls also accept `.` and `:` within this limit, including `acme.com` and `acme:eu`. The scope is decided by a prefix match on the wire topic (`@t/<tenantId>/<topic>`), which is why `/` is refused: it would make tenant `a` and tenant `a/b` both match `@t/a/b/x`, and one tenant's erasure would reach another's rooms. A non-string is refused rather than coerced - on an erasure path a silent miss is worse than a loud failure, because the data was written under whatever representation the writer used. Stringify at the call site with that same representation.

The idempotency stores compare the whole tenant instead of a topic prefix. A direct `purgeUser` there refuses only `undefined` and `''`; a number matches its text, and `'a/b'` matches only results acquired with `'a/b'`. `createForgetStore` still refuses such an ID, so erase those results with the direct call.

- **Connection registry, rate-limit, presence, cursor** are keyed by (or derive) the userId directly, so `purgeUser` works with no extra configuration. A rate limiter erases its own buckets only: register every limiter keyed by the user. Registry deletes `conns:{userId}` unconditionally and broadcasts a `forget` event so every replica drops the user (a replica that held the user also deletes any row it still owns, so a restore racing the erasure does not survive it); presence and cursor scan their per-topic keys cluster-correctly (per-node scans, `execMultiSlot`), restricting erasure to `@t/<tenantId>/` topics for a tenant or to topics outside `@t/` for null.
- **Idempotency** finds only results acquired with `{ user, tenant }`. `live.idempotent` passes them; a direct `acquire` has to ([ownership and erasure](../idempotency-erasure.md)).
- **Stores whose payload is app-defined** - the distributed session, the dead-letter DLQ, the replay buffer, and the Postgres task runner - cannot see the userId inside your value, so each takes an optional `forgetUserId(payload) => userId`:

<!-- doc-code: ambient names="createDeadLetter,createDistributedSession,createReplay,createTaskRunner,pg,redis" -->
```js
const session = createDistributedSession(redis, { forgetUserId: (data) => data?.userId });
const dlq     = createDeadLetter(redis,         { forgetUserId: (rec) => rec.data?.userId });
const replay  = createReplay(redis,             { forgetUserId: ({ data }) => data?.userId });
const tasks   = createTaskRunner(pg,            { forgetUserId: (input) => input?.userId });
```

With the extractor, the session indexes each token per user at write time, the Redis DLQ / replay buffers scan their bounded collections at purge time, and the Postgres dead-letter / replay / task stores stamp a `user_id` column at write time and `DELETE WHERE` (tables forward-migrate via `ADD COLUMN IF NOT EXISTS`). Without it, `purgeUser` on those stores erases nothing, except the [room owner entries](#room-owner-entries) of a replay buffer. The extractor returns the user ID; a finite number or bigint counts as its text, so `live.forget('42')` finds `42`, and `null`, `undefined` or `''` means no user. For any other result the session store refuses the write, and the other stores keep the record without a user and [warn once](../errors.md#extensions-err-forget-user-id-invalid). The session store and the task runner also accept `forgetIdentity(payload) => ({ tenantId, userId })` instead, and the registry `identifyIdentity`: these store the exact tenant-qualified identity, erase only it, and reject with `legacyResidue: true` while records written without it may still hold the user ([tenant-qualified erasure identity](../tenant-erasure-identity.md)).

A replay buffer or dead-letter store created with neither a TTL (`ttlSeconds`, or `ttlMs` for dead letters) nor `forgetUserId` keeps payloads it can neither expire nor erase, and reports that once per process per store kind as a warning (see the [error reference](../errors.md#extensions-err-redis-replay-retention-unbounded)).

### Shared replay topics

A stream with `scope: 'shared'` uses one topic (`@s/<name>`) for all tenants,
so the topic does not say whose user wrote an event. With tenants, put the
author's tenant into the event on the server and set both extractors on the
Redis, Redis stream or PostgreSQL replay store:

<!-- doc-code: ambient names="createReplay,redis" -->
```js
const replay = createReplay(redis, {
  forgetUserId: ({ data }) => data.authorId,
  forgetTenantId: ({ data }) => data.authorTenant // null for an author without a tenant
});
```

`replay.sharedParticipantKeys` is then `true`. `purgeUser('acme', 'ann')` erases
the shared events of ann in `acme` and nobody else's, and `purgeUser(null, 'ann')`
only those of an ann without a tenant. On `@t/<tenantId>/` topics the tenant still
comes from the topic.

A publish to a shared topic rejects with a `TypeError` when the event names a user
but no valid tenant, because no erasure could find it. An event for which
`forgetUserId` returns `null`, `undefined` or `''` has no author and stays. That
differs from [shared dead letters](dead-letter.md#shared-outbound-webhooks), which
need an explicit `null`: a stream also carries events without an author, such as
the removal of a row by its ID.

Without tenants, `forgetUserId` alone is enough: `purgeUser(null, 'ann')` erases
ann's shared events by the user ID.

When the store finds a shared event of this user ID but cannot tell its tenant,
it keeps the event, erases everything else and rejects with `ERASURE_INCOMPLETE`,
`legacyResidue: true` and the count in `removed`. That happens

- for events stored before `forgetTenantId` was set. On Redis the extractor reads
  the stored event, so this affects only events without a tenant in their data;
  on PostgreSQL it affects every event stored with a user ID. The erasure
  succeeds once they have expired or newer events have pushed them out, or after
  `clearTopic` on that topic;
- for an erasure with a tenant on a store without `forgetTenantId`.

Versions before `forgetTenantId` miss shared events that a newer instance stored
with it in PostgreSQL. Update every instance before you set it.

### Room owner entries

A svelte-realtime room with `owner: true` announces each owner on its
`<topic>:owner` stream, and the replay buffer keeps these entries: event `set`
with `{ key, reason }`, where `key` is the owner's participant key. No code of
yours builds them, so the Redis, Redis stream and PostgreSQL stores recognize
them and never pass them to `forgetUserId` or `forgetTenantId`, neither on
publish nor during an erasure. An application event is treated the same way only
if it is a `set` with exactly these two fields, each a string or `null`, on a
topic that ends in `:owner`.

`purgeUser` erases every entry that names the user, in `@t/<tenantId>/` rooms as
well as in shared ones, where the key carries the tenant. Entries stored by
earlier versions are found too. A client that resumes across an erased entry
receives `truncated` and reloads the current owner.

An app with room owners therefore hands its replay store to `createForgetStore`
even when its own events hold no user IDs and it sets no `forgetUserId`:

<!-- doc-code: ambient names="createForgetStore,createReplay,redis,registry" -->
```js
const replay = createReplay(redis, { ttlSeconds: 3600 });
const store = createForgetStore({ registry, replay }, { redis });
```

Without an extractor the purge reads only topics that end in `:owner`.

### Data stored by 0.5

Stop every 0.5 server before you rely on an erasure. It keeps users in memory,
hears nothing of the erasure and writes them again.

For a Redis rate limit keyed by user ID, `purgeUser` also removes the
0.6.0-next.66 bucket for that user, tenant and refill mode. It leaves a
shared tenant allowance alone. Register each limiter whose buckets you
want to erase.

An erasure with 0.6 also covers what 0.5 left in the same stores:

| Store | What 0.5 left | Erased |
| --- | --- | --- |
| Redis replay, both storages | `replay:buf:<topic>`, `replay:streambuf:<topic>` | Yes, with `forgetUserId`. `clearTopic(topic)` deletes them too. |
| Presence, cursors, rate limits | Keys without `{` | Yes. They also expire by themselves. A cursor in a topic such as `{x}y`, which starts with `{` and does not end with `}`, only does that. |
| PostgreSQL replay and tasks | Rows whose `user_id` is null | Yes, if `forgetUserId` can read the row. The erasure asks it about each of these rows, so it reads all rows without a user. |
| PostgreSQL tasks with `forgetIdentity` | The same rows | No. The erasure rejects with `ERASURE_INCOMPLETE` while they exist. |
| Sessions | Sessions nobody has used since the upgrade | **No, and the erasure does not say so.** The first use on 0.6 makes a session findable. The others end `ttl` after their last use, 24 hours by default. |
| Idempotency, Redis and PostgreSQL | Results without a user | **No, and the erasure does not say so.** They expire, after 48 hours by default. |

The erasure takes every Redis key that starts with `replay:buf:`,
`replay:streambuf:`, `presence:` or `cursor:` for one of these stores. If your
application has keys of its own under such a name, give the client a `keyPrefix`.

If `forgetUserId` throws for an event or a task, it may be the user's. The
erasure then removes the rest and rejects with `ERASURE_INCOMPLETE`, every time
until that is repaired. On PostgreSQL the message names the table, how many rows
it is about and the first one. Let the function return `null` for a row that
names no user, as `({ data }) => data?.userId` does for an event without data. It
is asked again at each erasure, so old rows need no change. A row that no
function can read has to be deleted by hand.

For a user you have to erase right after the upgrade, repeat the erasure once the
last two have expired.

Without `forgetUserId` a replay store or task runner cannot tell whose data a row
holds, and an erasure leaves it, whichever version wrote it. In PostgreSQL this
counts the rows without a user, by topic:

```sql
SELECT topic, count(*) FROM svti_replay WHERE user_id IS NULL GROUP BY topic ORDER BY 2 DESC;
```

Rows of 0.6 whose event names no user count as well. Set `forgetUserId`, or
delete a topic's events with `clearTopic(topic)`.

### Deliveries in flight

An outstanding webhook can fail after `purgeUser` and put the erased
payload back into the queue. Both backends protect against this during
an erasure window. Both require the tenant format above and throw a
`TypeError` for invalid IDs, including the empty string.

| Backend | Protection |
| --- | --- |
| Redis | Before deleting, `purgeUser` writes a tombstone for the tenant and user. `forgetTombstoneMs` defaults to 10 minutes. |
| PostgreSQL | Capture and purge share a per-user lock and a fixed 10-minute window. See [Dead-letter store](dead-letter.md). |

On Redis, `add` drops a matching user's record if its topic belongs to the
purged tenant and its delivery started before the purge. Other tenants'
captures remain intact. Both timestamps use the shared Redis server clock,
even when the two operations run on different workers.

Deliveries started after the purge are unaffected. A delivery whose retries
outlast the tombstone can restore the payload. Keep `forgetTombstoneMs`
above the longest retry budget.

### Session and idempotency index lifetimes

Session and idempotency indexes use per-field `HPEXPIRE` on Redis 7.4+ / Valkey 9.0+. Older servers and [idempotency deadlines beyond the field expiry range](../idempotency-erasure.md#retention-and-failures) use a whole-key TTL. Qualified session erasure extends its index fence atomically without shortening a longer index TTL. This fallback also works on Redis 6.2.

Session index fields live one minute longer than their records. With the
extractor enabled, every refresh costs one extra index write. `touch` also
reads the record and `set` and `create` parse the serialized value.

| If the index write fails | What happens |
| --- | --- |
| `set`, `create` or `touch` | The call rejects without storing or extending the session. |
| `get` or lifecycle load | Returns the session without extending it. |

### Shared documents

CRDT documents are not purgeable here - merged edits in a shared document are not erasable per person; use svelte-realtime's `onForget` hook to delete app-owned documents.

### Stores without `purgeUser`

These modules can hold data of a user and `live.forget` does not reach them. Keep
personal data out of them, or remove it yourself from the `onForget` hook.

- `postgres/jobs` keeps the payload of a job in `svti_jobs` until the job is completed. A job whose last attempt failed stays in the table. Delete the rows of the user with SQL, or enqueue an ID instead of the data.
- `redis/smooth` keeps the last state of each entity by its key when `live.smooth({ snapshot: true })` is on. `live.forget` of `svelte-realtime` takes the person out of the snapshot of a room they are in. The snapshot of a room that is already empty expires three leases after the last write by default (`snapshotTtlMs`).
- `redis/alarm-store` and `postgres/alarm-store` keep the topic, the time and the handler's name and tenant of a pending alarm. A topic name can contain a user ID. Cancel such an alarm with `delete(topic, generation)`.
- `redis/groups` keeps the `meta` object of a group until `setMeta` replaces it or the unused group expires. The member entries hold a role and random IDs and expire.
- `createCompositeRateLimit` keeps counters under the keys you give it, and `redis/upgrade-bucket` under IP addresses. Both expire after the window and any ban. `reset(...)` removes one at once.
- `redis/revocation` keeps a keyed digest of the revoked identity, not the ID, so that late workers still close its sockets.
- `redis/forget-jobs` and `postgres/forget-jobs` keep the user ID of an erasure that is still open. Completing or abandoning the job removes it.
- `redis/crdt` relays the edits of [shared documents](#shared-documents).

## Confirm erasure on every worker

Use a Realtime build that exports `startForgetCluster`. A shared purge can remove stored rows while a replica still holds a connection or a pending push. Give every process that holds user state a stable slot. Configure the same stores, tenant rules and aggregate generations on each process. Use one backend for the whole deployment and await catch-up before accepting traffic.

For PostgreSQL, pass your existing `createPgClient` result as `pg`.

```js
import { createForgetClusterStore } from 'svelte-adapter-uws-extensions/postgres/forget-jobs';
import { onShutdown, startForgetCluster } from 'svelte-realtime/server';

const inbox = createForgetClusterStore(pg, {
  namespace: 'accounts_prod',
  workers: ['east_1', 'east_2']
});
await inbox.ready();
const slot = process.env.WORKER_SLOT;
const cluster = await startForgetCluster({ store: inbox, worker: slot });
onShutdown(() => cluster.close());
```

Register `cluster.close()` before anything that closes the database, and export the `shutdown` hook that `realtime()` returns. It gives the slot back on a normal stop. Without it the next start is refused, because the slot is still held.

A crash leaves the slot held as well. Take it over with this start call, but only if your supervisor makes sure that the old process is gone and starts no second one for the same slot:

<!-- doc-code: ambient names="inbox,slot,startForgetCluster" -->
```js
const cluster = await startForgetCluster({
  store: inbox,
  worker: slot,
  replace: (await inbox.owner(slot)) ?? undefined
});
```

Do not pass `replace` on every start. If two running processes share a slot, the later one takes it, and an erasure is then confirmed although the earlier one still holds the user's data.

With `CLUSTER_WORKERS` all threads read the same `WORKER_SLOT`, and each needs a slot of its own. See [worker threads](#worker-threads).

By default the `forget-cluster` migration creates `svti_forget_cluster` for ownership, `svti_forget_cluster_requests` for pending work and receipts, and `svti_forget_cluster_documents` for [erased documents](#erased-documents-and-open-pages). Set `table` to change the base name. For a runtime role without DDL privileges, run `migrate(pg, { store: 'forget-cluster' })` as the owner with the same table option and set `autoMigrate: false` on the store. Grant the runtime role SELECT, INSERT and UPDATE on all three tables and USAGE on the request sequence. Keep the tables logged and the sequence ascending with NO CYCLE and CACHE 1 so pooled connections preserve admission order.

For Redis or Valkey, pass the ioredis handle from `createRedisClient` (or a compatible Cluster handle) to Realtime. Enable persistence, disable eviction and allow scripting. The keys for one namespace share a hash slot.

```js
import { createRedisForgetClusterStore, onShutdown, startForgetCluster } from 'svelte-realtime/server';

const inbox = createRedisForgetClusterStore(client.redis, {
  namespace: 'accounts_prod',
  workers: ['east_1', 'east_2']
});
const slot = process.env.WORKER_SLOT;
const cluster = await startForgetCluster({ store: inbox, worker: slot });
onShutdown(() => cluster.close());
```

The start after a crash is the same as above.

With PostgreSQL and the Redis or Valkey store, a call for the same user, tenant and cascade joins the open job, even from a slot that has finished or when `maxPending` is full. The shared steps must agree. Object key order does not matter, array order does. Complete jobs opened with the older `begin` method before upgrading all workers together. The lookup covers jobs admitted by `beginOrJoin`. Keep writes fenced until all workers confirm. The original job keeps its time and generation token.

A failed step stays queued. Its worker tries again after one second and doubles the wait after each failure up to one hour. Other requests still run on the next poll. The worker reports `forget-cluster.needs-attention` once after 24 failures and keeps trying hourly. A restart resets the in-memory count. Starting the worker or calling `await cluster.drain()` tries every open request at once.

If you must give up an open job, keep writes fenced, stop serving traffic and close every consumer with `await cluster.close()`. The store refuses abandonment while any slot is held. Only after confirming that a crashed process is gone, release its stale slot with `await inbox.leave(slot, previous)`, using the UUID from `await inbox.owner(slot)`. From trusted maintenance code, call `await inbox.abandon(job)` on the same store. Save the reason and any receipts in your audit log first.

A result of `true` removes the intent, queues and receipts for this job and keeps the UUID retired. A result of `false` means no open job matched. Abandonment neither completes nor reverses an erasure. Status then returns `null`. Resolve the remaining erasure obligations before restoring traffic.

### Worker threads

Name one slot per thread and let each thread claim one from shared memory. The adapter's [`websocket.primaryInit`](https://github.com/lanteanio/svelte-adapter-uws/blob/main/docs/clustering.md) runs once before the threads start. For four threads:

```js
// src/lib/server/cluster.js, set as websocket.primaryInit
export default function primaryInit() {
  const workers = ['east_1', 'east_2', 'east_3', 'east_4'];
  return { workers, taken: new SharedArrayBuffer(4 * workers.length) };
}
```

In `init({ workerData })` of each thread (`workerData` is null without `CLUSTER_WORKERS`, as in development, so start no erasure cluster there):

<!-- doc-code: ambient names="workerData" -->
```js
const { workers } = workerData;
const taken = new Int32Array(workerData.taken);
const index = taken.findIndex((_, i) => Atomics.compareExchange(taken, i, 0, 1) === 0);
if (index < 0) throw new Error('No free erasure slot');
const slot = workers[index];
```

Create the store with these `workers` and start it with this `slot` as above. A thread that crashes keeps its position, so restart the whole process and use the start after a crash.

### Roster and requests

Use 2 to 128 distinct worker names. Each name and the namespace take 1 to 64 ASCII letters, digits, underscores or hyphens. To change the roster, stop new work, complete outstanding jobs, retire the old processes and start with a fresh namespace.

1. Stop the user's access and writes before calling `await live.forget(userId, { tenantId })`. The origin persists the request, handles shared steps and waits for all workers. Make those steps idempotent in case a worker stops between purging and confirming.
2. Save `result.job` and `result.workers` for audit. On `FORGET_INCOMPLETE`, keep writes blocked. If the error carries a job ID, check `await cluster.status(error.job)` before starting another request. A timeout leaves work pending. A null result can mean a missing or expired receipt and cannot establish success.
3. Workers poll every 250 ms by default. Call `await cluster.drain()` after reconnect for an immediate pass. Stop traffic and writers before `await cluster.close()`. A disconnected worker may still be running, so losing its connection is no reason to take its slot.

Protect storage and backups as sensitive data. Pending requests include the raw user, tenant and cascade until every slot confirms. Missing workers stay pending indefinitely. `maxPending` defaults to 1000 open requests. Final confirmation clears the payload. Receipt lookup expires after `receiptTtlSeconds` (default 86400). Each PostgreSQL poll clears up to 100 expired receipt details. Both backends permanently reserve each request UUID for deduplication, so budget for growth.

### Erased documents and open pages

A page keeps a copy of a shared document and uploads what the server lacks when it reconnects. If the erasure names documents, a Realtime build that supports it refuses pages from before the erasure. To know them after a restart too, it keeps one row per erased document in `svti_forget_cluster_documents`: a digest of the document name and two times. The rows hold no user data and are never deleted, because a page can come back after any time. A row and its index entry take about 220 bytes, so a million erased documents need about 220 MB. An older Realtime build leaves the table empty. Storing them can stop halfway when the database fails. Realtime then reports the worker as failed and repeats the whole step, which is safe.

Restore this table together with the other two. After restoring an older backup, run later erasures again, or pages from before them can bring the documents back.

## Cluster room state: owner succession and presence rosters

`live.forget` runs on ONE instance, but svelte-realtime's clustered room state lives in Redis for every instance: `__live-room-owner:<topic>` hashes (the owner role, the join order that decides succession, per-identity connection counts) and `__live-presence:<topic>` rosters. An erased user who owned a room through ANOTHER instance - or was merely a member there - is invisible to the forgetting instance's local purge: the room would keep the erased user as owner both live and on resume, and a leftover join-sequence field could even elect the erased user as a LATER succession's winner.

Pass the `createRedisClient` wrapper as `redis`. Realtime tells the store with
each erasure which client and key builder it writes rooms with, and the store
erases exactly those rooms, even when it was given a different client than
`platform.redis`. If that client has no `scan`, the store sweeps with its own
client, as it does for a version that names no writer. If several applications share one Redis, put a wrapper with
its own `keyPrefix` on `platform.redis` in each of them. Their rooms are then
separate, and an erasure in one leaves the others alone. Applications that put
the raw client there share the unprefixed rooms.

svelte-realtime `0.6.0-next.93` and earlier need the raw client on
`platform.redis`; with the wrapper there they keep rooms in each worker's memory
only. These versions do not name their writer and store rooms without the
wrapper's `keyPrefix`. When no writer is named, the store erases
the user from the prefixed and the unprefixed rooms. Applications that share one
Redis and use such a version also share the unprefixed rooms, so an erasure in one of them removes a member
with the same user ID there. Give each application its own Redis database or
server if their user IDs can collide.

Changing the prefix on `platform.redis` selects a different set of rooms. Stop the old workers
and handle any outstanding erasures in the old namespace before switching.
Restart workers together and have members rejoin to populate the new keys.
Later erasures miss the old rows until they expire, see
[the migration steps](../../MIGRATION.md#room-keys-when-platformredis-becomes-the-wrapper).

`purgeUser(tenantId, userId, cascade, context)` receives the writer as
`context.roomStore`, an object with the `redis` client and its `key(name)`
function. Composed stores get the same `context`. The store scans each Redis
master for both key families. It restricts
both operations to the purged tenant.

For a tenant that includes the rooms all tenants share (`@s/<name>`), whichever
server the user joined through. Members are stored there as
`@t/<tenantId>/<userId>`, so the same user ID in another tenant keeps its place.
The scan stays the same; each shared room and each shared roster costs one more
Redis command per tenant erasure, as a room of the tenant does.

- **Room ownership.** An atomic script for each room removes membership fields. If the erased user still owns the room, the script selects the member with the lowest join sequence or clears ownership for an empty room. Checking the owner inside the script avoids conflicting with a concurrent handoff.
- **Presence.** The store removes the user's fields from every roster, so remote-instance refs stop appearing in snapshots. A roster a still-connected remote instance later decrements self-heals to empty. Cursor-only publishers live in the same key family under the reserved control topic `__live-presence:\0cursors:<topic>` and are erased by the same sweep; the tenant scope applies to the wire topic behind the control prefix.

With `{ redis }` the resolved shape becomes the envelope `{ rowsAffected, ownerSuccessions, presenceTopics, cursorTopics }`: the counts carry two extra labels (`roomOwners`, `presenceRoster`) and each `ownerSuccessions` entry is `{ topic, owner, reason }` (`owner` null with reason `'vacated'` when the room emptied). In a shared room `owner` is the stored key, such as `@t/acme/bob`.

`presenceTopics` and `cursorTopics` are sorted, deduplicated wire topic names (tenant or shared prefix included, control prefix stripped) whose roster or cursor-publisher entry the sweep actually erased - a topic whose HDEL failed or removed nothing is not listed. They tell a caller which topics still need a presence leave or a cursor removal sent to peers.

Realtime consumes the owner changes and publishes each owner entry on the room's `:owner` stream through the replay buffer, so live subscribers on every replica and resumers see the successor. GDPR forgets are rare, so the O(rooms) scan needs no reverse index; without `{ redis }` nothing changes - the plain breakdown stays byte-identical.

Each room's eviction is independent and retry-safe: if one room hands off but a sibling room's transient error aborts the sweep, `purgeUser` still rejects (so the erasure retries) yet carries the already-committed successions (and the erased `presenceTopics` / `cursorTopics`) on the thrown error, so svelte-realtime announces the successions even on the failure path. The retry re-drives only the work that failed - committed work reports nothing the second time - so each succession reaches the wire exactly once and no owner change is lost under partial failure.
