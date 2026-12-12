# Aggregate reset generations

[Package overview](../README.md) | [Public entry points](public-entries.md)

`svelte-realtime` aggregates declared with `live.aggregate(..., { forget: 'reset' })` re-key their privacy noise each time `live.forget` resets them. By default each worker keeps that reset generation in memory: after the first erasure two workers publish differently noised values for the same aggregate, and a reader who sees both can difference the noise away. A restart also returns a worker to its first generation and its first noise.

`createAggregateGenerationStore` keeps one generation per aggregate topic in Redis or PostgreSQL, read and advanced by every worker, and implements the `AggregateGenerationStore` contract in svelte-realtime's `docs/aggregate-generations.md`.

Call `aggregateGenerations.destroy()` when retiring a Redis store to close its owned replication connections. The shared Redis client stays available to other stores.

## Setup

```js
import { createAggregateGenerationStore } from 'svelte-adapter-uws-extensions/redis/aggregate-generations';
import { realtime } from 'svelte-realtime/server';

export const aggregateGenerations = createAggregateGenerationStore(redis, { namespace: 'myapp-aggregates' });

realtime({ privacySecret, aggregateGenerationStore: aggregateGenerations });
```

Configure it before the first aggregate loads, with the same `namespace` on every worker.

## Erasure tokens

Issue one token per logical erasure, store it with the erasure request before the erasure starts, and pass that same token to every worker and every retry:

```js
const aggregateErasure = await aggregateGenerations.issueErasure();
await saveErasureRequest({ userId, aggregateErasure });
// on every worker, and again on a retry:
await live.forget(userId, { tenantId, aggregateErasure });
```

A token is `{ namespace, sequence }`: `sequence` is a canonical decimal string, starting at `"1"` and one greater each time, never reused while the stored counter survives. It carries no user data. The store does not fan the erasure out to workers; the application does. `advanceGeneration(topic, token)` persists the larger of the topic's mark and the token, so a duplicate or an older token changes nothing and returns the current mark, and two workers advancing concurrently end at the same mark. `readGeneration(topic)` returns the mark, sequence `"0"` for a topic never reset. Both backends accept non-empty topic names of at most 1024 UTF-16 code units. Redis also requires well-formed Unicode. An invalid topic raises a `TypeError` and fails aggregate bootstrap. Both stores retain the full name of each marked topic indefinitely, including after the aggregate is removed.

## Redis storage and capacity

All state of a namespace shares the `{<namespace>}` hash tag, so it lives on one Cluster slot:

- `aggregate-generation:{<namespace>}:counter` holds the last issued sequence.
- `aggregate-generation:{<namespace>}:marks` is a hash of topic to mark.

Both sit under the client key prefix, never expire and grow only with the number of aggregate topics, not with erasures. Marks are kept while an aggregate is not registered, and are never evicted: when the namespace holds `maxTopics` marks (default 100000), advancing a new topic is refused with code `CAPACITY` while existing topics keep advancing. Issuance refuses at 2^128-1 with code `EXHAUSTED`. Each operation, reads included, is one Lua script, so a refused call writes nothing and a read always comes from the master, even with Cluster `scaleReads`. A key prefix whose first `{` opens an empty or unclosed hash tag would split the two keys across slots; on a Cluster it is refused at construction.

A Redis user needs `EVALSHA` and `EVAL`, and, because Redis checks the commands a script runs against the user's ACL, `GET`, `SET`, `HGET`, `HLEN` and `HSET`; with `durability: 'replicated'` also `WAIT`, and on a Cluster `ASKING` for an operation on a slot being migrated. Keys match `aggregate-generation:*` under the client prefix. Run Redis with `maxmemory-policy noeviction` (or keep this namespace out of eviction): an evicted counter or mark would let an erasure reuse noise. For the same reason, after any loss of this data (a lost dataset, a restore of an older backup, a changed key prefix) configure a new namespace on every worker instead of continuing under the old one.

## Redis durability

The contract asks that issued sequences and marks survive acknowledged writes, restarts and failover. That depends on how Redis runs:

- **Restarts.** Use AOF persistence; `appendfsync always` keeps every acknowledged write, `everysec` can lose the last second.
- **Failover.** Redis normally replicates asynchronously. A failover can lose an acknowledged `issueErasure()` or `advanceGeneration()`, move a mark backwards or reissue a sequence. After any failover that may have lost acknowledged writes, switch every worker to a fresh namespace.

- **Backups.** Never restore an older counter or older marks under a namespace that has been used. Restore under a new namespace instead and configure it on every worker, which starts every aggregate from a fresh generation.

### Replicated writes and reads

Set `durability: 'replicated'` to send each operation's script followed by
`WAIT minReplicas replicationTimeoutMs`. The client routes both to the namespace's
master over one connection. Operations started in one turn share a pipeline and
its `WAIT`. Confirmation covers that write at that moment. The replica promoted
later may still lack the write.

| Option | Default | Accepted values |
| --- | --- | --- |
| `minReplicas` | 1 | Positive integer replica count |
| `replicationTimeoutMs` | 1000 | Positive integer milliseconds |

Each store opens one extra connection, so waiting for confirmation blocks only
that store. As with [replicated replay](replay-durability.md), the connection
waits `replicationTimeoutMs` plus five seconds for a reply and never resends
commands automatically on reconnect.

An advance or read that leaves a mark unchanged rewrites it before `WAIT`.
This confirms even a mark another worker wrote but could not confirm. Replicated
reads can therefore fail with OOM under `noeviction` at `maxmemory`.

If too few replicas acknowledge the write, the operation rejects with code
`REPLICATION`. The write already happened. A rejected `issueErasure()` leaves
a permanent sequence gap. Retry a rejected `advanceGeneration()` with the same
token.

On a Cluster, a redirect after a reshard or failover refreshes the slot map
and resends the operation. An `ASK` during migration sends it to the importing
master. If redirects persist after `maxRedirections` sends, the operation fails.
Retry it with the same token.

A replicated Redis store admits up to 510 pending or in-flight operations on its namespace's primary. `svelte-realtime` starts its registered reset aggregates' bootstrap reads together and keeps a registration closed if its read is refused. When the store is idle, configure at most 510 reset aggregates per store for one synchronous startup wave. Other operations on that store use the same capacity. The separate `maxTopics` option caps retained marks, so it can exceed this startup limit.

## PostgreSQL

Import `createAggregateGenerationStore` from `svelte-adapter-uws-extensions/postgres/aggregate-generations` and pass your `createPgClient` connection and `{ namespace }`. All workers use the same primary, namespace and table. The namespace counter and retained topic count live in `svti_aggregate_generations`. Each row of `svti_aggregate_generations_marks` holds one topic's high-water mark. The optional `table` setting changes the base name and its `_marks` companion together.

Issuance and advances commit before returning. They lock the namespace row, so concurrent workers agree on the issued sequence, the current mark and admission under `maxTopics` (default 100000). At capacity, existing topics can still advance. The counter and marks use exact 39-digit decimals. Primary reads reject PostgreSQL standby connections.

By default, the first operation or `ready()` applies the migrations. To separate deployment and runtime permissions, run `migrate(owner, { store: 'aggregate-generations' })` over a direct or session-pooled connection, then configure the store with `autoMigrate: false`. For a custom `table`, pass its name to both. Grant the runtime role `SELECT`, `INSERT` and `UPDATE` on both tables, schema `USAGE` and `SELECT` on the migration ledger. Call `await store.ready()` before admitting traffic. See [PostgreSQL migrations and grants](postgres-support.md).

Writes request a synchronous WAL commit, retaining `remote_apply` if the session requires it. Keep PostgreSQL `fsync` enabled. For failover durability, configure synchronous replication and promote a standby that acknowledged all returned writes. The client waits up to five seconds for each query reply. PostgreSQL can commit locally before the synchronous standby acknowledges it. If that wait is canceled or the reply misses the client deadline, the store rejects the call even when the transaction already committed locally. An interrupted allocation can leave an unused sequence. Retry an interrupted advance with its original token. Retain the namespace counters, topic marks and migration ledger in the same backup. After recovery to an earlier point, configure a fresh namespace on every worker before serving traffic. See [recovery verification](recovery.md).

## Errors

Operations reject with an `Error` whose `code` is:

| `code` | Meaning |
|---|---|
| `INVALID` | The token is not an object, or its sequence is not a canonical decimal between 1 and 2^128-1. |
| `NAMESPACE` | The token belongs to another namespace. |
| `UNISSUED` | The token's sequence was never issued by this namespace. |
| `CAPACITY` | A new topic, while the namespace holds `maxTopics` marks. |
| `EXHAUSTED` | The sequence reached 2^128-1. |
| `CORRUPT` | A stored Redis value is not a canonical sequence. |
| `REDIS_REPLICATION_CAPACITY` | The replicated writer refused the operation before execution because it reached its pending-write or byte budget. The caller can retry. |
| `REPLICATION` | `durability: 'replicated'` and fewer than `minReplicas` replicas acknowledged the write. |

Backend failures reject with the underlying client error. svelte-realtime keeps an aggregate closed after a failed advance until the same or a newer token is retried successfully, and reports `FORGET_INCOMPLETE` to the caller.
