# Aggregate reset generations

[Package overview](../README.md) | [Public entry points](public-entries.md)

`svelte-realtime` aggregates declared with `live.aggregate(..., { forget: 'reset' })` re-key their privacy noise each time `live.forget` resets them. By default each worker keeps that reset generation in memory: after the first erasure two workers publish differently noised values for the same aggregate, and a reader who sees both can difference the noise away. A restart also returns a worker to its first generation and its first noise.

`createAggregateGenerationStore` keeps one generation per aggregate topic in Redis, read and advanced by every worker, and implements the `AggregateGenerationStore` contract in svelte-realtime's `docs/aggregate-generations.md`.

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

A token is `{ namespace, sequence }`: `sequence` is a canonical decimal string, starting at `"1"` and one greater each time, never reused while the stored counter survives. It carries no user data. The store does not fan the erasure out to workers; the application does. `advanceGeneration(topic, token)` persists the larger of the topic's mark and the token, so a duplicate or an older token changes nothing and returns the current mark, and two workers advancing concurrently end at the same mark. `readGeneration(topic)` returns the mark, sequence `"0"` for a topic never reset.

## Storage and capacity

All state of a namespace shares the `{<namespace>}` hash tag, so it lives on one Cluster slot:

- `aggregate-generation:{<namespace>}:counter` holds the last issued sequence.
- `aggregate-generation:{<namespace>}:marks` is a hash of topic to mark.

Both sit under the client key prefix, never expire and grow only with the number of aggregate topics, not with erasures. Marks are kept while an aggregate is not registered, and are never evicted: when the namespace holds `maxTopics` marks (default 100000), advancing a new topic is refused with code `CAPACITY` while existing topics keep advancing. Issuance refuses at 2^128-1 with code `EXHAUSTED`. Each operation, reads included, is one Lua script, so a refused call writes nothing and a read always comes from the master, even with Cluster `scaleReads`. A key prefix whose first `{` opens an empty or unclosed hash tag would split the two keys across slots; on a Cluster it is refused at construction.

A Redis user needs `EVALSHA` and `EVAL`, and, because Redis checks the commands a script runs against the user's ACL, `GET`, `SET`, `HGET`, `HLEN` and `HSET`; with `durability: 'replicated'` also `WAIT`, and on a Cluster `ASKING` for an operation on a slot being migrated. Keys match `aggregate-generation:*` under the client prefix. Run Redis with `maxmemory-policy noeviction` (or keep this namespace out of eviction): an evicted counter or mark would let an erasure reuse noise. For the same reason, after any loss of this data (a lost dataset, a restore of an older backup, a changed key prefix) configure a new namespace on every worker instead of continuing under the old one.

## Durability

The contract asks that issued sequences and marks survive acknowledged writes, restarts and failover. That depends on how Redis runs:

- **Restarts.** Use AOF persistence; `appendfsync always` keeps every acknowledged write, `everysec` can lose the last second.
- **Failover.** Redis replicates asynchronously, so a failover can lose a write it acknowledged. With `durability: 'replicated'` the store sends every operation as one pipeline on a connection of its own: the script, then `WAIT minReplicas replicationTimeoutMs` (`minReplicas` default 1, `replicationTimeoutMs` default 1000, at least 1). The client routes both to the namespace's master over one connection, so WAIT confirms exactly that write, and a waiting confirmation holds up only the store's own operations; operations started in one turn share a pipeline and its WAIT. That connection, one more per store, is opened and handled like the replay buffers' own under the same option ([replicated replay durability](replay-durability.md)): it waits `replicationTimeoutMs` plus 5 seconds for a reply, never resends a command by itself after a reconnect, and follows the same redirects. An advance or read whose mark did not change writes that mark again first, so its confirmation also covers a mark another worker wrote and could not confirm. It rejects with code `REPLICATION` when fewer replicas acknowledged the write; the write itself has happened. On a Cluster, a redirect after a reshard or failover refreshes the client's slot map and sends the operation again, and an `ASK` for a slot being migrated sends it to the importing master; an operation still redirected after the Cluster's `maxRedirections` sends fails, and the caller retries it with the same token. Replicated reads write the mark back, so under `noeviction` at `maxmemory` they fail with OOM like every other write. A rejected `issueErasure` leaves a gap in the sequence, which is never reused; a rejected `advanceGeneration` is retried by the caller with the same token.
- **Backups.** Never restore an older counter or older marks under a namespace that has been used. Restore under a new namespace instead and configure it on every worker, which starts every aggregate from a fresh generation.

## Errors

Operations reject with an `Error` whose `code` is:

| `code` | Meaning |
|---|---|
| `INVALID` | The token is not an object, or its sequence is not a canonical decimal between 1 and 2^128-1. |
| `NAMESPACE` | The token belongs to another namespace. |
| `UNISSUED` | The token's sequence was never issued by this namespace. |
| `CAPACITY` | A new topic, while the namespace holds `maxTopics` marks. |
| `EXHAUSTED` | The sequence reached 2^128-1. |
| `CORRUPT` | A stored value is not a canonical sequence. |
| `REPLICATION` | `durability: 'replicated'` and fewer than `minReplicas` replicas acknowledged the write. |

Other rejections are the Redis error itself. svelte-realtime keeps an aggregate closed after a failed advance until the same or a newer token is retried successfully, and reports `FORGET_INCOMPLETE` to the caller.
