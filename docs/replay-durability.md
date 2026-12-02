# Replicated replay durability

[Redis replay](../README.md#replicated-durability) | [Migration guide](../MIGRATION.md)

`durability: 'replicated'` on the Redis replay buffers (sorted-set and stream) confirms every publish with `WAIT minReplicas replicationTimeoutMs` before the local broadcast. This page describes how a publish is confirmed, what each outcome means, and what the mode costs.

## How a publish is confirmed

`WAIT` counts the writes made before it on its own connection, on the server it runs on. A `WAIT` sent on another connection, or to another node of a Redis Cluster, answers at once with that node's replica count and confirms nothing. So the store sends each publish script and its `WAIT` together, in one pipeline, on a connection of its own:

- The connection is opened at the first replicated publish and serves every replicated publish of that store: through `client.duplicate()` on a standalone server, and as a duplicate of the Cluster with node options of its own on a Redis Cluster, closed when the Cluster it came from ends. A `WAIT` that waits on a lagging replica holds up only this connection, never the client the rest of the store shares.
- The connection waits `replicationTimeoutMs` plus 5 seconds for a reply, its socket included where the client sets a socket deadline, so the client never cuts a `WAIT` short; with `replicationTimeoutMs: 0` it gives up after 5 seconds. It never resends a command by itself after a reconnect: a `WAIT` resent without the writes in front of it would confirm nothing.
- The pipeline carries the topic's keys, which share one hash tag, so on a Redis Cluster the client sends the script and its `WAIT` to the topic's master over one connection, and the `WAIT` counts exactly the writes ahead of it.
- The publishes of one turn share a pipeline, and publishes that arrive while it is out join the next one for the same master. A burst pays one `WAIT` per master per round trip, and nothing waits for a window to fill.
- The first send of a script carries its text (`EVAL`), later sends its digest (`EVALSHA`). A master that answers `NOSCRIPT` (a Cluster master that has not seen the script yet, a failover, `SCRIPT FLUSH`) gets the text in the next pipeline, with a `WAIT` of its own; the `WAIT` behind the refusal is not used.
- A `MOVED`, `TRYAGAIN` or `CLUSTERDOWN` reply means the script did not run: the store refreshes its slot map and sends the write again, pausing 100 ms first unless the slot has moved for good (`MOVED`). An `ASK` reply, for a slot being moved to another master, sends `ASKING`, the write and its `WAIT` together to that master, over a connection to it that the store opens at the first such redirect, also when that master owns no slot yet. A write is sent at most as many times as the Cluster's `maxRedirections` (16 by default).
- A write whose keys span more than one slot (a `publishIdempotent` `producerId` with braces in it, on a Cluster) is refused alone with `CROSSSLOT`, as the server refuses the script; the writes sharing its pipeline go out unaffected.

## Outcomes

| Outcome | `publish()` | Broadcast | Breaker | Metric |
|---|---|---|---|---|
| At least `minReplicas` replicas acknowledged | resolves | yes, with the stored seq | success | `replay_replications_total` |
| Fewer replicas acknowledged within `replicationTimeoutMs` | throws `ReplicationTimeoutError` (`ack`, `minReplicas`, `timeoutMs`) | no | success | `replay_replication_timeouts_total` |
| The `WAIT` itself failed (connection lost, command deadline) | throws the `WAIT` error as it is | no | one failure | - |
| The writer reached its local capacity | throws a `RangeError` with code `REDIS_REPLICATION_CAPACITY` | no, including with local fallback enabled | unchanged | - |
| The script failed | throws `ReplayStorageError`, or falls back to local fanout under `localFanoutOnStorageFailure` | only on that fallback | one failure | - |

In the first three rows the entry is stored on the master: other instances replay it, and only the local broadcast is held back. That is why a failed `WAIT` never takes the `localFanoutOnStorageFailure` fallback, which exists for writes that did not reach storage.

A connection can close after Redis applies an ordinary publish and before the client receives its reply. The writer returns the error and disables ioredis's automatic Cluster pipeline retries on failover (`retryDelayOnFailover: 0`) and cluster-down (`retryDelayOnClusterDown: 0`), handling `CLUSTERDOWN` per write through its own bounded redirect loop. A custom `reconnectOnError` policy still reconnects the writer when requested. A caller that needs to retry delivery can use a stream-backed `publishIdempotent` with the same producer and request identifiers.

## Idempotent publish

A `publishIdempotent` retry that the dedup cache answers wrote nothing, so a `WAIT` behind it would confirm nothing. Under `replicated` the script writes the topic's seq counter back unchanged instead (`INCRBY` by 0, which keeps its TTL), and the `WAIT` behind that write confirms the stored entry, whichever instance wrote it: replication is ordered, so a replica that holds the later write holds the entry. The retry throws `ReplicationTimeoutError` until the entry reaches `minReplicas` replicas, then resolves `{ seq, isDuplicate: true }`. A retry never broadcasts.

## Cost and operations

- One more Redis connection per store created with `durability: 'replicated'` (one per master on a Cluster). Count it against `maxclients`. A Redis ACL user restricted by command needs `EVAL`, `EVALSHA` and `WAIT`, `INCRBY` for the idempotent retry above, and on a Cluster `ASKING` for writes to a slot being migrated.

- Per store, up to 510 queued and in-flight writes can target one owner and up to 4,096 can target all owners combined. Their keys and serialized arguments share an 8 MiB budget. An individually valid larger write can proceed alone on an idle store. Capacity returns when a write settles. A capacity refusal occurs before the publish script writes the entry, so the caller can retry it.

### Measured cost

Eight interleaved Linux measurement rounds used a fresh Node 24 process per configuration in balanced order. Each process published across 16 topics on one Redis primary with one replica, using 8,192 warm-up writes and 32,768 measured writes in batches of 64. The sequential measurements used 128 warm-up writes and 512 measured writes. The table gives the median of the process results.

| Writer | Sorted-set publishes/s | Stream publishes/s | Sequential sorted-set latency | Sequential stream latency |
|---|---:|---:|---:|---:|
| Shared writes followed by a separate keyless `WAIT` | 23,925 | 24,518 | 0.730 ms | 0.655 ms |
| Same-primary write-and-`WAIT` pipeline (unbounded queue) | 15,551 | 15,910 | 0.481 ms | 0.534 ms |
| Same-primary write-and-`WAIT` pipeline (with pending-work limits) | 15,582 | 14,760 | 0.548 ms | 0.515 ms |

Every configuration executed 32,768 publish scripts. Each same-primary pipeline issued 512 `WAIT` commands (one per batch of 64); the separate keyless `WAIT` path issued a median of 1,027 for sorted sets and 1,028 for streams. Comparing the medians above from the separate keyless `WAIT` path to the same-primary writer with pending-work limits, sequential latency fell by 24.9% for sorted sets (0.730 ms to 0.548 ms) and 21.4% for streams (0.655 ms to 0.515 ms), while 64-way concurrent throughput fell by 34.9% for sorted sets (23,925 to 15,582 publishes/s) and 39.8% for streams (24,518 to 14,760 publishes/s).

Isolating the pending-work limits against the unbounded same-primary writer on the same rounds changed paired concurrent throughput by +1.6% for sorted sets (interquartile range -3.2% to +2.7%) and -5.2% for streams (-14.3% to -2.9%), with Node CPU per stream publish changing by +1.0% (-4.7% to +8.5%) and primary CPU per stream publish by +5.0% (+1.2% to +25.4%).
