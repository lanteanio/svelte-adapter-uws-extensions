# CRDT documents (cluster coordinator)

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

`createCrdtCluster` makes `svelte-realtime`'s `live.doc` / `live.map` / `live.array` documents work across a cluster. With one server and one worker documents are correct without it; behind a load balancer, or on a single server with `CLUSTER_WORKERS` above 1, two editors of one document land on different instances, and without coordination the instances never converge and each overwrites the others' persisted snapshot. Wire the coordinator onto the platform the same way as the other Redis plugins and the realtime layer detects it and routes through it automatically:

<!-- doc-code: ambient names="platform,redis" -->
```js
// hooks.server.js (or wherever you wire the Redis bus)
import { createCrdtCluster } from 'svelte-adapter-uws-extensions/redis/crdt';

platform.crdt = createCrdtCluster(redis);   // bus.wrap forwards it; realtime picks it up
```

## How replicas converge

Each worker holds a replica of every document with local subscribers. It
serves reads and applies edits locally. Each update travels over
`{prefix}crdt:events` to the other workers, which merge the bytes into their
replicas and notify their subscribers. Merging is commutative and idempotent,
so delivery order and repeated updates do not affect the result.

**Cold joins.** The stored snapshot can lag behind live edits. A joining
worker loads it and broadcasts a state vector. Peers that hold the document
respond with the missing structures. The worker can safely merge both sources.

### Recovery after a lost update

Redis pub/sub delivers at most once. Redis can accept a publish while a peer
is disconnected. Updates can also fail at the publisher when Redis is down
or the circuit breaker refuses the call.

The coordinator records affected topics and resynchronizes them when a
subscriber rejoins, the breaker starts probing or closes, or a retry succeeds.
Retries back off from 1 to 30 seconds.

1. The worker asks every peer for its state. If peers may lack local edits,
   it also broadcasts its own state.
2. The request includes a SHA-256 digest of the worker's full state. A peer
   with the same digest sends an empty reply. A peer with a different digest
   sends its full state. The round ends when every peer has answered it, or
   when its time is up.
3. When digests differ, the worker broadcasts the merged state at the end of
   the round. A late reply can trigger another broadcast if the merged state
   differs from the reply. After a confirmed full-state broadcast, a late
   reply from that round or an earlier one triggers another only if it adds
   missing edits.

## Persisting snapshots

Redis grants a cooperative write lease per topic. A stalled `persist.store`
call can finish after the lease expires and overwrite a successor's snapshot.
A live peer with the missing edits can restore them on a cold join. Losing
the last copy makes recovery impossible. Have the backing store merge updates
atomically, or refuse a late write by its fence.

### Refusing a late write

`withPersistLease` and `persistWithLease` renew the lease while your callback
runs and hand it a `fence`, a number that grows with every lease of the topic.
Store it next to the snapshot and write only when it is larger. Also require
the revision that `load` read under the same lease. That stops a stalled writer
whose fence is larger because Redis lost its data and its clock was set back.

```js
import { pool } from './pg.js';

const revisions = new WeakMap();

export const persist = {
  async load(topic, { signal }) {
    const { rows: [saved] } = await pool.query(
      'SELECT state, revision FROM documents WHERE topic = $1', [topic]);
    revisions.set(signal, saved?.revision);
    return saved?.state;
  },
  async store(topic, bytes, { fence, signal }) {
    const revision = revisions.get(signal);
    const { rowCount } = revision === undefined
      ? await pool.query(`INSERT INTO documents (topic, state, fence, revision)
          VALUES ($1, $2, $3, 1) ON CONFLICT DO NOTHING`, [topic, bytes, fence])
      : await pool.query(`UPDATE documents SET state = $2, fence = $3, revision = revision + 1
          WHERE topic = $1 AND fence < $3 AND revision = $4`, [topic, bytes, fence, revision]);
    if (rowCount === 0) throw new Error('Another worker saved this document');
  }
};
```

`topic` is the primary key, and `fence` and `revision` are `BIGINT`. Fences skip
numbers. If you call `persistWithLease` yourself, pass `alwaysLoad: true` so that
`load` reads the revision before every write. Throw from `store` when no row was
written, or the caller takes the snapshot for saved. Redis keeps the last fence
for a day. After that, or after Redis lost its data, the next fence starts at the
server time in microseconds.

### How long a write can take

Both methods stop renewing after 120 seconds, or after `persistLeaseMs` if that
is longer. The signal aborts, the lease goes back so another worker can save, and
the call rejects with `CRDT_PERSIST_LEASE_LOST`. A write already sent can still
finish later, which is what the fence and the revision are for. Give your storage
calls a shorter deadline of their own. `svelte-realtime` stops its hooks after 60
seconds.

### When a write can proceed

The holder renews the lease only when storing. After a pause longer than
`persistLeaseMs` it must acquire a new lease. A new holder waits for a sync
round before writing. A renewal also waits if a round is already running.
`withPersistLease` and `persistWithLease` give the lease back after each
write. A worker that takes it again skips the sync round if no other worker
used these methods in between. It still merges the stored snapshot, because
`acquirePersist()` and a Redis failover can hide another writer.

The sync window is one third of `persistLeaseMs`, rounded down to at least
1 ms. Standalone Redis reports the recipient count through `PUBLISH`, so the
round can finish early when all peers reply. Redis Cluster has no such count.
There a worker waits out the window once after it connects. Later rounds end
when every worker that answered, or was heard since, has replied. A worker
that is gone costs one more full window. [Oversized documents](#documents-past-the-relay-limit)
require a reply from every peer.

For ordinary documents, a confirmed request lets the round finish when the
window closes. A lost or late reply does not block the write. The worker
merges the reply when it arrives or during another sync.

The coordinator rejects the write with `CRDT_RELAY_PENDING` while either
condition holds.

- Redis has yet to confirm a publish of local edits through the relay or a
  resync.
- After lost traffic, the worker could not ask its peers for updates. This
  covers an open breaker, a failed request and a missing Redis confirmation
  within the window.

### Checking the lease

`acquirePersist()` returns a boolean. `acquirePersistDetailed()` returns
`{ acquired, fresh }`. A new lease stays fresh across rejected sync attempts
and boolean calls. The first detailed call that acquires it returns
`fresh: true` so the document layer can merge the persisted snapshot before
replacing it.

Returning that result clears the flag. If the write can still fail or be
cancelled, track the pending merge until a store succeeds.

When `acquirePersist()` returns `false` or `acquirePersistDetailed()` reports
`acquired: false`, reject the replica's store hook so the replica retains
its edits and retries. The lease holder may have already unloaded the
document or missed an update while disconnected. Returning `false` from
the **store hook** lets the adapter unload the last copy. Use that result
only when you know the edits are durable elsewhere.

Give the error a numeric `retryAfterMs`, for example `1000`. In
`svelte-adapter-uws` releases after `0.6.0-next.99` the replica then asks for
the lease again after that time once nobody has the document open, not after
`debounceMaxWait`. An explicit `persistNow()` waits for the lease until its
`timeout`.

Keep a waiting replica available for merges and returning visitors. If the
document is erased, drop the replica and cancel its retries on every worker
so a delayed write cannot recreate it.

### Redis outages

Even after all subscribers leave, the worker retains the replica and its
unstored edits. The document layer reports each failed write through `onError`
and retries every `max(1s, debounceMaxWait)`. It releases the replica after
the first successful store. Budget memory for every document that users can
leave during an outage and monitor failed writes.

## Protecting the relay

Use a Redis deployment you control. Isolate the channel with a dedicated
instance, ACLs or network access controls. The coordinator limits message
size before parsing, checks the envelope shape and namespaces the channel
with the key prefix. Those checks do not provide confidentiality.

- Subscribers can read document updates in cleartext.
- Peers trust the originating worker to authorize each edit. A publisher
  can inject updates or request the full document through a sync request.

Use the same prerelease on all workers. The bus carries updates in version 2 envelopes with base64 payloads. See [the CRDT upgrade steps](../../MIGRATION.md#redis-crdt-bus-envelopes).

The coordinator drops incompatible frames and reports
[`redis.crdt.version.mismatch`](../errors.md#extensions-err-crdt-version)
once, and again only after a minute without an incompatible frame. The diagnostic gives the peer
version, the expected version and the coordinator's cumulative `dropped`
count. It includes no document names or content.

## Coordinator options

| Option | Default | Behavior |
| --- | --- | --- |
| `persistLeaseMs` | `6000` | Lease duration in milliseconds. Keep it above the document's `debounceWait`. |
| `maxEnvelopeBytes` | `1048576` | Maximum size of each relay message. Use the same value on all workers. |
| `breaker` | Optional | While open, blocks publishing. Refused topics resync on recovery. |
| `onError` | Optional | Reports subscription failures and each failed relay handler. Reports `RELAY_ENVELOPE_TOO_LARGE` once per affected document while held. |

### Relay handlers

A handler that throws or rejects triggers `onError` once. The listener keeps
delivering frames even if `onError` itself throws or rejects. The redacted
[`redis.crdt.handler.failed`](../errors.md#extensions-err-crdt-handler)
diagnostic appears on the first failure and again after a quiet minute.

Call `sendSyncReply` synchronously inside `onSyncRequest`, because the
coordinator also uses that handler to read the local replica. If the handler
returns a promise, the reply to a resync request goes out once it fulfills. A
handler that fails sends no reply.

### Multipart delivery

Updates and full document states larger than one envelope travel as base64
parts. The receiver reassembles them under these limits.

| Resource | Limit |
| --- | --- |
| Buffered parts across senders | 64 MiB |
| Envelopes in progress | 256 |
| Buffered parts from one sender | 48 MiB |

When full, the receiver divides the available space evenly among senders with
buffered parts. The sender furthest above its share gives up an envelope.
For the arriving sender, the receiver drops the incoming envelope. For
another sender, it drops that sender's least complete envelope. The receiver
resyncs the affected topic.

## Documents past the relay limit

A document exceeds the limit if the part count times the part size exceeds
48 MiB of base64 (a little under 36 MiB of state), or the topic name leaves
no room for a part header. Split large documents to stay below the fixed
part limit. Raising `maxEnvelopeBytes` on all workers helps only when the
topic name leaves too little room.

A worker that cannot send its local state must check **before every write**
that all peers hold the same state or no state. It counts all subscribers
other than itself once it receives its own request.

| Backend | How the coordinator counts subscribers |
| --- | --- |
| Standalone Redis | Uses the recipient count from `PUBLISH`. |
| Redis Cluster | Sums `PUBSUB NUMSUB` across every node before and after the request and uses the larger total. |

A missing node count or peer reply prevents that write. The coordinator
retries on the next attempt. An unrelated subscriber on `{prefix}crdt:events`
blocks writes for as long as it stays subscribed.

### When a restart is necessary

If peers report different states or a sync request or reply cannot fit, the
affected workers cannot reconcile the document. The sender and the requester
it was answering reject `acquirePersist` with `CRDT_RELAY_PENDING` until
restart. The `cause` is `RELAY_ENVELOPE_TOO_LARGE`. This also applies if the
requester already has every edit, because the peer cannot confirm equality.

The coordinator reports the document once through `onError`. The document
layer still reports every failed store attempt. Shrinking the document or
disconnecting all subscribers does not release its memory. **Restarting
loses edits that were never stored.** A worker still holding the failure
can send it to a restarted worker and block that worker again. Coordinate
restarts across all affected workers.
