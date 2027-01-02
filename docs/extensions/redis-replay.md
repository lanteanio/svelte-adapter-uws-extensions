# Replay buffer (Redis)

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Redis-backed counterpart to the core `createReplay` plugin. Storage operations such as `publish`, `since`, and `seq` return promises; await them and handle backend failures when replacing the synchronous in-memory buffer. Messages survive restarts and are shared across instances.

Sequence numbers are incremented atomically via a Lua script (`INCR` + `ZADD` + trim in a single `EVAL`), so concurrent publishes from multiple instances produce strictly ordered, gap-free sequences per topic. When the buffer exceeds `size`, the oldest entries are removed inside the same Lua script - no second round trip required.

For a single store instance, successful publishes to one topic are stored and handed to the platform in call order, even when the caller does not await them. This includes the first events after expiry or eviction. For several instances, Redis assigns sequences in the order it receives the appends. Live delivery across processes can reach a subscriber in a different order.

The guarantee assumes a working connection and no command retries. During a Cluster slot move (`MOVED`, `ASK`, `TRYAGAIN`) or after `SCRIPT FLUSH`, the driver can resend a refused command behind a later event. Check the sequence and use [replay recovery](../replay-topics.md) to fill gaps.

### Detecting missing history

On a counter-numbered topic, a replay needs every sequence after the
client's last position through the stored counter. Position 0 starts
at sequence 1. If any entry is unavailable, the client needs a full reload.

Missing history includes a trimmed buffer, expired entries, entries removed
by `purgeUser` and corrupt entries counted in `replay_corruptions_total`.
The gap can be at either end or in the middle, even when the counter
has advanced but the buffer is empty.

The store sends `truncated` on `__replay:{topic}` before any `msg` events.
The final `end` also carries `truncated: true`. Every `msg` and `end` echoes
a supplied `reqId` to distinguish concurrent requests.

To repair corrupt entries, call `clearTopic(topic)`. It drops the buffer
and gives the topic a new epoch so resuming clients reload. The
[recovery verifier](../recovery.md) counts these entries.

### Authorization and gap checks

> **Replay authorization.** Grant the socket access to the topic before calling `replay()`. The Redis and PostgreSQL stores use the adapter's `authorizeReplay` contract. A request that arrives during a subscribe waits for it to settle. The socket must hold the topic before and after `platform.checkSubscribe(ws, topic, { requireGrant: true })`, including when wire-subscribe authorization is disabled. A refusal sends `denied` on `__replay:{topic}` and resolves without a watermark. The adapter limits each socket to 64 concurrent requests and omits string request IDs longer than 256 UTF-16 code units. Forward client replay frames to the store so it can resolve pending subscriptions and return a terminal response. Use `resumeHook()` for adapter-managed recovery on subscribe, including plugin-owned topics. See [Authorize every extension call](../operations/authorization.md).

A narrower probe, `gap(topic, lastSeenSeq)`, returns `{ truncated, missingFrom }` for SSR loaders choosing between an incremental fetch and a full reload. On a counter-numbered topic it checks only the next seq, `lastSeenSeq + 1`. `gap(topic, 0)` always returns `{ truncated: false, missingFrom: null }` because a client with no position loads in full. At a nonzero position on a vacant topic, `gap()` reports truncation because the store cannot continue that cursor. The same goes for a position above the stored counter, for example after Redis lost data.

Wire `replay()` on an empty topic sends a plain `end` when the request omits the epoch. A stale epoch produces a single terminal `rehydrate` with the current epoch, or `epoch: null` if the store has no generation. Carry the epoch and use `read()` to verify that the store can continue a cursor. Await `publish()` for an explicit storage, retention and live-delivery result on either backend. [Replay publish outcomes](../replay-publish-outcomes.md)

### Aggregate vs broadcast topics

Replay buffers track one sequence per topic, so the topic boundary is also the gap-detection boundary. Map topics to **aggregates** (`auction:a1b2`, `chat:room-7`, `doc:abc123`) rather than broadcast channels (`auctions:all`, `chat:everyone`). With one topic per aggregate, the buffer size budget covers a real history window per aggregate and gap detection is meaningful: if a client missed seq 14 of `chat:room-7`, you know exactly which room to refetch. With one broadcast topic, a hot aggregate can rotate the buffer past every other aggregate's history within seconds, so any reconnecting client looks "truncated" even when the aggregate they care about hasn't changed in an hour.

### Setup

```js
// src/lib/server/replay.js
import { redis } from './redis.js';
import { createReplay } from 'svelte-adapter-uws-extensions/redis/replay';

export const replay = createReplay(redis, {
  size: 500,
  ttlSeconds: 3600  // expire after 1 hour
});
```

### Usage

<!-- doc-code: ambient names="db,replay" -->
```js
// In a form action or API route
export const actions = {
  send: async ({ request, platform }) => {
    const data = Object.fromEntries(await request.formData());
    const msg = await db.createMessage(data);
    await replay.publish(platform, 'chat', 'created', msg);
  }
};
```

The buffer publishes the sequence and generation from the same durable write. Keep the `seq` and `epoch` of each numbered live frame together. A topic reset can reuse a sequence under a different generation. Pass the bus-wrapped platform (`bus.wrap(platform)`) to reach the clients of the other instances; on a multi-worker adapter that is required, because the adapter only accepts an external seq when something other than its own relay fans the frame out (see [Multi-worker adapters](pubsub.md#multi-worker-adapters)). A frame published without a buffer seq, such as the fallback `localFanoutOnStorageFailure` can attempt after a confirmed refusal, carries `seq: false`: a local counter value could move a client's watermark past entries the buffer still holds.

<!-- doc-code: ambient names="db,replay" -->
```js
// In +page.server.js
export async function load() {
  const messages = await db.getRecentMessages();
  return { messages, seq: await replay.seq('chat') };
}
```

<!-- doc-code: ambient names="replay" -->
```js
// In hooks.ws.js - replay() authorizes the topic and answers `denied` itself
export async function message(ws, { data, platform }) {
  const msg = JSON.parse(Buffer.from(data).toString());
  if (msg.type === 'replay') {
    await replay.replay(ws, msg.topic, msg.since, platform, msg.reqId, msg.epoch, msg.event);
    return;
  }
}
```

`msg.event` is the name of the last message the client saw. `platform.publish()` numbers its messages apart from the buffer, so a client that saw one last names a number the buffer does not know. `replay()` then answers `truncated` instead of skipping what lies below that number. It answers the same when that last message has been trimmed or erased. Send typing notices and other messages the buffer should not keep on a topic of their own.

### Session resumption (`resumeHook`)

The adapter calls the `resume` hook when a reconnecting client subscribes again and names the last sequence it saw of each topic (`lastSeenSeqs`). `resumeHook()` returns a hook function that drives gap-fill across every topic the client cared about. It needs a second line, so that subscribers learn the epoch of the store:

<!-- doc-code: ambient names="createReplay,redis" -->
```js
// src/lib/server/replay.js
export const replay = createReplay(redis);
```

```js
// src/hooks.ws.js
import { replay } from '#lib/server/replay.js';

export function init({ platform }) {
  // One server. With a Redis bus instead: platform.replay = replay, before the bus is activated.
  platform.topicEpoch = () => undefined;
}

export const resume = replay.resumeHook();
```

Without the line in `init`, a page that subscribed before the store's first publish or recovery on this server keeps the adapter's epoch for the topic. It ignores the numbers of the store, so after an interruption it asks for nothing and gets no marker either, until it is loaded again. If you have an `init` already, put the line before its first `await`. In TypeScript write `() => undefined as never`, because the adapter declares a number.

The returned hook accepts at most `MAX_RESUME_TOPICS` (10,000) own topics from the client's `lastSeenSeqs`, stops enumerating as soon as it detects overflow, and authorizes every accepted topic before any epoch-cache or store work. An oversized frame resumes only its accepted prefix, increments the label-free `replay_resume_topic_overflows_total` counter, and emits a throttled operator warning; client-controlled topic names never become metric labels. Per-topic buffer truncation detection still happens inside `replay()` - a client whose buffer rolled gets a `truncated` event on `__replay:{topic}` so it can do a full reload for that aggregate while other topics continue with incremental gap-fill.

Each topic costs one read of the store, which compares the epoch and returns the missed events together. Clients that come back together share these reads: who asks for a topic while a read of it is under way waits for the next one, which answers all of them. `read()`, and `since()` with an epoch, share in the same way, and every caller gets its own objects.

Each resume runs at most 16 replay calls at a time. If one fails, the hook sends that topic an `end` frame with `truncated: true` so the client can reload it. The hook keeps successful watermarks for other topics. It reports `EXTENSIONS-ERR-RESUME-REPLAY-FAILED` at most once per minute per hook.

The hook also detects a topic whose seq space was **reset** since the client last saw it - a `clearTopic`, a `clear()`, or a botched reshard that drops the keys all restart the seq counter at 1. A topic dropped past `maxTopics`, or whose events expired, [goes on with its number and epoch](../replay-topics.md#the-topic-limit) for 24 hours. A client that missed one of its events gets `truncated`.

Each topic carries an epoch in a shared `replay:epoch:{topic}` key, co-located with `replay:seq:`/`replay:buf:` under the same hash tag so it travels with the slot on a reshard. As in the adapter, the epoch is an opaque random 32-bit integer compared only for equality, drawn when the seq space is created or recreated and never equal to the epoch it replaces; it carries no time and no count. After an [event that was not stored](../replay-publish-outcomes.md#when-an-event-is-lost) the topic gets a new one and keeps its events. The optional fifth argument `{ seq }` uses the application's sequence. See [topic limits, epochs and caller numbering](../replay-topics.md).

The client tracks the epoch it last saw per topic and presents it back on resume; the hook compares it to the stored one. On a match it gap-fills as above. On a mismatch it skips gap-fill for that topic and emits a `rehydrate` event on `__replay:{topic}` carrying `{ epoch }` (or `{ epoch: null }` when no generation exists in the store, such as a non-replay topic or immediately after `clear()`), telling the client to drop its stale offset and re-read from scratch rather than be served the new, lower seq numbering as if it continued the old one. If the client presents a nonzero offset with a matching epoch above the stored sequence counter (including a vacant generation at sequence 0), `replay()` reports truncation (`truncated` and `end` with `truncated: true`) instead of claiming the client is caught up.

**Subscribe acknowledgements without store reads.** Neither Redis bus reads the replay store on subscribe, so a replay-store outage, slow store or open circuit breaker never rejects or blocks subscriptions. Attach `platform.replay = replay` on each worker before activating the bus. Initial `subscribed` acknowledgements then omit `epoch`, so the client adopts the stored generation from the first numbered live frame rather than locking onto a cold `0` or a stale cached value. Publishing through the store or running the resume hook also enables this on that worker. On reconnect, `resumeHook()` passes the store-confirmed generation (or omits `epoch` when absent) to the `subscribed` acknowledgement that follows on the same connection. Without a bus, the `init` line of the example above does the same; `resumeHook()` still supplies the confirmed generation on reconnect.

A worker that exports only `resume: replay.resumeHook()` recognizes a replay topic once it receives a stored publish from another worker. Both buses send the stored sequence and epoch without an extra marker. An ordinary publish with an explicit `epoch`, for example from the adapter's in-process replay, carries `"r":0` in the Redis envelope and leaves the native generations of the platform alone. The receiver remembers up to 50,000 such topics; past that it omits the initial `epoch` for every topic of the worker. A topic it has not received yet is acknowledged with the native generation, so attach the store on receive-only workers too.

`bus.wrap(platform).topicEpoch(topic)` reads the replay cache (`0` for a topic this worker has not observed) and never consumes the generation held for an acknowledgement. To install it on a connection, assign `ctx.platform.topicEpoch = wrapped.topicEpoch` without binding it, so it sees the subscribing connection. Do not bind `replay.cachedEpoch` directly to `platform.topicEpoch`.

Read the stored epoch directly with `replay.currentEpoch(topic)` (async) or its in-process cache via `replay.cachedEpoch(topic)` (sync). The compare is strictly additive: a topic the client presents no epoch for is always treated as a match, so a client or deployment that never adopted the epoch resumes exactly as before.

The hook resolves the **covered watermark** - `{ [topic]: highestSeqCovered }` for every topic it gap-filled - and the adapter's replay-to-live cutover reads that return value. The adapter buffers live frames published while the resume is in flight (past the store read, before the connection joins live fan-out) and flushes them after cutover, skipping every frame the gap-fill already delivered: with the watermark the dedup boundary is exact, so a publish landing inside the resume window arrives exactly once - no gap, no duplicate.

Replayed frames travel on `__replay:{topic}` (`msg`, `truncated`, `rehydrate`, and `end`), not on `{topic}` itself. A plain `on(topic)` store does not apply that gap-fill: listen to `on('__replay:' + topic)` directly, or use `onReplay()`, which applies both the initial replay and reconnect gap-fills in order.

`replay()` itself resolves the same watermark for one topic: the highest seq it delivered, or `sinceSeq` when the client was already current and the stored seq counter confirms it. It resolves `undefined` when the replay was denied - and when the presented offset exceeds the counter, because the offset is client-controlled wire input and an unverifiable claim must never become a trusted watermark (frames below it would be silently skipped at the flush).

A topic the hook did not gap-fill (a `rehydrate` mismatch, a denied replay, an unverifiable offset) is absent from the map, and the adapter falls back to its conservative pre-window floor for it.

To run other work on reconnect as well, call the hook from your own `resume` and return its result, so the cutover dedup stays exact. The adapter calls `resume` for every subscribe frame that asks for missed events, and a client with many topics sends several, so this work can run more than once per reconnect. Do not call `replay.replay()` there: it waits for the subscription, and a subscribe with recovery completes only after `resume` has returned.

<!-- doc-code: ambient names="replay" -->
```js
const replayResume = replay.resumeHook();

export async function resume(ws, ctx) {
  const covered = await replayResume(ws, ctx);
  // ... your own resume work alongside replay
  return covered;
}
```

The same `resumeHook()` and the same reset-detection are available on the Postgres backend; the contract is uniform across all three backends (Redis sorted-set, Redis stream, and Postgres). Postgres keeps the per-topic epoch in an `epoch` column on the `svti_replay_seq` row rather than a separate key, written in the same statement as the seq, but `currentEpoch` / `cachedEpoch` / the `rehydrate` marker behave identically. See [Replay buffer (Postgres)](postgres-replay.md).

### Options

| Option | Default | Description |
|---|---|---|
| `storage` | `'sortedset'` | Backend: `'sortedset'` (default) uses ZADD; `'stream'` uses XADD. See [Stream backend](#stream-backend). |
| `size` | `1000` | Messages kept per topic. The stream store keeps at least that many and can hold [some more](#stream-backend). |
| `ttlSeconds` | `0` | Key expiry in seconds (0 = never). All per-topic keys, including the epoch, share a deadline. Idle expiry follows the last publish by `ttlSeconds` plus up to 5%, capped at 250 ms extra. Fresh writes reuse a deadline only if every key has the full TTL left. Duplicate idempotent retries leave the deadline alone. |
| `maxTopics` | `100` | Max topics holding replay state, as in the core plugin; past it the least recently used topic (publishes and reads count) loses its events. Set it above the number of topics in use at the same time. One cap for every instance sharing the key prefix, the store being the one buffer. See [topic limits, epochs and caller numbering](../replay-topics.md). |
| `maxDataBytes` | `262144` | Per-message payload cap, applied by every replay backend (Redis sorted-set, Redis stream, Postgres) so the contract does not differ by which one a deployment runs. Rejects with `ReplaySerializationError`, and the pages of the topic [load again](../replay-publish-outcomes.md#when-an-event-is-lost); on the Postgres store `publishBatch` enforces it too. Must be a positive integer - `NaN` and `0` are refused rather than silently disabling the cap. |
| `durability` | - | Set to `'replicated'` for per-publish replication signalling. See [Replicated durability](#replicated-durability). |
| `minReplicas` | `1` | Minimum replicas that must ack (only with `durability: 'replicated'`). |
| `replicationTimeoutMs` | `1000` | Replication timeout in ms. `0` waits indefinitely at Redis. The store closes its writer connection if the reply misses the client deadline of `replicationTimeoutMs` plus 5 seconds. |
| `forgetUserId` | - | `({ topic, event, data }) => userId`: names the author of an event so that `purgeUser` can erase it ([right to erasure](erasure.md)) |
| `forgetTenantId` | - | `({ topic, event, data }) => tenantId`, or `null` for an author without a tenant. Needed beside `forgetUserId` for [shared topics with tenants](erasure.md#shared-replay-topics); setting both makes `sharedParticipantKeys` true |

### Stream backend

`storage: 'stream'` dispatches to a Redis Streams implementation (`XADD`/`XRANGE`) instead of the default sorted-set one. Same external contract - the same `publish` / `seq` / `gap` / `since` / `replay` / `clear` methods, same `durability: 'replicated'` mode, same metrics. Three changes under the hood:

- Listpack encoding is more compact than sorted-set encoding for typical message shapes - meaningfully smaller memory for buffers in the thousands of entries per topic.
- Stream IDs are `<seq>-0` where `seq` is the same INCR counter the sorted-set backend uses. `XRANGE` against `(seq-0` filters natively by sequence number, so range queries skip the app-side scan the sorted-set backend does for some paths.
- Redis removes old stream entries in whole blocks. A topic keeps at least `size` events and can hold up to 99 more, with the default `stream-node-max-entries` of 100. When the number matters, as in a list of the last ten, cut it yourself: `(await replay.since('chat', 0)).slice(-10)`.

<!-- doc-code: ambient names="createReplay,redis" -->
```js
const replay = createReplay(redis, {
  storage: 'stream',
  size: 10000
});
```

Both backends use the same seq-counter key (`{prefix}replay:seq:{topic}`), epoch key (`{prefix}replay:epoch:{topic}`), last-use key (`{prefix}replay:used:{topic}`) and topic registry, but different buf-key prefixes (`replay:buf:{topic}` for sorted-set, `replay:streambuf:{topic}` for stream), so they can coexist on the same Redis without WRONGTYPE collisions. A single topic should pick one backend at startup and stay there; to switch an existing topic, use [`migrateReplayToStream`](#migrating-a-sorted-set-buffer-to-stream-storage).

Each stream entry stores only the `event` and `data` fields. The topic is not stored per entry - it is already the per-topic stream key, so writing it into every entry would be a redundant value (Redis stream `SAMEFIELDS` dedups field *names* but never *values*). The reader recovers the topic from the key, and entries written by older versions that still carry a `topic` field are read back unchanged.

Stream replay requires Redis 6.2+ or Valkey 7.2+. Reads use an exclusive `XRANGE` lower bound to return events after the caller's last sequence number.

**Persisted-envelope versioning:** stored replay entries are self-describing and independent of the frozen binary wire protocol. Redis sorted-set members are `{v: 1, seq, event, data}` JSON, Redis stream entries carry a `v: 1` field next to `event` and `data`, and Postgres stores row columns. A Redis reader treats an absent `v` (entries written before the field existed) as version 1 and drops an entry with any other version as a gap, counted by `replay_corruptions_total`. A schema change raises `v` and upcasts older versions on read, so history persisted with an unbounded `ttlSeconds: 0` retention stays readable without migration.

### Migrating a sorted-set buffer to stream storage

`migrateReplayToStream(client, options?)` copies an existing topic's buffer from the default sorted-set storage to the stream storage. Because both backends share the `replay:seq:{topic}` and `replay:epoch:{topic}` keys, it copies only the message buffer - the seq high-water and the reset epoch are already correct for the stream backend, so resume-by-seq and resume-by-epoch keep working across the switch.

<!-- doc-code: ambient names="redis" -->
```js
import { createReplay, migrateReplayToStream } from 'svelte-adapter-uws-extensions/redis/replay';

// Migrate every sorted-set topic, capping each target stream at 10000 entries.
const { migrated, skipped } = await migrateReplayToStream(redis, { size: 10000 });
// migrated: [{ topic, entries, highWaterSeq }, ...]
// skipped:  [{ topic, reason: 'target-exists' | 'error', error? }, ...]

// Then point the deployment at the stream backend:
const replay = createReplay(redis, { storage: 'stream', size: 10000 });
```

It is non-destructive (the source sorted set is left in place - delete it yourself after verifying), idempotent per topic (a re-run skips a topic whose target stream already has entries), and discrete-command so it works on Redis Cluster.

| Option | Default | Description |
|---|---|---|
| `topics` | (all) | Migrate exactly these topics. Omitted: discover every sorted-set buffer via a cluster-aware `SCAN`. |
| `size` | `1000` | `MAXLEN ~` cap for the target stream. Match the `size` you pass to `createReplay`. |
| `force` | `false` | When the target already has entries, `UNLINK` it and re-migrate (recovery from a crashed run) instead of skipping. |
| `dryRun` | `false` | Report the plan without writing anything. |

A run that crashes mid-topic leaves a partial target stream; re-run with `force` (or pass that topic in `topics`) to repair it. The entry IDs change shape (a sorted-set score becomes a `<seq>-0` stream ID), so this is an opt-in switch rather than a transparent format change - migrate, verify, then point `createReplay` at `storage: 'stream'`.

### Idempotent publish (stream backend only)

The first `publishIdempotent` after a connection opens or reconnects can wait for an `INFO` probe for hash field expiry. Later writes to the same topic wait behind that probe. Once the capability is known the store sends the append directly.

For producers that need at-most-once semantics under retry, the stream backend exposes `publishIdempotent`:

<!-- doc-code: ambient names="createReplay,order,platform,redis" -->
```js
const replay = createReplay(redis, { storage: 'stream' });

const { seq, isDuplicate } = await replay.publishIdempotent(platform, 'orders', 'created', order, {
  producerId: 'order-service',
  requestId: order.clientOrderId  // stable per-operation id supplied by the caller
});
```

On a fresh `(producerId, requestId)` tuple, the call performs the same INCR + XADD + broadcast as `publish()` and stashes `seq` in a per-(producer, topic) dedup hash. On a repeat tuple within `idempotencyTtl` (default 48 hours), the call returns the cached seq, skips the XADD, and skips the local broadcast - the original publish already broadcast to live consumers, and reconnecting consumers pick the entry up via `replay()` from the buffer. The `seq` counter only advances on fresh writes, so duplicate retries do not introduce gaps that would trigger false-positive truncation events on consumers.

The dedup cache key is `{prefix}replay:idmp:<producerId>:{<topic>}`. The braces around the topic are literal. When a producer ID containing `{` would route that hash to another Cluster slot, Redis uses `{prefix}replay:idmp2:{<topic>}:<pair>` instead. The suffix is `JSON.stringify([topic, producerId])`. Include both forms in exact-key ACLs. The same `requestId` can be reused across topics. Override the TTL per call via `opts.idempotencyTtl`, or globally via `idempotencyTtl` on `createReplay`. The duration in seconds must fit within 70,368,744,177 seconds. With field expiry the absolute deadline must also fit in 46 bits of Unix time in milliseconds. The store rejects an excessive deadline before appending.

On Redis 7.4+ / Valkey 9.0+ each dedup entry carries its own per-field TTL (`HPEXPIRE`), so the cache's memory bound is per entry - a busy producer's old request ids age out individually. On older servers the store detects this once and falls back to a whole-key sliding `EXPIRE`: still correct dedup, but the hash is then bounded by "time since that producer's last publish" rather than per entry.

This pairs with the durable task runner (`postgres/tasks`): a task that publishes to the replay buffer can pass its task id as `requestId` so worker-crash retries don't double-publish.

### Replicated durability

For loss-sensitive flows (audit logs, financial events) opt in with `durability: 'replicated'`. `publish()` confirms each write with `WAIT minReplicas replicationTimeoutMs` on the master that took it: the write and its WAIT go out in one pipeline on a connection of the store's own, so the confirmation holds on a Redis Cluster too, and a burst shares one WAIT per master ([how a publish is confirmed](../replay-durability.md)). Call `replay.destroy()` to close the buffer's replication sockets during teardown. If fewer than `minReplicas` replicas ack within the timeout, `publish()` returns `indeterminate` with a `ReplicationTimeoutError` and skips the local broadcast - the data is on the master only, and broadcasting would commit live consumers to state that could be lost if the master fails before replicas catch up.

<!-- doc-code: ambient names="order,platform,redis" -->
```js
import { createReplay, ReplicationTimeoutError } from 'svelte-adapter-uws-extensions/redis/replay';

const replay = createReplay(redis, {
  durability: 'replicated',
  minReplicas: 1,
  replicationTimeoutMs: 1000
});

const result = await replay.publish(platform, 'orders', 'created', order);
if (result.outcome === 'indeterminate' && result.error instanceof ReplicationTimeoutError) {
  console.warn('Replica acknowledgements', result.error.ack, result.error.minReplicas);
  // Reconcile the existing entry before retrying.
} else if (result.outcome !== 'committed') {
  console.warn('Replay publish', result.outcome, result.phase);
}
```

Once the write succeeds, the entry is in the buffer on the master. An ordinary `publish()` retry can append a second entry. For retryable writes, use stream-backed `publishIdempotent` with the same producer and request IDs. A dedup hit still runs WAIT and throws `ReplicationTimeoutError` until enough replicas acknowledge the entry. WAIT command errors count as breaker failures. A response with too few acknowledgements reports `ReplicationTimeoutError` and leaves the breaker healthy.

### API

All methods except `cachedEpoch` are async (they hit Redis). The core plugin's `publish` / `seq` / `read` / `since` / `replay` / `clear` / `clearTopic` / `currentEpoch` / `cachedEpoch` keep their names and arguments (including optional `{ seq }` on `publish` and `epoch` on `read`/`since`/`replay`); `gap`, `purgeUser`, `resumeHook` and, on the stream backend, `publishIdempotent` are additions:

| Method | Description |
|---|---|
| `publish(platform, topic, event, data, options?)` | Store + broadcast; optional `{ seq }` uses caller numbering ([caller numbering](../replay-topics.md#caller-numbered-topics)). Returns a [publish outcome](../replay-publish-outcomes.md). |
| `seq(topic)` | Current sequence number |
| `gap(topic, lastSeenSeq)` | Probe for a buffer gap. Returns `{ truncated, missingFrom }` |
| `read(topic, sinceSeq, epoch?)` | Atomic `{ events, seq, epoch, complete }` snapshot; establishes an expiring vacant generation when empty (pass validated topic names) |
| `since(topic, seq, epoch?)` | Messages after a sequence. With an `epoch`, `null` when it does not match the topic's generation or a message after the sequence is gone, also if newer ones are left. Load the state again then |
| `replay(ws, topic, sinceSeq, platform, reqId?, epoch?)` | Send missed messages to one client. A stale `epoch` emits one `rehydrate` with the optional request ID and the current epoch (`null` if absent) |
| `currentEpoch(topic)` | Stored seq-space generation, an opaque random 32-bit integer; an empty topic receives an expiring vacant generation adopted by its first publish |
| `cachedEpoch(topic)` | Sync read of the epoch from the in-process cache (`0` until observed in this process) |
| `clear()` | Delete all replay data, epochs and the topic registry, one whole topic at a time; a topic published during or after the call starts a new epoch |
| `clearTopic(topic)` | Clear one topic. A written topic starts a new epoch. An empty topic keeps its current epoch |
| `purgeUser(tenantId, userId)` | Erase one user's [room owner entries](erasure.md#room-owner-entries) and, with `forgetUserId`, buffered messages; returns the count removed, or rejects with `ERASURE_INCOMPLETE` (with `removed`) on storage, decode or extractor failure, and on a Redis Cluster [while a master is missing](../operations/failure-handling.md#work-that-has-to-reach-every-master), and while a [shared event](erasure.md#shared-replay-topics) of that user names no tenant |
| `resumeHook()` | Returns a hook for the WebSocket `resume` export; see [Session resumption](#session-resumption-resumehook) |
| `publishIdempotent(platform, topic, event, data, options)` | Stream backend only: publish at most once per idempotency key; see above |
