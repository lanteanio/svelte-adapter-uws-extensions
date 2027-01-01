# Replay buffer (Postgres)

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

The Redis replay buffer's methods, backed by a Postgres table, with three differences: it adds `publishBatch(platform, messages)`, which stores a burst of counter-numbered messages for one or more topics in a single round trip, and the store lifecycle `ready()` / `status()` / `destroy()`; it has no `publishIdempotent`; and it has no `durability` option. The `_seq` table updates a topic's sequence in the same statement that inserts its event. Concurrent counter-numbered publishes have no gaps or duplicates. `publish(..., { seq })` can write a higher caller-owned sequence with gaps, as on Redis.

On one store instance, events published to the same topic are stored and handed to the platform in call order, even when the caller does not await them. This includes calls to `publishBatch()` mixed with `publish()`. A batch keeps its place on every topic it touches and commits as a unit. Across instances or processes, PostgreSQL assigns sequences in the order it locks the topic row. Independent platforms can receive their replies at different times.

[Waiting publishes](../replay-topics.md#waits) can share a statement. Each single publish keeps its own outcome and calls its platform in the originating request context. The order includes unsequenced fallback delivery. Delivery promises and retention work can finish in a different order.

On the same instance, `clearTopic()` runs after earlier writes to its topic and before later ones, and `clear()` does the same for every topic. `purgeUser()` runs after all earlier writes but does not hold up later ones, so an event of that user published before the call resolves can be erased too. Await erasure to confirm that it succeeded.

Await `publish()` and check its [outcome](../replay-publish-outcomes.md). A lost reply can leave the commit unknown. After an event that was not stored, [pages load again and older cursors are outdated](../replay-publish-outcomes.md#when-an-event-is-lost). A live delivery or trim failure after persistence includes the stored sequence. Retrying an ordinary publish can duplicate an event.

`publishBatch()` keeps its boolean result. With `localFanoutOnStorageFailure: true`, a batch that was provably not stored is delivered live without sequence numbers, as for `publish()`. When the reply was lost the batch may be stored: it is not delivered, and the call rejects with `ReplayStorageError`. Without the option every storage failure rejects. Use single publishes when you need to tell a rejected write from an unknown commit.

For counter-numbered topics, every read uses the current counter and returns only sequences above `currentSeq - size`, even when older rows are still stored. The first overflow triggers a delete. The store then deletes old rows every 64 entries, or every `size` entries for smaller buffers. A batch that crosses a boundary trims through its final sequence minus `size`. Between successful trims up to 63 extra rows per topic can remain in storage. Concurrent locks or failures can leave more until a later trim or periodic cleanup (`cleanupInterval`). Use the same `size` on all workers. [Trim the old window before widening it or rolling back](../../MIGRATION.md#replay-publish-validation-and-caller-numbering).

Caller-numbered topics still count the retained rows after each publish and advance their retention floor to the highest sequence removed.

Gap detection is the Redis buffer's: any seq between the client's last-seen sequence and the sequence counter that the read cannot deliver - a trimmed head, a row removed in the middle of the range or at its newest end (including rows `purgeUser` erased), or an empty buffer - fires a `truncated` event before replay. Position 0 is owed seq 1, as on the Redis buffer. The rows and the counter come from one statement, so the check costs no extra round trip. The standalone `gap(topic, lastSeenSeq)` probe is also available with the same `{ truncated, missingFrom }` shape and the same scope (only the next seq; always clean at 0); the gap query uses the `(topic, seq)` index for an O(log n) seek rather than scanning the buffer.

> **Authorization:** same as the Redis replay buffer - `replay()` runs `platform.checkSubscribe(ws, topic, { requireGrant: true })` per topic, which with `authorizeWireSubscribe` armed passes only for a topic the connection holds (unless an app `subscribe` hook decides in legacy mode), and fails closed when the platform cannot authorize; a denied topic emits `denied` on `__replay:{topic}` and yields no history. See [Authorize every extension call](../operations/authorization.md).

The aggregate-vs-broadcast guidance from the [Redis replay section](redis-replay.md#aggregate-vs-broadcast-topics) applies equally here - one topic per aggregate keeps the buffer size budget meaningful and gap detection actionable.

`resumeHook()` is available with identical semantics to the Redis backend, including per-topic reset detection; see [Session resumption](redis-replay.md#session-resumption-resumehook).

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

Each topic carries an epoch in an `epoch` column on the `svti_replay_seq` row: an opaque random 32-bit integer drawn whenever the seq space starts or resets (`clearTopic`, a publish creating the topic's row, or a server-side `read`/`currentEpoch` establishing a vacant generation adopted by the first publish), as on Redis.

On resume the hook compares the client's presented epoch to the stored one: a match gap-fills, a mismatch (or an absent topic) emits a `rehydrate` event on `__replay:{topic}` with `{ epoch }` (or `{ epoch: null }` when no generation exists) so the client re-reads from scratch rather than being served the restarted numbering as if it continued the old one. A nonzero offset with an explicit matching epoch above the stored sequence counter (including a vacant generation at sequence 0) reports truncation. The compare is strictly additive - a topic the client presents no epoch for is always a match.

Subscribe acknowledgements never read Postgres. The line in `init` lets cold subscribers adopt the generation from the first live frame.

Read the stored epoch with `replay.currentEpoch(topic)` (async) or its in-process cache via `replay.cachedEpoch(topic)` (sync).

Upgrading an existing table to schema version 5 requires stopping older writers first and granting `EXECUTE` on `<table>_next_seq` when using `autoMigrate: false` ([migration guide](../../MIGRATION.md#replay-publish-validation-and-caller-numbering)). `maxTopics` bounds the topic rows as on Redis, and with `ttlSeconds > 0` cleanup drops a topic idle for longer. The row of a dropped topic stays for 24 hours with its number and epoch; see [topic limits, epochs and caller numbering](../replay-topics.md).

### Setup

```js
// src/lib/server/replay.js
import { pg } from './pg.js';
import { createReplay } from 'svelte-adapter-uws-extensions/postgres/replay';

export const replay = createReplay(pg, {
  table: 'svti_replay',
  size: 1000,
  ttlSeconds: 86400,       // 24 hours
  autoMigrate: true  // apply versioned migrations
});
```

### Schema

Automatic migration creates the base table below and its versioned constraints/indexes. Use `migrate()` for the complete schema when managing DDL separately:

```sql
CREATE TABLE IF NOT EXISTS svti_replay (
  svti_replay_id BIGSERIAL PRIMARY KEY,
  topic TEXT NOT NULL,
  seq BIGINT NOT NULL,
  event TEXT NOT NULL,
  data JSONB,
  created_at TIMESTAMPTZ DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_svti_replay_topic_seq ON svti_replay (topic, seq);
CREATE INDEX IF NOT EXISTS idx_svti_replay_created_at ON svti_replay (created_at);
CREATE TABLE IF NOT EXISTS svti_replay_seq (
  topic TEXT PRIMARY KEY,
  seq BIGINT NOT NULL DEFAULT 0,
  epoch BIGINT NOT NULL DEFAULT 0
);
```

The `epoch` column carries the per-topic seq-space epoch used by `resumeHook()` and `read()`. Schema versions 1 through 6 add `epoch` and `user_id` (v1), the unique `(topic, seq)` identity index (v2), `last_used_at` for `maxTopics` LRU eviction (v3), `vacant_until` for vacant topic generations and dropped topics (v4), `caller_floor` plus `<table>_next_seq` for caller-numbered topics (v5), and an index of the topics in use (v6). `postgresMigrations({ store: 'replay' })` returns the exact SQL, and [schema transitions](../postgres-support.md#schema-transitions-and-readiness) lists the full additions.

### Options

| Option | Default | Description |
|---|---|---|
| `table` | `'svti_replay'` | Table name |
| `size` | `1000` | Max messages per topic |
| `ttlSeconds` | `0` | Row expiry in seconds (0 = never). A topic not published for longer also loses its `svti_replay_seq` row. |
| `maxTopics` | `100` | Max topics holding replay state in the table, across every instance; past it the least recently used topic (publishes and reads count) loses its events. Set it above the number of topics in use at the same time ([topic limit](../replay-topics.md)) |
| `autoMigrate` | `true` | Apply the versioned schema migrations automatically; `false` only validates an externally migrated schema on `ready()` ([readiness](../postgres-support.md#schema-transitions-and-readiness)) |
| `cleanupInterval` | `60000` | Maximum jitter delay between bounded cleanup passes in ms (0 disables); [retention limits](../postgres-retention.md) |
| `maxPending` | `100000` | Publishes and batches this store holds at once, [waiting](../replay-topics.md#waits) or being written. Further ones get `storage-rejected`. The same number of reads can wait; further ones reject with `PG_CAPACITY_EXCEEDED` |
| `maxPendingBytes` | `268435456` | UTF-8 bytes they may add up to |
| `forgetUserId` | - | `({ topic, event, data }) => userId`: names the author of an event so that `purgeUser` can erase it ([right to erasure](erasure.md)) |
| `forgetTenantId` | - | `({ topic, event, data }) => tenantId`, or `null` for an author without a tenant. Needed beside `forgetUserId` for [shared topics with tenants](erasure.md#shared-replay-topics); setting both makes `sharedParticipantKeys` true |

### API

Same as [Replay buffer (Redis)](redis-replay.md#api) - including `currentEpoch(topic)` / `cachedEpoch(topic)` and the per-topic reset detection - plus `publishBatch(platform, messages)` (one atomic statement for `[{ topic, event, data }]`, per-topic seqs in caller order, rejected whole with nothing stored when one payload cannot be serialized), `ready()` / `status()`, and:

| Method | Description |
|---|---|
| `purgeUser(tenantId, userId)` | Erase one user's [room owner entries](erasure.md#room-owner-entries) and, with `forgetUserId`, buffered events; return their count. Rejects with `ERASURE_INCOMPLETE` while a [shared event](erasure.md#shared-replay-topics) of that user names no tenant, and while `forgetUserId` [throws for a stored event](erasure.md#data-stored-by-05) |
| `recheck()` | Re-validate the live PostgreSQL schema against the expected contract |
| `destroy()` | Stop the cleanup timer |

`clearTopic(topic)` deletes the topic's data rows and resets the `svti_replay_seq` row to `0`. A written topic receives a new epoch. Repeated clears of an empty topic keep its current epoch, and the next publish continues under it. `seq(topic)` returns `0` for a cleared topic. The Redis backends behave the same way. `clear()` deletes every row of both tables; a republished topic draws a new epoch.
