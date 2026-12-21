# Replay topic limit and epochs

[Redis replay](extensions/redis-replay.md) | [Postgres replay](extensions/postgres-replay.md) | [Migration guide](../MIGRATION.md)

The Redis (sorted-set and stream) and Postgres replay buffers bound the topics that hold replay state with `maxTopics`, and give every seq space an opaque random epoch. This page describes both, what they cost and what they delete.

## The topic limit

`maxTopics` has the core replay plugin's name, default (100), validation and least-recently-used eviction: creating a topic past the cap evicts the least recently used topic. Eviction deletes that topic's buffer, sequence counter and epoch (Postgres: its events and its `svti_replay_seq` row). A client that resumes with a stale epoch rehydrates. The topic draws a new epoch when it establishes the next generation, and its counter numbering starts at seq 1.

The cap is one per store: every instance using the same Redis key prefix or Postgres table shares it. The core plugin refuses to run in a multi-worker runtime, so an application on it has exactly one buffer of `maxTopics` topics; a store shared by every instance is the one buffer here, and one cap for it is the same contract. Size `maxTopics` for the number of topics the whole deployment keeps replay history for, with room for growth. A sustained rate on `replay_topic_evictions_total` (label-free, counted where the eviction happens) means the cap is too small for the topics in use.

A topic's use is its last publish, its `clearTopic`, and its reads: `seq`, `since`, `gap` and `replay` (and so resume) count as use, as in the core plugin. A read stamps the use at most once a minute per topic per process, inside the round trip or statement it already sends, so a resume storm does not add round trips.

## Cost

A publish to an existing counter-numbered topic is unchanged in round trips: one `EVAL` on the topic's own Redis slot, which also stamps `replay:used:{topic}`, or one Postgres statement while `seq <= size` (whose row update also stamps `last_used_at`), followed by a separate `DELETE` statement once the counter exceeds `size`. A caller-numbered Postgres publish sends its second statement after every insert to enforce `size` and advance `caller_floor` (taking the topic's sequence-row lock before deleting event rows, the same lock order used by batch publishes, clears, retention and erasure sweeps). An active-topic read uses one round trip. At most once a minute per topic it carries the stamp (Redis: one more script in the read's pipeline, on the same slot; Postgres: an `UPDATE` in the read statement's `WITH`, which waits for the row lock of a publish to the same topic in flight).

On Redis the first event takes one round trip to append, just like every later event. After handing it to the platform, the store registers the topic in the `{replay-topics}` slot in one more round trip. When the registry is over the cap an eviction pass follows: the least recently registered entries are checked against their own use stamps in one pipelined round trip, an entry used since it was registered is moved up instead of evicted, and the registry is updated once. The registry is never written by a steady publish or a read, so it does not concentrate their traffic on one slot.

Creating a topic on Postgres costs one more statement, which deletes up to four topics past the cap with their events. It finds the cutoff, the newest row past the cap, without locks, and then locks only the rows at or below it, skipping rows another session holds and re-checking `last_used_at` under the lock, so a publish to a hot topic is never blocked by an eviction.

The bounded cleanup reads the cutoff once per pass and then removes topics in short autocommit statements of about 2,000 event rows each (2,000 / `size` topics, between 8 and 256), up to 63 statements within the pass's one-second deadline; while a backlog remains the next pass follows after 100 ms. Draining a large surplus therefore does not sort the table per batch, holds each row lock only for its statement, and removes up to about 500 topics a second at the default `size` of 1000 (more for a smaller `size`), so 100,000 leaked topics drain in a few minutes, bounded by how fast the database deletes their events.

The sequence table carries no index on `last_used_at`, so a publish's row update stays a heap-only update.

## Waits

- **An ordinary Postgres publish** serializes with simultaneous publishes to the same topic. TTL and size cleanup use a key-share lock for counter-numbered topics, which permits the counter update while protecting against topic eviction. Caller-numbered topics use an exclusive sequence-row lock to raise the retention floor. The lock lasts until the cleanup pass commits, with a work budget of about a second. A sweep skips a caller-numbered topic when a publish holds that lock and revisits it on a later pass.
- **A Postgres read that carries the use stamp** (at most once a minute per topic per process) can wait on a sequence-row write, including a publish to the same topic. A read without the stamp uses the committed snapshot directly.
- **Creating a Redis topic** returns after registration and up to four eviction rounds. If recently used topics fill those rounds, a bounded background pass checks the remaining candidates. During the initial scan the registry can exceed the cap. The scan starts in the background and evicts the excess when it finishes. Neither live delivery nor the publish promise waits for the scan.

If registration fails after delivery, `publish` reports `retention-failed` with `persisted: true` and the live delivery result. The stream method `publishIdempotent` keeps its normal return value. The store remembers up to `maxTopics` missing registrations in memory and retries up to 16 with each new topic. A lost append reply also schedules registration in case Redis accepted the first event. A failed scan leaves the cap active for topics already in the registry. If a process exits between append and registration, or the retry list overflows, an unregistered topic can remain outside the cap. Its keys expire with `ttlSeconds`. Without expiry they can remain until `clear()`. This applies to standalone Redis and Cluster.

## Epochs

As in the adapter, an epoch is an opaque random 32-bit integer (1 .. 2^32 - 1; 0 is the legacy generation and the local cache default), compared only for equality. It comes from the runtime RNG. On Redis the appends of a store share one draw until a topic was created with it, and the creating script hashes that draw with the server's time, so topics created with the same draw still get different epochs. Recorded simulations can change. A new epoch is used when a topic's seq space is created or recreated - when the topic is created, created again after expiry, eviction, `clear()` or a lossy reshard, and on `clearTopic` after a write - and stored with it. It carries no time and no count, so a client learns nothing from it about when or how often topics are created. The creating script never keeps the epoch still stored for the topic: a draw equal to it is replaced by the next value. The accepted failure is a 2^-32 collision with an epoch the topic had before and no longer stores, which costs one missed reset, never corruption.

A server can read an empty topic before its first publish. `currentEpoch(topic)`, `read(topic, since, epoch?)` and `since(topic, since, epoch)` (when an epoch is supplied) establish a vacant generation which the first publish adopts. Redis keeps this token at `replay:vacant:{topic}`. Once the first write adopts the epoch, that same key records the numbering mode and any caller retention floor.

PostgreSQL keeps it in the topic sequence row, outside the live topic limit. Server reads refresh its expiry to the configured replay TTL, or 24 hours when replay has no TTL.

Because each distinct topic name creates a vacant key or row that lives for that window, pass only server-chosen or authorized topic names to `read`, `currentEpoch` and epoch-checked `since` rather than arbitrary client-supplied names. The resume hook and a direct wire replay only look up existing generations and never create vacant keys. `cachedEpoch(topic)` reads the local cache and returns 0 until this process observes a generation.

On Redis Cluster during a live slot migration, `EVAL` refuses a multi-key script with a transient `TRYAGAIN` error whenever some of the script's declared keys exist in the slot and others do not. Live topics written by this release keep all declared keys populated together so steady publishes and reads migrate cleanly, but an incomplete key set - such as a cleared topic, a topic written before this release that has no `replay:vacant:{topic}` key yet, a topic emptied by `purgeUser`, or a read of a vacant topic - can receive `TRYAGAIN` until the slot finishes migrating; retry the operation once the migration settles.

`await replay.read(topic, sinceSeq, epoch)` returns `{ events, seq, epoch, complete }` from one snapshot. Apply the events and adopt the returned cursor when `complete` is true. Otherwise reload a snapshot. On a counter-numbered topic, omitting the epoch returns the retained run with `complete: false`. A stale epoch on a counter-numbered topic, a malformed position or a position past the counter returns an empty run. A missing event within the requested range makes a counter-numbered run incomplete. `since(topic, seq, epoch)` returns `null` on an epoch mismatch. `replay(ws, topic, since, platform, reqId, epoch)` answers a mismatch with a single `rehydrate` carrying the current epoch and the request ID when supplied. Use a client that handles this terminal event. A gap within the same generation still sets `truncated: true` on the final `end`.

After `clear()`, no generation exists. A wire resume or direct wire request carrying the old epoch receives `rehydrate` with `epoch: null`. Repeating the request leaves the topic empty. Once a server-side `currentEpoch(topic)` or `read()` establishes a vacant generation, the same stale request receives that generation's numeric epoch. In either case, discard the stale cursor and load a fresh snapshot.

An empty topic has no current run. When wire replay omits the epoch, it sends a plain `end`, as the adapter does. When wire replay supplies an explicit epoch matching a vacant generation (or any stored generation whose sequence counter is below `sinceSeq`), it reports truncation (`truncated` and `end` with `truncated: true`) and returns no watermark. The server-side `gap(topic, lastSeenSeq)` probe reports truncation when the position is nonzero and the store has no current sequence. Use `read()` with the saved epoch to decide whether to resume the cursor.

Because a recreated topic draws anew, its metadata can be deleted:

- With `ttlSeconds > 0`, every Redis key for the topic expires together after that many seconds without a publish, including its epoch and use stamp. Postgres cleanup deletes the sequence row after the same idle period.
- `clear()` deletes every topic's keys or rows, epochs and the Redis registry included.
- `clearTopic(topic)` drops a written topic's events, resets its counter to 0 and assigns a new epoch. An empty topic keeps its existing epoch across repeated clears. The next publish continues under that epoch.

All times the Redis scripts record, the use stamps and registry scores included, come from the server's `TIME`, so instance clock skew does not reorder topics.

## Caller-numbered topics

Check `buffer.features?.callerSeq === true` on the installed instance, including any wrapper, before relying on a given number. Pass `{ seq }` as the fifth argument to `publish(platform, topic, event, data, options)`. An absent sequence uses the store counter. An explicit sequence must be a positive safe integer or a bigint between 1 and 9007199254740991 inclusive. Supply only `{ seq }` to a fan-out wrapper. The wrapper adds `relay: false` to its own local delivery.

The first publish of a generation selects its mode. A mixed write fails with `REPLAY_SEQ_MODE`. A caller sequence at or below the stored sequence fails with `REPLAY_SEQ_NOT_INCREASING`. The store commits an accepted write before calling the platform. With `localFanoutOnStorageFailure: true`, a confirmed storage refusal sends the event once with `{ seq: false }`, so a client watermark never advances past unstored state. An ambiguous write never triggers fallback. Keep the same numbering authority and continue above all previously issued numbers across restarts, clear and eviction. Use a new topic name to restart an application's sequence.

Caller numbering can skip values. `read` ignores the presented epoch for these topics and marks a valid cursor complete when it reaches the highest position the buffer cannot cover. This floor starts at the first stored sequence minus one and advances when storage removes history. Wire replay and `since` still honor a presented epoch. Stream idempotent publish and PostgreSQL batch publish are counter-numbered operations.

## Topics stored before the limit

Topics stored before the upgrade count toward the cap.

- **Postgres.** Schema version 3 starts each existing topic's `last_used_at` at its newest event's `created_at` (1970 for a topic with no event left), so eviction keeps the most recently published topics. The bounded cleanup drains a surplus even when no topic is created.
- **Redis.** Neither buffer stores a time per entry (sorted-set members carry the seq, stream ids are `<seq>-0`). With `ttlSeconds > 0`, a publish resets the topic's expiry, so the scan ranks each existing topic by its seq key's remaining TTL: the most recently published are kept. With `ttlSeconds: 0`, existing topics enroll as least recently used, all equal, and a surplus is evicted in topic-name order once the scan has finished. Either way a topic published or read after the upgrade has its use stamped and is kept over one that was not. A topic left with an epoch or use stamp but no seq key has no seq space; the scan deletes those leftovers rather than enrolling them.

The Redis scan of the replay keys runs once per deployment, in one instance. It holds a lease and keeps its cursor in `replay:seed:{replay-topics}` so a failed pass resumes where it stopped. The lease holder opens a temporary connection to one primary at a time so a delayed scan reply cannot block appends. The same hash tracks the newest topic until the scan finishes. `clear()` removes that name while preserving scan progress. The Redis user's ACL must allow `SCAN` for the scan, `TIME` for the scripts and `HDEL` for `clear()`.

When the topics found exceed `maxTopics`, the store reports it once per process (`EXTENSIONS-ERR-REDIS-REPLAY-TOPICS-OVER-CAP`, `EXTENSIONS-ERR-POSTGRES-REPLAY-TOPICS-OVER-CAP`) with the count and the cap.

Writers of an earlier release number epochs 1, 2, ... per topic instead of drawing them, so stop them before writers of this release start. An earlier Postgres writer that starts after version 3 is in the ledger refuses to run, but one already running keeps writing; an earlier Redis writer cannot be detected.

Back up and restore a topic's epoch with its sequence and buffer.
