import type { ReplayPublishOutcome } from '#adapter/plugins/replay';
export type { ReplayPublishOutcome } from '#adapter/plugins/replay';
import type { Platform, WebSocket } from '#adapter';
import type { RedisClient, RedisClusterClient } from './index.js';
import type { MetricsRegistry } from '../prometheus/index.js';
import type { CircuitBreaker } from '../shared/breaker.js';

/** Sequence authorities supported by this replay entry. */
export declare const features: Readonly<{ callerSeq: true }>;
export interface ReplayPublishOptions {
	/** A positive safe integer or bigint no larger than 9007199254740991n. Omit to use the store counter. */
	seq?: number | bigint;
}

export interface RedisReplayOptions {
	/**
	 * Storage backend. `'sortedset'` (default) uses ZADD/ZRANGEBYSCORE.
	 * `'stream'` uses XADD/XRANGE with `<seq>-0` IDs; listpack encoding
	 * is more compact and range queries filter natively by sequence
	 * number. Both backends implement the same external contract.
	 *
	 * @default 'sortedset'
	 */
	storage?: 'sortedset' | 'stream';
	/**
	 * Messages kept per topic. `storage: 'stream'` keeps at least that many and
	 * can hold up to 99 more with the default `stream-node-max-entries` of 100.
	 * @default 1000
	 */
	size?: number;
	/** TTL in seconds for replay keys (0 = no expiry). Idle expiry can exceed `ttlSeconds` by up to 5% (at most 250 ms) across all keys of a topic. @default 0 */
	ttlSeconds?: number;
	/**
	 * Opt into per-publish replication signalling. Each write goes out with
	 * `WAIT minReplicas replicationTimeoutMs` behind it, in one pipeline on a
	 * connection of the store's own, so the WAIT runs on the master that took
	 * the write (on a Redis Cluster too). An under-acknowledged write
	 * skips the local broadcast when fewer than `minReplicas` replicas ack
	 * within the timeout. When the writer's local pending-write queue or byte
	 * budget is saturated, publish reports storage-rejected and publishIdempotent
	 * rejects. Both carry a `RangeError` with `code: 'REDIS_REPLICATION_CAPACITY'`
	 * (including when `localFanoutOnStorageFailure` is enabled). A
	 * `publishIdempotent` retry answered from the dedup cache is confirmed the
	 * same way.
	 * Use for loss-sensitive flows where the caller wants a
	 * "replicated" signal before declaring success.
	 */
	durability?: 'replicated';
	/**
	 * Minimum replicas that must ack before publish is considered
	 * durable. Only consulted when `durability: 'replicated'`.
	 * @default 1
	 */
	minReplicas?: number;
	/**
	 * Per-publish replication timeout in milliseconds. `0` disables only the
	 * Redis WAIT timeout; the store's replication connection still gives up
	 * `replicationTimeoutMs` plus 5000 ms after a write. Only consulted when
	 * `durability: 'replicated'`.
	 * @default 1000
	 */
	replicationTimeoutMs?: number;
	/**
	 * Default TTL in seconds for the dedup cache used by
	 * `publishIdempotent` (stream backend only). `0` disables expiry.
	 * Per-call override via the `idempotencyTtl` option. The deadline must
	 * fit the Redis 46-bit millisecond range for hash field expiry.
	 * @default 172800 (48 hours)
	 */
	idempotencyTtl?: number;
	/**
	 * When Redis is unavailable or refuses the write, publish() still sends
	 * the event through the platform once, with `{ seq: false }`. A
	 * bus-wrapped platform carries it to the other instances its Redis can
	 * reach. The unsequenced frame cannot move a client's watermark. A write
	 * whose reply was lost may be stored and never falls back.
	 * `replay_storage_fallbacks_total{topic}` counts these attempts.
	 * Replication capacity refusals and publishIdempotent never fall back.
	 * @default false
	 */
	localFanoutOnStorageFailure?: boolean;
	/**
	 * Byte cap on one publish's JSON-encoded `data`, enforced by both the
	 * sorted-set and stream backends (including stream publishIdempotent).
	 * Must be a positive integer.
	 * @default 262144
	 */
	maxDataBytes?: number;
	/**
	 * Max number of topics holding replay state, as in the core replay
	 * plugin: creating a topic past the cap deletes the events of the least
	 * recently used one. That topic goes on with its number and epoch for 24
	 * hours, but a client that missed an event has to load the full data. Set
	 * the cap above the number of topics in use at the same time. One cap for
	 * every instance sharing the key prefix. Publishes, `clearTopic` and reads (`seq`,
	 * `since`, `gap`, `replay`, at most once a minute per topic per process)
	 * count as use.
	 * @default 100
	 */
	maxTopics?: number;
	/**
	 * Right-to-erasure: map a buffered event to its authoring userId so
	 * `live.forget` can drop the user's buffered events (scanned per topic at
	 * purge time). A finite number or bigint counts as its text; `null`,
	 * `undefined` and `''` mean no user. Not called for svelte-realtime's room
	 * owner entries, which `purgeUser` finds by itself. Without it, no other
	 * buffered event is user-purgeable.
	 */
	forgetUserId?: (event: { topic: string; event: string; data: unknown }) => string | number | bigint | null | undefined;
	/**
	 * Right-to-erasure on topics that every tenant shares (`@s/...`): the tenant
	 * of the event's author, or `null` for an author without a tenant. Such a
	 * topic names no tenant, so `purgeUser` needs it to tell two tenants' users
	 * with the same id apart. With both extractors, a publish to a shared topic
	 * rejects with a `TypeError` when they name a user but no valid tenant, and
	 * with the extractor's error when one throws. Not called for other topics.
	 */
	forgetTenantId?: (event: { topic: string; event: string; data: unknown }) => string | null;
	/** Prometheus metrics registry. */
	metrics?: MetricsRegistry;
	/** Circuit breaker instance. */
	breaker?: CircuitBreaker;
}

export interface PublishIdempotentOptions {
	/** Logical producer identifier; scopes the dedup cache. */
	producerId: string;
	/** Request identifier; the dedup key within the producer's namespace. */
	requestId: string;
	/** Override the default `idempotencyTtl` for this call. */
	idempotencyTtl?: number;
}

export interface PublishIdempotentResult {
	/** Sequence number of the entry (newly written or returned from cache). */
	seq: number;
	/** `true` when the call was served from the dedup cache. No XADD, no broadcast. */
	isDuplicate: boolean;
}

/**
 * Returned in an indeterminate publish outcome or thrown by publishIdempotent when
 * `durability: 'replicated'` is set and the Redis WAIT behind the write
 * reports fewer replicas than `minReplicas` within `replicationTimeoutMs`.
 * Carries the actual ack count for caller introspection.
 */
export class ReplicationTimeoutError extends Error {
	readonly code: 'REPLICATION_TIMEOUT';
	readonly name: 'ReplicationTimeoutError';
	readonly ack: number;
	readonly minReplicas: number;
	readonly timeoutMs: number;
	constructor(ack: number, minReplicas: number, timeoutMs: number);
}

/** Thrown by publishIdempotent on storage failure. Single publishes return an outcome. */
export class ReplayStorageError extends Error {
	readonly code: 'REPLAY_STORAGE_FAILED';
	readonly name: 'ReplayStorageError';
	readonly op: string;
	readonly cause: unknown;
	constructor(op: string, cause: unknown);
}

/**
 * Thrown by `publish()` and `publishIdempotent()` when the caller-supplied
 * `data` cannot be serialized to JSON (typically a `BigInt`, a circular
 * reference, or another value `JSON.stringify` refuses). Distinct from
 * `ReplayStorageError` because this is a caller-input bug, not a transient
 * storage failure - so `localFanoutOnStorageFailure: true` does NOT cause
 * the publish to fall back to `platform.publish`. The original `TypeError`
 * is preserved in `.cause`.
 */
export class ReplaySerializationError extends Error {
	readonly code: 'REPLAY_SERIALIZATION_FAILED';
	readonly name: 'ReplaySerializationError';
	readonly op: string;
	readonly cause: unknown;
	constructor(op: string, cause: unknown);
}

export interface BufferedMessage {
	seq: number;
	topic: string;
	event: string;
	data: unknown;
}

/** The answer of `RedisReplayBuffer.read()`. */
export interface ReplayRead {
	/** Buffered messages after the cursor, oldest first. */
	events: BufferedMessage[];
	/** The topic's current sequence number. */
	seq: number;
	/** The topic's current generation, as `currentEpoch()` reports it. */
	epoch: number;
	/** True only when `events` is every message after the cursor, in the cursor's generation. */
	complete: boolean;
}

export interface ReplayGap {
	/** True when the buffer no longer holds the next sequence the consumer needs. */
	truncated: boolean;
	/** The first sequence the consumer is missing (`lastSeenSeq + 1`), or null when caught up. */
	missingFrom: number | null;
}

/**
 * Hook function compatible with `hooks.ws.resume` from `svelte-adapter-uws`.
 * For each topic in `lastSeenSeqs` it compares the client's presented epoch
 * (`lastSeenEpochs`, threaded by the adapter; absent skips the comparison) to the
 * topic's stored epoch: on a match it gap-fills via the underlying `replay()`
 * pipeline, on a mismatch it skips gap-fill and emits a `rehydrate` marker on
 * `__replay:{topic}` so the client re-reads a reset seq space from scratch.
 *
 * Resolves the covered watermark - `{ [topic]: highestSeqCovered }` for every
 * topic it gap-filled. The adapter's recovery barrier reads this to dedup the
 * live frames it buffered during the resume window exactly (a buffered frame
 * with seq at or below the watermark was already delivered by the gap-fill and
 * is skipped; anything newer flushes). A topic that was not gap-filled (a
 * rehydrate mismatch, a denied replay) is absent from the map, so the adapter
 * falls back to its conservative pre-window floor for that topic.
 */
export type ResumeHook = (
	ws: WebSocket<any>,
	ctx: {
		lastSeenSeqs?: Record<string, number>;
		lastSeenEpochs?: Record<string, number>;
		platform: Platform;
		sessionId?: string;
	}
) => Promise<Record<string, number> | undefined>;

export interface RedisReplayBuffer {
	/** Only expose this capability on wrappers that forward the sequence option. */
	readonly features: typeof features;
	/** True with both `forgetUserId` and `forgetTenantId`: `purgeUser` then tells tenants apart on shared (`@s/...`) topics. */
	readonly sharedParticipantKeys: boolean;
	/** After an event that was not stored, older cursors are outdated and the pages of its topic are told to load again. */
	readonly tellsLostEvents: true;
	/** Release owned scan and replication sockets and reject outstanding replicated writes. Idempotent. */
	destroy(): void;
	/**
	 * Report storage, retention and live delivery independently. Caller-input
	 * errors reject. Check the outcome before retrying a failed publish.
	 * The first publish selects the generation's numbering. Mixing modes rejects
	 * with `REPLAY_SEQ_MODE`; a caller seq at or below the current number rejects
	 * with `REPLAY_SEQ_NOT_INCREASING`. Only `seq` is accepted in a plain options
	 * object, and malformed options or seq values reject with `TypeError`.
	 */
	publish(platform: Platform, topic: string, event: string, data?: unknown, options?: ReplayPublishOptions | null): Promise<ReplayPublishOutcome>;

	/** Get the current sequence number for a topic, also of one whose events were dropped. Returns 0 if unknown. */
	seq(topic: string): Promise<number>;

	/**
	 * Publish with caller-provided idempotency. Stream backend only --
	 * not present on the sorted-set backend. On a fresh `(producerId, requestId)`
	 * tuple, performs the same INCR + XADD + broadcast as `publish()`
	 * and caches `seq` in a dedup hash with TTL `idempotencyTtl`. On
	 * a repeat tuple within the TTL, returns the cached seq, skips
	 * the XADD, and skips the local broadcast (the original publish
	 * already broadcast; live consumers either got it then or will
	 * pick it up via `replay()` on reconnect). Under `durability: 'replicated'`,
	 * rejects with `ReplicationTimeoutError` on insufficient replica acks or a
	 * `RangeError` with `code: 'REDIS_REPLICATION_CAPACITY'` on local writer saturation.
	 *
	 * @returns `{ seq, isDuplicate }` - `isDuplicate` is `true` when
	 *   served from the dedup cache.
	 */
	publishIdempotent?(
		platform: Platform,
		topic: string,
		event: string,
		data: unknown,
		opts: PublishIdempotentOptions
	): Promise<PublishIdempotentResult>;

	/**
	 * Inspect whether the buffer still holds the next sequence after
	 * `lastSeenSeq`. Returns `{ truncated: true, missingFrom: lastSeenSeq + 1 }`
	 * when the next message is not in the buffer but the seq counter has advanced
	 * past it; otherwise `{ truncated: false, missingFrom: null }`. Only that
	 * one seq is checked. A seq missing further into the range (an entry stored
	 * corrupt or removed between two retained entries, or at the newest end)
	 * is not reported here; `replay()` reports it as `truncated`.
	 * A vacant topic reports truncation for a nonzero position, and so does a
	 * position above the stored counter. For a caller-numbered topic the
	 * retention floor and current sequence decide coverage.
	 *
	 * Useful for clients that want to decide between an incremental replay
	 * and a full reload before opening a WebSocket. `lastSeenSeq` of 0
	 * always returns `{ truncated: false, missingFrom: null }`: a client
	 * with no position loads in full anyway, so there is no incremental fetch
	 * to decide on. `replay()` from position 0 still reports a buffer that no
	 * longer holds seq 1.
	 */
	gap(topic: string, lastSeenSeq: number): Promise<ReplayGap>;

	/**
	 * Get all buffered messages after a given sequence number. With an epoch the
	 * answer is `null` when the epoch is another one, or when a message after
	 * `since` was trimmed, expired or dropped, also if newer ones are left. Load
	 * the state again then.
	 */
	since(topic: string, since: number): Promise<BufferedMessage[]>;
	since(topic: string, since: number, epoch: number | null | undefined): Promise<BufferedMessage[] | null>;

	/** Read events and their sequence generation from a single store snapshot. */
	read(topic: string, sinceSeq: number, epoch?: number | null): Promise<ReplayRead>;

	/**
	 * Send buffered messages to a single connection. Sends each missed
	 * message on `__replay:{topic}`, then an end marker.
	 *
	 * Direct requests wait for pending subscriptions and require confirmed
	 * membership before and after the adapter's observer authorization.
	 * Denied requests receive a terminal denial and resolve without a watermark.
	 * The adapter allows up to 64 in-flight replay requests per connection.
	 *
	 * If the buffer no longer holds every seq from `sinceSeq + 1` through
	 * the seq counter (trimmed past `sinceSeq`, emptied, or missing an entry
	 * stored corrupt or removed in the middle or at the newest end), a
	 * `truncated` event is sent before the messages and the end marker
	 * includes `truncated: true`. Position 0 has seen nothing, so it is owed
	 * seq 1: a buffer trimmed past seq 1 truncates a replay from 0, as in the
	 * core replay plugin.
	 * A stale epoch produces a single terminal `rehydrate` with optional
	 * `reqId` and the stored epoch. The epoch is `null` when no generation
	 * exists, for example after `clear()`. Wire replay never creates one.
	 * When an explicit `epoch` matches the stored generation (including a
	 * vacant generation at sequence 0) and `sinceSeq` exceeds the stored
	 * sequence counter, the replay reports truncation (`truncated` and an
	 * `end` frame with `truncated: true`) and resolves `undefined`.
	 * Pass the client's `msg.event` as the last argument, the name of the last
	 * message it saw. The replay also reports truncation when the buffer holds
	 * no message of that name at `sinceSeq`: the client then took its number
	 * from a `platform.publish()` on the same topic, or that message has been
	 * trimmed or erased.
	 * Every message and the end marker echo a supplied `reqId`, so concurrent
	 * requests can filter both history and truncation by their correlation ID.
	 *
	 * Resolves the covered watermark: the highest seq it delivered, or
	 * `sinceSeq` itself when nothing newer existed AND the stored seq counter
	 * confirms the client was current (`sinceSeq` at or below the counter).
	 * Resolves `undefined` when the epoch was stale, the replay was denied, the input was
	 * malformed, or the presented `sinceSeq` exceeds the counter (an
	 * unverifiable claim is never trusted as a watermark).
	 *
	 * @param reqId - Optional correlation ID for disambiguating concurrent replays.
	 */
	replay(ws: WebSocket<any>, topic: string, sinceSeq: number, platform: Platform, reqId?: string | number, epoch?: number | null, event?: string): Promise<number | undefined>;

	/** Clear all replay buffers. */
	clear(): Promise<void>;

	/** Clear the buffer for a single topic. */
	clearTopic(topic: string): Promise<void>;

	/**
	 * Right-to-erasure: drop svelte-realtime's room owner entries that name the
	 * user and, with `forgetUserId`, the user's buffered events from every topic.
	 * Hand over the raw user id, also for shared rooms. The resulting seq holes
	 * read as truncation on resume (a full rehydrate). Rejects with ERASURE_INCOMPLETE
	 * and a confirmed deletion count in removed when erasure must be retried, and
	 * with `legacyResidue: true` while a shared (`@s/...`) event of this user id
	 * names no tenant.
	 * Rejects with `TypeError` when `tenantId` is neither `null` nor 1-64
	 * characters of `[a-zA-Z0-9_.:-]`.
	 */
	purgeUser(tenantId: string | null, userId: string): Promise<number>;

	/**
	 * Current stored epoch of a topic's seq space, an opaque random 32-bit
	 * integer. Empty topics receive an expiring generation that their first publish adopts. Drawn anew (never equal to
	 * the epoch it replaces) whenever the authoritative seq numbering for the
	 * topic restarts (`clearTopic`, or a
	 * publish creating the topic again after `clear()`, a lossy reshard or more
	 * than 24 hours without its events). The resume hook compares this to the client's presented
	 * epoch to choose gap-fill (match) or cold-rehydrate (mismatch).
	 */
	currentEpoch(topic: string): Promise<number>;

	/**
	 * Synchronous best-effort read of a topic's epoch from the in-process
	 * cache (populated by publishes, reads and `clearTopic`). Returns the
	 * baseline `0` for a topic this process has not yet observed. Do not bind
	 * this directly to `platform.topicEpoch` on cold subscribers: returning `0`
	 * before the first publish causes the client to ignore live frames carrying
	 * the topic's real generation. Instead, attach the store to `platform.replay`
	 * when using a bus or set `platform.topicEpoch = () => undefined` without one.
	 */
	cachedEpoch(topic: string): number;

	/**
	 * Returns a hook function for `hooks.ws.resume`. Iterates over the
	 * client's per-topic `lastSeenSeqs` and gap-fills via `replay()`,
	 * which already detects + emits truncation per topic. When the client
	 * presents `lastSeenEpochs`, a topic with no stored generation emits
	 * `rehydrate` with `{ epoch: null }` and a mismatched generation emits
	 * `rehydrate` with `{ epoch }`; the confirmed generation (or omitted
	 * epoch when absent) is echoed on the immediately following `subscribed`
	 * acknowledgement.
	 * Each topic is authorized once with the plain
	 * `platform.checkSubscribe(ws, topic)`: the adapter has already gated the
	 * topics it hands the hook, so the observer-lane check of a direct
	 * `replay()` is not repeated here.
	 *
	 * @example
	 * ```js
	 * const replay = createReplay(redis);
	 * export function init({ platform }) {
	 *   // One server. With a Redis bus instead: platform.replay = replay.
	 *   platform.topicEpoch = () => undefined; // TypeScript: undefined as never
	 * }
	 * export const resume = replay.resumeHook();
	 * ```
	 */
	resumeHook(): ResumeHook;
}

/**
 * Create a Redis-backed replay buffer.
 */
export function createReplay(client: RedisClient | RedisClusterClient, options?: RedisReplayOptions): RedisReplayBuffer;

export interface MigrateReplayOptions {
	/**
	 * Migrate exactly these topics. Omitted: discover every sorted-set replay
	 * buffer via a cluster-aware `SCAN` and migrate all of them.
	 */
	topics?: string[];
	/**
	 * `MAXLEN ~` cap applied to the target stream. Match the `size` the
	 * deployment passes to `createReplay`.
	 * @default 1000
	 */
	size?: number;
	/**
	 * When the target stream already has entries: `false` skips the topic
	 * (`reason: 'target-exists'`); `true` UNLINKs the target first and
	 * re-migrates (recovery from a crashed run).
	 * @default false
	 */
	force?: boolean;
	/** Compute and report the plan without writing anything. @default false */
	dryRun?: boolean;
}

export interface MigrateReplayResult {
	/**
	 * Topics whose buffer was migrated. `entries` is the number of source
	 * entries written to the stream (before any `MAXLEN ~` trim); `highWaterSeq`
	 * is the largest seq migrated (`0` for an empty source).
	 */
	migrated: Array<{ topic: string; entries: number; highWaterSeq: number }>;
	/**
	 * Topics that were not migrated. `reason` is `'target-exists'` (already
	 * migrated, no `force`) or `'error'` (the topic's migration threw; `error`
	 * carries the message and the rest of the batch still ran).
	 */
	skipped: Array<{ topic: string; reason: 'target-exists' | 'error'; error?: string }>;
}

/**
 * Migrate one or more topics' replay buffers from the sorted-set backend to the
 * stream backend (`storage: 'stream'`).
 *
 * The `replay:seq:{topic}` and `replay:epoch:{topic}` keys are shared between
 * both backends, so this copies only the message buffer (`replay:buf:{topic}`
 * sorted set -> `replay:streambuf:{topic}` stream) and leaves the counters and
 * the source sorted set untouched (delete the source yourself after verifying).
 * Opt-in (entry IDs change shape), idempotent per topic, and cluster-portable.
 */
export function migrateReplayToStream(
	client: RedisClient | RedisClusterClient,
	options?: MigrateReplayOptions
): Promise<MigrateReplayResult>;
