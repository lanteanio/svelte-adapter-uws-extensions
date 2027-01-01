import type { ReplayPublishOutcome } from '#adapter/plugins/replay';
export type { ReplayPublishOutcome } from '#adapter/plugins/replay';
import type { PostgresStoreReadiness, PostgresStoreStatus } from './index.js';
import type { Platform, WebSocket } from '#adapter';
import type { PgClient } from './index.js';
import type { MetricsRegistry } from '../prometheus/index.js';
import type { CircuitBreaker } from '../shared/breaker.js';

/** Sequence authorities supported by this replay entry. */
export declare const features: Readonly<{ callerSeq: true }>;
export interface ReplayPublishOptions {
	/** A positive safe integer or bigint no larger than 9007199254740991n. Omit to use the store counter. */
	seq?: number | bigint;
}

export interface PgReplayOptions {
	/** Table name. @default 'svti_replay' */
	table?: string;
	/** Max messages per topic. @default 1000 */
	size?: number;
	/** TTL in seconds (0 = no expiry). Events older than this are deleted, and so is the sequence row of a topic not published for longer. @default 0 */
	ttlSeconds?: number;
	/** Apply the versioned schema migrations automatically through a session-capable connection; false only validates the schema read-only on ready(). @default true */
	autoMigrate?: boolean;
	/** Maximum jitter delay between bounded maintenance passes, in ms. 0 disables; integer up to 2147483647. @default 60000 */
	cleanupInterval?: number;
	/**
	 * When PostgreSQL is unavailable or refuses the write, publish() and
	 * publishBatch() still send the event through the platform once, with
	 * `{ seq: false }`. A bus-wrapped platform carries it to the other
	 * instances. The unsequenced frame cannot move a client's watermark. A
	 * write whose reply was lost may be stored and never falls back.
	 * `replay_storage_fallbacks_total{topic}` counts these attempts.
	 * A call past `maxPending` or `maxPendingBytes` also waits for its turn, so
	 * they do not bound the memory in this mode.
	 * @default false
	 */
	localFanoutOnStorageFailure?: boolean;
	/**
	 * Byte cap on one publish's JSON-encoded `data`. Matches the idempotency
	 * stores' committed-result cap.
	 * @default 262144
	 */
	maxDataBytes?: number;
	/**
	 * Publishes and batches this store holds at once, waiting for their topic or
	 * a connection or being written. Further ones are refused with
	 * `PG_CAPACITY_EXCEEDED` before anything is stored. As many reads can wait.
	 * @default 100000
	 */
	maxPending?: number;
	/**
	 * UTF-8 bytes (topics, event names, encoded data and user ids) those may add
	 * up to. A publish that finds no other one is taken whatever its size.
	 * @default 268435456
	 */
	maxPendingBytes?: number;
	/**
	 * Max number of topics holding replay state in the table, as in the core
	 * replay plugin: creating a topic past the cap deletes the events of the
	 * least recently used one. That topic goes on with its number and epoch for
	 * 24 hours, but a client that missed an event has to load the full data. Set
	 * the cap above the number of topics in use at the same time. One cap for
	 * every instance sharing the table. Publishes, `clearTopic` and reads (`seq`, `since`, `gap`,
	 * `replay`, at most once a minute per topic per process) count as use.
	 * @default 100
	 */
	maxTopics?: number;
	/**
	 * Right-to-erasure: extract a buffered event's authoring userId at publish
	 * time into a `user_id` column so `live.forget` can `DELETE WHERE user_id`.
	 * A finite number or bigint counts as its text; `null`, `undefined` and `''`
	 * mean no user. Not called for svelte-realtime's room owner entries, which
	 * `purgeUser` finds by itself. Without it, no other buffered event is
	 * user-purgeable.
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

/** Thrown by publishBatch on storage failure. Single publishes return an outcome. */
export class ReplayStorageError extends Error {
	readonly name: 'ReplayStorageError';
	readonly code: 'REPLAY_STORAGE_FAILED';
	readonly op: string;
	readonly cause: unknown;
	constructor(op: string, cause: unknown);
}

/**
 * Thrown by `publish()` when the caller-supplied `data` cannot be serialized
 * to JSON (typically a `BigInt`, a circular reference, or another value
 * `JSON.stringify` refuses). Distinct from `ReplayStorageError` because this
 * is a caller-input bug, not a transient storage failure - so
 * `localFanoutOnStorageFailure: true` does NOT cause the publish to fall
 * back to `platform.publish`. The original `TypeError` is preserved in
 * `.cause`.
 */
export class ReplaySerializationError extends Error {
	readonly name: 'ReplaySerializationError';
	readonly code: 'REPLAY_SERIALIZATION_FAILED';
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

/** The answer of `PgReplayBuffer.read()`. */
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

/** One message in a `publishBatch()` burst. */
export interface ReplayBatchMessage {
	topic: string;
	event: string;
	data?: unknown;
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

export interface PgReplayBuffer extends PostgresStoreReadiness {
	/** Only expose this capability on wrappers that forward the sequence option. */
	readonly features: typeof features;
	/** True with both `forgetUserId` and `forgetTenantId`: `purgeUser` then tells tenants apart on shared (`@s/...`) topics. */
	readonly sharedParticipantKeys: boolean;
	/** After an event that was not stored, older cursors are outdated and the pages of its topic are told to load again. */
	readonly tellsLostEvents: true;
	recheck(): Promise<PostgresStoreStatus>;
	/**
	 * On one store instance, publish and publishBatch store events and call
	 * the platform in call order per topic, even without awaiting each call.
	 * Report storage, retention and live delivery independently. Caller-input
	 * errors reject. Check the outcome before retrying a failed publish.
	 * The first publish selects the generation's numbering. Mixing modes rejects
	 * with `REPLAY_SEQ_MODE`; a caller seq at or below the current number rejects
	 * with `REPLAY_SEQ_NOT_INCREASING`. Only `seq` is accepted in a plain options
	 * object, and malformed options or seq values reject with `TypeError`.
	 */
	publish(platform: Platform, topic: string, event: string, data?: unknown, options?: ReplayPublishOptions | null): Promise<ReplayPublishOutcome>;

	/**
	 * Publish a burst of messages (one or more topics) through the buffer in a
	 * SINGLE Postgres round trip. One atomic UNNEST statement bumps each
	 * topic's seq counter and inserts all rows; per-topic sequence numbers are
	 * contiguous and follow caller order, exactly as if each message had gone
	 * through `publish()` individually. Broadcasts live via
	 * `platform.publishBatched()` (per-message `platform.publish()` when the
	 * adapter lacks it), stamping each frame with its authoritative seq.
	 * With localFanoutOnStorageFailure enabled, a batch that was not stored
	 * is sent without sequence numbers. Rejects with ReplayStorageError when
	 * the commit reply was lost, because the batch may be stored. Without the
	 * option it rejects on every storage failure.
	 *
	 * Fail-closed: one unserializable payload rejects the whole batch with
	 * nothing persisted. An empty array is a no-op returning `true`.
	 */
	publishBatch(platform: Platform, messages: ReplayBatchMessage[]): Promise<boolean>;

	/** Get the current sequence number for a topic, also of one whose events were dropped. Returns 0 if unknown. */
	seq(topic: string): Promise<number>;

	/**
	 * Inspect whether the buffer still holds the next sequence after
	 * `lastSeenSeq`. Returns `{ truncated: true, missingFrom: lastSeenSeq + 1 }`
	 * when the next row is not in the buffer but the seq counter has advanced
	 * past it; otherwise `{ truncated: false, missingFrom: null }`. Only that
	 * one seq is checked.
	 * A vacant topic reports truncation for a nonzero position. For a caller-
	 * numbered topic the retention floor and current sequence decide coverage.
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
	 * If any seq between `sinceSeq` and the seq counter is missing (a trimmed
	 * head, a row removed in the middle of the range or at its newest end, or
	 * an empty buffer), a `truncated` event is sent before the messages and
	 * the end marker includes `truncated: true`. Position 0 has
	 * seen nothing, so it is owed seq 1: a buffer trimmed past seq 1
	 * truncates a replay from 0, as in the core replay plugin.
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

	/** Clear all replay data. */
	clear(): Promise<void>;

	/** Clear replay data for a single topic. */
	clearTopic(topic: string): Promise<void>;

	/**
	 * Right-to-erasure: delete svelte-realtime's room owner entries that name the
	 * user and, with `forgetUserId`, the user's buffered events from every topic.
	 * Hand over the raw user id, also for shared rooms. Leaves the seq space intact
	 * (holes read as truncation on resume). Rejects with `ERASURE_INCOMPLETE`,
	 * `legacyResidue: true` and the count in `removed` while a shared (`@s/...`)
	 * event of this user id names no tenant. Rejects with `TypeError` when
	 * `tenantId` is neither `null` nor 1-64 characters of `[a-zA-Z0-9_.:-]`.
	 */
	purgeUser(tenantId: string | null, userId: string): Promise<number>;

	/**
	 * Current stored epoch of a topic's seq space, an opaque random 32-bit
	 * integer. Empty topics receive an expiring generation that their first publish adopts. Drawn anew whenever the
	 * authoritative seq numbering for the topic restarts
	 * (`clearTopic`, or a publish creating the topic's row again after
	 * `clear()` or more than 24 hours without its events). The resume hook compares this to the
	 * client's presented epoch to choose gap-fill (match) or cold-rehydrate
	 * (mismatch).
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

	/** Stop the cleanup timer. */
	destroy(): void;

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
	 * const replay = createReplay(pg);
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
 * Create a Postgres-backed replay buffer.
 */
export function createReplay(client: PgClient, options?: PgReplayOptions): PgReplayBuffer;
