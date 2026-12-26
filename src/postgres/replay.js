/**
 * Postgres-backed replay buffer for svelte-adapter-uws.
 *
 * Same API as the core createReplay plugin, but stores messages in a
 * Postgres table for durable history that survives restarts.
 *
 * Table schema (migrated automatically if autoMigrate is true):
 *   svti_replay (
 *     svti_replay_id BIGSERIAL PRIMARY KEY,
 *     topic          TEXT        NOT NULL,
 *     seq            BIGINT      NOT NULL,
 *     event          TEXT        NOT NULL,
 *     data           JSONB,
 *     created_at     TIMESTAMPTZ DEFAULT now()
 *   )
 *   + index on (topic, seq)
 *
 *   svti_replay_seq (
 *     topic        TEXT        PRIMARY KEY,
 *     seq          BIGINT      NOT NULL DEFAULT 0,
 *     epoch        BIGINT      NOT NULL DEFAULT 0,
 *     last_used_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 *     vacant_until TIMESTAMPTZ,
 *     caller_floor BIGINT
 *   )
 *
 * Sequences are generated atomically via the _seq table (an UPDATE of the
 * topic row, or an INSERT ... ON CONFLICT DO UPDATE for a new topic), so they
 * are safe across multiple server instances without races. The same row
 * carries a per-topic epoch: an opaque random 32-bit value drawn whenever the
 * seq space restarts (a new or recreated topic, clearTopic), carrying no time
 * and no count, so a reconnecting client whose topic reset is cold-rehydrated
 * instead of being served the restarted numbering as if it continued the old
 * one. A topic row may therefore be deleted - `maxTopics` evicts the least
 * recently used topics, and with `ttlSeconds > 0` a topic idle for longer loses
 * its row along with its expired events - and a recreated topic draws anew.
 *
 * @module svelte-adapter-uws-extensions/postgres/replay
 */

import { assertSafeTableName } from '../shared/pg-migrate.js';
import { decodeJsonb, encodeJsonb } from './_jsonb.js';
import { createStoreSchema } from './migrations.js';
import { MAX_REPLAY_EPOCH_CACHE_TOPICS, MAX_STORE_PAYLOAD_BYTES, REPLAY_READ_USE_INTERVAL_MS } from '../shared/caps.js';
import { monotonicNow, randomU32 } from '../shared/runtime.js';

/** An epoch for a new seq space: random, 1 .. 2^32 - 1 (0 means none). */
function drawEpoch() {
	return (randomU32() % 4294967295) + 1;
}
import { createLruMap } from '../shared/lru-map.js';
import { withBreaker, pgFailure } from './_breaker.js';
import { tryBehind } from '../shared/breaker-admission.js';
import { poolAtCapacity, replayAdmission } from './_pool-operations.js';
import { createReplayQueue } from './_replay-queue.js';
import { assertPgOpen } from './_client-lifecycle.js';
import { createReplayLosses } from '../shared/replay-loss.js';
import { scheduleCleanup } from './_cleanup.js';
import { withTransaction } from '../shared/pg-tx.js';
import { features, publishSeq, assertPublishNames, publishedSeq, numberedReplayOptions } from '../shared/replay-sequence.js';
import { replayPublisher, reportedFanout, storageOutcome } from '../shared/replay-outcome.js';
export { features };
import { ReplayStorageError, ReplaySerializationError, createResumeHook, ownsEvent, sharedReplayOwner, unscopedReplayErasure } from '../shared/replay-helpers.js';
import { serveReplay, recordResumeEpoch } from '../shared/replay-gate.js';
import { markReplayPlatform } from '../shared/topic-generation.js';
import { SHARED_TOPIC_NS, tenantTopicSql, topicInTenant } from '../shared/tenant-topic.js';
import { OWNER_TOPIC_SUFFIX, isRoomOwnerEvent, roomOwnerKey } from '../shared/room-owner-event.js';
import { identityTuple, isTenantId, unreadableErasure, userIdExtractor } from '../shared/forget-identity.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { emitRegisteredFailure, firstReportInProcess } from '../shared/diagnostic.js';
import { UNSEQUENCED_PUBLISH } from '../shared/sequence-authority.js';
import { replayHasHole, replayLost, replayGap, replayFrom, replayForeign } from '../shared/replay-envelope.js';
import { sendReplay } from '../shared/send-burst.js';
import { DROPPED_TOPIC_SECONDS, MAX_DROPPED_TOPICS, countReturns } from '../shared/replay-dropped.js';
import { defineOptions, describeArgument, describeValue, option } from '../shared/options.js';
export { ReplayStorageError, ReplaySerializationError };

/**
 * Encode caller-supplied replay data once, before entering a storage breaker.
 * JSON.stringify can succeed by returning undefined for top-level functions,
 * symbols, or a toJSON that returns undefined; that is still not a JSON
 * representation and must use the same caller-input error contract as a
 * thrown serialization failure.
 */
function encodeReplayPayload(data, op, maxDataBytes) {
	let payload;
	try {
		payload = JSON.stringify(data ?? null);
	} catch (err) {
		throw new ReplaySerializationError(op, err);
	}
	if (typeof payload !== 'string') {
		throw new ReplaySerializationError(
			op,
			new TypeError(`postgres replay: data has no JSON representation (${typeof data})`)
		);
	}
	if (Buffer.byteLength(payload) > maxDataBytes) {
		throw new ReplaySerializationError(
			op,
			new Error(`postgres replay: data exceeds maxDataBytes (${maxDataBytes} bytes)`)
		);
	}
	return encodeJsonb(payload);
}

/**
 * Maximum topic names placed in one Postgres `ANY($1)` epoch lookup.
 * MAX_RESUME_TOPICS bounds a whole frame; this smaller transport chunk keeps
 * one accepted frame from becoming a single oversized query payload.
 */
const EPOCH_QUERY_CHUNK_TOPICS = 1_000;

/** Topics one creating publish evicts at most; cleanup drains any rest. */
const CREATE_EVICTION_TOPICS = 4;

/** Topics publishes drop before they look for records to forget. */
const DROPPED_CHECK = 256;

/**
 * Event rows one cleanup statement aims to remove with its topics; the topics
 * per statement are this divided by `size`, between 8 and 256.
 */
const TOPIC_RETENTION_ROWS = 2_000;

/** Topic-removing statements one cleanup pass issues at most. */
const TOPIC_RETENTION_STATEMENTS = 64;

/**
 * @typedef {Object} PgReplayOptions
 * @property {string} [table='svti_replay'] - Table name
 * @property {number} [size=1000] - Max messages per topic
 * @property {number} [ttlSeconds=0] - TTL in seconds (0 = no expiry). Rows older than this are cleaned up periodically.
 * @property {boolean} [autoMigrate=true] - Apply the versioned schema migrations automatically through a session-capable connection; false only validates the schema read-only on ready().
 * @property {number} [cleanupInterval=60000] - Maximum jitter delay between bounded maintenance passes (ms). 0 disables.
 * @property {number} [maxDataBytes=262144] - Positive-integer byte cap on one JSON-encoded payload, including each publishBatch entry.
 * @property {number} [maxPending=100000] - Publishes and batches this store holds at once, waiting or being written. Further ones are refused.
 * @property {number} [maxPendingBytes=268435456] - UTF-8 bytes these may add up to. One that finds no other is always taken.
 * @property {number} [maxTopics=100] - Max topics holding replay state in this table, across every instance sharing it. Creating a topic past the cap evicts the least recently used topic (publishes, clearTopic and reads count as use)'s events and sequence row.
 */

/**
 * @typedef {Object} PgReplayBuffer
 * @property {typeof features} features - Capabilities of this buffer.
 * @property {(platform: import('#adapter').Platform, topic: string, event: string, data?: unknown, options?: { seq?: number | bigint } | null) => Promise<import('#adapter/plugins/replay').ReplayPublishOutcome>} publish
 * @property {(topic: string) => Promise<number>} seq
 * @property {(topic: string, lastSeenSeq: number) => Promise<{truncated: boolean, missingFrom: number | null}>} gap
 * @property {(topic: string, since: number, epoch?: number | null) => Promise<Array<{seq: number, topic: string, event: string, data: unknown}> | null>} since
 * @property {(topic: string, sinceSeq: number, epoch?: number | null) => Promise<{events: Array<{seq: number, topic: string, event: string, data: unknown}>, seq: number, epoch: number, complete: boolean}>} read
 * @property {(ws: any, topic: string, sinceSeq: number, platform: import('#adapter').Platform, reqId?: string | number, epoch?: number | null) => Promise<number | undefined>} replay
 * @property {() => Promise<void>} clear
 * @property {(topic: string) => Promise<void>} clearTopic
 * @property {(topic: string) => Promise<number>} currentEpoch - Stored or newly drawn vacant generation; changes on reset
 * @property {(topic: string) => number} cachedEpoch - Synchronous best-effort read of the generation from the in-process cache (0 until observed)
 * @property {() => void} destroy - Stop cleanup timer
 */

const validateOptions = defineOptions({
	renamedTtl: true,
	factory: 'createReplay',
	label: 'postgres replay',
	types: 'PgReplayOptions in postgres/replay.d.ts'
}, {
	table: option.known,
	size: option.known,
	maxTopics: option.known,
	ttlSeconds: option.known,
	autoMigrate: option.boolean,
	cleanupInterval: option.known,
	localFanoutOnStorageFailure: option.known,
	maxDataBytes: option.known,
	maxPending: option.positiveInteger,
	maxPendingBytes: option.positiveInteger,
	forgetUserId: option.known,
	forgetTenantId: option.known,
	breaker: option.collaborator,
	metrics: option.collaborator
});

// Events an erasure reads at once.
const UNSTAMPED_PAGE = 256;

// PostgreSQL text cannot hold NUL, and the driver sends a lone surrogate as
// U+FFFD, which can be another user's id. Such an id is stored as a JSON string,
// and so is one that would read as a JSON string or as a [tenantId, userId] pair.
const holdsText = userId => !userId.includes('\0') && userId.isWellFormed();
function userIdColumn(userId) {
	return holdsText(userId) && userId[0] !== '[' && userId[0] !== '"' ? userId : JSON.stringify(userId);
}

// Earlier versions stored every id as it is. Null when the row would look the
// same or could be another user's.
function plainUserId(userId) {
	if (!holdsText(userId) || userIdColumn(userId) === userId) return null;
	try {
		const other = JSON.parse(userId);
		if (typeof other === 'string' && userIdColumn(other) === userId) return null;
	} catch { /* not JSON */ }
	return userId;
}

/**
 * Create a Postgres-backed replay buffer.
 *
 * @param {import('./index.js').PgClient} client
 * @param {PgReplayOptions} [options]
 * @returns {PgReplayBuffer}
 */
export function createReplay(client, options = {}) {
	options = validateOptions(options);
	if (options.size !== undefined) {
		if (typeof options.size !== 'number' || options.size < 1 || !Number.isInteger(options.size)) {
			throw new Error(`postgres replay: size must be a positive integer, got ${describeValue(options.size)}`);
		}
	}
	if (options.ttlSeconds !== undefined) {
		if (typeof options.ttlSeconds !== 'number' || options.ttlSeconds < 0 || !Number.isInteger(options.ttlSeconds)) {
			throw new Error(`postgres replay: ttlSeconds must be a non-negative integer, got ${describeValue(options.ttlSeconds)}`);
		}
	}
	if (options.localFanoutOnStorageFailure !== undefined &&
		typeof options.localFanoutOnStorageFailure !== 'boolean') {
		throw new Error(`postgres replay: localFanoutOnStorageFailure must be a boolean, got ${describeValue(options.localFanoutOnStorageFailure)}`);
	}
	const localFanoutOnStorageFailure = options.localFanoutOnStorageFailure === true;
	// Number.isInteger, not `typeof === 'number'`: NaN is a number and
	// `NaN < 1` is false, so NaN would pass this guard and then make every
	// `bytes > maxDataBytes` comparison false, silently disabling the very
	// cap it configures.
	if (options.maxDataBytes !== undefined && (!Number.isInteger(options.maxDataBytes) || options.maxDataBytes < 1)) {
		throw new Error('postgres replay: maxDataBytes must be a positive integer (bytes)');
	}
	const maxDataBytes = options.maxDataBytes ?? MAX_STORE_PAYLOAD_BYTES;
	if (options.maxTopics !== undefined && (typeof options.maxTopics !== 'number' || !Number.isInteger(options.maxTopics) || options.maxTopics < 1)) {
		throw new Error(`postgres replay: maxTopics must be a positive integer, got ${describeValue(options.maxTopics)}`);
	}
	const maxTopics = options.maxTopics || 100;
	const maxPending = options.maxPending ?? 100_000;
	const maxPendingBytes = options.maxPendingBytes ?? 268_435_456;
	if (options.forgetUserId !== undefined && typeof options.forgetUserId !== 'function') {
		throw new Error('postgres replay: forgetUserId must be a function ({ topic, event, data }) => userId');
	}
	// Right-to-erasure: a buffered event payload is app-defined, so the store
	// cannot tell whose event it is. When set, this extracts the authoring userId
	// at publish time into a user_id column so `live.forget` can drop the
	// forgotten user's buffered events (else a resume/gap-fill replays them).
	// Unset => buffered events are not user-purgeable.
	const forgetUserId = userIdExtractor('postgres replay', options.forgetUserId);
	const sharedOwner = sharedReplayOwner('postgres replay', options.forgetUserId, options.forgetTenantId);
	// The user_id of one event. A shared topic names no tenant, so with both
	// extractors its rows hold the pair [tenantId, userId] instead.
	function ownerColumn(topic, event, data, payload) {
		if (!forgetUserId || isRoomOwnerEvent(topic, event, data)) return null;
		if (sharedOwner && topic.startsWith(SHARED_TOPIC_NS)) {
			const owner = sharedOwner({ topic, event, data: decodeJsonb(JSON.parse(payload)) });
			return owner && identityTuple(owner);
		}
		try {
			const userId = forgetUserId({ topic, event, data });
			return userId && userIdColumn(userId);
		} catch { return null; /* extractor best-effort */ }
	}

	const rawTable = options.table || 'svti_replay';
	assertSafeTableName(rawTable, 'postgres replay');
	const table = rawTable.toLowerCase();
	const seqTable = table + '_seq';
	const pkCol = table + '_id';
	const rowColumns = new RegExp(`\\b(topic|user_id|${pkCol})\\b`, 'g');
	const maxSize = options.size || 1000;
	// Trim on the first overflow and every stride thereafter. Derive the
	// boundary from the committed range so concurrent writers agree and a
	// multi-topic batch cannot step over a boundary unnoticed.
	const trimStride = Math.min(maxSize, 64);
	function needsTrim(high, count) {
		const excess = high - maxSize;
		return excess > 0 && (excess - 1) % trimStride < count;
	}
	const ttl = options.ttlSeconds || 0;
	if (ttl === 0 && !forgetUserId && firstReportInProcess(EXTENSIONS_ERROR_IDS.POSTGRES_REPLAY_RETENTION_UNBOUNDED)) {
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.POSTGRES_REPLAY_RETENTION_UNBOUNDED);
	}
	const autoMigrate = options.autoMigrate !== false;
	const cleanupInterval = options.cleanupInterval !== undefined ? options.cleanupInterval : 60000;

	const b = options.breaker;
	const m = options.metrics;
	const mt = m?.mapTopic || (() => 'all');
	const mPublishes = m?.counter('replay_publishes_total', 'Messages published to replay buffer', ['topic']);
	const mEvictions = m?.counter('replay_topic_evictions_total', 'Topics evicted past maxTopics with their replay history');
	const mReplayed = m?.counter('replay_messages_replayed_total', 'Messages replayed to clients', ['topic']);
	const mTruncations = m?.counter('replay_truncations_total', 'Truncation events detected', ['topic']);
	const mResumeTopicOverflows = m?.counter(
		'replay_resume_topic_overflows_total',
		'Resume frames whose topic set exceeded MAX_RESUME_TOPICS'
	);
	const mStorageFallbacks = localFanoutOnStorageFailure
		? m?.counter('replay_storage_fallbacks_total', 'Publishes that fell back to local fanout when storage failed', ['topic'])
		: null;

	const places = replayAdmission.get(client);
	const schema = createStoreSchema(client, 'replay', table, autoMigrate, places?.reserve);
	// The first operation after the schema is ready also counts the topic rows
	// once to report a store already over the cap. On a bounded client
	// finish the count before sending the first operation, including
	// reads. Otherwise one caller can displace an unrelated publish.
	async function ensureTable(slot) {
		await schema.ensure(slot);
		if (!topicCountReported) {
			const count = reportTopicCount(slot);
			if (places || poolAtCapacity(client)) await count;
		}
	}

	const returned = countReturns(maxTopics, () => {
		if (firstReportInProcess(EXTENSIONS_ERROR_IDS.POSTGRES_REPLAY_DROPPED_TOPICS_IN_USE)) {
			emitRegisteredFailure(EXTENSIONS_ERROR_IDS.POSTGRES_REPLAY_DROPPED_TOPICS_IN_USE, { attributes: { maxTopics } });
		}
	});
	let topicCountReported = false;
	function reportTopicCount(slot) {
		topicCountReported = true;
		return client.query({ text: `SELECT count(*)::bigint AS n FROM ${seqTable} WHERE vacant_until IS NULL` }, undefined, slot && { slot }).then((res) => {
			const topics = Number(res.rows[0]?.n);
			if (topics > maxTopics && firstReportInProcess(EXTENSIONS_ERROR_IDS.POSTGRES_REPLAY_TOPICS_OVER_CAP)) {
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.POSTGRES_REPLAY_TOPICS_OVER_CAP, { attributes: { topics, maxTopics } });
			}
		}, () => { topicCountReported = false; });
	}

	// Reads count as use, as in the core plugin: seq, since, gap and replay
	// stamp the topic's last_used_at in the statement they already send, at
	// most once per REPLAY_READ_USE_INTERVAL_MS per topic in this process, and
	// only when the row has not been used within that interval anyway.
	const readStamps = createLruMap(MAX_REPLAY_EPOCH_CACHE_TOPICS);
	const stampPrefix = `WITH stamp AS (
			UPDATE ${seqTable} SET last_used_at = now()
			 WHERE topic = $1 AND vacant_until IS NULL AND last_used_at < now() - interval '1 millisecond' * ${REPLAY_READ_USE_INTERVAL_MS}
			RETURNING 1
		) `;
	function readStatement(topic, name, text) {
		const at = monotonicNow();
		const last = readStamps.get(topic);
		if (last !== undefined && at - last < REPLAY_READ_USE_INTERVAL_MS) return { name, text };
		readStamps.set(topic, at);
		return { name: name + '_used', text: stampPrefix + text };
	}

	// Retention locks sequence rows before event rows. Caller numbering needs
	// the exclusive lock to advance its floor. Counter numbering only needs to
	// keep topic eviction from selecting rows touched by the current pass, so a
	// key-share lock lets the ordinary counter update proceed beside retention.
	function retentionLocks(where) {
		return `caller_topics AS MATERIALIZED (
			SELECT s.topic, s.seq FROM ${seqTable} s
			 WHERE ${where} AND s.caller_floor IS NOT NULL
			 ORDER BY s.topic FOR UPDATE SKIP LOCKED
		), counter_topics AS MATERIALIZED (
			SELECT s.topic FROM ${seqTable} s
			 WHERE ${where} AND s.caller_floor IS NULL
			 ORDER BY s.topic FOR KEY SHARE SKIP LOCKED
		), locked_topics AS (
			SELECT topic FROM caller_topics UNION ALL SELECT topic FROM counter_topics
		)`;
	}

	let cleanupTopic = '';
	async function trimExpired(budget) {
		if (ttl <= 0) return;
		while (budget.available) {
			const limit = budget.limit;
			const count = await budget.remove(`WITH candidates AS MATERIALIZED (
				SELECT ${pkCol}, topic FROM ${table}
				 WHERE created_at < now() - interval '1 second' * $1
				 ORDER BY created_at LIMIT $2
			), ${retentionLocks('s.topic IN (SELECT topic FROM candidates)')}, expired AS (
				SELECT r.${pkCol} FROM ${table} r
				  JOIN candidates c ON c.${pkCol} = r.${pkCol}
				 WHERE c.topic IN (SELECT topic FROM locked_topics)
				    OR NOT EXISTS (SELECT 1 FROM ${seqTable} s WHERE s.topic = c.topic)
				 FOR UPDATE OF r SKIP LOCKED
			), removed_replay AS (
				DELETE FROM ${table} r USING expired WHERE r.${pkCol} = expired.${pkCol}
				RETURNING r.topic, r.seq
			), raised AS (
				UPDATE ${seqTable} s SET caller_floor = GREATEST(s.caller_floor, gone.high)
				  FROM (SELECT r.topic, max(r.seq) AS high FROM removed_replay r
				        JOIN caller_topics l ON l.topic = r.topic AND r.seq <= l.seq GROUP BY r.topic) gone
				 WHERE s.topic = gone.topic AND s.caller_floor IS NOT NULL
			) SELECT 1 FROM removed_replay`, [ttl, limit]);
			if (count < limit) break;
		}
	}
	async function trimSizes(budget) {
		if (!budget.available) return;
		// The sequence table has one indexed row per topic. Walk at most 32
		// topics per pass, retaining the cursor instead of DISTINCT-scanning data.
		let result = await budget.query(`SELECT topic FROM ${seqTable}
			WHERE topic > $1 AND vacant_until IS NULL ORDER BY topic LIMIT 32`, [cleanupTopic]);
		if (result.rows.length === 0 && cleanupTopic && budget.available) {
			cleanupTopic = '';
			result = await budget.query(`SELECT topic FROM ${seqTable} WHERE topic > $1 AND vacant_until IS NULL ORDER BY topic LIMIT 32`, [cleanupTopic]);
		}
		for (const { topic } of result.rows) {
			if (!budget.available) break;
			const cutoff = await budget.query(`SELECT s.epoch, r.seq FROM ${seqTable} s
				JOIN LATERAL (SELECT seq FROM ${table} WHERE topic = s.topic AND seq <= s.seq ORDER BY seq DESC OFFSET $2 LIMIT 1) r ON TRUE
				WHERE s.topic = $1`, [topic, maxSize]);
			if (!cutoff.rows.length) { cleanupTopic = topic; continue; }
			let complete = false;
			while (budget.available) {
				const limit = budget.limit;
				const count = await budget.remove(`WITH ${retentionLocks('s.topic = $1 AND s.epoch = $4')}, expired AS (
					SELECT r.${pkCol} FROM ${table} r JOIN locked_topics l ON l.topic = r.topic
					 WHERE r.topic = $1 AND r.seq <= $2
					 ORDER BY r.seq LIMIT $3 FOR UPDATE OF r SKIP LOCKED
				), removed_replay AS (
					DELETE FROM ${table} r USING expired WHERE r.${pkCol} = expired.${pkCol}
					RETURNING r.topic, r.seq
				), raised AS (
					UPDATE ${seqTable} s SET caller_floor = GREATEST(s.caller_floor, gone.high)
					  FROM (SELECT r.topic, max(r.seq) AS high FROM removed_replay r
					        JOIN caller_topics l ON l.topic = r.topic AND r.seq <= l.seq GROUP BY r.topic) gone
					 WHERE s.topic = gone.topic AND s.caller_floor IS NOT NULL
				) SELECT 1 FROM removed_replay`, [topic, cutoff.rows[0].seq, limit, cutoff.rows[0].epoch]);
				if (count < limit) { complete = true; break; }
			}
			cleanupTopic = topic;
			// Revisit a busy topic after the cursor wraps, allowing later topics
			// to progress even while its backlog keeps growing.
			if (!complete) break;
		}
	}
	// Topic rows past maxTopics, least recently used first. The cutoff - the
	// newest row past the cap - is found without locks; then only rows at or
	// below it are locked, SKIP LOCKED, and the lock re-checks the condition,
	// so a topic published since the cutoff was read (its last_used_at moved
	// past it) or being published right now is never touched. A topic and its
	// events go in one statement. The sequence row stays for a day as the row of
	// a vacant topic, outside the cap, and the next event goes on with its number
	// and epoch. A caller-numbered topic has lost everything up to its number.
	//
	// The events go by the snapshot the statement began with. A publish that
	// commits after that snapshot and before the row lock leaves the lock with
	// a newer row and the snapshot without its event, and a slow one still looks
	// unused by its last_used_at. A topic whose row moved on is therefore kept.
	// CASE keeps the second look to the rows below the cutoff.
	const unmoved = `(s.seq, s.epoch) = (SELECT o.seq, o.epoch FROM ${seqTable} o WHERE o.topic = s.topic)`;
	//
	// vacant_until of a dropped topic is the time it was dropped, so a server of an
	// earlier version sees an expired vacancy and starts a new epoch. Of a topic
	// without a number, new or cleared, it is the time its epoch expires. A cleanup
	// pass then removes it. Until that happens the epoch is still good, so that
	// one comparison is enough for both: each publish prepares this expression.
	const dropRow = `UPDATE ${seqTable} s SET vacant_until = CASE WHEN s.seq > 0 THEN now() ELSE now() + interval '1 day' END,
		       caller_floor = CASE WHEN s.caller_floor IS NOT NULL THEN GREATEST(s.caller_floor, s.seq) END`;
	const expired = (row) => `${row}.vacant_until <= now() - interval '${DROPPED_TOPIC_SECONDS} seconds'`;
	const held = (row) => `(${row}.vacant_until IS NULL OR ${row}.vacant_until > now() - interval '${DROPPED_TOPIC_SECONDS} seconds')`;
	const evictSql = `WITH cutoff AS (
			SELECT last_used_at, topic FROM ${seqTable} WHERE vacant_until IS NULL
			 ORDER BY last_used_at DESC, topic DESC
			OFFSET $1 LIMIT 1
		), victims AS (
			SELECT s.topic FROM ${seqTable} s, cutoff c
			 WHERE s.vacant_until IS NULL AND CASE WHEN (s.last_used_at, s.topic) <= (c.last_used_at, c.topic) THEN ${unmoved} END
			 LIMIT $2
			   FOR UPDATE OF s SKIP LOCKED
		), purged AS (
			DELETE FROM ${table} r USING victims v WHERE r.topic = v.topic
		)
		${dropRow} FROM victims v WHERE s.topic = v.topic
		RETURNING s.topic`;
	// Cleanup reads the cutoff once per pass and then removes the rows at or
	// below it in batches. Each batch is a plain scan that stops at its LIMIT,
	// so draining a large surplus does not sort the table once per batch.
	const cutoffSql = `SELECT last_used_at::text AS at, topic FROM ${seqTable} WHERE vacant_until IS NULL
		 ORDER BY last_used_at DESC, topic DESC
		OFFSET $1 LIMIT 1`;
	const evictBelowSql = `WITH victims AS (
			SELECT s.topic FROM ${seqTable} s
			 WHERE s.vacant_until IS NULL AND (s.last_used_at, s.topic) <= ($1::timestamptz, $2::text) AND ${unmoved}
			 LIMIT $3
			   FOR UPDATE OF s SKIP LOCKED
		), purged AS (
			DELETE FROM ${table} r USING victims v WHERE r.topic = v.topic
		)
		${dropRow} FROM victims v WHERE s.topic = v.topic
		RETURNING s.topic`;
	// With a ttl, a topic not used for longer than it has no events left to
	// resume from, so it is dropped too. Its last use then tells it from a topic
	// that maxTopics dropped.
	const idleSql = `WITH idle AS (
			SELECT s.topic FROM ${seqTable} s
			 WHERE s.vacant_until IS NULL AND s.last_used_at < now() - interval '1 second' * $1 AND ${unmoved}
			 LIMIT $2
			   FOR UPDATE OF s SKIP LOCKED
		), purged AS (
			DELETE FROM ${table} r USING idle i WHERE r.topic = i.topic
		)
		${dropRow}, last_used_at = '-infinity' FROM idle i WHERE s.topic = i.topic
		RETURNING s.topic`;
	// Topic retention runs as short autocommit statements beside the pass, not
	// inside its transaction: a removed topic's row lock is released when its
	// statement ends instead of being held until the pass commits.
	const topicBatch = Math.min(256, Math.max(8, Math.floor(TOPIC_RETENTION_ROWS / maxSize)));
	async function trimTopics(budget) {
		let statements = 0;
		const removeTopics = async (text, values) => {
			statements++;
			const res = await client.query({ text, values });
			if (res.rows.length > 0) mEvictions?.inc(res.rows.length);
			return res.rows.length;
		};
		// A full batch means more may remain; when the pass stops there, it asks
		// for the next pass soon instead of after the cleanup interval.
		const remove = async (text, values) => {
			while (budget.available && statements < TOPIC_RETENTION_STATEMENTS) {
				if (await removeTopics(text, values) < topicBatch) return;
			}
			budget.more?.();
		};
		if (ttl > 0) await remove(idleSql, [ttl, topicBatch]);
		if (!budget.available || statements >= TOPIC_RETENTION_STATEMENTS) return;
		statements++;
		const cutoff = (await client.query({ text: cutoffSql, values: [maxTopics] })).rows[0];
		if (!cutoff) return;
		await remove(evictBelowSql, [cutoff.at, cutoff.topic, topicBatch]);
	}
	const expiredSql = `WITH expired_vacancies AS (
			SELECT s.topic FROM ${seqTable} s WHERE s.vacant_until <= now() AND (s.seq = 0 OR ${expired('s')})
			 ORDER BY s.vacant_until LIMIT $1 FOR UPDATE SKIP LOCKED
		) DELETE FROM ${seqTable} s USING expired_vacancies v WHERE s.topic = v.topic`;
	async function trimVacancies(budget) {
		if (!budget.available) return;
		const limit = budget.limit;
		const count = await budget.remove(expiredSql, [limit]);
		if (count === limit) budget.more?.();
		if (budget.available) await budget.remove(forgetSql, [budget.limit]);
	}
	// Dropped topics past the limit are forgotten, the ones dropped first go first.
	const forgetSql = `DELETE FROM ${seqTable} s USING (
			SELECT topic FROM ${seqTable} WHERE vacant_until IS NOT NULL AND seq > 0
			 ORDER BY vacant_until DESC OFFSET ${MAX_DROPPED_TOPICS} LIMIT $1 FOR UPDATE SKIP LOCKED
		) v WHERE s.topic = v.topic`;
	const policies = [trimExpired, trimSizes, trimTopics, trimVacancies];
	let turn = 0;
	const cleanup = scheduleCleanup({
		client, table, kind: 'replay', interval: cleanupInterval, metrics: m, isolation: 'read committed',
		ready: ensureTable, healthy: () => !b || b.isHealthy,
		success: () => b?.success(), failure: (error) => pgFailure(b, error),
		async work(budget) {
			// Each pass starts with a different policy, so no backlog of one
			// kind can starve the others.
			const first = turn;
			turn = (turn + 1) % policies.length;
			for (let i = 0; i < policies.length; i++) await policies[(first + i) % policies.length](budget);
		}
	});

	// Last epoch this process observed for a topic, so a synchronous caller (the
	// subscribe-ack carrier, which cannot await Postgres) can read a recent
	// value. Read-through populated by currentEpoch and refreshed by the publish
	// / clearTopic bumps; a topic not yet seen reads as the baseline 0.
	/** @type {Map<string, number>} */
	const epochCache = createLruMap(MAX_REPLAY_EPOCH_CACHE_TOPICS);
	function epochCacheSet(topic, epoch) {
		epochCache.set(topic, epoch);
	}


	// The active row and retained events are read in one MVCC snapshot. A
	// server read may create or refresh a vacant row. Its conditional upsert
	// returns only a vacant generation: if a concurrent publish activated the
	// row, read a new snapshot so the returned entries and epoch stay paired.
	const vacantSeconds = ttl || 86_400;
	async function vacantEpoch(topic) {
		const res = await client.query({
			name: 'replay_vacant_' + table,
			text: `INSERT INTO ${seqTable} AS s (topic, epoch, vacant_until)
				VALUES ($1, $2, now() + interval '1 second' * $3)
				ON CONFLICT (topic) DO UPDATE SET
					epoch = CASE WHEN ${held('s')} THEN s.epoch
					             WHEN s.epoch = EXCLUDED.epoch THEN EXCLUDED.epoch % 4294967295 + 1
					             ELSE EXCLUDED.epoch END,
					seq = CASE WHEN ${held('s')} THEN s.seq ELSE 0 END,
					caller_floor = CASE WHEN ${held('s')} THEN s.caller_floor END,
					vacant_until = EXCLUDED.vacant_until
				WHERE s.vacant_until IS NOT NULL RETURNING epoch`,
			values: [topic, drawEpoch(), vacantSeconds]
		});
		return res.rows.length ? Number(res.rows[0].epoch) : null;
	}

	async function currentEpoch(topic) {
		return withBreaker(b, async () => {
			await ensureTable();
			for (;;) {
				const res = await client.query({
					name: 'replay_epoch_' + table,
					text: `SELECT COALESCE(epoch, 0)::bigint AS epoch FROM ${seqTable} s
					        WHERE topic = $1 AND (vacant_until IS NULL OR seq > 0) AND ${held('s')}`,
					values: [topic]
				});
				const epoch = res.rows.length ? Number(res.rows[0].epoch) : await vacantEpoch(topic);
				if (epoch === null) continue;
				epochCacheSet(topic, epoch);
				return epoch;
			}
		});
	}

	// Batched epoch read for the resume hook: one query for every topic the
	// client presented an epoch for, chunked so one accepted resume frame does
	// not become one oversized ANY($1) payload. A topic with no live or active
	// vacant row reads as -1, which no presented epoch matches.
	async function currentEpochs(topics) {
		const out = new Map();
		for (let offset = 0; offset < topics.length; offset += EPOCH_QUERY_CHUNK_TOPICS) {
			const chunk = topics.slice(offset, offset + EPOCH_QUERY_CHUNK_TOPICS);
			const res = await withBreaker(b, async () => {
				await ensureTable();
				return client.query({
					name: 'replay_epochs_' + table,
					text: `SELECT topic, COALESCE(epoch, 0)::bigint AS epoch
					         FROM ${seqTable} s
					        WHERE topic = ANY($1) AND ${held('s')}`,
					values: [chunk]
				});
			});
			for (const row of res.rows) {
				const epoch = parseInt(row.epoch, 10);
				epochCacheSet(row.topic, epoch);
				out.set(row.topic, epoch);
			}
			for (const topic of chunk) {
				if (!out.has(topic)) {
					out.set(topic, -1);
				}
			}
		}
		return out;
	}

	async function readGeneration(topic, sinceSeq, epoch, create, callerCursor = false, firstOnly = false) {
		const before = losses.outdated(topic);
		// An invalid presented type never compares equal to a real generation.
		const presented = epoch == null ? null : Number.isSafeInteger(epoch) && epoch >= 0 ? epoch : -1;
		for (;;) {
			const res = await client.query({
				...readStatement(topic, 'replay_fill_' + table, `SELECT c.current_seq, c.epoch, c.vacant_until, c.caller_floor, r.seq, r.topic, r.event, r.data
					FROM (SELECT seq AS current_seq, epoch, vacant_until, caller_floor FROM ${seqTable} s
					       WHERE topic = $1 AND ${held('s')}) c
					LEFT JOIN LATERAL (
						SELECT seq, topic, event, data FROM ${table}
						 WHERE topic = $1 AND c.vacant_until IS NULL
						   AND seq > $2 AND seq <= c.current_seq AND seq > CASE WHEN c.caller_floor IS NULL THEN c.current_seq - $6::bigint ELSE 0 END
						   AND ($3::bigint IS NULL OR c.epoch = $3 OR ($4::boolean AND c.caller_floor IS NOT NULL)) ORDER BY seq LIMIT $5
					) r ON true`),
				values: [topic, Number.isSafeInteger(sinceSeq) ? sinceSeq : Number.MAX_SAFE_INTEGER, presented, callerCursor, firstOnly ? 1 : null, maxSize]
			});
			const head = res.rows[0];
			let current = head ? Number(head.epoch) : null;
			// A dropped topic has its number and its epoch.
			if (create && (!head || (head.vacant_until != null && Number(head.current_seq) === 0))) {
				current = await vacantEpoch(topic);
				if (current === null) continue;
			}
			if (current !== null) epochCacheSet(topic, current);
			const events = [];
			let ordered = true;
			for (const row of res.rows) {
				if (row.seq == null) continue;
				const seq = Number(row.seq);
				if (events.length && seq < events[events.length - 1].seq) ordered = false;
				events.push({ seq, topic: row.topic, event: row.event, data: decodeJsonb(row.data) });
			}
			if (!ordered) events.sort((a, b) => a.seq - b.seq);
			const floor = head?.caller_floor == null ? null : Number(head.caller_floor);
			// An event is missing in it that no number tells.
			const lost = before || losses.outdated(topic);
			return { lost, events, seq: Number(head?.current_seq ?? 0), epoch: current, floor,
				stale: !(callerCursor && floor !== null) && presented !== null && presented !== current };
		}
	}
	// Latch so the storage-fallback degradation warns ONCE per tracker, not per
	// event (the per-publish volume under a sustained outage is the
	// replay_storage_fallbacks_total metric). The one warn carries the first
	// degraded publish's requestId as a correlation anchor; the raw topic is
	// omitted (it can embed user ids - the metric carries the sanitized label).
	let warnedStorageFallback = false;

	function warnStorageFallbackOnce(platform, err) {
		if (warnedStorageFallback) return;
		warnedStorageFallback = true;
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.POSTGRES_REPLAY_STORAGE_FALLBACK, {
			error: err,
			attributes: platform?.requestId ? { requestId: platform.requestId } : null
		});
	}

	// Trim by sequence number: seqs are contiguous per topic (1, 2, 3, ...) so
	// the cutoff is trivially computable. Trim failure must not block the live
	// publish path -- the periodic cleanup will catch any excess rows later.
	// The epoch and event rows come from the same statement snapshot. If a
	// concurrent clear locks those rows, the trim skips them and never sees
	// event rows from the new generation.
	// Shared by publish and publishBatch so both reuse one prepared statement
	// (same name requires byte-identical text).
	async function trimTopicsTo(topics, cutoffs, epochs, slot) {
		try {
			await client.query({
				name: 'replay_trim_set_' + table,
				text: `WITH stale AS (
					SELECT r.${pkCol} FROM unnest($1::text[], $2::bigint[], $3::bigint[]) AS t(topic, cutoff, epoch)
					  JOIN ${seqTable} s ON s.topic = t.topic AND s.epoch = t.epoch AND s.caller_floor IS NULL
					  JOIN ${table} r ON r.topic = t.topic AND r.seq <= t.cutoff
					 ORDER BY r.topic, r.seq FOR UPDATE OF r SKIP LOCKED
				)
				DELETE FROM ${table} r USING stale WHERE r.${pkCol} = stale.${pkCol}`,
				values: [topics, cutoffs, epochs]
			}, undefined, slot && { slot });
		} catch (error) {
			// Non-fatal: the next scheduled trim retries with a
			// higher cutoff. With cleanupInterval: 0, persistent trim
			// failures cause unbounded growth.
			return { error };
		}
	}

	async function trimCallerTopic(topic, slot) {
		try {
			await client.query({
				name: 'replay_caller_trim_' + table,
				text: `WITH owner AS MATERIALIZED (
					SELECT topic FROM ${seqTable} WHERE topic = $1 AND caller_floor IS NOT NULL FOR UPDATE
				), cutoff AS (
					SELECT r.seq FROM ${table} r JOIN owner o USING (topic)
					 ORDER BY r.seq DESC OFFSET $2 LIMIT 1
				), removed AS (
					DELETE FROM ${table} WHERE topic = $1 AND seq <= (SELECT seq FROM cutoff) RETURNING seq
				) UPDATE ${seqTable} SET caller_floor = GREATEST(caller_floor, (SELECT max(seq) FROM removed))
				    WHERE topic = $1 AND EXISTS (SELECT 1 FROM removed)`,
				values: [topic, maxSize]
			}, undefined, slot && { slot });
		} catch (error) {
			// A later publish or cleanup retries the count-based trim.
			return { error };
		}
	}

	// Upkeep after a publish stands in line for a slot like the next write, so
	// that a burst cannot have it refused.
	async function upkeep(run, ...args) {
		const slot = await places?.take();
		try { return await run(...args, slot); }
		finally { slot?.release(); }
	}

	// Enforce maxTopics after a publish created a topic row. Like the trim, a
	// failure must not fail the publish that already committed: the cleanup
	// pass and the next creation evict again.
	let dropped = 0;
	async function enforceMaxTopics(slot) {
		try {
			const options = slot && { slot };
			const res = await client.query({
				name: 'replay_evict_' + table,
				text: evictSql,
				values: [maxTopics, CREATE_EVICTION_TOPICS]
			}, undefined, options);
			if (res.rows.length === 0) return;
			mEvictions?.inc(res.rows.length);
			dropped += res.rows.length;
			// Without a cleanup pass nothing else removes the old records.
			if (dropped >= DROPPED_CHECK) {
				dropped = 0;
				await client.query({ text: expiredSql, values: [1000] }, undefined, options);
				await client.query({ text: forgetSql, values: [1000] }, undefined, options);
			}
		} catch (error) {
			// Non-fatal; see above.
			return { error };
		}
	}

	// No event is numbered above its topic's counter. One that is, or that has
	// no counter, was left behind when its topic was removed. Reads pass over it
	// once the topic has a counter again, and the publish that reaches its number
	// removes it. The counters are locked first, as every other writer does, and
	// can only be ahead of the events this statement sees.
	async function removeLeftovers(topics, slot) {
		await client.query({
			text: `WITH counters AS MATERIALIZED (
				SELECT topic, seq FROM ${seqTable} WHERE topic = ANY($1::text[]) ORDER BY topic FOR UPDATE
			) DELETE FROM ${table} r USING unnest($1::text[]) AS t(topic) LEFT JOIN counters c ON c.topic = t.topic
			   WHERE r.topic = t.topic AND r.seq > COALESCE(c.seq, 0)`,
			values: [topics]
		}, undefined, slot && { slot });
	}

	// Only the two SQLSTATEs emitted by migration 5 are caller refusals.
	// Their detail is the decimal sequence of the tuple locked by the upsert.
	async function publishQuery(statement, topics, slot, again = false) {
		// Avoid cloning a lazy bind list before pool checkout.
		if (client.preparedStatements === false) delete statement.name;
		try {
			return await client.query(statement, undefined, slot && { slot });
		} catch (error) {
			if ((error?.code === 'P0RS1' || error?.code === 'P0RS2') && /^[0-9]+$/.test(error.detail)) {
				return { rows: [{ refusal: error.code === 'P0RS1' ? 'mode' : 'order', seq: error.detail }] };
			}
			if (again || error?.code !== '23505' || error.constraint !== `idx_${table}_identity`) throw error;
			try { await removeLeftovers(topics, slot); }
			catch { throw error; }
			return publishQuery(statement, topics, slot, true);
		}
	}

	async function replayGranted(ws, topic, sinceSeq, send, reqId, epoch, event, platform, preAuthorized) {
		// Same input gate as since() and the Redis backends: a malformed
		// sinceSeq would return the entire buffer via `seq > $2` with a
		// negative bound. Emit a bare `end` marker so the wire protocol
		// shape is preserved.
		if (!Number.isInteger(sinceSeq) || sinceSeq < 0) {
			send('end', { reqId: reqId ?? undefined });
			return;
		}
		const read = await withBreaker(b, async () => {
			await ensureTable();
			return readGeneration(topic, replayFrom(sinceSeq, event), epoch, false);
		});
		recordResumeEpoch(preAuthorized, platform, topic, read.epoch);
		if (read.stale || read.lost) {
			mTruncations?.inc({ topic: mt(topic) });
			send('rehydrate', reqId == null ? { epoch: read.epoch } : { reqId, epoch: read.epoch });
			return undefined;
		}
		const { events: missed, seq: currentSeq } = read;
		const foreign = replayForeign(missed, sinceSeq, currentSeq, event);

		// Every seq from sinceSeq + 1 through the counter must be in the read:
		// a trimmed head, a row removed in the middle (purgeUser, a manual
		// delete) or a missing tail truncates. Position 0 is owed seq 1.
		const truncated = foreign || (read.floor !== null
			? sinceSeq < read.floor || sinceSeq > currentSeq
			: (epoch != null && sinceSeq > currentSeq) || replayHasHole(missed, sinceSeq, currentSeq));
		if (truncated) mTruncations?.inc({ topic: mt(topic) });
		const sent = sendReplay(platform, ws, send, reqId, missed, truncated);
		if (sent > 0) mReplayed?.inc({ topic: mt(topic) }, sent);
		if (sent < missed.length) return undefined;
		// Covered watermark for the adapter's recovery barrier: the highest seq
		// this gap-fill actually delivered (ORDER BY seq ASC, so the last row is
		// the highest). Everything at or below it is already on the wire, so
		// the barrier dedups its held live frames exactly instead of falling
		// back to the pre-window floor.
		if (missed.length > 0) return missed[missed.length - 1].seq;
		if (sinceSeq === 0) return 0;
		// Empty gap-fill: the client's claim of being current at sinceSeq is
		// wire input, trusted only when the seq counter confirms the store
		// ever issued that seq. An offset above the counter (corrupt client
		// state, or a failover to a lagging standby regressing the counter
		// with the epoch unchanged) resolves undefined instead, so the
		// adapter falls back to its conservative pre-window floor and an
		// in-window publish is delivered at-least-once rather than silently
		// skipped. Not clamped to the counter: an in-window publish can bump
		// the counter to the held frame's own seq before this read, so a
		// clamped watermark could still swallow that frame.
		return currentSeq >= sinceSeq && !foreign ? sinceSeq : undefined;
	}

	// Keep the statement text and prepared names independent of group size.
	// An existing topic takes the UPDATE branch. Only a new sequence
	// space uses the drawn epoch.
	// The upsert says what the row was before in the microseconds it adds to
	// last_used_at: none for a topic in use, where the sum is NULL, two for one that
	// maxTopics had dropped, and one for any other vacant one. Reading the old row
	// back would cost every publish a lookup. A longer expression would cost it as
	// well: PostgreSQL prepares this one for known topics too.
	const usedNow = `GREATEST(now(), now() + (1 + (${seqTable}.last_used_at > '-infinity' AND ${seqTable}.vacant_until <= now())::int) * interval '1 microsecond')`;
	const singleSql = (last = '') => `WITH bumped AS (
							UPDATE ${seqTable} SET seq = ${table}_next_seq(seq, caller_floor, $6, 1), last_used_at = now()
							 WHERE topic = $1 AND seq > 0 AND vacant_until IS NULL
							RETURNING seq, epoch, 0 AS opened
						), fresh AS (
							INSERT INTO ${seqTable} (topic, seq, epoch, caller_floor)
							SELECT $1, COALESCE($6, 1), $5, $6::bigint - 1 WHERE NOT EXISTS (SELECT 1 FROM bumped)
							ON CONFLICT (topic)
							  DO UPDATE SET seq = ${table}_next_seq(CASE WHEN ${expired(seqTable)} THEN 0 ELSE ${seqTable}.seq END, ${seqTable}.caller_floor, $6, 1),
							                caller_floor = CASE WHEN ${seqTable}.seq = 0 OR ${expired(seqTable)} THEN EXCLUDED.caller_floor ELSE ${seqTable}.caller_floor END, last_used_at = ${usedNow},
							            epoch = CASE WHEN ${expired(seqTable)} THEN CASE WHEN ${seqTable}.epoch = EXCLUDED.epoch THEN EXCLUDED.epoch % 4294967295 + 1 ELSE EXCLUDED.epoch END ELSE ${seqTable}.epoch END,
							            vacant_until = NULL
							  RETURNING seq, epoch, CASE WHEN last_used_at > now() + interval '1 microsecond' THEN 2 ELSE 1 END AS opened
						), new_seq AS (
							SELECT seq, epoch, opened FROM bumped
							UNION ALL
							SELECT seq, epoch, opened FROM fresh
						)${last}
						INSERT INTO ${table} (topic, seq, event, data, user_id)
						SELECT $1, new_seq.seq, $2, $3, $4
						  FROM new_seq
						RETURNING seq, (SELECT epoch FROM new_seq) AS epoch, (SELECT opened FROM new_seq) AS opened`;
	const publishSql = singleSql();
	// A caller can step over the number of an event left behind by a removal.
	// That event goes before the counter passes it and reads would return it.
	// This store leaves none behind, so it looks until a publish has found the
	// topic in place. An earlier version beside it can still remove a topic and
	// leave an event: the publish that creates the topic again does not look, and
	// an event below its number stays in the history.
	const callerTopics = createLruMap(MAX_REPLAY_EPOCH_CACHE_TOPICS);
	const callerSql = singleSql(`, passed AS (
							DELETE FROM ${table} WHERE topic = $1 AND seq <> $6
							   AND seq > COALESCE((SELECT seq FROM ${seqTable} WHERE topic = $1), 0)
						)`);

	// UNNEST with ordinality assigns each topic a contiguous run in input
	// order. Lock the topics in SQL order across concurrent stores.
	const batchSql = `WITH input AS (
							SELECT * FROM UNNEST($1::text[], $2::text[], $3::text[], $4::text[], $5::bigint[])
							  WITH ORDINALITY AS t(topic, event, data, user_id, epoch, ord)
						), counts AS MATERIALIZED (
							SELECT topic, COUNT(*)::bigint AS n, min(epoch) AS epoch
							  FROM input GROUP BY topic ORDER BY topic
						), bumped AS (
							INSERT INTO ${seqTable} (topic, seq, epoch)
							SELECT c.topic, c.n, c.epoch FROM counts c
							 ORDER BY c.topic
							ON CONFLICT (topic)
							  DO UPDATE SET seq = ${table}_next_seq(CASE WHEN ${expired(seqTable)} THEN 0 ELSE ${seqTable}.seq END, ${seqTable}.caller_floor, NULL, EXCLUDED.seq), last_used_at = ${usedNow},
							                caller_floor = CASE WHEN ${expired(seqTable)} THEN NULL ELSE ${seqTable}.caller_floor END,
							                epoch = CASE WHEN ${expired(seqTable)} THEN CASE WHEN ${seqTable}.epoch = EXCLUDED.epoch THEN EXCLUDED.epoch % 4294967295 + 1 ELSE EXCLUDED.epoch END ELSE ${seqTable}.epoch END,
							                vacant_until = NULL
							  RETURNING topic, seq AS new_high, epoch, last_used_at
						), numbered AS (
							SELECT i.*, row_number() OVER (PARTITION BY i.topic ORDER BY i.ord) AS rn
							  FROM input i
						), ins AS (
							INSERT INTO ${table} (topic, seq, event, data, user_id)
							SELECT n.topic, b.new_high - c.n + n.rn, n.event, n.data::jsonb, n.user_id
							  FROM numbered n
							  JOIN bumped b ON b.topic = n.topic
							  JOIN counts c ON c.topic = n.topic
							RETURNING topic, seq
						)
						SELECT b.topic, b.new_high, b.epoch, c.n, CASE WHEN b.last_used_at > now() + interval '1 microsecond' THEN 2
						       WHEN b.new_high = c.n OR b.last_used_at > now() THEN 1 ELSE 0 END AS opened
						  FROM bumped b JOIN counts c ON c.topic = b.topic`;

	function groupValues(entries) {
		const epoch = drawEpoch();
		return [
			entries.map(e => e.topic), entries.map(e => e.event),
			entries.map(e => e.payload), entries.map(e => e.userId),
			new Array(entries.length).fill(epoch)
		];
	}

	function send(entries, binding, ms) {
		const first = entries[0];
		const multiple = first.batch || entries.length > 1;
		const values = first.batch ? first.values : multiple ? groupValues(entries) :
			[first.topic, first.event, first.payload, first.userId, drawEpoch(), first.given ?? null];
		const look = first.given !== undefined && !callerTopics.get(first.topic);
		return publishQuery({
			name: (multiple ? 'replay_publishbatch_' : look ? 'replay_publishgiven_' : 'replay_publish_') + table,
			text: multiple ? batchSql : look ? callerSql : publishSql,
			// pg reads the parameters after checkout. A late checkout must
			// never send an expired statement behind its successor.
			query_timeout: Math.min(client.pool?.options?.query_timeout || ms, ms),
			get values() {
				if (binding.expired) throw binding.expired;
				binding.bound = true;
				return values;
			}
		}, first.topics, first.slot);
	}

	function committed(entries, res) {
		const first = entries[0];
		const multiple = entries.length > 1;
		const row = res?.rows?.[0];
		if (row?.refusal) publishedSeq([row.refusal, row.seq], first.given);
		if (first.batch) {
			first.resolve(deliverBatch(first, res));
			return;
		}
		const high = Number(multiple ? row?.new_high : row?.seq);
		if (!Number.isSafeInteger(high) || high < entries.length || (multiple && row.topic !== first.topic)) {
			const error = new Error('Invalid PostgreSQL replay publish acknowledgement');
			for (const { platform, topic, given, resolve } of entries) resolve(losses.report(platform, topic, given, storageOutcome(error, false)));
			return;
		}
		if (row.epoch != null) epochCacheSet(first.topic, parseInt(row.epoch, 10));
		const opened = Number(row.opened);
		if (opened === 2) returned();
		if (first.given !== undefined) callerTopics.set(first.topic, opened === 0);
		let trim;
		const trimRun = needsTrim(high, entries.length)
			? () => trim ??= upkeep(trimTopicsTo, [first.topic], [high - maxSize], [row.epoch])
			: null;
		for (let i = 0; i < entries.length; i++) {
			const seq = high - entries.length + 1 + i;
			const entry = entries[i];
			entry.resolve(entry.run(deliver, entry, seq, row.epoch, i === 0 && opened > 0, trimRun));
		}
	}

	function lostBatch(platform, topics, stored) {
		for (const topic of new Set(topics)) losses.lost(platform, topic, stored);
	}

	async function refused(entry, error, rejected) {
		const { platform, topic, event, data, publish, given } = entry;
		if (entry.batch) lostBatch(platform, entry.values[0], false);
		if (!rejected || !localFanoutOnStorageFailure) {
			if (entry.batch) throw new ReplayStorageError('publishBatch', error);
			return losses.report(platform, topic, given, storageOutcome(error, rejected));
		}
		if (entry.batch) {
			const [topics, events] = entry.values;
			for (const name of topics) mStorageFallbacks?.inc({ topic: mt(name) });
			warnStorageFallbackOnce(platform, error);
			if (typeof platform.publishBatched === 'function') {
				return platform.publishBatched(topics.map((name, i) => ({
					topic: name, event: events[i], data: data[i], options: UNSEQUENCED_PUBLISH
				}))) ?? true;
			}
			let ok = true;
			for (let i = 0; i < topics.length; i++) {
				if (platform.publish(topics[i], events[i], data[i], UNSEQUENCED_PUBLISH) === false) ok = false;
			}
			return ok;
		}
		mStorageFallbacks?.inc({ topic: mt(topic) });
		warnStorageFallbackOnce(platform, error);
		return reportedFanout(losses, platform, publish, topic, event, data, UNSEQUENCED_PUBLISH, undefined, error, given);
	}

	async function deliver(entry, seq, epoch, created, trimRun) {
		const { platform, publish, topic, event, data, given } = entry;
		mPublishes?.inc({ topic: mt(topic) });
		const delivery = numberedReplayOptions(seq, epoch);
		const result = await reportedFanout(losses, platform, publish, topic, event, data, delivery, seq);
		let eviction, trim;
		if (created) eviction = await upkeep(enforceMaxTopics);
		if (given !== undefined) trim = await upkeep(trimCallerTopic, topic);
		else if (trimRun && seq > maxSize) trim = await trimRun();
		if (trim || eviction) {
			const errors = [result, eviction, trim].filter(value => value && 'error' in value).map(value => value.error);
			const error = errors.length === 1 ? errors[0] : new AggregateError(errors, 'Replay fan-out or retention failed');
			return { outcome: 'retention-failed', persisted: true, broadcasted: result.broadcasted, phase: 'retention', seq, error };
		}
		return result;
	}

	async function deliverBatch({ platform, values: [topics, events], data }, res) {
		// Reconstruct each message's authoritative seq from the per-topic
		// highs: this batch's run per topic is (new_high - n + 1) .. new_high
		// in caller order - the same contiguous seq space the table stores.
		const highs = new Map();
		const committedEpochs = new Map();
		let created = false;
		for (const row of res.rows) {
			const high = parseInt(row.new_high, 10);
			highs.set(row.topic, high);
			committedEpochs.set(row.topic, row.epoch);
			if (row.epoch != null) epochCacheSet(row.topic, parseInt(row.epoch, 10));
			if (Number(row.opened) > 0) created = true;
			if (Number(row.opened) === 2) returned();
		}
		const counts = new Map();
		for (const topic of topics) counts.set(topic, (counts.get(topic) || 0) + 1);
		const nextSeq = new Map();
		for (const [topic, n] of counts) {
			const high = highs.get(topic);
			nextSeq.set(topic, Number.isInteger(high) ? high - n + 1 : NaN);
		}
		const batch = new Array(topics.length);
		for (let i = 0; i < topics.length; i++) {
			const topic = topics[i];
			const seq = nextSeq.get(topic);
			nextSeq.set(topic, seq + 1);
			mPublishes?.inc({ topic: mt(topic) });
			batch[i] = { topic, event: events[i], data: data[i], options: Number.isInteger(seq) && seq >= 1 ? numberedReplayOptions(seq, committedEpochs.get(topic)) : UNSEQUENCED_PUBLISH };
		}

		// Deliver the committed batch before waiting for retention.
		try {
			let delivered = true;
			if (typeof platform.publishBatched === 'function') {
				delivered = platform.publishBatched(batch) ?? true;
			} else {
				for (const msg of batch) {
					if (platform.publish(msg.topic, msg.event, msg.data, msg.options) === false) delivered = false;
				}
			}
			return await delivered;
		} catch (error) {
			lostBatch(platform, topics, true);
			throw error;
		} finally {
			if (created) await upkeep(enforceMaxTopics);
			const trimTopics = [], cutoffs = [], trimEpochs = [];
			for (const { topic, epoch, n } of res.rows) {
				const high = highs.get(topic);
				if (needsTrim(high, Number(n))) {
					trimTopics.push(topic);
					cutoffs.push(high - maxSize);
					trimEpochs.push(epoch);
				}
			}
			if (trimTopics.length) await upkeep(trimTopicsTo, trimTopics, cutoffs, trimEpochs);
		}
	}

	// A new epoch after an event that was not stored. The entries and the number
	// stay, only cursors from before become outdated. Reads with a caller's number
	// ignore the epoch, so there the floor goes up to the refused number.
	// The new epoch is the server's time in units of 10 ms. When several servers
	// lose events of one topic, the first new epoch after their last loss does for
	// all of them. A drawn epoch looks that young once in four million times.
	const NOW_UNITS = `floor(extract(epoch FROM clock_timestamp()) * 100)::bigint % 4294967295`;
	async function renewEpoch(topic, lostMs, floor, slot) {
		const res = await tryBehind(b, async () => {
			await ensureTable(slot);
			return client.query({
				name: 'replay_renew_' + table,
				text: `UPDATE ${seqTable} SET caller_floor = CASE WHEN caller_floor IS NOT NULL THEN GREATEST(caller_floor, $3::bigint) END,
					       epoch = CASE WHEN (${NOW_UNITS} - (epoch - 1) + 4294967295) % 4294967295 + 1 < $2::bigint THEN epoch
					                    WHEN epoch = ${NOW_UNITS} + 1 THEN epoch % 4294967295 + 1
					                    ELSE ${NOW_UNITS} + 1 END
					 WHERE topic = $1 RETURNING epoch`,
				values: [topic, Math.floor(lostMs / 10), floor]
			}, undefined, slot && { slot });
		});
		return res.rows.length ? Number(res.rows[0].epoch) : null;
	}
	const losses = createReplayLosses(async (topic, lostMs, floor) => {
		// The breaker can belong to a newer client as well.
		assertPgOpen(client);
		return upkeep(renewEpoch, topic, lostMs, floor);
	}, epochCache, maxTopics, 256);

	const { enqueue, erase, erasePast } = createReplayQueue(client, {
		breaker: b, ensure: ensureTable, starting: schema.starting, opened: () => schema.ensure(), places, maxPending, maxPendingBytes, send, committed, refused, fallback: localFanoutOnStorageFailure
	});

	// Use the erasure's reserved checkout even if later publishes have
	// occupied all remaining slots while waiting behind it.
	function transactionClient(slot) {
		return slot ? { connect: () => client.connect({ slot }) } : client;
	}

	const isOwnerTopic = `right(topic, ${OWNER_TOPIC_SUFFIX.length}) = '${OWNER_TOPIC_SUFFIX}'`;
	// The `:owner` topics that have events, or null where reading the table is
	// faster than jumping from topic to topic in the index. The sequence table
	// cannot answer this: an event can outlive the sequence row of its topic.
	async function ownerTopics(slot) {
		const res = await client.query(`WITH RECURSIVE long AS MATERIALIZED (
				SELECT (SELECT count(*) FROM ${seqTable} WHERE vacant_until IS NULL) * 100 < (SELECT reltuples FROM pg_class WHERE oid = '${table}'::regclass) AS jump
			), topics AS (
				(SELECT topic FROM ${table} WHERE (SELECT jump FROM long) ORDER BY topic LIMIT 1)
				UNION ALL
				SELECT (SELECT r.topic FROM ${table} r WHERE r.topic > t.topic ORDER BY r.topic LIMIT 1) FROM topics t WHERE t.topic IS NOT NULL
			) SELECT jump, ARRAY(SELECT topic FROM topics WHERE ${isOwnerTopic}) AS topics FROM long`, undefined, slot && { slot });
		return res.rows[0].jump ? res.rows[0].topics : null;
	}
	// The rows of room owner entries: `named` name this user, `entries` also have
	// those with a user_id of `stamps`, from a version that asked the extractor.
	// SQL cannot read a payload that jsonb had to store as text.
	async function ownerEntries(tenantId, userId, stamps, slot) {
		const topics = await ownerTopics(slot);
		const keys = [roomOwnerKey(false, tenantId, userId), roomOwnerKey(true, tenantId, userId)];
		const res = topics?.length === 0 ? { rows: [] } : await client.query(
			`SELECT ${pkCol} AS id, topic, event, data FROM ${table}
			  WHERE ${topics ? 'topic = ANY($3::text[])' : isOwnerTopic} AND event = 'set'
			    AND (data->>'key' = ANY($1::text[]) OR data->'svti:json' IS NOT NULL OR user_id = ANY($2::text[]))`,
			[keys.filter(holdsText), stamps.filter(stamp => stamp !== null), ...(topics ? [topics] : [])], slot && { slot }
		);
		const named = [], entries = [];
		for (const row of res.rows) {
			const shared = row.topic.startsWith(SHARED_TOPIC_NS), data = decodeJsonb(row.data);
			if (!isRoomOwnerEvent(row.topic, row.event, data)) continue;
			entries.push(row.id);
			if ((shared || topicInTenant(tenantId, row.topic)) && data.key === roomOwnerKey(shared, tenantId, userId)) named.push(row.id);
		}
		return { named, entries };
	}

	// Events that 0.5 stored name no user, so the extractor reads them now. One
	// it cannot read may be this user's.
	async function unstampedEvents(tenantId, userId, slot) {
		const ids = [], unread = { count: 0, first: null };
		let unscoped = false;
		for (let after = 0, rows; rows?.length !== 0; after = rows.at(-1)?.id) {
			({ rows } = await client.query(
				`SELECT ${pkCol} AS id, topic, event, data FROM ${table} WHERE user_id IS NULL AND ${pkCol} > $1 ORDER BY ${pkCol} LIMIT ${UNSTAMPED_PAGE}`,
				[after], slot && { slot }
			));
			for (const { id, topic, event, data } of rows) {
				if (!topic.startsWith(SHARED_TOPIC_NS) && !topicInTenant(tenantId, topic)) continue;
				const message = { topic, event, data: decodeJsonb(data) };
				if (isRoomOwnerEvent(topic, event, message.data)) continue;
				try {
					const owns = ownsEvent(message, tenantId, userId, forgetUserId, options.forgetTenantId);
					if (owns) ids.push(id);
					else unscoped ||= owns === null;
				} catch {
					unread.first ??= id;
					unread.count++;
				}
			}
		}
		return { ids, unscoped, unread };
	}

	const tracker = {
		get features() { return features; },
		sharedParticipantKeys: sharedOwner !== null,
		tellsLostEvents: true,
		ready: schema.ready,
		status: schema.status,
		recheck: schema.recheck,
		async publish(platform, topic, event, data, options) {
			const given = publishSeq(options);
			assertPublishNames(topic, event);
			// Serialize and size-check before the storage try-block. Caller-input
			// failures must not enter the breaker or trigger local fan-out.
			let payload, userId;
			try { payload = encodeReplayPayload(data, 'publish', maxDataBytes); }
			catch (error) { throw losses.refuse(platform, topic, given, error); }
			const publish = replayPublisher(platform);
			markReplayPlatform(platform);
			try { userId = ownerColumn(topic, event, data, payload); }
			catch (error) { throw losses.refuse(platform, topic, given, error); }
			return enqueue({ platform, topic, event, data, given, payload, publish, userId });
		},

		async publishBatch(platform, messages) {
			if (!Array.isArray(messages)) {
				throw new Error('postgres replay: publishBatch expects an array of { topic, event, data } messages');
			}
			if (messages.length === 0) return true;
			markReplayPlatform(platform);

			// Fail-closed: validate and serialize EVERY message before the
			// storage try-block. One bad payload rejects the whole batch with
			// nothing persisted - mirroring publish(), a caller-input bug must
			// not trigger the localFanoutOnStorageFailure durability fallback.
			const topics = new Array(messages.length);
			const events = new Array(messages.length);
			const data = new Array(messages.length);
			const payloads = new Array(messages.length);
			const userIds = new Array(messages.length);
			// One drawn epoch per topic, used only if the batch creates it.
			const epochs = new Array(messages.length);
			const drawn = new Map();
			for (let i = 0; i < messages.length; i++) {
				const msg = messages[i];
				const topic = msg?.topic;
				const event = msg?.event;
				if (typeof topic !== 'string' || topic.length === 0 || typeof event !== 'string') {
					throw new Error('postgres replay: publishBatch messages need a non-empty string topic and a string event');
				}
				// Same one-pass serialization and bound as publish().
				data[i] = msg.data;
				topics[i] = topic;
				events[i] = event;
				try {
					payloads[i] = encodeReplayPayload(data[i], 'publishBatch', maxDataBytes);
					userIds[i] = ownerColumn(topic, event, data[i], payloads[i]);
				} catch (error) {
					lostBatch(platform, messages.map(message => message?.topic).filter(name => typeof name === 'string'), false);
					throw error;
				}
				if (!drawn.has(topic)) drawn.set(topic, drawEpoch());
				epochs[i] = drawn.get(topic);
			}
			return enqueue({ batch: true, platform, data, values: [topics, events, payloads, userIds, epochs] }, [...drawn.keys()]);
		},

		async seq(topic) {
			const res = await withBreaker(b, async () => {
				await ensureTable();
				return client.query({
					...readStatement(topic, 'replay_seq_' + table, `SELECT (CASE WHEN ${expired('s')} THEN 0 ELSE seq END)::bigint AS current_seq
					         FROM ${seqTable} s
					        WHERE topic = $1`),
					values: [topic]
				});
			});
			return res.rows.length > 0 ? parseInt(res.rows[0].current_seq, 10) : 0;
		},

		async gap(topic, lastSeenSeq) {
			if (!Number.isInteger(lastSeenSeq) || lastSeenSeq < 0) {
				throw new Error(`postgres replay: lastSeenSeq must be a non-negative integer, got ${describeArgument(lastSeenSeq)}`);
			}
			if (lastSeenSeq === 0) return { truncated: false, missingFrom: null };

			const read = await withBreaker(b, async () => {
				await ensureTable();
				return readGeneration(topic, lastSeenSeq, null, false, false, true);
			});
			if (read.lost) return { truncated: true, missingFrom: lastSeenSeq + 1 };
			return replayGap(lastSeenSeq, read.seq, read.floor, read.events[0]?.seq);
		},

		async since(topic, since, epoch) {
			// Reject malformed since values defensively, matching the Redis
			// backends: a negative bound in `seq > $2` returns the entire
			// buffer - a data-leak vector for buggy host code that forwards
			// client input unchecked.
			const safe = Number.isSafeInteger(since) && since >= 0;
			if (!safe && (epoch == null || !Number.isInteger(since) || since < 0)) return [];
			if (epoch != null) {
				return withBreaker(b, async () => {
					await ensureTable();
					const read = await readGeneration(topic, since, epoch, true);
					if (read.stale || read.lost) return null;
					if (!safe) return [];
					return replayLost(read, read.events, read.events.length, since) ? null : read.events;
				});
			}
			const res = await withBreaker(b, async () => {
				await ensureTable();
				// Rows below the window can still wait for a grouped trim.
				return client.query({
					...readStatement(topic, 'replay_since_' + table, `SELECT seq, topic, event, data
					   FROM ${table}
					  WHERE topic = $1
					    AND seq > GREATEST($2, (SELECT seq - $3::bigint FROM ${seqTable}
					                             WHERE topic = $1 AND caller_floor IS NULL))
					    AND seq <= COALESCE((SELECT seq FROM ${seqTable} WHERE topic = $1), 9223372036854775807)
					  ORDER BY seq ASC`),
					values: [topic, since, maxSize]
				});
			});
			return res.rows.map((row) => ({
				seq: parseInt(row.seq, 10),
				topic: row.topic,
				event: row.event,
				data: decodeJsonb(row.data)
			}));
		},

		async read(topic, sinceSeq, epoch) {
			const valid = Number.isSafeInteger(sinceSeq) && sinceSeq >= 0;
			const result = await withBreaker(b, async () => {
				await ensureTable();
				return readGeneration(topic, valid ? sinceSeq : Number.MAX_SAFE_INTEGER, epoch, true, true);
			});
			const { seq, epoch: current } = result;
			const events = valid && sinceSeq <= seq && !result.stale && (!result.lost || epoch == null) ? result.events : [];
			const complete = valid && sinceSeq <= seq && !result.stale && !result.lost
				&& (epoch != null || result.floor !== null) && !replayLost(result, events, events.length, sinceSeq);
			return { events, seq, epoch: current, complete };
		},

		replay(ws, topic, sinceSeq, platform, reqId, epoch, event, preAuthorized) {
			return serveReplay(ws, topic, platform, reqId, preAuthorized,
				(safeReqId, send) => replayGranted(ws, topic, sinceSeq, send, safeReqId, epoch, event, platform, preAuthorized));
		},

		/**
		 * Right-to-erasure (`live.forget`): delete the room owner entries that
		 * name this user, and with a `forgetUserId` extractor every buffered
		 * event stamped with this user's id. Leaves the seq counters untouched -
		 * a hole in the buffer is already handled by the truncation-detection
		 * path on resume.
		 * @param {string | null} tenantId
		 * @param {string} userId
		 * @returns {Promise<number>} buffered events removed
		 */
		async purgeUser(tenantId, userId) {
			if (!isTenantId(tenantId)) {
				throw new TypeError('postgres replay: purgeUser tenant id must be null or 1-64 characters of [a-zA-Z0-9_.:-]');
			}
			if (typeof userId !== 'string' || userId.length === 0) return 0;
			// Scoped by the topic's tenant namespace, the same rule the room-owner
			// and presence-roster legs of the SAME purge already apply. Deleting
			// on `user_id` alone honoured the tenant argument nowhere: one
			// `purgeUser('acme', u)` scoped the Redis legs to acme and erased that
			// user's buffered events in every OTHER tenant too. An untenanted
			// deployment is unaffected - no topic carries the prefix, so the null
			// scope still matches all of them.
			const scope = tenantTopicSql(tenantId, 3);
			// A shared row holds the pair when the store that wrote it had both
			// extractors. Its plain id names a user without a tenant, but only
			// where no store has a tenant extractor; elsewhere the row stays and
			// fails the purge. An id as earlier versions stored it can look like a
			// pair, so it counts only where no pairs are. A room owner entry says
			// itself whose it is, whatever user_id an earlier version gave it.
			const shared = `left(topic, ${SHARED_TOPIC_NS.length}) = '${SHARED_TOPIC_NS}'`;
			const stampOwned = ` OR ${pkCol} <> ALL($6::bigint[]) AND ((user_id = $4::text AND ${shared}) OR (user_id = $2 AND ${scope.sql}${sharedOwner ? ` AND NOT ${shared}` : ''}) OR (user_id = $5::text AND ${scope.sql} AND NOT ${shared}))`;
			const owned = `(${pkCol} = ANY($1::bigint[])${forgetUserId ? stampOwned : ''})`;
			const unscoped = forgetUserId && (sharedOwner || tenantId !== null) ? `EXISTS (SELECT 1 FROM ${table} WHERE user_id = $2 AND ${shared} AND ${pkCol} <> ALL($6::bigint[]))` : 'FALSE';
			const stamps = forgetUserId ? [userIdColumn(userId), identityTuple({ tenantId, userId }), plainUserId(userId)] : [];
			// Deleting one user's events can take a while on a full store. Only
			// the writes made before this call have to come first.
			const result = await erasePast(slot => withBreaker(b, async () => {
				await ensureTable(slot);
				const { named, entries } = await ownerEntries(tenantId, userId, stamps, slot);
				const earlier = forgetUserId && await unstampedEvents(tenantId, userId, slot);
				if (earlier) named.push(...earlier.ids);
				else if (!named.length) return null;
				// Lock every affected topic's sequence row in deterministic topic order
				// before deleting event rows, matching publish and trimCallerTopic so
				// concurrent caller-numbered publishes and erasures cannot deadlock.
				const res = await client.query(
					`WITH locked AS MATERIALIZED (
						SELECT s.topic, s.seq, s.caller_floor FROM ${seqTable} s
						 WHERE s.topic IN (SELECT DISTINCT topic FROM ${table} WHERE ${owned})
						 ORDER BY s.topic FOR UPDATE
					), removed_replay AS (
						DELETE FROM ${table} r
						 WHERE ${owned.replace(rowColumns, 'r.$1')}
						   AND (r.topic IN (SELECT topic FROM locked) OR NOT EXISTS (SELECT 1 FROM ${seqTable} s WHERE s.topic = r.topic))
						 RETURNING r.topic, r.seq
					), raised AS (
						UPDATE ${seqTable} s SET caller_floor = GREATEST(s.caller_floor, gone.high)
						  FROM (SELECT r.topic, max(r.seq) AS high FROM removed_replay r
						        JOIN locked l ON l.topic = r.topic AND r.seq <= l.seq AND l.caller_floor IS NOT NULL GROUP BY r.topic) gone
						 WHERE s.topic = gone.topic AND s.caller_floor IS NOT NULL
					) SELECT count(*)::bigint AS removed, ${unscoped} AS unscoped FROM removed_replay`,
					forgetUserId ? [named, stamps[0], scope.value, stamps[1], stamps[2], entries] : [named], slot && { slot }
				);
				return { removed: res.rows[0].removed, unscoped: res.rows[0].unscoped || earlier?.unscoped, unread: earlier?.unread };
			}));
			const removed = Number(result?.removed) || 0;
			if (result?.unscoped) throw unscopedReplayErasure('postgres replay', removed);
			if (result?.unread?.count) throw unreadableErasure('postgres replay', table, pkCol, result.unread, removed);
			return removed;
		},

		async clear() {
			await erase(slot => withBreaker(b, async transactionScope => {
				await ensureTable(slot);
				// Delete every seq-table row and every data row. A republished
				// topic draws a new random epoch, so a long-lived client holding
				// a pre-clear epoch mismatches and rehydrates. Run both in a
				// transaction so an interruption cannot leave data rows gone while
				// the seq counters remain. A pooled-connection BEGIN/COMMIT is
				// required because the default `client.query()` may check out a
				// different connection per call.
				await withTransaction(transactionClient(slot), async (tx) => {
					// Lock/delete every seq-counter row FIRST in deterministic topic
					// order - the same order used by `publishBatch` and `purgeUser`.
					// Deleting the data first left the counter unlocked, so a publish
					// could interleave between the two deletes, bump the old counter,
					// and persist a row whose seq the post-clear numbering then
					// re-issues (a duplicate (topic, seq)). Holding the counter locks
					// for the rest of the transaction serializes any concurrent
					// publish behind COMMIT.
					await tx.query(`WITH locked AS MATERIALIZED (
						SELECT topic FROM ${seqTable} ORDER BY topic FOR UPDATE
					) DELETE FROM ${seqTable} s USING locked l WHERE s.topic = l.topic`);
					await tx.query(`DELETE FROM ${table}`);
				}, undefined, transactionScope);
				epochCache.clear();
			}));
		},

		async clearTopic(topic) {
			await erase(slot => withBreaker(b, async transactionScope => {
				await ensureTable(slot);
				const res = await withTransaction(transactionClient(slot), async (tx) => {
					// Lock/reset the seq-table row FIRST - the same row a publish to
					// this topic contends on. Keep the row with seq reset to 0 and a
					// newly drawn epoch (never the one it replaces), so the next publish
					// issues seq = 1 under it: a client that subscribed after the
					// clear resumes by gap-fill. Holding this row lock for the rest of
					// the transaction serializes any concurrent publish behind COMMIT;
					// deleting the data first (the old order) left a window where a
					// publish bumped the old counter and persisted a row whose seq the
					// reset numbering then re-issued - a duplicate (topic, seq).
					const r = await tx.query(
						`INSERT INTO ${seqTable} (topic, seq, epoch, last_used_at)
						      VALUES ($1, 0, $2, now())
						 ON CONFLICT (topic)
						   DO UPDATE SET seq = 0, last_used_at = now(), vacant_until = NULL, caller_floor = NULL,
						                 epoch = CASE WHEN ${seqTable}.seq = 0 AND ${held(seqTable)} THEN ${seqTable}.epoch
						                      WHEN ${seqTable}.epoch = EXCLUDED.epoch
						                              THEN EXCLUDED.epoch % 4294967295 + 1
						                              ELSE EXCLUDED.epoch END
						   RETURNING epoch, NOT EXISTS (SELECT 1 FROM ${seqTable} o WHERE o.topic = $1 AND o.vacant_until IS NULL) AS created`, [topic, drawEpoch()]);
					await tx.query(
						`DELETE FROM ${table}
						  WHERE topic = $1`, [topic]);
					return r;
				}, undefined, transactionScope);
				if (res.rows.length > 0) epochCacheSet(topic, parseInt(res.rows[0].epoch, 10));
				if (res.rows[0]?.created === true) await enforceMaxTopics(slot);
			}), [topic]);
		},

		destroy() {
			losses.stop();
			cleanup.stop();
		},

		/**
		 * Current stored generation of a topic's seq space. An empty topic
		 * receives a drawn expiring vacant generation that its first publish
		 * adopts; legacy pre-epoch rows read as 0.
		 * @param {string} topic
		 * @returns {Promise<number>}
		 */
		currentEpoch(topic) {
			return currentEpoch(topic);
		},

		/**
		 * Synchronous best-effort read of a topic's epoch from the in-process
		 * cache (populated by publishes, reads and clearTopic). Returns the
		 * baseline 0 for a topic not yet observed by this process.
		 * @param {string} topic
		 * @returns {number}
		 */
		cachedEpoch(topic) {
			return epochCache.get(topic) ?? 0;
		},

		// Returns a hook function for `hooks.ws.resume`. Shared body (epoch
		// match/rehydrate semantics + batched epoch reads + concurrent
		// per-topic gap-fills): `createResumeHook` in shared/replay-helpers.js.
		resumeHook() {
			return createResumeHook({
				currentEpochs: losses.epochs(currentEpochs),
				// Forwards `reqId`, `epoch` and `preAuthorized` too. A 4-arity forwarder
				// drops the flag, and `replay()` then re-runs the app's subscribe
				// hook for every topic the hook just authorized - once more per
				// topic, and from inside Promise.all, so with no concurrency
				// bound at all.
				replay: (ws, topic, seq, platform, reqId, epoch, preAuthorized) =>
					tracker.replay(ws, topic, seq, platform, reqId, epoch, undefined, preAuthorized),
				onTruncate: () => mResumeTopicOverflows?.inc()
			});
		}
	};
	return tracker;
}
