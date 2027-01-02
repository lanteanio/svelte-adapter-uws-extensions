/**
 * Postgres-backed dead-letter store for svelte-realtime's outbound-webhook DLQ.
 *
 * Implements the same interface as svelte-realtime's in-memory
 * `createDeadLetterStore` (`add` / `get` / `remove` / `count` / `list` /
 * `summary` / `clear`), but persists undeliverable webhook events in a Postgres
 * table so they survive restarts and are shared across every instance in a
 * cluster. Wire it with `configureWebhooks({ deadLetter: createDeadLetter(pgClient) })`.
 * svelte-realtime awaits the asynchronous store methods.
 *
 * Table schema (migrated automatically when `autoMigrate` is true):
 *   svti_dead_letter (
 *     svti_dead_letter_id BIGSERIAL PRIMARY KEY,
 *     webhook_id TEXT,
 *     topic      TEXT   NOT NULL,
 *     event      TEXT,
 *     data       JSONB,
 *     attempts   INT    NOT NULL DEFAULT 0,
 *     error      TEXT,
 *     failed_at  BIGINT NOT NULL,
 *     user_id    TEXT,
 *     scope      TEXT   NOT NULL DEFAULT '',
 *     capture_key TEXT, capture_identity TEXT, capture_hash TEXT,
 *     traceparent TEXT, tracestate TEXT,
 *     data_bytes BIGINT
 *   )
 *   + index on (topic), (failed_at), (user_id) and (scope, svti_dead_letter_id)
 *   + unique index on (capture_hash) WHERE capture_hash IS NOT NULL
 *
 *   svti_dead_letter_scopes (
 *     scope   TEXT   PRIMARY KEY,
 *     records BIGINT NOT NULL,
 *     oldest  BIGINT NOT NULL
 *   )
 *   + statement triggers on svti_dead_letter that keep `records` equal to the
 *     number of rows per scope and `oldest` at its lowest id, for every INSERT,
 *     UPDATE, DELETE and TRUNCATE
 *
 *   svti_dead_letter_purges (
 *     scope     TEXT   NOT NULL,
 *     user_id   TEXT   NOT NULL,
 *     purged_at BIGINT NOT NULL,
 *     PRIMARY KEY (scope, user_id)
 *   )
 *   + index on (purged_at)
 *
 * Captures and purges for one tenant/user serialize under a transaction-scoped
 * advisory lock. Purge writes its fence and deletes records atomically, so a
 * delivery that started before the purge cannot commit after it and resurrect
 * its payload. A fence lives 10 minutes, as in the in-memory store, and expired
 * fences are pruned by the same bounded cleanup passes.
 *
 * Retention uses `max` and optional `ttlMs`. Above `max`, cleanup deletes the
 * oldest ids of the tenant scope holding the most records; between equally
 * large scopes, the one holding the oldest record pays first. A scope at or
 * under `max / scopes present` never loses records to another scope's
 * overflow. `scope` is the tenant scope the erasure fences use (`~` for an
 * untenanted topic, `''` for a malformed tenant topic); the migration derives
 * it from the topic of rows already present. A size trim reads the per-scope
 * counts and deletes through the (scope, id) index, never walking the whole
 * record table. `ready()` also compares the counts with the rows and rebuilds
 * them when they differ, which only writes that bypass the triggers cause (a
 * restore that loads counts and records with triggers enabled, a session in
 * replica mode).
 * Writes and periodic maintenance share bounded cleanup transactions; large
 * backlogs drain over multiple passes. Reads exclude expired records even while
 * physical deletion is pending. Replica maintenance uses a per-table lock.
 *
 * Retention clocks off the DATABASE (`now()`), never the caller-supplied
 * `failedAt`: a skewed or hostile producer stamp can then neither mass-evict
 * healthy records nor pin its own forever. The stored stamp is clamped to
 * (0, db-now] at insert; an implausible stamp becomes the database's now.
 *
 * @module svelte-adapter-uws-extensions/postgres/dead-letter
 */

import { createHash } from 'node:crypto';
import { assertSafeTableName } from '../shared/pg-migrate.js';
import { participantKey, sharedCapture } from '../shared/dead-letter-identity.js';
import { boundedDeadLetterWrite } from '../shared/dead-letter-writes.js';
import { pageRequest, decodeBoundary, encodeBoundary, selectPage } from '../shared/dead-letter-page.js';
import { withBreaker, pgFailure } from './_breaker.js';
import { pastLimitClient } from './_pool-operations.js';
import { decodeJsonb, displayText, encodeJsonb } from './_jsonb.js';
import { createStoreSchema } from './migrations.js';
import { scheduleCleanup } from './_cleanup.js';
import { TENANT_TOPIC_NS, tenantTopicSql, topicTenantScope } from '../shared/tenant-topic.js';
import { isTenantId, userIdExtractor } from '../shared/forget-identity.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { emitRegisteredFailure, firstReportInProcess } from '../shared/diagnostic.js';
import { createBackgroundMetrics } from '../shared/background-metrics.js';
import { samplePgBackgroundQueue } from '../shared/background-queue.js';
import { assertPgOpen } from './_client-lifecycle.js';
import { monotonicNow } from '../shared/runtime.js';
import { withTransaction } from '../shared/pg-tx.js';
import { carriedTraceContext, normalizeTraceContext } from '../shared/trace-context.js';

// How long a purge fences captures of deliveries that started before it. The
// in-memory store's window; a delivery whose retries outlast it is the
// residual every backend shares.
const FORGET_TOMBSTONE_MS = 10 * 60 * 1000;

// Rounds of insert-or-read a keyed capture makes before it rejects, when the
// row holding its key keeps disappearing between the conflict and the read.
const KEYED_ROUNDS = 3;

// Every statement that adds or deletes records runs at read committed,
// whatever the server or role default. Captures and purges read fences and
// records after waiting on the erasure lock, and under a repeatable-read
// snapshot they would miss a fence or capture committed during the wait.
// The scope-count triggers update one row per tenant scope that concurrent
// writers share; under repeatable read, a row another transaction changed
// after the snapshot fails the statement with a serialization error, while
// read committed waits for that writer and applies the change on top.
const READ_COMMITTED_TX = { isolation: 'read committed' };
import { defineOptions, describeValue, option } from '../shared/options.js';
import { synchronous } from '../shared/callbacks.js';

/**
 * @typedef {Object} PgDeadLetterOptions
 * @property {string} [table='svti_dead_letter'] - Table name.
 * @property {number} [max=1000] - Retention target. Above it the oldest ids of
 *   the tenant scope holding the most records are evicted in bounded passes.
 * @property {number} [ttlMs=0] - Drop records older than this many ms (0 = no TTL).
 *   Reads exclude expired rows; bounded write-time and idle cleanup delete them.
 * @property {boolean} [autoMigrate=true] - Apply the versioned schema migrations automatically through a session-capable connection; false only validates the schema read-only on ready().
 * @property {number} [cleanupInterval=60000] - Maximum jitter delay between bounded
 *   cleanup passes (ms). 0 disables the timer; write-time cleanup remains.
 * @property {Function} [forgetUserId] - Extract the user from the event.
 * @property {Function} [forgetTenantId] - Extract the tenant for a shared event.
 * @property {object} [breaker] - Circuit breaker for fault isolation.
 * @property {object} [metrics] - Prometheus registry for the `dead_letter_added_total`
 *   and `dead_letter_evicted_total` counters.
 */

// PostgreSQL text cannot hold NUL and the driver encodes lone surrogates
// as U+FFFD. Never erase or fence a different participant via conversion.
function checkUserId(id) {
	if (id.includes('\0') || !id.isWellFormed()) throw new TypeError('postgres dead-letter: user id must be valid Unicode without NUL');
}

const validateOptions = defineOptions({
	factory: 'createDeadLetter',
	label: 'postgres dead-letter',
	types: 'PgDeadLetterOptions in postgres/dead-letter.d.ts'
}, {
	table: option.known,
	max: option.known,
	ttlMs: option.known,
	autoMigrate: option.boolean,
	cleanupInterval: option.known,
	forgetUserId: option.known,
	forgetTenantId: option.known,
	breaker: option.collaborator,
	metrics: option.collaborator
});

/**
 * Create a Postgres-backed dead-letter store.
 *
 * @param {import('./index.js').PgClient} client
 * @param {PgDeadLetterOptions} [options]
 */
export function createDeadLetter(client, options = {}) {
	options = validateOptions(options);
	if (options.max !== undefined && (!Number.isInteger(options.max) || options.max <= 0)) {
		throw new Error(`postgres dead-letter: max must be a positive integer, got ${describeValue(options.max)}`);
	}
	if (options.ttlMs !== undefined && (!Number.isInteger(options.ttlMs) || options.ttlMs < 0)) {
		throw new Error(`postgres dead-letter: ttlMs must be a non-negative integer, got ${describeValue(options.ttlMs)}`);
	}
	if (options.forgetTenantId !== undefined && typeof options.forgetTenantId !== 'function') {
		throw new TypeError('postgres dead-letter: forgetTenantId must be a function');
	}
	if (options.forgetUserId !== undefined && typeof options.forgetUserId !== 'function') {
		throw new Error('postgres dead-letter: forgetUserId must be a function (record) => userId');
	}
	// Right-to-erasure: a DLQ record's payload is app-defined, so the store cannot
	// find a user's records on its own. When set, this extracts the owning userId
	// from the record at write time into a user_id column so `live.forget` can drop
	// the user's undelivered payloads. Unset => not user-purgeable.
	const forgetUserId = userIdExtractor('postgres dead-letter', options.forgetUserId);
	const forgetTenantId = synchronous(options.forgetTenantId);
	const rawTable = options.table || 'svti_dead_letter';
	assertSafeTableName(rawTable, 'postgres dead-letter');
	const table = rawTable.toLowerCase();
	const purgeTable = table + '_purges';
	const scopeTable = table + '_scopes';
	const pkCol = table + '_id';
	const max = Number.isInteger(options.max) && options.max > 0 ? options.max : 1000;
	const ttlMs = Number.isInteger(options.ttlMs) && options.ttlMs >= 0 ? options.ttlMs : 0;
	if (ttlMs === 0 && !forgetUserId && firstReportInProcess(EXTENSIONS_ERROR_IDS.POSTGRES_DEAD_LETTER_RETENTION_UNBOUNDED)) {
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.POSTGRES_DEAD_LETTER_RETENTION_UNBOUNDED);
	}
	const autoMigrate = options.autoMigrate !== false;
	const cleanupInterval = options.cleanupInterval !== undefined ? options.cleanupInterval : 60000;

	const b = options.breaker;
	const m = options.metrics;
	if (m) assertPgOpen(client);
	const mt = m?.mapTopic || (() => 'all');
	const mAdded = m?.counter('dead_letter_added_total', 'Undeliverable webhook events captured to the dead-letter store', ['topic']);
	const mEvicted = m?.counter('dead_letter_evicted_total', 'Dead-letter records evicted by the max cap from the tenant scope holding the most records');

	const schema = createStoreSchema(client, 'dead-letter', table, autoMigrate);
	const ensureTable = schema.ensure;

	// Take the per-identity erasure lock and return the database clock read
	// after it was granted. The lock key is the fence table's OID (the same
	// search_path resolution as the statements that follow, so differently
	// cased spellings of one table share it), tenant scope and user; unrelated
	// identities never serialize. The clock comes from the outer query, which
	// runs only once the locking subquery has produced its row.
	async function lockErasure(tx, scope, userId) {
		const res = await tx.query(
			`SELECT (extract(epoch from clock_timestamp()) * 1000)::bigint AS db_now
			   FROM (SELECT pg_advisory_xact_lock(hashtextextended($1::regclass::oid::text || ':' || $2 || ':' || $3, 0))) AS locked`,
			[purgeTable, scope, userId]
		);
		return Number(res.rows[0].db_now);
	}

	/** Map a DB row (snake_case, bigints-as-strings) to the camelCase record. */
	function rowToRecord(row) {
		if (!row) return null;
		return {
			id: String(row[pkCol]),
			webhookId: row.webhook_id,
			topic: row.topic,
			event: row.event,
			data: decodeJsonb(row.data),
			attempts: row.attempts | 0,
			error: row.error,
			failedAt: Number(row.failed_at),
			traceContext: carriedTraceContext(row),
			key: row.capture_key == null ? null : JSON.parse(row.capture_key)
		};
	}

	async function trimExpired(budget) {
		if (ttlMs === 0) return;
		while (budget.available) {
			const limit = budget.limit;
			const count = await budget.remove(`WITH expired AS (
				SELECT ${pkCol} FROM ${table}
				WHERE failed_at <= (extract(epoch from now()) * 1000)::bigint - $1
				ORDER BY failed_at, ${pkCol} LIMIT $2 FOR UPDATE SKIP LOCKED
			) DELETE FROM ${table} d USING expired WHERE d.${pkCol} = expired.${pkCol}`, [ttlMs, limit]);
			if (count < limit) break;
		}
	}
	// Fair-share size trim. A read of the per-scope counts (one row per scope
	// holding records) names the largest scope (ties to the one holding the
	// oldest record), the excess over `max` and the runner-up's count. A scope
	// larger than the runner-up gives up its oldest ids down to the runner-up's
	// count. Equally large scopes each give up their oldest record, the scopes
	// holding the oldest records first, so a tie drains a batch per statement.
	// The deletes bind the scope or count and the row count as values, so the
	// planner walks the (scope, id) index for exactly those rows instead of
	// estimating an unknown limit. Under the cap nothing is deleted. Returns
	// the rows evicted.
	async function trimSize(budget) {
		let evicted = 0;
		while (budget.available) {
			const { rows: [heaviest] } = await budget.query(`SELECT scope, records, (sum(records) OVER ())::bigint - $1::bigint AS excess,
				       lead(records) OVER (ORDER BY records DESC, oldest, scope) AS runner_up
				  FROM ${scopeTable} ORDER BY records DESC, oldest, scope LIMIT 1`, [max]);
			const excess = heaviest ? Number(heaviest.excess) : 0;
			if (excess <= 0) break;
			const records = Number(heaviest.records);
			const runnerUp = heaviest.runner_up == null ? 0 : Number(heaviest.runner_up);
			const count = runnerUp < records
				? await budget.remove(`WITH victims AS (
					SELECT ${pkCol} FROM ${table} WHERE scope = $1 ORDER BY ${pkCol} LIMIT $2 FOR UPDATE SKIP LOCKED
				) DELETE FROM ${table} d USING victims WHERE d.${pkCol} = victims.${pkCol}`, [heaviest.scope, Math.min(excess, budget.limit, records - runnerUp)])
				: await budget.remove(`WITH victims AS (
					SELECT ${pkCol} FROM ${table} WHERE ${pkCol} IN (
						SELECT (SELECT min(r.${pkCol}) FROM ${table} r WHERE r.scope = c.scope)
						  FROM ${scopeTable} c WHERE c.records = $1 ORDER BY c.oldest, c.scope LIMIT $2
					) FOR UPDATE SKIP LOCKED
				) DELETE FROM ${table} d USING victims WHERE d.${pkCol} = victims.${pkCol}`, [records, Math.min(excess, budget.limit)]);
			evicted += count;
			if (count === 0 || count >= excess) break;
		}
		return evicted;
	}
	async function trimPurges(budget) {
		// Without an extractor purgeUser writes no fences, so the pass would
		// only cost each capture two more statements.
		if (!forgetUserId) return;
		while (budget.available) {
			const limit = budget.limit;
			const count = await budget.remove(`WITH expired AS (
				SELECT scope, user_id FROM ${purgeTable}
				WHERE purged_at < (extract(epoch from now()) * 1000)::bigint - $1
				ORDER BY purged_at LIMIT $2 FOR UPDATE SKIP LOCKED
			) DELETE FROM ${purgeTable} p USING expired
			 WHERE p.scope = expired.scope AND p.user_id = expired.user_id`, [FORGET_TOMBSTONE_MS, limit]);
			if (count < limit) break;
		}
	}
	// Rebuild the counts from the rows, holding count updates off meanwhile:
	// a capture waits for the rebuild instead of racing it.
	const REBUILD = [
		`LOCK TABLE ${scopeTable} IN EXCLUSIVE MODE`,
		`DELETE FROM ${scopeTable}`,
		`INSERT INTO ${scopeTable} (scope, records, oldest) SELECT scope, count(*), min(${pkCol}) FROM ${table} GROUP BY scope`
	];
	// Set when ready() found drift but could not take the lock in time; the
	// next cleanup pass rebuilds first, retrying with the pass backoff.
	let repairPending = false;
	// Constant-shape reads of the existing scope counts and expiry indexes
	// avoid a housekeeping transaction when the committed capture fits.
	const retentionNeeded = `SELECT coalesce(sum(records), 0) > $1::bigint
		${ttlMs > 0 ? `OR EXISTS (SELECT 1 FROM ${table} WHERE failed_at <= (extract(epoch from now()) * 1000)::bigint - ${ttlMs})` : ''}
		${forgetUserId ? `OR EXISTS (SELECT 1 FROM ${purgeTable} WHERE purged_at < (extract(epoch from now()) * 1000)::bigint - ${FORGET_TOMBSTONE_MS})` : ''}
		AS needed FROM ${scopeTable}`;
	let ttlFirst = true;
	const cleanup = scheduleCleanup({
		client, table, kind: 'dead-letter', interval: cleanupInterval, metrics: m, coalesce: true,
		async neededAfterWrite() {
			if (repairPending) return true;
			try { return (await client.query(retentionNeeded, [max])).rows[0]?.needed !== false; }
			catch { return true; } // Let the maintenance pass report backend failures.
		},
		ready: ensureTable, healthy: () => !b || b.isHealthy,
		success: () => b?.success(),
		// A pass deletes rows whose triggers update shared per-scope count rows,
		// which captures update too. A pass that hits its lock timeout waiting
		// for one met ordinary contention, not a failing database, so it stays
		// out of the breaker; the next pass retries.
		failure: error => { if (error?.code !== '55P03') pgFailure(b, error); },
		committed: ({ evicted, repaired }) => {
			if (repaired) repairPending = false;
			if (evicted > 0) mEvicted?.inc(evicted);
		},
		isolation: READ_COMMITTED_TX.isolation,
		async work(budget) {
			const repaired = repairPending;
			if (repaired) for (const statement of REBUILD) await budget.query(statement);
			const expiredFirst = ttlFirst;
			ttlFirst = !ttlFirst;
			if (expiredFirst) await trimExpired(budget);
			const evicted = await trimSize(budget);
			if (!expiredFirst) await trimExpired(budget);
			await trimPurges(budget);
			return { evicted, repaired };
		}
	});
	// The triggers keep the counts for every writer, so they only drift
	// through writes that bypass them (a restore that loads counts and
	// records with triggers enabled, a session in replica mode). ready() compares them with the
	// rows in one read and, on a difference, rebuilds them. When captures keep
	// the count rows locked past the lock timeout, ready() still resolves and
	// the cleanup passes take over the rebuild, so boot never fails on load.
	let reconciled = null;
	function reconcileCounts() {
		reconciled ??= (async () => {
			const drift = await withBreaker(b, () => client.query(`SELECT EXISTS (
				SELECT 1 FROM (SELECT scope, count(*) AS n FROM ${table} GROUP BY scope) r
				FULL JOIN ${scopeTable} c USING (scope) WHERE r.n IS DISTINCT FROM c.records
			) AS drifted`));
			if (!drift.rows[0]?.drifted) return;
			try {
				await withTransaction(client, async (tx) => {
					await tx.query("SELECT set_config('lock_timeout', '1000', true)");
					for (const statement of REBUILD) await tx.query(statement);
				}, READ_COMMITTED_TX);
			} catch (error) {
				if (error?.code !== '55P03') throw error;
				repairPending = true;
				cleanup.run().catch(() => { /* the pass reports its own failure */ });
			}
		})().catch((error) => { reconciled = null; throw error; });
		return reconciled;
	}

	const liveRows = ttlMs > 0 ? `failed_at > (extract(epoch from now()) * 1000)::bigint - ${ttlMs}` : 'TRUE';
	let background = null;
	let backgroundQueue = null;
	if (m) {
		try {
			background = createBackgroundMetrics(m, 'dlq', false);
			backgroundQueue = samplePgBackgroundQueue(client, table,
				`SELECT (SELECT coalesce(sum(records), 0) FROM ${scopeTable})
				        ${ttlMs > 0 ? `- (SELECT count(*) FROM ${table} WHERE NOT (${liveRows}))` : ''} AS queued,
				        (SELECT min(failed_at) FROM ${table} WHERE ${liveRows}) AS oldest,
				        extract(epoch from clock_timestamp()) * 1000 AS observed`, ensureTable, background);
		} catch (error) {
			cleanup.stop();
			throw error;
		}
	}

	// The delivery start on the database clock: dbNow minus the delivery's
	// monotonic duration, read after the lock reply. The reply's latency moves
	// the start earlier, so a purge at or after the true start is always
	// fenced. Monotonic time is fractional and the parameter is a bigint, so
	// floor it, again earlier. An untraced delivery starts now, so an earlier
	// purge does not drop it. Capping the duration at dbNow keeps the start a
	// plain integer.
	function deliveryStart(snap, dbNow) {
		return typeof snap.startedAt === 'number' && Number.isFinite(snap.startedAt)
			? Math.floor(dbNow - Math.min(dbNow, Math.max(0, monotonicNow() - snap.startedAt)))
			: dbNow;
	}

	// The receipt identity of a keyed capture: its webhook, the tenant its
	// topic belongs to (null for an untenanted topic, false for a malformed
	// tenant topic) and the key, as JSON text, which keeps every JavaScript
	// string intact where a text column could not (NUL, lone surrogates). The
	// unique index holds its SHA-256, so its size is bounded.
	function receiptIdentity(snap) {
		if (snap.shared) return JSON.stringify([snap.webhookId, '@s', snap.key]);
		const scope = topicTenantScope(snap.topic);
		const tenant = scope === null ? false : snap.topic.startsWith(TENANT_TOPIC_NS) ? scope : null;
		return JSON.stringify([snap.webhookId, tenant, snap.key]);
	}

	// Take the erasure lock, then report whether a purge fences this delivery.
	async function fenceHolds(tx, snap, scope, userId) {
		const dbNow = await lockErasure(tx, scope, userId);
		const fenced = await tx.query(
			`SELECT 1 FROM ${purgeTable}
			  WHERE scope = $1 AND user_id = $2 AND purged_at >= $3::bigint AND purged_at >= $4::bigint - ${FORGET_TOMBSTONE_MS}`,
			[scope, userId, deliveryStart(snap, dbNow), dbNow]
		);
		return fenced.rows.length > 0;
	}

	// What a capture transaction resolves: a stored or receipt row, nothing
	// (fenced), or an `error` that is the capture's own and not a database
	// failure. The error is thrown only after the breaker saw the transaction
	// succeed, so an unserializable payload or a key that changed hands never
	// counts against the database.
	const DROPPED = Object.freeze({ row: null, added: false });

	async function capture(snap, assertOpen, commit) {
		await ensureTable();
		assertOpen();
		// The caller's stamp is display data; the database clamps it to
		// (0, db-now] at insert so retention can trust failed_at without
		// trusting the producer's clock.
		const failedAt =
			typeof snap.failedAt === 'number' && Number.isFinite(snap.failedAt) && snap.failedAt > 0
				? Math.floor(snap.failedAt)
				: 0;
		const shared = snap.shared;
		let userId = shared?.userId ?? null;
		if (!shared && forgetUserId) {
			try { userId = forgetUserId(snap); } catch { /* extractor best-effort */ }
		}
		if (!shared && userId !== null) checkUserId(userId);
		// A record with no user, or whose topic is a malformed tenant topic no
		// purge scope contains, cannot be fenced. The row's scope column drives
		// fair-share eviction: the topic's tenant ('' for a malformed topic), or
		// one scope for all shared topics. A shared record takes the lock and the
		// fence of the participant's ordinary deliveries.
		const tenantScope = shared ? '@s' : topicTenantScope(snap.topic);
		const scope = userId === null ? null : shared ? shared.tenantId ?? '~' : tenantScope;
		// Page budgets count the original JSON, before any jsonb escaping.
		let data, serializationError;
		if (shared) ({ json: data, serializationError } = shared);
		else {
			try { data = JSON.stringify(snap.data) ?? 'null'; } catch (error) { serializationError = { error }; }
		}
		// No fence can apply and no receipt can answer: an unserializable
		// unkeyed capture fails here, as it does in the Redis store.
		if (serializationError && snap.key === null && scope === null) throw serializationError.error;
		const traceparent = snap.traceContext?.traceparent ?? null;
		const tracestate = snap.traceContext?.tracestate ?? null;
		const error = typeof snap.error === 'string' ? displayText(snap.error) : snap.error;
		const values = [snap.webhookId, snap.topic, snap.event, encodeJsonb(data), snap.attempts | 0, error, failedAt, shared ? shared.key : userId, tenantScope ?? '', traceparent, tracestate];
		const dataBytes = serializationError ? 0 : Buffer.byteLength(data);
		// The delivery has failed for good and this is what remains of it, so the
		// limit of the client does not refuse it.
		const res = await withBreaker(b, transactionScope => withTransaction(pastLimitClient(client), async (tx) => {
			// Pool checkout and BEGIN can both wait past the caller's deadline.
			assertOpen();
			if (snap.key !== null) return keyedInsert(tx, snap, scope, userId, values, dataBytes, serializationError, assertOpen);
			// The fence still decides first: a capture it drops resolves null
			// whatever its payload, any other fails with the serialization error.
			if (serializationError) return (await fenceHolds(tx, snap, scope, userId)) ? DROPPED : serializationError;
			if (scope === null) {
				const valuesClause = ttlMs > 0
					? `SELECT $1::text, $2::text, $3::text, $4::jsonb, $5::integer, $6::text,
					       LEAST(NULLIF($7::bigint, 0), (extract(epoch from now()) * 1000)::bigint),
					       $8::text, $9::text, $10::text, $11::text, $12::bigint
					   WHERE LEAST(NULLIF($7::bigint, 0), (extract(epoch from now()) * 1000)::bigint) >
					         (extract(epoch from now()) * 1000)::bigint - ${ttlMs}`
					: `VALUES ($1, $2, $3, $4, $5, $6,
					       LEAST(NULLIF($7::bigint, 0), (extract(epoch from now()) * 1000)::bigint),
					       $8, $9, $10, $11, $12)`;
				return { row: (await tx.query(
					`INSERT INTO ${table} (webhook_id, topic, event, data, attempts, error, failed_at, user_id, scope, traceparent, tracestate, data_bytes)
					 ${valuesClause} RETURNING ${pkCol}`,
					[...values, dataBytes]
				)).rows[0], added: true };
			}
			// Under the lock purgeUser takes, this capture either commits first
			// (and the purge deletes it) or sees the purge's committed fence.
			const dbNow = await lockErasure(tx, scope, userId);
			assertOpen();
			return { row: (await tx.query(
				`INSERT INTO ${table} (webhook_id, topic, event, data, attempts, error, failed_at, user_id, scope, traceparent, tracestate, data_bytes)
				 SELECT $1::text, $2::text, $3::text, $4::jsonb, $5::integer, $6::text,
				        LEAST(NULLIF($7::bigint, 0), $13::bigint), $8::text, $9::text, $10::text, $11::text, $14::bigint
				  WHERE NOT EXISTS (
				        SELECT 1 FROM ${purgeTable} p
				         WHERE p.scope = $15 AND p.user_id = $16
				           AND p.purged_at >= $12::bigint
				           AND p.purged_at >= $13::bigint - ${FORGET_TOMBSTONE_MS}
				  ) ${ttlMs > 0 ? `AND LEAST(NULLIF($7::bigint, 0), $13::bigint) > $13::bigint - ${ttlMs}` : ''} RETURNING ${pkCol}`,
				[...values, deliveryStart(snap, dbNow), dbNow, dataBytes, scope, userId]
			)).rows[0], added: true };
		}, READ_COMMITTED_TX, transactionScope));
		if (Object.hasOwn(res, 'error')) throw res.error;
		// No row: a purge ran while this delivery was in flight.
		if (!res.row) return null;
		const id = String(res.row[pkCol]);
		if (res.added) {
			// The row is committed, so the id is the answer from here, also when
			// the retention pass below outlasts the add's deadline. The pass is
			// best-effort: its failure must not reject an acknowledged capture and
			// cause a duplicate retry.
			commit(id);
			mAdded?.inc({ topic: mt(snap.topic) });
			await cleanup.run().catch(() => { /* capture already persisted */ });
		}
		return id;
	}

	// A keyed capture, in one transaction: the erasure fence first (so a repeat
	// of an erased user's capture stays dropped), then an expired holder of
	// the key goes (a key lives exactly as long as its record), then the
	// insert, which the unique receipt index turns into a no-op for a key some
	// committed row holds; that row is then the receipt. Concurrent identical
	// captures wait on each other in the index and settle on one row. Each
	// statement reads committed rows afresh, so a holder removed between the
	// conflict and the read (removed, erased or trimmed) lets the next round
	// insert. A holder exposed by a conflict wait is checked for expiry again:
	// the conflict winner may have committed an already-expired row after the
	// initial cleanup. KEYED_ROUNDS bounds a key that keeps changing hands.
	async function keyedInsert(tx, snap, scope, userId, values, dataBytes, serializationError, assertOpen) {
		if (scope !== null && await fenceHolds(tx, snap, scope, userId)) return DROPPED;
		const identity = receiptIdentity(snap);
		const digest = createHash('sha256').update(identity).digest('hex');
		if (ttlMs > 0) {
			assertOpen();
			await tx.query(`DELETE FROM ${table} WHERE capture_hash = $1 AND NOT (${liveRows})`, [digest]);
		}
		for (let round = 0; round < KEYED_ROUNDS; round++) {
			assertOpen();
			if (!serializationError) {
				const valuesClause = ttlMs > 0
					? `SELECT $1::text, $2::text, $3::text, $4::jsonb, $5::integer, $6::text,
					       LEAST(NULLIF($7::bigint, 0), (extract(epoch from now()) * 1000)::bigint),
					       $8::text, $9::text, $10::text, $11::text, $12::bigint, $13::text, $14::text, $15::text
					   WHERE LEAST(NULLIF($7::bigint, 0), (extract(epoch from now()) * 1000)::bigint) >
					         (extract(epoch from now()) * 1000)::bigint - ${ttlMs}`
					: `VALUES ($1, $2, $3, $4, $5, $6,
					       LEAST(NULLIF($7::bigint, 0), (extract(epoch from now()) * 1000)::bigint),
					       $8, $9, $10, $11, $12, $13, $14, $15)`;
				const inserted = await tx.query(
					`INSERT INTO ${table} (webhook_id, topic, event, data, attempts, error, failed_at, user_id, scope, traceparent, tracestate, data_bytes, capture_key, capture_identity, capture_hash)
					 ${valuesClause}
					 ON CONFLICT (capture_hash) WHERE capture_hash IS NOT NULL DO NOTHING
					 RETURNING ${pkCol}`,
					[...values, dataBytes, JSON.stringify(snap.key), identity, digest]
				);
				if (inserted.rows.length > 0) return { row: inserted.rows[0], added: true };
			}
			const holderResult = ttlMs > 0
				? await tx.query(
					`SELECT holder.${pkCol}, holder.capture_identity,
					        (holder.failed_at > (extract(epoch from now()) * 1000)::bigint - ${ttlMs}) AS holder_live,
					        (LEAST(NULLIF($2::bigint, 0), (extract(epoch from now()) * 1000)::bigint) <=
					         (extract(epoch from now()) * 1000)::bigint - ${ttlMs}) AS capture_expired
					   FROM (SELECT 1) AS probe
					   LEFT JOIN (SELECT ${pkCol}, capture_identity, failed_at FROM ${table} WHERE capture_hash = $1) AS holder ON TRUE`,
					[digest, values[6]]
				)
				: await tx.query(`SELECT ${pkCol}, capture_identity FROM ${table} WHERE capture_hash = $1`, [digest]);
			const holder = holderResult.rows[0];
			if (holder?.[pkCol] != null) {
				if (ttlMs > 0 && holder.holder_live === false) {
					assertOpen();
					await tx.query(`DELETE FROM ${table} WHERE ${pkCol} = $1 AND NOT (${liveRows})`, [holder[pkCol]]);
					continue;
				}
				if (holder.capture_identity !== identity) return { error: new Error('postgres dead-letter: capture identity digest collision') };
				return { row: holder, added: false };
			}
			// Nothing to insert and nothing to answer with.
			if (serializationError) return serializationError;
			if (holder?.capture_expired) return DROPPED;
		}
		return { error: new Error(`postgres dead-letter: the record holding this capture key was removed during each of ${KEYED_ROUNDS} attempts; repeat the add`) };
	}

	return {
		ready: () => schema.ready().then(reconcileCounts),
		status: schema.status,
		recheck: schema.recheck,
		/** Captures carry a `key`; a repeat of a retained key returns its receipt. */
		keyedAdd: true,
		sharedParticipantKeys: !!forgetUserId && !!forgetTenantId,

		/**
		 * Retain an undeliverable event. Resolves the new record id, the id of
		 * the retained record already holding `key` for this webhook and tenant
		 * (the repeat's content is not compared), or `null` when purgeUser erased
		 * the record's user after its delivery started or when `ttlMs > 0` and a
		 * new capture's `failedAt` is already at or past that window. An existing
		 * live keyed receipt is still returned. `startedAt` is the delivery start
		 * as a monotonic stamp (threaded by svelte-realtime's `_fireWebhookOut`),
		 * used only for the purge check and never stored. Settles within five
		 * seconds.
		 * @param {{ webhookId: string, topic: string, event: string, data: unknown, attempts: number, error: string, failedAt?: number, startedAt?: number, traceContext?: { traceparent: string, tracestate?: string } | null, key?: string | null }} rec
		 * @returns {Promise<string | null>}
		 */
		add(rec) {
			const key = rec.key ?? null;
			if (key !== null && (typeof key !== 'string' || key.length === 0 || key.length > 256)) {
				throw new TypeError('postgres dead-letter: key must be a string of 1 to 256 characters');
			}
			// Every field is read once, here: the capture is written from this
			// snapshot whatever the caller does with the record meanwhile.
			const snap = {
				webhookId: rec.webhookId, topic: rec.topic, event: rec.event, data: rec.data,
				attempts: rec.attempts, error: rec.error, failedAt: rec.failedAt, startedAt: rec.startedAt,
				traceContext: normalizeTraceContext(rec.traceContext), key
			};
			snap.shared = sharedCapture(snap, synchronous(options.forgetUserId), forgetTenantId);
			if (snap.shared?.userId) checkUserId(snap.shared.userId);
			return boundedDeadLetterWrite('postgres dead-letter', (assertOpen, commit) => capture(snap, assertOpen, commit));
		},

		/** @param {string} id */
		async get(id) {
			await ensureTable();
			const res = await withBreaker(b, () => client.query(`SELECT * FROM ${table} WHERE ${pkCol} = $1 AND ${liveRows}`, [id]));
			return rowToRecord(res.rows[0]);
		},

		/** @param {string} id @returns {Promise<boolean>} */
		async remove(id) {
			await ensureTable();
			const res = await withBreaker(b, transactionScope => withTransaction(client, (tx) => tx.query(`DELETE FROM ${table} WHERE ${pkCol} = $1`, [id]), READ_COMMITTED_TX, transactionScope));
			return res.rowCount > 0;
		},

		/** @param {{ topic?: string }} [filter] */
		async count(filter) {
			await ensureTable();
			const res = (filter && filter.topic !== undefined)
				? await withBreaker(b, () => client.query(`SELECT count(*)::int AS n FROM ${table} WHERE topic = $1 AND ${liveRows}`, [filter.topic]))
				: await withBreaker(b, () => client.query(`SELECT count(*)::int AS n FROM ${table} WHERE ${liveRows}`));
			return res.rows[0].n;
		},

		/** @param {{ topic?: string, limit?: number }} [filter] */
		async list(filter = {}) {
			await ensureTable();
			const limit = Number.isInteger(filter.limit) && filter.limit > 0 ? filter.limit : 100;
			const res = (filter.topic !== undefined)
				? await withBreaker(b, () => client.query(`SELECT * FROM ${table} WHERE topic = $1 AND ${liveRows} ORDER BY ${pkCol} DESC LIMIT $2`, [filter.topic, limit]))
				: await withBreaker(b, () => client.query(`SELECT * FROM ${table} WHERE ${liveRows} ORDER BY ${pkCol} DESC LIMIT $1`, [limit]));
			return res.rows.map(rowToRecord);
		},

		async page(options) {
			const { topic, limit, maxBytes, after } = pageRequest(options);
			await ensureTable();
			const identity = await withBreaker(b, () => client.query(`SELECT identity FROM ${table}_pages WHERE slot = 'store'`));
			const namespace = identity.rows[0]?.identity;
			if (typeof namespace !== 'string') throw new Error('postgres dead-letter: missing page identity');
			const store = 'pg:' + createHash('sha256').update(JSON.stringify([table, namespace])).digest('base64url');
			const boundary = decodeBoundary(after, store, topic);
			const conditions = [], values = [];
			let ordering = `failed_at DESC, ${pkCol} DESC`;
			if (topic === undefined) {
				conditions.push(liveRows);
				if (boundary) {
					values.push(boundary.failedAt, boundary.id);
					conditions.push(`(failed_at, ${pkCol}) < ($1::bigint, $2::bigint)`);
				}
			} else {
				// Equality alone lets the planner scan the global order and discard
				// unrelated topics. Both endpoints and the order use the topic index.
				values.push(topic);
				const cutoff = ttlMs > 0 ? `(extract(epoch from now()) * 1000)::bigint - ${ttlMs}` : "'-9223372036854775808'::bigint";
				conditions.push(`(topic, failed_at) ${ttlMs > 0 ? '>' : '>='} ($1::text, ${cutoff})`);
				if (boundary) {
					values.push(boundary.failedAt, boundary.id);
					conditions.push(`(topic, failed_at, ${pkCol}) < ($1::text, $2::bigint, $3::bigint)`);
				} else {
					conditions.push("(topic, failed_at) <= ($1::text, '9223372036854775807'::bigint)");
				}
				ordering = 'topic DESC, ' + ordering;
			}
			const bound = values.push(limit);
			const metadata = await withBreaker(b, () => client.query(
				`SELECT ${pkCol} AS id, failed_at AS at, data_bytes AS bytes FROM ${table}
				 WHERE ${conditions.join(' AND ')} ORDER BY ${ordering} LIMIT $${bound}`, values
			));
			const { selected, continues } = selectPage(metadata.rows, limit, maxBytes);
			if (selected.length === 0) return { records: [], next: null };
			const ids = selected.map(row => String(row.id));
			const payloads = await withBreaker(b, () => client.query(
				`SELECT * FROM ${table} WHERE ${pkCol} = ANY($1::bigint[]) AND ${liveRows}`, [ids]
			));
			const hydrated = new Map(payloads.rows.map(row => [String(row[pkCol]), rowToRecord(row)]));
			const last = selected.at(-1);
			return { records: ids.filter(id => hydrated.has(id)).map(id => hydrated.get(id)),
				next: continues ? encodeBoundary(store, topic, last.at, last.id) : null };
		},

		async summary() {
			await ensureTable();
			const { rows } = await withBreaker(b, () => client.query(
				`SELECT topic, count(*) AS n, min(failed_at) AS oldest, max(failed_at) AS newest
				   FROM ${table} WHERE ${liveRows} GROUP BY topic`
			));
			/** @type {Record<string, number>} */
			const byTopic = Object.create(null);
			let total = 0;
			let oldest = Infinity;
			let newest = -Infinity;
			for (const row of rows) {
				const count = Number(row.n);
				byTopic[row.topic] = count;
				total += count;
				oldest = Math.min(oldest, Number(row.oldest));
				newest = Math.max(newest, Number(row.newest));
			}
			return { total, byTopic, oldest: total ? oldest : null, newest: total ? newest : null };
		},

		/**
		 * Right-to-erasure (`live.forget`): delete every record stamped with this
		 * user's id (requires a `forgetUserId` extractor; a no-op otherwise).
		 * @param {string | null} tenantId
		 * @param {string} userId
		 * @returns {Promise<number>} records removed
		 */
		async purgeUser(tenantId, userId) {
			if (!isTenantId(tenantId)) {
				throw new TypeError('postgres dead-letter: purgeUser tenant id must be null or 1-64 characters of [a-zA-Z0-9_.:-]');
			}
			if (!forgetUserId || typeof userId !== 'string' || userId.length === 0) return 0;
			checkUserId(userId);
			const scope = tenantTopicSql(tenantId, 2);
			await ensureTable();
			return withBreaker(b, transactionScope => withTransaction(client, async (tx) => {
				const fenceScope = tenantId || '~';
				// The fence and the delete commit atomically under the lock add()
				// takes, stamped with the same post-lock clock add() reads. Keep the
				// newest stamp if repeated purges straddle a backwards clock step.
				const purgedAt = await lockErasure(tx, fenceScope, userId);
				await tx.query(
					`INSERT INTO ${purgeTable} (scope, user_id, purged_at)
					 VALUES ($1, $2, $3::bigint)
					 ON CONFLICT (scope, user_id) DO UPDATE
					   SET purged_at = GREATEST(${purgeTable}.purged_at, EXCLUDED.purged_at)`,
					[fenceScope, userId, purgedAt]
				);
				const res = await tx.query(
					`DELETE FROM ${table} WHERE user_id = $1 AND ${scope.sql} AND scope <> '@s'
					 OR (scope = '@s' AND left(topic, 3) = '@s/' AND user_id = $3)`,
					[userId, scope.value, participantKey(tenantId, userId)]
				);
				return res.rowCount || 0;
			}, READ_COMMITTED_TX, transactionScope));
		},

		async clear() {
			await ensureTable();
			await withBreaker(b, transactionScope => withTransaction(client, (tx) => tx.query(`DELETE FROM ${table}`), READ_COMMITTED_TX, transactionScope));
		},

		/** Stop retention maintenance. */
		destroy() {
			cleanup.stop();
			backgroundQueue?.stop();
			background?.stop();
		}
	};
}
