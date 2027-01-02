/**
 * Postgres-backed durable alarm store for `live.alarm`.
 *
 * Same seam + contract as the Redis backend (`redis/alarm-store`), durable on
 * disk. Persists each room's single pending alarm so it survives a restart and
 * supports an atomic storage claim cluster-wide. Plugs into the realtime `configureAlarm({ store })`
 * seam: realtime owns the in-memory timers + the leader-gated recovery poll; this
 * store is the durable record the poll reads. It runs no background loop of its
 * own.
 *
 * Table schema (migrated automatically when autoMigrate is true):
 *   svti_alarms (
 *     topic   TEXT   PRIMARY KEY,   -- the wire topic (already tenant-scoped)
 *     fire_at BIGINT NOT NULL,      -- epoch-ms deadline
 *     meta    JSONB,                -- resolver metadata ({ alarmId, path, tenantId })
 *     tenant  TEXT,                 -- tenantId mirrored out for ops queries / cleanup
 *     generation BIGINT NOT NULL,  -- exact reserved generation, returned as a string
 *     attempt BIGINT NOT NULL DEFAULT 1 -- attempt the next claim receives
 *   )
 *   + index on (fire_at) so the due() sweep is a range scan
 *
 * A companion `_generations` table retains allocation and commit watermarks.
 * `delete(topic, generation)` claims only the observed generation; delayed old
 * writers cannot resurrect a cancelled alarm. Handler delivery belongs to realtime.
 *
 * A companion `_executions` table, keyed by (topic, generation), retains claimed
 * work. `claim` moves the observed schedule row there in one statement before
 * the handler runs; `complete` and `fail` act only on the exact attempt, and
 * `requeue` moves a failed (or confirmed abandoned) attempt back to the
 * schedule. Every mutation of a topic's schedule serializes on its authority row.
 *
 * @module svelte-adapter-uws-extensions/postgres/alarm-store
 */

import { assertSafeTableName } from '../shared/pg-migrate.js';
import { withTransaction } from '../shared/pg-tx.js';
import { decodeJsonb, encodeJsonb } from './_jsonb.js';
import { createStoreSchema } from './migrations.js';
import { withTimeoutSignal } from './_timeout-signal.js';
import { withBreaker } from './_breaker.js';
import { pastLimit, pastLimitClient } from './_pool-operations.js';
import { alarmBucketSql, compactAlarmHistory, COMPACT_ALARM_BELOW } from './_alarm-capacity.js';
import { topicTenantScopeSql } from '../shared/tenant-topic.js';
import { wallEpoch } from '../shared/runtime.js';
import {
	MAX_ALARM_EXECUTIONS, alarmCapacityError, alarmDueOptions, alarmExecutionsPage, assertAlarmAttempt,
	assertAlarmFailure, assertAlarmGeneration, assertAlarmRequeue
} from '../shared/alarm-generation.js';
import { defineOptions, describeValue, option } from '../shared/options.js';

const LABEL = 'postgres alarm store';
const EXECUTION_FIELDS = 'topic, fire_at, meta, generation::text AS generation, attempt::text AS attempt, status, claimed_at::text AS claimed_at, failed_at::text AS failed_at';

/** Default cap on the rows returned by one `due(now)` sweep. */
const DEFAULT_DUE_BATCH = 100;

/**
 * @typedef {Object} PgAlarmStoreOptions
 * @property {string} [table='svti_alarms'] - Table name. Must match `[a-zA-Z_][a-zA-Z0-9_]*`.
 * @property {number} [dueBatch=100] - Max alarms returned per `due(now)` sweep.
 * @property {boolean} [autoMigrate=true] - Apply the versioned schema migrations automatically through a session-capable connection; false only validates the schema read-only on ready().
 * @property {import('../shared/breaker.js').CircuitBreaker} [breaker] - Optional circuit breaker.
 * @property {any} [metrics] - Optional metrics registry (Prometheus).
 */

/**
 * @typedef {Object} AlarmRow
 * @property {string} topic
 * @property {number} at
 * @property {string} generation
 * @property {{ alarmId?: string, path?: string, tenantId?: string | null } | null} meta
 */

const validateOptions = defineOptions({
	factory: 'createAlarmStore',
	label: 'postgres alarm store',
	types: 'PgAlarmStoreOptions in postgres/alarm-store.d.ts'
}, {
	table: option.known,
	dueBatch: option.known,
	autoMigrate: option.boolean,
	breaker: option.collaborator,
	metrics: option.collaborator
});

/**
 * Create a Postgres-backed durable alarm store. Wire it into the realtime layer with
 * `configureAlarm({ store: createAlarmStore(client), leader: () => leader.isLeader() })`.
 *
 * @param {import('./index.js').PgClient} client
 * @param {PgAlarmStoreOptions} [options]
 */
export function createAlarmStore(client, options = {}) {
	options = validateOptions(options);
	const dueBatch = options.dueBatch ?? DEFAULT_DUE_BATCH;
	if (!Number.isInteger(dueBatch) || dueBatch < 1) {
		throw new Error(`postgres alarm store: dueBatch must be a positive integer, got ${describeValue(dueBatch)}`);
	}
	const rawTable = options.table || 'svti_alarms';
	assertSafeTableName(rawTable, 'postgres alarm store');
	const table = rawTable.toLowerCase();
	const authority = table + '_generations';
	const executions = table + '_executions';
	const floors = table + '_floors';
	const floor = `SELECT bucket, watermark FROM ${floors} WHERE bucket = ${alarmBucketSql('$1::text')} FOR UPDATE`;
	// Both allocation and retirement acquire the bucket before the authority.
	// Retiring a settled topic and advancing its watermark commit atomically.
	const retire = `retired AS (DELETE FROM ${authority} g USING removed r, floor
		WHERE g.topic = r.topic AND g.reserved = $2::bigint AND g.committed = $2::bigint AND g.reserved < ${COMPACT_ALARM_BELOW}
		RETURNING g.reserved, floor.bucket),
		advanced AS (UPDATE ${floors} f SET watermark = greatest(f.watermark, r.reserved) FROM retired r WHERE f.bucket = r.bucket)
		SELECT topic FROM removed`;
	const autoMigrate = options.autoMigrate !== false;

	const b = options.breaker;
	const m = options.metrics;
	const mSet = m?.counter('alarm_store_set_total', 'Alarms persisted to the durable store');
	const mClaimed = m?.counter('alarm_store_claimed_total', 'Alarms claimed into retained execution storage');
	const mDue = m?.counter('alarm_store_due_total', 'Due alarms returned to the recovery poll');

	const schema = createStoreSchema(client, 'alarm-store', table, autoMigrate);
	const ensureTable = schema.ensure;
	if (autoMigrate) schema.ready().catch(() => {});

	function assertTopic(topic) {
		if (typeof topic !== 'string' || topic.length === 0) {
			throw new Error('postgres alarm store: topic must be a non-empty string');
		}
	}
	const row = value => value ? ({ topic: value.topic, at: Number(value.fire_at), meta: decodeJsonb(value.meta) ?? null, generation: value.generation }) : null;
	const execution = value => {
		if (!value) return null;
		const failed = value.status === 'failed';
		return { ...row(value), attempt: Number(value.attempt), status: failed ? 'failed' : 'claimed', claimedAt: Number(value.claimed_at), failedAt: failed ? Number(value.failed_at) : null, errorClass: failed ? 'handler' : null };
	};
	function assertExecution(topic, generation, attempt) {
		assertTopic(topic);
		assertAlarmGeneration(generation, LABEL);
		if (attempt !== undefined) assertAlarmAttempt(attempt, LABEL);
	}
	const run = work => withBreaker(b, async transactionScope => { await ensureTable(); return work(transactionScope); });

	// Under REPEATABLE READ two independent topics can race on a shared
	// accounting shard. Only 40001 proves the statement rolled back. Retry
	// once at READ COMMITTED without adding round trips to ordinary claims.
	async function accountingQuery(statement, slot, transactionScope) {
		try {
			// A copy, because pg before 8.23.1 leaves its callback on the object,
			// and the same statement with a callback returns no promise.
			return await client.query({ ...statement }, undefined, slot);
		} catch (error) {
			if (error?.code !== '40001') throw error;
			return withTransaction(slot ? pastLimitClient(client) : client, tx => tx.query(statement), { isolation: 'read committed' }, transactionScope);
		}
	}

	return {
		ready: schema.ready,
		status: schema.status,
		recheck: schema.recheck,

		async nextGeneration(topic) {
			assertTopic(topic);
			return withBreaker(b, async () => {
				await ensureTable();
				try {
					const result = await client.query({
						name: 'alarm_reserve_' + table,
						text: `WITH floor AS MATERIALIZED (${floor}) INSERT INTO ${authority} (topic, reserved, committed)
						       SELECT $1, watermark + 1, 0 FROM floor WHERE NOT EXISTS (SELECT 1 FROM ${table} a LEFT JOIN ${authority} g ON g.topic = a.topic WHERE a.topic = $1 AND (g.topic IS NULL OR a.generation <> g.committed))
						       ON CONFLICT (topic) DO UPDATE SET reserved = ${authority}.reserved + 1 RETURNING reserved::text AS generation`,
						values: [topic]
					});
					if (!result.rows.length) throw new Error('postgres alarm store: missing or incompatible generation authority for existing alarm');
					return result.rows[0].generation;
				} catch (error) {
					if (error.code === '22003') throw new RangeError('postgres alarm store: generation counter exhausted', { cause: error });
					throw error;
				}
			});
		},

		async get(topic) {
			assertTopic(topic);
			return withBreaker(b, async () => {
				await ensureTable();
				const result = await client.query({ name: 'alarm_get_' + table, text: `SELECT topic, fire_at, meta, generation::text AS generation FROM ${table} WHERE topic = $1`, values: [topic] });
				return row(result.rows[0]);
			});
		},

		async set(topic, at, meta, generation) {
			assertTopic(topic);
			if (typeof at !== 'number' || !Number.isFinite(at)) {
				throw new Error('postgres alarm store: at must be a finite epoch-ms number');
			}
			assertAlarmGeneration(generation, 'postgres alarm store');
			return withBreaker(b, async () => {
				await ensureTable();
				const json = encodeJsonb(JSON.stringify(meta ?? null));
				// The optional text mirror cannot represent every metadata string.
				// Keep the exact id in meta. Tenant accounting uses the wire topic.
				const tenant = meta?.tenantId ?? null;
				const mirror = typeof tenant === 'string' && (!tenant.isWellFormed() || tenant.includes('\0')) ? null : tenant;
				const result = await client.query({
					name: 'alarm_set_g_' + table,
					text: `WITH accepted AS (UPDATE ${authority} g SET committed = $5::bigint WHERE g.topic = $1 AND reserved = $5::bigint AND committed < $5::bigint AND NOT EXISTS (SELECT 1 FROM ${table} a WHERE a.topic = g.topic AND a.generation <> g.committed) RETURNING g.topic)
					       INSERT INTO ${table} (topic, fire_at, meta, tenant, generation)
					       SELECT topic, $2, $3::jsonb, $4, $5::bigint FROM accepted
					       ON CONFLICT (topic) DO UPDATE
					         SET fire_at = EXCLUDED.fire_at, meta = EXCLUDED.meta, tenant = EXCLUDED.tenant, generation = EXCLUDED.generation, attempt = 1 RETURNING topic`,
					values: [topic, Math.trunc(at), json, mirror, generation]
				});
				const accepted = result.rowCount === 1;
				if (accepted) mSet?.inc();
				return accepted;
			});
		},

		async delete(topic, generation) {
			assertTopic(topic);
			assertAlarmGeneration(generation, 'postgres alarm store');
			return withBreaker(b, async () => {
				await ensureTable();
				// Lock the same authority row as set(), then claim only the observed row.
				const res = await client.query({
					name: 'alarm_del_g_' + table,
					text: `WITH floor AS MATERIALIZED (${floor}), authority AS (SELECT g.topic FROM ${authority} g, floor WHERE g.topic = $1 AND g.committed = $2::bigint FOR UPDATE OF g),
					       removed AS (DELETE FROM ${table} a USING authority g WHERE a.topic = g.topic AND a.generation = $2::bigint RETURNING a.topic), ${retire}`,
					values: [topic, generation]
				});
				return res.rowCount === 1;
			});
		},

		async claim(topic, generation) {
			assertExecution(topic, generation);
			const result = await run(accountingQuery.bind(null, {
				name: 'alarm_claim_' + table,
				// One statement: lock the authority row like set/delete, then move the
				// observed row only while retained storage is below its bound. The
				// bound is read from the statement snapshot, so concurrent claims can
				// pass it by fewer than the claims in flight; nothing is ever evicted.
				// Scope accounting reads at most 32 rows independent of backlog.
				text: `WITH authority AS (SELECT topic FROM ${authority} WHERE topic = $1 AND committed = $2::bigint FOR UPDATE),
				       capacity AS MATERIALIZED (SELECT coalesce(sum(records), 0) < $3::bigint AS available FROM ${table}_counts WHERE scope = ${topicTenantScopeSql('$1::text')}),
				       claimed AS (DELETE FROM ${table} a USING authority g, capacity c WHERE a.topic = g.topic AND a.generation = $2::bigint AND c.available
				         RETURNING a.topic, a.generation, a.fire_at, a.meta, a.tenant, a.attempt),
				       moved AS (INSERT INTO ${executions} (topic, generation, fire_at, meta, tenant, attempt, status, claimed_at)
				         SELECT topic, generation, fire_at, meta, tenant, attempt, 'claimed', $4::bigint FROM claimed RETURNING attempt)
				       SELECT (SELECT attempt::text FROM moved) AS attempt, (SELECT available FROM capacity) AS available,
				         EXISTS (SELECT 1 FROM ${table} WHERE topic = $1 AND generation = $2::bigint) AS present`,
				values: [topic, generation, MAX_ALARM_EXECUTIONS, Math.trunc(wallEpoch())]
			}, undefined));
			const outcome = result.rows[0];
			if (outcome?.attempt != null) {
				mClaimed?.inc();
				return { attempt: Number(outcome.attempt) };
			}
			// Refused outside the breaker: a full namespace is not a backend failure.
			if (outcome?.present && !outcome.available) throw alarmCapacityError(LABEL);
			return null;
		},

		// The handler has run. The limit of the client refuses neither outcome,
		// and the claims that went out bound how many there are.
		async complete(topic, generation, attempt) {
			assertExecution(topic, generation, attempt);
			const result = await run(accountingQuery.bind(null, {
				name: 'alarm_complete_' + table,
				// Match requeue's authority-before-execution lock order. Older
				// executions remain completable after their authority is retired.
				text: `WITH floor AS MATERIALIZED (${floor}), authority AS MATERIALIZED (
				       SELECT g.topic FROM ${authority} g, floor WHERE g.topic = $1 FOR UPDATE OF g),
				       removed AS (DELETE FROM ${executions} e USING floor LEFT JOIN authority ON true
				       WHERE e.topic = $1 AND e.generation = $2::bigint AND e.attempt = $3::bigint RETURNING e.topic), ${retire}`,
				values: [topic, generation, attempt]
			}, pastLimit));
			return result.rowCount === 1;
		},

		async fail(topic, generation, attempt, failure) {
			assertExecution(topic, generation, attempt);
			const failedAt = assertAlarmFailure(failure, LABEL);
			// A repeated outcome for the same attempt keeps the first failure time.
			const result = await run(() => client.query({
				name: 'alarm_fail_' + table,
				text: `UPDATE ${executions} SET status = 'failed', failed_at = COALESCE(failed_at, $4::bigint), error_class = 'handler'
				       WHERE topic = $1 AND generation = $2::bigint AND attempt = $3::bigint`,
				values: [topic, generation, attempt, failedAt]
			}, undefined, pastLimit));
			return result.rowCount === 1;
		},

		async getExecution(topic, generation) {
			assertExecution(topic, generation);
			const result = await run(() => client.query({
				name: 'alarm_execution_' + table,
				text: `SELECT ${EXECUTION_FIELDS} FROM ${executions} WHERE topic = $1 AND generation = $2::bigint`,
				values: [topic, generation]
			}));
			return execution(result.rows[0]);
		},

		async executions(options) {
			const { limit, after } = alarmExecutionsPage(options, LABEL);
			// Byte order of topic, then of the decimal generation text. The topic
			// range walks the byte-order index; generations sort per topic.
			const order = `ORDER BY topic COLLATE "C", generation::text COLLATE "C"`;
			const result = await run(() => client.query(after ? {
				name: 'alarm_exec_after_' + table,
				text: `SELECT ${EXECUTION_FIELDS} FROM ${executions}
				       WHERE topic COLLATE "C" >= $1::text AND (topic COLLATE "C" > $1::text OR generation::text COLLATE "C" > $2::text)
				       ${order} LIMIT $3`,
				values: [after.topic, after.generation, limit + 1]
			} : {
				name: 'alarm_executions_' + table,
				text: `SELECT ${EXECUTION_FIELDS} FROM ${executions} ${order} LIMIT $1`,
				values: [limit + 1]
			}));
			const items = result.rows.slice(0, limit).map(execution);
			const last = items.at(-1);
			return { items, next: result.rows.length > limit ? { topic: last.topic, generation: last.generation } : null };
		},

		async requeue(topic, generation, attempt, options) {
			assertExecution(topic, generation, attempt);
			const { at, allowAbandoned, next } = assertAlarmRequeue(attempt, options, LABEL);
			const result = await run(accountingQuery.bind(null, {
				name: 'alarm_requeue_' + table,
				// A newer reservation (reserved past this generation) or any existing
				// schedule refuses the retry and leaves both records unchanged.
				text: `WITH authority AS (SELECT topic FROM ${authority} WHERE topic = $1 AND reserved = $2::bigint AND committed = $2::bigint FOR UPDATE),
				       moved AS (DELETE FROM ${executions} e USING authority g
				         WHERE e.topic = g.topic AND e.generation = $2::bigint AND e.attempt = $3::bigint AND (e.status = 'failed' OR $6::boolean)
				           AND NOT EXISTS (SELECT 1 FROM ${table} a WHERE a.topic = $1)
				         RETURNING e.topic, e.generation, e.meta, e.tenant)
				       INSERT INTO ${table} (topic, fire_at, meta, tenant, generation, attempt)
				       SELECT topic, $4, meta, tenant, generation, $5::bigint FROM moved RETURNING topic`,
				values: [topic, generation, attempt, Math.trunc(at), next, allowAbandoned]
			}, undefined));
			return result.rowCount === 1;
		},

		async due(nowMs, options) {
			if (typeof nowMs !== 'number' || !Number.isFinite(nowMs)) {
				throw new TypeError('postgres alarm store: nowMs must be a finite epoch-ms number');
			}
			const { limit, after } = alarmDueOptions(options, dueBatch, LABEL, { allowOffset: false, allowFractionalAfter: false });
			return withBreaker(b, async () => {
				await ensureTable();
				const res = await client.query(after ? {
					name: 'alarm_due_after_' + table,
					text: `SELECT topic, fire_at, meta, generation::text AS generation FROM ${table} WHERE fire_at <= $1 AND (fire_at, topic) > ($2::bigint, $3::text) ORDER BY fire_at ASC, topic ASC LIMIT $4`,
					values: [Math.trunc(nowMs), after.fireAt, after.topic, limit]
				} : {
					name: 'alarm_due_g_' + table,
					text: `SELECT topic, fire_at, meta, generation::text AS generation FROM ${table} WHERE fire_at <= $1 ORDER BY fire_at ASC, topic ASC LIMIT $2`,
					values: [Math.trunc(nowMs), limit]
				});
				/** @type {AlarmRow[]} */
				const out = res.rows.map(row);
				if (out.length) mDue?.inc(out.length);
				return out;
			});
		},

		async clear() {
			await withBreaker(b, async () => {
				await ensureTable();
				const connection = await withTimeoutSignal(10000, signal => client.connect({ signal }));
				let failed = true;
				const query = text => connection.query({ text, query_timeout: 11000 });
				try {
					await query('BEGIN ISOLATION LEVEL READ COMMITTED');
					await query("SET LOCAL statement_timeout = '10000ms'; SET LOCAL lock_timeout = '5000ms'");
					// Commands after the lock use fresh snapshots, including a set
					// that committed while clear waited for authority.
					await query(`LOCK TABLE ${authority} IN EXCLUSIVE MODE`);
					const invalid = await query(`SELECT a.topic FROM ${table} a LEFT JOIN ${authority} g ON g.topic = a.topic WHERE g.topic IS NULL OR a.generation <> g.committed LIMIT 1`);
					if (invalid.rows.length) throw new Error('postgres alarm store: missing or incompatible generation authority for existing alarm');
					await query(`UPDATE ${authority} SET committed = reserved WHERE committed <> reserved`);
					await query(`DELETE FROM ${table}`);
					await query(compactAlarmHistory(table));
					await query('COMMIT');
					failed = false;
				} catch (error) {
					try { await connection.query({ text: 'ROLLBACK', query_timeout: 1000 }); } catch { /* discard below */ }
					throw error;
				} finally {
					connection.release(failed);
				}
			});
		},

		// No background loop to tear down - the recovery poll lives in the realtime
		// layer. Present for parity with the other plugin factories.
		async destroy() { /* no-op */ }
	};
}
