export { createForgetClusterStore } from './_forget-cluster.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { emitRegisteredFailure } from '../shared/diagnostic.js';
import { createHash } from 'node:crypto';
import { assertSafeTableName } from '../shared/pg-migrate.js';
import { defineOptions, option } from '../shared/options.js';
import { clearIntervalTimer, setIntervalTimer } from '../shared/runtime.js';
import { onPgShutdown } from './_client-lifecycle.js';
import { createStoreSchema } from './migrations.js';
import { erasureTransaction } from './_erasure-transaction.js';
import { newForgetJob, publicForgetJob, terminalForgetJob, TERMINAL_RETENTION_MS, transitionForgetJob } from './_forget-job-state.js';

const validateOptions = defineOptions({ factory: 'createForgetJobStore', label: 'postgres forget jobs', types: 'PgForgetJobStoreOptions in postgres/forget-jobs.d.ts' }, {
	table: option.known, max: option.known, autoMigrate: option.boolean
});
const encode = value => value === null ? null : JSON.stringify(value);
const decode = value => value === null ? null : JSON.parse(value);
function identity(id) {
	if (typeof id !== 'string') throw new TypeError('postgres forget jobs: id must be a string');
	const encoded = JSON.stringify(id);
	return { encoded, key: createHash('sha256').update(encoded).digest('hex') };
}
function runRequest(req, needsLease = false) {
	if (!req || typeof req !== 'object') throw new TypeError('postgres forget jobs: request must be an object');
	identity(req.id);
	if (typeof req.runId !== 'string') throw new TypeError('postgres forget jobs: runId must be a string');
	if (needsLease && (typeof req.leaseMs !== 'number' || !Number.isFinite(req.leaseMs))) throw new TypeError('postgres forget jobs: leaseMs must be finite');
}
function hydrate(row) {
	return {
		id: decode(row.id), userIdHash: decode(row.user_id_hash), tenantId: decode(row.tenant_id), userId: decode(row.user_id),
		cascade: decode(row.cascade), shared: row.shared === null && ['completed','abandoned'].includes(row.status) ? [] : decode(row.shared), status: row.status, attempts: Number(row.attempts),
		createdAt: Number(row.created_at), updatedAt: Number(row.updated_at), completedAt: row.completed_at === null ? null : Number(row.completed_at),
		retryAt: row.retry_at === null ? null : Number(row.retry_at), rowsAffected: Number(row.rows_affected), error: decode(row.error),
		cancelRequested: row.cancel_requested, cancelledRunId: decode(row.cancelled_run_id), leaseRunId: decode(row.lease_run_id), leaseUntil: Number(row.lease_until)
	};
}
async function databaseNow(tx) {
	return Number((await tx.query('SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS now')).rows[0].now);
}

/** Durable erasure intents. Lease expiry permits takeover; ownership remains until replacement. */
export function createForgetJobStore(client, options = {}) {
	options = validateOptions(options);
	let table = options.table || 'svti_forget_jobs';
	assertSafeTableName(table, 'postgres forget jobs');
	table = table.toLowerCase();
	const max = Number.isInteger(options.max) && options.max > 0 ? options.max : 10000;
	const schema = createStoreSchema(client, 'forget-jobs', table, options.autoMigrate !== false);
	const call = (operation, settings) => erasureTransaction(client, schema.ensure, operation, settings);
	const expired = `status IN ('completed', 'abandoned') AND updated_at <= $1::bigint - ${TERMINAL_RETENTION_MS}`;

	async function prune(tx, now) {
		await tx.query(`WITH expired AS (SELECT job_key FROM ${table} WHERE ${expired} ORDER BY updated_at, sequence FOR UPDATE SKIP LOCKED LIMIT 100)
			DELETE FROM ${table} j USING expired WHERE j.job_key = expired.job_key`, [now]);
	}
	async function save(tx, job, previousStatus) {
		const id = identity(job.id);
		const settled = (terminalForgetJob(job) || job.status === 'exhausted') && job.status !== previousStatus;
		await tx.query(`UPDATE ${table} SET user_id_hash=$3, tenant_id=$4, user_id=$5, cascade=$6, shared=$7,
			status=$8, attempts=$9, updated_at=$10, completed_at=$11, retry_at=$12, rows_affected=$13, error=$14,
			cancel_requested=$15, cancelled_run_id=$16, lease_run_id=$17, lease_until=$18,
			sequence=CASE WHEN $19::boolean THEN nextval(pg_get_serial_sequence($20::text, 'sequence')::regclass) ELSE sequence END
			WHERE job_key=$1 AND id=$2`, [id.key, id.encoded, encode(job.userIdHash), encode(job.tenantId), encode(job.userId), encode(job.cascade), terminalForgetJob(job) ? null : encode(job.shared),
			job.status, job.attempts, job.updatedAt, job.completedAt, job.retryAt, job.rowsAffected, encode(job.error), job.cancelRequested,
			encode(job.cancelledRunId), encode(job.leaseRunId), job.leaseUntil, settled, table]);
	}
	async function read(tx, id) {
		const key = identity(id);
		const row = (await tx.query(`SELECT * FROM ${table} WHERE job_key=$1 AND id=$2 FOR UPDATE`, [key.key, key.encoded])).rows[0];
		if (!row) return null;
		const now = await databaseNow(tx);
		const job = hydrate(row);
		if (terminalForgetJob(job) && job.updatedAt <= now - TERMINAL_RETENTION_MS) {
			await tx.query(`DELETE FROM ${table} WHERE job_key=$1 AND id=$2`, [key.key, key.encoded]);
			return null;
		}
		return { job, now };
	}
	async function sweepCancellation(tx) {
		// The partial cancellation index is ordered by lease expiry. Locked jobs
		// remain eligible for a later sweep; unrelated claims never wait on them.
		await tx.query(`WITH locked AS MATERIALIZED (
			SELECT job_key FROM ${table} WHERE cancel_requested AND status IN ('pending','failed','exhausted') AND lease_until <= floor(extract(epoch from statement_timestamp()) * 1000)
			ORDER BY lease_until, job_key LIMIT 100 FOR UPDATE SKIP LOCKED
		), instant AS MATERIALIZED (
			SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS now
			FROM (SELECT count(*) AS n FROM locked) barrier WHERE barrier.n >= 0
		) UPDATE ${table} j SET status='abandoned', updated_at=instant.now, retry_at=NULL, cancel_requested=false,
			cancelled_run_id=j.lease_run_id, user_id=NULL, user_id_hash=NULL, cascade=NULL, shared=NULL, lease_run_id=NULL, lease_until=0,
			sequence=nextval(pg_get_serial_sequence($1::text, 'sequence')::regclass)
			FROM locked, instant WHERE j.job_key=locked.job_key AND j.cancel_requested AND j.status IN ('pending','failed','exhausted')
			AND (j.lease_run_id IS NULL OR j.lease_until <= instant.now)`, [table]);
	}
	async function claim(req) {
		runRequest(req, true);
		const id = identity(req.id);
		const runId = encode(req.runId);
		const leaseMs = req.leaseMs;
		const allowExhausted = req.exhausted === true;
		return call(async tx => {
			await sweepCancellation(tx);
			// A lock-only wait can outlast the old lease. Sample the database clock
			// after locking this job, and read the private input from the same UPDATE.
			const result = await tx.query(`WITH locked AS MATERIALIZED (
				SELECT * FROM ${table} WHERE job_key=$1 AND id=$2 FOR UPDATE
			), candidate AS MATERIALIZED (
				SELECT locked.*, floor(extract(epoch from clock_timestamp()) * 1000)::bigint AS now FROM locked
			) UPDATE ${table} j SET
				status=CASE WHEN c.cancel_requested THEN 'abandoned' ELSE 'pending' END,
				attempts=c.attempts + CASE WHEN c.cancel_requested THEN 0 ELSE 1 END,
				updated_at=c.now, retry_at=NULL,
				lease_run_id=CASE WHEN c.cancel_requested THEN NULL ELSE $3::text END,
				lease_until=CASE WHEN c.cancel_requested THEN 0 ELSE c.now + $4::double precision END,
				cancelled_run_id=CASE WHEN c.cancel_requested THEN c.lease_run_id ELSE NULL END,
				cancel_requested=false,
				shared=CASE WHEN c.cancel_requested THEN NULL ELSE c.shared END,
				sequence=CASE WHEN c.cancel_requested THEN nextval(pg_get_serial_sequence($6, 'sequence')::regclass) ELSE c.sequence END
			FROM candidate c WHERE j.job_key=c.job_key AND (c.lease_run_id IS NULL OR c.lease_until<=c.now)
				AND (c.status IN ('pending','failed') OR (c.status='exhausted' AND ($5::boolean OR c.cancel_requested)))
			RETURNING j.status, j.user_id, j.user_id_hash, j.tenant_id, j.cascade, j.shared, j.attempts`,
			[id.key, id.encoded, runId, leaseMs, allowExhausted, table]);
			const row = result.rows[0];
			if (!row || row.status === 'abandoned') return null;
			return { userId: decode(row.user_id), userIdHash: decode(row.user_id_hash), tenantId: decode(row.tenant_id),
				cascade: decode(row.cascade), shared: decode(row.shared), attempts: Number(row.attempts) };
		});
	}
	async function transition(method, req) {
		if (method === 'abandon') {
			if (!req || typeof req.id !== 'string' || (req.runId !== undefined && typeof req.runId !== 'string')) throw new TypeError('postgres forget jobs: invalid abandon request');
		} else runRequest(req, method === 'renew');
		req = { ...req, sharedDone: Array.isArray(req.sharedDone) ? [...req.sharedDone] : [], failedSurfaces: Array.isArray(req.failedSurfaces) ? [...req.failedSurfaces] : [] };
		return call(async tx => {
			const found = await read(tx, req.id);
			if (!found) return false;
			const { job, now } = found, previous = job.status;
			const { changed, result } = transitionForgetJob(job, method, req, now);
			if (changed) await save(tx, job, previous);
			return result;
		});
	}
	let stopped = false, maintaining = false;
	const tick = () => {
		if (stopped || maintaining) return;
		maintaining = true;
		// An external pool can ignore the abort signal and keep its checkout
		// pending. Release the latch only when the checkout and transaction settle.
		call(async tx => prune(tx, await databaseNow(tx)), { background: true, released() { maintaining = false; } })
			.catch(() => { if (!stopped) emitRegisteredFailure(EXTENSIONS_ERROR_IDS.FORGET_JOB_MAINTENANCE); });
	};
	let timer;
	let off = () => {};
	const destroy = () => { if (stopped) return; stopped = true; clearIntervalTimer(timer); off(); };
	off = onPgShutdown(client, destroy);
	timer = setIntervalTimer(tick, 60000);
	timer?.unref?.();
	return {
		ready: schema.ready, status: schema.status, recheck: schema.recheck,
		async begin(intent) {
			runRequest(intent, true);
			if (typeof intent.userId !== 'string' || typeof intent.userIdHash !== 'string' || (intent.tenantId !== null && typeof intent.tenantId !== 'string')) throw new TypeError('postgres forget jobs: invalid erasure identity');
			const copied = newForgetJob(intent, 0);
			await call(async tx => {
				const evicted = [];
				// Serialize capacity decisions, not independent per-job outcomes.
				await tx.query("SELECT pg_advisory_xact_lock(hashtextextended($1::regclass::oid::text || ':forget-jobs', 0))", [table]);
				const now = await databaseNow(tx);
				await prune(tx, now);
				const existing = await read(tx, copied.id);
				if (existing) throw new Error('postgres forget jobs: the job already exists');
				const count = Number((await tx.query(`SELECT count(*)::bigint AS n FROM ${table}`)).rows[0].n);
				if (count >= max) {
					const removed = await tx.query(`WITH victim AS (SELECT job_key FROM ${table} WHERE status IN ('completed','abandoned','exhausted')
						ORDER BY CASE WHEN status IN ('completed','abandoned') THEN 0 ELSE 1 END, sequence FOR UPDATE SKIP LOCKED LIMIT $1)
						DELETE FROM ${table} j USING victim WHERE j.job_key=victim.job_key RETURNING j.id,j.status,j.sequence`, [count - max + 1]);
					if (removed.rowCount < count - max + 1) throw new Error('postgres forget jobs: full of open jobs');
					for (const row of removed.rows.filter(row => row.status === 'exhausted').sort((a,b) => BigInt(a.sequence) < BigInt(b.sequence) ? -1 : BigInt(a.sequence) > BigInt(b.sequence) ? 1 : 0)) evicted.push(decode(row.id));
				}
				const job = { ...copied, createdAt: now, updatedAt: now, leaseUntil: now + copied.leaseUntil };
				const id = identity(job.id);
				await tx.query(`WITH rank AS (SELECT nextval(pg_get_serial_sequence($1::text, 'sequence')::regclass) AS n)
					INSERT INTO ${table} (job_key,id,sequence,created_order,user_id_hash,tenant_id,user_id,cascade,shared,status,attempts,created_at,updated_at,completed_at,retry_at,rows_affected,error,cancel_requested,cancelled_run_id,lease_run_id,lease_until)
					SELECT $2,$3,rank.n,rank.n,$4,$5,$6,$7,$8,'pending',1,$9,$9,NULL,NULL,0,NULL,false,NULL,$10,$11 FROM rank`,
				[table,id.key,id.encoded,encode(job.userIdHash),encode(job.tenantId),encode(job.userId),encode(job.cascade),encode(job.shared),now,encode(job.leaseRunId),job.leaseUntil]);
				return evicted;
			}, { committed: references => {
				for (const job of references) emitRegisteredFailure(EXTENSIONS_ERROR_IDS.FORGET_JOB_EVICTED, { attributes: { job } });
			} });
		},
		renew: req => transition('renew', req), claim,
		complete: req => transition('complete', req), fail: req => transition('fail', req), abandon: req => transition('abandon', req),
		async get(req) {
			const id = req?.id; identity(id);
			return call(async tx => { const found = await read(tx, id); return found ? publicForgetJob(found.job) : null; });
		},
		async list(filter = {}) {
			const limit = Number.isInteger(filter.limit) && filter.limit > 0 ? filter.limit : 100;
			const status = ['pending','failed','exhausted','completed','abandoned'].includes(filter.status) ? filter.status : null;
			return call(async tx => {
				const now = await databaseNow(tx);
				await prune(tx, now);
				const rows = await tx.query(`SELECT * FROM ${table} WHERE NOT (${expired}) AND ($2::text IS NULL OR status=$2)
					ORDER BY created_at, created_order LIMIT $3`, [now,status,limit]);
				return rows.rows.map(row => publicForgetJob(hydrate(row)));
			});
		},
		async due(req) {
			req = { ...req };
			return call(async tx => {
				await sweepCancellation(tx);
				const now = await databaseNow(tx);
				await prune(tx, now);
				const rows = await tx.query(`SELECT * FROM ${table} WHERE NOT cancel_requested AND (lease_run_id IS NULL OR lease_until <= $1)
					AND (CASE WHEN $2::boolean THEN status='exhausted' ELSE status='pending' OR (status='failed' AND retry_at <= $1) END)
					ORDER BY CASE WHEN status='failed' THEN retry_at WHEN status='pending' THEN lease_until ELSE updated_at END, created_at, created_order LIMIT $3`,
				[now,req.exhausted === true,Math.max(0, Number.isInteger(req.limit) ? req.limit : 0)]);
				return rows.rows.map(row => publicForgetJob(hydrate(row)));
			});
		},
		async clear() {
			return call(async tx => { await tx.query(`WITH held AS MATERIALIZED (SELECT job_key FROM ${table} ORDER BY job_key FOR UPDATE) DELETE FROM ${table} j USING held WHERE j.job_key=held.job_key`); });
		},
		destroy
	};
}
