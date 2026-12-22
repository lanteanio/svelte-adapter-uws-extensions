import { defineOptions, option } from '../shared/options.js';
import { assertSafeTableName } from '../shared/pg-migrate.js';
import { erasureTransaction } from './_erasure-transaction.js';
import { createStoreSchema } from './migrations.js';

const label = 'postgres cluster erasure';
const validate = defineOptions({
	factory: 'createForgetClusterStore', label, types: 'PgForgetClusterStoreOptions in postgres/forget-jobs.d.ts'
}, {
	namespace: option.known, workers: option.known, maxPending: option.positiveInteger,
	receiptTtlSeconds: option.positiveInteger, table: option.known, autoMigrate: option.boolean
});
const name = value => typeof value === 'string' && /^[A-Za-z0-9_-]{1,64}$/.test(value);
const uuid = value => typeof value === 'string' && /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(value);
const count = value => Number.isSafeInteger(value) && value >= 0;
const object = value => value !== null && typeof value === 'object' && !Array.isArray(value);
const now = 'floor(extract(epoch from statement_timestamp()) * 1000)::bigint';

function check(valid, reason) {
	if (!valid) throw new Error(label + ': ' + reason);
}

function decode(text) {
	try { return JSON.parse(text); }
	catch { throw new Error(label + ': invalid stored data'); }
}

function intent(value, id, origin) {
	check(object(value) && uuid(id) && value.id === id && value.origin === origin &&
		Array.isArray(value.shared) && value.shared.every(name) && object(value.run), 'invalid erasure intent or origin');
	const { userId, tenantId, cascade } = value.run;
	check(typeof userId === 'string' && userId.length > 0 && (tenantId === null || typeof tenantId === 'string') &&
		(typeof cascade === 'boolean' || object(cascade)), 'invalid erasure payload');
	return value;
}

// Only the current owner can sign a receipt. Do not retain arbitrary fields,
// raw errors, or references to caller-owned objects across the transaction.
function receipt(value, incarnation) {
	check(object(value) && uuid(incarnation), 'invalid worker receipt');
	const { status, rowsAffected, surfaces } = value;
	check((status === 'completed' || status === 'failed') && count(rowsAffected) && object(surfaces) &&
		[null, Object.prototype].includes(Object.getPrototypeOf(surfaces)), 'invalid worker receipt');
	const entries = Object.entries(surfaces);
	check(entries.every(([, n]) => count(n)), 'invalid surface count');
	return { status, incarnation, rowsAffected, surfaces: Object.fromEntries(entries) };
}

/** The roster row serializes admissions, ownership changes and receipt transitions.
 * The ordered open requests are the workers' inboxes. No clock can release a
 * worker slot, restart a request or acknowledge a missing worker. */
export function createForgetClusterStore(client, options) {
	const { namespace, workers, table: base = 'svti_forget_cluster', autoMigrate = true,
		maxPending = 1000, receiptTtlSeconds = 86400 } = validate(options ?? {});
	check(typeof client?.connect === 'function' || typeof client?.pool?.connect === 'function', 'expected a PostgreSQL client');
	check(name(namespace), 'invalid namespace');
	check(Array.isArray(workers) && workers.length >= 1 && workers.length <= 128, 'invalid worker roster');
	const slots = Object.freeze([...workers].sort());
	check(slots.every(name) && new Set(slots).size === slots.length, 'invalid worker roster');
	const roster = JSON.stringify(slots);
	assertSafeTableName(base, label);
	const table = base.toLowerCase(), requests = table + '_requests';
	const schema = createStoreSchema(client, 'forget-cluster', table, autoMigrate);
	const slot = worker => check(slots.includes(worker), 'unknown worker');

	function call(readOnly, operation) {
		return erasureTransaction(client, autoMigrate ? schema.ensure : schema.ready, async tx => {
			const lock = `SELECT roster, owners FROM ${table} WHERE namespace=$1 FOR ${readOnly ? 'SHARE' : 'UPDATE'}`;
			let [row] = (await tx.query(lock, [namespace])).rows;
			if (!row) {
				// Never silently bootstrap a new roster over orphaned requests.
				await tx.query(`INSERT INTO ${table} (namespace, roster, owners)
					SELECT $1, $2, '{}' WHERE NOT EXISTS (SELECT 1 FROM ${requests} WHERE namespace=$1)
					ON CONFLICT (namespace) DO NOTHING`, [namespace, roster]);
				[row] = (await tx.query(lock, [namespace])).rows;
			}
			check(row?.roster === roster, 'worker roster mismatch');
			const owners = decode(row.owners);
			check(object(owners) && Object.entries(owners).every(([worker, id]) => slots.includes(worker) && uuid(id)), 'invalid worker ownership');
			return operation(tx, new Map(Object.entries(owners)));
		}, { synchronousCommit: label });
	}

	function owned(worker, incarnation, readOnly, operation) {
		slot(worker);
		check(uuid(incarnation), 'invalid incarnation');
		return call(readOnly, (tx, owners) => {
			check(owners.get(worker) === incarnation, 'worker ownership lost');
			return operation(tx);
		});
	}

	async function saveOwners(tx, owners) {
		const result = await tx.query(`UPDATE ${table} SET owners=$2 WHERE namespace=$1`, [namespace, JSON.stringify(Object.fromEntries(owners))]);
		check(result.rowCount === 1, 'missing worker roster');
		return true;
	}

	// Do not retrieve the private intent for status or acknowledgements. A
	// receipt must agree with queue membership before the last copy is removed.
	async function read(tx, id) {
		const [row] = (await tx.query(`SELECT origin, receipts, owed, intent IS NOT NULL AS open
			FROM ${requests} WHERE namespace=$1 AND id=$2 AND origin IS NOT NULL
			AND (expires_at IS NULL OR expires_at > ${now})`, [namespace, id])).rows;
		if (!row) return null;
		const outcomes = decode(row.receipts);
		check(slots.includes(row.origin) && object(outcomes) && Object.keys(outcomes).every(key => slots.includes(key)), 'invalid erasure request');
		const receipts = new Map(Object.entries(outcomes).map(([key, value]) => [key, receipt(value, value?.incarnation)]));
		const owed = slots.filter(key => receipts.get(key)?.status !== 'completed');
		check(row.open === (owed.length > 0) && JSON.stringify(row.owed ?? []) === JSON.stringify(owed), 'inconsistent worker receipt');
		return { origin: row.origin, receipts, owed };
	}

	return Object.freeze({
		workers: slots,
		ready: schema.ready, status: schema.status, recheck: schema.recheck,
		async owner(worker) {
			slot(worker);
			return call(true, (_, owners) => owners.get(worker) ?? null);
		},
		async join(worker, incarnation, replace = null) {
			slot(worker);
			check(uuid(incarnation), 'invalid incarnation');
			check(replace === null || uuid(replace), 'invalid previous incarnation');
			return call(false, (tx, owners) => {
				const holder = owners.get(worker);
				check(!holder || holder === incarnation || holder === replace, `worker slot ${worker} is still held by ${holder}. If that process has stopped for certain, start with replace: await store.owner('${worker}'). Every running process needs a slot of its own.`);
				return saveOwners(tx, owners.set(worker, incarnation));
			});
		},
		async leave(worker, incarnation) {
			slot(worker);
			check(uuid(incarnation), 'invalid incarnation');
			return call(false, (tx, owners) => {
				if (owners.get(worker) !== incarnation) return false;
				owners.delete(worker);
				return saveOwners(tx, owners);
			});
		},
		async begin(worker, incarnation, request) {
			const id = request?.id;
			const body = JSON.stringify(intent(request, id, worker));
			intent(decode(body), id, worker);
			return owned(worker, incarnation, false, async tx => {
				const [state] = (await tx.query(`SELECT
					EXISTS (SELECT 1 FROM ${requests} WHERE namespace=$1 AND id=$2) AS duplicate,
					(SELECT count(*) FROM ${requests} WHERE namespace=$1 AND intent IS NOT NULL) < $3 AS available`,
				[namespace, id, maxPending])).rows;
				check(state.duplicate === false, 'duplicate erasure id');
				check(state.available === true, 'pending capacity reached');
				const result = await tx.query(`INSERT INTO ${requests} (namespace, id, origin, intent, receipts, owed)
					VALUES ($1, $2, $3, $4, '{}', $5)`, [namespace, id, worker, body, slots]);
				check(result.rowCount === 1, 'missing erasure intent');
				return true;
			});
		},
		async pending(worker, incarnation, limit) {
			check(count(limit) && limit > 0, 'invalid pending limit');
			return owned(worker, incarnation, true, async tx => {
				// Worker polls reclaim expired receipt details in bounded batches.
				// A retired UUID remains reserved even after all details are gone.
				const { rows } = await tx.query(`WITH expired AS (
					SELECT id FROM ${requests} WHERE namespace=$1 AND expires_at <= ${now}
					ORDER BY expires_at LIMIT 100 FOR UPDATE SKIP LOCKED
				), retired AS (
					UPDATE ${requests} r SET origin=NULL, receipts=NULL, expires_at=NULL FROM expired
					WHERE r.namespace=$1 AND r.id=expired.id
				) SELECT id, origin, intent FROM ${requests}
					WHERE namespace=$1 AND intent IS NOT NULL AND $2=ANY(owed) ORDER BY sequence LIMIT $3`, [namespace, worker, limit]);
				return rows.map(row => {
					slot(row.origin);
					return intent(decode(row.intent), row.id, row.origin);
				});
			});
		},
		async record(worker, incarnation, id, value) {
			check(uuid(id), 'invalid erasure id');
			const body = receipt(value, incarnation);
			return owned(worker, incarnation, false, async tx => {
				const request = await read(tx, id);
				check(request, 'unknown erasure request');
				if (!request.owed.includes(worker)) return true;
				request.receipts.set(worker, body);
				const owed = body.status === 'completed' ? request.owed.filter(key => key !== worker) : request.owed;
				const result = await tx.query(`UPDATE ${requests} SET receipts=$3, owed=$4,
					intent=CASE WHEN $4::text[] IS NULL THEN NULL ELSE intent END,
					expires_at=CASE WHEN $4::text[] IS NULL THEN ${now} + $5::bigint * 1000 END
					WHERE namespace=$1 AND id=$2`,
				[namespace, id, JSON.stringify(Object.fromEntries(request.receipts)), owed.length ? owed : null, receiptTtlSeconds]);
				check(result.rowCount === 1, 'missing erasure request');
				return true;
			});
		},
		async get(id) {
			check(uuid(id), 'invalid erasure id');
			return call(true, async tx => {
				const request = await read(tx, id);
				if (!request) return null;
				return { id, origin: request.origin, workers: Object.fromEntries(slots.map(key =>
					[key, request.receipts.get(key) ?? { status: 'pending' }])) };
			});
		}
	});
}
