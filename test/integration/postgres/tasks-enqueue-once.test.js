/**
 * Durable enqueue receipts against a real PostgreSQL server: concurrent
 * producers, statement rollback, restart, lost replies, cleanup retention,
 * erasure coordination and concurrent expiry replacement.
 */
import { describe, it, expect, beforeAll, beforeEach, afterAll } from 'vitest';
import { createPgClient, migrate } from '../../../src/postgres/index.js';
import { createTaskRunner, TaskEnqueueConflictError, TaskEnqueueOutcomeUnknownError } from '../../../src/postgres/tasks.js';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';

const TABLE = 'once_tasks';
const RECEIPTS = TABLE + '_receipts';
const quiet = { table: TABLE, recoveryInterval: 0, cleanupInterval: 0, dispatchInterval: 0 };
const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const forgetIdentity = (input) => input?.owner ?? null;
const isReceiptAdmission = config => config?.name === 'tasks_admit_' + TABLE && typeof config.values[0] === 'string';

let client, strict;
const runners = [];
function runner(options = {}, pg = client) {
	const r = createTaskRunner(pg, { ...quiet, ...options });
	runners.push(r);
	return r;
}
const count = async (table) => (await client.query(`SELECT count(*)::int AS n FROM ${table}`)).rows[0].n;
async function waitFor(check, timeout = 5000) {
	const start = Date.now();
	for (;;) {
		const value = await check();
		if (value) return value;
		if (Date.now() - start > timeout) throw new Error('condition not reached');
		await wait(20);
	}
}

async function blockedBy(holder) {
	const { rows } = await client.query("SELECT pid FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock' AND $1::int=ANY(pg_blocking_pids(pid))", [holder]);
	return rows[0]?.pid;
}

async function releaseBlocker(blocker, ...pending) {
	let rollbackError;
	try { await blocker.query('ROLLBACK'); }
	catch (error) { rollbackError = error; }
	finally { blocker.release(Boolean(rollbackError)); }
	await Promise.allSettled(pending);
	if (rollbackError) throw rollbackError;
}

async function clear() {
	while (runners.length) runners.pop().destroy();
	await client.query(`DROP TABLE IF EXISTS ${TABLE}, ${RECEIPTS}, ${TABLE}_pending, ${TABLE}_sampler`);
	await client.query(`DROP FUNCTION IF EXISTS ${TABLE}_pending_sync(), ${TABLE}_pending_release(), ${TABLE}_admit`);
	await forgetFixtureMigrations(client, [TABLE]);
}

beforeAll(() => {
	client = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
	strict = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false, options: { options: '-c default_transaction_isolation=repeatable\\ read' } });
});
beforeEach(async () => {
	await clear();
	await migrate(client, { store: 'tasks', table: TABLE });
});
afterAll(async () => {
	await clear();
	await Promise.all([client.end(), strict.end()]);
});

describe('postgres tasks enqueueOnce (integration)', () => {
	it('lets one of many simultaneous equal producers insert and returns its receipt to all', async () => {
		const producers = [runner(), runner(), runner()];
		const options = { tenantId: 'acme', idempotencyKey: 'order-1', input: { amount: 5 } };
		const receipts = await Promise.all(Array.from({ length: 24 }, (_, i) => producers[i % 3].enqueueOnce('charge', options)));
		expect(new Set(receipts.map((receipt) => receipt.taskId)).size).toBe(1);
		for (const receipt of receipts) expect(receipt).toEqual(receipts[0]);
		expect(await count(TABLE)).toBe(1);
		expect(await count(RECEIPTS)).toBe(1);
		const { rows } = await client.query(`SELECT svti_tasks_id, status, svti_idempotency_key FROM ${TABLE}`);
		expect(rows).toEqual([{ svti_tasks_id: receipts[0].taskId, status: 'pending', svti_idempotency_key: 'order-1' }]);
	});

	it('lets exactly one of simultaneous conflicting producers insert', async () => {
		const r = runner();
		const settled = await Promise.allSettled(Array.from({ length: 12 }, (_, i) => r.enqueueOnce('charge', { tenantId: null, idempotencyKey: 'k', input: { i } })));
		const won = settled.filter((entry) => entry.status === 'fulfilled');
		expect(won).toHaveLength(1);
		for (const entry of settled.filter((item) => item.status === 'rejected')) expect(entry.reason).toBeInstanceOf(TaskEnqueueConflictError);
		expect(await count(TABLE)).toBe(1);
	});

	it('separates tenants, the null scope and task names, and compares exact input bytes', async () => {
		const r = runner();
		const ids = new Set();
		for (const [name, tenantId] of [['a', null], ['a', 'null'], ['a', 't1'], ['b', 't1']]) {
			ids.add((await r.enqueueOnce(name, { tenantId, idempotencyKey: 'same', input: { a: 1, b: 2 } })).taskId);
		}
		expect(ids.size).toBe(4);
		// jsonb would call these equal; the receipt compares the submitted bytes.
		await expect(r.enqueueOnce('a', { tenantId: 't1', idempotencyKey: 'same', input: { b: 2, a: 1 } })).rejects.toBeInstanceOf(TaskEnqueueConflictError);
		const { rows } = await client.query(`SELECT input FROM ${RECEIPTS} WHERE scope = $1`, [JSON.stringify(['t1', 'a', 'same'])]);
		expect(rows).toEqual([{ input: '{"a":1,"b":2}' }]);
		expect(await count(TABLE)).toBe(4);
	});

	it('starts a new receipt lifetime after the capacity lock wait', async () => {
		const r = runner(), ttl = 50;
		await r.ready();
		const blocker = await client.connect();
		let pending, beforeRelease;
		try {
			await blocker.query('BEGIN');
			const { rows: [holder] } = await blocker.query("SELECT pg_backend_pid() AS pid, pg_advisory_xact_lock(hashtextextended('svti:tasks:pending:' || $1::regclass::oid::text,0))", [TABLE]);
			pending = r.enqueueOnce('send', { tenantId: null, idempotencyKey: 'waited', dedupTtlMs: ttl });
			await waitFor(() => blockedBy(holder.pid));
			await wait(ttl + 20);
			beforeRelease = Number((await blocker.query('SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint AS ms')).rows[0].ms);
		} finally {
			await releaseBlocker(blocker, pending);
		}
		const receipt = await pending;
		const { rows: [stored] } = await client.query(`SELECT created_at, dedup_expires_at FROM ${RECEIPTS} WHERE svti_tasks_id = $1`, [receipt.taskId]);
		expect(Number(stored.created_at)).toBeGreaterThanOrEqual(beforeRelease);
		expect(Number(stored.dedup_expires_at)).toBe(Number(stored.created_at) + ttl);
		expect(receipt.dedupExpiresAt).toBe(Number(stored.dedup_expires_at));
		expect(await count(TABLE)).toBe(1);
	});

	it('rolls back the receipt when the task insert fails in the same statement', async () => {
		const r = runner();
		await r.ready();
		await client.query(`ALTER TABLE ${TABLE} ADD CONSTRAINT once_tasks_refuse CHECK (name <> 'refused') NOT VALID`);
		try {
			await expect(r.enqueueOnce('refused', { tenantId: null, idempotencyKey: 'k' })).rejects.toMatchObject({ code: '23514' });
		} finally {
			await client.query(`ALTER TABLE ${TABLE} DROP CONSTRAINT once_tasks_refuse`);
		}
		expect(await count(RECEIPTS)).toBe(0);
		expect(await count(TABLE)).toBe(0);
		expect(await r.lookupEnqueueReceipt('refused', { tenantId: null, idempotencyKey: 'k' })).toBeNull();
	});

	it('recovers the same receipt after a process restart', async () => {
		const first = runner();
		const receipt = await first.enqueueOnce('send', { tenantId: 't1', idempotencyKey: 'k', input: [1] });
		first.destroy();
		const restarted = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
		try {
			const second = runner({}, restarted);
			expect(await second.lookupEnqueueReceipt('send', { tenantId: 't1', idempotencyKey: 'k' })).toEqual(receipt);
			expect(await second.enqueueOnce('send', { tenantId: 't1', idempotencyKey: 'k', input: [1] })).toEqual(receipt);
		} finally {
			while (runners.length) runners.pop().destroy();
			await restarted.end();
		}
		expect(await count(TABLE)).toBe(1);
	});

	it('recovers the committed receipt when the admission statement reply is lost', async () => {
		const lossy = Object.create(client);
		let dropped = 0;
		lossy.connect = async () => {
			const tx = await client.connect();
			return {
				...tx,
				async query(config, ...rest) {
					const result = await tx.query(config, ...rest);
					if (isReceiptAdmission(config)) {
						dropped++;
						throw new Error('Connection terminated unexpectedly');
					}
					return result;
				}
			};
		};
		const r = runner({}, lossy);
		const options = { tenantId: null, idempotencyKey: 'k' };
		const receipt = await r.enqueueOnce('send', options);
		expect(dropped).toBe(1);
		expect(await r.lookupEnqueueReceipt('send', options)).toEqual(receipt);
		const { rows } = await client.query(`SELECT svti_tasks_id FROM ${TABLE}`);
		expect(rows).toEqual([{ svti_tasks_id: receipt.taskId }]);
	});

	it('recovers the receipt after losing the fallback COMMIT reply under repeatable read', async () => {
		const lossy = Object.create(strict);
		let dropped = 0;
		lossy.connect = async () => {
			const tx = await strict.connect();
			const query = tx.query.bind(tx);
			let receipt = false;
			return {
				...tx,
				async query(config, ...rest) {
					const result = await query(config, ...rest);
					if (isReceiptAdmission(config)) receipt = true;
					if (receipt && config === 'COMMIT') {
						dropped++;
						throw new Error('Connection terminated unexpectedly');
					}
					return result;
				}
			};
		};
		const r = runner({ autoMigrate: false }, lossy);
		const receipt = await r.enqueueOnce('send', { tenantId: null, idempotencyKey: 'k' });
		expect(dropped).toBe(1);
		const { rows } = await client.query(`SELECT svti_tasks_id FROM ${TABLE}`);
		expect(rows).toEqual([{ svti_tasks_id: receipt.taskId }]);
	});

	it('reports an unknown outcome when the connection dies mid-statement, and the same retry then settles it', async () => {
		const r = runner({ forgetIdentity });
		await r.ready();
		const submission = { tenantId: 'ta', idempotencyKey: 'k', input: { owner: { tenantId: 'ta', userId: 'u' } } };
		const holder = await client.connect();
		let attempt;
		try {
			await holder.query('BEGIN');
			// An erasure of the identity in flight holds the statement at its shared lock.
			const { rows: [lock] } = await holder.query(`SELECT pg_backend_pid() AS pid, pg_advisory_xact_lock(hashtextextended($1::regclass::oid::text || ':' || $2::text, 0))`, [TABLE, JSON.stringify(['ta', 'u'])]);
			attempt = r.enqueueOnce('send', submission).catch((error) => error);
			const pid = await waitFor(() => blockedBy(lock.pid));
			expect((await client.query('SELECT pg_terminate_backend($1) AS killed', [pid])).rows[0].killed).toBe(true);
			const error = await attempt;
			expect(error).toBeInstanceOf(TaskEnqueueOutcomeUnknownError);
			expect(error).toMatchObject({ tenantId: 'ta', taskName: 'send', idempotencyKey: 'k' });
			expect(error.taskId).toBeUndefined();
		} finally {
			await releaseBlocker(holder, attempt);
		}
		expect(await count(RECEIPTS)).toBe(0);
		const receipt = await r.enqueueOnce('send', submission);
		expect(await r.enqueueOnce('send', submission)).toEqual(receipt);
		expect(await count(TABLE)).toBe(1);
	});

	it('keeps live receipts through task cleanup and removes only expired ones', async ({ onTestFinished }) => {
		const pg = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
		const r = createTaskRunner(pg, { ...quiet, rowTtl: 1, cleanupInterval: 50 });
		// Wait for any checked-out cleanup transaction before the next test drops the tables.
		onTestFinished(async () => { r.destroy(); await pg.end(); });
		const live = await r.enqueueOnce('send', { tenantId: null, idempotencyKey: 'live' });
		await client.query(`UPDATE ${TABLE} SET status = 'committed', result = '"ok"', updated_at = now() - interval '1 hour'`);
		await client.query(`INSERT INTO ${RECEIPTS} (scope, svti_tasks_id, input, created_at, dedup_expires_at) VALUES ('["x","send","old"]', gen_random_uuid(), 'null', 1, 2)`);
		await waitFor(async () => (await count(TABLE)) === 0 && (await count(RECEIPTS)) === 1);
		expect(await r.lookupEnqueueReceipt('send', { tenantId: null, idempotencyKey: 'live' })).toEqual(live);
		expect(await r.enqueueOnce('send', { tenantId: null, idempotencyKey: 'live' })).toEqual(live);
		expect(await count(TABLE)).toBe(0);
		await expect(r.await(live.taskId)).rejects.toMatchObject({ code: 'TASK_NOT_FOUND' });
	});

	it('replaces an expired receipt exactly once under concurrent producers and keeps the old task', async () => {
		const r = runner();
		const old = await r.enqueueOnce('send', { tenantId: 't1', idempotencyKey: 'k', input: 'old', dedupTtlMs: 1 });
		await wait(20);
		expect(await r.lookupEnqueueReceipt('send', { tenantId: 't1', idempotencyKey: 'k' })).toBeNull();
		const receipts = await Promise.all(Array.from({ length: 16 }, () => r.enqueueOnce('send', { tenantId: 't1', idempotencyKey: 'k', input: 'new' })));
		expect(new Set(receipts.map((receipt) => receipt.taskId)).size).toBe(1);
		expect(receipts[0].taskId).not.toBe(old.taskId);
		expect(await count(TABLE)).toBe(2);
		expect(await count(RECEIPTS)).toBe(1);

		const conflicting = await r.enqueueOnce('send', { tenantId: 't2', idempotencyKey: 'k', input: 0, dedupTtlMs: 1 });
		await wait(20);
		const settled = await Promise.allSettled(Array.from({ length: 12 }, (_, i) => r.enqueueOnce('send', { tenantId: 't2', idempotencyKey: 'k', input: i + 1 })));
		expect(settled.filter((entry) => entry.status === 'fulfilled')).toHaveLength(1);
		expect(settled.find((entry) => entry.status === 'fulfilled').value.taskId).not.toBe(conflicting.taskId);
		expect(await count(TABLE)).toBe(4);
	});

	it('erases an in-flight producer and its charge under a repeatable-read default', async () => {
		const r = runner({ forgetIdentity });
		const eraser = runner({ forgetIdentity, autoMigrate: false }, strict);
		expect((await strict.query('SHOW default_transaction_isolation')).rows[0].default_transaction_isolation).toBe('repeatable read');
		await eraser.ready();
		const submission = { tenantId: 'ta', idempotencyKey: 'k', input: { owner: { tenantId: 'ta', userId: 'u' } } };
		const other = await r.enqueueOnce('send', { tenantId: 'tb', idempotencyKey: 'k', input: { owner: { tenantId: 'tb', userId: 'u' } } });
		const blocker = await client.connect();
		let enqueued, purged;
		try {
			await blocker.query('BEGIN');
			// An uncommitted insert of the same scope holds the enqueue after it took its shared identity lock.
			await blocker.query(`INSERT INTO ${RECEIPTS} (scope, svti_tasks_id, input, created_at, dedup_expires_at) VALUES ($1, gen_random_uuid(), 'null', 1, 2)`, [JSON.stringify(['ta', 'send', 'k'])]);
			enqueued = r.enqueueOnce('send', submission);
			const holderPid = (await blocker.query('SELECT pg_backend_pid() AS pid')).rows[0].pid;
			const producerPid = await waitFor(() => blockedBy(holderPid));
			purged = eraser.purgeUser('ta', 'u');
			await waitFor(() => blockedBy(producerPid));
		} finally {
			await releaseBlocker(blocker, enqueued, purged);
		}
		const receipt = await enqueued;
		expect(await purged).toBe(2);
		expect(await eraser.pendingStats()).toMatchObject({ pending: 1, inputBytes: Buffer.byteLength(JSON.stringify({ owner: { tenantId: 'tb', userId: 'u' } })) });
		expect(await r.lookupEnqueueReceipt('send', { tenantId: 'ta', idempotencyKey: 'k' })).toBeNull();
		expect((await client.query(`SELECT 1 FROM ${TABLE} WHERE svti_tasks_id = $1`, [receipt.taskId])).rows).toEqual([]);
		expect(await r.lookupEnqueueReceipt('send', { tenantId: 'tb', idempotencyKey: 'k' })).toEqual(other);
		// A later, newly authorized request creates a new task.
		expect((await r.enqueueOnce('send', submission)).taskId).not.toBe(receipt.taskId);
	});

	it('leaves a checkout available to other users while a producer waits behind erasure', async () => {
		const limited = createPgClient({
			connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false, maxInFlight: 1
		});
		const r = runner({ forgetIdentity, autoMigrate: false }, limited);
		const submit = userId => r.enqueue('send', { input: { owner: { tenantId: 'ta', userId } } });
		const holder = await client.connect();
		let pending;
		try {
			await r.ready();
			await holder.query('BEGIN');
			const { rows: [lock] } = await holder.query(
				"SELECT pg_backend_pid() AS pid, pg_advisory_xact_lock(hashtextextended($1::regclass::oid::text || ':' || $2, 0))",
				[TABLE, JSON.stringify(['ta', 'u'])]
			);
			pending = submit('u');
			await waitFor(() => blockedBy(lock.pid));
			await submit('v');
			expect(await count(TABLE)).toBe(1);
		} finally {
			await releaseBlocker(holder, pending);
			r.destroy();
			await limited.end();
		}
		await pending;
	});

	it('keeps the counter available to other users after an erasure deletes its rows', async () => {
		const service = runner({ forgetIdentity, maxPending: 2 });
		const submit = userId => service.enqueue('send', { input: { owner: { tenantId: 'ta', userId } } });
		await submit('u');
		const deleting = Object.create(client);
		let release, deleted;
		const paused = new Promise(resolve => { deleted = resolve; });
		const resume = new Promise(resolve => { release = resolve; });
		deleting.connect = async () => {
			const tx = await client.connect();
			return {
				...tx,
				async query(config, ...args) {
					const result = await tx.query(config, ...args);
					if (config?.name === 'tasks_del_ident_' + TABLE) {
						deleted();
						await resume;
					}
					return result;
				}
			};
		};
		const eraser = runner({ autoMigrate: false, forgetIdentity }, deleting);
		await eraser.ready();
		const purge = eraser.purgeUser('ta', 'u');
		let other;
		try {
			await Promise.race([paused, purge.then(() => { throw new Error('delete was not observed'); })]);
			other = submit('v');
			await waitFor(async () => (await count(TABLE)) === 2);
			await expect(submit('w')).rejects.toMatchObject({ limit: 'maxPending' });
		} finally {
			release();
			await Promise.allSettled([purge, other]);
		}
		expect(await purge).toBe(1);
		await other;
		await submit('w');
		expect(await service.pendingStats()).toMatchObject({ pending: 2 });
	});

	it.each(['enqueue', 'enqueueOnce'])('lets another user %s while an erasure blocks the first producer', async (method) => {
		const r = runner({ forgetIdentity });
		const input = userId => ({ owner: { tenantId: 'ta', userId } });
		const submit = userId => r[method]('send', { tenantId: 'ta', idempotencyKey: userId, input: input(userId) });
		const old = await r.enqueue('send', { input: input('u') });
		const blocker = await client.connect();
		let purged, enqueued, other;
		try {
			await blocker.query('BEGIN');
			// Stop the DELETE after purgeUser has taken the exclusive identity lock.
			const { rows: [lock] } = await blocker.query(`SELECT pg_backend_pid() AS pid FROM ${TABLE} WHERE svti_tasks_id = $1 FOR UPDATE`, [old]);
			purged = r.purgeUser('ta', 'u');
			const eraser = await waitFor(() => blockedBy(lock.pid));
			enqueued = submit('u');
			const producer = await waitFor(() => blockedBy(eraser));
			other = submit('v');
			await waitFor(async () => (await client.query(`SELECT 1 FROM ${TABLE} WHERE user_id = 'v'`)).rowCount);
			expect(await blockedBy(eraser)).toBe(producer);
		} finally {
			await releaseBlocker(blocker, purged, enqueued, other);
		}
		expect(await purged).toBe(1);
		await Promise.all([enqueued, other]);
		expect((await client.query(`SELECT user_id FROM ${TABLE} ORDER BY user_id`)).rows).toEqual([{ user_id: 'u' }, { user_id: 'v' }]);
		expect(await count(RECEIPTS)).toBe(method === 'enqueueOnce' ? 2 : 0);
	});
});
