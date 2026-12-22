/**
 * Tenant-qualified task identity and per-tenant dispatch against a real
 * PostgreSQL server: concurrent claims, the erasure lock against in-flight
 * inserts, and the version 4 upgrade of a populated version 3 table.
 */
import { describe, it, expect, beforeAll, beforeEach, afterAll } from 'vitest';
import { createPgClient, migrate, postgresMigrations } from '../../../src/postgres/index.js';
import { createTaskRunner } from '../../../src/postgres/tasks.js';
import { createIdempotencyStore } from '../../../src/postgres/idempotency.js';
import { createTaskSql } from '../../../src/postgres/_tasks-sql.js';
import { createForgetStore } from '../../../src/shared/forget-store.js';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';
import { taskClaimPlanErrors } from '../../helpers/task-claim-plan.js';

const TABLE = 'identity_tasks';
const UPGRADE = 'identity_tasks_v3';
const quiet = { table: TABLE, recoveryInterval: 0, cleanupInterval: 0, dispatchInterval: 0 };
const owner = (tenantId, userId) => ({ owner: { tenantId, userId } });
const forgetIdentity = (input) => input?.owner;
const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

let client;
const runners = [];
function runner(options = {}) {
	const r = createTaskRunner(client, { ...quiet, forgetIdentity, ...options });
	runners.push(r);
	return r;
}

beforeAll(() => {
	client = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
});
beforeEach(async () => {
	while (runners.length) runners.pop().destroy();
	await client.query(`DROP TABLE IF EXISTS ${TABLE}, ${UPGRADE}, ${TABLE}_receipts, ${UPGRADE}_receipts`);
	await forgetFixtureMigrations(client, [TABLE, UPGRADE]);
	await migrate(client, { store: 'tasks', table: TABLE });
});
afterAll(async () => {
	while (runners.length) runners.pop().destroy();
	await client.query(`DROP TABLE IF EXISTS ${TABLE}, ${UPGRADE}, ${TABLE}_receipts, ${UPGRADE}_receipts`);
	await forgetFixtureMigrations(client, [TABLE, UPGRADE]);
	await client.end();
});

describe('postgres tasks tenant-qualified identity (integration)', () => {
	it.each(['returns', 'throws', 'loses its fence'])('ends run() and leaves nothing behind when its user is erased and the handler then %s', async (ending) => {
		const idempotency = createIdempotencyStore(client, { cleanupInterval: 0 });
		runners.push(idempotency);
		const r = runner({ idempotency, awaitTimeout: 0, fenceTtl: 2, heartbeatInterval: ending === 'loses its fence' ? 50 : 1000 });
		const entered = Promise.withResolvers(), erased = Promise.withResolvers();
		let runs = 0;
		r.register('mail', async ({ signal }) => {
			runs++;
			entered.resolve(signal);
			await erased.promise;
			if (ending === 'throws') throw new Error('failed');
			return 'sent to ann';
		});
		const outcome = r.run('mail', { input: owner('acme', 'ann'), idempotencyKey: 'erased' }).catch(error => error);
		const signal = await entered.promise;
		const [{ id }] = await r.list();
		expect(await createForgetStore({ tasks: r, idempotency }).purgeUser('acme', 'ann')).toMatchObject({ idempotency: 1 });
		if (ending === 'loses its fence') while (!signal.aborted) await wait(10);
		const start = Date.now();
		erased.resolve();
		expect(await outcome).toMatchObject({ code: 'TASK_NOT_FOUND', taskId: id, taskName: 'mail' });
		expect(Date.now() - start).toBeLessThan(1000);
		expect(runs).toBe(1);
		for (const table of [TABLE, TABLE + '_receipts', 'svti_idempotency']) {
			expect((await client.query(`SELECT * FROM ${table} t WHERE t::text LIKE '%ann%' OR t::text LIKE '%erased%'`)).rows).toEqual([]);
		}
	});

	it('recovers a committed result after the pending lease and erases both task identity modes', async () => {
		const idempotency = createIdempotencyStore(client, { cleanupInterval: 0, maxResultBytes: 16 });
		runners.push(idempotency);
		const r = runner({ idempotency });
		let calls = 0;
		r.register('big', async () => ({ value: 'x'.repeat(64), calls: ++calls }));
		const args = { input: owner('acme', '7'), idempotencyKey: 'identity-large' };
		const first = await r.run('big', args);
		await client.query("UPDATE svti_idempotency SET expires_at = now() - interval '1 minute' WHERE svti_idempotency_key = 'task:big:identity-large'");
		expect(await r.run('big', args)).toEqual(first);
		expect(calls).toBe(1);
		const forget = createForgetStore({ tasks: r, idempotency });
		expect(await forget.purgeUser('acme', '7')).toEqual({ tasks: 2, idempotency: 1 });

		const legacy = runner({ idempotency, forgetIdentity: undefined, forgetUserId: input => input.userId });
		legacy.register('export', async () => 'private');
		await legacy.run('export', { input: { userId: '7' }, idempotencyKey: 'identity-legacy' });
		await createForgetStore({ tasks: legacy, idempotency }).purgeUser('acme', '7');
		expect((await client.query("SELECT user_id FROM svti_idempotency WHERE user_id = '7'")).rows).toEqual([]);
	});

	it('erases one identity and keeps equal user ids in other tenants, the null tenant and unicode ids', async () => {
		const r = runner();
		const unicode = 'Zo' + String.fromCharCode(0xeb);
		for (const input of [owner('ta', '42'), owner('tb', '42'), owner(null, '42'), owner('ta', unicode), owner('ta', unicode.toLowerCase())]) {
			await r.enqueue('job', { input });
		}
		expect(await createForgetStore({ tasks: r }).purgeUser('ta', '42')).toEqual({ tasks: 1 });
		expect(await r.purgeUser('ta', unicode)).toBe(1);
		const { rows } = await client.query(`SELECT tenant_id, user_id FROM ${TABLE} ORDER BY tenant_id NULLS FIRST, user_id`);
		expect(rows).toEqual([{ tenant_id: null, user_id: '42' }, { tenant_id: 'ta', user_id: unicode.toLowerCase() }, { tenant_id: 'tb', user_id: '42' }]);
		expect(await r.purgeUser('ta', '42')).toBe(0);
	});

	it('reports unstamped rows as residue and keeps them', async () => {
		const legacy = runner({ forgetIdentity: undefined, forgetUserId: (input) => input?.user });
		const r = runner();
		await legacy.enqueue('job', { input: { user: '42' } });
		await r.enqueue('job', { input: owner('ta', '42') });
		await expect(r.purgeUser('ta', '42')).rejects.toMatchObject({ code: 'ERASURE_INCOMPLETE', legacyResidue: true, removed: 1 });
		const { rows } = await client.query(`SELECT identity_version, user_id FROM ${TABLE}`);
		expect(rows).toEqual([{ identity_version: null, user_id: '42' }]);
	});

	it('waits for an insert in flight and erases its row', async () => {
		const tuple = JSON.stringify(['ta', '42']);
		const connection = await client.connect();
		let purged;
		try {
			await connection.query('BEGIN');
			// The shared lock a stamped insert holds until it commits.
			await connection.query(`SELECT pg_advisory_xact_lock_shared(hashtextextended($1::regclass::oid::text || ':' || $2::text, 0))`, [TABLE, tuple]);
			await connection.query(`INSERT INTO ${TABLE} (svti_tasks_id, name, status, fence, fence_expires_at, attempts, identity_version, tenant_id, user_id)
				VALUES (gen_random_uuid(), 'job', 'pending', gen_random_uuid(), now(), 0, 1, 'ta', '42')`);
			const r = runner();
			let settled = false;
			purged = r.purgeUser('ta', '42').finally(() => { settled = true; });
			await wait(200);
			expect(settled).toBe(false);
			await connection.query('COMMIT');
		} finally {
			connection.release();
		}
		expect(await purged).toBe(1);
		expect((await client.query(`SELECT count(*)::int AS n FROM ${TABLE}`)).rows[0].n).toBe(0);
	});

	it('holds a stamped insert until an erasure in flight commits', async () => {
		const r = runner();
		const connection = await client.connect();
		let enqueued;
		try {
			await connection.query('BEGIN');
			// Another spelling of the same table takes the same lock.
			await connection.query(`SELECT pg_advisory_xact_lock(hashtextextended($1::regclass::oid::text || ':' || $2::text, 0))`, ['public.' + TABLE.toUpperCase(), JSON.stringify(['ta', '42'])]);
			let settled = false;
			enqueued = r.enqueue('job', { input: owner('ta', '42') }).finally(() => { settled = true; });
			// Another identity is not held up.
			await r.enqueue('job', { input: owner('tb', '42') });
			await wait(200);
			expect(settled).toBe(false);
			await connection.query('COMMIT');
		} finally {
			connection.release();
		}
		await enqueued;
		expect((await client.query(`SELECT count(*)::int AS n FROM ${TABLE}`)).rows[0].n).toBe(2);
	});
});

describe('postgres tasks per-tenant dispatch (integration)', () => {
	const sql = () => createTaskSql({ client, table: TABLE, fenceTtl: 30, rowTtl: 3600, autoMigrate: false });

	it('keeps a separate position for each name across claims', async () => {
		const r = runner();
		const enqueue = async (tenant, n, name) => { for (let i = 0; i < n; i++) await r.enqueue(name, { input: owner(tenant, name + i) }); };
		await enqueue('aaa', 10, 'heavy');
		await enqueue('mmm', 1, 'heavy');
		await enqueue('zzz', 10, 'heavy');
		await enqueue('zzz', 10, 'light');
		await enqueue('bbb', 10, 'other');
		const s = sql();
		const tenants = async (limit, names) => (await s.claimPending(limit, names)).map((row) => row.input.owner.tenantId).sort();
		expect(await tenants(1, ['heavy'])).toEqual(['aaa']);
		// light and other waited longer and fill the claim; heavy's mmm was not
		// chosen, so heavy stays at aaa.
		expect(await tenants(2, ['heavy', 'light', 'other'])).toEqual(['bbb', 'zzz']);
		expect(await tenants(1, ['heavy'])).toEqual(['mmm']);
		// light moved past zzz, other past bbb: each continues from its own place.
		expect(await tenants(1, ['light'])).toEqual(['zzz']);
		expect(await tenants(1, ['other'])).toEqual(['bbb']);
	});

	it('reaches a victim of one name while a tenant floods two names, one scope per claim', async () => {
		const r = runner();
		for (let i = 0; i < 30; i++) await r.enqueue('email', { input: owner('aaa', 'e' + i) });
		for (let i = 0; i < 30; i++) await r.enqueue('report', { input: owner('aaa', 'r' + i) });
		const victim = await r.enqueue('report', { input: owner('zzz', 'v') });
		const s = sql();
		const served = [];
		for (let i = 0; i < 4; i++) served.push(...(await s.claimPending(1, ['email', 'report'])).map((row) => row.id));
		expect(served).toContain(victim);
	});

	it('claims a later tenant and the unstamped scope in the first sweep behind a large backlog', async () => {
		const r = runner();
		const legacy = runner({ forgetIdentity: undefined });
		for (let i = 0; i < 200; i++) await r.enqueue('job', { input: owner('hostile', 'u' + i) });
		const victim = await r.enqueue('job', { input: owner('victim', 'v') });
		const old = await legacy.enqueue('job', { input: {} });
		const claimed = await sql().claimPending(10, ['job']);
		const ids = claimed.map((row) => row.id);
		expect(ids).toHaveLength(10);
		expect(ids).toContain(victim);
		expect(ids).toContain(old);
	});

	it('never claims a row twice and keeps claiming under concurrent sweeps', async () => {
		const r = runner();
		const total = 300;
		for (let i = 0; i < total; i++) await r.enqueue('job', { input: owner('t' + (i % 7), 'u' + i) });
		const sweepers = Array.from({ length: 6 }, () => sql());
		const seen = [];
		let starved = 0;
		await Promise.all(sweepers.map(async (s) => {
			while (seen.length < total) {
				const unclaimed = total - seen.length;
				const rows = await s.claimPending(10, ['job']);
				// Overlapping claims lock at most 7 * 4 rows each, so with more
				// than that many per sweeper left every claim finds rows.
				if (rows.length === 0 && unclaimed > 6 * 28) starved++;
				if (rows.length === 0) await wait(1);
				seen.push(...rows.map((row) => row.id));
			}
		}));
		expect(starved).toBe(0);
		expect(seen).toHaveLength(total);
		expect(new Set(seen).size).toBe(total);
		const { rows } = await client.query(`SELECT max(attempts)::int AS max, count(*) FILTER (WHERE status = 'running')::int AS running FROM ${TABLE}`);
		expect(rows[0]).toEqual({ max: 1, running: total });
	});

	it.each(['legacy', 'tenant'])('takes the next rows while another claim holds the oldest (%s scope)', async (scope) => {
		const r = scope === 'legacy' ? runner({ forgetIdentity: undefined }) : runner();
		for (let i = 0; i < 25; i++) await r.enqueue('job', { input: owner('ta', 'u' + i) });
		const connection = await client.connect(), other = await client.connect();
		const on = session => createTaskSql({ client: session, table: TABLE, fenceTtl: 30, rowTtl: 3600, autoMigrate: false });
		try {
			await connection.query('BEGIN');
			const first = await on(connection).claimPending(10, ['job']);
			expect(first).toHaveLength(10);
			expect((await on(connection).pendingStats()).pending).toBe(15);
			expect((await r.pendingStats()).pending).toBe(25);

			await other.query('BEGIN');
			await other.query("SET LOCAL lock_timeout = '2s'");
			const second = await on(other).claimPending(10, ['job']);
			expect(second).toHaveLength(10);
			expect(second.filter(row => first.some(held => held.id === row.id))).toEqual([]);
			await other.query('COMMIT');
			expect((await r.pendingStats()).pending).toBe(15);
			expect((await on(connection).pendingStats()).pending).toBe(5);
			await connection.query('COMMIT');
			expect((await r.pendingStats()).pending).toBe(5);
		} finally {
			// Destroying a still-open test transaction also rolls back its locks if an assertion fails.
			connection.release(true);
			other.release(true);
		}
	});

	it('reads the pending-scope index in the registered claim without filtering other names', async () => {
		const r = runner();
		for (let i = 0; i < 200; i++) await r.enqueue('other', { input: owner('t1', 'o' + i) });
		for (let i = 0; i < 50; i++) await r.enqueue('job', { input: owner('t' + (i % 5), 'u' + i) });
		await client.query(`ANALYZE ${TABLE}`);
		const connection = await client.connect();
		let statement;
		const capture = {
			query(config) {
				if (config.name === 'tasks_claim_reg_' + TABLE) statement = config;
				return connection.query(config);
			}
		};
		try {
			await connection.query('BEGIN');
			await connection.query('SET LOCAL enable_seqscan = off');
			const claimed = await createTaskSql({ client: capture, table: TABLE, fenceTtl: 30, rowTtl: 3600, autoMigrate: false }).claimPending(10, ['job']);
			expect(claimed).toHaveLength(10);
			expect(claimed.every((row) => row.name === 'job')).toBe(true);
			expect(statement).toBeDefined();
			const plan = await connection.query({
				text: `EXPLAIN (ANALYZE, BUFFERS OFF, FORMAT JSON) ${statement.text}`,
				values: statement.values
			});
			expect(taskClaimPlanErrors(plan.rows[0]['QUERY PLAN'][0].Plan, TABLE)).toEqual([]);
		} finally {
			await connection.query('ROLLBACK');
			connection.release(true);
		}
	});
});

describe('postgres tasks version 4 upgrade (integration)', () => {
	it('upgrades a populated version 3 table and keeps its rows unstamped', async () => {
		const versions = postgresMigrations({ store: 'tasks', table: UPGRADE });
		for (const version of versions.slice(0, 3)) {
			for (const statement of version.statements) await client.query(statement);
			await client.query('INSERT INTO svti_schema_migrations (table_name, store, version, checksum) VALUES ($1, $2, $3, $4)', [UPGRADE, 'tasks', version.version, version.checksum]);
		}
		await client.query(`INSERT INTO ${UPGRADE} (svti_tasks_id, name, status, fence, fence_expires_at, attempts, user_id)
			VALUES (gen_random_uuid(), 'job', 'pending', gen_random_uuid(), now(), 0, '42'),
			       (gen_random_uuid(), 'job', 'committed', gen_random_uuid(), now(), 1, '43'),
			       (gen_random_uuid(), 'job', 'pending', gen_random_uuid(), now(), 0, NULL)`);

		await migrate(client, { store: 'tasks', table: UPGRADE });

		const ledger = await client.query('SELECT version FROM svti_schema_migrations WHERE table_name = $1 ORDER BY version', [UPGRADE]);
		expect(ledger.rows.map((row) => row.version)).toEqual(versions.map((version) => version.version));
		const indexes = (await client.query('SELECT indexname FROM pg_indexes WHERE tablename = $1', [UPGRADE])).rows.map((row) => row.indexname);
		expect(indexes).toEqual(expect.arrayContaining([`idx_${UPGRADE}_identity`, `idx_${UPGRADE}_pending_scope`]));
		expect(indexes).not.toContain(`idx_${UPGRADE}_pending_created`);
		const rows = (await client.query(`SELECT identity_version, tenant_id, user_id, status FROM ${UPGRADE} ORDER BY user_id NULLS LAST`)).rows;
		expect(rows).toEqual([
			{ identity_version: null, tenant_id: null, user_id: '42', status: 'pending' },
			{ identity_version: null, tenant_id: null, user_id: '43', status: 'committed' },
			{ identity_version: null, tenant_id: null, user_id: null, status: 'pending' }
		]);
		// The stamp check refuses a tenant on an unstamped row.
		await expect(client.query(`UPDATE ${UPGRADE} SET tenant_id = 'ta' WHERE user_id = '42'`)).rejects.toMatchObject({ code: '23514' });

		const r = createTaskRunner(client, { ...quiet, table: UPGRADE, forgetIdentity, autoMigrate: false });
		runners.push(r);
		await r.enqueue('job', { input: owner('ta', '42') });
		await expect(r.purgeUser('ta', '42')).rejects.toMatchObject({ code: 'ERASURE_INCOMPLETE', legacyResidue: true, removed: 1 });
		// The old pending rows are still dispatched, alongside the new scope.
		await r.enqueue('job', { input: owner('ta', '7') });
		const claimed = await createTaskSql({ client, table: UPGRADE, fenceTtl: 30, rowTtl: 3600, autoMigrate: false }).claimPending(10, ['job']);
		expect(claimed).toHaveLength(3);
		// Backfilled from authoritative ownership data, the rows stop being residue.
		await client.query(`UPDATE ${UPGRADE} SET identity_version = 1, tenant_id = 'tb' WHERE identity_version IS NULL AND user_id IS NOT NULL`);
		await client.query(`DELETE FROM ${UPGRADE} WHERE identity_version IS NULL`);
		expect(await r.purgeUser('ta', '42')).toBe(0);
		expect(await r.purgeUser('tb', '42')).toBe(1);
	});
});
