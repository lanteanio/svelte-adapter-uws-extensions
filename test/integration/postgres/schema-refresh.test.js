import { afterAll, beforeAll, expect, it } from 'vitest';
import { createPgClient, migrate, postgresMigrations, postgresReadiness } from '../../../src/postgres/index.js';
import { createTaskRunner } from '../../../src/postgres/tasks.js';
import { createIdempotencyStore } from '../../../src/postgres/idempotency.js';
import { createReplay } from '../../../src/postgres/replay.js';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';

const table = 'status_refresh_idempotency';
let owner, runtime, store;
beforeAll(async () => {
	const options = { connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false };
	owner = createPgClient(options);
	await migrate(owner, { store: 'idempotency', table });
	runtime = createPgClient({ ...options, options: { options: '-c default_transaction_read_only=on' } });
	store = createIdempotencyStore(runtime, { table, autoMigrate: false, cleanupInterval: 0 });
	await store.ready();
});
afterAll(async () => {
	store?.destroy();
	await runtime?.end();
	await owner.query(`DROP TABLE IF EXISTS ${table}`);
	await forgetFixtureMigrations(owner, [table]);
	await owner.end();
});

it('observes a post-boot difference and its repair with a read-only runtime', async () => {
	await owner.query(`DROP INDEX idx_${table}_expires_at`);
	try {
		expect(store.status()).toEqual({ state: 'ready', error: null });
		const drift = await store.recheck();
		expect(drift.state).toBe('failed');
		expect(drift.error.message).toContain(`idx_${table}_expires_at`);
		expect(store.status()).toEqual(drift);
		await expect(postgresReadiness(runtime, [store])).rejects.toBeInstanceOf(AggregateError);
		await expect(postgresReadiness(runtime, [store], { recheck: true })).rejects.toBeInstanceOf(AggregateError);
		const unavailable = new TypeError('catalog query could not run');
		const query = runtime.query;
		runtime.query = () => Promise.reject(unavailable);
		try {
			await expect(store.recheck()).rejects.toBe(unavailable);
			expect(store.status()).toEqual(drift);
		} finally { runtime.query = query; }
	} finally {
		await owner.query(`CREATE INDEX idx_${table}_expires_at ON ${table} (expires_at)`);
	}
	await postgresReadiness(runtime, [store], { recheck: true });
	expect(await store.recheck()).toEqual({ state: 'ready', error: null });
	expect(store.status()).toEqual({ state: 'ready', error: null });
});

it('rechecks an automatically initialized store without repairing a missing index', async () => {
	const automatic = createIdempotencyStore(owner, { table, cleanupInterval: 0 });
	try {
		await automatic.ready();
		await owner.query(`DROP INDEX idx_${table}_expires_at`);
		try {
			expect((await automatic.recheck()).state).toBe('failed');
			expect((await owner.query('SELECT to_regclass($1) AS relation', [`idx_${table}_expires_at`])).rows[0].relation).toBeNull();
		} finally { await owner.query(`CREATE INDEX idx_${table}_expires_at ON ${table} (expires_at)`); }
		expect((await automatic.recheck()).state).toBe('ready');
	} finally { automatic.destroy(); }
});

it('exposes independent task and idempotency sweep failures until each sweep recovers', async () => {
	const taskTable = 'status_refresh_tasks';
	await migrate(owner, { store: 'tasks', table: taskTable });
	const tasks = createTaskRunner(owner, { table: taskTable, autoMigrate: false,
		dispatchInterval: 30, recoveryInterval: 30, cleanupInterval: 30 });
	const idem = createIdempotencyStore(owner, { table, autoMigrate: false, cleanupInterval: 30 });
	try {
		await Promise.all([tasks.ready(), idem.ready()]);
		tasks.register('refresh-health', async () => null);
		await owner.query(`ALTER TABLE ${taskTable} RENAME COLUMN status TO changed_status`);
		await owner.query(`ALTER TABLE ${table} RENAME COLUMN expires_at TO changed_expiry`);
		try {
			await expect.poll(() => Object.keys(tasks.sweepFailures()).sort()).toEqual(['cleanup', 'dispatch', 'recovery']);
			await expect.poll(() => idem.sweepFailures().cleanup?.code).toBe('42703');
			expect(tasks.sweepFailures().dispatch).toEqual({ name: 'PostgresSweepError', code: '42703' });
			const snapshot = idem.sweepFailures();
			expect(snapshot.cleanup).toEqual({ name: 'PostgresSweepError', code: '42703' });
			snapshot.cleanup.code = 'changed';
			expect(idem.sweepFailures().cleanup.code).toBe('42703');
			expect(tasks.status()).toEqual({ state: 'ready', error: null });
			expect((await tasks.recheck()).state).toBe('failed');
		} finally {
			await owner.query(`ALTER TABLE ${taskTable} RENAME COLUMN changed_status TO status`);
			await owner.query(`ALTER TABLE ${table} RENAME COLUMN changed_expiry TO expires_at`);
		}
		await expect.poll(() => tasks.sweepFailures()).toEqual({});
		await expect.poll(() => idem.sweepFailures()).toEqual({});
		expect((await tasks.recheck()).state).toBe('ready');
	} finally {
		await tasks.destroy();
		idem.destroy();
		await owner.query(`DROP TABLE IF EXISTS ${taskTable}_receipts, ${taskTable}`);
		await forgetFixtureMigrations(owner, [taskTable]);
	}
});

it('shares an in-flight catalog pass and keeps ordinary ready and status calls cheap', async () => {
	const query = runtime.query.bind(runtime);
	let checks = 0, release;
	const held = new Promise(resolve => { release = resolve; });
	runtime.query = async (statement, ...args) => {
		if (statement.text?.includes('IS NOT NULL AS present')) { checks++; await held; }
		return query(statement, ...args);
	};
	try {
		const pending = Array.from({ length: 16 }, () => store.recheck());
		await expect.poll(() => checks).toBe(1);
		await store.ready();
		expect(store.status()).toEqual({ state: 'ready', error: null });
		release();
		for (const result of await Promise.all(pending)) expect(result.state).toBe('ready');
		await store.ready();
		expect(checks).toBe(1);
	} finally { release(); runtime.query = query; }
});

it('reports replay guard replacement and revoked EXECUTE through recheck as schema differences', async () => {
	const replayTable = 'status_refresh_replay';
	const role = 'status_refresh_replay_runtime';
	const fnSig = `${replayTable}_next_seq(bigint,bigint,bigint,bigint)`;
	await migrate(owner, { store: 'replay', table: replayTable });
	const guardSql = postgresMigrations({ store: 'replay', table: replayTable })
		.flatMap(entry => entry.statements)
		.find(statement => statement.includes(`${replayTable}_next_seq`));
	await owner.query(`DROP ROLE IF EXISTS ${role}`);
	await owner.query(`CREATE ROLE ${role}`);
	const roleClient = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false, options: { max: 1 } });
	const replay = createReplay(roleClient, { table: replayTable, autoMigrate: false, cleanupInterval: 0 });
	try {
		const { rows: [{ seq }] } = await owner.query(`SELECT pg_get_serial_sequence($1, $2) AS seq`, [replayTable, `${replayTable}_id`]);
		await owner.query(`GRANT SELECT, INSERT, UPDATE, DELETE ON ${replayTable}, ${replayTable}_seq TO ${role}`);
		await owner.query(`GRANT SELECT ON svti_schema_migrations TO ${role}`);
		await owner.query(`GRANT USAGE ON SEQUENCE ${seq} TO ${role}`);
		await owner.query(`GRANT EXECUTE ON FUNCTION ${fnSig} TO ${role}`);
		await roleClient.query(`SET ROLE ${role}`);
		await replay.ready();
		expect(replay.status()).toEqual({ state: 'ready', error: null });

		await owner.query(`REVOKE EXECUTE ON FUNCTION ${fnSig} FROM PUBLIC, ${role}`);
		const revoked = await replay.recheck();
		expect(revoked.state).toBe('failed');
		expect(revoked.error.message).toContain(`missing EXECUTE privilege on ${replayTable}_next_seq`);
		expect(replay.status()).toEqual(revoked);
		await expect(postgresReadiness(roleClient, [replay])).rejects.toBeInstanceOf(AggregateError);

		await owner.query(`GRANT EXECUTE ON FUNCTION ${fnSig} TO ${role}`);
		expect(await replay.recheck()).toEqual({ state: 'ready', error: null });

		await owner.query(`ALTER FUNCTION ${fnSig} RESET search_path`);
		const unfixed = await replay.recheck();
		expect(unfixed.state).toBe('failed');
		expect(unfixed.error.message).toContain(`missing or incompatible function ${replayTable}_next_seq`);

		await owner.query(`DROP FUNCTION ${fnSig}`);
		await owner.query(`CREATE FUNCTION ${fnSig} RETURNS bigint LANGUAGE plpgsql IMMUTABLE SET search_path = pg_catalog, pg_temp AS $$ BEGIN RETURN 1; END $$`);
		const replaced = await replay.recheck();
		expect(replaced.state).toBe('failed');
		expect(replaced.error.message).toContain(`missing or incompatible function ${replayTable}_next_seq`);
		expect(replay.status()).toEqual(replaced);
		await expect(postgresReadiness(roleClient, [replay])).rejects.toBeInstanceOf(AggregateError);

		await owner.query(`DROP FUNCTION ${fnSig}`);
		await owner.query(guardSql);
		await owner.query(`GRANT EXECUTE ON FUNCTION ${fnSig} TO ${role}`);
		expect(await replay.recheck()).toEqual({ state: 'ready', error: null });
		await postgresReadiness(roleClient, [replay]);
	} finally {
		replay.destroy();
		await roleClient.end();
		await owner.query(`DROP FUNCTION IF EXISTS ${fnSig}`);
		await owner.query(`DROP TABLE IF EXISTS ${replayTable}, ${replayTable}_seq`);
		await forgetFixtureMigrations(owner, [replayTable]);
		await owner.query(`DROP OWNED BY ${role}`);
		await owner.query(`DROP ROLE IF EXISTS ${role}`);
	}
});
