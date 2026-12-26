import { createServer } from 'node:net';
import { exerciseReplayWrapper } from '../helpers/replay-wrapper.js';
import { afterAll, beforeAll, expect, it, vi } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createReplay } from '../../../src/postgres/replay.js';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';

const table = 'svti_replay_outcome';
let poolOwner, client, durable, available;
beforeAll(async () => {
	poolOwner = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
	client = createPgClient({ pool: poolOwner.pool, maxInFlight: 1 });
	await client.query(`DROP TABLE IF EXISTS ${table}, ${table}_seq`);
	await forgetFixtureMigrations(client, [table]);
	durable = createReplay(client, { table, size: 1, cleanupInterval: 0 });
	available = createReplay(client, { table, size: 1, cleanupInterval: 0, localFanoutOnStorageFailure: true });
	await durable.ready();
	await available.ready();
});
afterAll(async () => {
	durable?.destroy();
	available?.destroy();
	await client.query(`DROP TABLE IF EXISTS ${table}, ${table}_seq`);
	await client.query(`DROP FUNCTION IF EXISTS ${table}_fail_trim()`);
	await forgetFixtureMigrations(client, [table]);
	await client.end();
	await poolOwner.end();
});

it('forwards sequence authority through an opted-in wrapper', async () => {
	await exerciseReplayWrapper(durable);
});

it('distinguishes confirmed storage rejection, fallback and partial transport failure', async ({ onTestFinished }) => {
	await client.query(`ALTER TABLE ${table} ADD CONSTRAINT reject_event CHECK (event <> 'reject')`);
	onTestFinished(() => client.query(`ALTER TABLE ${table} DROP CONSTRAINT reject_event`));
	const platform = { publish: vi.fn(() => false) };
	const noRecipients = await durable.publish(platform, 'new', 'ok', 1);
	expect(noRecipients).toEqual({ outcome: 'committed', persisted: true, broadcasted: false, seq: 1, phase: 'complete' });
	platform.publish.mockClear();
	await expect(durable.publish(platform, 'new', 'reject', 2)).resolves.toMatchObject({
		outcome: 'storage-rejected', phase: 'storage', persisted: false, broadcasted: false, error: { code: '23514' }
	});
	expect(platform.publish).not.toHaveBeenCalled();
	await expect(available.publish(platform, 'new', 'reject', 2)).resolves.toMatchObject({
		outcome: 'degraded', persisted: false, broadcasted: false, error: { code: '23514' }
	});
	expect(platform.publish).toHaveBeenCalledExactlyOnceWith('new', 'reject', 2, { seq: false });
	const failure = new Error('transport stopped');
	platform.publish.mockImplementation(() => { throw failure; });
	await expect(durable.publish(platform, 'new', 'ok', 2)).resolves.toEqual({
		outcome: 'fanout-failed', phase: 'fanout', persisted: true, broadcasted: null, seq: 2, error: failure
	});
	expect((await durable.read('new', 1)).events).toHaveLength(1);
});

it('waits for a full client and refuses only what exceeds maxPending, in both delivery modes', async ({ onTestFinished }) => {
	const platform = { publish: vi.fn(() => true) };
	const durable = createReplay(client, { table, size: 1, cleanupInterval: 0, maxPending: 1 });
	const available = createReplay(client, { table, size: 1, cleanupInterval: 0, maxPending: 1, localFanoutOnStorageFailure: true });
	onTestFinished(() => { durable.destroy(); available.destroy(); });
	await durable.ready();
	await available.ready();
	let waiting;
	const blocker = await client.connect();
	try {
		await blocker.query('BEGIN');
		await blocker.query('SELECT pg_advisory_xact_lock(903171)');
		const query = vi.spyOn(client.pool, 'query');
		const occupied = client.query('SELECT pg_advisory_xact_lock(903171)');
		try {
			waiting = [durable, available].map((store, i) => store.publish(platform, 'first:' + i, 'ok', i));
			await expect(durable.publish(platform, 'busy', 'ok', 1)).resolves.toMatchObject({
				outcome: 'storage-rejected', persisted: false, broadcasted: false, error: { code: 'PG_CAPACITY_EXCEEDED' }
			});
			expect(platform.publish).not.toHaveBeenCalled();
			await expect(available.publish(platform, 'busy', 'ok', 1)).resolves.toMatchObject({
				outcome: 'degraded', persisted: false, broadcasted: true, error: { code: 'PG_CAPACITY_EXCEEDED' }
			});
			expect(platform.publish).toHaveBeenCalledExactlyOnceWith('busy', 'ok', 1, { seq: false });
			expect(query).toHaveBeenCalledTimes(1);
		} finally {
			query.mockRestore();
			await blocker.query('ROLLBACK');
			await occupied;
		}
	} finally { blocker.release(); }
	for (const write of waiting) await expect(write).resolves.toMatchObject({ outcome: 'committed', seq: 1 });
	expect((await durable.read('busy', 0)).events).toEqual([]);
	await expect(durable.publish(platform, 'busy', 'ok', 1)).resolves.toMatchObject({
		outcome: 'committed', persisted: true, broadcasted: true, seq: 1
	});
});

it('keeps retention failures and combined transport failures distinct from rejection before commit', async () => {
	const platform = { publish: vi.fn(() => true) };
	await durable.publish(platform, 'trim', 'ok', 1);
	await client.query(`CREATE OR REPLACE FUNCTION ${table}_fail_trim() RETURNS trigger LANGUAGE plpgsql
		AS $$ BEGIN RAISE EXCEPTION 'fixture retention failure'; END; $$`);
	await client.query(`CREATE TRIGGER retention_failure BEFORE DELETE ON ${table}
		FOR EACH ROW EXECUTE FUNCTION ${table}_fail_trim()`);
	try {
		const failedTrim = await durable.publish(platform, 'trim', 'ok', 2);
		expect(failedTrim).toMatchObject({ outcome: 'retention-failed', phase: 'retention', persisted: true, broadcasted: true, seq: 2, error: { code: 'P0001' } });
		platform.publish.mockImplementation(() => { throw new Error('transport'); });
		const both = await durable.publish(platform, 'trim', 'ok', 3);
		expect(both).toMatchObject({ outcome: 'retention-failed', seq: 3, persisted: true, broadcasted: null });
		expect(both.error.errors.map(e => e.message)).toEqual(['transport', 'fixture retention failure']);
		expect((await client.query(`SELECT count(*) FROM ${table} WHERE topic='trim'`)).rows[0].count).toBe('3');
	} finally { await client.query(`DROP TRIGGER retention_failure ON ${table}`); }
});

it.each([true, false])('delivers locally when the pool cannot open a connection (prepared statements %s)', async preparedStatements => {
	const db = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false, preparedStatements, options: { max: 1 } });
	const store = createReplay(db, { table, cleanupInterval: 0, localFanoutOnStorageFailure: true });
	const platform = { publish: vi.fn(() => true) };
	const drop = vi.fn(socket => socket.destroy());
	const offline = createServer(drop);
	await new Promise(resolve => offline.listen(0, '127.0.0.1', resolve));
	try {
		await store.ready();
		await expect(store.publish({ publish: () => true }, 'warm', 'ok', 0)).resolves.toMatchObject({ outcome: 'committed' });
		// Make the next checkout open a real connection and lose it at startup.
		(await db.pool.connect()).release(true);
		db.pool.options.connectionString = 'postgres://test:test@127.0.0.1:' + offline.address().port + '/test';
		await expect(store.publish(platform, 'offline', 'ok', 1)).resolves.toMatchObject({
			outcome: 'degraded', persisted: false, broadcasted: true
		});
		expect(drop).toHaveBeenCalledOnce();
		expect(platform.publish).toHaveBeenCalledExactlyOnceWith('offline', 'ok', 1, { seq: false });
		expect((await durable.read('offline', 0)).events).toEqual([]);
	} finally { store.destroy(); await db.end(); await new Promise(resolve => offline.close(resolve)); }
});

it('delivers locally when a live PostgreSQL server refuses writes in read-only mode', async () => {
	const db = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false, options: { max: 1 } });
	const store = createReplay(db, { table, cleanupInterval: 0, localFanoutOnStorageFailure: true });
	const platform = { publish: vi.fn(() => true) };
	try {
		await store.ready();
		await db.query('SET default_transaction_read_only TO on');
		await expect(store.publish(platform, 'standby', 'ok', 1)).resolves.toMatchObject({
			outcome: 'degraded', persisted: false, broadcasted: true, error: { code: '25006' }
		});
		expect(platform.publish).toHaveBeenCalledExactlyOnceWith('standby', 'ok', 1, { seq: false });
		expect((await durable.read('standby', 0)).events).toEqual([]);
	} finally { store.destroy(); await db.end(); }
});

it('distinguishes a server-cancelled insert from a lost reply', async () => {
	const db = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false, options: { max: 1 } });
	const store = createReplay(db, { table, cleanupInterval: 0, localFanoutOnStorageFailure: true });
	const platform = { publish: vi.fn(() => true) };
	const locker = await client.connect();
	try {
		await store.ready();
		await db.query("SET statement_timeout = '150ms'");
		await locker.query('BEGIN');
		await locker.query(`LOCK TABLE ${table} IN SHARE MODE`);
		await expect(store.publish(platform, 'locked', 'ok', 1)).resolves.toMatchObject({
			outcome: 'degraded', persisted: false, broadcasted: true, error: { cause: { code: '57014' } }
		});
		expect(platform.publish).toHaveBeenCalledExactlyOnceWith('locked', 'ok', 1, { seq: false });
		expect((await durable.read('locked', 0)).events).toEqual([]);
	} finally {
		await locker.query('ROLLBACK');
		locker.release();
		store.destroy();
		await db.end();
	}
});

it.each(['ECONNRESET', 'PG_CAPACITY_EXCEEDED', undefined])('does not repeat a committed PostgreSQL event after losing a response with %s', async code => {
	const topic = code ?? 'no-code';
	const query = client.query.bind(client);
	const intercepted = vi.spyOn(client, 'query').mockImplementation(async (...args) => {
		if (typeof args[0] === 'object') args[0] = { ...args[0] };
		const result = await query(...args);
		if (args[0]?.name === 'replay_publish_' + table) throw Object.assign(new Error('connection lost after INSERT'), { code });
		return result;
	});
	const platform = { publish: vi.fn() };
	try {
		await expect(available.publish(platform, topic, 'ok', 1)).resolves.toMatchObject({
			outcome: 'indeterminate', phase: 'storage', persisted: null, broadcasted: false
		});
		expect(platform.publish).not.toHaveBeenCalled();
		expect((await durable.read(topic, 0)).events).toHaveLength(1);
	} finally { intercepted.mockRestore(); }
});
