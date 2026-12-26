// Stores that start beside each other: finished tables need no lock, a start
// waits for the server that migrates, and ordinary calls do not wait with it.
import { createServer, connect as dial } from 'node:net';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { createPgClient, migrate, postgresMigrations, postgresReadiness } from '../../../src/postgres/index.js';
import { createReplay } from '../../../src/postgres/replay.js';
import { createJobQueue } from '../../../src/postgres/jobs.js';
import { createTaskRunner } from '../../../src/postgres/tasks.js';
import { createIdempotencyStore } from '../../../src/postgres/idempotency.js';
import { createAlarmStore } from '../../../src/postgres/alarm-store.js';
import { createDeadLetter } from '../../../src/postgres/dead-letter.js';
import { createForgetJobStore } from '../../../src/postgres/forget-jobs.js';
import { createAggregateGenerationStore } from '../../../src/postgres/aggregate-generations.js';
import { mockPlatform } from '../../helpers/mock-platform.js';

const schema = 'schema_start', connectionString = process.env.INTEGRATION_POSTGRES_URL;
const factories = {
	replay: createReplay, jobs: createJobQueue, tasks: createTaskRunner,
	idempotency: createIdempotencyStore, 'alarm-store': createAlarmStore, 'dead-letter': createDeadLetter
};
const all = { ...factories, 'forget-jobs': createForgetJobStore, 'aggregate-generations': client => createAggregateGenerationStore(client, { namespace: 'start' }) };
const clients = [], stores = [];
let admin, holder;

function connect({ port, session = `-c search_path=${schema}`, ...options } = {}, max = 10) {
	const url = new URL(connectionString);
	if (port) { url.hostname = '127.0.0.1'; url.port = String(port); }
	const client = createPgClient({ connectionString: url.href, autoShutdown: false, ...options, options: { max, options: session } });
	clients.push(client);
	return client;
}
function start(client, chosen = factories) {
	const started = Object.values(chosen).map(create => create(client));
	stores.push(...started);
	return started;
}
const LOCK = "hashtextextended(current_database() || ':' || current_schema() || ':svti_schema_migrations', 0)";
const hold = () => holder.query(`SELECT pg_advisory_lock(${LOCK})`);
const release = () => holder.query(`SELECT pg_advisory_unlock(${LOCK})`);
const versions = chosen => Object.keys(chosen).reduce((sum, store) => sum + postgresMigrations({ store }).length, 0);
const recorded = async () => (await admin.query('SELECT count(*)::int AS n FROM svti_schema_migrations')).rows[0].n;

beforeEach(async () => {
	admin = connect();
	await admin.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
	await admin.query(`CREATE SCHEMA ${schema}`);
	holder = await admin.connect();
});
afterEach(async () => {
	holder.release(true);
	for (const store of stores.splice(0)) await store.destroy?.();
	await admin.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
	await Promise.all(clients.splice(0).map(client => client.end()));
});

it('starts every store with finished tables while another session holds the lock', async () => {
	const owner = connect();
	for (const store of Object.keys(all)) await migrate(owner, { store });
	await hold();
	const client = connect({}, 2);
	await Promise.all(start(client, all).map(store => store.ready()));
	// Nothing changed the session, so the connections stay in the pool.
	expect(client.pool.totalCount).toBeGreaterThan(0);
	expect((await client.query('SHOW lock_timeout')).rows).toEqual([{ lock_timeout: '0' }]);
	expect((await admin.query(`SELECT count(*)::int AS n FROM pg_locks WHERE locktype = 'advisory' AND granted`)).rows).toEqual([{ n: 1 }]);
});

it('waits for the server that migrates and lets ordinary calls fail after 5 seconds', async () => {
	await hold();
	const client = connect({}, 1), jobs = createJobQueue(client);
	const ready = jobs.ready(), from = performance.now();
	const early = jobs.enqueue('mail', {}).catch(error => error);
	const pings = [];
	for (let i = 0; i < 20; i++) {
		const at = performance.now();
		await client.query('SELECT 1');
		pings.push(performance.now() - at);
	}
	expect(Math.max(...pings)).toBeLessThan(1000);
	expect(await early).toMatchObject({ code: '55P03', message: 'postgres migrations: advisory lock deadline exceeded' });
	expect(performance.now() - from).toBeGreaterThan(4900);
	expect(performance.now() - from).toBeLessThan(8000);
	expect(jobs.status()).toEqual({ state: 'checking', error: null });
	const late = jobs.enqueue('mail', { n: 1 });
	await new Promise(resolve => setTimeout(resolve, 500));
	await release();
	await ready;
	await late;
	expect(await jobs.claim('mail')).toMatchObject([{ payload: { n: 1 } }]);
});

it('takes the work of another server without doing it again', async () => {
	await hold();
	const jobs = createJobQueue(connect()), ready = jobs.ready();
	// The holder of the lock migrates like another server would.
	for (const { version, checksum, statements } of postgresMigrations({ store: 'jobs' })) {
		if (version === 1) await holder.query('CREATE TABLE svti_schema_migrations (table_name TEXT NOT NULL, store TEXT NOT NULL, version INTEGER NOT NULL, checksum TEXT NOT NULL, applied_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (table_name, version))');
		for (const statement of statements) await holder.query(statement);
		await holder.query('INSERT INTO svti_schema_migrations VALUES ($1, $2, $3, $4)', ['svti_jobs', 'jobs', version, checksum]);
	}
	await ready;
	expect(await recorded()).toBe(postgresMigrations({ store: 'jobs' }).length);
});

it('starts a replay store with one place in the pool after a write gave up', async () => {
	await hold();
	const client = connect({ maxInFlight: 1 }, 1), replay = createReplay(client, { cleanupInterval: 0 }), platform = mockPlatform();
	stores.push(replay);
	const ready = replay.ready();
	expect(await replay.publish(platform, 'room', 'e', 1)).toMatchObject({ outcome: 'storage-rejected', persisted: false, error: { code: '55P03' } });
	// The place is free between two tries, and a try that finds it taken is repeated.
	let lease;
	await expect.poll(async () => { lease = await client.connect().catch(() => null); return lease; }, { interval: 5 }).not.toBeNull();
	await new Promise(resolve => setTimeout(resolve, 600));
	lease.release();
	expect(replay.status()).toEqual({ state: 'checking', error: null });
	await release();
	await ready;
	expect(await replay.publish(platform, 'room', 'e', 2)).toMatchObject({ persisted: true, seq: 1 });
});

it.each([
	['a missing version', "DELETE FROM svti_schema_migrations WHERE version = (SELECT max(version) FROM svti_schema_migrations)", null],
	['a changed catalog', 'DROP INDEX idx_svti_jobs_visibility', 'missing or incompatible index'],
	['a changed checksum', "UPDATE svti_schema_migrations SET checksum = 'x' WHERE version = 1", 'incompatible ledger'],
	['a version of a newer release', "INSERT INTO svti_schema_migrations VALUES ('svti_jobs', 'jobs', 99, 'x')", 'incompatible ledger']
])('decides %s under the lock', async (_, change, message) => {
	await migrate(connect(), { store: 'jobs' });
	await admin.query(change);
	await hold();
	const jobs = createJobQueue(connect());
	let settled = false;
	const ready = jobs.ready().then(() => null, error => error).finally(() => { settled = true; });
	await new Promise(resolve => setTimeout(resolve, 700));
	expect(settled).toBe(false);
	await release();
	const error = await ready;
	if (message) expect(error).toMatchObject({ code: 'PG_SCHEMA_INCOMPATIBLE', message: expect.stringContaining(message) });
	else expect(error).toBeNull();
	expect(jobs.status().state).toBe(message ? 'failed' : 'ready');
});

it('does not take the finished tables of another schema on the search_path', async () => {
	await admin.query('DROP SCHEMA IF EXISTS schema_start_empty CASCADE; CREATE SCHEMA schema_start_empty');
	try {
		await createJobQueue(connect()).enqueue('mail', { of: 'other' });
		const jobs = createJobQueue(connect({ session: `-c search_path=schema_start_empty,${schema}` }));
		await expect(jobs.ready()).rejects.toThrow('conflicting index');
		await expect(jobs.claim('mail')).rejects.toThrow('conflicting index');
		expect(jobs.status().state).toBe('failed');
	} finally { await admin.query('DROP SCHEMA schema_start_empty CASCADE'); }
});

it('does not wait a minute without a current schema', async () => {
	const from = performance.now();
	await expect(createJobQueue(connect({ session: '-c search_path=schema_that_is_missing' })).ready()).rejects.toMatchObject({ code: '55P03' });
	expect(performance.now() - from).toBeLessThan(9000);
});

it('names the lock whenever its limit runs out', async () => {
	await hold();
	const client = connect(), codes = new Set();
	try {
		for (let i = 0; i < 100; i++) await migrate(client, { store: 'jobs', lockTimeoutMs: 20 }).catch(error => codes.add(error.code));
	} finally { await release(); }
	expect([...codes]).toEqual(['55P03']);
}, 30000);

it('is not ready on a read-only server', async () => {
	await migrate(connect(), { store: 'jobs' });
	const jobs = createJobQueue(connect({ session: `-c search_path=${schema} -c default_transaction_read_only=on` }));
	await expect(jobs.ready()).rejects.toMatchObject({ code: '25006' });
});

it.each(['svti_schema_migrations', 'svti_jobs'])('gives up after 5 seconds when another session holds %s', async table => {
	await migrate(connect(), { store: 'jobs' });
	await holder.query(`BEGIN; LOCK TABLE ${table} IN ACCESS EXCLUSIVE MODE`);
	const jobs = createJobQueue(connect()), from = performance.now();
	const results = await Promise.all([jobs.ready(), jobs.enqueue('mail', {})].map(call => call.then(() => null, error => error)));
	expect(results).toMatchObject([{ code: '55P03' }, { code: '55P03' }]);
	expect(performance.now() - from).toBeLessThan(9000);
	await holder.query('ROLLBACK');
	await expect.poll(() => jobs.ready().then(() => jobs.status().state, error => error.code)).toBe('ready');
});

it('ends a recheck after 5 seconds while the start goes on', async () => {
	await hold();
	const client = connect(), jobs = createJobQueue(client), ready = jobs.ready(), from = performance.now();
	await expect(jobs.recheck()).rejects.toMatchObject({ code: '55P03' });
	await expect(postgresReadiness(client, [jobs], { recheck: true })).rejects.toThrow('not ready');
	expect(performance.now() - from).toBeLessThan(13000);
	expect(jobs.status().state).toBe('checking');
	await release();
	await ready;
	expect(await jobs.recheck()).toEqual({ state: 'ready', error: null });
}, 30000);

describe('six servers 10 ms away', () => {
	let proxy;
	beforeEach(async () => {
		const target = new URL(connectionString);
		proxy = createServer({ noDelay: true }, inbound => {
			const outbound = dial({ port: Number(target.port), host: target.hostname, noDelay: true });
			for (const [from, to] of [[inbound, outbound], [outbound, inbound]]) {
				from.on('data', chunk => setTimeout(() => { if (!to.destroyed) to.write(chunk); }, 5));
				from.on('error', () => {});
				from.on('close', () => setTimeout(() => to.destroy(), 5));
			}
		});
		await new Promise(resolve => proxy.listen(0, '127.0.0.1', resolve));
	});
	afterEach(() => new Promise(resolve => { proxy.close(resolve); }));

	it('starts six stores each, on an empty database and on finished tables', async () => {
		for (let round = 0; round < 2; round++) {
			const servers = Array.from({ length: 6 }, () => connect({ port: proxy.address().port }));
			const results = await Promise.allSettled(servers.flatMap(client => start(client)).map(store => store.ready()));
			expect(results.filter(result => result.status === 'rejected')).toEqual([]);
			expect(await recorded()).toBe(versions(factories));
			for (const store of stores.splice(0)) await store.destroy?.();
			await Promise.all(servers.map(client => client.end()));
		}
	}, 90000);
});
