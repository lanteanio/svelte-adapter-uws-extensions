/**
 * Runs the rollback statements of MIGRATION.md against real tables. The job, replay, task and
 * idempotency statements of 0.5.11 and the schema versions of 0.6.0-next.66 come from fixtures.
 * A new schema version that the older release cannot live with fails here until the guide undoes it.
 */
import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { createPgClient, migrate, postgresMigrations, postgresReadiness, validateSchema } from '../../../src/postgres/index.js';
import { createAlarmStore } from '../../../src/postgres/alarm-store.js';
import { createIdempotencyStore } from '../../../src/postgres/idempotency.js';
import { createJobQueue } from '../../../src/postgres/jobs.js';
import { createReplay } from '../../../src/postgres/replay.js';
import { createTaskRunner } from '../../../src/postgres/tasks.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../../src/shared/runtime.js';
import { mockPlatform } from '../../helpers/mock-platform.js';

const read = path => readFileSync(new URL(path, import.meta.url), 'utf8').replaceAll('\r\n', '\n');
const old = JSON.parse(read('../fixtures/statements-0.5.11.json'));
const next66 = JSON.parse(read('../fixtures/schema-0.6.0-next.66.json')).checksums;
const stated = JSON.parse(read('../../../docs/postgres-schema.v1.json')).stores.map(entry => entry.store ?? entry.subpath.split('/')[1]);

// While limits.known is set, the stores know only the versions of that release.
// The setup file has loaded the stores already, so they are loaded again to see the mock.
const limits = vi.hoisted(() => { vi.resetModules(); return { known: null }; });
vi.mock('../../../src/postgres/_schema.js', async original => {
	const real = await original();
	return { ...real, schemaFor(options) {
		const schema = real.schemaFor(options);
		if (!limits.known) return schema;
		const count = limits.known[schema.store].length;
		return { ...schema, versions: schema.versions.slice(0, count), tables: schema.checkpoints[count],
			checkpoints: Object.fromEntries(Object.entries(schema.checkpoints).filter(([version]) => version <= count)) };
	} };
});

const schema = 'migration_rollback';
let admin, client;
const stores = [];
const keep = store => { stores.push(store); return store; };
const connect = options => createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false, options });
const count = async table => (await client.query(`SELECT count(*)::int AS n FROM ${table}`)).rows[0].n;

beforeEach(async () => {
	admin = connect();
	await admin.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
	await admin.query(`CREATE SCHEMA ${schema}`);
	client = connect({ options: `-c search_path=${schema}` });
});
afterEach(async () => {
	limits.known = null;
	resetRuntimeEnv();
	for (const store of stores.splice(0)) store.destroy?.();
	await client.end();
	await admin.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
	await admin.end();
});

function statements(heading) {
	const section = read('../../../MIGRATION.md').split(`\n### ${heading}\n`)[1].split('\n## ')[0].split('\n### ')[0];
	return [...section.matchAll(/^ *```sql\n([\s\S]+?)\n *```/gm)].map(match => match[1]);
}
async function run(sql) {
	const connection = await client.connect();
	try { await connection.query(sql); } finally { connection.release(true); }
}

it('was written for these schema versions', () => {
	// A changed number means: read both rollback sections of MIGRATION.md again, decide what an
	// older release cannot live with and add the statements. Only then change the number here.
	expect(Object.fromEntries(stated.map(store => [store, postgresMigrations({ store }).length]))).toEqual({
		replay: 6, idempotency: 2, jobs: 5, tasks: 10, 'dead-letter': 8, 'alarm-store': 7,
		'forget-jobs': 2, 'forget-cluster': 3, 'aggregate-generations': 2
	});
});

it('lets the 0.5 workers continue and takes their tables back on the next upgrade', async () => {
	const platform = mockPlatform();
	const jobs = createJobQueue(client);
	const finite = createJobQueue(client, { maxAttempts: 1 });
	const replay = keep(createReplay(client, { cleanupInterval: 0 }));
	const runner = keep(createTaskRunner(client, { dispatchInterval: 0, recoveryInterval: 0, cleanupInterval: 0 }));
	const idempotency = keep(createIdempotencyStore(client, { cleanupInterval: 0 }));
	await postgresReadiness(client, [jobs, replay, runner, idempotency]);

	const givenUp = await finite.enqueue('mail', 'given up');
	await finite.fail(await finite.claim('mail'));
	const held = await jobs.enqueue('mail', 'held');
	await jobs.claim('mail', { visibilityTimeoutMs: 3600000 });
	const released = await jobs.enqueue('mail', 'released');
	await jobs.fail(await jobs.claim('mail'));
	const waiting = await jobs.enqueue('mail', 'waiting');
	await replay.publish(platform, 'room', 'msg', 'from 0.6');
	await replay.currentEpoch('lobby');
	const task = await runner.enqueue('report', { input: 1 });
	await (await idempotency.acquire('order')).commit('paid');

	const copied = await finite.enqueue('retry', 'given up and copied back');
	await finite.fail(await finite.claim('retry'));
	const limited = await createJobQueue(client, { maxAttempts: 3 }).enqueue('retry', 'limited');

	const claim = (limit, queue = 'mail') => client.query(old.jobs.claim, [queue, limit, '30000']);
	await expect(claim(10)).rejects.toMatchObject({ code: '23514' });
	const [rollBack, copyBack, limitAgain] = statements('PostgreSQL: back to 0.5');
	await run(rollBack);
	for (const sql of old.start) await client.query(sql);

	expect((await claim(10)).rows.map(row => [row.id, row.payload])).toEqual([[released, 'released'], [waiting, 'waiting']]);
	const left = await client.query('SELECT svti_jobs_id AS id FROM svti_jobs UNION ALL SELECT svti_jobs_id FROM svti_jobs_exhausted ORDER BY id');
	expect(left.rows.map(row => row.id)).toEqual([givenUp, held, released, waiting, copied, limited]);
	for (const id of [givenUp, copied]) await run(copyBack.replaceAll('= 42', '= ' + id));
	expect((await claim(10)).rows.map(row => row.id)).toEqual([givenUp]);
	await client.query(old.jobs.complete, [[givenUp]]);
	await client.query(old.jobs.extend, [[released], '1000']);
	await client.query(old.jobs.fail, [[released]]);
	await client.query(old.jobs.complete, [[waiting]]);
	for (let i = 0; i < 10; i++) {
		expect((await claim(10, 'retry')).rows.map(row => row.id)).toEqual([copied, limited]);
		await client.query(old.jobs.fail, [[copied, limited]]);
	}
	const fresh = (await client.query(old.jobs.enqueue, ['mail', '"from 0.5"', null])).rows[0].id;

	// 0.5 does not stamp the use of a topic, and it stayed for two days.
	await client.query("UPDATE svti_replay_seq SET last_used_at = now() - interval '2 days'");
	for (const topic of ['room', 'lobby']) await client.query(old.replay.publish, [topic, 'msg', '"from 0.5"']);
	await client.query("UPDATE svti_replay_seq SET vacant_until = vacant_until - interval '2 days'");
	await client.query(old.replay.trim, ['room', 1]);

	const [picked] = (await client.query(old.tasks.claim, [10, 60])).rows;
	expect(picked).toMatchObject({ id: task, name: 'report', input: 1 });
	expect((await client.query(old.tasks.commit, [task, picked.fence, '"done"'])).rowCount).toBe(1);
	const direct = randomUUID(), queued = randomUUID(), fence = randomUUID();
	await client.query(old.tasks.insert, [direct, 'report', '2', null, null, fence, 60]);
	await client.query(old.tasks.commit, [direct, fence, '"done"']);
	await client.query(old.tasks.enqueue, [queued, 'report', '3', null, null]);

	expect((await client.query(old.idempotency.acquire, ['order', 60])).rowCount).toBe(0);
	expect((await client.query(old.idempotency.acquire, ['refund', 60])).rowCount).toBe(1);
	await client.query(old.idempotency.commit, ['refund', '"sent"', 3600]);

	const timers = [];
	setRuntimeEnv({ timers: { set(cb) { timers.push(cb); return cb; }, clear() {} } });
	const replayAgain = keep(createReplay(client, { ttlSeconds: 3600, cleanupInterval: 1000 }));
	const sweep = timers[0];
	resetRuntimeEnv();
	const jobsAgain = createJobQueue(client);
	const runnerAgain = keep(createTaskRunner(client, { dispatchInterval: 20, recoveryInterval: 0, cleanupInterval: 0 }));
	const idempotencyAgain = keep(createIdempotencyStore(client, { cleanupInterval: 0 }));
	await postgresReadiness(client, [jobsAgain, replayAgain, runnerAgain, idempotencyAgain]);
	for (const store of ['jobs', 'replay', 'tasks', 'idempotency']) await validateSchema(client, { store });

	expect((await jobsAgain.claim('mail', { batchSize: 10 })).map(job => job.id)).toEqual([released, fresh]);
	const retried = await jobsAgain.claim('retry', { batchSize: 10 });
	expect(retried.map(job => job.id)).toEqual([copied, limited]);
	await jobsAgain.fail(retried);
	await run(limitAgain);
	expect((await client.query("SELECT max_attempts - attempts AS further FROM svti_jobs WHERE queue = 'retry'")).rows).toEqual([{ further: 10 }, { further: 10 }]);
	expect(await jobsAgain.claim('retry', { batchSize: 10 })).toHaveLength(2);
	// The sweep must not take topics that 0.5 published to for idle or vacant ones.
	await sweep();
	expect((await replayAgain.since('room', 0)).map(event => event.data)).toEqual(['from 0.5']);
	expect(await replayAgain.publish(platform, 'room', 'msg', 'again')).toMatchObject({ persisted: true, seq: 3 });
	expect(await replayAgain.publish(platform, 'lobby', 'msg', 'again')).toMatchObject({ persisted: true, seq: 2 });
	expect((await client.query("SELECT to_regclass('idx_svti_replay_topic_seq') AS leftover")).rows[0].leftover).toBeNull();
	runnerAgain.register('report', async ({ input }) => input * 2);
	expect(await runnerAgain.await(queued)).toBe(6);
	expect(await runnerAgain.await(direct)).toBe('done');
	expect(await idempotencyAgain.acquire('order')).toMatchObject({ acquired: false, result: 'paid' });
	expect(await idempotencyAgain.acquire('refund')).toMatchObject({ acquired: false, result: 'sent' });
});

it('lets the stores of 0.6.0-next.66 start again and takes their tables back on the next upgrade', async () => {
	for (const store of Object.keys(next66)) await migrate(client, { store });
	const runner = keep(createTaskRunner(client, { dispatchInterval: 0, recoveryInterval: 0, cleanupInterval: 0 }));
	const alarms = createAlarmStore(client);
	const task = await runner.enqueue('report', { input: 1 });
	const generation = await alarms.nextGeneration('room');
	await alarms.set('room', 1, null, generation);

	const newer = Object.keys(next66).filter(store => postgresMigrations({ store }).length > next66[store].length);
	expect(newer.sort()).toEqual(['alarm-store', 'replay', 'tasks']);
	limits.known = next66;
	for (const store of newer) {
		await expect(migrate(client, { store })).rejects.toThrow('incompatible ledger');
		await expect(validateSchema(client, { store })).rejects.toThrow('incompatible ledger');
	}
	await run(statements('PostgreSQL: back to 0.6.0-next.66')[0]);
	for (const store of Object.keys(next66)) {
		await migrate(client, { store });
		await validateSchema(client, { store });
		const ledger = await client.query('SELECT checksum FROM svti_schema_migrations WHERE store = $1 ORDER BY version', [store]);
		expect(ledger.rows.map(row => row.checksum), store).toEqual(next66[store]);
	}
	expect([await count('svti_tasks'), await count('svti_alarms')]).toEqual([1, 1]);

	limits.known = null;
	// With autoMigrate: false only these stores need migrate() first.
	for (const store of Object.keys(next66)) {
		const started = validateSchema(client, { store });
		if (newer.includes(store)) await expect(started).rejects.toThrow('incomplete ledger');
		else await started;
	}
	const runnerAgain = keep(createTaskRunner(client, { dispatchInterval: 20, recoveryInterval: 0, cleanupInterval: 0 }));
	const alarmsAgain = createAlarmStore(client);
	await postgresReadiness(client, [runnerAgain, alarmsAgain]);
	for (const store of Object.keys(next66)) {
		await migrate(client, { store });
		await validateSchema(client, { store });
	}
	runnerAgain.register('report', async ({ input }) => input * 2);
	expect(await runnerAgain.await(task)).toBe(2);
	expect(await alarmsAgain.due(1)).toEqual([{ topic: 'room', at: 1, meta: null, generation }]);
	expect(await alarmsAgain.claim('room', generation)).toMatchObject({ attempt: 1 });
});

it('takes an app without the task runner back to 0.6.0-next.66 without the statement for its table', async () => {
	await migrate(client, { store: 'alarm-store' });
	const [sql] = statements('PostgreSQL: back to 0.6.0-next.66');
	await expect(run(sql)).rejects.toMatchObject({ code: '42P01' });
	await run(sql.replace(/^ALTER TABLE svti_tasks .*\n/m, ''));
	limits.known = next66;
	await validateSchema(client, { store: 'alarm-store' });
});
