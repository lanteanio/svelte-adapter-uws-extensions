import { afterAll, afterEach, beforeAll, beforeEach, expect, it } from 'vitest';
import { createAlarmStore } from '../../../src/postgres/alarm-store.js';
import { createDeadLetter } from '../../../src/postgres/dead-letter.js';
import { createIdempotencyStore } from '../../../src/postgres/idempotency.js';
import { createPgClient } from '../../../src/postgres/index.js';
import { createJobQueue } from '../../../src/postgres/jobs.js';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';

const connectionString = process.env.INTEGRATION_POSTGRES_URL;
const table = name => 'svti_finished_' + name;
const names = ['keys', 'jobs', 'alarms', 'dead'];
const LIMIT = 3;
const LOCK = 7264013;
let admin, client;

beforeAll(() => { admin = createPgClient({ connectionString, autoShutdown: false }); });
beforeEach(() => { client = createPgClient({ connectionString, autoShutdown: false, maxInFlight: LIMIT, options: { max: LIMIT + 2 } }); });
afterEach(() => client.end());
afterAll(async () => {
	try {
		for (const name of names) {
			const { rows } = await admin.query('SELECT tablename FROM pg_tables WHERE tablename LIKE $1', [table(name) + '%']);
			for (const { tablename } of rows) await admin.query(`DROP TABLE IF EXISTS ${tablename} CASCADE`);
		}
		await forgetFixtureMigrations(admin, names.map(table));
	} finally { await admin.end(); }
});

/** Runs `work` while other queries hold every operation the client allows. */
async function whileFull(work) {
	const holder = await admin.connect();
	await holder.query('SELECT pg_advisory_lock($1)', [LOCK]);
	const held = Array.from({ length: LIMIT }, () => client.query('SELECT pg_advisory_xact_lock_shared($1)', [LOCK]));
	try {
		await expect(client.query('SELECT 1')).rejects.toMatchObject({ code: 'PG_CAPACITY_EXCEEDED' });
		return await work();
	} finally {
		await holder.query('SELECT pg_advisory_unlock($1)', [LOCK]);
		holder.release();
		await Promise.all(held);
	}
}

it('stores the result of an idempotent call whose work is done', async () => {
	const store = createIdempotencyStore(client, { table: table('keys'), cleanupInterval: 0 });
	try {
		await store.clear();
		const paid = await store.acquire('pay', 60), passing = await store.acquire('pass', 0), failed = await store.acquire('fail', 60);
		await whileFull(async () => {
			await paid.commit({ receipt: 1 });
			await passing.commit({ receipt: 2 });
			await failed.abort();
			await expect(store.acquire('new', 60)).rejects.toMatchObject({ code: 'PG_CAPACITY_EXCEEDED' });
		});
		expect(await store.acquire('pay', 60)).toMatchObject({ acquired: false, result: { receipt: 1 } });
		expect((await store.acquire('pass', 60)).acquired).toBe(true);
		expect((await store.acquire('fail', 60)).acquired).toBe(true);
	} finally { store.destroy(); }
});

it('takes the outcome of a claimed job and the time it asks for', async () => {
	const jobs = createJobQueue(client, { table: table('jobs') });
	await jobs.clear();
	for (let i = 0; i < 3; i++) await jobs.enqueue('mail', { i });
	const claimed = await jobs.claim('mail', { batchSize: 3 });
	await whileFull(async () => {
		expect(await jobs.extend(claimed[0], 60000)).toBe(1);
		expect(await jobs.complete(claimed.slice(0, 2))).toBe(2);
		expect(await jobs.fail(claimed[2])).toBe(1);
		await expect(jobs.enqueue('mail', {})).rejects.toMatchObject({ code: 'PG_CAPACITY_EXCEEDED' });
	});
	expect(await jobs.claim('mail', { batchSize: 3 })).toMatchObject([{ payload: { i: 2 }, attempts: 2 }]);
});

it('takes the outcome of an alarm whose handler has run', async () => {
	const alarms = createAlarmStore(client, { table: table('alarms') });
	await alarms.clear();
	const claimed = {};
	for (const topic of ['done', 'broken']) {
		const generation = claimed[topic] = await alarms.nextGeneration(topic);
		await alarms.set(topic, 1, null, generation);
		expect(await alarms.claim(topic, generation)).toEqual({ attempt: 1 });
	}
	await whileFull(async () => {
		expect(await alarms.complete('done', claimed.done, 1)).toBe(true);
		expect(await alarms.fail('broken', claimed.broken, 1, { failedAt: 5, errorClass: 'handler' })).toBe(true);
	});
	expect((await alarms.executions()).items).toMatchObject([{ topic: 'broken', status: 'failed' }]);
});

it('keeps an event that could not be delivered', async () => {
	const dead = createDeadLetter(client, { table: table('dead'), cleanupInterval: 0 });
	try {
		await dead.clear();
		const id = await whileFull(() => dead.add({ webhookId: 'shop', topic: 'orders', event: 'paid', data: { n: 1 }, attempts: 5, error: 'gone' }));
		expect(await dead.get(id)).toMatchObject({ webhookId: 'shop', data: { n: 1 } });
	} finally { dead.destroy?.(); }
});
