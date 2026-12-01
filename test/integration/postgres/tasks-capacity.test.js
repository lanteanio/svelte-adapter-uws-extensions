import { afterAll, afterEach, beforeAll, beforeEach, expect, it } from 'vitest';
import { createPgClient, migrate, postgresMigrations } from '../../../src/postgres/index.js';
import { createTaskRunner, TaskEnqueueCapacityError } from '../../../src/postgres/tasks.js';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';

const table = 'capacity_tasks';
const quiet = { table, dispatchInterval: 0, recoveryInterval: 0, cleanupInterval: 0 };
const clients = [], runners = [];
function runner(index, options) {
	const service = createTaskRunner(clients[index], { ...quiet, ...options });
	runners.push(service);
	return service;
}
async function clear() {
	await clients[0].query(`DROP TABLE IF EXISTS ${table}, ${table}_receipts, ${table}_pending`);
	await forgetFixtureMigrations(clients[0], [table]);
}
beforeAll(() => {
	for (let i = 0; i < 2; i++) clients.push(createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false }));
});
beforeEach(clear);
afterEach(() => { while (runners.length) runners.pop().destroy(); });
afterAll(async () => { await clear(); await Promise.all(clients.map(client => client.end())); });

it('atomically admits two submissions over independent pools and preserves receipts at capacity', async () => {
	const events = [];
	const options = { maxPending: 2, onStateChange: event => events.push(event) };
	const a = runner(0, options), b = runner(1, options);
	await Promise.all([a.ready(), b.ready()]);
	const first = { tenantId: null, idempotencyKey: 'one', input: 'a' };
	const receipt = await a.enqueueOnce('work', first);
	const result = await Promise.allSettled([a.enqueue('work', { input: 2 }), b.enqueueOnce('work', { ...first, idempotencyKey: 'two' })]);
	expect(result.filter(item => item.status === 'fulfilled')).toHaveLength(1);
	const refusal = result.find(item => item.status === 'rejected').reason;
	expect(refusal).toBeInstanceOf(TaskEnqueueCapacityError);
	expect(refusal).toMatchObject({ code: 'TASK_ENQUEUE_CAPACITY', limit: 'maxPending' });
	expect(await b.enqueueOnce('work', first)).toEqual(receipt);
	await expect(b.enqueueOnce('work', { ...first, input: 'different' })).rejects.toMatchObject({ code: 'TASK_ENQUEUE_CONFLICT' });
	await expect(a.enqueueOnce('work', { ...first, idempotencyKey: 'unaccepted' })).rejects.toMatchObject({ limit: 'maxPending' });
	expect(await a.lookupEnqueueReceipt('work', { tenantId: null, idempotencyKey: 'unaccepted' })).toBe(null);
	expect(events).toHaveLength(2);
	expect(await b.counts()).toMatchObject({ pending: 2, total: 2 });
	expect(await b.list()).toHaveLength(2);
});

it('bounds exact UTF-8 bytes and trusted scopes across changing users and tenants', async () => {
	let identity = { tenantId: 'north', userId: 'u' };
	const a = runner(0, { maxPendingPerTenant: 2, maxPendingPerUser: 1, maxPendingBytes: 11, forgetIdentity: () => identity });
	await a.enqueue('work', { input: '\u00e9' });
	await expect(a.enqueue('work', { input: 0 })).rejects.toMatchObject({ limit: 'maxPendingPerUser' });
	identity = { tenantId: 'north', userId: 'v' };
	await a.enqueue('work', { input: 0 });
	identity = { tenantId: 'north', userId: 'w' };
	await expect(a.enqueue('work', { input: 0 })).rejects.toMatchObject({ limit: 'maxPendingPerTenant' });
	identity = { tenantId: null, userId: 'u' };
	await a.enqueue('work', { input: '\u{1f331}' });
	const stats = await a.pendingStats();
	expect(stats).toMatchObject({ pending: 3, inputBytes: 11 });
	expect(stats.oldestAgeSeconds).toBeGreaterThanOrEqual(0);
	identity = { tenantId: 'south', userId: 'u' };
	await expect(a.enqueue('work', { input: 0 })).rejects.toMatchObject({ limit: 'maxPendingBytes' });
	await a.purgeUser('north', 'u');
	expect(await a.pendingStats()).toMatchObject({ pending: 2, inputBytes: 7 });
	await a.enqueue('work', { input: '\u00e9' });
	await clients[0].query(`TRUNCATE ${table}`);
	expect(await a.pendingStats()).toEqual({ pending: 0, inputBytes: 0, oldestAgeSeconds: 0 });
	const rows = await clients[0].query(`SELECT scope FROM ${table}_pending`);
	expect(rows.rows).toEqual([{ scope: 'g' }]);
});

it.each([
	['maxPendingBytes', 4], ['maxPendingPerTenant', 1], ['maxPendingPerUser', 1]
])('reserves the final slot across different pools for %s', async (limit, value) => {
	const options = { [limit]: value, forgetIdentity: () => ({ tenantId: 'east', userId: 'one' }) };
	const a = runner(0, options), b = runner(1, options);
	await Promise.all([a.ready(), b.ready()]);
	const outcomes = await Promise.allSettled([a.enqueue('work'), b.enqueueOnce('work', { tenantId: 'east', idempotencyKey: 'one' })]);
	expect(outcomes.filter(item => item.status === 'fulfilled')).toHaveLength(1);
	expect(outcomes.find(item => item.status === 'rejected').reason).toMatchObject({ code: 'TASK_ENQUEUE_CAPACITY', limit });
	expect(await a.pendingStats()).toMatchObject({ pending: 1, inputBytes: 4 });
});

it('places all unstamped work in one tenant bucket and keeps older inputs charged through migration', async () => {
	const client = clients[0];
	for (const version of postgresMigrations({ store: 'tasks', table }).slice(0, 5)) {
		for (const statement of version.statements) await client.query(statement);
	}
	await client.query(`INSERT INTO ${table}(svti_tasks_id,name,input,status,fence,fence_expires_at,attempts)
		VALUES (gen_random_uuid(),'old','{"a":1}','pending',gen_random_uuid(),now(),0)`);
	await migrate(client, { store: 'tasks', table });
	const r = runner(1, { maxPendingPerTenant: 1, maxPendingPerUser: 1, maxPendingBytes: 10 });
	expect(await r.pendingStats()).toMatchObject({ pending: 1, inputBytes: 8 });
	await expect(r.enqueue('work', { input: 0 })).rejects.toMatchObject({ limit: 'maxPendingPerTenant' });
	const scoped = runner(0, { maxPendingPerTenant: 1, maxPendingPerUser: 1, maxPendingBytes: 10, forgetIdentity: () => ({ tenantId: null, userId: 'u' }) });
	await scoped.enqueue('work', { input: 1 });
	expect(await scoped.pendingStats()).toMatchObject({ pending: 2, inputBytes: 9 });
	await client.query(`DELETE FROM ${table}`);
	expect(await r.pendingStats()).toEqual({ pending: 0, inputBytes: 0, oldestAgeSeconds: 0 });
});

it('upgrades populated version 6 counters without changing their balances', async () => {
	const client = clients[0];
	for (const version of postgresMigrations({ store: 'tasks', table }).slice(0, 6)) {
		for (const statement of version.statements) await client.query(statement);
	}
	await client.query(`INSERT INTO ${table}(svti_tasks_id,name,input,status,fence,fence_expires_at,attempts,pending_input_bytes)
		VALUES (gen_random_uuid(),'old','"old"','pending',gen_random_uuid(),now(),0,5)`);
	const before = await client.query(`SELECT * FROM ${table}_pending ORDER BY scope`);
	await migrate(client, { store: 'tasks', table });
	expect((await client.query(`SELECT * FROM ${table}_pending ORDER BY scope`)).rows).toEqual(before.rows);
	const producer = runner(1, { maxPendingBytes: 5 });
	await expect(producer.enqueue('old', { input: 0 })).rejects.toMatchObject({ limit: 'maxPendingBytes' });
	await client.query(`UPDATE ${table} SET status='running' WHERE name='old'`);
	await producer.enqueue('new', { input: 'new' });
	expect(await producer.pendingStats()).toMatchObject({ pending: 1, inputBytes: 5 });
});

it('rolls back claim debits and clears them when a transaction truncates then adds new work', async () => {
	const producer = runner(0, { maxPending: 1, maxPendingBytes: 5, forgetIdentity: () => ({ tenantId: 't', userId: 'u' }) });
	await producer.enqueue('old', { input: 'old' });
	const session = await clients[1].connect();
	try {
		await session.query('BEGIN');
		await session.query(`UPDATE ${table} SET status='running'`);
		await expect(producer.enqueue('blocked', { input: 0 })).rejects.toMatchObject({ limit: 'maxPending' });
		await session.query('ROLLBACK');
		expect(await producer.pendingStats()).toMatchObject({ pending: 1, inputBytes: 5 });

		await session.query('BEGIN');
		await session.query(`UPDATE ${table} SET status='running'`);
		await session.query(`TRUNCATE ${table}`);
		await session.query(`INSERT INTO ${table}(svti_tasks_id,name,input,status,fence,fence_expires_at,attempts,pending_input_bytes)
			VALUES (gen_random_uuid(),'after','0','pending',gen_random_uuid(),now(),0,1)`);
		await session.query('COMMIT');
		expect(await producer.pendingStats()).toMatchObject({ pending: 1, inputBytes: 1 });
		expect((await clients[0].query(`SELECT scope FROM ${table}_pending ORDER BY scope`)).rows).toEqual([{ scope: 'g' }, { scope: 't' }]);
	} finally { session.release(true); }
});

it('frees capacity on claim while slow and failing handlers retain terminal rows with cleanup disabled', async () => {
	let release, started;
	const hold = new Promise(resolve => { release = resolve; });
	const running = new Promise(resolve => { started = resolve; });
	const events = [], ran = [];
	const producer = runner(0, { maxPending: 1, onStateChange: event => events.push(event) });
	const slow = await producer.enqueue('slow', { input: 'accepted' });
	await expect(producer.enqueue('slow', { input: 'refused' })).rejects.toMatchObject({ limit: 'maxPending' });
	const worker = runner(1, { maxPending: 1, dispatchInterval: 20 });
	worker.register('slow', async ({ input }) => { ran.push(input); started(); await hold; return true; });
	worker.register('failing', async ({ input }) => { ran.push(input); throw new Error('test failure'); });
	try {
		await running;
		expect(await producer.pendingStats()).toMatchObject({ pending: 0, inputBytes: 0 });
		const failure = await producer.enqueue('failing', { input: 'admitted' });
		await expect(worker.await(failure, { timeout: 5000, pollInterval: 10 })).rejects.toThrow('test failure');
		await producer.enqueue('waiting', { input: null });
		await expect(producer.enqueue('waiting')).rejects.toMatchObject({ limit: 'maxPending' });
	} finally { release(); }
	await worker.await(slow, { timeout: 5000, pollInterval: 10 });
	expect(ran).toContain('admitted');
	expect(ran).not.toContain('refused');
	expect(events.map(event => event.name)).toEqual(['slow','failing','waiting']);
	expect(await producer.counts()).toMatchObject({ pending: 1, failed: 1, committed: 1, total: 3 });
});
