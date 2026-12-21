import { randomUUID } from 'node:crypto';
import pg from 'pg';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { createPgClient, migrate, postgresMigrations } from '../../../src/postgres/index.js';
import { createTaskRunner, TaskEnqueueCapacityError } from '../../../src/postgres/tasks.js';

const schema = 'admission_' + randomUUID().replaceAll('-', '').slice(0, 12);
const table = 'admission_tasks';
const admit = table + '_admit';
const identity = { tenantId: 'east', userId: 'one' };
const clients = [], runners = [];
let owner;

function connect(settings = '') {
	const pg = createPgClient({
		connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false,
		// The default client limit would reject half the 200 concurrent calls.
		maxInFlight: 256, options: { options: `-c search_path=${schema} ${settings}` }
	});
	clients.push(pg);
	return pg;
}

function runner(pg, options = {}) {
	const r = createTaskRunner(pg, { table, autoMigrate: false, dispatchInterval: 0, recoveryInterval: 0, cleanupInterval: 0, ...options });
	runners.push(r);
	return r;
}

beforeEach(async () => {
	owner = connect();
	await owner.query(`CREATE SCHEMA ${schema}`);
	await migrate(owner, { store: 'tasks', table });
});

afterEach(async () => {
	vi.restoreAllMocks();
	while (runners.length) runners.pop().destroy();
	try { await owner.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`); }
	finally { await Promise.all(clients.splice(0).map(pg => pg.end())); }
});

it.each([
	['unbounded', { maxPending: Infinity, maxPendingBytes: Infinity }],
	['stamped', { maxPending: 2, forgetIdentity: () => identity }]
])('uses one query per %s enqueue, receipt, duplicate and conflict at read committed', async (_, options) => {
	expect((await owner.query('SHOW transaction_isolation')).rows[0].transaction_isolation).toBe('read committed');
	const events = [];
	const r = runner(owner, { ...options, onStateChange: event => events.push(event.taskId) });
	await r.ready();
	// Observe SQL on the actual driver checkouts, including BEGIN and COMMIT.
	const submit = vi.spyOn(pg.Query.prototype, 'submit');
	function expectOneQuery(scope) {
		const statements = submit.mock.contexts;
		expect(statements).toEqual([expect.objectContaining({
			name: 'tasks_admit_' + table, text: expect.stringContaining('SELECT * FROM ' + admit + '(')
		})]);
		expect(statements[0].values[0]).toBe(scope);
		submit.mockClear();
	}
	const submission = { tenantId: 'east', idempotencyKey: 'key', input: 'original' };
	const scope = JSON.stringify(['east', 'send', 'key']);
	const id = await r.enqueue('send', { input: 'plain' });
	expectOneQuery(null);
	const receipt = await r.enqueueOnce('send', submission);
	expectOneQuery(scope);
	expect(await r.enqueueOnce('send', submission)).toEqual(receipt);
	expectOneQuery(scope);
	await expect(r.enqueueOnce('send', { ...submission, input: 'different' })).rejects.toMatchObject({ code: 'TASK_ENQUEUE_CONFLICT' });
	expectOneQuery(scope);
	if (options.maxPending === 2) {
		await expect(r.enqueue('send')).rejects.toMatchObject({ limit: 'maxPending' });
		expectOneQuery(null);
		await expect(r.enqueueOnce('send', { ...submission, idempotencyKey: 'new' })).rejects.toMatchObject({ limit: 'maxPending' });
		expectOneQuery(JSON.stringify(['east', 'send', 'new']));
	}
	expect(events).toEqual([id, receipt.taskId]);
	expect(await r.counts()).toMatchObject({ pending: 2, total: 2 });
});

function accepted(outcomes, limit) {
	for (const { status, reason } of outcomes) {
		if (status === 'rejected') {
			expect(reason).toBeInstanceOf(TaskEnqueueCapacityError);
			expect(reason).toMatchObject({ code: 'TASK_ENQUEUE_CAPACITY', limit });
		}
	}
	return outcomes.filter(item => item.status === 'fulfilled').map(item => item.value);
}

it.each([
	['maxPending', { maxPending: 1, maxPendingPerTenant: 1, maxPendingPerUser: 1, maxPendingBytes: 4 }],
	['maxPendingPerTenant', { maxPendingPerTenant: 1, maxPendingPerUser: 1, maxPendingBytes: 4 }],
	['maxPendingPerUser', { maxPendingPerUser: 1, maxPendingBytes: 4 }],
	['maxPendingBytes', { maxPendingBytes: 4 }]
])('admits one of 40 producers and reports %s first across pools', async (limit, limits) => {
	const options = { ...limits, forgetIdentity: () => identity };
	const a = runner(owner, options), b = runner(connect(), options);
	await Promise.all([a.ready(), b.ready()]);
	// Both scopes start without a counter row. The JSON string costs four UTF-8 bytes.
	const input = '\u00e9';
	const outcomes = await Promise.allSettled(Array.from({ length: 40 }, (_, i) => i % 2
		? a.enqueue('send', { input })
		: b.enqueueOnce('send', { tenantId: 'east', idempotencyKey: String(i), input })));
	const winners = accepted(outcomes, limit);
	expect(winners).toHaveLength(1);
	expect(await a.pendingStats()).toMatchObject({ pending: 1, inputBytes: 4 });
	expect(await b.counts()).toMatchObject({ pending: 1, total: 1 });
	const { rows } = await owner.query(`SELECT svti_tasks_id FROM ${table}_receipts`);
	expect(rows).toEqual(winners[0].taskId ? [{ svti_tasks_id: winners[0].taskId }] : []);
});

it.each([[Infinity, 200], [50, 50]])('admits 200 parallel enqueues up to maxPending %s under a repeatable read default', async (maxPending, expected) => {
	const strict = connect('-c default_transaction_isolation=repeatable\\ read');
	expect((await strict.query('SHOW transaction_isolation')).rows[0].transaction_isolation).toBe('repeatable read');
	const r = runner(strict, { maxPending });
	await r.ready();
	const outcomes = await Promise.allSettled(Array.from({ length: 200 }, (_, input) => r.enqueue('send', { input })));
	const ids = accepted(outcomes, 'maxPending');
	expect(ids).toHaveLength(expected);
	expect(new Set(ids).size).toBe(expected);
	expect(await r.pendingStats()).toMatchObject({ pending: expected });
	const { rows } = await owner.query(`SELECT svti_tasks_id FROM ${table}`);
	expect(rows.map(row => row.svti_tasks_id).sort()).toEqual(ids.sort());
});

it.each([['read committed', ''], ['repeatable read', '-c default_transaction_isolation=repeatable\\ read']])('reports a value jsonb refuses before conflicts and limits at %s, and keeps the breaker healthy', async (_, settings) => {
	const breaker = createCircuitBreaker({ failureThreshold: 1 });
	const service = runner(connect(settings), { maxPending: 1, breaker });
	const options = { tenantId: 'west', idempotencyKey: 'key' };
	const invalid = { input: JSON.rawJSON('1e200000') };
	await service.enqueueOnce('send', options);
	await expect(service.enqueue('send', invalid)).rejects.toMatchObject({ code: '22003' });
	for (const idempotencyKey of ['key', 'new']) {
		await expect(service.enqueueOnce('send', { ...options, ...invalid, idempotencyKey })).rejects.toMatchObject({ code: '22003' });
	}
	expect(breaker.state).toBe('healthy');
	expect(await service.counts()).toMatchObject({ total: 1 });
	breaker.destroy();
});

it('refuses the receipt of another user, and charges the bytes the caller sent', async () => {
	const submission = { tenantId: 'east', idempotencyKey: 'key', input: '\0' };
	const one = runner(owner, { forgetIdentity: () => identity });
	const two = runner(owner, { forgetIdentity: () => ({ ...identity, userId: 'two' }) });
	await one.enqueueOnce('send', submission);
	await expect(two.enqueueOnce('send', submission)).rejects.toMatchObject({ code: 'TASK_ENQUEUE_CONFLICT' });
	expect(await one.pendingStats()).toMatchObject({ pending: 1, inputBytes: Buffer.byteLength(JSON.stringify('\0')) });
});

it('refuses new tasks and receipts when the global counter is missing', async () => {
	const r = runner(owner);
	await r.ready();
	await owner.query(`DELETE FROM ${table}_pending WHERE scope = 'g'`);
	const message = 'postgres tasks: pending capacity accounting is missing';
	await expect(r.enqueue('send')).rejects.toThrow(message);
	const submission = { tenantId: null, idempotencyKey: 'key' };
	await expect(r.enqueueOnce('send', submission)).rejects.toMatchObject({ code: 'TASK_ENQUEUE_OUTCOME_UNKNOWN', cause: { message } });
	expect(await r.lookupEnqueueReceipt('send', submission)).toBeNull();
	expect(await r.counts()).toMatchObject({ total: 0 });
});

it('replaces the functions of version 10 while a producer transaction is open', async () => {
	const statements = postgresMigrations({ store: 'tasks', table })[9].statements.filter(sql => sql.startsWith('DO '));
	expect(statements).toHaveLength(2);
	const producer = await owner.connect(), migration = await owner.connect();
	try {
		await producer.query('BEGIN');
		await producer.query(`SELECT * FROM ${table}_pending`);
		await producer.query(`UPDATE ${table} SET updated_at = now()`);
		await migration.query('SET lock_timeout = 500');
		for (const sql of statements) await migration.query(sql);
	} finally {
		await producer.query('ROLLBACK');
		producer.release();
		migration.release(true);
	}
	await runner(owner).ready();
});

it('rejects a missing admission function on ready even with a complete migration ledger', async () => {
	await owner.query(`DROP FUNCTION IF EXISTS ${admit}`);
	await expect(runner(owner).ready()).rejects.toThrow('missing or incompatible function ' + admit);
});

it.each(['STABLE', 'RESET search_path'])('rejects an incompatible admission function on ready after ALTER FUNCTION %s', async change => {
	await owner.query(`ALTER FUNCTION ${admit} ${change}`);
	await expect(runner(owner).ready()).rejects.toThrow('missing or incompatible function ' + admit);
});

it('rejects a changed admission body even when the signature and settings match', async () => {
	const { rows: [fn] } = await owner.query('SELECT pg_get_functiondef($1::regproc) AS definition', [admit]);
	await owner.query(fn.definition.replace(/\bBEGIN\b/i, 'BEGIN RETURN;'));
	await expect(runner(owner).ready()).rejects.toThrow('missing or incompatible function ' + admit);
});

it('requires EXECUTE on the admission function before a runtime role can become ready', async () => {
	const role = schema + '_runtime';
	await owner.query(`CREATE ROLE ${role} NOLOGIN`);
	try {
		await owner.query(`GRANT USAGE ON SCHEMA ${schema} TO ${role}`);
		await owner.query(`GRANT SELECT ON svti_schema_migrations TO ${role}`);
		await owner.query(`GRANT SELECT, INSERT, UPDATE, DELETE ON ${table}, ${table}_receipts, ${table}_pending, ${table}_sampler TO ${role}`);
		await owner.query(`REVOKE EXECUTE ON FUNCTION ${admit} FROM PUBLIC, ${role}`);
		const runtime = connect('-c role=' + role);
		expect((await runtime.query('SELECT current_user AS name')).rows[0].name).toBe(role);
		const r = runner(runtime);
		await expect(r.ready()).rejects.toThrow('missing EXECUTE privilege on ' + admit);
		await owner.query(`GRANT EXECUTE ON FUNCTION ${admit} TO ${role}`);
		await r.ready();
		await r.enqueue('send');
		await r.enqueueOnce('send', { tenantId: null, idempotencyKey: 'key' });
		expect(await r.pendingStats()).toMatchObject({ pending: 2 });
	} finally {
		await owner.query(`DROP OWNED BY ${role}`);
		await owner.query(`DROP ROLE ${role}`);
	}
});
