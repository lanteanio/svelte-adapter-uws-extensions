import { subscribedWs } from '../helpers/mock-ws.js';
import { afterEach, expect, it, vi } from 'vitest';
import { createPgClient } from '../../src/postgres/index.js';
import { createJobQueue } from '../../src/postgres/jobs.js';
import { createReplay } from '../../src/postgres/replay.js';
import { createIdempotencyStore } from '../../src/postgres/idempotency.js';
import { createAlarmStore } from '../../src/postgres/alarm-store.js';
import { createDeadLetter } from '../../src/postgres/dead-letter.js';
import { createTaskRunner } from '../../src/postgres/tasks.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { withBreaker } from '../../src/postgres/_breaker.js';
import { withTransaction } from '../../src/shared/pg-tx.js';
import { installFakeRuntimeClock, releaseRuntimeClock } from '../helpers/runtime-clock.js';
import { mockPgClient } from '../helpers/mock-pg.js';

const cleanup = [];
it.each([
	['22000', 'ERROR'], ['22P02', 'ERROR'], ['22P05', 'ERROR'], ['22021', 'ERROR'], ['22012', 'ERROR'], ['22023', 'ERROR'],
	['22P05', 'FEHLER'], ['22P02', 'ERREUR']
])('keeps the previous failure count across PostgreSQL data error %s (%s)', async (code, severity) => {
	const breaker = createCircuitBreaker({ failureThreshold: 2 });
	cleanup.push(() => breaker.destroy());
	const failure = Object.assign(new Error('invalid value'), { severity, code });
	breaker.failure(new Error('connection lost'));
	await expect(withBreaker(breaker, () => { throw failure; })).rejects.toBe(failure);
	expect(breaker.state).toBe('healthy');
	expect(breaker.failures).toBe(1);
	breaker.failure(new Error('connection lost'));
	expect(breaker.state).toBe('broken');
});

it.each([
	['57014', 'ERROR'], ['ETIMEDOUT'], ['08006', 'ERROR'], ['ECONNRESET'],
	['53300', 'ERROR'], ['42P01', 'ERROR'], ['54000', 'ERROR'], ['57P01', 'ERROR'],
	['22023', 'FATAL'], ['22023', 'PANIC'], ['22023', 'FATALE'], ['22023', 'FEHLER'], ['22P02', 'FATAL'], ['22P02', 'PANIC'], ['22P02', ''], ['PG_CAPACITY_EXCEEDED'],
	['22P02'], ['2202', 'ERROR'], ['220001', 'ERROR'], ['22xyz', 'ERROR']
])('counts dependency errors and unconfirmed replies (%s, %s)', async (code, severity) => {
	const breaker = createCircuitBreaker({ failureThreshold: 5 });
	cleanup.push(() => breaker.destroy());
	const error = Object.assign(new Error('operation failed'), { code, severity });
	for (let i = 0; i < 5; i++) await expect(withBreaker(breaker, () => { throw error; })).rejects.toBe(error);
	expect(breaker.state).toBe('broken');
});

it('keeps the original error and settles the probe when a driver field throws', async () => {
	vi.useFakeTimers(); installFakeRuntimeClock();
	const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10 });
	cleanup.push(() => breaker.destroy());
	breaker.failure(new Error('offline'));
	await vi.advanceTimersByTimeAsync(10);
	const failure = Object.defineProperty(new Error('driver failure'), 'severity', { get() { throw new Error('inaccessible'); } });
	await expect(withBreaker(breaker, () => { throw failure; })).rejects.toBe(failure);
	expect(breaker.state).toBe('broken');
	await vi.advanceTimersByTimeAsync(10);
	await withBreaker(breaker, () => 1);
	expect(breaker.state).toBe('healthy');
});

it('counts a failed rollback even when the work failed with a data error', async () => {
	const breaker = createCircuitBreaker({ failureThreshold: 1 });
	cleanup.push(() => breaker.destroy());
	const original = Object.freeze(Object.assign(new Error('bad input'), { severity: 'ERROR', code: '22P02' }));
	const lost = Object.assign(new Error('connection lost'), { code: 'ECONNRESET' });
	let released;
	const client = { connect: async () => ({
		async query(sql) { if (sql === 'ROLLBACK') throw lost; },
		release(error) { released = error; }
	}) };
	await expect(withBreaker(breaker, transactionScope => withTransaction(client, () => { throw original; }, undefined, transactionScope))).rejects.toBe(original);
	expect(released).toBe(lost);
	expect(breaker.state).toBe('broken');
});

it('counts a failed rollback after local admission refuses work inside the transaction', async () => {
	const { client: poolClient } = heldClient();
	const original = await poolClient.query('refused').catch(error => error);
	expect(original).toMatchObject({ code: 'PG_CAPACITY_EXCEEDED' });
	const breaker = createCircuitBreaker({ failureThreshold: 1 });
	cleanup.push(() => breaker.destroy());
	const lost = Object.assign(new Error('connection lost'), { code: 'ECONNRESET' });
	let released;
	const client = { connect: async () => ({
		async query(sql) { if (sql === 'ROLLBACK') throw lost; },
		release(error) { released = error; }
	}) };
	await expect(withBreaker(breaker, transactionScope => withTransaction(client, () => { throw original; }, undefined, transactionScope))).rejects.toBe(original);
	expect(released).toBe(lost);
	expect(breaker.state).toBe('broken');
});

it.each(['replay clear', 'replay topic clear', 'dead-letter', 'tasks enqueue', 'tasks receipt', 'tasks erasure', 'alarms'])('forwards a failed rollback through the %s operation', async kind => {
	const original = Object.freeze(Object.assign(new Error('bad input'), { severity: 'ERROR', code: '22P02' }));
	const lost = Object.assign(new Error('connection lost'), { code: 'ECONNRESET' });
	let released;
	const client = {
		async query(sql) {
			if (sql?.name?.startsWith('tasks_unstamped_')) return { rows: [] };
			throw Object.assign(new Error('serialization failure'), { code: '40001' });
		},
		async connect() { return {
			async query(sql) {
				const text = typeof sql === 'string' ? sql : sql.text;
				if (text.startsWith('BEGIN')) { began = true; return { rows: [], rowCount: 0 }; }
				if (text === 'ROLLBACK') throw lost;
				// Another isolation level sends the admission into a transaction.
				if (!began) return { rows: [{ refused: 'isolation' }], rowCount: 1 };
				throw original;
			},
			release(error) { released = error; }
		}; }
	};
	const breaker = createCircuitBreaker({ failureThreshold: 1 });
	let began = false;
	let operation, destroy;
	if (kind.startsWith('replay')) {
		const store = createReplay(client, { autoMigrate: false, cleanupInterval: 0, breaker });
		operation = () => kind === 'replay clear' ? store.clear() : store.clearTopic('room'); destroy = () => store.destroy();
	} else if (kind === 'dead-letter') {
		const store = createDeadLetter(client, { autoMigrate: false, cleanupInterval: 0, breaker });
		operation = () => store.clear(); destroy = () => store.destroy();
	} else if (kind === 'tasks enqueue') {
		const store = createTaskRunner(client, { autoMigrate: false, cleanupInterval: 0, recoveryInterval: 0, dispatchInterval: 0, breaker });
		operation = () => store.enqueue('work', { input: null }); destroy = () => store.destroy();
	} else if (kind === 'tasks receipt') {
		const store = createTaskRunner(client, { autoMigrate: false, cleanupInterval: 0, recoveryInterval: 0, dispatchInterval: 0, breaker });
		operation = () => store.enqueueOnce('work', { tenantId: null, idempotencyKey: 'key', input: null }); destroy = () => store.destroy();
	} else if (kind === 'tasks erasure') {
		const store = createTaskRunner(client, { autoMigrate: false, cleanupInterval: 0, recoveryInterval: 0, dispatchInterval: 0, breaker, forgetUserId: () => 'user' });
		operation = () => store.purgeUser(null, 'user'); destroy = () => store.destroy();
	} else {
		const store = createAlarmStore(client, { autoMigrate: false, breaker });
		operation = () => store.claim('room', '1'); destroy = () => store.destroy();
	}
	cleanup.push(async () => { await destroy(); await breaker.destroy(); });
	await expect(operation()).rejects.toBe(original);
	expect(released).toBe(lost);
	expect(breaker.state).toBe('broken');
});

it.each([
	['enqueue', 'keeps', { severity: 'ERROR', code: '22P02' }, 'healthy'],
	['enqueueOnce', 'keeps', { severity: 'FEHLER', code: '22P02' }, 'healthy'],
	['enqueue', 'keeps', { severity: 'ERROR', code: '42501' }, 'broken'],
	['enqueue', 'discards', { severity: 'FATAL', code: '57P01' }, 'broken'],
	['enqueue', 'discards', { code: 'ECONNRESET' }, 'broken'],
	['enqueueOnce', 'discards', { code: 'ECONNRESET' }, 'broken']
])('%s %s the connection after its one statement failed with %o', async (method, action, fields, state) => {
	const original = Object.freeze(Object.assign(new Error('failed'), fields));
	const sent = [];
	let released;
	const client = {
		async query() { return { rows: [], rowCount: 0 }; },
		async connect() { return {
			async query(statement) { sent.push(statement.name); throw original; },
			release(error) { released = { error }; }
		}; }
	};
	const breaker = createCircuitBreaker({ failureThreshold: 1 });
	const store = createTaskRunner(client, { autoMigrate: false, cleanupInterval: 0, recoveryInterval: 0, dispatchInterval: 0, breaker });
	cleanup.push(async () => { await store.destroy(); await breaker.destroy(); });
	const error = await store[method]('work', { tenantId: null, idempotencyKey: 'key' }).catch(error => error);
	expect(error.cause ?? error).toBe(original);
	expect(sent).toEqual(['tasks_admit_svti_tasks']);
	expect(released).toEqual({ error: action === 'keeps' ? undefined : original });
	expect(breaker.state).toBe(state);
});

it.each([[false, 'healthy', 0], [true, 'broken', 1]])('settles a refused task reservation by its rollback (lost: %s)', async (lost, state, failures) => {
	const original = Object.freeze(Object.assign(new Error('bad input'), { severity: 'ERROR', code: '22021' }));
	const sent = [];
	const client = { async connect() { return {
		async query(statement) {
			const text = statement.text ?? statement;
			sent.push(text.trim().split(' ')[0]);
			if (text.startsWith('BEGIN')) return { rows: [], rowCount: 0 };
			if (text !== 'ROLLBACK') throw original;
			if (lost) throw Object.assign(new Error('connection lost'), { code: 'ECONNRESET' });
		},
		release() {}
	}; } };
	const breaker = createCircuitBreaker({ failureThreshold: 1 });
	// A cache on another client has to confirm its lease before the task
	// reservation commits, so the insert runs in a transaction.
	const idempotency = createIdempotencyStore(mockPgClient(), { cleanupInterval: 0 });
	const runner = createTaskRunner(client, { autoMigrate: false, cleanupInterval: 0, recoveryInterval: 0, dispatchInterval: 0, breaker, idempotency });
	cleanup.push(() => { runner.destroy(); idempotency.destroy(); breaker.destroy(); });
	const handler = vi.fn();
	runner.register('work', handler);
	await expect(runner.run('work', { idempotencyKey: 'key' })).rejects.toBe(original);
	expect(sent).toEqual(['BEGIN', 'WITH', 'ROLLBACK']);
	expect(handler).not.toHaveBeenCalled();
	expect([breaker.state, breaker.failures]).toEqual([state, failures]);
});

it('does not poison later breaker calls when a rollback fails outside withBreaker or succeeds on reuse', async () => {
	const breaker = createCircuitBreaker({ failureThreshold: 2 });
	cleanup.push(() => breaker.destroy());
	const original = Object.freeze(Object.assign(new Error('bad input'), { severity: 'ERROR', code: '22P02' }));
	const lost = Object.assign(new Error('connection lost'), { code: 'ECONNRESET' });
	const failingRollbackClient = { connect: async () => ({
		async query(sql) { if (sql === 'ROLLBACK') throw lost; },
		release() {}
	}) };
	const cleanRollbackClient = { connect: async () => ({
		async query() {},
		release() {}
	}) };

	// Unobserved failed rollback outside withBreaker must not poison later breaker use.
	await expect(withTransaction(failingRollbackClient, () => { throw original; })).rejects.toBe(original);
	await expect(withBreaker(breaker, () => { throw original; })).rejects.toBe(original);
	await expect(withBreaker(breaker, transactionScope => withTransaction(cleanRollbackClient, () => { throw original; }, undefined, transactionScope))).rejects.toBe(original);
	expect(breaker.failures).toBe(0);
	expect(breaker.state).toBe('healthy');

	// A real failed rollback inside withBreaker counts once, and reusing the same
	// frozen error afterward with a successful rollback stays neutral.
	await expect(withBreaker(breaker, transactionScope => withTransaction(failingRollbackClient, () => { throw original; }, undefined, transactionScope))).rejects.toBe(original);
	expect(breaker.failures).toBe(1);
	await expect(withBreaker(breaker, transactionScope => withTransaction(cleanRollbackClient, () => { throw original; }, undefined, transactionScope))).rejects.toBe(original);
	expect(breaker.failures).toBe(1);
	expect(breaker.state).toBe('healthy');
});

it('counts failed rollbacks for callable data errors and preserves the thrown callable', async () => {
	const breaker = createCircuitBreaker({ failureThreshold: 1 });
	cleanup.push(() => breaker.destroy());
	const callable = Object.freeze(Object.assign(function badInput() {}, { severity: 'ERROR', code: '22P02' }));
	const lost = Object.assign(new Error('connection lost'), { code: 'ECONNRESET' });
	const client = { connect: async () => ({
		async query(sql) { if (sql === 'ROLLBACK') throw lost; },
		release() {}
	}) };
	await expect(withBreaker(breaker, transactionScope => withTransaction(client, () => { throw callable; }, undefined, transactionScope))).rejects.toBe(callable);
	expect(breaker.state).toBe('broken');
});

it('counts every failed rollback when concurrent operations reject with the same error object', async () => {
	const breaker = createCircuitBreaker({ failureThreshold: 2 });
	cleanup.push(() => breaker.destroy());
	const shared = Object.freeze(Object.assign(new Error('bad input'), { severity: 'ERROR', code: '22P02' }));
	const lost = Object.assign(new Error('connection lost'), { code: 'ECONNRESET' });
	const gate1 = Promise.withResolvers();
	const gate2 = Promise.withResolvers();
	let rollbacks = 0;
	const client = { connect: async () => ({
		async query(sql) {
			if (sql === 'ROLLBACK') {
				const n = ++rollbacks;
				await (n === 1 ? gate1.promise : gate2.promise);
				throw lost;
			}
		},
		release() {}
	}) };

	const op1 = withBreaker(breaker, transactionScope => withTransaction(client, () => { throw shared; }, undefined, transactionScope));
	const op2 = withBreaker(breaker, transactionScope => withTransaction(client, () => { throw shared; }, undefined, transactionScope));
	// Wait until both transactions are inside their ROLLBACK concurrently.
	await vi.waitFor(() => expect(rollbacks).toBe(2));
	gate1.resolve();
	gate2.resolve();
	await expect(op1).rejects.toBe(shared);
	await expect(op2).rejects.toBe(shared);
	expect(breaker.failures).toBe(2);
	expect(breaker.state).toBe('broken');
});

it.each([['22P02', 'healthy'], ['42P01', 'broken']])('settles a shared breaker as the stores do when acquiring a task slot fails with %s', async (code, state) => {
	const client = mockPgClient();
	const query = client.query;
	const failure = Object.assign(new Error('refused'), { severity: 'ERROR', code });
	client.query = (statement, ...rest) => (statement.name?.startsWith('idem_acquire_') ? Promise.reject(failure) : query(statement, ...rest));
	const breaker = createCircuitBreaker({ failureThreshold: 1 });
	const options = { cleanupInterval: 0, breaker };
	const idempotency = createIdempotencyStore(client, options);
	const runner = createTaskRunner(client, { ...options, idempotency, recoveryInterval: 0, dispatchInterval: 0 });
	cleanup.push(() => { runner.destroy(); idempotency.destroy(); breaker.destroy(); });
	runner.register('work', async () => 'done');
	await expect(runner.run('work', { idempotencyKey: 'key' })).rejects.toBe(failure);
	expect(breaker.state).toBe(state);
});

afterEach(async () => { for (const close of cleanup.splice(0)) await close(); releaseRuntimeClock(); vi.useRealTimers(); });
function heldClient() {
	let release;
	const pool = { query: vi.fn().mockImplementationOnce(() => new Promise(resolve => { release = resolve; })).mockResolvedValue({ rows: [{ id: '1' }], rowCount: 1 }) };
	const client = createPgClient({ pool, maxInFlight: 1 });
	const held = client.query('held');
	cleanup.push(async () => { release({ rows: [] }); await held; });
	return { client, pool, async settle() { release({ rows: [] }); await held; } };
}
// Replay reads wait for a slot, and are refused once maxPending of them do.
function fullReplay(client, options) {
	const store = createReplay(client, { ...options, maxPending: 1 });
	store.seq('room').catch(() => {});
	return store;
}
const variants = [
	['jobs', createJobQueue, store => store.enqueue('work', {})],
	['replay', fullReplay, store => store.seq('room')],
	['replay gap', fullReplay, store => store.gap('room', 1)],
	['replay delivery', fullReplay, store => store.replay(subscribedWs('room'), 'room', 0, { checkSubscribe: () => null, send() {} })],
	['idempotency', createIdempotencyStore, store => store.acquire('key')],
	['alarms', createAlarmStore, store => store.get('room')],
	['dead-letter', createDeadLetter, store => store.count()],
	['tasks', createTaskRunner, store => store.counts()]
];
it.each(variants)('keeps local %s capacity failures out of dependency health', async (_name, factory, operation) => {
	const { client, pool } = heldClient();
	const breaker = createCircuitBreaker({ failureThreshold: 5 });
	breaker.failure(new Error('previous real database failure'));
	const store = factory(client, { breaker, autoMigrate: false, cleanupInterval: 0, recoveryInterval: 0, dispatchInterval: 0 });
	cleanup.push(() => { store.destroy?.(); breaker.destroy(); });
	for (let i = 0; i < 6; i++) await expect(operation(store)).rejects.toMatchObject({ code: 'PG_CAPACITY_EXCEEDED' });
	expect(breaker.state).toBe('healthy');
	expect(breaker.failures).toBe(1);
	expect(pool.query).toHaveBeenCalledTimes(1);
});

it.each(variants)('returns the half-open %s probe when local admission refuses work', async (_name, factory, operation) => {
	vi.useFakeTimers(); installFakeRuntimeClock();
	const { client } = heldClient();
	const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10 });
	const store = factory(client, { breaker, autoMigrate: false, cleanupInterval: 0, recoveryInterval: 0, dispatchInterval: 0 });
	cleanup.push(() => { store.destroy?.(); breaker.destroy(); });
	breaker.failure(new Error('database unavailable'));
	await vi.advanceTimersByTimeAsync(10);
	for (let i = 0; i < 3; i++) await expect(operation(store)).rejects.toMatchObject({ code: 'PG_CAPACITY_EXCEEDED' });
	expect(breaker.state).toBe('probing');
	expect(breaker.failures).toBe(1);
});

it('does not report a local capacity rejection to a custom breaker', async () => {
	const { client } = heldClient();
	const breaker = { guard: vi.fn(), success: vi.fn(), failure: vi.fn() };
	const jobs = createJobQueue(client, { breaker, autoMigrate: false });
	await expect(jobs.enqueue('work', {})).rejects.toMatchObject({ code: 'PG_CAPACITY_EXCEEDED' });
	expect(breaker.guard).toHaveBeenCalledOnce();
	expect(breaker.success).not.toHaveBeenCalled();
	expect(breaker.failure).not.toHaveBeenCalled();
});

it('still reports actual query errors and recovers after successful admitted work', async () => {
	const { client, pool, settle } = heldClient();
	const breaker = createCircuitBreaker();
	cleanup.push(() => breaker.destroy());
	const jobs = createJobQueue(client, { breaker, autoMigrate: false });
	await settle();
	pool.query.mockRejectedValueOnce(Object.assign(new Error('connection reset'), { code: 'ECONNRESET' }));
	await expect(jobs.enqueue('work', {})).rejects.toMatchObject({ code: 'CONNECTION_FAILED', cause: { code: 'ECONNRESET' } });
	expect(breaker.failures).toBe(1);
	await jobs.enqueue('work', {});
	expect(breaker.failures).toBe(0);
});
