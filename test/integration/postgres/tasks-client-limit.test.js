// The rest of the application fills the client's operation limit while a task
// runs. Real PostgreSQL, because the second run comes from the recovery sweep.
import { afterAll, afterEach, beforeAll, beforeEach, expect, it } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createIdempotencyStore } from '../../../src/postgres/idempotency.js';
import { createTaskRunner } from '../../../src/postgres/tasks.js';

const LIMIT = 4;
const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
let observer, client, runner, busy;

beforeAll(async () => {
	observer = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
	const setup = createTaskRunner(observer, { recoveryInterval: 0, dispatchInterval: 0, cleanupInterval: 0 });
	await setup.ready();
	setup.destroy();
});
beforeEach(async () => {
	await observer.query('TRUNCATE svti_tasks');
	await createIdempotencyStore(observer, { cleanupInterval: 0 }).ready();
	await observer.query('TRUNCATE svti_idempotency');
	client = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false, maxInFlight: LIMIT });
});
afterEach(async () => {
	busy = false;
	runner.destroy();
	await client.end();
});
afterAll(() => observer.end());

function start(options) {
	runner = createTaskRunner(client, { dispatchInterval: 0, recoveryInterval: 100, cleanupInterval: 0, fenceTtl: 1, heartbeatInterval: 300, awaitPollInterval: 50, ...options });
	return runner;
}

/** Keep the client at its limit, always with a query waiting to take a free slot. */
function occupy() {
	busy = true;
	for (let i = 0; i < LIMIT; i++) (async () => {
		while (busy) await client.query('SELECT pg_sleep(0.05)').catch(() => wait(1));
	})();
}
/** Take every slot for this long. Resolves once PostgreSQL runs all of the queries. */
async function fill(seconds) {
	const held = Array.from({ length: LIMIT }, async () => {
		for (;;) {
			try { return await client.query('SELECT pg_sleep($1) AS held_slot', [seconds]); }
			catch (reason) { if (reason.code !== 'PG_CAPACITY_EXCEEDED') throw reason; await wait(1); }
		}
	});
	const running = async () => (await observer.query("SELECT count(*)::int AS n FROM pg_stat_activity WHERE state = 'active' AND query LIKE 'SELECT pg_sleep($1) AS held_slot'")).rows[0].n;
	await expect.poll(running, { interval: 5 }).toBe(LIMIT);
	return () => Promise.all(held);
}
/** What a recovery sweep on another worker does to the row. */
const takeOver = () => observer.query("UPDATE svti_tasks SET fence = gen_random_uuid(), fence_expires_at = now() + interval '1 minute'");
const row = async () => (await observer.query('SELECT status, attempts FROM svti_tasks')).rows;

it.each([
	['a result', {}, undefined],
	['a result and its idempotency slot', { idempotency: true }, 'order-1'],
	['a failure', { fails: true }, undefined]
])('stores %s once while other queries hold every slot', async (_label, { idempotency, fails }, idempotencyKey) => {
	start(idempotency && { idempotency: createIdempotencyStore(client) });
	let runs = 0;
	runner.register('charge', async () => {
		runs++;
		if (runs === 1) occupy();
		await expect(client.query('SELECT 1')).rejects.toMatchObject({ code: 'PG_CAPACITY_EXCEEDED' });
		if (fails) throw new Error('declined');
		return 'charged';
	});
	const run = runner.run('charge', { idempotencyKey });
	if (fails) await expect(run).rejects.toThrow('declined');
	else expect(await run).toBe('charged');
	busy = false;
	await wait(1500); // past fenceTtl and several recovery sweeps
	expect(runs).toBe(1);
	expect(await row()).toEqual([{ status: fails ? 'failed' : 'committed', attempts: 1 }]);
	if (idempotencyKey) expect(await runner.run('charge', { idempotencyKey })).toBe('charged');
	expect(runs).toBe(1);
});

it.each([
	['the result', 0, 'other'],
	['the result after a heartbeat noticed the loss', 900, 'other'],
	['the failure', 0, new Error('declined')]
])('run() returns %s of the worker that took the task over while other queries hold every slot', async (_label, stays, outcome) => {
	start();
	runner.register('charge', async () => {
		await takeOver();
		occupy();
		await wait(stays);
		return 'mine';
	});
	let settled = false;
	const run = runner.run('charge').finally(() => { settled = true; });
	run.catch(() => {});
	while (!busy) await wait(5);
	await wait(stays + 400); // several polls while the other worker is still busy
	await expect(client.query('SELECT 1')).rejects.toMatchObject({ code: 'PG_CAPACITY_EXCEEDED' });
	expect(settled).toBe(false);
	if (outcome instanceof Error) {
		await observer.query(`UPDATE svti_tasks SET status = 'failed', error = $1`, [{ name: 'Error', message: outcome.message }]);
		await expect(run).rejects.toThrow('declined');
	} else {
		await observer.query(`UPDATE svti_tasks SET status = 'committed', result = '"other"'`);
		expect(await run).toBe('other');
	}
});

it('run() ends with TASK_FENCE_LOST when the other worker is not done within awaitTimeout', async () => {
	start({ awaitTimeout: 500 });
	runner.register('charge', async () => {
		await takeOver();
		occupy();
	});
	await expect(runner.run('charge')).rejects.toMatchObject({ code: 'TASK_FENCE_LOST' });
});

it('renews the lease and starts a retry while other queries hold every slot', async () => {
	start();
	const attempts = [];
	runner.register('charge', async ({ attempt, signal }) => {
		attempts.push(attempt);
		if (attempt === 1) occupy();
		await wait(1800); // longer than fenceTtl
		expect(signal.aborted).toBe(false);
		if (attempt === 1) throw new Error('try again');
		return 'charged';
	}, { retry: { maxAttempts: 2, backoff: () => 0 } });
	expect(await runner.run('charge')).toBe('charged');
	expect(attempts).toEqual([1, 2]);
	expect(await row()).toEqual([{ status: 'committed', attempts: 2 }]);
});

it('refuses new tasks and queries at the limit, with at most two extra operations for a running task', async () => {
	start();
	let peak = 0;
	const pool = client.pool.query.bind(client.pool);
	let open = 0;
	client.pool.query = (...args) => {
		peak = Math.max(peak, ++open);
		return pool(...args).finally(() => open--);
	};
	runner.register('charge', async () => { occupy(); await wait(1200); return 'charged'; });
	const run = runner.run('charge');
	while (!busy) await wait(5);
	await wait(100);
	await expect(runner.run('charge')).rejects.toMatchObject({ code: 'PG_CAPACITY_EXCEEDED' });
	expect(await run).toBe('charged');
	expect(peak).toBeGreaterThan(LIMIT);
	expect(peak).toBeLessThanOrEqual(LIMIT + 2);
});

it.each([
	['the result', '"done"', null],
	['the stored failure, also one with the code of a full client', null, { name: 'Error', message: 'declined', code: 'PG_CAPACITY_EXCEEDED' }]
])('await() keeps waiting while the client is full and then ends with %s', async (_label, result, error) => {
	start();
	runner.register('charge', async () => {});
	const id = await runner.enqueue('charge');
	let refused = 0;
	const query = client.query;
	client.query = (...args) => query(...args).catch(reason => { if (reason.code === 'PG_CAPACITY_EXCEEDED') refused++; throw reason; });
	occupy();
	const waiting = Array.from({ length: 30 }, () => runner.await(id).then(value => ({ value }), reason => ({ reason })));
	await expect.poll(() => refused).toBeGreaterThan(300);
	await observer.query('UPDATE svti_tasks SET status = $1, result = $2::jsonb, error = $3', [error ? 'failed' : 'committed', result, error]);
	busy = false;
	for (const outcome of await Promise.all(waiting)) {
		if (error) expect(outcome.reason).toMatchObject({ message: 'declined', code: 'PG_CAPACITY_EXCEEDED' });
		else expect(outcome).toEqual({ value: 'done' });
	}
});

it('await() keeps waiting on a runner whose first query meets a full client', async () => {
	start();
	runner.register('charge', async () => {});
	const id = await runner.enqueue('charge');
	await observer.query(`UPDATE svti_tasks SET status = 'committed', result = '"done"'`);
	const waiting = createTaskRunner(client, { recoveryInterval: 0, dispatchInterval: 0, cleanupInterval: 0 });
	try {
		const released = await fill(1.5);
		await expect(waiting.await(id, { timeout: 200 })).rejects.toMatchObject({ code: 'TASK_AWAIT_TIMEOUT', cause: { code: 'PG_CAPACITY_EXCEEDED' } });
		expect(await waiting.await(id)).toBe('done');
		await released();
	} finally { await waiting.destroy(); }
});

it('await() ends with its own timeout when the client stays full, and adds no operation to it', async () => {
	start();
	runner.register('charge', async () => {});
	const id = await runner.enqueue('charge');
	let open = 0, peak = 0;
	const pool = client.pool.query.bind(client.pool);
	client.pool.query = (...args) => { peak = Math.max(peak, ++open); return pool(...args).finally(() => open--); };
	// Every slot stays taken, so not one read gets through.
	const released = await fill(2);
	const began = performance.now();
	const outcomes = await Promise.all(Array.from({ length: 20 }, () => runner.await(id, { timeout: 500 }).catch(reason => reason)));
	expect(performance.now() - began).toBeGreaterThan(490);
	for (const reason of outcomes) {
		expect(reason).toMatchObject({ code: 'TASK_AWAIT_TIMEOUT', cause: { code: 'PG_CAPACITY_EXCEEDED' } });
		expect(reason.message).toContain('status=unknown');
	}
	expect(peak).toBe(LIMIT);
	await released();
	await expect(runner.await('00000000-0000-4000-8000-000000000000')).rejects.toMatchObject({ code: 'TASK_NOT_FOUND' });
});
