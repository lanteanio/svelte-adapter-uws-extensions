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
