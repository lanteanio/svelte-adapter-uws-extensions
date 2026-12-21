import { expect, it, vi } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createTaskRunner } from '../../../src/postgres/tasks.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../../src/shared/runtime.js';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';

async function withWorker(options, run) {
	const client = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
	const ticks = new Map();
	setRuntimeEnv({ timers: { setInterval: (fn, ms) => { ticks.set(ms, fn); return { unref() {} }; }, clearInterval: () => {} } });
	const table = 'svti_tasks_worker_admission';
	const runner = createTaskRunner(client, { table, dispatchInterval: 1000, recoveryInterval: 0, heartbeatInterval: 0, cleanupInterval: 0, ...options });
	runner.register('work', null, { worker: { path: new URL('../../helpers/workers/count-runs.js', import.meta.url), pool: { idleTimeout: 0 } } });
	try {
		await run(runner, ticks, client, table);
	} finally {
		runner.destroy();
		resetRuntimeEnv();
		try {
			await client.query(`DROP TABLE IF EXISTS ${table}, ${table}_pending, ${table}_receipts, ${table}_sampler`);
			await client.query(`DROP FUNCTION IF EXISTS ${table}_pending_sync(), ${table}_pending_release()`);
			await forgetFixtureMigrations(client, [table]);
		} finally { await client.end(); }
	}
}

it('dispatches a waiting worker when overlapping recovery finds no rows', async () => {
	await withWorker({ recoveryInterval: 2000 }, async (runner, ticks) => {
		const pending = await runner.enqueue('work', { input: { value: 'ready' } });
		await Promise.all([ticks.get(2000)(), ticks.get(1000)()]);
		expect(await runner.await(pending, { pollInterval: 20, timeout: 5000 })).toEqual({ count: 1, value: 'ready' });
	});
});

it.each(['recovery', 'dispatch'])('gives both filled queues a turn on one thread when %s always fires first', async first => {
	const order = [];
	const onStateChange = ({ newStatus, result }) => { if (newStatus === 'committed') order.push(result.value); };
	await withWorker({ recoveryInterval: 2000, onStateChange }, async (runner, ticks, client, table) => {
		for (let i = 0; i < 5; i++) await runner.enqueue('work', { input: { value: 'recovery' } });
		await client.query(`UPDATE ${table} SET status = 'running', attempts = 1, fence_expires_at = 'epoch'`);
		for (let i = 0; i < 5; i++) await runner.enqueue('work', { input: { value: 'dispatch' } });
		const sweeps = [ticks.get(2000), ticks.get(1000)];
		if (first === 'dispatch') sweeps.reverse();
		for (let round = 0; round < 100 && order.length < 10; round++) {
			await Promise.all(sweeps.map(tick => tick()));
			await new Promise(resolve => setTimeout(resolve, 10));
		}
		expect(order).toHaveLength(10);
		expect(new Set(order.slice(0, 4)).size).toBe(2);
	});
});

it('uses the idle thread on the next dispatch after recovery used its last slot inline', async () => {
	await withWorker({ recoveryInterval: 2000, recoveryBatchSize: 1 }, async (runner, ticks, client, table) => {
		runner.register('inline', async () => 'done');
		const local = await runner.enqueue('inline');
		await client.query(`UPDATE ${table} SET status = 'running', attempts = 1,
			fence_expires_at = 'epoch' WHERE svti_tasks_id = $1`, [local]);
		await Promise.all([ticks.get(1000)(), ticks.get(2000)()]);
		const poll = { pollInterval: 20, timeout: 2000 };
		expect(await runner.await(local, poll)).toBe('done');
		const pending = await runner.enqueue('work', { input: { value: 'ready' } });
		await ticks.get(1000)();
		expect(await runner.await(pending, poll)).toEqual({ count: 1, value: 'ready' });
	});
});

it('recovers a worker on consecutive sweeps even when inline work fills dispatch', async () => {
	await withWorker({ recoveryInterval: 2000, dispatchBatchSize: 1, recoveryBatchSize: 1 }, async (runner, ticks, client, table) => {
		runner.register('inline', async ({ input }) => input);
		for (let i = 1; i <= 2; i++) {
			const expired = await runner.enqueue('work', { input: { value: i } });
			await client.query(`UPDATE ${table} SET status = 'running', attempts = 1,
				fence_expires_at = now() - interval '1 minute' WHERE svti_tasks_id = $1`, [expired]);
			const local = await runner.enqueue('inline', { input: i });
			await Promise.all([ticks.get(2000)(), ticks.get(1000)()]);
			const poll = { pollInterval: 20, timeout: 5000 };
			expect(await runner.await(local, poll)).toBe(i);
			expect(await runner.await(expired, poll)).toEqual({ count: i, value: i });
		}
	});
});

it('retries recovery for each busy pool as its thread returns within one sweep', async () => {
	const holds = new Map();
	const fence = {
		async acquire(id) { await holds.get(id)?.promise; return true; },
		async heartbeat() { return true; },
		async release() {}
	};
	await withWorker({ recoveryInterval: 2000, recoveryBatchSize: 1, fence }, async (runner, ticks, client, table) => {
		runner.register('other', null, { worker: { path: new URL('../../helpers/workers/count-runs.js', import.meta.url), pool: { idleTimeout: 0 } } });
		const poll = { pollInterval: 20, timeout: 3000 };
		const dispatch = ticks.get(1000);
		for (const name of ['work', 'other']) {
			const id = await runner.enqueue(name, { input: { value: name } });
			holds.set(id, Promise.withResolvers());
			await dispatch();
		}
		const expired = await runner.enqueue('other', { input: { value: 'expired' } });
		await client.query(`UPDATE ${table} SET status = 'running', attempts = 1,
			fence_expires_at = 'epoch' WHERE svti_tasks_id = $1`, [expired]);
		const [first, second] = holds.keys();
		const query = vi.spyOn(client, 'query');
		try {
			await ticks.get(2000)();
			holds.get(first).resolve();
			expect(await runner.await(first, poll)).toEqual({ count: 1, value: 'work' });
			await vi.waitFor(() => expect(query.mock.calls.some(([cfg]) =>
				cfg?.text?.includes('ORDER BY fence_expires_at ASC') && cfg.values[2].includes('work'))).toBe(true));
			holds.get(second).resolve();
			expect(await runner.await(second, poll)).toEqual({ count: 1, value: 'other' });
			expect(await runner.await(expired, poll)).toEqual({ count: 2, value: 'expired' });
			expect((await runner.list()).find(row => row.id === expired)).toMatchObject({ status: 'committed', attempts: 2 });
		} finally {
			query.mockRestore();
			for (const hold of holds.values()) hold.resolve();
		}
	});
});

it('leaves default-sized durable rows pending beyond the local queue deadline until a thread returns', async () => {
	await withWorker({}, async (runner, ticks, client, table) => {
		const first = await runner.enqueue('work', { input: { value: 'first', delay: 31000 } });
		// Admit the long job before any other row is eligible. A server clock
		// step can give later enqueues earlier created_at timestamps.
		await ticks.get(1000)();
		const second = await runner.enqueue('work', { input: { value: 'second' } });
		const third = await runner.enqueue('work', { input: { value: 'third' } });
		await client.query(`UPDATE ${table} SET created_at = '2000-01-01'::timestamptz WHERE svti_tasks_id = ANY($1::uuid[])`, [[second, third]]);
		await ticks.get(1000)(); await ticks.get(1000)();
		await vi.waitFor(async () => expect((await runner.list({ status: 'committed' })).some(row => row.id === first)).toBe(true), { timeout: 45000, interval: 200 });
		const waiting = await runner.list({ status: 'pending' });
		for (const id of [second, third]) expect(waiting.find(row => row.id === id)).toMatchObject({ status: 'pending', attempts: 0 });
		expect(await runner.await(first, { pollInterval: 20 })).toEqual({ count: 1, value: 'first' });
		await ticks.get(1000)();
		await vi.waitFor(async () => expect(await runner.list({ status: 'committed' })).toHaveLength(2), { timeout: 5000 });
		await ticks.get(1000)();
		const results = await Promise.all([second, third].map(id => runner.await(id, { pollInterval: 20, timeout: 5000 })));
		expect(results.map(result => result.value)).toEqual(['second', 'third']);
		expect(results.map(result => result.count).sort()).toEqual([2, 3]);
		const completed = await runner.list({ status: 'committed' });
		for (const id of [first, second, third]) expect(completed.find(row => row.id === id)).toMatchObject({ attempts: 1 });
	});
}, 60000);
