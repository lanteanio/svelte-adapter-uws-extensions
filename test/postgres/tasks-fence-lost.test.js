import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { mockPgClient } from '../helpers/mock-pg.js';
import { createTaskRunner } from '../../src/postgres/tasks.js';
import { createIdempotencyStore } from '../../src/postgres/idempotency.js';

// A fenced-out caller (its fence was superseded by another worker before it
// could record its outcome) must report the CANONICAL durable result, never
// the stale local attempt. These tests simulate the takeover by rotating the
// row's fence from inside the handler so the runner's commit/fail loses.
describe('postgres tasks - fenced-out caller reports the canonical result', () => {
	let pg;
	let runner;

	beforeEach(() => {
		pg = mockPgClient();
	});

	afterEach(() => {
		runner?.destroy();
	});

	function rowByFence(fence) {
		return [...pg._getTaskRows().values()].find((r) => r.fence === fence);
	}

	it('commit-lost while still running under a new fence: polls for and returns the canonical result, not the stale local one', async () => {
		runner = createTaskRunner(pg, {
			recoveryInterval: 0, cleanupInterval: 0,
			awaitPollInterval: 5, awaitTimeout: 2000
		});
		runner.register('t', async ({ fence }) => {
			const row = rowByFence(fence);
			// Another worker takes over: rotate the fence so our commit loses,
			// leaving the row still running under the new fence.
			row.fence = 'successor-fence';
			// The successor commits the canonical result a little later.
			setTimeout(() => { row.status = 'committed'; row.result = { canonical: true }; }, 20);
			return { stale: true };
		});

		const result = await runner.run('t', { input: null });
		expect(result).toEqual({ canonical: true });
	});

	it('commit-lost where the successor already committed: returns the canonical result immediately', async () => {
		runner = createTaskRunner(pg, {
			recoveryInterval: 0, cleanupInterval: 0,
			awaitPollInterval: 5, awaitTimeout: 2000
		});
		runner.register('t', async ({ fence }) => {
			const row = rowByFence(fence);
			row.fence = 'successor-fence';
			row.status = 'committed';
			row.result = { canonical: true };
			return { stale: true };
		});

		expect(await runner.run('t', { input: null })).toEqual({ canonical: true });
	});

	it('fail-lost where the successor committed a success: returns the canonical success, not the local error', async () => {
		runner = createTaskRunner(pg, {
			recoveryInterval: 0, cleanupInterval: 0,
			awaitPollInterval: 5, awaitTimeout: 2000
		});
		runner.register('t', async ({ fence }) => {
			const row = rowByFence(fence);
			// The successor took over and committed a success before we (about to
			// throw) could record anything.
			row.fence = 'successor-fence';
			row.status = 'committed';
			row.result = { canonical: 'success' };
			throw new Error('stale local failure');
		});

		expect(await runner.run('t', { input: null })).toEqual({ canonical: 'success' });
	});

	it('fail-lost where the successor recorded a failure: throws the canonical error, not the local one', async () => {
		runner = createTaskRunner(pg, {
			recoveryInterval: 0, cleanupInterval: 0,
			awaitPollInterval: 5, awaitTimeout: 2000
		});
		runner.register('t', async ({ fence }) => {
			const row = rowByFence(fence);
			row.fence = 'successor-fence';
			row.status = 'failed';
			row.error = { name: 'Error', message: 'canonical failure' };
			throw new Error('stale local failure');
		});

		await expect(runner.run('t', { input: null })).rejects.toThrow('canonical failure');
	});

	it('throws TaskFenceLostError when the canonical outcome never becomes terminal within awaitTimeout', async () => {
		runner = createTaskRunner(pg, {
			recoveryInterval: 0, cleanupInterval: 0,
			awaitPollInterval: 5, awaitTimeout: 60
		});
		runner.register('t', async ({ fence }) => {
			const row = rowByFence(fence);
			// Our commit loses and the row stays running under the new fence forever.
			row.fence = 'successor-fence';
			return { stale: true };
		});

		await expect(runner.run('t', { input: null })).rejects.toMatchObject({
			name: 'TaskFenceLostError',
			code: 'TASK_FENCE_LOST'
		});
	});

	describe.each([60_000, 0])('with awaitTimeout %i and a row deleted while the handler runs', (awaitTimeout) => {
		let reads;
		beforeEach(() => {
			reads = 0;
			const query = pg.query.bind(pg);
			pg.query = (config, values) => {
				if (config?.name?.startsWith('tasks_read_')) reads++;
				return query(config, values);
			};
		});
		const start = (options = {}) => runner = createTaskRunner(pg, {
			dispatchInterval: 0, recoveryInterval: 0, cleanupInterval: 0, awaitPollInterval: 5, awaitTimeout, ...options
		});

		it.each([
			['returns', undefined, undefined],
			['throws', undefined, undefined],
			['throws', { maxAttempts: 3, backoff: () => 0 }, undefined],
			['returns', undefined, 20],
			['throws', undefined, 20]
		])('rejects with TASK_NOT_FOUND after one read when the handler %s, retry %j, heartbeat %s', async (ending, retry, heartbeatInterval) => {
			const idempotency = createIdempotencyStore(pg, { cleanupInterval: 0 });
			start({ idempotency, heartbeatInterval });
			let id, runs = 0;
			runner.register('t', async ({ signal }) => {
				runs++;
				[id] = pg._getTaskRows().keys();
				pg._getTaskRows().clear();
				// With a short heartbeat the attempt notices the loss first.
				if (heartbeatInterval) await new Promise(resolve => signal.addEventListener('abort', resolve));
				if (ending === 'throws') throw new Error('failed');
				return 'secret';
			}, { retry });
			const error = await runner.run('t', { input: null, idempotencyKey: 'k' }).catch(e => e);
			expect(error).toMatchObject({ name: 'Error', code: 'TASK_NOT_FOUND', taskId: id, taskName: 't' });
			expect({ runs, reads }).toEqual({ runs: 1, reads: 1 });
			expect(await idempotency.acquire('k')).not.toHaveProperty('result');
			idempotency.destroy();
		});

		it('stops waiting for a successor whose row is deleted', async () => {
			start().register('t', async ({ fence }) => {
				rowByFence(fence).fence = 'successor';
				setTimeout(() => pg._getTaskRows().clear(), 30);
				return 'stale';
			});
			await expect(runner.run('t', { input: null })).rejects.toMatchObject({ code: 'TASK_NOT_FOUND' });
			expect(reads).toBeGreaterThan(2);
		});

		it('reports a failed read as it is', async () => {
			start().register('t', async () => {
				pg._getTaskRows().clear();
				const query = pg.query;
				pg.query = (config, values) => config?.name?.startsWith('tasks_read_') ? Promise.reject(new Error('read failed')) : query(config, values);
			});
			await expect(runner.run('t', { input: null })).rejects.toThrow('read failed');
		});
	});

	it('idempotency caches the CANONICAL result of a fenced-out run, not the stale local one', async () => {
		const idempotency = createIdempotencyStore(pg, { cleanupInterval: 0 });
		runner = createTaskRunner(pg, {
			idempotency, recoveryInterval: 0, cleanupInterval: 0,
			awaitPollInterval: 5, awaitTimeout: 2000
		});
		let calls = 0;
		runner.register('t', async ({ fence }) => {
			calls++;
			const row = rowByFence(fence);
			row.fence = 'successor-fence';
			setTimeout(() => { row.status = 'committed'; row.result = { canonical: true }; }, 20);
			return { stale: true };
		});

		const first = await runner.run('t', { idempotencyKey: 'k1', input: null });
		expect(first).toEqual({ canonical: true });

		// A retry with the same key returns the cached CANONICAL value and does
		// not re-run the handler.
		const second = await runner.run('t', { idempotencyKey: 'k1', input: null });
		expect(second).toEqual({ canonical: true });
		expect(calls).toBe(1);

		idempotency.destroy();
	});

	it('a taken-over worker does not re-steal the row on retry (fence-guarded rearm)', async () => {
		runner = createTaskRunner(pg, {
			recoveryInterval: 0, cleanupInterval: 0,
			awaitPollInterval: 5, awaitTimeout: 200
		});
		let calls = 0;
		runner.register('t', async ({ fence }) => {
			calls++;
			// A successor steals the fence, then this attempt fails so the retry
			// loop engages. The fence-guarded rearm must NOT re-acquire the row.
			rowByFence(fence).fence = 'successor-fence';
			throw new Error('first attempt fails');
		}, { retry: { maxAttempts: 3, backoff: () => 0 } });

		// The successor never commits; the retry cannot rearm (fence lost), so
		// run() reports TaskFenceLostError instead of re-running and committing.
		await expect(runner.run('t', { input: null })).rejects.toMatchObject({ code: 'TASK_FENCE_LOST' });
		expect(calls).toBe(1);
	});
});
