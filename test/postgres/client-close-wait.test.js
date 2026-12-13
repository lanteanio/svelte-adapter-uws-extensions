import { afterEach, describe, expect, it, vi } from 'vitest';
import { createPgClient } from '../../src/postgres/index.js';
import { PG_CLOSE_WAIT_MS, holdPgClose } from '../../src/postgres/_client-lifecycle.js';
import { createTaskRunner } from '../../src/postgres/tasks.js';
import { mockPgClient } from '../helpers/mock-pg.js';

describe('postgres client close', () => {
	afterEach(() => vi.useRealTimers());

	it('waits until a destroyed task runner has returned its claim', async () => {
		const database = mockPgClient();
		const client = createPgClient({ pool: { query: (...args) => database.query(...args), connect: () => database.connect() } });
		let acquired, entered;
		const reached = new Promise(resolve => { entered = resolve; });
		const fence = {
			acquire: () => { entered(); return new Promise(resolve => { acquired = resolve; }); },
			heartbeat: async () => true, release: async () => {}
		};
		const runner = createTaskRunner(client, { fence, dispatchInterval: 5, recoveryInterval: 0, cleanupInterval: 0 });
		const handler = vi.fn();
		runner.register('job', handler);
		const id = await runner.enqueue('job');
		await reached;
		expect(await runner.list()).toMatchObject([{ id, status: 'running', attempts: 1 }]);

		runner.destroy();
		let ended = false;
		const end = client.end().then(() => { ended = true; });
		await new Promise(resolve => setTimeout(resolve, 20));
		expect(ended).toBe(false);
		acquired();
		await end;
		expect(await runner.list()).toMatchObject([{ id, status: 'pending', attempts: 0 }]);
		expect(handler).not.toHaveBeenCalled();
	});

	it('stops waiting after the limit, shared by everything still pending', async () => {
		vi.useFakeTimers();
		const client = createPgClient({ pool: { query: async () => ({ rows: [] }) } });
		holdPgClose(client, new Promise(() => {}));
		holdPgClose(client, new Promise(() => {}));
		holdPgClose(client, Promise.reject(new Error('refused')));
		let ended = false;
		const end = client.end().then(() => { ended = true; });
		await vi.advanceTimersByTimeAsync(PG_CLOSE_WAIT_MS - 1);
		expect(ended).toBe(false);
		await vi.advanceTimersByTimeAsync(1);
		await end;
		expect(vi.getTimerCount()).toBe(0);
	});

	it('never claims for a runner created while its client closes', async () => {
		vi.useFakeTimers();
		const client = createPgClient({ connectionString: 'postgres://127.0.0.1:1/unused', autoShutdown: false });
		const finish = {};
		holdPgClose(client, new Promise(resolve => { finish.now = resolve; }));
		const end = client.end();
		const query = vi.spyOn(client, 'query').mockResolvedValue({ rows: [] });
		const runner = createTaskRunner(client, { autoMigrate: false, dispatchInterval: 10, recoveryInterval: 10, cleanupInterval: 0 });
		runner.register('job', async () => {});
		await vi.advanceTimersByTimeAsync(100);
		expect(query).not.toHaveBeenCalled();
		finish.now();
		await end;
		runner.destroy();
	});

	it('returns at once when nothing is pending', async () => {
		vi.useFakeTimers();
		await createPgClient({ pool: { query: async () => ({ rows: [] }) } }).end();
		expect(vi.getTimerCount()).toBe(0);
	});
});
