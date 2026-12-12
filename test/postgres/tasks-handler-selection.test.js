import { afterEach, describe, expect, it, vi } from 'vitest';
import { createTaskRunner } from '../../src/postgres/tasks.js';
import { createPoolOperations } from '../../src/postgres/_pool-operations.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { mockPgClient } from '../helpers/mock-pg.js';

const runners = [];
afterEach(() => { for (const runner of runners.splice(0)) runner.destroy(); resetRuntimeEnv(); });
function setup(options = {}, clock) {
	const ticks = new Map();
	setRuntimeEnv({ clock, timers: {
		setInterval: (fn, ms) => { ticks.set(ms, fn); return { unref() {} }; },
		clearInterval: () => {}
	} });
	const client = mockPgClient();
	const runner = createTaskRunner(client, {
		dispatchInterval: 1000, recoveryInterval: 2000, cleanupInterval: 0,
		dispatchBatchSize: 1, recoveryBatchSize: 1, ...options
	});
	runners.push(runner);
	return { client, runner, ticks };
}

describe('task claims select compatible handlers before their batch limit', () => {
	it('does no dispatch or recovery query when no handlers are registered', async () => {
		const { client, runner, ticks } = setup();
		// Construction starts schema readiness independently of sweeps.
		await runner.ready();
		const query = vi.spyOn(client, 'query');
		await ticks.get(1000)();
		await ticks.get(2000)();
		expect(query).not.toHaveBeenCalled();
	});

	it('stops before claiming work if shutdown interrupts dispatch scope selection', async () => {
		const { client, runner, ticks } = setup();
		const handler = vi.fn();
		runner.register('local', handler);
		const id = await runner.enqueue('local');
		const query = client.query.bind(client);
		const spy = vi.spyOn(client, 'query').mockImplementation(async (...args) => {
			const result = await query(...args);
			if (args[0]?.name === 'tasks_claim_scopes_svti_tasks') runner.destroy();
			return result;
		});
		await ticks.get(1000)();
		expect(spy.mock.calls.map(([q]) => q.name)).toEqual(['tasks_claim_scopes_svti_tasks']);
		expect(client._getTaskRows().get(id)).toMatchObject({ status: 'pending', attempts: 0 });
		expect(handler).not.toHaveBeenCalled();
	});

	it.each([false, true])('returns an unstarted claim after an expired external fence wait, successor owns it: %s', async successor => {
		let now = 0;
		const events = [];
		const acquired = Promise.withResolvers();
		const fence = { acquire: vi.fn(() => acquired.promise), heartbeat: vi.fn(), release: vi.fn() };
		const { client, runner, ticks } = setup({ fence, onStateChange: e => events.push(e) }, { monotonic: () => now });
		const handler = vi.fn();
		runner.register('local', handler);
		const id = await runner.enqueue('local');
		await ticks.get(1000)();
		const row = client._getTaskRows().get(id);
		const token = row.fence;
		expect(fence.acquire).toHaveBeenCalledOnce();
		runner.destroy();
		now += 70000;
		if (successor) Object.assign(row, { fence: 'successor', attempts: 2 });
		acquired.resolve();
		await vi.waitFor(() => expect(fence.release).toHaveBeenCalledExactlyOnceWith(id, token));
		expect(handler).not.toHaveBeenCalled();
		expect(row).toMatchObject(successor
			? { status: 'running', fence: 'successor', attempts: 2 }
			: { status: 'pending', attempts: 0 });
		const returned = events.filter(e => e.oldStatus === 'running');
		if (successor) expect(returned).toEqual([]);
		else expect(returned).toMatchObject([{ taskId: id, newStatus: 'pending', attempt: 0 }]);
	});

	it.each(['resolve', 'reject', 'listener'])('returns all unstarted dispatch claims through one pool slot on shutdown (%s)', async mode => {
		const gate = Promise.withResolvers();
		const fence = { acquire: vi.fn(() => gate.promise), heartbeat: vi.fn(), release: vi.fn() };
		const events = [];
		let claimed = 0;
		const { client, runner, ticks } = setup({
			dispatchBatchSize: 6, recoveryInterval: 0, fence: mode === 'listener' ? undefined : fence,
			onStateChange(event) {
				events.push(event);
				if (event.newStatus === 'running' && ++claimed === 3 && mode === 'listener') runner.destroy();
			}
		});
		const handler = vi.fn();
		runner.register('local', handler);
		const ids = [];
		for (let i = 0; i < 6; i++) ids.push(await runner.enqueue('local'));
		const query = client.query.bind(client);
		client.query = createPoolOperations({
			async query(...args) {
				if (args[0]?.name === 'tasks_release_claims_svti_tasks') await new Promise(resolve => setImmediate(resolve));
				return query(...args);
			}
		}, 1, undefined, e => e).query;
		await ticks.get(1000)();
		if (mode !== 'listener') {
			expect(fence.acquire).toHaveBeenCalledTimes(ids.length);
			runner.destroy();
			if (mode === 'reject') gate.reject(new Error('acquire failed'));
			else gate.resolve();
		}
		await vi.waitFor(() => {
			for (const id of ids) expect(client._getTaskRows().get(id)).toMatchObject({ status: 'pending', attempts: 0 });
		});
		expect(handler).not.toHaveBeenCalled();
		for (const taskId of ids) expect(events.filter(e => e.taskId === taskId)).toMatchObject([
			{ oldStatus: null, newStatus: 'pending', attempt: 0 },
			{ oldStatus: 'pending', newStatus: 'running', attempt: 1 },
			{ oldStatus: 'running', newStatus: 'pending', attempt: 0 }
		]);
	});

	it.each(['pending', 'running'])('leaves unsupported %s rows unchanged and runs compatible work behind them', async (status) => {
		const { client, runner, ticks } = setup();
		runner.register('local', async ({ input }) => input);
		const unknown = [];
		for (let i = 0; i < 30; i++) unknown.push(await runner.enqueue('other-tier', { input: i }));
		const known = await runner.enqueue('local', { input: 'done' });
		const rows = client._getTaskRows();
		for (const [i, id] of [...unknown, known].entries()) {
			const row = rows.get(id);
			row.created_at = Date.now() - 60000 + i;
			if (status === 'running') {
				row.status = status;
				row.attempts = 3;
				row.fence_expires_at = Date.now() - 60000 + i;
			}
		}
		const before = unknown.map(id => structuredClone(rows.get(id)));
		const sweep = ticks.get(status === 'pending' ? 1000 : 2000);
		for (let i = 0; i < 4; i++) await sweep();
		await vi.waitFor(() => expect(rows.get(known).status).toBe('committed'));
		expect(rows.get(known).result).toBe('done');
		expect(unknown.map(id => rows.get(id))).toEqual(before);
		const listed = await runner.list({ name: 'other-tier', status, limit: 100 });
		expect(listed).toHaveLength(30);
		expect(listed.every(row => row.attempts === (status === 'pending' ? 0 : 3))).toBe(true);

		// Restoring this handler makes its existing rows eligible without
		// recreating input, changing task IDs, or another worker expiring a fence.
		runner.register('other-tier', async ({ input }) => input);
		await sweep();
		await vi.waitFor(() => expect(rows.get(unknown[0]).status).toBe('committed'));
		expect(rows.get(unknown[0]).attempts).toBe(status === 'pending' ? 1 : 4);
	});
});
