import { afterEach, expect, it } from 'vitest';
import { createTaskRunner, TaskEnqueueCapacityError } from '../../src/postgres/tasks.js';
import { mockPgClient } from '../helpers/mock-pg.js';
import { createMetrics } from '../../src/prometheus/index.js';

const services = [];
afterEach(() => { while (services.length) services.pop().destroy(); });
const quiet = { dispatchInterval: 0, recoveryInterval: 0, cleanupInterval: 0 };
it.each(['maxPending', 'maxPendingBytes', 'maxPendingPerTenant', 'maxPendingPerUser'])('validates %s at construction', key => {
	const client = mockPgClient();
	for (const value of [0, -1, 0.1, NaN, -Infinity, 2 ** 53, '1']) {
		expect(() => createTaskRunner(client, { ...quiet, [key]: value })).toThrow(key);
	}
	for (const value of [Infinity, null]) services.push(createTaskRunner(client, { ...quiet, [key]: value }));
});
it('returns the stable capacity error, records bounded metric labels and emits only accepted work', async () => {
	const metrics = createMetrics(), events = [];
	const service = createTaskRunner(mockPgClient(), { ...quiet, maxPendingBytes: 4, metrics, onStateChange: event => events.push(event) });
	services.push(service);
	const first = await service.enqueueOnce('work', { tenantId: null, idempotencyKey: 'key' });
	const error = await service.enqueue('work', { input: 1 }).catch(reason => reason);
	expect(error).toBeInstanceOf(TaskEnqueueCapacityError);
	expect(error).toMatchObject({ name: 'TaskEnqueueCapacityError', code: 'TASK_ENQUEUE_CAPACITY', limit: 'maxPendingBytes' });
	await expect(service.enqueueOnce('work', { tenantId: null, idempotencyKey: 'another' })).rejects.toMatchObject({ limit: 'maxPendingBytes' });
	expect(await service.enqueueOnce('work', { tenantId: null, idempotencyKey: 'key' })).toEqual(first);
	expect(await service.pendingStats()).toMatchObject({ inputBytes: 4, pending: 1 });
	expect(events).toHaveLength(1);
	expect(metrics.serialize()).toContain('tasks_enqueue_capacity_rejections_total{limit="maxPendingBytes"} 2');
	expect(metrics.serialize()).toContain('svelte_realtime_background_total{kind="task",result="rejected"} 2');
});
