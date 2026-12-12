import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { Worker } from 'node:worker_threads';
import { expect, it } from 'vitest';
import { createBackendClient } from '../helpers/backend.js';
import { shardedPubsub } from '../helpers/capabilities.js';

for (const sharded of [false, true]) {
	it.skipIf(sharded && !shardedPubsub)(`${sharded ? 'sharded' : 'standard'} bus suppresses process echoes in both workers`, async () => {
		const processId = randomUUID();
		const channel = 'echo:' + randomUUID() + ':';
		const client = createBackendClient();
		const workers = Array.from({ length: 2 }, () => new Worker(new URL('../fixtures/process-echo.mjs', import.meta.url), {
			workerData: { totalWorkers: 2, sharded, channel, processId }
		}));
		try {
			const signal = AbortSignal.timeout(20000);
			const replies = () => Promise.all(workers.map(worker => once(worker, 'message', { signal })));
			expect(await replies()).toEqual([['ready'], ['ready']]);
			const publish = (id, event) => {
				const message = JSON.stringify({ instanceId: randomUUID(), processId: id, topic: 'room', event, data: 1, s: false });
				return sharded ? client.redis.spublish(channel + 'room', message) : client.redis.publish(channel, message);
			};
			// The last frame on the same connection confirms both earlier frames were processed.
			const send = async () => {
				await publish(processId, 'local');
				await publish(undefined, 'legacy');
				await publish(randomUUID(), 'remote');
			};
			const [deliveries] = await Promise.all([replies(), send()]);
			const expected = ['local', 'legacy', 'remote'];
			expect(deliveries).toEqual([[expected], [expected]]);
		} finally {
			await Promise.all(workers.map(worker => worker.terminate()));
			await client.quit();
		}
	});
}
