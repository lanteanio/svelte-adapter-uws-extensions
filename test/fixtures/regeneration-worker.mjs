import { createIdempotencyStore } from 'svelte-adapter-uws-extensions/redis/idempotency';
import { coalesceRegeneration } from '../../docs/examples/redis-regeneration.mjs';
import { createBackendClient } from '../integration/helpers/backend.js';

const client = createBackendClient({ keyPrefix: process.argv[2] });
const started = Promise.withResolvers();
const finish = Promise.withResolvers();
process.on('message', message => {
	if (message === 'start') started.resolve();
	if (message === 'finish') finish.resolve();
});

try {
	await client.redis.ping();
	const store = createIdempotencyStore(client, { keyPrefix: 'render-sharing:v1:', acquireTtl: 10, ttlSeconds: 3 });
	let first = true;
	const run = coalesceRegeneration({
		async acquire(key) {
			const slot = await store.acquire(key);
			if (first) {
				first = false;
				process.send({ kind: slot.acquired ? 'owner' : slot.pending ? 'pending' : 'hit' });
			}
			return slot;
		}
	}, { waitMs: 8000 });
	process.send({ kind: 'ready' });
	await started.promise;
	const values = await Promise.all(Array.from({ length: 12 }, () => run('shared-page', async () => {
		await client.redis.incr(client.key('regenerations'));
		await finish.promise;
		return { html: '<main>Shared result</main>', producer: process.pid };
	})));
	process.send({ kind: 'result', values });
} catch (error) {
	process.send({ kind: 'error', message: error.message });
	process.exitCode = 1;
} finally {
	await client.quit();
	process.disconnect();
}
