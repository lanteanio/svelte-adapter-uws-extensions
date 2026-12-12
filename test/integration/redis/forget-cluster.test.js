import { randomUUID } from 'node:crypto';
import { expect } from 'vitest';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { exerciseWorkers, realtimeTest, server, workers } from '../helpers/forget-cluster-workers.js';

realtimeTest('confirms all Redis erasure slots after polling, pause, death and late startup', async () => {
	const { createRedisForgetClusterStore } = await import(new URL('./server/forget-cluster-redis.js', server).href);
	const namespace = randomUUID();
	const client = createBackendClient({ keyPrefix: 'inttest-forget:' + namespace + ':' });
	const store = createRedisForgetClusterStore(client.redis, { namespace, workers });
	const prefix = 'svelte-realtime:{forget:' + namespace + '}:';
	try {
		await client.redis.set(client.key('profile:target'), 'present');
		const job = await exerciseWorkers(store, { namespace, backend: 'redis' }, async id => {
			expect(await client.redis.hexists(prefix + 'intents', id)).toBe(1);
		});
		expect(await client.redis.hexists(prefix + 'intents', job)).toBe(0);
		expect(await client.redis.ttl(prefix + 'receipt:' + job)).toBeGreaterThan(0);
		expect(await client.redis.get(client.key('purges'))).toBe('1');
		expect(await client.redis.exists(client.key('profile:target'))).toBe(0);
	} finally {
		try {
			await resetBackendKeys(client, prefix + '*');
			await resetBackendKeys(client);
		} finally { await client.quit(); }
	}
}, 60000);
