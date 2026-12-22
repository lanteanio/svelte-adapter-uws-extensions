import { randomUUID } from 'node:crypto';
import { setTimeout as wait } from 'node:timers/promises';
import Redis from 'ioredis';
import { expect, it } from 'vitest';
import { createRedisClusterClient } from '../../../src/redis/index.js';
import { createTopicBroadcast } from '../../../src/redis/topic-broadcast.js';
import { clusterClient } from '../helpers/cluster-client.js';
import { outageProxy } from '../helpers/outage-proxy.js';

// The listening instance reaches every node through a proxy. The other one
// connects directly, so nothing it does can repair the listener.
it.each([
	['keeps reconnecting', () => 200],
	['gives up while the nodes are away', (times) => times > 3 ? null : 100]
])('an instance that starts while every node is away answers once they are back (client %s)', async (_name, subscriberRetry) => {
	const natMap = JSON.parse(process.env.INTEGRATION_REDIS_CLUSTER_NAT_MAP);
	const keyPrefix = 'start-' + randomUUID() + ':';
	const proxies = [];
	const cleanups = [];
	try {
		for (const address of Object.keys(natMap)) {
			const proxy = await outageProxy(natMap[address]);
			proxies.push(proxy);
			natMap[address] = { host: proxy.host, port: proxy.port };
		}
		for (const proxy of proxies) proxy.cut();
		const redis = new Redis.Cluster(proxies.map(({ host, port }) => ({ host, port })), { natMap, clusterRetryStrategy: () => 200 });
		redis.on('error', () => {});
		const client = createRedisClusterClient(redis, { keyPrefix, autoShutdown: false });
		const duplicate = client.duplicate;
		client.duplicate = (options) => duplicate.call(client, { ...options, clusterRetryStrategy: subscriberRetry });
		cleanups.push(() => client.quit());
		const listener = createTopicBroadcast(client);
		cleanups.push(() => listener.destroy());
		listener.onRequest(async () => ['listener']);
		await wait(3000);

		for (const proxy of proxies) proxy.restore();
		const peer = createRedisClusterClient(clusterClient(), { keyPrefix, autoShutdown: false });
		cleanups.push(() => peer.quit());
		const origin = createTopicBroadcast(peer);
		cleanups.push(() => origin.destroy());
		await expect.poll(
			() => origin.broadcast('room', 'ping', null, { timeoutMs: 200 }),
			{ timeout: 15000, interval: 100 }
		).toEqual(['listener']);
	} finally {
		for (const cleanup of cleanups.reverse()) await cleanup();
		for (const proxy of proxies) await proxy.down();
	}
}, 40000);
