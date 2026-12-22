// A real server of its own is stopped while an instance starts, then started.
import { afterEach, beforeEach, expect, it } from 'vitest';
import { restartableServer } from '../helpers/restartable-server.js';
import { createRedisClient } from '../../../src/redis/index.js';
import { createTopicBroadcast } from '../../../src/redis/topic-broadcast.js';
import { createShardedBus } from '../../../src/redis/sharded-pubsub.js';
import { captureRegistered } from '../../helpers/diagnostic-line.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { shardedPubsub } from '../helpers/capabilities.js';

let server, sink;
const cleanups = [];

beforeEach(async () => {
	sink = captureRegistered();
	server = await restartableServer();
	await server.start();
});
afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
	await server.remove();
	sink.stop();
});

function instance(options) {
	const client = createRedisClient({ url: server.url, keyPrefix: 'int-restart:', autoShutdown: false });
	client.redis.on('error', () => {});
	const coordinator = createTopicBroadcast(client, options);
	cleanups.push(async () => { await coordinator.destroy(); await client.quit(); });
	return { client, coordinator };
}

it.each(shardedPubsub ? ['alone', 'next to a sharded bus'] : ['alone'])('an instance that starts while Redis is away answers soon after it is back (%s)', async (setup) => {
	await server.stop();
	let attempts = 0;
	const failedTwice = Promise.withResolvers();
	const listener = instance({ onError: () => { if (++attempts === 2) failedTwice.resolve(); } });
	listener.coordinator.onRequest(async () => ['listener']);
	const bus = setup === 'alone' ? null : createShardedBus(listener.client);
	if (bus) await expect(bus.activate(mockPlatform())).rejects.toThrow();
	await failedTwice.promise;

	await server.start();
	const origin = instance();
	await origin.client.redis.ping();
	await expect.poll(
		() => origin.coordinator.broadcast('room', 'ping', null, { timeoutMs: 200 }),
		{ timeout: 10000, interval: 100 }
	).toEqual(['listener']);
	if (bus) {
		await bus.activate(mockPlatform());
		await bus.deactivate();
	}
}, 60000);
