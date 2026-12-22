// A real server of its own is stopped while an instance starts, then started.
import { afterEach, beforeEach, expect, it } from 'vitest';
import { restartableServer } from '../helpers/restartable-server.js';
import { createRedisClient } from '../../../src/redis/index.js';
import { createSmoothCluster } from '../../../src/redis/smooth-cluster.js';
import { captureRegistered } from '../../helpers/diagnostic-line.js';

const TOPIC = '__smooth:arena';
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
	const coordinator = createSmoothCluster(client, options);
	cleanups.push(async () => { coordinator.destroy(); await client.quit(); });
	return { client, coordinator };
}

it.each([
	['every room', {}],
	['listed rooms', { roomTopics: [TOPIC] }]
])('an instance that only watches receives soon after Redis is back (%s)', async (_label, options) => {
	await server.stop();
	let attempts = 0;
	const failedTwice = Promise.withResolvers();
	const watcher = instance({ ...options, onError: () => { if (++attempts === 2) failedTwice.resolve(); } });
	const seen = [];
	let gaps = 0;
	watcher.coordinator.onMessage({
		onBroadcast: (_topic, _event, data) => { seen.push(data); },
		onRelayGap: () => { gaps++; }
	});
	await failedTwice.promise;

	await server.start();
	const owner = instance(options);
	await owner.client.redis.ping();
	const { epoch } = await owner.coordinator.acquireOwner(TOPIC);
	let seq = 0;
	await expect.poll(() => {
		owner.coordinator.relayBroadcast(TOPIC, 'update', { x: 1 }, '', ++seq, epoch);
		return seen[0];
	}, { timeout: 10000, interval: 100 }).toEqual({ x: 1 });
	expect(gaps).toBe(1);
}, 60000);
