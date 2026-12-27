// The server is there before Redis, as with `docker compose up`.
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { afterEach, expect, it } from 'vitest';
import { createFunctionLibrary } from '../../../src/redis/functions.js';
import { createRedisClient } from '../../../src/redis/index.js';
import { createPublishRateAggregator } from '../../../src/redis/publish-rate.js';
import { createPubSubBus } from '../../../src/redis/pubsub.js';
import { createShardedBus } from '../../../src/redis/sharded-pubsub.js';
import { createBackendClient, isClusterBackend } from '../helpers/backend.js';
import { shardedPubsub } from '../helpers/capabilities.js';
import { outageProxy } from '../helpers/outage-proxy.js';
import { captureRegistered } from '../../helpers/diagnostic-line.js';
import { mockPlatform } from '../../helpers/mock-platform.js';

const cleanup = [];
afterEach(async () => { for (const stop of cleanup.splice(0).reverse()) await stop(); });

/** A client for an address where Redis appears only with `arrive()`. */
async function early(password = '') {
	const keyPrefix = 'inttest-start:' + randomUUID() + ':';
	const direct = createBackendClient({ keyPrefix });
	cleanup.push(() => direct.quit());
	const { host, port } = direct.redis.options;
	const reserved = await outageProxy({ host, port });
	await reserved.down();
	const records = captureRegistered();
	cleanup.push(() => records.stop());
	const client = createRedisClient({ url: `redis://${password && ':' + password + '@'}127.0.0.1:${reserved.port}`, keyPrefix, autoShutdown: false });
	cleanup.push(() => client.quit());
	return {
		client,
		seen: id => records.ids().filter(seen => seen === id).length,
		async arrive() {
			const proxy = await outageProxy({ host, port }, reserved.port);
			cleanup.push(() => proxy.down());
		}
	};
}
/** A platform while `init` runs, or after it. */
const platform = (ready) => Object.create(mockPlatform(), { ready: { value: ready } });
const track = (promise) => {
	const seen = { state: 'pending' };
	promise.then(() => { seen.state = 'done'; }, (err) => { seen.state = err.code ?? err.message; });
	return seen;
};
const buses = [['the pub/sub bus', createPubSubBus], ['the sharded bus', createShardedBus], ['the publish-rate aggregator', createPublishRateAggregator]];

it.skipIf(isClusterBackend()).each(buses)('%s waits for Redis in init and then runs', async (_name, create) => {
	const { client, seen, arrive } = await early();
	const bus = create(client), start = track(bus.activate(platform(false)));
	await delay(1500);
	expect(start.state).toBe('pending');
	expect(seen('EXTENSIONS-ERR-REDIS-START-WAITING')).toBe(1);
	await arrive();
	const supported = create !== createShardedBus || shardedPubsub;
	await expect.poll(() => start.state, { timeout: 5000 }).toBe(supported ? 'done' : 'SHARDED_REDIS_VERSION_UNSUPPORTED');
	expect(seen('EXTENSIONS-ERR-REDIS-START-WAITING')).toBe(1);
	expect(seen('redis.start.continued')).toBe(supported ? 1 : 0);
	await bus.deactivate();
});

it.skipIf(isClusterBackend())('the pub/sub bus receives once Redis is there', async () => {
	const { client, arrive } = await early();
	const receiver = platform(false), bus = createPubSubBus(client);
	const start = bus.activate(receiver);
	await delay(300);
	await arrive();
	await start;
	await client.redis.publish('uws:pubsub', JSON.stringify({ instanceId: 'other', topic: 'room', event: 'said', data: 1 }));
	await expect.poll(() => receiver.published.map(({ event }) => event)).toContain('said');
	await bus.deactivate();
});

it.skipIf(isClusterBackend()).each(buses)('%s still reports the failure at once after init', async (_name, create) => {
	const { client, seen } = await early();
	const bus = create(client), begun = Date.now();
	await expect(bus.activate(platform(true))).rejects.toMatchObject({ code: 'CONNECTION_FAILED' });
	expect(Date.now() - begun).toBeLessThan(5000);
	expect(seen('EXTENSIONS-ERR-REDIS-START-WAITING')).toBe(0);
	await bus.deactivate();
});

it.skipIf(isClusterBackend()).each(buses)('%s rejects a password that Redis does not take', async (_name, create) => {
	const { client, arrive } = await early('wrong');
	await arrive();
	const bus = create(client);
	await expect(bus.activate(platform(false))).rejects.toThrow(/WRONGPASS|authentication refused/);
	await bus.deactivate();
});

it.skipIf(isClusterBackend()).each(buses)('%s ends the wait with deactivate() and with quit()', async (_name, create) => {
	const { client } = await early();
	const bus = create(client), first = track(bus.activate(platform(false)));
	await delay(200);
	await bus.deactivate();
	await expect.poll(() => first.state).toBe('BUS_DEACTIVATED');
	const second = track(bus.activate(platform(false)));
	await delay(200);
	await client.quit();
	await expect.poll(() => second.state).not.toBe('pending');
});

it.skipIf(isClusterBackend())('a function library loads as soon as Redis is there', async () => {
	const { client, arrive } = await early();
	const library = createFunctionLibrary(client, "#!lua name=inttest_start\nredis.register_function('inttest_start_v', function() return 7 end)");
	const load = track(library.load());
	await delay(300);
	expect(load.state).toBe('pending');
	await arrive();
	if (!shardedPubsub) {
		// Function libraries and sharded subscriptions both require Redis 7.
		await expect.poll(() => load.state, { timeout: 5000 }).toMatch(/requires Redis 7 or newer/);
		return;
	}
	await expect.poll(() => load.state, { timeout: 5000 }).toBe('done');
	expect(await library.call('inttest_start_v')).toBe(7);
	await library.delete();
});
