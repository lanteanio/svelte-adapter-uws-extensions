import { afterEach, beforeAll, expect, it } from 'vitest';
import { WebSocket } from 'ws';
import { definePlatformContract, TEST_PLATFORM_CONTRACT } from 'svelte-adapter-uws/platform-contract';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { mockRedisClient } from '../../src/testing/mock-redis.js';
import { mockPlatform } from '../../src/testing/mock-platform.js';

const cleanups = [];
let createTestServer;

beforeAll(async () => {
	({ createTestServer } = await import('svelte-adapter-uws/testing'));
}, 60_000);

afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

for (const [name, create] of [['pub/sub', createPubSubBus], ['sharded', createShardedBus]]) {
	it(`delivers relayed ${name} batches of one past the receiver's own egress limit`, async () => {
		const server = await createTestServer({
			egress: { windowMs: 60_000, topic: { messages: 3 } },
			handler: { open(ws) { ws.subscribe('room'); } }
		});
		cleanups.push(() => server.close());
		const client = mockRedisClient();
		const receiver = create(client, { platformContract: TEST_PLATFORM_CONTRACT });
		const sender = create(client);
		const ws = new WebSocket(server.wsUrl);
		const received = [];
		ws.on('message', (raw) => {
			const frame = JSON.parse(raw);
			for (const entry of frame.type === 'batch' ? frame.events : [frame]) {
				if (entry.event === 'tick') received.push(entry.data);
			}
		});
		await new Promise((resolve, reject) => { ws.once('open', resolve); ws.once('error', reject); });
		cleanups.push(() => ws.close());
		await receiver.activate(server.platform);
		cleanups.push(() => receiver.deactivate());
		if (create === createShardedBus) await receiver.follow('room');

		const publisher = sender.wrap(mockPlatform());
		for (let i = 0; i < 8; i++) {
			publisher.publishBatched([{ topic: 'room', event: 'tick', data: i, options: { seq: false } }]);
		}
		await expect.poll(() => received.length, { timeout: 5_000 }).toBe(8);
		expect(received).toEqual([0, 1, 2, 3, 4, 5, 6, 7]);
	});
}

// Older adapters do not declare deliverReceivedBatch. Declare it here so the batch
// route runs whatever adapter version is installed.
const withBatchReceiver = definePlatformContract({
	schemaVersion: 1,
	adapter: 'extensions-test-alternate',
	members: { ...TEST_PLATFORM_CONTRACT.members, deliverReceivedBatch: { kind: 'function', context: 'worker' } }
});

for (const [name, create] of [['pub/sub', createPubSubBus], ['sharded', createShardedBus]]) {
	it(`${name}: a relayed batch of two goes to deliverReceivedBatch, a batch of one to deliverReceived`, async () => {
		const client = mockRedisClient();
		const bus = create(client, { platformContract: withBatchReceiver });
		const platform = mockPlatform();
		const calls = [];
		const batch = platform.deliverReceivedBatch;
		const single = platform.deliverReceived;
		platform.deliverReceivedBatch = function (messages, options) { calls.push(['batch', messages.map((m) => m.data), options]); return batch.call(this, messages, options); };
		platform.deliverReceived = function (topic, event, data, options) { calls.push(['single', data]); return single.call(this, topic, event, data, options); };
		platform.publishBatched = () => calls.push(['publishBatched']);
		await bus.activate(platform);
		cleanups.push(() => bus.deactivate());
		if (create === createShardedBus) await bus.follow('room');
		const sender = create(client).wrap(mockPlatform());
		sender.publishBatched([{ topic: 'room', event: 'e', data: 1 }, { topic: 'room', event: 'e', data: 2 }], { compress: true });
		sender.publishBatched([{ topic: 'room', event: 'e', data: 3 }]);
		await expect.poll(() => calls.length).toBe(2);
		expect(calls).toEqual([['batch', [1, 2], { compress: true }], ['single', 3]]);
	});
}
