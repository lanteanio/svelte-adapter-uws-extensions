import { describe, it, expect, vi } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPgClient } from '../helpers/mock-pg.js';

// The production bound is 50,000 topics. Lowering it here runs each store's
// real epoch cache up to its bound, so a store that went back to an unbounded
// Map would keep the evicted topic's epoch.
vi.mock('../../src/shared/caps.js', async (importOriginal) => ({
	...(await importOriginal()),
	MAX_REPLAY_EPOCH_CACHE_TOPICS: 3
}));

const { createReplay: createRedisReplay } = await import('../../src/redis/replay.js');
const { createReplay: createPgReplay } = await import('../../src/postgres/replay.js');
const { createPubSubBus } = await import('../../src/redis/pubsub.js');
const { mockPlatform } = await import('../helpers/mock-platform.js');

const STORES = [
	['redis sorted-set replay', () => createRedisReplay(mockRedisClient('epoch-zset:'), { size: 10 })],
	['redis stream replay', () => createRedisReplay(mockRedisClient('epoch-stream:'), { size: 10, storage: 'stream' })],
	['postgres replay', () => createPgReplay(mockPgClient(), { size: 10, cleanupInterval: 0 })]
];

describe('replay epoch cache is bounded in every store', () => {
	it('keeps earlier peer topics recoverable when the worker reaches the topic limit', async () => {
		const client = mockRedisClient('peer-limit:');
		const sender = createPubSubBus(client), receiver = createPubSubBus(client);
		const replay = createRedisReplay(client, { size: 10, ttlSeconds: 60 });
		const worker = mockPlatform(), origin = mockPlatform();
		const native = worker.bumpTopicEpoch('other');
		try {
			await sender.activate(origin);
			await receiver.activate(worker);
			const publisher = sender.wrap(origin);
			for (const topic of ['one', 'two', 'three']) await replay.publish(publisher, topic, 'change', 1);
			await expect.poll(() => worker.published.length).toBe(3);
			expect(worker.topicEpoch('other')).toBe(native);
			await replay.publish(publisher, 'four', 'change', 1);
			await expect.poll(() => worker.published.length).toBe(4);
			for (const topic of ['one', 'two', 'three', 'four', 'other']) expect(worker.topicEpoch(topic)).toBeUndefined();
		} finally {
			await sender.deactivate();
			await receiver.deactivate();
			replay.destroy();
		}
	});

	for (const [name, create] of STORES) {
		it(`${name}: the cache holds the bound and evicts the least recent past it`, async () => {
			const replay = create();
			try {
				// clearTopic starts a new generation and caches it, in the order
				// a, b, c. Reading 'a' makes 'b' the least recently used.
				const epochs = {};
				for (const topic of ['a', 'b', 'c']) {
					await replay.clearTopic(topic);
					epochs[topic] = replay.cachedEpoch(topic);
					expect(epochs[topic]).toBeGreaterThan(0);
				}
				expect(replay.cachedEpoch('a')).toBe(epochs.a);

				// One more topic, as a resume presenting many does.
				await replay.currentEpoch('spray');

				// 'b' left the cache, not 'a', the first one in: the synchronous
				// read falls back to the baseline while the store keeps its real
				// generation.
				expect(replay.cachedEpoch('b')).toBe(0);
				expect(await replay.currentEpoch('b')).toBe(epochs.b);
				expect(replay.cachedEpoch('a')).toBe(epochs.a);
			} finally {
				replay.destroy?.();
			}
		});
	}
});
