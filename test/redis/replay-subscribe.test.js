import { describe, expect, it, vi } from 'vitest';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';

for (const [name, create] of [['pub/sub', createPubSubBus], ['sharded', createShardedBus]]) {
	describe(name + ' replay subscriptions', () => {
		it('primes the wire topic after a grant and refreshes it even on a cache hit', async () => {
			const bus = create(mockRedisClient());
			const platform = mockPlatform();
			const ws = {};
			const currentEpoch = vi.fn().mockResolvedValueOnce(7).mockResolvedValueOnce(23);
			platform.replay = { currentEpoch, cachedEpoch: () => 6 };
			const sync = vi.fn();
			platform[Symbol.for('adapter-uws.platform.sync-topic-epoch')] = sync;
			const ctx = { platform, wireTopic: 'room:1' };
			try {
				await bus.activate(platform);
				const { subscribe } = bus.hooks;
				expect(subscribe[Symbol.for('adapter-uws.hook.side-effect-only')]).toBe(true);
				await subscribe(ws, 'room', { ...ctx, authorizationOnly: true });
				await subscribe(ws, 'room', { ...ctx, wireTopic: '__internal' });
				expect(currentEpoch).not.toHaveBeenCalled();
				await subscribe(ws, 'room', ctx);
				await subscribe(ws, 'room', ctx);
				expect(currentEpoch.mock.calls).toEqual([['room:1'], ['room:1']]);
				expect(sync.mock.calls).toEqual([['room:1', 7], ['room:1', 23]]);
			} finally { await bus.deactivate(); }
		});
	});
}

it('rolls back only newly followed shards when a replay read fails', async () => {
	const client = mockRedisClient();
	const bus = createShardedBus(client);
	const platform = mockPlatform();
	const ws = {};
	const epoch = vi.fn(async t => {
		if (t === 'fail') throw new Error('store unavailable');
		return 17;
	});
	platform.replay = { currentEpoch: epoch, cachedEpoch: () => 17 };
	try {
		await bus.activate(platform);
		await bus.hooks.subscribe(ws, 'keep', { platform });
		const channels = client._pubsubHandlers.at(-1).shardedChannels;
		await expect(bus.hooks.subscribe(ws, 'fail', { platform })).rejects.toThrow('store unavailable');
		expect([...channels]).toEqual(['uws:sharded:keep']);
		await expect(bus.hooks.subscribeBatch(ws, ['keep', 'a', 'b'], {
			platform, wireTopics: ['keep', 'new', 'fail']
		})).rejects.toThrow('store unavailable');
		expect([...channels]).toEqual(['uws:sharded:keep']);
		await bus.hooks.close(ws);
		expect(channels.size).toBe(0);
	} finally { await bus.deactivate(); }
});

it('shares overlapping reads of one topic and bounds simultaneous store work across sockets', async () => {
	const bus = createPubSubBus(mockRedisClient());
	const gate = Promise.withResolvers();
	let running = 0, peak = 0;
	const currentEpoch = vi.fn(async () => {
		peak = Math.max(peak, ++running);
		await gate.promise;
		running--;
		return 14;
	});
	const platform = { replay: { currentEpoch, cachedEpoch: () => 14 } };
	const joins = Array.from({ length: 128 }, (_, i) => bus.hooks.subscribe({}, String(i % 64), { platform }));
	gate.resolve();
	await Promise.all(joins);
	expect(currentEpoch).toHaveBeenCalledTimes(64);
	expect(peak).toBeLessThanOrEqual(16);
	await bus.deactivate();
});
