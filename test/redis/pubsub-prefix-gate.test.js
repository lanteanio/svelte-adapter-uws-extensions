import { describe, expect, it } from 'vitest';
import * as subscriptions from 'svelte-adapter-uws/subscriptions';
import { runSim } from 'svelte-adapter-uws/sim';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { mockRedisClient } from '../../src/testing/mock-redis.js';

describe.skipIf(typeof subscriptions.registerPrefixSubscribeGate !== 'function')('bus platform prefix gates', () => {
	it.each([
		['redisbus', createPubSubBus],
		['shardedbus', createShardedBus]
	])('%s preserves rewrites and denial through subscribe and checkSubscribe', async (name, createBus) => {
		const prefix = '@' + name + '/';
		const lanes = [], logicalTopics = [];
		subscriptions.registerPrefixSubscribeGate(prefix, async (_ws, topic, { lane }) => {
			lanes.push(lane);
			const name = topic.slice(prefix.length);
			if (name === 'archived') return { allow: false, reason: 'GONE' };
			if (name === 'invalid') return 'board:\ninvalid';
			return 'board:' + name;
		});
		await runSim({
			handler: {
				subscribe(_ws, topic) {
					logicalTopics.push(topic);
					return topic === 'board:active';
				}
			},
			async scenario(api) {
				const client = api.connect();
				await api.advance();
				const ws = client.serverWs;
				const platform = createBus(mockRedisClient()).wrap(api.server.platform);
				expect(await platform.subscribe(ws, prefix + 'active')).toBeNull();
				expect(await platform.checkSubscribe(ws, prefix + 'active', { requireGrant: true })).toBeNull();
				expect(await platform.subscribe(ws, prefix + 'archived')).toBe('GONE');
				expect(await platform.checkSubscribe(ws, prefix + 'archived')).toBe('GONE');
				expect(await platform.subscribe(ws, prefix + 'invalid')).toBe('FORBIDDEN');
				expect(ws.isSubscribed(prefix + 'active')).toBe(true);
				expect(ws.isSubscribed('board:active')).toBe(false);
				expect(ws.isSubscribed(prefix + 'archived')).toBe(false);
				expect(ws.isSubscribed(prefix + 'invalid')).toBe(false);
				client.close();
				await api.advance();
			}
		});
		expect(logicalTopics).toEqual(['board:active', 'board:active']);
		expect(lanes).toEqual(['platform', 'observer', 'platform', 'check', 'platform']);
	});
});
