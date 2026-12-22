import { describe, expect, it } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';

const RECEIVED_COALESCED = Symbol.for('svelte-realtime.received-coalesced.v1');

describe.each([
	['pubsub', createPubSubBus, createShardedBus],
	['sharded', createShardedBus, createPubSubBus]
])('%s bus: coalesced values received from a peer', (_name, createBus, createOther) => {
	async function pair(receiving = (platform) => platform) {
		const client = mockRedisClient();
		const source = mockPlatform();
		const target = mockPlatform();
		const sender = createBus(client);
		const receiver = createBus(client);
		await sender.activate(source);
		await receiver.activate(receiving(target, client));
		await receiver.follow?.('prices');
		const relay = async (price) => {
			sender.wrap(source).relayCoalesced('prices', 'tick', price, 'btc');
			await new Promise((resolve) => setTimeout(resolve, 5));
		};
		return { source, target, relay, close: () => Promise.all([sender.deactivate(), receiver.deactivate()]) };
	}

	function observe(platform) {
		const seen = [];
		platform[RECEIVED_COALESCED] = (...args) => { seen.push(args); };
		return seen;
	}

	it('hands each value to the hook once, whatever the number of subscribers', async () => {
		const { source, target, relay, close } = await pair();
		const seen = observe(target);
		const echoed = observe(source);
		try {
			for (const sockets of [0, 1, 2]) {
				target.reset();
				target.forEachSubscriber = (_topic, fn) => { for (let id = 0; id < sockets; id++) fn({ id }); };
				await relay({ sockets });
				expect(target.sentCoalesced).toHaveLength(sockets);
				expect(seen.splice(0)).toEqual([['prices', 'tick', { sockets }]]);
			}
			expect(echoed).toEqual([]);
			expect(target.published).toEqual([]);
		} finally { await close(); }
	});

	it('reaches a hook installed on either side of a platform wrapped by the other bus', async () => {
		let wrapped;
		const { target, relay, close } = await pair((platform, client) => (wrapped = createOther(client).wrap(platform)));
		try {
			for (const platform of [target, wrapped]) {
				const seen = observe(platform);
				await relay(7);
				expect(seen).toEqual([['prices', 'tick', 7]]);
			}
		} finally { await close(); }
	});
});
