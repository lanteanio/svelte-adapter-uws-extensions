import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { expect, it } from 'vitest';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { TEST_PLATFORM_CONTRACT } from 'svelte-adapter-uws/platform-contract';
import { createRedisClusterClient } from 'svelte-adapter-uws-extensions/redis';
import { createPubSubBus } from 'svelte-adapter-uws-extensions/redis/pubsub';
import { createShardedBus } from 'svelte-adapter-uws-extensions/redis/sharded-pubsub';
import { shardedPubsub } from '../helpers/capabilities.js';
import { clusterClient, wrapByHand } from '../helpers/cluster-client.js';
import { slotOwner } from '../helpers/cluster-reshard.js';
import { namedPubsubClients } from '../helpers/named-pubsub.js';
import { keySlot } from '../../../src/shared/cluster.js';

for (const mode of ['ordinary', 'tagged', 'untagged']) {
	const sharded = mode !== 'ordinary';
	it.skipIf(sharded && !shardedPubsub)(mode + ' delivery survives a subscriber disconnect with node retries', async () => {
		const name = 'receiver-' + randomUUID();
		const keyPrefix = 'drv:';
		const root = clusterClient({
			clusterNodeRetryStrategy: () => 60,
			...(mode === 'tagged' ? { keyPrefix } : {}),
			redisOptions: { connectionName: name, ...(mode === 'untagged' ? { keyPrefix } : {}) }
		});
		const client = sharded ? wrapByHand(root, 'chat:') : createRedisClusterClient(root, { keyPrefix: 'chat:', autoShutdown: false });
		const channel = client.key(name + ':');
		const createBus = () => sharded
			? createShardedBus(client, { channelPrefix: channel, platformContract: TEST_PLATFORM_CONTRACT })
			: createPubSubBus(client, { channel, platformContract: TEST_PLATFORM_CONTRACT });
		const bus = createBus();
		const sender = createBus();
		const peer = clusterClient();
		let server, source;
		try {
			source = await createTestServer({ handler: {} });
			await Promise.all([peer.ping(), client.redis.ping()]);
			const slots = await peer.cluster('SLOTS');
			// A tag hides a routing mistake. Also exercise a channel whose
			// unprefixed form would send SSUBSCRIBE to a different primary.
			const topic = mode === 'untagged'
				? Array.from({ length: 256 }, (_, i) => 'room' + i).find(t =>
					slotOwner(slots, keySlot(channel + t)) !== slotOwner(slots, keySlot(keyPrefix + channel + t)))
				: '{room}';
			expect(topic).toBeDefined();
			server = await createTestServer({ handler: {
				open(socket, ctx) { ctx.platform.subscribe(socket, topic); }
			} });
			await bus.activate(server.platform);
			if (sharded) await bus.follow(topic);
			const ws = server.track(new WebSocket(server.wsUrl));
			const received = [];
			ws.on('message', (raw, binary) => {
				if (binary) return;
				const frame = JSON.parse(raw.toString());
				if (frame.topic === topic && frame.event === 'msg') received.push(frame.data);
			});
			await once(ws, 'open');
			const message = JSON.stringify({ instanceId: 'peer', topic, event: 'msg', data: 'before' });
			if (sharded) expect(await peer.spublish(keyPrefix + channel + topic, message)).toBe(1);
			else await peer.publish(channel, message);
			await expect.poll(() => received.slice()).toEqual(['before']);

			const subscribers = () => namedPubsubClients(peer.nodes(), name);
			const initial = await subscribers();
			expect(initial).toHaveLength(1);
			const [{ server: node, id }] = initial;
			expect(await node.call('CLIENT', 'KILL', 'ID', id)).toBe(1);
			await expect.poll(async () => {
				const current = await subscribers();
				return current.length === 1 && (current[0].server !== node || current[0].id !== id);
			}, { timeout: 5000 }).toBe(true);
			// Publish through the configured driver too, with no subscriptions
			// on the source server that could account for local delivery.
			sender.wrap(source.platform).publish(topic, 'msg', 'after', { seq: false });
			await expect.poll(() => received.slice()).toEqual(['before', 'after']);
			if (sharded) {
				await bus.unfollow(topic);
				expect(await peer.spublish(keyPrefix + channel + topic, 'unused')).toBe(0);
			}
			await bus.deactivate();
			await expect.poll(subscribers).toHaveLength(0);
			expect(typeof client.redis.nodes()[0].options.retryStrategy).toBe('function');
		} finally {
			await bus.deactivate();
			await sender.deactivate();
			await source?.close();
			await server?.close();
			await Promise.all([client.quit(), peer.quit()]);
		}
	});
}
