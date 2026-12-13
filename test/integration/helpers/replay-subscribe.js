import { expect, it, vi } from 'vitest';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { connect, on } from 'svelte-adapter-uws/client';
import { createPubSubBus } from '../../../src/redis/pubsub.js';
import { mockRedisClient } from '../../helpers/mock-redis.js';

// Only the subscribe hook runs on this bus. The client, socket, adapter and
// replay store are real. A second store publishes without sharing the cache.
export function replaySubscribeCase(fixture) {
	it('recovers the first gap when a peer publishes after the subscribe ack', async () => {
		const { replay, peer } = fixture();
		const topic = 'first-gap';
		const frames = [];
		const bus = createPubSubBus(mockRedisClient());
		const resume = replay.resumeHook();
		let closed = false;
		let server, client, release;
		try {
			vi.stubGlobal('WebSocket', class extends WebSocket {
				constructor(url) {
					super(url);
					this.on('message', raw => frames.push(JSON.parse(raw.toString())));
				}
			});
			server = await createTestServer({ handler: {
				subscribe(ws, name, ctx) {
					if (name !== topic) return false;
					return bus.hooks.subscribe(ws, name, ctx);
				},
				resume,
				close() { closed = true; }
			} });
			server.platform.replay = replay;
			server.platform.topicEpoch = bus.wrap(server.platform).topicEpoch;
			expect(replay.cachedEpoch(topic)).toBe(0);
			client = connect({ url: server.wsUrl });
			const seen = [];
			release = on(topic).subscribe(event => { if (event) seen.push(event.data); });
			const acks = () => frames.filter(m => m.type === 'subscribed' && m.topic === topic);
			await expect.poll(() => acks().length, { timeout: 10000 }).toBe(1);
			const epoch = acks()[0].epoch;
			expect(epoch).toBeGreaterThan(0);
			const publish = n => peer.publish(server.platform, topic, 'change', n);
			await publish(1);
			await publish(2);
			await expect.poll(() => seen.length, { timeout: 10000 }).toBe(2);
			expect(peer.cachedEpoch(topic)).toBe(epoch);
			expect((await replay.read(topic, 2, epoch)).epoch).toBe(epoch);
			client.simulateOffline();
			await expect.poll(() => closed, { timeout: 10000 }).toBe(true);
			await publish(3);
			await publish(4);
			client.resumeOnline();
			await expect.poll(() => acks().length, { timeout: 10000 }).toBe(2);
			expect(acks()[1].epoch).toBe(epoch);
			expect(frames.filter(m => m.topic === '__replay:' + topic && m.event === 'msg')
				.map(m => m.data.seq)).toEqual([3, 4]);
		} finally {
			release?.();
			client?.close();
			await server?.close();
			await bus.deactivate();
			peer.destroy?.();
			vi.unstubAllGlobals();
		}
	});
}
