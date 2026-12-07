import { supportedBus } from '../helpers/capabilities.js';
import { afterEach, expect, it, vi } from 'vitest';
import { backendMode, createBackendClient } from '../helpers/backend.js';
import { createPubSubBus } from '../../../src/redis/pubsub.js';
import { createShardedBus } from '../../../src/redis/sharded-pubsub.js';
import { createMetrics } from '../../../src/prometheus/index.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../../src/shared/runtime.js';
import { mockPlatform } from '../../helpers/mock-platform.js';

afterEach(resetRuntimeEnv);

for (const [name, factory] of [['standard', createPubSubBus], ['sharded', createShardedBus]].filter(supportedBus)) {
	it.each(['publish', 'publishBatched'])(`${name} delivers one large configured envelope remotely via %s`, async (method) => {
		const sender = createBackendClient(), receiver = createBackendClient();
		const channel = 'inttest-large-relay:' + name + ':' + method;
		const options = { channel, channelPrefix: channel + ':', maxEnvelopeBytes: 16 * 1024 * 1024 };
		const source = mockPlatform(), remote = mockPlatform();
		const bus = factory(sender, options), peer = factory(receiver, options);
		try {
			await bus.activate(source); await peer.activate(remote);
			if (name === 'sharded') await peer.follow('room');
			const data = 'x'.repeat(9 * 1024 * 1024), wrapped = bus.wrap(source);
			if (method === 'publish') wrapped.publish('room', 'event', data);
			else wrapped.publishBatched([{ topic: 'room', event: 'event', data }]);
			expect(source.published).toHaveLength(1);
			await vi.waitFor(() => expect(remote.published).toHaveLength(1), { timeout: 10000 });
			expect(remote.published[0]).toMatchObject({ topic: 'room', event: 'event', data });
		} finally {
			await bus.deactivate(); await peer.deactivate();
			await sender.quit(); await receiver.quit();
		}
	});
}

for (const [name, factory, prefix] of [
	['standard', createPubSubBus, 'pubsub'], ['sharded', createShardedBus, 'sharded_pubsub']
].filter(supportedBus)) it(`${name} bounds a real relay burst and preserves accepted per-channel order across chunks`, async () => {
	const sender = createBackendClient(), receiver = createBackendClient();
	const channel = 'inttest-bounded-relay:' + name;
	const options = name === 'standard' ? { channel } : { channelPrefix: channel + ':', shardKey: topic => topic };
	const topics = ['room-a', 'room-b', 'room-c', 'room-d'];
	const metrics = createMetrics(), source = mockPlatform(), remote = mockPlatform();
	let bus, peer, diagnostic;
	try {
		// Standard bus expires queued relays after 5 s monotonic time (covered on a
		// real clock below). Pin monotonic time only for standard so a loaded cluster
		// draining 32 chunks does not race the pending TTL while testing burst bounds
		// and order, and sharded slot-map refresh throttling stays on the real clock.
		if (name === 'standard') setRuntimeEnv({ clock: { monotonic: () => 1_000_000 } }, { force: true });
		bus = factory(sender, { ...options, metrics });
		peer = factory(receiver, options);
		diagnostic = vi.spyOn(console, 'warn').mockImplementation(() => {});
		await bus.activate(source); await peer.activate(remote);
		if (name === 'sharded') for (const topic of topics) await peer.follow(topic);
		const wrapped = bus.wrap(source);
		for (let i = 0; i < 9000; i++) wrapped.publish(topics[i % topics.length], 'event', i);
		expect(source.published).toHaveLength(9000);
		expect(metrics.serialize()).toContain(prefix + '_relay_queue_envelopes{state="queued"} 8192');
		expect(metrics.serialize()).toContain(prefix + '_messages_local_only_total{reason="queue_full"} 808');
		expect(diagnostic).toHaveBeenCalledTimes(1);
		await vi.waitFor(() => expect(remote.published).toHaveLength(8192), { timeout: 20000 });
		for (let group = 0; group < topics.length; group++) {
			expect(remote.published.filter(message => message.topic === topics[group]).map(message => message.data))
				.toEqual(Array.from({ length: 2048 }, (_, i) => i * topics.length + group));
		}
		await vi.waitFor(() => expect(metrics.serialize()).toContain(prefix + '_relay_queue_envelopes{state="in_flight"} 0'), { timeout: 5000 });
		wrapped.publish(topics[0], 'event', 'recovered');
		await vi.waitFor(() => expect(remote.published.at(-1).data).toBe('recovered'), { timeout: 5000 });
		// The accepted envelopes, the one after them, and a second after the
		// first refusal one gap notice for each of the four topics it hit.
		await vi.waitFor(() => expect(metrics.serialize()).toContain(prefix + '_relay_attempts_total{outcome="success"} 8197'), { timeout: 10000 });
	} finally {
		resetRuntimeEnv();
		diagnostic?.mockRestore();
		await bus?.deactivate(); await peer?.deactivate();
		await sender.quit(); await receiver.quit();
	}
}, 50000);

if (backendMode() === 'solo') it('keeps fresh local events live while unsent Redis relays expire', async () => {
	const sender = createBackendClient(), receiver = createBackendClient();
	const channel = 'inttest-relay-expiry';
	const source = mockPlatform(), remote = mockPlatform(), metrics = createMetrics();
	const bus = createPubSubBus(sender, { channel, metrics }), peer = createPubSubBus(receiver, { channel });
	const ack = Promise.withResolvers();
	const publish = sender.redis.publish.bind(sender.redis);
	const submit = vi.spyOn(sender.redis, 'publish').mockImplementationOnce(async (...args) => {
		const delivered = await publish(...args);
		await ack.promise;
		return delivered;
	});
	try {
		await bus.activate(source);
		await peer.activate(remote);
		const wrapped = bus.wrap(source);
		wrapped.publish('room', 'event', 'first');
		await vi.waitFor(() => expect(remote.published.map(event => event.data)).toEqual(['first']));
		wrapped.publish('room', 'event', 'stays local');
		await vi.waitFor(() => expect(metrics.serialize()).toContain('pubsub_messages_local_only_total{reason="expired"} 1'), { timeout: 8000 });
		wrapped.publish('room', 'event', 'fresh');
		expect(source.published.map(event => event.data)).toEqual(['first', 'stays local', 'fresh']);
		expect(submit).toHaveBeenCalledTimes(1);
		ack.resolve();
		await vi.waitFor(() => expect(remote.published.filter(event => event.event === 'event').map(event => event.data)).toEqual(['first', 'fresh']));
	} finally {
		ack.resolve();
		submit.mockRestore();
		await bus.deactivate(); await peer.deactivate();
		await sender.quit(); await receiver.quit();
	}
});
