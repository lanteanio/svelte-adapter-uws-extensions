import { createHash } from 'node:crypto';
import { pubsubServers } from '../helpers/named-pubsub.js';
import { supportedBus } from '../helpers/capabilities.js';
import { afterEach, expect, it, vi } from 'vitest';
import { backendMode, createBackendClient } from '../helpers/backend.js';
import { createPubSubBus } from '../../../src/redis/pubsub.js';
import { createShardedBus } from '../../../src/redis/sharded-pubsub.js';
import { createMetrics } from '../../../src/prometheus/index.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../../src/shared/runtime.js';
import { mockPlatform } from '../../helpers/mock-platform.js';

afterEach(resetRuntimeEnv);

// A Cluster PUBLISH reply covers the publisher's node. Finish the large-frame
// case on every destination before the next case sends an independent burst.
async function observeLargeFrame(nodes, channel, sharded) {
	expect(nodes).toHaveLength(6);
	let destinations = nodes;
	if (sharded) {
		const [slots, slot] = await Promise.all([nodes[0].cluster('SLOTS'), nodes[0].cluster('KEYSLOT', channel)]);
		const range = slots.find(([first, last]) => first <= slot && slot <= last);
		const memberIds = range.slice(2).map(member => member[2]);
		const ids = await Promise.all(nodes.map(node => node.cluster('MYID')));
		destinations = nodes.filter((_, i) => memberIds.includes(ids[i]));
		expect(destinations).toHaveLength(2); // the owner and its replica
	}
	const received = new Map(destinations.map(node => [node.options.port, []]));
	await Promise.all(destinations.map(async node => {
		node.on(sharded ? 'smessageBuffer' : 'messageBuffer', (_, frame) => {
			received.get(node.options.port).push(createHash('sha256').update(frame).digest('hex'));
		});
		if (sharded) await node.ssubscribe(channel);
		else await node.subscribe(channel);
	}));
	return async () => {
		await vi.waitFor(() => {
			for (const [port, frames] of received) expect(frames, 'Redis node ' + port).toHaveLength(1);
		}, { timeout: 10000 });
		expect(new Set([...received.values()].flat()).size).toBe(1);
	};
}

for (const [name, factory] of [['standard', createPubSubBus], ['sharded', createShardedBus]].filter(supportedBus)) {
	it.each(['publish', 'publishBatched'])(`${name} delivers one large configured envelope remotely via %s`, async (method) => {
		const sender = createBackendClient(), receiver = createBackendClient();
		const channel = 'inttest-large-relay:' + name + ':' + method;
		const sharded = name === 'sharded';
		const options = { ...(sharded ? { channelPrefix: channel + ':' } : { channel }), maxEnvelopeBytes: 16 * 1024 * 1024 };
		const source = mockPlatform(), remote = mockPlatform();
		const bus = factory(sender, options), peer = factory(receiver, options);
		const nodes = backendMode() === 'cluster' ? pubsubServers(sender) : [];
		try {
			await bus.activate(source); await peer.activate(remote);
			if (sharded) await peer.follow('room');
			const checkDestinations = nodes.length ? await observeLargeFrame(nodes, sharded ? channel + ':room' : channel, sharded) : null;
			const data = 'x'.repeat(9 * 1024 * 1024), wrapped = bus.wrap(source);
			if (method === 'publish') wrapped.publish('room', 'event', data);
			else wrapped.publishBatched([{ topic: 'room', event: 'event', data }]);
			expect(source.published).toHaveLength(1);
			await vi.waitFor(() => expect(remote.published).toHaveLength(1), { timeout: 10000 });
			expect(remote.published[0]).toMatchObject({ topic: 'room', event: 'event', data });
			await checkDestinations?.();
		} finally {
			for (const node of nodes) node.disconnect();
			await bus.deactivate(); await peer.deactivate();
			await sender.quit(); await receiver.quit();
		}
	});
}

function burstDiagnostics(topics, pending, published, metrics, prefix) {
	const progress = topics.map(topic => {
		const data = published.filter(frame => frame.topic === topic && Number.isInteger(frame.data));
		return `${topic}=${data.length} (last ${data.at(-1)?.data ?? 'none'})`;
	});
	const sender = metrics.serialize().split('\n').filter(line => [
		'_relay_queue_envelopes', '_relay_attempts_total', '_messages_local_only_total'
	].some(name => line.startsWith(prefix + name)));
	return 'Missing recovery markers: ' + ([...pending].join(', ') || 'none') +
		'\nReceived data per topic: ' + progress.join(', ') + '\n' + sender.join('\n');
}

for (const [name, factory, prefix] of [
	['standard', createPubSubBus, 'pubsub'], ['sharded', createShardedBus, 'sharded_pubsub']
].filter(supportedBus)) it(`${name} bounds a real relay burst and preserves accepted per-channel order across chunks`, async () => {
	const sender = createBackendClient(), receiver = createBackendClient();
	const channel = 'inttest-bounded-relay:' + name;
	const options = name === 'standard' ? { channel } : { channelPrefix: channel + ':', shardKey: topic => topic };
	const topics = ['room-a', 'room-b', 'room-c', 'room-d'];
	const metrics = createMetrics(), source = mockPlatform(), remote = mockPlatform();
	// An acknowledged PUBLISH can still be in transit to the subscriber.
	// A recovery marker on each channel follows that channel's data.
	const pending = new Set(topics), recovered = Promise.withResolvers();
	const markerDeadline = performance.now() + 45000; // leave time for teardown before the 50 s test timeout
	const deliveryMethod = typeof remote.deliverReceived === 'function' ? 'deliverReceived' : 'publish';
	const deliver = remote[deliveryMethod].bind(remote);
	remote[deliveryMethod] = (topic, event, data, options) => {
		const result = deliver(topic, event, data, options);
		if (event === 'event' && data === 'recovered' && pending.delete(topic) && pending.size === 0) recovered.resolve();
		return result;
	};
	let bus, peer, diagnostic, markerTimer;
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
		await vi.waitFor(() => {
			const snapshot = metrics.serialize();
			expect(snapshot).toContain(prefix + '_relay_queue_envelopes{state="queued"} 0');
			expect(snapshot).toContain(prefix + '_relay_queue_envelopes{state="in_flight"} 0');
		}, { timeout: 20000 });
		for (const topic of topics) wrapped.publish(topic, 'event', 'recovered');
		const describeProgress = () => burstDiagnostics(topics, pending, remote.published, metrics, prefix);
		markerTimer = setTimeout(() => recovered.reject(new Error(describeProgress())), Math.max(0, markerDeadline - performance.now()));
		await recovered.promise;
		clearTimeout(markerTimer);
		const expectedTotal = 8192 + topics.length;
		expect(remote.published, remote.published.length === expectedTotal ? undefined : describeProgress()).toHaveLength(expectedTotal);
		for (let group = 0; group < topics.length; group++) {
			const expected = Array.from({ length: 2048 }, (_, i) => i * topics.length + group);
			expect(remote.published.filter(message => message.topic === topics[group]).map(message => message.data))
				.toEqual([...expected, 'recovered']);
		}
		// 8192 accepted data frames, four recovery probes and four gap notices.
		await vi.waitFor(() => expect(metrics.serialize()).toContain(prefix + '_relay_attempts_total{outcome="success"} 8200'), { timeout: 10000 });
	} finally {
		clearTimeout(markerTimer);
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
