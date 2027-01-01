import { createHash } from 'node:crypto';
import { pubsubServers } from '../helpers/named-pubsub.js';
import { nativeTestServer, supportedBus } from '../helpers/capabilities.js';
import { TEST_PLATFORM_CONTRACT } from 'svelte-adapter-uws/platform-contract';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { afterEach, expect, it, onTestFinished, vi } from 'vitest';
import { backendMode, createBackendClient } from '../helpers/backend.js';
import { createPubSubBus } from '../../../src/redis/pubsub.js';
import { createShardedBus } from '../../../src/redis/sharded-pubsub.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { MAX_REDIS_INFLIGHT_BATCHES } from '../../../src/shared/caps.js';
import { execMultiSlot } from '../../../src/shared/cluster.js';
import { createMetrics } from '../../../src/prometheus/index.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../../src/shared/runtime.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { mockWs } from '../../helpers/mock-ws.js';

afterEach(resetRuntimeEnv);

// deactivate() does not wait for a Cluster that is still connecting: what is
// queued then gets dropped. The subscriber of a bus can be up before that.
const connected = client => vi.waitFor(() => expect(client.redis.status).toBe('ready'), { timeout: 10000 });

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
	async function pair(channel) {
		const server = await createTestServer({ handler: {} });
		const source = Object.create(server.platform), remote = mockPlatform();
		const sender = createBackendClient(), receiver = createBackendClient();
		const options = name === 'sharded' ? { channelPrefix: channel + ':' } : { channel };
		const bus = factory(sender, { ...options, platformContract: TEST_PLATFORM_CONTRACT }), peer = factory(receiver, options);
		onTestFinished(async () => {
			await bus.deactivate(); await peer.deactivate();
			await sender.quit(); await receiver.quit();
			await server.close();
		});
		await bus.activate(source);
		await peer.activate(remote);
		if (name === 'sharded') await peer.follow('room');
		await connected(sender);
		return { bus, source, remote, server, wrapped: bus.wrap(source) };
	}

	it.runIf(nativeTestServer).each(['returns', 'throws'])(`${name} drains only fresh accepted messages when local delivery stops the bus and %s`, async outcome => {
		let elapsed = 0;
		setRuntimeEnv({ clock: { monotonic: () => performance.now() + elapsed } });
		const { bus, source, remote, server, wrapped } = await pair('inttest-drain:' + name + ':' + outcome);
		expect(await remote.subscribe(mockWs({}), 'room')).toBeNull();
		wrapped.publish('room', 'event', 'expired');
		elapsed = 5100;
		wrapped.publish('room', 'event', 'fresh');
		const deliver = server.platform.publishBatched.bind(server.platform);
		let stopping;
		source.publishBatched = (entries, opts) => {
			if (outcome === 'returns') deliver(entries, opts);
			wrapped.publish('room', 'event', 'last');
			stopping = bus.deactivate();
			if (outcome === 'throws') throw new Error('interrupted local delivery');
		};
		const publish = () => wrapped.publishBatched([{ topic: 'room', event: 'event', data: 'conditional' }]);
		if (outcome === 'throws') expect(publish).toThrow('interrupted local delivery');
		else publish();
		await stopping;
		await expect.poll(() => remote.published.filter(row => row.event === '__realtime.gap').map(row => row.topic),
			{ timeout: 8000 }).toEqual(['room']);
		expect(remote.published.filter(row => row.event === 'event').map(row => row.data))
			.toEqual(outcome === 'returns' ? ['fresh', 'conditional', 'last'] : ['fresh', 'last']);
	});

	if (backendMode() === 'solo') it(`${name} ignores a lost relay reply from a previous activation`, async () => {
		const sender = createBackendClient(), receiver = createBackendClient();
		const channel = 'inttest-late:' + name;
		const options = name === 'sharded' ? { channelPrefix: channel + ':' } : { channel };
		const breaker = createCircuitBreaker({ failureThreshold: 5 });
		const metrics = createMetrics(), bus = factory(sender, { ...options, breaker, metrics });
		const peer = factory(receiver, options), remote = mockPlatform();
		const source = mockPlatform(), next = mockPlatform();
		const release = Promise.withResolvers();
		const pipeline = sender.redis.pipeline.bind(sender.redis);
		let spy;
		try {
			await bus.activate(source);
			await peer.activate(remote);
			if (name === 'sharded') await peer.follow('room');
			spy = vi.spyOn(sender.redis, 'pipeline').mockImplementationOnce(() => {
				const pipe = pipeline();
				const exec = pipe.exec.bind(pipe);
				pipe.exec = async () => {
					await exec();
					await release.promise;
					throw new Error('reply lost');
				};
				return pipe;
			});
			const wrapped = bus.wrap(source);
			wrapped.publish('room', 'event', 1);
			wrapped.publish('room', 'event', 2);
			await vi.waitFor(() => expect(remote.published).toHaveLength(2));
			const stopping = bus.deactivate();
			await bus.activate(next);
			release.resolve();
			await stopping;
			expect(metrics.serialize()).toContain('_relay_attempts_total{outcome="error"} 2');
			bus.wrap(next).publish('room', 'event', 3);
			await vi.waitFor(() => expect(remote.published.some(row => row.data === 3)).toBe(true));
			await bus.deactivate();
			// A spurious refetch request adds a successful health-channel publish.
			expect(metrics.serialize()).toMatch(/_relay_attempts_total\{outcome="success"\} 1$/m);
		} finally {
			release.resolve();
			spy?.mockRestore();
			await bus.deactivate(); await peer.deactivate();
			breaker.destroy();
			await sender.quit(); await receiver.quit();
		}
	});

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

it.each([['standard', createPubSubBus], ['sharded', createShardedBus]].filter(supportedBus))('%s sends every queued relay before a repeated deactivate() resolves', async (name, factory) => {
	const sender = createBackendClient(), receiver = createBackendClient();
	const prefix = 'inttest-repeat-' + name + ':';
	const options = name === 'sharded' ? { channelPrefix: prefix } : { channel: prefix };
	const bus = factory(sender, options), peer = factory(receiver, options);
	const remote = mockPlatform();
	try {
		await bus.activate(mockPlatform());
		await peer.activate(remote);
		if (name === 'sharded') await peer.follow('room');
		await connected(sender);
		const wrapped = bus.wrap(mockPlatform());
		for (let i = 0; i < 900; i++) wrapped.publish('room', 'event', i);
		const first = bus.deactivate();
		await bus.deactivate();
		await sender.quit();
		await first;
		await vi.waitFor(() => expect(remote.published).toHaveLength(900), { timeout: 5000 });
		expect(remote.published.map(row => row.data)).toEqual(Array.from({ length: 900 }, (_, i) => i));
	} finally {
		await bus.deactivate(); await peer.deactivate();
		await sender.quit(); await receiver.quit();
	}
});

if (backendMode() === 'solo' && supportedBus(['sharded'])) {
	it.each(['queued', 'in flight', 'expiry', 'live expiry'])('rechecks sharded relays waiting for a Redis slot (%s)', async mode => {
		const sender = createBackendClient({ options: { commandTimeout: 15000 } }), receiver = createBackendClient();
		const channelPrefix = 'inttest-slots:' + mode + ':';
		const metrics = createMetrics();
		const bus = createShardedBus(sender, { channelPrefix, metrics }), peer = createShardedBus(receiver, { channelPrefix });
		const source = mockPlatform(), remote = mockPlatform();
		const slots = [];
		const expiry = mode.endsWith('expiry');
		let offset = 0;
		setRuntimeEnv({ clock: { monotonic: () => performance.now() + offset } });
		const unblock = () => receiver.redis.rpush(channelPrefix, ...slots.map(() => 'go'));
		let spy;
		try {
			await bus.activate(source);
			await peer.activate(remote);
			await peer.follow('room');
			expect(await remote.subscribe(mockWs({}), 'room')).toBeNull();
			// One blocking read per execution slot. Other clients can still write.
			for (let i = 0; i < MAX_REDIS_INFLIGHT_BATCHES; i++) {
				slots.push(execMultiSlot(sender.redis, [['blpop', channelPrefix, 10]]));
			}
			spy = vi.spyOn(sender.redis, 'pipeline');
			const wrapped = bus.wrap(source);
			wrapped.publish('room', 'event', 'old');
			if (mode === 'in flight') {
				await vi.waitFor(() => expect(metrics.serialize()).toContain('_relay_queue_envelopes{state="in_flight"} 1'));
			}
			if (expiry) {
				offset = 4500;
				wrapped.publish('room', 'event', 'fresh');
			}
			const stopping = mode === 'live expiry' ? null : bus.deactivate();
			let restarting;
			if (expiry) {
				await new Promise(resolve => setImmediate(resolve));
				offset = 5100;
			} else {
				await stopping;
				// Every slot is still taken.
				expect(spy).toHaveBeenCalledTimes(1);
				restarting = bus.activate(source);
			}
			if (expiry) expect(spy).not.toHaveBeenCalled();
			await unblock();
			for (const [[error, result]] of await Promise.all(slots)) {
				expect(error).toBeNull();
				expect(result).toEqual([channelPrefix, 'go']);
			}
			await stopping;
			await restarting;
			await sender.redis.ping();
			if (expiry) {
				await vi.waitFor(() => expect(remote.published.at(-1)?.event).toBe('__realtime.gap'), { timeout: 5000 });
				expect(remote.published.filter(row => row.event === 'event').map(row => row.data)).toEqual(['fresh']);
				expect(metrics.serialize()).toContain('_messages_local_only_total{reason="expired"} 1');
			} else {
				// The dropped relay left a gap notice, which needs no free slot.
				bus.wrap(mockPlatform()).publish('room', 'event', 'new');
				await vi.waitFor(() => expect(remote.published.map(row => row.event).sort()).toEqual(['__realtime.gap', 'event']), { timeout: 5000 });
				expect(remote.published.find(row => row.event === 'event').data).toBe('new');
			}
		} finally {
			spy?.mockRestore();
			if (slots.length) {
				await unblock();
				await Promise.allSettled(slots);
				await receiver.redis.del(channelPrefix);
			}
			await bus.deactivate(); await peer.deactivate();
			await sender.quit(); await receiver.quit();
		}
	});
}

function senderMetrics(metrics, prefix) {
	return metrics.serialize().split('\n').filter(line => [
		'_relay_queue_envelopes', '_relay_attempts_total', '_messages_local_only_total'
	].some(name => line.startsWith(prefix + name))).join('\n');
}

function burstDiagnostics(topics, pending, published, metrics, prefix) {
	const progress = topics.map(topic => {
		const data = published.filter(frame => frame.topic === topic && Number.isInteger(frame.data));
		return `${topic}=${data.length} (last ${data.at(-1)?.data ?? 'none'})`;
	});
	return 'Missing recovery markers: ' + ([...pending].join(', ') || 'none') +
		'\nReceived data per topic: ' + progress.join(', ') + '\n' + senderMetrics(metrics, prefix);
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
		await vi.waitFor(() => expect(remote.published.map(event => event.data)).toEqual(['first']), { timeout: 8000 });
		wrapped.publish('room', 'event', 'stays local');
		const oneExpiry = /^pubsub_messages_local_only_total\{reason="expired"\} 1$/m;
		await vi.waitFor(() => expect(metrics.serialize()).toMatch(oneExpiry), { timeout: 8000 });
		const started = performance.now();
		wrapped.publish('room', 'event', 'fresh');
		expect(source.published.map(event => event.data)).toEqual(['first', 'stays local', 'fresh']);
		expect(submit).toHaveBeenCalledTimes(1);
		ack.resolve();
		// Expiry ends at submission. A slow receiver can still be catching up.
		await vi.waitFor(() => {
			const data = remote.published.filter(event => event.event === 'event').map(event => event.data);
			expect(data, `After ${performance.now() - started} ms\n${senderMetrics(metrics, 'pubsub')}`).toEqual(['first', 'fresh']);
		}, { timeout: 8000 });
		expect(metrics.serialize()).toMatch(oneExpiry);
	} finally {
		ack.resolve();
		submit.mockRestore();
		await bus.deactivate(); await peer.deactivate();
		await sender.quit(); await receiver.quit();
	}
});
