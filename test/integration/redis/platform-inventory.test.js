import { randomUUID } from 'node:crypto';
import { describe, expect, it } from 'vitest';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { PLATFORM_MEMBERS, TEST_PLATFORM_CONTRACT } from 'svelte-adapter-uws/platform-contract';
import { nativeTestServer, shardedPubsub } from '../helpers/capabilities.js';
import { createBackendClient } from '../helpers/backend.js';
import { createPubSubBus } from '../../../src/redis/pubsub.js';
import { createShardedBus } from '../../../src/redis/sharded-pubsub.js';
import { createMetrics } from '../../../src/prometheus/index.js';
import { PROVIDED_ANYWAY } from '../../helpers/wrap-surface.js';

describe.runIf(nativeTestServer)('published Platform capabilities through native Redis wrappers', () => {
	it.each(shardedPubsub ? ['classic', 'sharded'] : ['classic'])('preserves native %s capabilities and remote delivery', async kind => {
		const client = createBackendClient({ keyPrefix: 'inttest-platform-inventory:' });
		const channel = 'platform_' + randomUUID();
		const topic = 'application';
		const create = () => kind === 'classic'
			? createPubSubBus(client, { channel, systemChannel: false, platformContract: TEST_PLATFORM_CONTRACT })
			: createShardedBus(client, { channelPrefix: channel + ':', platformContract: TEST_PLATFORM_CONTRACT });
		const buses = [create(), create()];
		const servers = [];
		let nativeSocket, socket;
		const frames = [], binaryFrames = [];
		let opened;
		const ready = new Promise(resolve => { opened = resolve; });
		try {
			servers.push(await createTestServer({ handler: {} }));
			servers.push(await createTestServer({ handler: {
				open(ws, { platform }) {
					nativeSocket = ws;
					platform.subscribe(ws, topic);
					opened();
				}
			} }));
			for (let index = 0; index < buses.length; index++) await buses[index].activate(servers[index].platform);
			if (kind === 'sharded') await buses[1].follow(topic);
			socket = new WebSocket(servers[1].wsUrl);
			socket.on('message', (raw, binary) => {
				if (binary) binaryFrames.push(raw);
				else frames.push(JSON.parse(raw.toString()));
			});
			await new Promise((resolve, reject) => { socket.once('open', resolve); socket.once('error', reject); });
			await ready;
			const source = buses[0].wrap(servers[0].platform);
			const target = buses[1].wrap(servers[1].platform);
			for (const member of PLATFORM_MEMBERS) {
				if (servers[1].platform[member] === undefined && Object.hasOwn(PROVIDED_ANYWAY, member)) continue;
				expect(typeof target[member], member).toBe(typeof servers[1].platform[member]);
			}
			expect(target.grantPublish(nativeSocket, topic)).toBe(true);
			expect(target.publishGrant(nativeSocket)).toBe(topic);
			expect(target.revokePublish(nativeSocket)).toBe(true);
			expect(target.publishGrant(nativeSocket)).toBe(null);
			expect(target.metrics).toBe(servers[1].platform.metrics);
			expect(target.assertions).toBe(servers[1].platform.assertions);
			// A codec registered with a prefix encodes what the other instance publishes.
			class Shared {
				#version = 1;
				get capability() { return 'inventory.shared:' + this.#version; }
				get schemaVersion() { return this.#version; }
				get shared() { return true; }
				encode(_event, data) { return new Uint8Array([this.#version, data.n]); }
			}
			const shared = new Shared();
			target.registerWireCodec('appl', shared);
			socket.send(JSON.stringify({ type: 'hello', wireRevision: 1, caps: [shared.capability] }));
			socket.send(JSON.stringify({ type: 'subscribe', topic, ref: 1 }));
			await expect.poll(() => frames.some(frame => frame.type === 'subscribed'), { timeout: 5000 }).toBe(true);
			source.publishWire(topic, 'shared', { n: 9 }, shared, { seq: false });
			await expect.poll(() => binaryFrames.length + frames.filter(frame => frame.event === 'shared').length, { timeout: 5000 }).toBe(1);
			expect([...binaryFrames[0].subarray(-2)]).toEqual([1, 9]);
			const nonce = randomUUID();
			source.publish(topic, 'remote', { nonce }, { seq: false });
			await expect.poll(() => frames.some(frame => frame.event === 'remote' && frame.data?.nonce === nonce), { timeout: 5000 }).toBe(true);
			const codec = { capability: 'inventory', schemaVersion: 1, encode: () => null };
			target.registerWireCodec(codec);
			target.publishWireBatch(topic, 'publish-batch', [{ data: { n: 1 } }, { data: { n: 2 } }], codec, { seq: false });
			target.sendWireBatch(nativeSocket, topic, 'send-batch', [{ data: { n: 3 } }, { data: { n: 4 } }], codec);
			await expect.poll(() => frames.filter(frame => frame.event === 'publish-batch' || frame.event === 'send-batch').length, { timeout: 5000 }).toBe(4);
			expect(frames.filter(frame => frame.event === 'publish-batch').map(frame => frame.data.n)).toEqual([1, 2]);
			expect(frames.filter(frame => frame.event === 'send-batch').map(frame => frame.data.n)).toEqual([3, 4]);
		} finally {
			for (const bus of buses) await bus.deactivate();
			if (socket && socket.readyState !== WebSocket.CLOSED) await new Promise(resolve => { socket.once('close', resolve); socket.terminate(); });
			for (const server of servers.reverse()) await server.close();
			await client.quit();
		}
	});

	it.each((shardedPubsub ? ['classic', 'sharded'] : ['classic']).flatMap(kind => [[kind, undefined], [kind, false]]))('%s carries signals and no other system topic, allowSystemTopics: %s', async (kind, allowSystemTopics) => {
		const signal = '__signal:' + randomUUID();
		const topics = [signal, '__rpc', '__presence:x', '__replay:x', 'application'];
		const channel = 'signals_' + randomUUID();
		const done = [];
		try {
			const frames = [];
			const instance = async () => {
				const client = createBackendClient();
				done.push(() => client.quit());
				await client.redis.ping();
				const metrics = createMetrics();
				const options = { platformContract: TEST_PLATFORM_CONTRACT, metrics, allowSystemTopics };
				const bus = kind === 'classic'
					? createPubSubBus(client, { ...options, channel, systemChannel: false })
					: createShardedBus(client, { ...options, channelPrefix: channel + ':' });
				const opened = Promise.withResolvers();
				const server = await createTestServer({ handler: { open(ws, { platform }) {
					for (const topic of topics) platform.subscribe(ws, topic);
					opened.resolve();
				} } });
				done.push(() => server.close());
				await bus.activate(server.platform);
				done.push(() => bus.deactivate());
				return { server, metrics, bus, opened: opened.promise, wrapped: bus.wrap(server.platform) };
			};
			const [a, b] = [await instance(), await instance()];
			if (kind === 'sharded') for (const topic of topics) await b.bus.follow(topic);
			const socket = new WebSocket(b.server.wsUrl);
			done.push(() => socket.terminate());
			socket.on('message', (raw, binary) => { if (!binary) frames.push(JSON.parse(raw.toString())); });
			await b.opened;
			for (const topic of topics) a.wrapped.publish(topic, 'offer', { topic }, { seq: false });
			const events = () => frames.filter(frame => frame.event === 'offer').map(frame => frame.topic);
			// Sharded topics arrive on channels of their own, in any order.
			await expect.poll(() => b.metrics.serialize(), { timeout: 5000 }).toMatch(/pubsub_parse_errors_total 3\n/);
			await expect.poll(events, { timeout: 5000 }).toContain('application');
			await new Promise(resolve => setTimeout(resolve, 100));
			expect(events().sort()).toEqual(allowSystemTopics === false ? ['application'] : [signal, 'application'].sort());
			expect(b.metrics.serialize()).toMatch(/pubsub_parse_errors_total 3\n/);
		} finally { for (const close of done.reverse()) await close(); }
	});
});
