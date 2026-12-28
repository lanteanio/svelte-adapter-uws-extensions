import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { describe, expect, it, vi } from 'vitest';
import { WebSocket } from 'ws';
import { connect as connectClient, on } from 'svelte-adapter-uws/client';
import { TEST_PLATFORM_CONTRACT } from 'svelte-adapter-uws/platform-contract';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { createPubSubBus } from '../../../src/redis/pubsub.js';
import { createReplay } from '../../../src/redis/replay.js';
import { createShardedBus } from '../../../src/redis/sharded-pubsub.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { createBackendClient } from '../helpers/backend.js';
import { nativeTestServer, supportedBus } from '../helpers/capabilities.js';

const buses = [['pub/sub', createPubSubBus], ['sharded', createShardedBus]].filter(supportedBus);

function connect(server) {
	const ws = new WebSocket(server.wsUrl);
	const frames = [];
	ws.on('message', raw => {
		const frame = JSON.parse(raw.toString());
		if (frame.type === 'batch') frames.push(...frame.events);
		else frames.push(frame);
	});
	return {
		ws, frames,
		ready: once(ws, 'open').then(() => ws.send(JSON.stringify({ type: 'hello', wireRevision: 1, caps: ['seq.epoch:1'] }))),
		async subscribe(topic, ref, recover) {
			ws.send(JSON.stringify(recover
				? { type: 'subscribe-batch', topics: [topic], ref, recover }
				: { type: 'subscribe', topic, ref }));
			const ack = () => frames.find(m => m.type === 'subscribed' && m.ref === ref);
			await expect.poll(ack, { timeout: 5000 }).toBeDefined();
			return ack();
		}
	};
}

describe.runIf(nativeTestServer).each(buses)('%s topic generations', (name, create) => {
	it('checks single events between batches before adopting a replay epoch', async () => {
		const client = createBackendClient();
		const channel = 'mixed-events:' + randomUUID() + ':';
		const sharded = name === 'sharded';
		const options = sharded ? { channelPrefix: channel } : { channel };
		const bus = create(client, { ...options, platformContract: TEST_PLATFORM_CONTRACT });
		const server = await createTestServer({ handler: bus.hooks });
		let socket;
		try {
			await client.redis.ping();
			await bus.activate(server.platform);
			socket = connect(server);
			await socket.ready;
			const native = (await socket.subscribe('room', 1)).epoch;
			expect(native).toBeTypeOf('number');
			if (sharded) await socket.subscribe('other', 2);
			// Keep classic publishes on one primary so the last message is an ordered barrier.
			const publisher = !sharded && client.redis.nodes ? client.redis.nodes('master')[0] : client.redis;
			const send = entry => {
				const text = JSON.stringify({ instanceId: 'peer', ...entry });
				return sharded ? publisher.spublish(channel + 'room', text) : publisher.publish(channel, text);
			};
			const plain = { topic: 'room', event: 'change', data: 1 };
			const stored = { ...plain, data: 4, s: 14, epoch: 0 };
			const seen = () => socket.frames.filter(m => m.event === 'change').map(m => [m.data, m.seq, m.epoch]);
			await send(plain);
			await send({ ...stored, event: '' });
			await send({ ...stored, processId: server.platform.processId });
			if (sharded) await send({ ...stored, topic: 'other' });
			await send({ batch: [{ ...plain, data: 2 }] });
			await send({ ...stored, data: 3, s: 13, r: 0 });
			const expected = [[1, undefined, undefined], [2, undefined, undefined], [3, 13, 0]];
			await expect.poll(seen, { timeout: 5000 }).toEqual(expected);
			expect(server.platform.topicEpoch('room')).toBe(native);
			await send(stored);
			await expect.poll(seen, { timeout: 5000 }).toEqual([...expected, [4, 14, 0]]);
			expect(server.platform.topicEpoch('room')).toBeUndefined();
		} finally {
			socket?.ws.terminate();
			await server.close();
			await bus.deactivate();
			await client.quit();
		}
	});

	it.each([false, true])('keeps native generations on the sender and peer when frames carry epochs (traced=%s)', async traced => {
		const client = createBackendClient({ keyPrefix: 'inttest-epochs:' + randomUUID() + ':' });
		const channel = client.key('bus:');
		const options = name === 'sharded' ? { channelPrefix: channel } : { channel };
		const sender = create(client, options);
		const receiver = create(client, { ...options, platformContract: TEST_PLATFORM_CONTRACT });
		const local = mockPlatform();
		local.trace.enabled = traced;
		const server = await createTestServer({ handler: receiver.hooks });
		const peer = server.platform;
		const native = peer.topicEpoch('other');
		const localEpoch = local.bumpTopicEpoch('other');
		let socket;
		try {
			await client.redis.ping();
			await sender.activate(local);
			await receiver.activate(peer);
			socket = connect(server);
			await socket.ready;
			await socket.subscribe('room', 1);

			const wrapped = sender.wrap(local);
			const unsequenced = { seq: false, epoch: 17, relay: false };
			const entries = [{ topic: 'room', event: 'local', data: 0, options: unsequenced }];
			wrapped.publish('room', 'local', 0, unsequenced);
			wrapped.publishWire('room', 'local', 0, { shared: false, capability: 'cap' }, unsequenced);
			wrapped.batch(entries);
			wrapped.publishBatched(entries);
			expect.soft(local.topicEpoch('other')).toBe(localEpoch);

			const roomEpoch = peer.topicEpoch('room');
			wrapped.publish('room', 'change', 1, { seq: 1, epoch: 0 });
			wrapped.publishBatched([2, 3].map(seq => ({
				topic: 'room', event: 'change', data: seq, options: { seq, epoch: 0xffffffff }
			})));
			await expect.poll(() => socket.frames.filter(m => m.topic === 'room' && m.event)
				.map(m => [m.data, m.epoch]), { timeout: 5000 }).toEqual([[1, 0], [2, 0xffffffff], [3, 0xffffffff]]);
			expect(peer.topicEpoch('room')).toBe(roomEpoch);
			const ack = await socket.subscribe('other', 2);
			expect([wrapped.topicEpoch('other'), peer.topicEpoch('other'), ack.epoch])
				.toEqual([localEpoch, native, native]);
		} finally {
			socket?.ws.terminate();
			await server.close();
			await sender.deactivate();
			await receiver.deactivate();
			await client.quit();
		}
	});

	it('filters invalid items without dropping plain messages in a mixed replay batch', async () => {
		const client = createBackendClient();
		const channel = 'mixed-batch:' + randomUUID() + ':';
		const sharded = name === 'sharded';
		const options = sharded ? { channelPrefix: channel } : { channel };
		const bus = create(client, { ...options, platformContract: TEST_PLATFORM_CONTRACT });
		const server = await createTestServer({ handler: bus.hooks });
		let socket;
		try {
			await client.redis.ping();
			await bus.activate(server.platform);
			socket = connect(server);
			await socket.ready;
			const native = (await socket.subscribe('room', 1)).epoch;
			expect(native).toBeTypeOf('number');
			if (sharded) await socket.subscribe('other', 2);
			const send = batch => {
				const text = JSON.stringify({ instanceId: 'peer', batch });
				return sharded ? client.redis.spublish(channel + 'room', text) : client.redis.publish(channel, text);
			};
			const plain = data => ({ topic: 'room', event: 'change', data });
			const stored = { ...plain(51), s: 51, epoch: 9 };
			const batch = Array.from({ length: 50 }, (_, i) => plain(i));
			batch.splice(23, 0, null, { ...stored, event: '' }, { ...stored, data: 50, s: 50, r: 0 });
			if (sharded) batch.push({ ...stored, topic: 'other' });
			await send(batch);
			// The older publishBatched fallback assigns local numbers to ordinary events.
			const expected = Array.from({ length: 50 }, (_, i) => TEST_PLATFORM_CONTRACT.members.deliverReceivedBatch
				? [i, undefined, undefined] : [i, i + 1, native]);
			expected.splice(23, 0, [50, 50, 9]);
			const seen = () => socket.frames.filter(m => m.event === 'change').map(m => [m.data, m.seq, m.epoch]);
			await expect.poll(seen, { timeout: 5000 }).toEqual(expected);
			expect(server.platform.topicEpoch('room')).toBe(native);
			await send([stored, { ...plain(52), s: false }]);
			await expect.poll(seen, { timeout: 5000 }).toEqual([...expected, [51, 51, 9], [52, undefined, undefined]]);
			expect(server.platform.topicEpoch('room')).toBeUndefined();
		} finally {
			socket?.ws.terminate();
			await server.close();
			await bus.deactivate();
			await client.quit();
		}
	});

	it.each(['sortedset', 'stream'])('preserves parallel %s resume acknowledgements across wrapped reads', async storage => {
		const client = createBackendClient({ keyPrefix: 'inttest-resume:' + randomUUID() + ':' });
		const bus = create(client, { platformContract: TEST_PLATFORM_CONTRACT });
		const replay = createReplay(client, { storage, size: 10, ttlSeconds: 60 });
		const resume = replay.resumeHook();
		const reads = [];
		const server = await createTestServer({ handler: {
			...bus.hooks,
			async resume(ws, ctx) {
				const covered = await resume(ws, ctx);
				// Application code can inspect the cache before the adapter sends its ack.
				reads.push(bus.wrap(ctx.platform).topicEpoch('room'));
				return covered;
			}
		} });
		const sockets = [];
		try {
			server.platform.replay = replay;
			await bus.activate(server.platform);
			const wrapped = bus.wrap(server.platform);
			await replay.publish(wrapped, 'room', 'change', 1);
			await replay.publish(wrapped, 'room', 'change', 2);
			const epoch = await replay.currentEpoch('room');
			for (let i = 0; i < 2; i++) sockets.push(connect(server));
			const acks = await Promise.all(sockets.map(async (socket, i) => {
				await socket.ready;
				return socket.subscribe('room', 1, { room: { offset: i + 1, epoch } });
			}));
			expect(sockets.map(s => s.frames.filter(m => m.event === 'msg').map(m => m.data.data))).toEqual([[2], []]);
			expect(reads).toEqual([epoch, epoch]);
			expect(acks.map(m => m.epoch)).toEqual([epoch, epoch]);
		} finally {
			for (const socket of sockets) socket.ws.terminate();
			await server.close();
			await bus.deactivate();
			replay.destroy();
			await client.quit();
		}
	});
});

const reconnectCases = [
	['pub/sub', 'bound publish', 'sortedset', createPubSubBus],
	...buses.flatMap(([name, create]) => ['sortedset', 'stream'].map(storage => [name, 'peer publish', storage, create]))
];

it.runIf(nativeTestServer).each(reconnectCases)('%s recovers the first gap after a %s (%s)', async (name, mode, storage, create) => {
	const keyPrefix = 'inttest-gap:' + randomUUID() + ':';
	const client = createBackendClient({ keyPrefix }), peer = createBackendClient({ keyPrefix });
	const options = name === 'sharded' ? { channelPrefix: client.key('bus:') } : { channel: client.key('bus') };
	const bus = create(client, { ...options, platformContract: TEST_PLATFORM_CONTRACT });
	const sender = create(peer, options);
	const replay = createReplay(client, { storage, size: 10, ttlSeconds: 60 });
	const writer = createReplay(peer, { storage, size: 10, ttlSeconds: 60 });
	const bound = mode === 'bound publish';
	const topic = 'room-' + randomUUID();
	const frames = [], seen = [], recoveries = [];
	let publisher, closes = 0, first, delivered, session, release;
	const server = await createTestServer({ handler: {
		...bus.hooks,
		open(ws, ctx) {
			if (bound) {
				ctx.platform.publish = ctx.platform.publish.bind(ctx.platform);
				publisher ??= bus.wrap(ctx.platform);
				ctx.platform.topicEpoch = publisher.topicEpoch;
			}
			return bus.hooks.open?.(ws, ctx);
		},
		close(ws, ctx) { closes++; return bus.hooks.close?.(ws, ctx); },
		resume: replay.resumeHook()
	} });
	try {
		const origin = mockPlatform();
		await Promise.all([client.redis.ping(), peer.redis.ping()]);
		if (bound) {
			// Only the open hook activates this bus. Keep the first connection's
			// reader but leave its replay cache cold for the next subscriber.
			server.platform.replay = replay;
			first = connect(server);
			await first.ready;
			first.ws.terminate();
			await expect.poll(() => closes, { timeout: 5000 }).toBe(1);
			await writer.publish(origin, topic, 'change', 1);
		} else {
			// This receiver exports only the resume hook. Wait for actual relay
			// delivery before the first local client subscribes.
			delivered = vi.spyOn(server.platform, 'deliverReceived');
			await sender.activate(origin);
			await bus.activate(server.platform);
			await bus.follow?.(topic);
			publisher = sender.wrap(origin);
			await writer.publish(publisher, topic, 'change', 1);
			await expect.poll(() => delivered.mock.calls.some(args => args[0] === topic), { timeout: 5000 }).toBe(true);
		}
		expect(replay.cachedEpoch(topic)).toBe(0);
		vi.stubGlobal('WebSocket', class extends WebSocket {
			constructor(url) {
				super(url);
				this.on('message', (raw, binary) => { if (!binary) frames.push(JSON.parse(raw.toString())); });
			}
			send(data, ...args) {
				const recover = typeof data === 'string' && JSON.parse(data).recover;
				if (recover) recoveries.push(recover[topic] ?? recover);
				return super.send(data, ...args);
			}
		});
		session = connectClient({ url: server.wsUrl });
		release = on(topic).subscribe(event => { if (event) seen.push(event.data); });
		const acks = () => frames.filter(m => m.type === 'subscribed' && m.topic === topic);
		await expect.poll(() => acks().length, { timeout: 5000 }).toBe(1);
		expect.soft(acks()[0].epoch).toBeUndefined();
		const publish = n => (bound ? replay : writer).publish(publisher, topic, 'change', n);
		await publish(2);
		await publish(3);
		await expect.poll(() => seen, { timeout: 5000 }).toEqual([2, 3]);
		const closed = closes;
		session.simulateOffline();
		await expect.poll(() => closes, { timeout: 5000 }).toBe(closed + 1);
		await publish(4);
		if (delivered) {
			await expect.poll(() => delivered.mock.calls.some(args => args[0] === topic && args[2] === 4), { timeout: 5000 }).toBe(true);
		}
		session.resumeOnline();
		await expect.poll(() => acks().length, { timeout: 10000 }).toBe(2);
		const epoch = await writer.currentEpoch(topic);
		expect.soft(recoveries).toEqual([{ offset: 3, epoch }]);
		expect(frames.filter(m => m.topic === '__replay:' + topic && m.event === 'msg').map(m => m.data.data)).toEqual([4]);
		expect(acks()[1].epoch).toBe(epoch);
	} finally {
		first?.ws.terminate();
		delivered?.mockRestore();
		release?.();
		session?.close();
		vi.unstubAllGlobals();
		await server.close();
		await bus.deactivate();
		await sender.deactivate();
		replay.destroy();
		writer.destroy();
		await client.quit();
		await peer.quit();
	}
});

it.runIf(nativeTestServer)('shares replay participation with later connections when only the open hook activates pub/sub', async () => {
	const client = createBackendClient({ keyPrefix: 'inttest-open:' + randomUUID() + ':' });
	const bus = createPubSubBus(client, { channel: client.key('bus'), platformContract: TEST_PLATFORM_CONTRACT });
	const replay = createReplay(client, { size: 10, ttlSeconds: 60 });
	let publisher;
	const server = await createTestServer({ handler: {
		open(ws, ctx) {
			publisher ??= bus.wrap(ctx.platform);
			return bus.hooks.open(ws, ctx);
		}
	} });
	const first = connect(server);
	let second;
	try {
		await first.ready;
		expect((await first.subscribe('room', 1)).epoch).toBeTypeOf('number');
		await replay.publish(publisher, 'room', 'change', 1);
		second = connect(server);
		await second.ready;
		expect((await second.subscribe('room', 1)).epoch).toBeUndefined();
		expect(publisher.topicEpoch('room')).toBe(0);
	} finally {
		first.ws.terminate();
		second?.ws.terminate();
		await server.close();
		await bus.deactivate();
		replay.destroy();
		await client.quit();
	}
});
