import { afterEach, describe, expect, it } from 'vitest';
import { TEST_PLATFORM_CONTRACT } from 'svelte-adapter-uws/platform-contract';
import { createPresence } from '../../src/redis/presence.js';
import { createCursor } from '../../src/redis/cursor.js';
import { createGroup } from '../../src/redis/groups.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { createReplay } from '../../src/redis/replay.js';
import { mockRedisClient } from '../../src/testing/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';

let uWS;
try { uWS = (await import('svelte-adapter-uws/internal/native')).default; } catch { uWS = null; }
if (!uWS && process.env.REQUIRE_UWS === '1') throw new Error('uWebSockets.js is required');
const describeUWS = uWS ? describe : describe.skip;

const cleanups = [];
afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

async function connect(url) {
	const { WebSocket } = await import('ws');
	const ws = new WebSocket(url);
	const messages = [];
	ws.on('message', (raw, binary) => {
		if (!binary) {
			try { messages.push(JSON.parse(raw.toString())); } catch { /* not JSON */ }
		}
	});
	await new Promise((resolve, reject) => {
		ws.once('open', resolve);
		ws.once('error', reject);
	});
	cleanups.push(() => ws.close());
	return {
		messages,
		send: (message) => ws.send(JSON.stringify(message)),
		async ack(ref) {
			await expect.poll(() => messages.find((m) => m.ref === ref), { timeout: 3000 }).toBeDefined();
			return messages.find((m) => m.ref === ref);
		},
		async frame(match) {
			await expect.poll(() => messages.find(match), { timeout: 3000 }).toBeDefined();
			return messages.find(match);
		}
	};
}

const plugins = {
	presence: (redis) => createPresence(redis, { key: 'id', topicThrottle: 0, binary: false }),
	cursor: (redis) => createCursor(redis),
	groups: (redis) => createGroup(redis, 'lobby')
};

async function start(plugin, wrap, options = {}) {
	const { createTestServer } = await import('svelte-adapter-uws/testing');
	const subscribe = wrap ? (ws, topic, ctx) => plugin.hooks.subscribe(ws, topic, ctx) : plugin.hooks.subscribe;
	const server = await createTestServer({
		authorizeWireSubscribe: true,
		...options,
		handler: {
			upgrade() { return { id: 'u1' }; },
			subscribe,
			close: plugin.hooks.close
		}
	});
	cleanups.push(() => server.close());
	return server;
}

describeUWS('plugin subscribe hooks keep the server-grant gate armed', () => {
	for (const [name, make] of Object.entries(plugins)) {
		it(`${name}: exporting hooks.subscribe as-is refuses an ungranted application topic`, async () => {
			const plugin = make(mockRedisClient(name + '-se:'));
			cleanups.push(() => plugin.destroy?.());
			const server = await start(plugin, false);
			const client = await connect(server.wsUrl);
			client.send({ type: 'subscribe', topic: 'private-room', ref: 1 });
			expect(await client.ack(1)).toMatchObject({ type: 'subscribe-denied', topic: 'private-room' });
		});

		it(`${name}: a wrapper function is app code and the gate steps aside`, async () => {
			const plugin = make(mockRedisClient(name + '-wr:'));
			cleanups.push(() => plugin.destroy?.());
			const server = await start(plugin, true);
			const client = await connect(server.wsUrl);
			client.send({ type: 'subscribe', topic: 'private-room', ref: 1 });
			expect(await client.ack(1)).toMatchObject({ type: 'subscribed', topic: 'private-room' });
		});
	}
});

// The sharded bus wired as its README shows: activated in init, its hooks
// exported from the handler module. `pick` selects and optionally wraps them.
async function startSharded(pick, extra = {}) {
	const { createTestServer } = await import('svelte-adapter-uws/testing');
	const redis = mockRedisClient('sharded-se:');
	const bus = createShardedBus(redis, { platformContract: TEST_PLATFORM_CONTRACT });
	const sockets = [];
	const server = await createTestServer({
		authorizeWireSubscribe: true,
		handler: {
			async init({ platform }) { await bus.activate(platform); },
			upgrade() { return { id: 'u1' }; },
			open(ws) { sockets.push(ws); },
			...pick(bus.hooks),
			...(typeof extra === 'function' ? extra(redis) : extra)
		}
	});
	cleanups.push(async () => {
		await server.close();
		await bus.deactivate();
	});
	return { server, bus, redis, sockets };
}

// The server-side socket of the next client to connect.
async function connectWithSocket(started) {
	const before = started.sockets.length;
	const client = await connect(started.server.wsUrl);
	await expect.poll(() => started.sockets.length, { timeout: 3000 }).toBe(before + 1);
	return { client, ws: started.sockets[before] };
}

const asExported = ({ subscribe, subscribeBatch, unsubscribe, close }) => ({ subscribe, subscribeBatch, unsubscribe, close });

describeUWS('sharded bus subscribe hooks keep the server-grant gate armed', () => {
	it('subscribe: exporting it as-is refuses an ungranted application topic', async () => {
		const started = await startSharded(({ subscribe, unsubscribe, close }) => ({ subscribe, unsubscribe, close }));
		const { client } = await connectWithSocket(started);
		client.send({ type: 'subscribe', topic: 'private-room', ref: 1 });
		expect(await client.ack(1)).toMatchObject({ type: 'subscribe-denied', topic: 'private-room', reason: 'FORBIDDEN' });
		started.server.platform.publish('private-room', 'created', { n: 1 });
		// The second ack is written after the publish, so a delivered frame
		// would already have arrived.
		client.send({ type: 'subscribe', topic: 'another-room', ref: 2 });
		await client.ack(2);
		expect(client.messages.filter((m) => m.topic === 'private-room' && m.event === 'created')).toEqual([]);
	});

	it('subscribe: a topic the server granted is followed and delivered', async () => {
		const started = await startSharded(asExported);
		const { client, ws } = await connectWithSocket(started);
		expect(await started.server.platform.subscribe(ws, 'lobby')).toBe(null);
		expect(started.bus.localSubjects(started.server.platform)).toEqual([{ topic: 'lobby', count: 1 }]);
		// A second instance on the same Redis publishes; the frame arrives
		// because the marked hook still ran and followed the shard channel.
		const peer = createShardedBus(started.redis, { platformContract: TEST_PLATFORM_CONTRACT });
		const peerPlatform = mockPlatform();
		await peer.activate(peerPlatform);
		cleanups.push(() => peer.deactivate());
		peer.wrap(peerPlatform).publish('lobby', 'msg', { n: 1 });
		expect(await client.frame((m) => m.topic === 'lobby' && m.event === 'msg')).toMatchObject({ data: { n: 1 } });
	});

	it('subscribe: a wrapper function is app code and the gate steps aside', async () => {
		const started = await startSharded((hooks) => ({
			subscribe: (ws, topic, ctx) => hooks.subscribe(ws, topic, ctx),
			unsubscribe: hooks.unsubscribe,
			close: hooks.close
		}));
		const { client } = await connectWithSocket(started);
		client.send({ type: 'subscribe', topic: 'private-room', ref: 1 });
		expect(await client.ack(1)).toMatchObject({ type: 'subscribed', topic: 'private-room' });
	});

	it('subscribeBatch: exporting it alone refuses ungranted topics on both subscribe frames', async () => {
		const started = await startSharded(({ subscribeBatch, unsubscribe, close }) => ({ subscribeBatch, unsubscribe, close }));
		const { client } = await connectWithSocket(started);
		client.send({ type: 'subscribe-batch', topics: ['private-room', 'other-room'], ref: 1 });
		expect(await client.frame((m) => m.ref === 1 && m.topic === 'private-room')).toMatchObject({ type: 'subscribe-denied', reason: 'FORBIDDEN' });
		expect(await client.frame((m) => m.ref === 1 && m.topic === 'other-room')).toMatchObject({ type: 'subscribe-denied', reason: 'FORBIDDEN' });
		client.send({ type: 'subscribe', topic: 'private-room', ref: 2 });
		expect(await client.ack(2)).toMatchObject({ type: 'subscribe-denied', topic: 'private-room', reason: 'FORBIDDEN' });
	});

	it('subscribeBatch: a wrapper function is app code and the gate steps aside', async () => {
		const started = await startSharded((hooks) => ({
			subscribeBatch: (ws, topics, ctx) => hooks.subscribeBatch(ws, topics, ctx),
			unsubscribe: hooks.unsubscribe,
			close: hooks.close
		}));
		const { client } = await connectWithSocket(started);
		client.send({ type: 'subscribe-batch', topics: ['private-room'], ref: 1 });
		expect(await client.ack(1)).toMatchObject({ type: 'subscribed', topic: 'private-room' });
	});

	it('resume: a client holding no grant gets no replay frames, a granted one gets the history', async () => {
		let replay;
		const started = await startSharded(asExported, (redis) => {
			replay = createReplay(redis);
			return { resume: replay.resumeHook() };
		});
		await replay.publish(started.server.platform, 'private-room', 'created', { n: 1 });
		await replay.publish(started.server.platform, 'private-room', 'created', { n: 2 });

		const { client: stranger } = await connectWithSocket(started);
		stranger.send({ type: 'resume', sessionId: 'session-a', lastSeenSeqs: { 'private-room': 0 } });
		await stranger.frame((m) => m.type === 'resumed');

		const { client: member, ws } = await connectWithSocket(started);
		expect(await started.server.platform.subscribe(ws, 'private-room')).toBe(null);
		member.send({ type: 'resume', sessionId: 'session-b', lastSeenSeqs: { 'private-room': 0 } });
		await member.frame((m) => m.type === 'resumed');

		const replayed = (client) => client.messages.filter((m) => m.topic === '__replay:private-room').map((m) => m.event);
		expect(replayed(member)).toEqual(['msg', 'msg', 'end']);
		expect(replayed(stranger)).toEqual([]);
	});
});

describeUWS('plugin channels under an armed server-grant gate', () => {
	for (const allowSystemTopicSubscribe of [false, true]) {
		it(`groups: a client joins through __group:<name> with the exported hook (allowSystemTopicSubscribe: ${allowSystemTopicSubscribe})`, async () => {
			const group = createGroup(mockRedisClient('groups-own-' + allowSystemTopicSubscribe + ':'), 'lobby');
			cleanups.push(() => group.destroy());
			const server = await start(group, false, { allowSystemTopicSubscribe });
			const client = await connect(server.wsUrl);
			client.send({ type: 'subscribe', topic: '__group:lobby', ref: 1 });
			expect(await client.ack(1)).toMatchObject({ type: 'subscribed', topic: '__group:lobby' });
			expect(await group.count()).toBe(1);
		});
	}

	it('groups: a full group refuses the subscribe', async () => {
		const group = createGroup(mockRedisClient('groups-full:'), 'lobby', { maxMembers: 1 });
		cleanups.push(() => group.destroy());
		const server = await start(group, false);
		const first = await connect(server.wsUrl);
		first.send({ type: 'subscribe', topic: '__group:lobby', ref: 1 });
		expect(await first.ack(1)).toMatchObject({ type: 'subscribed' });
		const second = await connect(server.wsUrl);
		second.send({ type: 'subscribe', topic: '__group:lobby', ref: 2 });
		expect(await second.ack(2)).toMatchObject({ type: 'subscribe-denied', topic: '__group:lobby' });
		expect(await group.count()).toBe(1);
	});

	it('groups: a __group: topic no group handles is refused', async () => {
		const group = createGroup(mockRedisClient('groups-other:'), 'lobby');
		cleanups.push(() => group.destroy());
		const server = await start(group, false);
		const client = await connect(server.wsUrl);
		client.send({ type: 'subscribe', topic: '__group:elsewhere', ref: 1 });
		expect(await client.ack(1)).toMatchObject({ type: 'subscribe-denied', topic: '__group:elsewhere' });
	});

	// Presence and cursor taps are not plugin-owned namespaces, as for the
	// adapter's own presence and cursor plugins: with the gate armed the
	// server joins a socket to them (join / attach / a granted topic).
	for (const [name, topic] of [['presence', '__presence:room'], ['cursor', '__cursor:room']]) {
		it(`${name}: a client subscribe to ${topic} is refused`, async () => {
			const plugin = plugins[name](mockRedisClient(name + '-tap:'));
			cleanups.push(() => plugin.destroy?.());
			const server = await start(plugin, false, { allowSystemTopicSubscribe: true });
			const client = await connect(server.wsUrl);
			client.send({ type: 'subscribe', topic, ref: 1 });
			expect(await client.ack(1)).toMatchObject({ type: 'subscribe-denied', topic });
		});
	}
});
