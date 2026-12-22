import { afterEach, describe, expect, it, vi } from 'vitest';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { TEST_PLATFORM_CONTRACT } from 'svelte-adapter-uws/platform-contract';
import { createCursor as createLocalCursor } from 'svelte-adapter-uws/plugins/cursor';
import { createPresence as createLocalPresence } from 'svelte-adapter-uws/plugins/presence';
import { createPresence } from '../../src/redis/presence.js';
import { createCursor } from '../../src/redis/cursor.js';
import { createGroup } from '../../src/redis/groups.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { createReplay } from '../../src/redis/replay.js';
import { mockRedisClient } from '../../src/testing/mock-redis.js';
import { loadDocExample } from '../helpers/doc-example.js';
import { mockPlatform } from '../helpers/mock-platform.js';

let uWS;
try { uWS = (await import('svelte-adapter-uws/internal/native')).default; } catch { uWS = null; }
if (!uWS && process.env.REQUIRE_UWS === '1') throw new Error('uWebSockets.js is required');
const describeUWS = uWS ? describe : describe.skip;

const cleanups = [];
afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});

async function connect(url, headers) {
	const { WebSocket } = await import('ws');
	const ws = new WebSocket(url, { headers });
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

describeUWS.each([
	['in-memory presence', '__presence:', () => createLocalPresence({ key: 'id' })],
	['Redis presence', '__presence:', () => plugins.presence(mockRedisClient('observer-presence:'))],
	['in-memory cursor', '__cursor:', () => createLocalCursor()],
	['Redis cursor', '__cursor:', () => plugins.cursor(mockRedisClient('observer-cursor:'))]
])('observer checks with the exported %s hook', (_name, prefix, make) => {
	it.each([[false, null], [true, 'FORBIDDEN']])('authorizeWireSubscribe: %s', async (authorizeWireSubscribe, answer) => {
		const plugin = make();
		cleanups.push(() => plugin.destroy?.());
		const server = await start(plugin, false, { authorizeWireSubscribe });
		await connect(server.wsUrl);
		const [ws] = server.wsConnections;
		for (const topic of ['room', prefix + 'room']) {
			expect(await server.platform.checkSubscribe(ws, topic, { requireGrant: true })).toBe(answer);
		}
		// Asking changes nothing on the connection.
		expect(ws.getTopics()).toEqual([]);
		if (plugin.list && prefix === '__presence:') expect(await plugin.list('room')).toEqual([]);
	});
});

describeUWS('what a viewer who does not hold the room receives', () => {
	const select = ({ id }) => ({ id });
	const ask = { presence: { type: 'presence-snapshot', topic: 'room' }, cursor: { type: 'cursor-snapshot', topic: 'room' } };

	// A member is in the room. Resolves what the viewer's requests delivered.
	async function view({ presence, cursor }, hooks, authorizeWireSubscribe) {
		const server = await createTestServer({
			authorizeWireSubscribe,
			handler: {
				...hooks,
				upgrade: ({ headers }) => ({ id: headers['x-id'] }),
				message(ws, ctx) {
					if (ctx.msg.type === 'ping') return void ctx.platform.send(ws, 'control', 'pong', null);
					const own = { ...ctx, data: ctx.msg };
					if (!presence?.hooks.message(ws, own)) cursor?.hooks.message(ws, own);
				}
			}
		});
		cleanups.push(() => server.close());
		await connect(server.wsUrl, { 'x-id': 'member' });
		const [member] = server.wsConnections;
		await presence?.join(member, 'room', server.platform);
		if (cursor) {
			await cursor.attach(member, 'room', server.platform);
			cursor.update(member, 'room', { x: 3, y: 4 }, server.platform);
		}
		const viewer = await connect(server.wsUrl, { 'x-id': 'viewer' });
		if (presence) viewer.send(ask.presence);
		if (cursor) viewer.send(ask.cursor);
		viewer.send({ type: 'ping' });
		await viewer.frame((m) => m.event === 'pong');
		await new Promise((resolve) => setTimeout(resolve, 60));
		const text = (topic) => JSON.stringify(viewer.messages.filter((m) => m.topic === topic));
		return {
			presence: text('__presence:room').includes('"member"'),
			cursor: text('__cursor:room').includes('"member"') && text('__cursor:room').includes('"x":3')
		};
	}

	it.each([
		['in-memory', () => createLocalCursor({ select, binary: false })],
		['Redis', () => createCursor(mockRedisClient('viewer-cursor:'), { select, binary: false })]
	])('%s cursors: the positions with public topics, nothing when armed', async (_name, make) => {
		for (const armed of [false, true]) {
			const cursor = make();
			cleanups.push(() => cursor.destroy?.());
			const { subscribe, close } = cursor.hooks;
			expect(await view({ cursor }, { subscribe, close }, armed)).toEqual({ presence: false, cursor: !armed });
		}
	});

	it.each([
		['subscribe', (bus) => ({ subscribe: bus.subscribe })],
		['subscribeBatch', (bus) => ({ subscribeBatch: bus.subscribeBatch })],
		['both hooks', (bus) => ({ subscribe: bus.subscribe, subscribeBatch: bus.subscribeBatch })],
		['subscribeBatch beside the presence subscribe', (bus, presence) => ({ subscribe: presence.subscribe, subscribeBatch: bus.subscribeBatch })]
	])('the sharded bus exporting %s: both snapshots with public topics, nothing when armed', async (_name, pick) => {
		for (const armed of [false, true]) {
			const redis = mockRedisClient('viewer-sharded:');
			const bus = createShardedBus(redis, { platformContract: TEST_PLATFORM_CONTRACT });
			const presence = createPresence(redis, { key: 'id', select, binary: false });
			const cursor = createCursor(redis, { select, binary: false });
			cleanups.push(() => bus.deactivate(), () => presence.destroy(), () => cursor.destroy());
			const seen = await view({ presence, cursor }, {
				init: ({ platform }) => bus.activate(platform), ...pick(bus.hooks, presence.hooks),
				unsubscribe: bus.hooks.unsubscribe, close: bus.hooks.close
			}, armed);
			expect(seen).toEqual({ presence: !armed, cursor: !armed });
			expect(await presence.list('room')).toEqual([{ id: 'member' }]);
		}
	});
});

// The sharded bus wired as its README shows: activated in init, its hooks
// exported from the handler module. `pick` selects and optionally wraps them.
async function startSharded(pick, extra = {}) {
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

// The handler files the guides print, in an app that exports `upgrade`.
describeUWS('documented ways to allow topics behind an upgrade hook', () => {
	async function serve(handler, options) {
		const server = await createTestServer({ handler, ...options });
		cleanups.push(() => server.close());
		return server;
	}
	async function answer(client, topic) {
		const ref = 'to-' + topic;
		client.send({ type: 'subscribe', topic, ref });
		const { type, reason } = await client.ack(ref);
		return type === 'subscribed' ? 'subscribed' : reason;
	}
	function trackPresence() {
		const presence = plugins.presence(mockRedisClient('guide-presence:'));
		cleanups.push(() => presence.destroy());
		const names = async (topic) => (await presence.list(topic)).map(user => user.id);
		return { presence, names, modules: { '#lib/server/presence.js': { presence } } };
	}

	it('a subscribe hook of the app admits the topics it allows', async () => {
		const { modules, names } = trackPresence();
		const handler = await loadDocExample('docs/operations/authorization.md', 'mayJoin', { modules: {
			...modules,
			'#lib/server/users.js': {
				findUser: async session => (session === 's1' ? { id: 'ann', name: 'Ann' } : undefined),
				mayJoin: async (id, topic) => id === 'ann' && topic === 'team'
			}
		} });
		const server = await serve(handler);
		const client = await connect(server.wsUrl, { cookie: 'session_id=s1' });
		expect(await answer(client, 'team')).toBe('subscribed');
		expect(await answer(client, 'board')).toBe('FORBIDDEN');
		expect(await names('team')).toEqual(['ann']);
		expect(await names('board')).toEqual([]);
		await expect(connect(server.wsUrl)).rejects.toThrow('401');
	});

	it('the presence wrapper admits signed-in users to the topics it names', async () => {
		const { modules, names } = trackPresence();
		const handler = await loadDocExample('docs/extensions/presence.md', 'UNAUTHENTICATED', { modules });
		const upgrade = ({ headers }) => ({ id: headers['x-id'], authenticated: headers['x-id'] !== 'guest' });
		const server = await serve({ ...handler, upgrade });
		const ann = await connect(server.wsUrl, { 'x-id': 'ann' });
		expect(await answer(ann, 'room:1')).toBe('subscribed');
		expect(await answer(ann, 'invoices')).toBe('FORBIDDEN');
		expect(await answer(await connect(server.wsUrl, { 'x-id': 'guest' }), 'room:1')).toBe('UNAUTHENTICATED');
		expect(await names('room:1')).toEqual(['ann']);
		expect(await names('invoices')).toEqual([]);
	});

	it.each([
		['presence', 'The topics clients may join', 'room:1'],
		['groups', "topic !== 'lobby'", 'lobby']
	])('the usage example of %s lets clients into no other topic', async (page, marker, topic) => {
		const lobby = createGroup(mockRedisClient('guide-group:'), 'lobby', { maxMembers: 1, platformContract: TEST_PLATFORM_CONTRACT });
		cleanups.push(() => lobby.destroy());
		const { modules } = trackPresence();
		const handler = await loadDocExample(`docs/extensions/${page}.md`, marker, { modules: { ...modules, '#lib/server/lobby.js': { lobby } } });
		const server = await serve({ ...handler, upgrade: ({ headers }) => ({ id: headers['x-id'] }) });
		const ann = await connect(server.wsUrl, { 'x-id': 'ann' });
		expect(await answer(ann, topic)).toBe('subscribed');
		expect(await answer(ann, 'invoices')).toBe('FORBIDDEN');
		// The group has one place.
		const bob = await connect(server.wsUrl, { 'x-id': 'bob' });
		expect(await answer(bob, topic)).toBe(page === 'groups' ? 'LOBBY_UNAVAILABLE' : 'subscribed');
	});

	it('the cursor example opens only the boards the user may open', async () => {
		const cursors = plugins.cursor(mockRedisClient('guide-cursor:'));
		cleanups.push(() => cursors.destroy());
		const { joinBoard } = await loadDocExample('docs/extensions/cursor.md', 'mayOpenBoard', { modules: {
			'#lib/server/cursors.js': { cursors }, '#lib/server/boards.js': { mayOpenBoard: async (id, topic) => id === 'ann' && topic === 'board:1' }
		} });
		let socket;
		const server = await serve({ upgrade: () => ({ id: 'ann' }), open(ws) { socket = ws; } });
		await connect(server.wsUrl);
		expect(await joinBoard(socket, { topic: 'board:2', platform: server.platform })).toEqual({ error: 'FORBIDDEN' });
		expect(server.platform.subscribers('__cursor:board:2')).toBe(0);
		expect(await joinBoard(socket, { topic: 'board:1', platform: server.platform })).toBeUndefined();
		expect(server.platform.subscribers('__cursor:board:1')).toBe(1);
	});

	it.each([
		['a grant from the server', { open: (ws, { platform }) => platform.subscribe(ws, 'team') }, {}, 'FORBIDDEN'],
		['public topics', {}, { authorizeWireSubscribe: false }, 'subscribed']
	])('the exported presence hooks work with %s', async (_name, hooks, options, other) => {
		const { modules, names } = trackPresence();
		const handler = await loadDocExample('docs/extensions/presence.md', 'export const { subscribe, message', { modules });
		// Adapters without the default have to arm the gate themselves.
		const server = await serve({ ...handler, ...hooks, upgrade: () => ({ id: 'ann' }) }, { authorizeWireSubscribe: true, ...options });
		const client = await connect(server.wsUrl);
		expect(await answer(client, 'team')).toBe('subscribed');
		expect(await names('team')).toEqual(['ann']);
		expect(await answer(client, 'board')).toBe(other);
	});

	it.each([
		['subscribe', 'let distributed;', 'subscribe'],
		['subscribeBatch', 'wireTopics: ctx.wireTopics', 'subscribe-batch']
	])('the sharded bus follows only the topics its %s wrapper allows', async (name, marker, type) => {
		const bus = createShardedBus(mockRedisClient('guide-sharded:'), { platformContract: TEST_PLATFORM_CONTRACT });
		const handler = await loadDocExample('docs/extensions/sharded-pubsub.md', marker, { modules: { '#lib/server/bus.js': { bus } } });
		expect(Object.keys(handler)).toContain(name);
		const server = await serve({ ...handler, upgrade: () => ({ id: 'ann' }) });
		cleanups.push(() => bus.deactivate());
		const client = await connect(server.wsUrl);
		expect(await answer(client, 'chat:one')).toBe('subscribed');
		expect(await answer(client, 'private')).toBe('FORBIDDEN');
		if (type === 'subscribe-batch') {
			client.send({ type, topics: ['secret', 'chat:two', 'hidden', 'chat:three'], ref: 'batch' });
			await expect.poll(() => client.messages.filter(m => m.ref === 'batch')).toHaveLength(4);
			expect(client.messages.filter(m => m.ref === 'batch').map(m => [m.topic, m.type, m.reason]).sort()).toEqual([
				['chat:three', 'subscribed', undefined], ['chat:two', 'subscribed', undefined],
				['hidden', 'subscribe-denied', 'FORBIDDEN'], ['secret', 'subscribe-denied', 'FORBIDDEN']
			]);
			// A prefix gate passes the wire names beside the rewritten topics.
			const follow = vi.spyOn(bus.hooks, 'subscribeBatch').mockResolvedValue(undefined);
			await handler.subscribeBatch({}, ['off', 'chat:four'], { platform: server.platform, wireTopics: ['@t/off', '@t/four'] });
			expect(follow).toHaveBeenCalledWith({}, ['chat:four'], { platform: server.platform, wireTopics: ['@t/four'] });
		}
		const followed = bus.localSubjects(server.platform).map(({ topic }) => topic).sort();
		expect(followed).toEqual(type === 'subscribe' ? ['chat:one'] : ['chat:one', 'chat:three', 'chat:two']);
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
