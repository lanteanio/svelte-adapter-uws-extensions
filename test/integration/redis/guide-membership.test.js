import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import ts from 'typescript';
import { afterEach, beforeAll, expect, it, onTestFinished } from 'vitest';
import { WebSocket } from 'ws';
import { inventoryMarkdown } from '../../../scripts/check-doc-code.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../../src/shared/runtime.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl, nativeTestServer } from '../helpers/capabilities.js';
import { pubsubServers } from '../helpers/named-pubsub.js';

// Loading the plugins selects an adapter. Keep that out of Bun's test collection.
let createTestServer, trackedSubscribe, createCursor, createGroup, createPresence;
beforeAll(async () => {
	({ createTestServer } = await import('svelte-adapter-uws/testing'));
	({ trackedSubscribe } = await import('svelte-adapter-uws/subscriptions'));
	({ createCursor } = await import('../../../src/redis/cursor.js'));
	({ createGroup } = await import('../../../src/redis/groups.js'));
	({ createPresence } = await import('../../../src/redis/presence.js'));
});
afterEach(resetRuntimeEnv);

const poll = read => expect.poll(read, { timeout: 5000, interval: 25 });

// Run the fenced modules, resolving their application imports in memory.
function example(name, plugin, sections, client, extra) {
	const guide = readFileSync(new URL('../../../docs/extensions/' + name + '.md', import.meta.url), 'utf8');
	const imports = {
		'./redis.js': { redis: client },
		'#lib/server/boards.js': { mayOpenBoard: () => true },
		...extra?.(client),
		['svelte-adapter-uws-extensions/redis/' + name]: plugin
	};
	const app = {};
	for (const { language, content, section: heading } of inventoryMarkdown(guide)) {
		if (language !== 'js') continue;
		const setup = heading.endsWith(' > Setup');
		if (!setup && !sections.some(section => heading.endsWith(' > ' + section))) continue;
		const code = ts.transpile(content, { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ESNext });
		const exports = {};
		new Function('require', 'exports', code)(id => imports[id], exports);
		if (setup) {
			const [id, tracker] = Object.entries(exports).find(([, value]) => value.destroy);
			imports['#lib/server/' + id + '.js'] = exports;
			onTestFinished(() => tracker.destroy());
		}
		if (exports.leaveBoard) imports['#lib/server/rpc.js'] = exports;
		Object.assign(app, exports);
	}
	return app;
}

async function start(name, plugin, sections = ['Usage'], keyPrefix = 'guide:' + randomUUID() + ':', extra) {
	const client = createBackendClient({ keyPrefix });
	onTestFinished(async () => {
		try { await resetBackendKeys(client); } finally { await client.quit(); }
	});
	const app = example(name, plugin, sections, client, extra);
	const server = await createTestServer({ handler: {
		upgrade: ({ headers }) => ({
			id: headers['x-id'],
			authenticated: headers['x-id'] !== 'guest'
		}),
		...app
	} });
	onTestFinished(() => server.close());

	async function connect(id) {
		const socket = server.track(new WebSocket(server.wsUrl, { headers: { 'x-id': id } }));
		const frames = [];
		const receive = frame => frame.type === 'batch' ? frame.events.forEach(receive) : frames.push(frame);
		socket.on('message', data => receive(JSON.parse(data.toString())));
		await once(socket, 'open');
		const ws = [...server.wsConnections].find(ws => ws.getUserData().id === id);
		function send(type, topic, data) {
			const ref = randomUUID();
			socket.send(JSON.stringify({ type, topic, data, ref }));
			return ref;
		}
		async function subscribe(topic, denial) {
			const ref = send('subscribe', topic);
			await poll(() => frames.find(f => f.ref === ref)).toMatchObject(denial
				? { type: 'subscribe-denied', topic, reason: denial } : { type: 'subscribed', topic });
		}
		return { ws, socket, frames, send, subscribe };
	}
	return { ...app, client, connect, platform: server.platform };
}

function lobbyServer(overrides = {}) {
	return start('groups', {
		createGroup: (client, name, options) => createGroup(client, name, { ...options, maxMembers: 2, memberTtl: 3, ...overrides })
	});
}

it.runIf(nativeTestServer)('denies a full lobby and admits the same socket when a seat opens', async () => {
	let refused;
	const { lobby, connect, platform } = await lobbyServer({ onFull: ws => { refused = ws; } });
	const first = await connect('first'), second = await connect('second'), next = await connect('next');
	await first.subscribe('lobby');
	await second.subscribe('lobby');
	await next.subscribe('lobby', 'LOBBY_UNAVAILABLE');
	expect(refused).toBe(next.ws);
	expect(platform.subscribers('lobby')).toBe(2);
	expect(lobby.has(next.ws)).toBe(false);
	first.send('unsubscribe', 'lobby');
	await poll(() => lobby.count()).toBe(1);
	await next.subscribe('lobby');
	expect(await lobby.count()).toBe(2);
});

it.runIf(nativeTestServer).each(['closed', 'refused'])('denies a %s lobby without subscribing the socket', async reason => {
	const { lobby, connect, platform } = await lobbyServer(reason === 'refused' ? { onJoin: () => false } : {});
	if (reason === 'closed') await lobby.close(platform);
	const player = await connect('player');
	await player.subscribe('lobby', 'LOBBY_UNAVAILABLE');
	expect(player.ws.isSubscribed('lobby')).toBe(false);
	expect(player.ws.isSubscribed('__group:lobby')).toBe(false);
	expect(await lobby.count()).toBe(0);
});

it.runIf(nativeTestServer)('checks access to a granted lobby without taking its last seat', async () => {
	const { lobby, connect, platform } = await lobbyServer({ maxMembers: 1 });
	const viewer = await connect('viewer'), player = await connect('player');
	expect(trackedSubscribe(viewer.ws, 'lobby')).toBe(true);
	expect(await platform.checkSubscribe(viewer.ws, 'lobby', { requireGrant: true })).toBeNull();
	expect(await lobby.count()).toBe(0);
	expect(viewer.ws.isSubscribed('__group:lobby')).toBe(false);
	await player.subscribe('lobby');
	expect(await lobby.count()).toBe(1);
});

it.runIf(nativeTestServer)('stops lobby broadcasts and renews only the remaining seat', async () => {
	const { lobby, connect, platform, client } = await lobbyServer();
	const player = await connect('player'), peer = await connect('peer');
	await player.subscribe('lobby');
	trackedSubscribe(player.ws, 'chat');
	await peer.subscribe('lobby');
	player.send('unsubscribe', 'chat');
	await poll(() => platform.subscribers('chat')).toBe(0);
	await lobby.publish(platform, 'before', {});
	await poll(() => player.frames.some(f => f.event === 'before')).toBe(true);
	player.send('unsubscribe', 'lobby');
	player.send('unsubscribe', 'lobby');
	trackedSubscribe(player.ws, 'chat');
	const timestamps = () => client.redis.zrange(client.key('group:{lobby}:exp'), 0, -1, 'WITHSCORES');
	await poll(() => lobby.count()).toBe(1);
	const before = await timestamps();
	await poll(timestamps).not.toEqual(before);
	await lobby.publish(platform, 'after', {});
	platform.publish('chat', 'still-here', {});
	await poll(() => peer.frames.some(f => f.event === 'after')).toBe(true);
	await poll(() => player.frames.some(f => f.event === 'still-here')).toBe(true);
	expect(player.frames.some(f => f.event === 'after')).toBe(false);
	expect(await lobby.count()).toBe(1);
	player.socket.close();
	peer.socket.close();
	await poll(() => lobby.count()).toBe(0);
});

function presenceSubscriptions(client) {
	// PUBSUB NUMSUB is node-local, including on a cluster.
	const nodes = pubsubServers(client);
	onTestFinished(() => { for (const node of nodes) if (node !== client.redis) node.disconnect(); });
	return async topic => {
		const channel = client.key('presence:events:' + topic);
		const replies = await Promise.all(nodes.map(node => node.pubsub('NUMSUB', channel)));
		return replies.reduce((sum, reply) => sum + Number(reply[1]), 0);
	};
}

it.runIf(nativeTestServer && hashFieldTtl).each(['Usage', 'Zero-config hooks'])('leaves one presence room with its observer role and keeps the other (%s)', async section => {
	const { presence, connect, client, platform } = await start('presence', {
		createPresence: (client, options) => createPresence(client, { ...options, heartbeat: 100, grace: 0 })
	}, [section]);
	const subscriptions = presenceSubscriptions(client);
	if (section === 'Zero-config hooks') {
		const guest = await connect('guest');
		await guest.subscribe('room:a', 'UNAUTHENTICATED');
		expect(trackedSubscribe(guest.ws, 'room:a')).toBe(true);
		expect(await platform.checkSubscribe(guest.ws, 'room:a', { requireGrant: true })).toBe('UNAUTHENTICATED');
	}
	const member = await connect('member');
	await member.subscribe('room:a');
	await member.subscribe('room:b');
	// The client store asks for a snapshot, which makes the participant an observer too.
	member.frames.length = 0;
	member.send('presence-snapshot', 'room:a');
	await poll(() => member.frames.some(f => f.topic === '__presence:room:a' && f.event === 'state')).toBe(true);
	expect(await subscriptions('room:a')).toBe(1);
	member.send('unsubscribe', 'room:a');
	member.send('unsubscribe', 'room:a');
	await poll(() => presence.count('room:a')).toBe(0);
	await poll(() => subscriptions('room:a')).toBe(0);
	expect(member.ws.isSubscribed('__presence:room:a')).toBe(false);
	member.frames.length = 0;
	await poll(() => member.frames.some(f => f.topic === '__presence:room:b' && f.event === 'heartbeat' && f.data.member)).toBe(true);
	expect(await presence.count('room:a')).toBe(0);
	expect(await presence.count('room:b')).toBe(1);
	expect(await subscriptions('room:b')).toBe(1);
	member.socket.close();
	await poll(() => presence.count('room:b')).toBe(0);
	await poll(() => subscriptions('room:b')).toBe(0);
});

async function cursorRoom() {
	// Shorten the renewal delay only. Redis time and socket delivery stay live.
	setRuntimeEnv({ timers: { set: (fn, ms, ...args) => setTimeout(fn, ms === 30000 ? 150 : ms, ...args) } });
	const local = await start('cursor', { createCursor });
	const peer = await start('cursor', { createCursor }, ['Usage'], local.client.keyPrefix);
	const mover = await local.connect('mover'), viewer = await peer.connect('viewer');
	const { platform } = local;
	for (const topic of ['a', 'b']) {
		await peer.joinBoard(viewer.ws, { topic, platform: peer.platform });
		await local.joinBoard(mover.ws, { topic, platform });
		mover.send('cursor', topic, { x: 1, y: 0 });
		await poll(() => peer.cursors.list(topic)).toHaveLength(1);
	}
	return { local, peer, mover, viewer, platform };
}

it.runIf(nativeTestServer)('keeps both active cursors on a missing or invalid leave topic', async () => {
	const { local, peer, mover, platform } = await cursorRoom();
	for (const topic of [undefined, null, ['a']]) {
		expect(await local.leaveBoard(mover.ws, { topic, platform })).toEqual({ error: 'INVALID_TOPIC' });
	}
	for (const topic of ['', '__cursor:a', 'a"', '\ud800']) await local.leaveBoard(mover.ws, { topic, platform });
	for (const topic of ['a', 'b']) {
		expect(mover.ws.isSubscribed('__cursor:' + topic)).toBe(true);
		expect(await peer.cursors.list(topic)).toMatchObject([{ user: { id: 'mover' } }]);
	}
});

it.runIf(nativeTestServer)('withdraws the cursor on a room unsubscribe while another room stays live', async () => {
	const { peer, mover } = await cursorRoom();
	trackedSubscribe(mover.ws, 'a');
	mover.send('unsubscribe', 'a');
	await poll(() => peer.cursors.list('a')).toEqual([]);
	expect(mover.ws.isSubscribed('__cursor:a')).toBe(false);
	expect(mover.ws.isSubscribed('__cursor:b')).toBe(true);
	expect(await peer.cursors.list('b')).toHaveLength(1);
});

it.runIf(nativeTestServer && hashFieldTtl)('shares one set of hooks between cursors and presence', async () => {
	let presence;
	const { cursors, joinBoard, connect, platform } = await start('cursor', { createCursor }, ['Usage', 'Together with presence'], undefined, client => {
		presence = createPresence(client, { key: 'id' });
		onTestFinished(() => presence.destroy());
		return { '#lib/server/presence.js': { presence } };
	});
	const member = await connect('member');
	expect(await platform.subscribe(member.ws, 'a')).toBeNull();
	await joinBoard(member.ws, { topic: 'a', platform });
	member.frames.length = 0;
	member.send('cursor', 'a', { x: 1, y: 0 });
	member.send('presence-snapshot', 'a');
	await poll(() => cursors.list('a')).toMatchObject([{ user: { id: 'member' }, data: { x: 1 } }]);
	await poll(() => member.frames.find(f => f.topic === '__presence:a' && f.event === 'state')?.data).toEqual({ member: { id: 'member' } });
	member.send('unsubscribe', 'a');
	await poll(() => cursors.list('a')).toEqual([]);
	await poll(() => presence.count('a')).toBe(0);
	expect(member.ws.isSubscribed('__cursor:a')).toBe(false);
	expect(member.ws.isSubscribed('__presence:a')).toBe(false);
});

it.runIf(nativeTestServer)('withdraws just the departed cursor from peer snapshots and roster renewals', async () => {
	const { local, peer, mover, viewer, platform } = await cursorRoom();
	const [{ key }] = await peer.cursors.list('a');
	const other = await local.connect('other');
	await local.joinBoard(other.ws, { topic: 'a', platform });
	other.send('cursor', 'a', { x: 4, y: 0 });
	await poll(() => peer.cursors.list('a')).toHaveLength(2);
	await local.leaveBoard(mover.ws, { topic: 'a', platform });
	await local.leaveBoard(mover.ws, { topic: 'a', platform });
	expect(mover.ws.isSubscribed('__cursor:a')).toBe(false);
	expect(await peer.cursors.list('a')).toMatchObject([{ user: { id: 'other' } }]);
	await poll(() => viewer.frames.some(f => f.topic === '__cursor:a' && f.event === 'remove' && f.data.key === key)).toBe(true);
	viewer.frames.length = 0;
	mover.send('cursor', 'a', { x: 2, y: 0 });
	mover.send('cursor', 'b', { x: 3, y: 0 });
	await poll(async () => (await peer.cursors.list('b'))[0]?.data.x).toBe(3);
	const renewed = topic => viewer.frames.filter(f => f.topic === '__cursor:' + topic && f.event === 'roster')
		.flatMap(f => f.data.map(entry => entry.user.id));
	await poll(() => renewed('b')).toContain('mover');
	await poll(() => renewed('a')).toContain('other');
	expect(renewed('a')).not.toContain('mover');
	const late = await peer.connect('late');
	await peer.joinBoard(late.ws, { topic: 'a', platform: peer.platform });
	await poll(() => late.frames.find(f => f.topic === '__cursor:a' && f.event === 'catalog')?.data)
		.toMatchObject([{ user: { id: 'other' } }]);
	mover.socket.close();
	await poll(() => peer.cursors.list('b')).toEqual([]);
	expect(await peer.cursors.list('a')).toMatchObject([{ user: { id: 'other' } }]);
});
