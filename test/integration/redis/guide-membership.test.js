import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import ts from 'typescript';
import { afterEach, beforeAll, expect, it, onTestFinished, vi } from 'vitest';
import { WebSocket } from 'ws';
import { inventoryMarkdown } from '../../../scripts/check-doc-code.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../../src/shared/runtime.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl, nativeTestServer } from '../helpers/capabilities.js';
import { pubsubServers } from '../helpers/named-pubsub.js';

// Loading the plugins selects an adapter. Keep that out of Bun's test collection.
let createTestServer, trackedSubscribe, knowsPageJoins, createCursor, createGroup, createPresence;
beforeAll(async () => {
	({ createTestServer } = await import('svelte-adapter-uws/testing'));
	({ trackedSubscribe } = await import('svelte-adapter-uws/subscriptions'));
	({ knowsPageJoins } = await import('../../../src/shared/ws-subscriptions.js'));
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
	return { ...app, client, connect, platform: server.platform, wsUrl: server.wsUrl };
}

function lobbyServer(overrides = {}, section = 'Joining from your own code') {
	return start('groups', {
		createGroup: (client, name, options) => createGroup(client, name, { ...options, maxMembers: 2, memberTtl: 3, ...overrides })
	}, [section]);
}

it.runIf(nativeTestServer)('joins and leaves through the topic of the group and refuses every other one', async () => {
	const { lobby, connect } = await lobbyServer({ maxMembers: 1 }, 'Usage');
	const first = await connect('first'), next = await connect('next');
	await first.subscribe('lobby', 'FORBIDDEN');
	await first.subscribe('__group:other', 'FORBIDDEN');
	await first.subscribe('__group:lobby');
	await next.subscribe('__group:lobby', 'FORBIDDEN');
	expect([lobby.has(first.ws), await lobby.count()]).toEqual([true, 1]);
	first.send('unsubscribe', '__group:lobby');
	await poll(() => lobby.count()).toBe(0);
	await next.subscribe('__group:lobby');
	next.socket.close();
	await poll(() => lobby.count()).toBe(0);
});

/** The adapter's client in a page that mounts and unmounts a component which reads the lobby. */
async function openPage(wsUrl) {
	vi.stubGlobal('window', globalThis);
	const { connect, denials, on } = await import('svelte-adapter-uws/client');
	const { group } = await import('svelte-adapter-uws/plugins/groups/client');
	const connection = connect({ url: wsUrl }), refused = [], stops = [];
	onTestFinished(() => { for (const stop of stops) stop(); connection.close(); vi.unstubAllGlobals(); });
	stops.push(denials.subscribe(denial => { if (denial) refused.push(denial.topic); }));
	return {
		refused,
		read: topic => stops.push(on(topic).subscribe(() => {})),
		mount() {
			const component = { members: [], message: null };
			const ends = [group('lobby').subscribe(event => { component.message = event; }), group('lobby').members.subscribe(members => { component.members = members; })];
			component.unmount = () => { for (const end of ends.splice(0)) end(); };
			stops.push(component.unmount);
			return component;
		}
	};
}
const roles = component => component.members.map(({ role }) => role);

it.runIf(nativeTestServer)('makes a page that reads only group() a member while the component is mounted', async ({ skip }) => {
	if (!knowsPageJoins) skip('the client of this adapter does not subscribe to a group');
	const { lobby, platform, wsUrl } = await lobbyServer({}, 'Usage');
	const page = await openPage(wsUrl);
	for (const round of ['first', 'second']) {
		const component = page.mount();
		await poll(() => roles(component)).toEqual(['member']);
		expect(await lobby.count()).toBe(1);
		await lobby.publish(platform, 'chat', round);
		await poll(() => component.message?.data).toBe(round);
		component.unmount();
		await poll(() => lobby.count()).toBe(0);
	}
	expect(page.refused).toEqual([]);
});

it.runIf(nativeTestServer)('leaves a member your code joined in the group when the component goes away', async ({ skip }) => {
	if (!knowsPageJoins) skip('this adapter does not tell who joined');
	const { lobby, platform, wsUrl } = await lobbyServer();
	const page = await openPage(wsUrl);
	page.read('lobby');
	await poll(() => lobby.count()).toBe(1);
	for (const round of ['first', 'second']) {
		const component = page.mount();
		await poll(() => roles(component)).toEqual(['member']);
		await lobby.publish(platform, 'chat', round);
		await poll(() => component.message?.data).toBe(round);
		component.unmount();
		// Another reader of the page shows that the server handled the unsubscribe.
		page.read('probe:' + round);
		await poll(() => page.refused).toContain('probe:' + round);
		expect(await lobby.count()).toBe(1);
	}
	const component = page.mount();
	await poll(() => roles(component)).toEqual(['member']);
	const [{ ws }] = lobby.localMembers();
	expect(await lobby.join(ws, platform, 'admin')).toBe(true);
	await poll(() => roles(component)).toEqual(['admin']);
	expect(await lobby.count()).toBe(1);
	expect(page.refused).toEqual(['probe:first', 'probe:second']);
});

it.runIf(nativeTestServer)('keeps a join of your code that a component comes and goes during', async ({ skip }) => {
	if (!knowsPageJoins) skip('this adapter does not tell who joined');
	const { lobby, client, platform, wsUrl } = await lobbyServer({ onJoin: () => {} });
	const page = await openPage(wsUrl);
	// A capped group with onJoin counts its members before the join takes a seat.
	const { hlen } = client.redis, held = Promise.withResolvers();
	let counting = false;
	client.redis.hlen = async (...args) => { client.redis.hlen = hlen; counting = true; await held.promise; return hlen.apply(client.redis, args); };
	page.read('lobby');
	await poll(() => counting).toBe(true);
	page.mount().unmount();
	page.read('probe');
	await poll(() => page.refused).toEqual(['probe']);
	held.resolve();
	await poll(() => lobby.count()).toBe(1);
	const component = page.mount();
	await poll(() => roles(component)).toEqual(['member']);
	await lobby.publish(platform, 'chat', 'later');
	await poll(() => component.message?.data).toBe('later');
	expect(await lobby.count()).toBe(1);
});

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
	const local = await start('cursor', { createCursor }, ['Joining and moving']);
	const peer = await start('cursor', { createCursor }, ['Joining and moving'], local.client.keyPrefix);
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
	const { local, peer, mover, viewer, platform } = await cursorRoom();
	for (const topic of [undefined, null, ['a'], {}, '', '__cursor:a', 'a"', '\ud800']) local.leaveBoard(mover.ws, { topic, platform });
	for (const topic of ['a', 'b']) {
		expect(mover.ws.isSubscribed('__cursor:' + topic)).toBe(true);
		mover.send('cursor', topic, { x: 2, y: 0 });
		await poll(() => peer.cursors.list(topic)).toMatchObject([{ user: { id: 'mover' }, data: { x: 2 } }]);
	}
	expect(viewer.frames.filter(frame => frame.event === 'remove')).toEqual([]);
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
	const { cursors, joinBoard, connect, platform } = await start('cursor', { createCursor }, ['Joining and moving', 'Together with presence'], undefined, client => {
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
	local.leaveBoard(mover.ws, { topic: 'a', platform });
	local.leaveBoard(mover.ws, { topic: 'a', platform });
	expect(mover.ws.isSubscribed('__cursor:a')).toBe(false);
	await local.cursors.remove(mover.ws, platform, 'a');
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
