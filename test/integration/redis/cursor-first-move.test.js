import { afterEach, describe, expect, it } from 'vitest';
import { createCursor } from '../../../src/redis/cursor.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../../src/shared/runtime.js';
import { snapshotRows } from '../../helpers/cursor-erasure.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { mockWs } from '../../helpers/mock-ws.js';
import { createBackendClient, isClusterBackend, resetBackendKeys } from '../helpers/backend.js';

// A first move is relayed before its row reaches the room hash. These cases put
// an instance into that gap: it misses the relay and reads the room too early.
const PREFIX = 'inttest-cursor-first-move:';
// Well below the 30 s renewal, which would name the mover without a position.
const DELIVERY = { timeout: 15_000, interval: 10 };
// An interval no other timer in the process uses, so a test can hold it.
const HELD_INTERVAL = 98_765;

const instances = [];
const clients = [];
const makeClient = () => {
	const client = createBackendClient({ keyPrefix: PREFIX });
	clients.push(client);
	return client;
};
afterEach(async () => {
	resetRuntimeEnv();
	for (const { cursors } of instances.splice(0)) cursors.destroy();
	if (clients.length) await resetBackendKeys(clients[0]);
	await Promise.all(clients.splice(0).map(client => client.quit()));
});

/** Every relay connection the client opens, with a gate in front of its SUBSCRIBE. */
function relayConnections(client) {
	const connections = [], wrapped = new WeakSet();
	let gate = Promise.resolve();
	function track(connection) {
		const subscribe = connection.subscribe.bind(connection);
		connection.subscribe = (...args) => gate.then(() => subscribe(...args));
		connections.push(connection);
		return connection;
	}
	const duplicate = client.duplicate.bind(client);
	client.duplicate = (...args) => {
		const connection = duplicate(...args);
		if (!isClusterBackend()) return track(connection);
		// A Cluster keeps its subscriptions on a duplicate of one of its nodes.
		const nodes = connection.nodes.bind(connection);
		connection.nodes = (...role) => {
			const found = nodes(...role);
			for (const node of found) {
				if (wrapped.has(node)) continue;
				wrapped.add(node);
				const duplicateNode = node.duplicate.bind(node);
				node.duplicate = (...options) => track(duplicateNode(...options));
			}
			return found;
		};
		return connection;
	};
	return {
		cut() { connections.at(-1).stream.destroy(); },
		hold() {
			const held = Promise.withResolvers();
			gate = held.promise;
			return held.resolve;
		}
	};
}

function instance(options = {}) {
	const client = makeClient(), relay = relayConnections(client);
	const cursors = createCursor(client, { binary: false, throttle: 0, ...options });
	const platform = mockPlatform(), frames = [];
	const { publish, send, publishBatched } = platform;
	platform.publish = (topic, event, data, ...rest) => { frames.push({ topic, event, data }); return publish.call(platform, topic, event, data, ...rest); };
	platform.publishBatched = (messages, ...rest) => { frames.push(...messages); return publishBatched.call(platform, messages, ...rest); };
	platform.send = (ws, topic, event, data, ...rest) => { frames.push({ ws, topic, event, data }); return send.call(platform, ws, topic, event, data, ...rest); };
	const created = { client, cursors, platform, relay, frames };
	instances.push(created);
	return created;
}

/** What the client of this socket draws for the room: the users it has a position for. */
function drawn({ frames }, ws, room) {
	const users = new Map(), positions = new Map();
	for (const { ws: target, topic, event, data } of frames) {
		if (topic !== '__cursor:' + room || (target && target !== ws)) continue;
		if (event === 'catalog') { users.clear(); for (const { key, user } of data) users.set(key, user); }
		if (event === 'join') users.set(data.key, data.user);
		if (event === 'roster') for (const { key, user } of data) if (!users.has(key)) users.set(key, user);
		if (event === 'update') positions.set(data.key, data.data);
		if (event === 'bulk') for (const { key, data: position } of data) positions.set(key, position);
		if (event === 'remove') { users.delete(data.key); positions.delete(data.key); }
	}
	return [...positions].filter(([key]) => users.has(key)).map(([key, data]) => ({ user: users.get(key), data }));
}

/** Relay messages as Redis publishes them, on a connection of their own. */
async function witness() {
	const messages = [], client = makeClient();
	const connection = client.duplicate();
	connection.on('message', (_channel, message) => messages.push(JSON.parse(message)));
	await connection.subscribe(client.key('cursor:events'));
	return { published: (event, room) => messages.some(message => message.event === event && message.topic === room) };
}

/** Keep the mover's snapshot interval from firing until the test lets it. */
function holdSnapshots() {
	const held = new Set();
	setRuntimeEnv({
		timers: {
			setInterval(callback, delay, ...args) {
				if (delay !== HELD_INTERVAL) return setInterval(callback, delay, ...args);
				const timer = { callback };
				held.add(timer);
				return timer;
			},
			clearInterval(timer) { if (!held.delete(timer)) clearInterval(timer); }
		}
	});
	return () => { for (const { callback } of held) callback(); };
}

const rooms = Array.from({ length: 20 }, (_, n) => 'room-' + n);
const moverOf = room => ({ user: { id: 'mover-' + room }, data: { x: 7, y: rooms.indexOf(room) } });
async function firstMoves(mover) {
	const sockets = rooms.map(room => [room, mockWs({ id: 'mover-' + room })]);
	await Promise.all(sockets.map(([room, ws]) => mover.cursors.attach(ws, room, mover.platform)));
	return () => { for (const [room, ws] of sockets) mover.cursors.update(ws, room, moverOf(room).data, mover.platform); };
}
async function watchRooms(watcher) {
	const viewers = new Map(rooms.map(room => [room, mockWs({ id: 'viewer' })]));
	await Promise.all([...viewers].map(([room, ws]) => watcher.cursors.attach(ws, room, watcher.platform)));
	return () => rooms.map(room => drawn(watcher, viewers.get(room), room));
}
const nobody = rooms.map(() => []);
const everybody = rooms.map(room => [moverOf(room)]);

describe('first cursor move before its row is stored', () => {
	it('reaches the first viewers of many rooms, who arrive between the relayed join and the row', async () => {
		const flushMovers = holdSnapshots();
		const watcher = instance(), mover = instance({ snapshotIntervalMs: HELD_INTERVAL });
		const move = await firstMoves(mover), relay = await witness();
		// Another room keeps the relay open, so the joins arrive and are passed over.
		const elsewhere = mockWs({ id: 'elsewhere' }), marker = mockWs({ id: 'marker' });
		await watcher.cursors.attach(elsewhere, 'elsewhere', watcher.platform);
		await mover.cursors.attach(marker, 'elsewhere', mover.platform);
		move();
		await expect.poll(() => rooms.every(room => relay.published('update', room)), DELIVERY).toBe(true);
		// Each Cluster node passes a message on in its own time. The last move of
		// the mover shows that the watcher's node has passed on the ones before it.
		mover.cursors.update(marker, 'elsewhere', { x: 1 }, mover.platform);
		await expect.poll(() => drawn(watcher, elsewhere, 'elsewhere').length, DELIVERY).toBe(1);

		const seen = await watchRooms(watcher);
		for (const room of rooms) expect(await snapshotRows(mover.client.redis, mover.client.key('cursor:{' + room + '}'))).toEqual({});
		expect(seen()).toEqual(nobody);
		flushMovers();
		await expect.poll(seen, DELIVERY).toEqual(everybody);
	});

	it('reaches viewers whose instance was reconnecting its relay during the move', async () => {
		const flushMovers = holdSnapshots();
		const watcher = instance(), mover = instance({ snapshotIntervalMs: HELD_INTERVAL });
		const seen = await watchRooms(watcher);
		const move = await firstMoves(mover), relay = await witness();
		const resubscribe = watcher.relay.hold();
		watcher.relay.cut();
		move();
		await expect.poll(() => rooms.every(room => relay.published('update', room)), DELIVERY).toBe(true);

		watcher.frames.length = 0;
		resubscribe();
		await expect.poll(() => rooms.every(room => watcher.frames.some(frame => frame.event === 'catalog' && frame.topic === '__cursor:' + room)), DELIVERY).toBe(true);
		expect(seen()).toEqual(nobody);
		flushMovers();
		await expect.poll(seen, DELIVERY).toEqual(everybody);
	});

	it('returns to viewers whose instance reconnected and gave the mover up before a slower instance stored it', async () => {
		const flushMovers = holdSnapshots();
		const watcher = instance({ snapshotIntervalMs: 20 }), mover = instance({ snapshotIntervalMs: HELD_INTERVAL });
		const seen = await watchRooms(watcher);
		const move = await firstMoves(mover);
		move();
		await expect.poll(seen, DELIVERY).toEqual(everybody);
		watcher.relay.cut();
		await expect.poll(seen, DELIVERY).toEqual(nobody);
		flushMovers();
		await expect.poll(seen, DELIVERY).toEqual(everybody);
	});

	it.each([0, 100, 200])('loses no mover in rooms first watched 0 to 200 ms after the move, snapshotIntervalMs %i', async snapshotIntervalMs => {
		const watcher = instance(), mover = instance({ snapshotIntervalMs });
		await watcher.cursors.attach(mockWs({ id: 'elsewhere' }), 'elsewhere', watcher.platform);
		const joined = await Promise.all(Array.from({ length: 41 }, async (_, n) => {
			const room = 'late-' + n, ws = mockWs({ id: 'viewer' }), moving = mockWs({ id: room });
			await mover.cursors.attach(moving, room, mover.platform);
			mover.cursors.update(moving, room, { x: n }, mover.platform);
			await new Promise(resolve => setTimeout(resolve, n * 5));
			await watcher.cursors.attach(ws, room, watcher.platform);
			return { room, ws, expected: [{ user: { id: room }, data: { x: n } }] };
		}));
		await expect.poll(() => joined.map(({ room, ws }) => drawn(watcher, ws, room)), DELIVERY).toEqual(joined.map(({ expected }) => expected));
	});

	it.each([0, 100, 200])('loses no mover who starts 0 to 200 ms after the relay was cut, snapshotIntervalMs %i', async snapshotIntervalMs => {
		const watcher = instance(), mover = instance({ snapshotIntervalMs });
		const joined = await Promise.all(Array.from({ length: 41 }, async (_, n) => {
			const room = 'cut-' + n, ws = mockWs({ id: 'viewer' }), moving = mockWs({ id: room });
			await watcher.cursors.attach(ws, room, watcher.platform);
			await mover.cursors.attach(moving, room, mover.platform);
			return { room, ws, moving, data: { x: n } };
		}));
		watcher.relay.cut();
		await Promise.all(joined.map(async ({ room, moving, data }, n) => {
			await new Promise(resolve => setTimeout(resolve, n * 5));
			mover.cursors.update(moving, room, data, mover.platform);
		}));
		await expect.poll(() => joined.map(({ room, ws }) => drawn(watcher, ws, room)), DELIVERY).toEqual(joined.map(({ room, data }) => [{ user: { id: room }, data }]));
	});
});
