import { snapshotRows } from '../../helpers/cursor-erasure.js';
import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { createBackendClient, resetBackendKeys, isClusterBackend } from '../helpers/backend.js';
import { createCursor } from '../../../src/redis/cursor.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../../src/shared/runtime.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { mockWs } from '../../helpers/mock-ws.js';
import { publishesDelivered } from '../helpers/subscriber-gap.js';

const clients = [];
const trackers = [];
let admin;
const makeClient = () => { const client = createBackendClient({ keyPrefix: 'inttest-cursor-recovery:' }); clients.push(client); return client; };
const track = (client, options) => {
	const cursor = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 20, ...options });
	trackers.push(cursor);
	return cursor;
};
const servers = () => isClusterBackend() ? admin.redis.nodes('all') : [admin.redis];
async function subscriberIds() {
	const result = [];
	for (const server of servers()) {
		const rows = String(await server.call('CLIENT', 'LIST', 'TYPE', 'pubsub')).trim().split('\n');
		for (const row of rows) if (/ sub=[1-9]/.test(row)) result.push({ server, id: /^id=(\d+)/.exec(row)[1] });
	}
	return result;
}
beforeEach(async () => { admin = makeClient(); await admin.redis.ping(); await resetBackendKeys(admin); });
afterEach(async () => {
	for (const tracker of trackers.splice(0)) tracker.destroy();
	await resetBackendKeys(admin);
	await Promise.all(clients.splice(0).map(client => client.quit()));
});

describe('cursor recovery over Redis connections', () => {
	it('bounds first-move and reconnect frames on both workers without losing identities', async () => {
		const mover = createCursor(admin);
		trackers.push(mover);
		const local = mockPlatform(), remote = mockPlatform();
		const watchers = [mockWs({ id: 'one' }), mockWs({ id: 'two' })];
		for (const ws of watchers) await mover.attach(ws, 'board', local);
		const subscriptions = await subscriberIds();
		expect(subscriptions).toHaveLength(1);
		const peer = createCursor(makeClient());
		trackers.push(peer);
		const observer = mockWs({ id: 'observer' });
		await peer.attach(observer, 'board', remote);
		local.reset();
		remote.reset();
		const sockets = Array.from({ length: 128 }, (_, i) => mockWs({ id: String(i) }));
		const announcements = p => p.published.filter(f => f.event === 'join' || f.event === 'roster');
		const frameCount = p => announcements(p).filter(f => !f.batched).length
			+ p.publishedBatches.filter(b => b.messages[0].event === 'join').length;
		const identities = p => announcements(p).flatMap(f => f.data).map(m => m.user.id).sort();
		const users = sockets.map(ws => ws.getUserData().id).sort();
		for (const [x, ws] of sockets.entries()) mover.update(ws, 'board', { x }, local);
		await expect.poll(() => identities(remote)).toEqual(users);
		expect(identities(local)).toEqual(users);
		expect(frameCount(local)).toBeLessThanOrEqual(6);
		expect(frameCount(remote)).toBeLessThan(24);
		const hash = admin.key('cursor:{board}');
		await expect.poll(async () => Object.keys(await snapshotRows(admin.redis, hash)).length).toBe(sockets.length);
		await mover.hooks.close(sockets.pop(), { platform: local });
		local.reset();
		remote.reset();
		for (const { server, id } of subscriptions) await server.call('CLIENT', 'KILL', 'ID', id);
		await expect.poll(() => local.sent.filter(f => f.event === 'catalog').length).toBe(watchers.length);
		const remaining = sockets.map(ws => ws.getUserData().id).sort();
		for (const ws of watchers) {
			const frames = local.sent.filter(f => f.ws === ws);
			expect(frames.map(f => f.event)).toEqual(['catalog', 'bulk']);
			expect(frames[0].data.map(m => m.user.id).sort()).toEqual(remaining);
			expect(frames[1].data.map(m => m.data.x).sort((a, b) => a - b)).toEqual(sockets.map((_, i) => i));
		}
		expect(announcements(local)).toHaveLength(0);
		await expect.poll(() => identities(remote)).toEqual(remaining);
		expect(frameCount(remote)).toBeLessThan(24);
	});

	it('shows a cursor that has not moved for longer than the ttl to a visitor who comes back, until the relay drops', async () => {
		const options = { ttlSeconds: 1 };
		const a = track(admin, options), here = mockPlatform();
		a.update(mockWs({ id: 'still' }), 'board', { x: 5 }, here);
		await expect.poll(subscriberIds).toHaveLength(1);
		const [own] = await subscriberIds();
		// The second tracker must not hear of this move on its way through a Cluster.
		await expect.poll(async () => Object.keys(await snapshotRows(admin.redis, admin.key('cursor:{board}'))).length).toBe(1);
		await publishesDelivered(admin.redis);
		const b = track(makeClient(), options), there = mockPlatform();
		const visit = async () => {
			const ws = mockWs({ id: 'visitor' });
			there.reset();
			await b.attach(ws, 'board', there);
			const found = there.sent.filter(f => f.event === 'bulk').flatMap(f => f.data).map(position => position.data);
			await b.hooks.close(ws, { platform: there });
			return found;
		};
		await visit();
		a.update(mockWs({ id: 'other' }), 'board', { x: 9 }, here);
		await new Promise(resolve => setTimeout(resolve, 2500));
		expect(await admin.redis.hlen(admin.key('cursor:{board}'))).toBe(0);
		expect(await visit()).toEqual([{ x: 9 }]);

		for (const { server, id } of await subscriberIds()) if (id !== own.id || server !== own.server) await server.call('CLIENT', 'KILL', 'ID', id);
		await expect.poll(async () => (await subscriberIds()).length).toBe(2);
		await expect.poll(visit).toEqual([]);
	});

	it('removes a departed peer after a lost REMOVE and a real subscriber reconnect', async () => {
		const watcher = track(admin);
		const watcherPlatform = mockPlatform();
		await watcher.attach(mockWs({ id: 'watcher' }), 'board', watcherPlatform);
		const subscriptions = await subscriberIds();
		expect(subscriptions).toHaveLength(1);
		const moverClient = makeClient();
		const mover = track(moverClient);
		const moverPlatform = mockPlatform();
		const ws = mockWs({ id: 'peer' });
		await mover.attach(ws, 'board', moverPlatform);
		mover.update(ws, 'board', { x: 7 }, moverPlatform);
		await expect.poll(() => watcherPlatform.published.some(frame => frame.event === 'join')).toBe(true);
		await expect.poll(async () => Object.keys(await snapshotRows(admin.redis, admin.key('cursor:{board}'))).length).toBe(1);
		const key = watcherPlatform.published.find(frame => frame.event === 'join').data.key;
		// Drop the outbound departure frame while retaining its real HDEL.
		const send = moverClient.redis.sendCommand.bind(moverClient.redis);
		let dropped = 0;
		moverClient.redis.sendCommand = (command, ...args) => {
			if (command.name === 'publish' && JSON.parse(command.args[1]).event === 'remove') {
				dropped++;
				return Promise.resolve(0);
			}
			return send(command, ...args);
		};
		await mover.remove(ws, moverPlatform, 'board');
		expect(dropped).toBe(1);
		expect(await snapshotRows(admin.redis, admin.key('cursor:{board}'))).toEqual({});
		watcherPlatform.reset();
		for (const { server, id } of subscriptions) await server.call('CLIENT', 'KILL', 'ID', id);
		await expect.poll(() => watcherPlatform.sent.some(frame => frame.event === 'catalog')).toBe(true);
		await expect.poll(() => watcherPlatform.published.some(frame => frame.event === 'remove' && frame.data.key === key)).toBe(true);
		watcherPlatform.reset();
		await watcher.attach(mockWs({ id: 'later' }), 'board', watcherPlatform);
		expect(watcherPlatform.sent.filter(frame => frame.event === 'catalog').flatMap(frame => frame.data)).toEqual([]);
	});

	it('restores the current local snapshot after its Redis hash is lost and its subscriber reconnects', async () => {
		const mover = track(admin);
		const platform = mockPlatform();
		const ws = mockWs({ id: 'local' });
		await mover.attach(ws, 'board', platform);
		mover.update(ws, 'board', { x: 11 }, platform);
		const hash = admin.key('cursor:{board}');
		await expect.poll(async () => Object.keys(await snapshotRows(admin.redis, hash)).length).toBe(1);
		await admin.redis.del(hash);
		for (const { server, id } of await subscriberIds()) await server.call('CLIENT', 'KILL', 'ID', id);
		await expect.poll(async () => Object.values(await snapshotRows(admin.redis, hash)).map(value => JSON.parse(value).data)).toEqual([{ x: 11 }]);
	});

	function delaySubscription(moverClient) {
		const subscribeGate = Promise.withResolvers();
		const gatedNodes = new WeakSet();
		const gateSubscribe = conn => {
			const realSub = conn.subscribe.bind(conn);
			conn.subscribe = (...subArgs) => subscribeGate.promise.then(() => realSub(...subArgs));
			return conn;
		};
		const realDuplicate = moverClient.duplicate.bind(moverClient);
		moverClient.duplicate = (...args) => {
			const dup = realDuplicate(...args);
			if (isClusterBackend()) {
				const realNodes = dup.nodes.bind(dup);
				dup.nodes = (...nodeArgs) => {
					const nodes = realNodes(...nodeArgs);
					for (const node of nodes) {
						if (gatedNodes.has(node)) continue;
						gatedNodes.add(node);
						const realNodeDup = node.duplicate.bind(node);
						node.duplicate = (...dupArgs) => gateSubscribe(realNodeDup(...dupArgs));
					}
					return nodes;
				};
			} else {
				gateSubscribe(dup);
			}
			return dup;
		};
		return subscribeGate;
	}

	it('never delivers parked moves after a close removal or erasure while the relay subscriber connects', async () => {
		const watcher = track(admin);
		const watcherPlatform = mockPlatform();
		await watcher.attach(mockWs({ id: 'watcher' }), 'board', watcherPlatform);
		const moverClient = makeClient();
		const subscribeGate = delaySubscription(moverClient);
		const mover = track(moverClient);
		const moverPlatform = mockPlatform();
		const closedWs = mockWs({ id: 'closed-user' });
		const erasedWs = mockWs({ id: 'erased-user' });
		const keepWs = mockWs({ id: 'kept-user' });
		try {
			mover.update(closedWs, 'board', { x: 1 }, moverPlatform);
			mover.update(erasedWs, 'board', { x: 2 }, moverPlatform);
			mover.update(keepWs, 'board', { x: 3 }, moverPlatform);
			const keysByUser = new Map();
			for (const frame of moverPlatform.sent) {
				if (frame.event === 'you') keysByUser.set(frame.ws.getUserData().id, frame.data.key);
			}
			const closedKey = keysByUser.get('closed-user');
			const erasedKey = keysByUser.get('erased-user');
			const keptKey = keysByUser.get('kept-user');
			expect(closedKey && erasedKey && keptKey).toBeTruthy();

			// Close and erase while the mover's subscriber is still connecting.
			await mover.hooks.close(closedWs, { platform: moverPlatform });
			expect(await mover.purgeUser(null, 'erased-user')).toBe(1);
			subscribeGate.resolve();

			await expect.poll(() => watcherPlatform.published.some(
				frame => frame.event === 'update' && frame.data?.key === keptKey
			)).toBe(true);
			const movesFor = key => watcherPlatform.published
				.filter(frame => ['update', 'join', 'bulk'].includes(frame.event))
				.filter(frame => frame.topic === '__cursor:board' && (
					frame.data?.key === key || (Array.isArray(frame.data) && frame.data.some(entry => entry.key === key))
				));
			expect(movesFor(closedKey)).toEqual([]);
			expect(movesFor(erasedKey)).toEqual([]);
			expect(await watcher.list('board')).toEqual([expect.objectContaining({ key: keptKey })]);
		} finally {
			subscribeGate.resolve();
		}
	});

	it('drops parked renewals for a refused removal and keeps other members after the hash expires', async () => {
		const watcher = track(admin), peer = mockPlatform();
		await watcher.attach(mockWs({ id: 'watcher' }), 'room', peer);
		const client = makeClient(), gate = delaySubscription(client);
		const mover = track(client, { ttlSeconds: 1, snapshotIntervalMs: 0 }), platform = mockPlatform();
		const gone = mockWs({ id: 'gone' }), kept = mockWs({ id: 'kept' });
		const hash = client.key('cursor:{room}');
		const rosters = target => target.published.filter(f => f.event === 'roster').map(f => f.data);
		setRuntimeEnv({ timers: { set: (fn, ms, ...args) => setTimeout(fn, ms === 30_000 ? 25 : ms, ...args) } });
		try {
			// Queue both a whole frame to drop and mixed frames to trim.
			mover.update(gone, 'room', { x: 1 }, platform);
			await expect.poll(() => rosters(platform).length).toBeGreaterThanOrEqual(2);
			mover.update(kept, 'room', { x: 2 }, platform);
			const mixed = () => rosters(platform).filter(rows => rows.length === 2);
			await expect.poll(() => mixed().length).toBeGreaterThanOrEqual(2);
			await expect.poll(async () => Object.keys(await snapshotRows(client.redis, hash))).toHaveLength(2);
			expect(rosters(peer)).toEqual([]);
			resetRuntimeEnv();
			await client.redis.rename(hash, hash + ':saved');
			try {
				await client.redis.set(hash, 'wrongtype');
				await mover.remove(gone, platform, 'room');
			} finally {
				await client.redis.rename(hash + ':saved', hash);
			}
			expect(Object.keys(await snapshotRows(client.redis, hash))).toHaveLength(2);
			await expect.poll(() => client.redis.exists(hash), { timeout: 5000 }).toBe(0);
			mover.update(kept, 'room', { x: 42 }, platform);
			gate.resolve();
			await expect.poll(() => peer.published.some(f => f.event === 'update' && f.data.data.x === 42)).toBe(true);
			const late = mockWs({ id: 'late' });
			await watcher.attach(late, 'room', peer);
			expect(peer.sent.find(f => f.ws === late && f.event === 'catalog').data).toMatchObject([{ user: { id: 'kept' }, renew: true }]);
			const expected = rosters(platform).map(rows => rows.filter(row => row.user.id === 'kept')).filter(rows => rows.length);
			expect(rosters(peer)).toEqual(expected);
		} finally {
			gate.resolve();
			resetRuntimeEnv();
		}
	});
});
