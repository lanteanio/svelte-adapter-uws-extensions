import { ERASE_FIELD, PREPARE_SNAPSHOT, SNAPSHOT_SCRIPT, parseSnapshot } from '../../src/redis/cursor/erase.js';
import { snapshotRows, storageKey } from '../helpers/cursor-erasure.js';
import { EventEmitter } from 'node:events';
import { describe, it, expect, afterEach, vi } from 'vitest';
import { createCursor } from '../../src/redis/cursor.js';
import { createRenewals } from '../../src/redis/cursor/renewals.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { WS_SUBSCRIPTIONS } from '../../src/shared/ws-subscriptions.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';

const flush = () => new Promise((resolve) => setImmediate(resolve));
const trackers = [];
const connections = [];
afterEach(() => {
	for (const cursor of trackers.splice(0)) cursor.destroy();
	for (const sub of connections.splice(0)) sub.emit('end');
	vi.useRealTimers();
	resetRuntimeEnv();
});
function setup(options = {}) {
	const client = mockRedisClient();
	const duplicate = client.duplicate.bind(client);
	let sub;
	client.duplicate = () => {
		sub = duplicate();
		const events = new EventEmitter();
		sub.options = {};
		sub.status = 'ready';
		sub.on = events.on.bind(events);
		sub.emit = events.emit.bind(events);
		sub.removeListener = events.removeListener.bind(events);
		sub._listeners.set('message', (...args) => events.emit('message', ...args));
		connections.push(sub);
		queueMicrotask(() => sub.emit('ready'));
		return sub;
	};
	const cursor = createCursor(client, { throttle: 0, topicThrottle: 0, ...options });
	trackers.push(cursor);
	return { cursor, client, platform: mockPlatform(), pause() { sub._subscribedChannels.clear(); }, reconnect() { sub._subscribedChannels.clear(); sub.emit('ready'); } };
}

describe('cursor relay recovery', () => {
	function virtualClock() {
		vi.useFakeTimers({ toFake: ['Date', 'setTimeout', 'clearTimeout', 'setInterval', 'clearInterval'] });
		setRuntimeEnv({ clock: { now: () => Date.now(), monotonic: () => Date.now() } });
	}
	const peer = (client, event, payload, activation = undefined) => client.redis.publish(client.key('cursor:events'), JSON.stringify({ instanceId: 'peer', topic: 'board', event, payload, activation }));
	const peerRow = () => JSON.stringify({ user: { id: 'peer' }, data: { x: 7 }, ts: Date.now() });
	const removedPeer = platform => platform.published.some(frame => frame.event === 'remove' && frame.data.key === 'peer:1');

	it.each(['leave', 'close', 'evict'])('hears a departure after the last local mover went by %s', async action => {
		const { cursor, client, platform } = setup({ snapshotIntervalMs: 0, maxConnections: action === 'evict' ? 1 : 10 });
		const ws = mockWs({ id: 'local' });
		await cursor.attach(ws, 'board', platform);
		cursor.update(ws, 'board', { x: 1 }, platform);
		await peer(client, 'join', { key: 'peer:1', user: { id: 'peer' }, renew: true }, 1);
		if (action === 'leave') {
			cursor.detach(ws, 'board', platform);
			await cursor.remove(ws, platform, 'board');
		} else if (action === 'close') await cursor.hooks.close(ws, { platform });
		else {
			cursor.detach(ws, 'board', platform);
			await cursor.attach(mockWs({ id: 'other' }), 'elsewhere', platform);
		}
		await flush();
		await peer(client, 'remove', { key: 'peer:1' }, 1);
		platform.reset();
		await cursor.attach(mockWs({ id: 'next' }), 'board', platform);
		expect(platform.sent.filter(frame => frame.event === 'you')).toHaveLength(1);
		expect(platform.sent.filter(frame => frame.event === 'catalog').flatMap(frame => frame.data)).toEqual([]);
	});

	it('follows an unused room for one roster lifetime and then forgets it', async () => {
		virtualClock();
		const { cursor, client, platform } = setup({ snapshotIntervalMs: 0 });
		const names = async () => {
			const ws = mockWs({ id: 'visitor' });
			platform.reset();
			await cursor.attach(ws, 'board', platform);
			const found = platform.sent.filter(frame => frame.event === 'catalog').flatMap(frame => frame.data.map(member => member.key));
			await cursor.hooks.close(ws, { platform });
			return found;
		};
		const renew = () => peer(client, 'roster', [{ key: 'peer:1', user: { id: 'peer' } }], [1]);
		expect(await names()).toEqual([]);
		// Joins while nobody here is in the room, and then sits still.
		await peer(client, 'join', { key: 'peer:1', user: { id: 'peer' }, renew: true }, 1);
		for (let i = 0; i < 2; i++) { await vi.advanceTimersByTimeAsync(30_000); await renew(); }
		expect(platform.published).toEqual([]);
		expect(await names()).toEqual(['peer:1']);
		// Every visit starts a new lifetime. Without one, renewals do not keep the room.
		for (let i = 0; i < 4; i++) { await vi.advanceTimersByTimeAsync(30_000); await renew(); }
		expect(await names()).toEqual([]);
	});

	it.each(['during', 'after'])('forgets an unused room when the relay drops, for a visitor who returns %s the gap', async moment => {
		const { cursor, client, platform, pause, reconnect } = setup({ snapshotIntervalMs: 0 });
		const visit = async () => {
			const ws = mockWs({ id: 'visitor' });
			platform.reset();
			await cursor.attach(ws, 'board', platform);
			const found = platform.sent.filter(frame => frame.event === 'catalog').flatMap(frame => frame.data.map(member => member.key));
			await cursor.hooks.close(ws, { platform });
			return found;
		};
		await cursor.attach(mockWs({ id: 'elsewhere' }), 'other', platform);
		await visit();
		await peer(client, 'join', { key: 'peer:1', user: { id: 'peer' }, renew: true }, 1);
		expect(await visit()).toEqual(['peer:1']);
		pause();
		connections.at(-1).emit('close');
		// Nobody here can hear this departure.
		await peer(client, 'remove', { key: 'peer:1' }, 1);
		if (moment === 'after') { reconnect(); await flush(); }
		expect(await visit()).toEqual([]);
	});

	it('does not start to follow a room that is left while the relay is down', async () => {
		const { cursor, client, platform, pause } = setup({ snapshotIntervalMs: 0 });
		const ws = mockWs({ id: 'visitor' });
		await cursor.attach(ws, 'board', platform);
		await peer(client, 'join', { key: 'peer:1', user: { id: 'peer' }, renew: true }, 1);
		pause();
		connections.at(-1).emit('close');
		await cursor.hooks.close(ws, { platform });
		platform.reset();
		await cursor.attach(mockWs({ id: 'next' }), 'board', platform);
		expect(platform.sent.filter(frame => frame.event === 'catalog').map(frame => frame.data)).toEqual([[]]);
	});

	it.each(['viewer', 'mover'])('still announces waiting members after the last local %s has left', async kind => {
		virtualClock();
		const { cursor, client, platform } = setup({ topicThrottle: 16, snapshotIntervalMs: 0 });
		const ws = mockWs({ id: 'local' });
		if (kind === 'viewer') await cursor.attach(ws, 'board', platform);
		else { cursor.update(ws, 'board', { x: 1 }, platform); await flush(); await vi.advanceTimersByTimeAsync(40); }
		platform.reset();
		for (let i = 0; i < 40; i++) await peer(client, 'join', { key: 'peer:' + i, user: { id: i }, renew: true }, 1);
		if (kind === 'viewer') cursor.detach(ws, 'board', platform);
		else await cursor.remove(ws, platform, 'board');
		await vi.advanceTimersByTimeAsync(40);
		expect(platform.published.filter(frame => frame.event === 'join')).toHaveLength(40);
	});

	it('holds a relayed position back until its member is announced', async () => {
		virtualClock();
		const { cursor, client, platform } = setup({ topicThrottle: 16, snapshotIntervalMs: 0 });
		await cursor.attach(mockWs({ id: 'viewer' }), 'board', platform);
		for (let i = 0; i < 200; i++) await peer(client, 'join', { key: 'peer:' + i, user: { id: i }, renew: true }, 1);
		await peer(client, 'update', { key: 'peer:199', data: { x: 5 } });
		await vi.advanceTimersByTimeAsync(100);
		const events = platform.published.filter(frame => frame.event !== 'roster').map(frame => frame.event);
		expect(events).toEqual([...Array(200).fill('join'), 'update']);
	});

	it('limits a group of joins by the size of its members', async () => {
		virtualClock();
		const { cursor, client, platform } = setup({ topicThrottle: 16, snapshotIntervalMs: 0 });
		await cursor.attach(mockWs({ id: 'viewer' }), 'board', platform);
		const groups = [], publish = platform.publishBatched.bind(platform);
		platform.publishBatched = messages => { groups.push(messages.map(message => message.data)); return publish(messages); };
		const bio = 'ü'.repeat(1500);
		for (let i = 0; i < 24; i++) await peer(client, 'join', { key: 'peer:' + i, user: { id: i, bio }, renew: true }, 1);
		await vi.advanceTimersByTimeAsync(100);
		expect(groups.flat()).toHaveLength(20);
		expect(groups.map(group => group.length)).toEqual([5, 5, 5, 5]);
		for (const group of groups) expect(group.reduce((sum, member) => sum + Buffer.byteLength(JSON.stringify(member)), 0)).toBeLessThanOrEqual(16_384);
	});

	it('renews stationary local movers in bounded frames until their close hook runs', async () => {
		virtualClock();
		const { cursor, client, platform } = setup({ snapshotIntervalMs: 0 });
		const publish = vi.spyOn(client.redis, 'publish');
		const sockets = Array.from({ length: 129 }, (_, n) => mockWs({ id: String(n) }));
		for (const ws of sockets) cursor.update(ws, 'board', { x: 1 }, platform);
		await flush();
		await vi.advanceTimersByTimeAsync(30_000);
		const rosters = platform.published.filter(frame => frame.event === 'roster');
		expect(rosters.map(frame => frame.data.length)).toEqual([64, 64, 1]);
		const members = rosters.flatMap(frame => frame.data);
		expect(new Set(members.map(member => member.key)).size).toBe(129);
		expect(members[0]).toEqual({ key: expect.any(String), user: { id: '0' } });
		const relayed = publish.mock.calls.map(([, raw]) => JSON.parse(raw)).filter(frame => frame.event === 'roster');
		expect(relayed.map(frame => frame.payload)).toEqual(rosters.map(frame => frame.data));
		expect(relayed.flatMap(frame => frame.activation)).toEqual(sockets.map((_, n) => n + 1));
		await cursor.hooks.close(sockets[0], { platform });
		platform.reset();
		await vi.advanceTimersByTimeAsync(90_000);
		const later = platform.published.filter(frame => frame.event === 'roster').flatMap(frame => frame.data);
		expect(later).toHaveLength(128 * 3);
		expect(later.some(member => member.key === members[0].key)).toBe(false);
	});

	it('preserves legacy membership for a projection too large to renew in its UTF-8 room', async () => {
		virtualClock();
		const { cursor, client, platform } = setup({ maxEnvelopeBytes: 500, select: user => ({ id: user.id }), snapshotIntervalMs: 0 });
		const topic = '界'.repeat(90), largeId = 'x'.repeat(170);
		const publish = vi.spyOn(client.redis, 'publish');
		cursor.update(mockWs({ id: largeId }), topic, { x: 1 }, platform);
		cursor.update(mockWs({ id: 'small' }), topic, { x: 2 }, platform);
		const joins = platform.published.filter(frame => frame.event === 'join').map(frame => frame.data);
		expect(joins[0]).not.toHaveProperty('renew');
		expect(joins[1].renew).toBe(true);
		await flush();
		const rows = Object.values(await snapshotRows(client.redis, client.key('cursor:{' + topic + '}'))).map(parseSnapshot);
		expect(rows.find(row => row.user.id === largeId)).not.toHaveProperty('renew');
		expect(rows.find(row => row.user.id === 'small').renew).toBe(true);
		await cursor.attach(mockWs({ id: 'watcher' }), topic, platform);
		expect(platform.sent.filter(frame => frame.event === 'catalog').at(-1).data).toEqual(joins);
		await vi.advanceTimersByTimeAsync(30_000);
		const expectedMembers = [{ key: joins[1].key, user: { id: 'small' } }];
		expect(platform.published.filter(frame => frame.event === 'roster').map(frame => frame.data)).toEqual([expectedMembers]);
		const messages = publish.mock.calls.map(([, raw]) => raw).filter(raw => JSON.parse(raw).event === 'roster');
		expect(messages).toHaveLength(1);
		expect(Buffer.byteLength(messages[0])).toBeLessThanOrEqual(500);
		expect(JSON.parse(messages[0]).payload).toEqual(expectedMembers);
	});

	it.each(['removed', 'replaced', 'reactivated'])('rechecks the next member %s between size-limited frame slices', async change => {
		virtualClock();
		const room = new Map(), topics = new Map([['room', room]]), frames = [];
		const renewals = createRenewals(topics, (_topic, members, generations) => frames.push([members, generations]), 64 * 1024, 'owner');
		const user = 'x'.repeat(9000);
		expect(renewals.fits('room', 'too-large', 'x'.repeat(16_384), 1)).toBe(false);
		for (let n = 0; n < 12; n++) room.set(String(n), { user, activation: n + 1, renew: true });
		try {
			renewals.start();
			await vi.advanceTimersByTimeAsync(30_000);
			expect(frames.flatMap(([members]) => members.map(member => member.key))).toEqual(Array.from({ length: 8 }, (_, n) => String(n)));
			if (change === 'removed') room.delete('8');
			if (change === 'replaced') room.set('8', { user, activation: 100, renew: true });
			if (change === 'reactivated') room.get('8').activation = 100;
			await vi.advanceTimersByTimeAsync(2);
			expect(frames.flatMap(([members]) => members.map(member => member.key))).toEqual(['0', '1', '2', '3', '4', '5', '6', '7', '9', '10', '11']);
			await vi.advanceTimersByTimeAsync(30_002);
			const renewed = frames.flatMap(([members, generations]) => members.map((member, n) => [member.key, generations[n]])).filter(([key]) => key === '8');
			expect(renewed).toEqual(change === 'removed' ? [] : [['8', 100]]);
		} finally { renewals.stop(); }
	});

	it('keeps the last position of a renewed member and rejects outdated join and roster generations', async () => {
		virtualClock();
		const { cursor, client, platform } = setup({ ttlSeconds: 3 });
		const watcher = mockWs({ id: 'watcher' });
		await cursor.attach(watcher, 'board', platform);
		const member = { key: 'peer:1', user: { id: 'live' } };
		await peer(client, 'join', { ...member, renew: true }, 2);
		await peer(client, 'update', { key: member.key, data: { x: 5 } });
		await vi.advanceTimersByTimeAsync(2000);
		await peer(client, 'roster', [member], [2]);
		await vi.advanceTimersByTimeAsync(25_000);
		platform.reset();
		await cursor.snapshot(watcher, 'board', platform);
		expect(platform.sent.filter(f => f.event === 'catalog').at(-1).data).toEqual([{ ...member, renew: true }]);
		expect(platform.sent.filter(f => f.event === 'bulk').flatMap(f => f.data)).toEqual([{ key: member.key, data: { x: 5 } }]);
		platform.reset();
		await peer(client, 'join', { ...member, user: 'stale' }, 1);
		await peer(client, 'roster', [member], [1]);
		expect(platform.published.filter(f => f.event === 'join' || f.event === 'roster')).toEqual([]);
		await peer(client, 'remove', { key: member.key }, 2);
		await peer(client, 'roster', [member], [2]);
		await peer(client, 'join', { ...member, renew: true }, 2);
		expect(platform.published.filter(f => f.event === 'join' || f.event === 'roster')).toEqual([]);
		await peer(client, 'roster', [member], [3]);
		expect(platform.published.filter(f => f.event === 'roster').map(f => f.data)).toEqual([[member]]);
	});

	it.each(['stays', 'comes back'])('shows a member who sits still at the last position to a visitor who %s, until the relay drops', async visitor => {
		virtualClock();
		const { cursor, client, platform, reconnect } = setup({ ttlSeconds: 1 });
		if (visitor === 'stays') await cursor.attach(mockWs({ id: 'watcher' }), 'board', platform);
		const visit = async () => {
			const ws = mockWs({ id: 'visitor' });
			platform.reset();
			await cursor.attach(ws, 'board', platform);
			const of = event => platform.sent.filter(f => f.event === event).flatMap(f => f.data);
			const found = [of('catalog').map(member => member.key), of('bulk').map(position => position.data)];
			await cursor.hooks.close(ws, { platform });
			return found;
		};
		await visit();
		const member = { key: 'peer:1', user: { id: 'peer' } };
		await peer(client, 'join', { ...member, renew: true }, 1);
		await peer(client, 'update', { key: member.key, data: { x: 5 } });
		await vi.advanceTimersByTimeAsync(60_000);
		expect(await visit()).toEqual([['peer:1'], [{ x: 5 }]]);

		connections.at(-1).emit('close');
		reconnect();
		await flush();
		if (visitor === 'comes back') expect(await visit()).toEqual([[], []]);
		await peer(client, 'roster', [member], [1]);
		expect(await visit()).toEqual([['peer:1'], []]);
		await vi.advanceTimersByTimeAsync(1);
		await peer(client, 'update', { key: member.key, data: { x: 6 } });
		await vi.advanceTimersByTimeAsync(60_000);
		expect(await visit()).toEqual([['peer:1'], [{ x: 6 }]]);
		// Three renewals missed since the last one.
		await vi.advanceTimersByTimeAsync(30_001);
		expect(await visit()).toEqual([[], []]);
	});

	it('prefers the stored position after a gap', async () => {
		virtualClock();
		const { cursor, client, platform, reconnect } = setup();
		const watcher = mockWs({ id: 'watcher' });
		const positions = async () => {
			platform.reset();
			await cursor.snapshot(watcher, 'board', platform);
			return platform.sent.filter(f => f.event === 'bulk').flatMap(f => f.data.map(position => position.data));
		};
		await cursor.attach(watcher, 'board', platform);
		await peer(client, 'join', { key: 'peer:1', user: { id: 'peer' }, renew: true }, 1);
		await peer(client, 'update', { key: 'peer:1', data: { x: 5 } });
		connections.at(-1).emit('close');
		// Nobody here heard the move to 7.
		await client.redis.hset(client.key('cursor:{board}'), 'peer:1', JSON.stringify({ user: { id: 'peer' }, data: { x: 7 }, ts: Date.now() + 10, activation: 1, renew: true }));
		await vi.advanceTimersByTimeAsync(10);
		reconnect();
		await flush();
		expect(await positions()).toEqual([{ x: 7 }]);
		await vi.advanceTimersByTimeAsync(1);
		await peer(client, 'update', { key: 'peer:1', data: { x: 8 } });
		expect(await positions()).toEqual([{ x: 8 }]);
	});

	it('prefers a stored position to one heard longer ago than the TTL', async () => {
		virtualClock();
		const { cursor, client, platform } = setup();
		const watcher = mockWs({ id: 'watcher' });
		await cursor.attach(watcher, 'board', platform);
		await peer(client, 'join', { key: 'peer:1', user: { id: 'peer' }, renew: true }, 1);
		await peer(client, 'update', { key: 'peer:1', data: { x: 5 } });
		await vi.advanceTimersByTimeAsync(40_000);
		// Stored, but the relay message of this move was lost.
		await client.redis.hset(client.key('cursor:{board}'), 'peer:1', JSON.stringify({ user: { id: 'peer' }, data: { x: 7 }, ts: Date.now(), activation: 1, renew: true }));
		platform.reset();
		await cursor.snapshot(watcher, 'board', platform);
		expect(platform.sent.filter(f => f.event === 'bulk').flatMap(f => f.data.map(position => position.data))).toEqual([{ x: 7 }]);
	});

	it('keeps no position of a room whose viewers left without a hook', async () => {
		virtualClock();
		const { cursor, client, platform } = setup();
		let viewers = 1;
		platform.subscribers = topic => topic === '__cursor:board' ? viewers : 0;
		await cursor.attach(mockWs({ id: 'elsewhere' }), 'other', platform);
		await peer(client, 'join', { key: 'peer:1', user: { id: 'peer' }, renew: true }, 1);
		await peer(client, 'update', { key: 'peer:1', data: { x: 5 } });
		viewers = 0;
		await peer(client, 'update', { key: 'peer:1', data: { x: 7 } });
		await vi.advanceTimersByTimeAsync(40_000);
		platform.reset();
		await cursor.attach(mockWs({ id: 'visitor' }), 'board', platform);
		expect(platform.sent.filter(f => f.event === 'bulk').flatMap(f => f.data)).toEqual([]);
	});

	it('takes positions only from the current activation when the hash and live renewal are out of order', async () => {
		virtualClock();
		const { cursor, client, platform } = setup();
		const watcher = mockWs({ id: 'watcher' });
		await cursor.attach(watcher, 'board', platform);
		const member = { key: 'peer:1', user: { id: 'live' } };
		await peer(client, 'roster', [member], [2]);
		const save = (activation, name) => client.redis.hset(client.key('cursor:{board}'), member.key, JSON.stringify({
			user: { id: name }, data: { x: activation }, ts: Date.now(), activation, renew: true
		}));
		await save(1, 'old');
		await cursor.snapshot(watcher, 'board', platform);
		expect(platform.sent.filter(f => f.event === 'catalog').at(-1).data).toEqual([{ ...member, renew: true }]);
		expect(platform.sent.filter(f => f.event === 'bulk').flatMap(f => f.data)).toEqual([]);
		platform.reset();
		await save(3, 'new');
		await cursor.snapshot(watcher, 'board', platform);
		expect(platform.sent.filter(f => f.event === 'catalog').at(-1).data).toEqual([{ key: member.key, user: { id: 'new' }, renew: true }]);
		expect(platform.sent.filter(f => f.event === 'bulk').flatMap(f => f.data)).toEqual([{ key: member.key, data: { x: 3 } }]);
	});

	it('expires a renewable member after three missed renewals even with a long position TTL', async () => {
		virtualClock();
		const { cursor, client, platform } = setup({ ttlSeconds: 300 });
		const watcher = mockWs({ id: 'watcher' });
		await cursor.attach(watcher, 'board', platform);
		const member = { key: 'peer:1', user: { id: 'live' } };
		await peer(client, 'join', { ...member, renew: true }, 2);
		await client.redis.hset(client.key('cursor:{board}'), member.key, JSON.stringify({ ...member, ts: Date.now(), activation: 2, data: { x: 1 }, renew: true }));
		await vi.advanceTimersByTimeAsync(90_001);
		await cursor.snapshot(watcher, 'board', platform);
		expect(platform.sent.filter(f => f.event === 'catalog').flatMap(f => f.data)).toEqual([]);
	});
	it('removes a peer whose departure was lost during the relay gap and excludes it from later snapshots', async () => {
		virtualClock();
		const { cursor, client, platform, pause, reconnect } = setup({ snapshotIntervalMs: 20 });
		await cursor.attach(mockWs({ id: 'watcher' }), 'board', platform);
		await peer(client, 'join', { key: 'peer:1', user: { id: 'peer' } });
		await client.redis.hset(client.key('cursor:{board}'), 'peer:1', peerRow());
		pause();
		await client.redis.hdel(client.key('cursor:{board}'), 'peer:1');
		await peer(client, 'remove', { key: 'peer:1' });
		platform.reset();
		reconnect();
		await flush();
		await vi.advanceTimersByTimeAsync(41);
		expect(removedPeer(platform)).toBe(true);
		platform.reset();
		await cursor.attach(mockWs({ id: 'new-watcher' }), 'board', platform);
		expect(platform.sent.filter(frame => frame.event === 'catalog').flatMap(frame => frame.data)).toEqual([]);
	});

	it('keeps a peer whose delayed snapshot arrives during the confirmation window', async () => {
		virtualClock();
		const { cursor, client, platform, reconnect } = setup({ snapshotIntervalMs: 20 });
		const watcher = mockWs({ id: 'watcher' });
		await cursor.attach(watcher, 'board', platform);
		await peer(client, 'join', { key: 'peer:1', user: { id: 'peer' } });
		reconnect();
		await flush();
		await client.redis.hset(client.key('cursor:{board}'), 'peer:1', peerRow());
		await vi.advanceTimersByTimeAsync(41);
		expect(removedPeer(platform)).toBe(false);
		await cursor.snapshot(watcher, 'board', platform);
		expect(platform.sent.filter(frame => frame.event === 'catalog').at(-1).data).toEqual([{ key: 'peer:1', user: { id: 'peer' } }]);
	});

	it('confirms a provisional peer from its active generation', async () => {
		virtualClock();
		const { cursor, client, platform, reconnect } = setup({ snapshotIntervalMs: 20 });
		await cursor.attach(mockWs({ id: 'watcher' }), 'board', platform);
		await peer(client, 'join', { key: 'peer:1', user: { id: 'peer' } }, 1);
		reconnect();
		await flush();
		const hash = client.key('cursor:{board}');
		const row = JSON.stringify({ user: { id: 'peer' }, activation: 1, data: { x: 7 } });
		await client.redis.eval(PREPARE_SNAPSHOT, 3, hash, hash + ':erase', hash + ':abcdefghijklmnopqrstuv', 30);
		await client.redis.eval(SNAPSHOT_SCRIPT, 3, hash, hash + ':erase', hash + ':abcdefghijklmnopqrstuv', ERASE_FIELD, 30, 'peer:1', row);
		await vi.advanceTimersByTimeAsync(41);
		expect(removedPeer(platform)).toBe(false);
		expect(await cursor.list('board')).toEqual([{ key: 'peer:1', user: { id: 'peer' }, data: { x: 7 } }]);
	});

	it('consumes an erasure receipt before announcing local movers after a relay gap', async () => {
		virtualClock();
		const { cursor, client, platform, pause, reconnect } = setup({ snapshotIntervalMs: 0 });
		const mover = mockWs({ id: 'erased' });
		await cursor.attach(mover, 'board', platform);
		cursor.update(mover, 'board', { x: 1 }, platform);
		cursor.update(mockWs({ id: 'kept' }), 'board', { x: 2 }, platform);
		await flush();
		pause();
		const eraser = createCursor(client);
		trackers.push(eraser);
		expect(await eraser.purgeUser(null, 'erased')).toBe(1);
		const publish = vi.spyOn(client.redis, 'publish');
		reconnect();
		await flush();
		const joins = publish.mock.calls.map(([, raw]) => JSON.parse(raw)).filter(frame => frame.event === 'join');
		expect(joins.map(frame => frame.payload.user.id)).toEqual(['kept']);
		expect((await cursor.list('board')).map(entry => entry.user.id)).toEqual(['kept']);
	});

	it.each([['kept', 0], ['lost', 1]])('names restored movers a second time only when Redis %s their rows', async (_name, times) => {
		const { cursor, client, platform, pause, reconnect } = setup({ snapshotIntervalMs: 0 });
		const hash = client.key('cursor:{board}');
		await cursor.attach(mockWs({ id: 'viewer' }), 'board', platform);
		cursor.update(mockWs({ id: 'mover' }), 'board', { x: 1 }, platform);
		await expect.poll(async () => Object.keys(await snapshotRows(client.redis, hash))).toHaveLength(1);
		pause();
		if (times) await client.redis.del(await storageKey(client.redis, hash), hash);
		const publish = vi.spyOn(client.redis, 'publish');
		const relayed = event => publish.mock.calls.map(([, raw]) => JSON.parse(raw)).filter(frame => frame.event === event);
		reconnect();
		await expect.poll(() => relayed('join').length).toBe(1);
		for (let i = 0; i < 20; i++) await flush();
		expect(Object.keys(await snapshotRows(client.redis, hash))).toHaveLength(1);
		expect(relayed('stored').map(({ payload }) => payload.map(({ user, data }) => ({ user, data })))).toEqual(Array(times).fill([{ user: { id: 'mover' }, data: { x: 1 } }]));
	});
	it('does not spend a breaker probe when no provisional peer remains for confirmation', async () => {
		virtualClock();
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10 });
		try {
			const { cursor, client, platform, reconnect } = setup({ snapshotIntervalMs: 20, breaker });
			const watcher = mockWs({ id: 'watcher' });
			await cursor.attach(watcher, 'board', platform);
			await peer(client, 'join', { key: 'peer:1', user: { id: 'peer' } });
			reconnect();
			await flush();
			await client.redis.hset(client.key('cursor:{board}'), 'peer:1', peerRow());
			await cursor.snapshot(watcher, 'board', platform);
			const read = vi.spyOn(client.redis, 'hgetall');
			const guard = vi.spyOn(breaker, 'guard');
			breaker.failure(new Error('unavailable'));
			await vi.advanceTimersByTimeAsync(11);
			expect(breaker.state).toBe('probing');
			await vi.advanceTimersByTimeAsync(30);
			expect(read).not.toHaveBeenCalled();
			expect(guard).not.toHaveBeenCalled();
			expect(breaker.state).toBe('probing');
			expect(() => breaker.guard()).not.toThrow();
			expect(() => breaker.guard()).toThrow();
		} finally { breaker.destroy(); }
	});

	it('does not remove a peer that moves while its confirmation read is pending', async () => {
		virtualClock();
		const { cursor, client, platform, reconnect } = setup({ snapshotIntervalMs: 20 });
		await cursor.attach(mockWs({ id: 'watcher' }), 'board', platform);
		await peer(client, 'join', { key: 'peer:1', user: { id: 'peer' } });
		reconnect();
		await flush();
		let release;
		vi.spyOn(client.redis, 'hgetall').mockImplementationOnce(() => new Promise(resolve => { release = resolve; }));
		await vi.advanceTimersByTimeAsync(41);
		expect(release).toBeTypeOf('function');
		await peer(client, 'update', { key: 'peer:1', data: { x: 8 } });
		release({});
		await flush();
		await vi.advanceTimersByTimeAsync(1);
		expect(removedPeer(platform)).toBe(false);
		await client.redis.hset(client.key('cursor:{board}'), 'peer:1', peerRow());
		await vi.advanceTimersByTimeAsync(41);
		expect(removedPeer(platform)).toBe(false);
	});

	it('retries confirmation after Redis refuses a read without deleting the peer early', async () => {
		virtualClock();
		const { cursor, client, platform, reconnect } = setup({ snapshotIntervalMs: 20 });
		await cursor.attach(mockWs({ id: 'watcher' }), 'board', platform);
		await peer(client, 'join', { key: 'peer:1', user: { id: 'peer' } });
		reconnect();
		await flush();
		vi.spyOn(client.redis, 'hgetall').mockRejectedValueOnce(new Error('unavailable'));
		await vi.advanceTimersByTimeAsync(41);
		expect(removedPeer(platform)).toBe(false);
		await vi.advanceTimersByTimeAsync(1001);
		expect(removedPeer(platform)).toBe(true);
	});

	it.each(['subscribe', 'breaker'])('restores local snapshots when the first subscription succeeds after %s failure', async failure => {
		virtualClock();
		let blocked = failure === 'breaker';
		const breaker = { get state() { return blocked ? 'broken' : 'healthy'; }, guard() { if (blocked) throw new Error('unavailable'); }, success() {}, failure() {} };
		const { cursor, client, platform } = setup({ snapshotIntervalMs: 0, breaker });
		if (failure === 'subscribe') {
			const duplicate = client.duplicate;
			let first = true;
			client.duplicate = () => {
				const sub = duplicate();
				if (first) { first = false; sub.subscribe = async () => { throw new Error('unavailable'); }; }
				return sub;
			};
			vi.spyOn(client.redis, 'eval').mockRejectedValueOnce(new Error('unavailable'));
		}
		cursor.update(mockWs({ id: 'local' }), 'board', { x: 3 }, platform);
		await flush();
		expect(await snapshotRows(client.redis, client.key('cursor:{board}'))).toEqual({});
		blocked = false;
		await vi.advanceTimersByTimeAsync(1001);
		await flush();
		expect(Object.values(await snapshotRows(client.redis, client.key('cursor:{board}'))).map(value => parseSnapshot(value).data)).toEqual([{ x: 3 }]);
	});
	it.each([0, 20])('retries a refused restoration write without new movement with snapshot interval %s', async snapshotIntervalMs => {
		virtualClock();
		const { cursor, client, platform, reconnect } = setup({ snapshotIntervalMs });
		cursor.update(mockWs({ id: 'local' }), 'board', { x: 5 }, platform);
		await flush();
		await vi.advanceTimersByTimeAsync(21);
		await client.redis.del(client.key('cursor:{board}'));
		const read = vi.spyOn(client.redis, 'hgetall');
		const write = vi.spyOn(client.redis, 'eval').mockRejectedValueOnce(new Error('unavailable'));
		reconnect();
		await flush();
		expect(read).toHaveBeenCalled();
		expect(write).toHaveBeenCalledTimes(1);
		expect(await snapshotRows(client.redis, client.key('cursor:{board}'))).toEqual({});
		await vi.advanceTimersByTimeAsync(1001);
		await flush();
		expect(Object.values(await snapshotRows(client.redis, client.key('cursor:{board}'))).map(value => parseSnapshot(value).data)).toEqual([{ x: 5 }]);
	});

	it('restores local snapshots after the breaker delays a reconnect recovery', async () => {
		virtualClock();
		let blocked = false;
		const breaker = { get state() { return blocked ? 'broken' : 'healthy'; }, guard() { if (blocked) throw new Error('unavailable'); }, success() {}, failure() {} };
		const { cursor, client, platform, reconnect } = setup({ snapshotIntervalMs: 0, breaker });
		cursor.update(mockWs({ id: 'local' }), 'board', { x: 4 }, platform);
		await flush();
		await client.redis.del(client.key('cursor:{board}'));
		blocked = true;
		reconnect();
		await flush();
		expect(await snapshotRows(client.redis, client.key('cursor:{board}'))).toEqual({});
		blocked = false;
		await vi.advanceTimersByTimeAsync(1001);
		await flush();
		expect(Object.values(await snapshotRows(client.redis, client.key('cursor:{board}'))).map(value => parseSnapshot(value).data)).toEqual([{ x: 4 }]);
	});

	it('rewrites local movers and announces their identities when their own relay restores', async () => {
		virtualClock();
		const { cursor, client, platform, reconnect } = setup({ snapshotIntervalMs: 20 });
		const mover = mockWs({ id: 'local' });
		await cursor.attach(mover, 'board', platform);
		cursor.update(mover, 'board', { x: 2 }, platform);
		await vi.advanceTimersByTimeAsync(21);
		await client.redis.del(client.key('cursor:{board}'));
		const publishes = vi.spyOn(client.redis, 'publish');
		reconnect();
		await flush();
		await vi.advanceTimersByTimeAsync(21);
		const rows = Object.values(await snapshotRows(client.redis, client.key('cursor:{board}'))).map(parseSnapshot);
		expect(rows).toEqual([{ user: { id: 'local' }, data: { x: 2 }, activation: 1, renew: true, ts: expect.any(Number) }]);
		expect(publishes.mock.calls.map(([, value]) => JSON.parse(value)).some(frame => frame.event === 'join' && frame.payload.user.id === 'local')).toBe(true);
	});

	it.each([0, 20])('restores snapshots after a slow local recovery at interval %d', async snapshotIntervalMs => {
		virtualClock();
		const { cursor, client, platform, reconnect } = setup({ binary: false, snapshotIntervalMs });
		await cursor.attach(mockWs({ id: 'watcher' }), 'room', platform);
		cursor.update(mockWs({ id: 'member' }), 'room', { x: 7 }, platform);
		await vi.advanceTimersByTimeAsync(50);
		const hash = client.key('cursor:{room}');
		const snapshot = async () => parseSnapshot(Object.values(await snapshotRows(client.redis, hash))[0]);
		const before = await snapshot();
		const send = platform.send.bind(platform);
		platform.send = (...args) => {
			if (args[2] === 'catalog') vi.setSystemTime(Date.now() + 1100);
			return send(...args);
		};
		reconnect();
		await flush();
		const after = await snapshot();
		expect(after.ts).toBeGreaterThan(before.ts);
		expect(after.data).toEqual({ x: 7 });
	});

	it('keeps new room announcements queued while another room recovers', async () => {
		virtualClock();
		const { cursor, client, platform, reconnect } = setup({ topicThrottle: 16 });
		await cursor.attach(mockWs({ id: 'existing' }), 'old', platform);
		const read = Promise.withResolvers();
		vi.spyOn(client.redis, 'hgetall').mockReturnValueOnce(read.promise);
		reconnect();
		await flush();
		const mover = mockWs({ id: 'new' });
		cursor.update(mover, 'new', { x: 2 }, platform);
		read.resolve({});
		await flush();
		await vi.advanceTimersByTimeAsync(17);
		expect(platform.published.filter(f => f.topic === '__cursor:new').map(f => f.event)).toEqual(['join', 'update']);
	});

	it('yields between join groups and keeps positions behind their joins', async () => {
		virtualClock();
		const { cursor, platform } = setup({ topicThrottle: 16, binary: false });
		const movers = Array.from({ length: 270 }, (_, id) => mockWs({ id }));
		await cursor.attach(movers[0], 'room', platform);
		for (const [x, ws] of movers.entries()) cursor.update(ws, 'room', { x }, platform);
		const joins = new Set(), moves = new Set();
		let read = 0;
		for (let tick = 0; tick < 5; tick++) {
			await vi.advanceTimersByTimeAsync(tick === 0 ? 1 : 16);
			const before = joins.size;
			for (const frame of platform.published.slice(read)) {
				if (frame.event === 'join') joins.add(frame.data.key);
				if (frame.event === 'bulk' || frame.event === 'update') {
					for (const entry of [frame.data].flat()) {
						expect(joins.has(entry.key)).toBe(true);
						moves.add(entry.key);
					}
				}
			}
			read = platform.published.length;
			expect(joins.size - before).toBeLessThanOrEqual(tick === 0 ? 68 : 64);
		}
		expect(joins.size).toBe(movers.length);
		expect(moves).toEqual(joins);
	});

	it('retries a failed join delivery and skips a later member closed during delivery', async () => {
		virtualClock();
		const { cursor, platform } = setup({ topicThrottle: 16, binary: false });
		const movers = Array.from({ length: 134 }, (_, i) => mockWs({ id: String(i) }));
		await cursor.attach(movers[0], 'room', platform);
		const publish = platform.publishBatched.bind(platform);
		let calls = 0, removal;
		platform.publishBatched = (...args) => {
			if (args[0][0].event === 'join') {
				calls++;
				if (calls === 1) throw new Error('one missed delivery');
				if (calls === 2) removal = cursor.hooks.close(movers.at(-1), { platform });
			}
			return publish(...args);
		};
		for (const [x, ws] of movers.entries()) cursor.update(ws, 'room', { x }, platform);
		await vi.advanceTimersByTimeAsync(100);
		await removal;
		expect(calls).toBe(4);
		const ids = platform.published.filter(f => f.event === 'join').map(f => f.data.user.id);
		expect(ids).toEqual(movers.slice(0, -1).map(ws => ws.getUserData().id));
	});

	it('captures a selection before later mutations can block other joins and positions', async () => {
		virtualClock();
		const { cursor, platform } = setup({ topicThrottle: 16, select: user => user });
		const movers = Array.from({ length: 10 }, (_, id) => mockWs({ id }));
		for (const [x, ws] of movers.entries()) cursor.update(ws, 'room', { x }, platform);
		movers[5].getUserData().invalid = 1n;
		await vi.advanceTimersByTimeAsync(17);
		const joins = platform.published.filter(f => f.event === 'join');
		expect(joins.map(f => f.data.user.id)).toEqual(movers.map(ws => ws.getUserData().id));
		expect(joins[5].data.user.invalid).toBeUndefined();
		expect(platform.published.find(f => f.event === 'bulk').data).toHaveLength(10);
	});

	it('withholds a pending identity while its removal is outstanding', async () => {
		virtualClock();
		const { cursor, client, platform } = setup({ topicThrottle: 16 });
		const mover = mockWs({ id: 'retiring' });
		await cursor.attach(mover, 'room', platform);
		for (let id = 0; id < 4; id++) cursor.update(mockWs({ id }), 'room', { x: 1 }, platform);
		platform.reset();
		cursor.update(mover, 'room', { x: 2 }, platform);
		const reply = Promise.withResolvers();
		vi.spyOn(client.redis, 'eval').mockReturnValueOnce(reply.promise);
		const removal = cursor.remove(mover, platform, 'room');
		await vi.advanceTimersByTimeAsync(17);
		expect(platform.published.map(frame => frame.event)).toEqual(['bulk', 'remove']);
		reply.resolve(1);
		await removal;
	});

	it('replaces existing profiles on simultaneous idle rejoins at both workers', async () => {
		virtualClock();
		const { cursor, client, platform } = setup({ topicThrottle: 16, ttlSeconds: 1, select: user => user });
		const observer = createCursor(client, { topicThrottle: 16 });
		trackers.push(observer);
		const remote = mockPlatform();
		await observer.attach(mockWs({ id: 'watcher' }), 'room', remote);
		const movers = Array.from({ length: 128 }, (_, id) => mockWs({ id, name: 'before' }));
		for (const ws of movers) cursor.update(ws, 'room', { x: 1 }, platform);
		await vi.advanceTimersByTimeAsync(1001);
		remote.reset();
		platform.reset();
		for (const ws of movers) {
			ws.getUserData().name = 'after';
			cursor.update(ws, 'room', { x: 2 }, platform);
		}
		await vi.advanceTimersByTimeAsync(17);
		for (const p of [platform, remote]) {
			expect(p.published.filter(f => f.event === 'join').map(f => f.data.user.name)).toEqual(movers.map(() => 'after'));
			expect(p.publishedBatches.filter(b => b.messages[0].event === 'join')).toHaveLength(2);
		}
	});

	it('announces an idle mover again before its first resumed update even below the movement threshold', async () => {
		virtualClock();
		const { cursor, platform } = setup({ ttlSeconds: 1, minMove: 10 });
		const mover = mockWs({ id: 'local' });
		await cursor.attach(mover, 'board', platform);
		cursor.update(mover, 'board', { x: 1, y: 1 }, platform);
		await vi.advanceTimersByTimeAsync(1001);
		platform.reset();
		cursor.update(mover, 'board', { x: 2, y: 1 }, platform);
		expect(platform.published.map(frame => frame.event)).toEqual(['join', 'update']);
	});

	it('recovers a watcher holding a server-installed tap and stops once the tap is withdrawn', async () => {
		const { cursor, client, platform, reconnect } = setup();
		const watcher = mockWs({ id: 'watcher' });
		platform.subscribe(watcher, '__cursor:board');
		await cursor.snapshot(watcher, 'board', platform);
		await client.redis.hset(client.key('cursor:{board}'), 'peer:1', peerRow());
		platform.reset();
		reconnect();
		await flush();
		expect(platform.sent.map(frame => frame.event)).toEqual(['catalog', 'bulk']);
		expect(platform.sent[0].data).toEqual([{ key: 'peer:1', user: { id: 'peer' } }]);
		platform.unsubscribe(watcher, '__cursor:board');
		platform.reset();
		reconnect();
		await flush();
		expect(platform.sent).toEqual([]);
	});

	// The catch-up read after a relay gap carries the room's whole roster and
	// every position. A socket whose room was withdrawn without this tracker
	// hearing of it must not get it.
	it.each([
		['the platform unsubscribes the tap', (platform, ws) => platform.unsubscribe(ws, '__cursor:board')],
		['the tap is released natively', (platform, ws) => ws.unsubscribe('__cursor:board')]
	])('sends no catch-up to an attached socket after %s', async (_label, withdraw) => {
		const { cursor, client, platform, reconnect } = setup();
		const watcher = mockWs({ id: 'watcher' });
		const other = mockWs({ id: 'other' });
		await cursor.attach(watcher, 'board', platform);
		await cursor.attach(other, 'board', platform);
		await client.redis.hset(client.key('cursor:{board}'), 'peer:1', peerRow());
		withdraw(platform, watcher);
		platform.reset();
		reconnect();
		await flush();
		expect(platform.sent.filter(frame => frame.ws === watcher)).toEqual([]);
		expect(platform.sent.filter(frame => frame.ws === other).map(frame => frame.event)).toEqual(['catalog', 'bulk']);
		expect(watcher.getUserData()[WS_SUBSCRIPTIONS].has('__cursor:board')).toBe(false);
	});

	it('stops recovery for a watcher detached by the catalog send and finishes the other watcher', async () => {
		const { cursor, client, platform, reconnect } = setup({ binary: false });
		const watcher = mockWs({ id: 'watcher' });
		const other = mockWs({ id: 'other' });
		await cursor.attach(watcher, 'board', platform);
		await cursor.attach(other, 'board', platform);
		await client.redis.hset(client.key('cursor:{board}'), 'peer:1', peerRow());
		platform.reset();
		const send = platform.send.bind(platform);
		platform.send = (...args) => {
			const result = send(...args);
			if (args[0] === watcher && args[2] === 'catalog') cursor.detach(watcher, 'board', platform);
			return result;
		};
		reconnect();
		await flush();
		expect(platform.sent.filter(frame => frame.ws === watcher).map(frame => frame.event)).toEqual(['catalog']);
		expect(platform.sent.filter(frame => frame.ws === other).map(frame => frame.event)).toEqual(['catalog', 'bulk']);
	});

	it('recovers every watched topic once for multiple watchers without clock frames', async () => {
		const { cursor, client, platform, reconnect } = setup();
		const watchers = [mockWs({ id: 'one' }), mockWs({ id: 'two' }), mockWs({ id: 'three' })];
		await cursor.attach(watchers[0], 'board', platform);
		await cursor.attach(watchers[1], 'board', platform);
		await cursor.attach(watchers[2], 'other', platform);
		await client.redis.hset(client.key('cursor:{board}'), 'peer:1', JSON.stringify({ user: { id: 'peer' }, data: { x: 9 }, ts: Date.now() }));
		const reads = vi.spyOn(client.redis, 'hgetall');
		platform.reset();
		reconnect();
		await flush();
		expect(reads).toHaveBeenCalledTimes(2);
		for (const ws of watchers) expect(platform.sent.filter((frame) => frame.ws === ws).map((frame) => frame.event)).toEqual(['catalog', 'bulk']);
		for (const ws of watchers.slice(0, 2)) expect(platform.sent.find((frame) => frame.ws === ws && frame.event === 'catalog').data).toEqual([{ key: 'peer:1', user: { id: 'peer' } }]);
	});

	it('preserves live peers missing from the hash when a mover instance restores its relay', async () => {
		const { cursor, client, platform, reconnect } = setup({ snapshotIntervalMs: 10000 });
		const watcher = mockWs({ id: 'watcher' });
		await cursor.attach(watcher, 'board', platform);
		cursor.update(mockWs({ id: 'local' }), 'board', { x: 1 }, platform);
		for (const [event, payload] of [
			['join', { key: 'peer:1', user: { id: 'peer' } }],
			['update', { key: 'peer:1', data: { x: 7 } }]
		]) await client.redis.publish(client.key('cursor:events'), JSON.stringify({ instanceId: 'peer', topic: 'board', event, payload }));
		expect(await snapshotRows(client.redis, client.key('cursor:{board}'))).toEqual({});
		platform.reset();
		reconnect();
		await flush();
		const catalog = platform.sent.find(frame => frame.ws === watcher && frame.event === 'catalog').data;
		expect(catalog.map(entry => entry.user.id).sort()).toEqual(['local', 'peer']);
		expect(platform.sent.find(frame => frame.ws === watcher && frame.event === 'bulk').data)
			.toContainEqual({ key: 'peer:1', data: { x: 7 } });
		await client.redis.publish(client.key('cursor:events'), JSON.stringify({ instanceId: 'peer', topic: 'board', event: 'update', payload: { key: 'peer:1', data: { x: 8 } } }));
		expect(platform.published.filter(frame => frame.event === 'update').at(-1).data).toEqual({ key: 'peer:1', data: { x: 8 } });
	});

	it('retains live removal tombstones across recovery of a stale hash', async () => {
		const { cursor, client, platform, reconnect } = setup();
		const watcher = mockWs({ id: 'watcher' });
		await cursor.attach(watcher, 'board', platform);
		await client.redis.hset(client.key('cursor:{board}'), 'peer:gone', JSON.stringify({ user: { id: 'gone' }, data: {}, ts: Date.now() }));
		await client.redis.publish(client.key('cursor:events'), JSON.stringify({ instanceId: 'peer', topic: 'board', event: 'remove', payload: { key: 'peer:gone' } }));
		platform.reset();
		reconnect();
		await flush();
		expect(platform.sent.find(frame => frame.ws === watcher && frame.event === 'catalog').data).toEqual([]);
	});

	it('supersedes a snapshot read begun before recovery instead of replacing the recovered roster with stale data', async () => {
		const { cursor, client, platform, reconnect } = setup();
		const watcher = mockWs({ id: 'watcher' });
		await cursor.attach(watcher, 'board', platform);
		let release;
		vi.spyOn(client.redis, 'hgetall').mockImplementationOnce(() => new Promise(resolve => { release = resolve; }));
		const snapshot = cursor.snapshot(watcher, 'board', platform);
		await flush();
		await client.redis.hset(client.key('cursor:{board}'), 'peer:new', JSON.stringify({ user: { id: 'new' }, data: { x: 9 }, ts: Date.now() }));
		platform.reset();
		reconnect();
		await flush();
		expect(platform.sent.filter(frame => frame.event === 'catalog').map(frame => frame.data))
			.toEqual([[{ key: 'peer:new', user: { id: 'new' } }]]);
		release({ 'peer:old': JSON.stringify({ user: { id: 'old' }, data: {}, ts: Date.now() }) });
		await snapshot;
		expect(platform.sent.filter(frame => frame.event === 'catalog').map(frame => frame.data))
			.toEqual([[{ key: 'peer:new', user: { id: 'new' } }]]);
		platform.reset();
		await cursor.snapshot(watcher, 'board', platform);
		expect(platform.sent.find(frame => frame.event === 'catalog').data)
			.toEqual([{ key: 'peer:new', user: { id: 'new' } }]);
	});

	it('retries a failed recovery read while the subscription stays open', async () => {
		const { cursor, client, platform, reconnect } = setup();
		await cursor.attach(mockWs({ id: 'watcher' }), 'board', platform);
		const reads = vi.spyOn(client.redis, 'hgetall');
		reads.mockRejectedValueOnce(new Error('unavailable'));
		platform.reset();
		reconnect();
		await flush();
		expect(platform.sent).toHaveLength(0);
		await new Promise((resolve) => setTimeout(resolve, 1100));
		expect(reads).toHaveBeenCalledTimes(2);
		expect(platform.sent.map((frame) => frame.event)).toEqual(['catalog', 'bulk']);
	});
	it('lets a relay publish finish the only breaker probe', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 1 });
		try {
			const { cursor, platform } = setup({ breaker, snapshotIntervalMs: 10000 });
			const ws = mockWs({ id: 'mover' });
			await cursor.attach(ws, 'board', platform);
			breaker.failure(new Error('unavailable'));
			await new Promise((resolve) => setTimeout(resolve, 10));
			expect(breaker.state).toBe('probing');
			cursor.update(ws, 'board', { x: 1 }, platform);
			await flush();
			expect(breaker.state).toBe('healthy');
			expect(() => breaker.guard()).not.toThrow();
		} finally { breaker.destroy(); }
	});

	it.each([0, 20])('retries a new room snapshot lost during another recovery read (interval %s)', async snapshotIntervalMs => {
		virtualClock();
		const { cursor, client, platform, reconnect } = setup({ snapshotIntervalMs });
		await cursor.attach(mockWs({ id: 'watcher' }), 'old', platform);
		const read = Promise.withResolvers();
		const reads = vi.spyOn(client.redis, 'hgetall').mockReturnValueOnce(read.promise);
		reconnect();
		await flush();
		expect(reads).toHaveBeenCalledWith(client.key('cursor:{old}'));
		const write = vi.spyOn(client.redis, 'eval').mockRejectedValueOnce(new Error('unavailable'));
		cursor.update(mockWs({ id: 'new' }), 'new', { x: 7 }, platform);
		await vi.advanceTimersByTimeAsync(21);
		expect(write).toHaveBeenCalledTimes(1);
		read.resolve({});
		await flush();
		const hash = client.key('cursor:{new}');
		expect(await snapshotRows(client.redis, hash)).toEqual({});
		reads.mockClear();
		await vi.advanceTimersByTimeAsync(1001);
		await flush();
		expect.soft(reads).toHaveBeenCalledWith(hash);
		expect(Object.values(await snapshotRows(client.redis, hash)).map(value => parseSnapshot(value).data)).toEqual([{ x: 7 }]);
	});

	it('excludes a pending removal from the recovery catalog and positions', async () => {
		const { cursor, client, platform, reconnect } = setup({ snapshotIntervalMs: 0 });
		const watcher = mockWs({ id: 'watcher' }), leaving = mockWs({ id: 'leaving' });
		await cursor.attach(watcher, 'room', platform);
		cursor.update(leaving, 'room', { x: 1 }, platform);
		cursor.update(mockWs({ id: 'staying' }), 'room', { x: 2 }, platform);
		await flush();
		const reply = Promise.withResolvers();
		const evaluate = client.redis.eval.bind(client.redis);
		vi.spyOn(client.redis, 'eval').mockImplementationOnce(async (...args) => {
			const result = await evaluate(...args);
			await reply.promise;
			return result;
		});
		const removal = cursor.remove(leaving, platform, 'room');
		await flush();
		platform.reset();
		reconnect();
		await flush();
		reply.resolve();
		await removal;
		const frames = platform.sent.filter(frame => frame.ws === watcher);
		expect.soft(frames.find(frame => frame.event === 'catalog').data.map(m => m.user.id)).toEqual(['staying']);
		expect(frames.find(frame => frame.event === 'bulk').data.map(m => m.data.x)).toEqual([2]);
	});
});
