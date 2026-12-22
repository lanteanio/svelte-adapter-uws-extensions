import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createCursor } from '../../src/redis/cursor.js';
import { PREPARE_SNAPSHOT } from '../../src/redis/cursor/erase.js';
import { snapshotRows } from '../helpers/cursor-erasure.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';
import { installFakeRuntimeClock, releaseRuntimeClock } from '../helpers/runtime-clock.js';

const OPTIONS = { binary: false, throttle: 0, topicThrottle: 0, snapshotIntervalMs: 100 };
const trackers = [], clients = [];
beforeEach(() => { vi.useFakeTimers(); installFakeRuntimeClock(); });
afterEach(async () => {
	for (const tracker of trackers.splice(0)) tracker.destroy();
	for (const client of clients.splice(0)) await client.quit();
	releaseRuntimeClock();
	vi.useRealTimers();
});

function setup() {
	const client = mockRedisClient();
	clients.push(client);
	const publish = vi.spyOn(client.redis, 'publish');
	const relayed = event => publish.mock.calls.map(([, raw]) => JSON.parse(raw)).filter(frame => frame.event === event);
	const tracker = (options = {}) => { const created = createCursor(client, { ...OPTIONS, ...options }); trackers.push(created); return created; };
	return { client, relayed, tracker };
}
const settle = () => vi.advanceTimersByTimeAsync(0);
const events = platform => platform.published.map(({ event, data }) => [event, data]);

describe('movers whose first row is stored', () => {
	it.each([0, 100])('names each new activation once at interval %i, in frames of up to 64', async snapshotIntervalMs => {
		const { relayed, tracker } = setup();
		const mover = tracker({ snapshotIntervalMs, ttlSeconds: 2 }), platform = mockPlatform();
		const sockets = Array.from({ length: 129 }, (_, n) => mockWs({ id: n }));
		await mover.attach(sockets[0], 'board', platform);
		const move = x => { for (const ws of sockets) mover.update(ws, 'board', { x }, platform); };
		const stored = () => relayed('stored').flatMap(({ payload, activation }) => payload.map((member, n) => [member.user.id, member.data.x, activation[n]]));
		move(1);
		await vi.advanceTimersByTimeAsync(100);
		expect(relayed('stored').map(frame => frame.payload.length)).toEqual(snapshotIntervalMs ? [64, 64, 1] : sockets.map(() => 1));
		expect(stored()).toEqual(sockets.map((_, n) => [n, 1, n + 1]));
		for (let x = 2; x < 5; x++) { move(x); await vi.advanceTimersByTimeAsync(100); }
		expect(stored()).toHaveLength(129);
		// An idle mover joins again under a new activation.
		await vi.advanceTimersByTimeAsync(2000);
		mover.update(sockets[0], 'board', { x: 5 }, platform);
		await vi.advanceTimersByTimeAsync(100);
		expect(stored().slice(129)).toEqual([[0, 5, 130]]);
	});

	it('passes on only the movers and positions that local viewers lack', async () => {
		const { client, tracker } = setup();
		const platform = mockPlatform();
		await tracker().attach(mockWs({ id: 'viewer' }), 'board', platform);
		const peer = (event, payload, activation) => client.redis.publish(client.key('cursor:events'), JSON.stringify({ instanceId: 'peer', topic: 'board', event, payload, activation }));
		const member = n => ({ key: 'peer:' + n, user: { id: n }, renew: true });
		const stored = (...rows) => peer('stored', rows.map(([n, data]) => ({ ...member(n), data })), rows.map(([n]) => n));

		await peer('join', member(1), 1);
		await peer('update', { key: 'peer:1', data: { x: 1 } });
		await peer('join', member(2), 2);
		await peer('join', member(4), 4);
		await peer('remove', { key: 'peer:4' }, 4);
		await settle();
		platform.reset();
		await stored([1, { x: 10 }], [2, { x: 20 }], [3, { x: 30 }], [4, { x: 40 }]);
		await settle();
		expect(events(platform)).toEqual([
			['join', member(2)], ['update', { key: 'peer:2', data: { x: 20 } }],
			['join', member(3)], ['update', { key: 'peer:3', data: { x: 30 } }]
		]);
		platform.reset();
		await stored([2, { x: 20 }], [3, { x: 30 }]);
		expect(events(platform)).toEqual([]);
	});

	it('names a mover too large for a shared frame once to viewers', async () => {
		const { relayed, tracker } = setup();
		const watching = mockPlatform(), platform = mockPlatform();
		await tracker().attach(mockWs({ id: 'viewer' }), 'board', watching);
		const mover = tracker(), id = 'x'.repeat(17_000);
		mover.update(mockWs({ id }), 'board', { x: 1 }, platform);
		mover.update(mockWs({ id: 'small' }), 'board', { x: 2 }, platform);
		await vi.advanceTimersByTimeAsync(100);
		expect(relayed('stored').map(({ payload }) => payload.map(row => [row.user.id, row.data.x]))).toEqual([[[id, 1]], [['small', 2]]]);
		expect(events(watching).filter(([event]) => event === 'join').map(([, { user }]) => user.id)).toEqual([id, 'small']);
	});

	it('names a mover that no envelope holds with its position as a join and a move', async () => {
		const { relayed, tracker } = setup();
		const mover = tracker({ maxEnvelopeBytes: 500 }), platform = mockPlatform();
		const id = 'x'.repeat(170), data = { note: 'y'.repeat(200) };
		await mover.attach(mockWs({ id: 'viewer' }), 'board', platform);
		mover.update(mockWs({ id }), 'board', data, platform);
		mover.update(mockWs({ id: 'small' }), 'board', { x: 1 }, platform);
		const relays = () => [relayed('join'), relayed('update')].map(frames => frames.map(({ payload }) => payload));
		const [joins, updates] = relays();
		await vi.advanceTimersByTimeAsync(100);
		expect(relays()).toEqual([[...joins, joins[0]], [...updates, updates[0]]]);
		expect(joins[0].user).toEqual({ id });
		expect(relayed('stored').map(({ payload }) => payload.map(row => row.user.id))).toEqual([['small']]);
	});

	it('names nobody who left before the row was stored', async () => {
		const { relayed, tracker } = setup();
		const mover = tracker(), platform = mockPlatform();
		const gone = mockWs({ id: 'gone' }), closed = mockWs({ id: 'closed' }), stays = mockWs({ id: 'stays' });
		for (const ws of [gone, closed, stays]) mover.update(ws, 'board', { x: 1 }, platform);
		await mover.remove(gone, platform, 'board');
		await mover.hooks.close(closed, { platform });
		await vi.advanceTimersByTimeAsync(100);
		expect(relayed('stored').flatMap(({ payload }) => payload.map(row => row.user.id))).toEqual(['stays']);
	});

	it.each([0, 100])('stores and names a mover whose first write outlived its reservation at interval %i', async snapshotIntervalMs => {
		const { client, relayed, tracker } = setup();
		const mover = tracker({ snapshotIntervalMs }), platform = mockPlatform();
		await mover.attach(mockWs({ id: 'viewer' }), 'board', platform);
		const evaluate = client.redis.eval.bind(client.redis), gate = Promise.withResolvers();
		let held = 0;
		vi.spyOn(client.redis, 'eval').mockImplementation(async (script, ...args) => {
			if (script === PREPARE_SNAPSHOT && ++held === 1) await gate.promise;
			return evaluate(script, ...args);
		});
		mover.update(mockWs({ id: 'mover' }), 'board', { x: 1 }, platform);
		await vi.advanceTimersByTimeAsync(1500);
		expect(held).toBe(1);
		expect(relayed('stored')).toEqual([]);
		gate.resolve();
		await vi.advanceTimersByTimeAsync(200);
		const rows = Object.values(await snapshotRows(client.redis, client.key('cursor:{board}'))).map(value => JSON.parse(value).user);
		expect(rows).toEqual([{ id: 'mover' }]);
		expect(relayed('stored').flatMap(({ payload }) => payload.map(row => row.user.id))).toEqual(['mover']);
	});

	it('stores and names the others when an erased mover is refused in the same write', async () => {
		const { client, relayed, tracker } = setup();
		const duplicate = client.duplicate.bind(client), held = [];
		let deliver = false;
		client.duplicate = (...args) => {
			const sub = duplicate(...args), on = sub.on.bind(sub);
			sub.on = (event, listener) => on(event, event !== 'message' ? listener : (...message) => deliver ? listener(...message) : held.push(() => listener(...message)));
			return sub;
		};
		const mover = tracker(), platform = mockPlatform();
		await mover.attach(mockWs({ id: 'viewer' }), 'board', platform);
		client.duplicate = duplicate;
		const peer = tracker();
		await peer.attach(mockWs({ id: 'viewer' }), 'board', mockPlatform());
		mover.update(mockWs({ id: 'erased' }), 'board', { x: 1 }, platform);
		mover.update(mockWs({ id: 'other' }), 'board', { x: 2 }, platform);
		expect(await peer.purgeUser(null, 'erased')).toBe(1);
		// The write leaves before the mover's own instance hears of the erasure.
		await vi.advanceTimersByTimeAsync(150);
		expect(relayed('stored')).toEqual([]);
		deliver = true;
		for (const message of held.splice(0)) message();
		await vi.advanceTimersByTimeAsync(200);
		expect(relayed('stored').flatMap(({ payload }) => payload.map(row => row.user.id))).toEqual(['other']);
		expect((await peer.list('board')).map(row => row.user)).toEqual([{ id: 'other' }]);
	});

	it('does not repeat a join that was itself published after the row', async () => {
		const { client, relayed, tracker } = setup();
		const duplicate = client.duplicate.bind(client), opened = Promise.withResolvers();
		client.duplicate = (...args) => {
			const sub = duplicate(...args), subscribe = sub.subscribe.bind(sub);
			sub.subscribe = async (...channels) => { await opened.promise; return subscribe(...channels); };
			return sub;
		};
		const mover = tracker(), platform = mockPlatform();
		mover.update(mockWs({ id: 'mover' }), 'board', { x: 1 }, platform);
		await vi.advanceTimersByTimeAsync(100);
		expect(Object.keys(await snapshotRows(client.redis, client.key('cursor:{board}')))).toHaveLength(1);
		expect(relayed('join')).toEqual([]);
		opened.resolve();
		await vi.advanceTimersByTimeAsync(100);
		expect(relayed('join')).toHaveLength(1);
		expect(relayed('stored')).toEqual([]);
	});

	it('keeps a mover who then stands still on the screen of a viewer who missed the join', async () => {
		const { tracker } = setup();
		const watcher = tracker(), mover = tracker(), platform = mockPlatform();
		await watcher.attach(mockWs({ id: 'elsewhere' }), 'elsewhere', platform);
		await mover.attach(mockWs({ id: 'elsewhere' }), 'elsewhere', mockPlatform());
		mover.update(mockWs({ id: 'mover' }), 'board', { x: 1 }, mockPlatform());
		platform.reset();
		await watcher.attach(mockWs({ id: 'viewer' }), 'board', platform);
		expect(platform.sent.filter(frame => frame.event === 'catalog').flatMap(frame => frame.data)).toEqual([]);
		// Seven times the entry lifetime, without another move.
		await vi.advanceTimersByTimeAsync(210_000);
		const [join, update, ...later] = events(platform);
		expect([join[0], join[1].user, update]).toEqual(['join', { id: 'mover' }, ['update', { key: join[1].key, data: { x: 1 } }]]);
		expect(later).toEqual(Array(7).fill(['roster', [{ key: join[1].key, user: { id: 'mover' } }]]));
	});

	it('gives the first viewer a read of its own when one began before the row existed', async () => {
		const { client, tracker } = setup();
		const watcher = tracker(), mover = tracker(), platform = mockPlatform(), viewer = mockWs({ id: 'viewer' });
		await watcher.attach(mockWs({ id: 'elsewhere' }), 'elsewhere', platform);
		mover.update(mockWs({ id: 'mover' }), 'board', { x: 1 }, mockPlatform());
		const hgetall = client.redis.hgetall.bind(client.redis), answer = Promise.withResolvers();
		vi.spyOn(client.redis, 'hgetall').mockImplementationOnce(() => answer.promise);
		const listed = watcher.list('board');
		await vi.advanceTimersByTimeAsync(100);
		const attached = watcher.attach(viewer, 'board', platform);
		await settle();
		answer.resolve({});
		await attached;
		expect(await listed).toEqual([]);
		expect(await hgetall(client.key('cursor:{board}'))).not.toEqual({});
		const catalog = platform.sent.find(frame => frame.ws === viewer && frame.event === 'catalog');
		expect(catalog.data.map(({ user }) => user)).toEqual([{ id: 'mover' }]);
	});
});
