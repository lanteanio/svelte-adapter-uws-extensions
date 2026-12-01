import { afterEach, describe, expect, it, vi } from 'vitest';
import { createCursor as memoryCursor } from 'svelte-adapter-uws/plugins/cursor';
import { createPresence as memoryPresence } from 'svelte-adapter-uws/plugins/presence';
import { createCursor } from '../../src/redis/cursor.js';
import { createPresence } from '../../src/redis/presence.js';
import { createRateLimit } from '../../src/redis/ratelimit.js';
import { SUBSCRIBER_RESTORING, SUBSCRIBER_RESTORED } from '../../src/shared/redis-subscriber.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';

const trackers = [];
afterEach(async () => {
	for (const tracker of trackers.splice(0)) await tracker.destroy?.();
	vi.restoreAllMocks();
});

function track(tracker) {
	trackers.push(tracker);
	return tracker;
}

describe('per-instance plugin capacity', () => {
	it.each([
		['adapter', (options) => memoryCursor(options)],
		['Redis', (options) => createCursor(mockRedisClient(), { ...options, snapshotIntervalMs: 0 })]
	])('%s cursor evicts the oldest identity and the oldest mover room', async (_name, factory) => {
		const c = track(factory({ maxConnections: 2, maxTopics: 2, throttle: 0, topicThrottle: 0, binary: false }));
		const p = mockPlatform();
		const a = mockWs({ id: 'a' }), b = mockWs({ id: 'b' }), d = mockWs({ id: 'd' });
		const ids = async topic => (await c.list(topic)).map(row => row.user.id).sort();
		c.update(a, 'first', { x: 1 }, p);
		c.update(b, 'second', { x: 2 }, p);
		c.update(a, 'third', { x: 3 }, p);
		await vi.waitFor(async () => {
			expect(await ids('first')).toEqual([]);
			expect(await ids('third')).toEqual(['a']);
		});
		const previousKey = (await c.list('third'))[0].key;
		c.update(d, 'second', { x: 4 }, p);
		await vi.waitFor(async () => {
			expect(await ids('second')).toEqual(['b', 'd']);
			if (_name === 'Redis') expect(await ids('third')).toEqual([]);
		});
		// The published next.97 keeps an evicted identity's old positions. Both
		// peers and the Redis tracker issue a fresh key when that socket returns.
		c.update(a, 'fourth', { x: 5 }, p);
		await vi.waitFor(async () => expect((await c.list('fourth'))[0].key).not.toBe(previousKey));
	});

	it.each([
		['adapter', options => memoryPresence(options)],
		['Redis', options => createPresence(mockRedisClient(), options)]
	])('%s presence makes room for a new participant by evicting the oldest', async (_name, factory) => {
		const p = mockPlatform();
		const tracker = track(factory({ maxConnections: 2, binary: false }));
		const sockets = ['a', 'b', 'c'].map(id => mockWs({ id }));
		await tracker.join(sockets[0], 'one', p);
		await tracker.join(sockets[0], 'two', p);
		await tracker.join(sockets[1], 'one', p);
		await tracker.join(sockets[2], 'one', p);
		await vi.waitFor(async () => {
			expect((await tracker.list('one')).map(user => user.id).sort()).toEqual(['b', 'c']);
			expect(await tracker.list('two')).toEqual([]);
		});
	});

	it.each([
		['adapter', options => memoryPresence(options)],
		['Redis', options => createPresence(mockRedisClient(), options)]
	])('%s charges a multi-room close per held entry before displacing a live participant', async (_name, factory) => {
		const p = mockPlatform(), tracker = track(factory({ maxConnections: 2, grace: 10000, binary: false }));
		const old = mockWs({ id: 'old' });
		for (const room of ['one', 'two', 'three']) await tracker.join(old, room, p);
		await tracker.hooks.close(old, { platform: p, code: 1006 });
		await vi.waitFor(async () => {
			expect(await tracker.count('one')).toBe(0);
			expect(await tracker.count('two')).toBe(1);
			expect(await tracker.count('three')).toBe(1);
		});
		await tracker.join(mockWs({ id: 'new' }), 'live', p);
		await vi.waitFor(async () => {
			expect(await tracker.count('two')).toBe(0);
			expect(await tracker.count('three')).toBe(1);
			expect(await tracker.count('live')).toBe(1);
		});
	});

	it('preserves a native cursor watcher when its identity is displaced', async () => {
		const c = track(createCursor(mockRedisClient(), { maxConnections: 1, binary: false, snapshotIntervalMs: 0, throttle: 0, topicThrottle: 0 }));
		const p = mockPlatform(), first = mockWs({ id: 'first' });
		await c.attach(first, 'room', p);
		c.update(first, 'room', { x: 1 }, p);
		const oldKey = await vi.waitFor(async () => {
			const rows = await c.list('room');
			expect(rows).toHaveLength(1);
			return rows[0].key;
		});
		c.update(mockWs({ id: 'next' }), 'other', { x: 2 }, p);
		expect(first.isSubscribed('__cursor:room')).toBe(true);
		c.update(first, 'room', { x: 3 }, p);
		await vi.waitFor(async () => {
			const rows = await c.list('room');
			expect(rows.map(r => [r.user.id, r.data.x])).toEqual([['first', 3]]);
			expect(rows[0].key).not.toBe(oldKey);
		});
	});

	it('releases every watched room on close or detach after displacement of an observer-only identity', async () => {
		const client = mockRedisClient(), c = track(createCursor(client, { maxConnections: 1, binary: false }));
		const platform = { ...mockPlatform(), subscribers: () => 0 };
		const observer = mockWs({ id: 'observer' });
		for (let i = 0; i < 12; i++) {
			const socket = mockWs({ id: String(i) }), topic = 'quiet-' + i;
			await c.attach(socket, topic, platform);
			await c.attach(socket, topic + '-extra', platform);
			await c.attach(observer, 'live', platform);
			if (i % 2 === 0) await c.hooks.close(socket, { platform });
			else {
				c.detach(socket, topic, platform);
				c.detach(socket, topic + '-extra', platform);
			}
			for (const room of [topic, topic + '-extra', 'live']) {
				await client.redis.publish(client.key('cursor:events'), JSON.stringify({
					instanceId: 'peer', topic: room, event: 'join', payload: { key: 'p', user: {} }
				}));
			}
		}
		expect(platform.published.filter(row => row.event === 'join').map(row => row.topic)).toEqual(Array(12).fill('__cursor:live'));
	});

	it.each(['finalization', 'recovery'])('releases every room of a collected observer during %s', async mode => {
		const collect = new WeakMap(), dead = new WeakSet(), unregister = vi.fn();
		vi.stubGlobal('WeakRef', class extends WeakRef {
			deref() { const target = super.deref(); return dead.has(target) ? undefined : target; }
		});
		vi.stubGlobal('FinalizationRegistry', class {
			constructor(cleanup) { this.cleanup = cleanup; }
			register(socket, token) { collect.set(socket, () => this.cleanup(token)); }
			unregister(token) { unregister(token); return true; }
		});
		try {
			const client = mockRedisClient(), c = track(createCursor(client, { maxConnections: 1, binary: false }));
			const platform = { ...mockPlatform(), subscribers: () => 0 };
			const duplicate = vi.spyOn(client, 'duplicate');
			const gone = mockWs({ id: 'gone' });
			for (const topic of ['quiet', 'elsewhere']) await c.attach(gone, topic, platform);
			await c.attach(mockWs({ id: 'next' }), 'live', platform);
			if (mode === 'finalization') collect.get(gone)();
			else {
				dead.add(gone);
				const subscriber = duplicate.mock.results[0].value;
				subscriber._listeners.get(SUBSCRIBER_RESTORING)();
				subscriber._listeners.get(SUBSCRIBER_RESTORED)();
				await vi.waitFor(() => expect(unregister).toHaveBeenCalled());
			}
			for (const room of ['quiet', 'elsewhere', 'live']) {
				await client.redis.publish(client.key('cursor:events'), JSON.stringify({
					instanceId: 'peer', topic: room, event: 'join', payload: { key: 'p', user: {} }
				}));
			}
			expect(platform.published.filter(row => row.event === 'join').map(row => row.topic)).toEqual(['__cursor:live']);
		} finally { vi.unstubAllGlobals(); }
	});

	it('keeps a relayed rejoin that overtakes the local removal flush', async () => {
		vi.useFakeTimers();
		try {
			const client = mockRedisClient(), c = track(createCursor(client, { binary: false }));
			const platform = { ...mockPlatform(), publishBatched: undefined };
			await c.attach(mockWs({ id: 'watcher' }), 'room', platform);
			const key = 'peer:1';
			for (const [event, payload] of [['remove', { key }], ['join', { key, user: { id: 'peer' } }]]) {
				await client.redis.publish(client.key('cursor:events'), JSON.stringify({ instanceId: 'peer', topic: 'room', event, payload }));
			}
			await vi.advanceTimersByTimeAsync(1);
			expect(platform.published.filter(row => row.data?.key === key).map(row => row.event)).toEqual(['join']);
		} finally { vi.useRealTimers(); }
	});

	it('names each in-memory-only option once and leaves the shared Redis state accessible', async () => {
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		const redis = mockRedisClient(), p = mockPlatform(), onEvict = vi.fn();
		for (let i = 0; i < 2; i++) {
			const presence = track(createPresence(redis, { maxTopics: 1 }));
			await presence.join(mockWs({ id: 'a' }), 'one', p);
			await presence.join(mockWs({ id: 'b' }), 'two', p);
			expect(await presence.count('one')).toBe(1);
			expect(await presence.count('two')).toBe(1);
			track(createRateLimit(redis, { points: 2, interval: 1000, maxBuckets: 1, evictionSample: 1, onEvict }));
		}
		for (const key of ['maxTopics', 'maxBuckets', 'evictionSample', 'onEvict']) {
			const matching = warn.mock.calls.filter(([msg]) => msg.includes(key) && msg.includes('in-memory plugin'));
			expect(matching).toHaveLength(1);
		}
		expect(onEvict).not.toHaveBeenCalled();
	});
});
