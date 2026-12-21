import { afterEach, expect, it, vi } from 'vitest';
import { createIdempotencyStore } from '../../src/redis/idempotency.js';
import { createPresence } from '../../src/redis/presence.js';
import { resetRuntimeEnv } from '../../src/shared/runtime.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';
import { installSteppedClock } from '../helpers/stepped-clock.js';

// Shrink the observer limit so two simultaneous reads can fill it.
vi.mock('../../src/shared/caps.js', async (load) => ({
	...await load(), MAX_PRESENCE_SYNC_OBSERVERS: 2
}));

// Count actual Redis operations issued by the ownership Lua scripts.
const executed = vi.hoisted(() => []);
vi.mock('../../src/testing/_mock-lua.js', async (load) => {
	const { createMockLua } = await load();
	return {
		createMockLua: (call, ...rest) => createMockLua((name, args) => {
			if (name === 'hlen' || name === 'hkeys') executed.push(name);
			return call(name, args);
		}, ...rest)
	};
});

afterEach(() => {
	vi.restoreAllMocks();
	resetRuntimeEnv();
});

it('arms and releases a claim without enumerating other owners in a large index', async () => {
	const client = mockRedisClient('claims:');
	const store = createIdempotencyStore(client);
	for (let i = 0; i < 40; i++) {
		const claim = await store.acquire('operation-' + i, 60, { user: 'a' });
		await claim.commit(i);
	}
	executed.length = 0;
	const claim = await store.acquire('pending', 60, { user: 'a' });
	expect(claim.acquired).toBe(true);
	await claim.abort();
	expect(executed).toContain('hlen');
	expect(executed).not.toContain('hkeys');
	expect((await store.acquire('operation-0')).result).toBe(0);
});

it('renews shared roster hashes in batches alongside individual ownership fields', async () => {
	const clock = installSteppedClock();
	const client = mockRedisClient('leases:');
	const platform = mockPlatform();
	const tracker = createPresence(client, { key: 'id', heartbeat: 2500 });
	try {
		const members = ['first', 'second', 'third'];
		for (const id of members) await tracker.join(mockWs({ id }), 'board', platform);
		const renew = vi.spyOn(client.redis, 'hpexpire');
		clock.advance(2500);
		await clock.intervals.find(timer => timer.ms === 2500).cb();
		await new Promise(resolve => setImmediate(resolve));
		for (const suffix of ['topic', 'pending']) {
			const key = client.key('presence:' + suffix + ':{board}');
			const calls = renew.mock.calls.filter(([target]) => target === key);
			const owners = calls.filter(call => call.at(-1) !== '__conn:left');
			expect(owners).toHaveLength(1);
			expect(owners[0].slice(-5)).toEqual(['FIELDS', 3, ...members]);
			expect(calls.filter(call => call.at(-1) === '__conn:left')).toHaveLength(suffix === 'pending' ? 1 : 0);
		}
		expect(renew.mock.calls.filter(([key]) => key.includes('presence:user:'))).toHaveLength(3);
	} finally { tracker.destroy(); }
});

it('bounds concurrent roster subscriptions and restores capacity after unsubscribe', async () => {
	const client = mockRedisClient('rosters:');
	const tracker = createPresence(client);
	const platform = mockPlatform();
	const first = mockWs(), second = mockWs(), third = mockWs();
	const sync = ws => tracker.hooks.subscribe(ws, '__presence:board', { platform });
	try {
		const read = vi.spyOn(client.redis, 'hgetall');
		await Promise.all([sync(first), sync(second)]);
		expect(read).toHaveBeenCalledTimes(1);
		expect(await sync(third)).toBe('RATE_LIMITED');
		expect(third.isSubscribed('__presence:board')).toBe(false);
		expect(read).toHaveBeenCalledTimes(1);
		await tracker.hooks.unsubscribe(first, '__presence:board', { platform });
		await sync(third);
		expect(third.isSubscribed('__presence:board')).toBe(true);
	} finally { tracker.destroy(); }
});

it('reuses leave scripts in pipelines and releases multiple topic subscriptions together', async () => {
	const client = mockRedisClient('teardown:');
	const tracker = createPresence(client, { key: 'id' });
	const platform = mockPlatform();
	const ws = mockWs({ id: 'alice' });
	const opened = vi.spyOn(client.redis, 'duplicate');
	try {
		for (const room of ['one', 'two', 'three']) await tracker.join(ws, room, platform);
		const unsubscribed = opened.mock.results.map(({ value }) => vi.spyOn(value, 'unsubscribe'));
		await tracker.clear();
		expect(unsubscribed.flatMap(spy => spy.mock.calls)).toEqual([
			expect.arrayContaining(['one', 'two', 'three'].map(room => client.key('presence:events:' + room)))
		]);

		for (const room of ['one', 'two']) await tracker.join(ws, room, platform);
		const pipeline = client.redis.pipeline.bind(client.redis);
		const uncached = vi.fn();
		vi.spyOn(client.redis, 'pipeline').mockImplementation(() => new Proxy(pipeline(), {
			get(batch, method) {
				if (method === 'eval') uncached();
				return batch[method];
			}
		}));
		await tracker.leave(ws, platform);
		expect(uncached).not.toHaveBeenCalled();
		expect(await tracker.count('one')).toBe(0);
		expect(await tracker.count('two')).toBe(0);
	} finally { tracker.destroy(); }
});
