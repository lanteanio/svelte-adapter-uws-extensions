// Mock-suite tests for the redis presence tracker. Pins the
// `state` / `diff` / `heartbeat` wire shape that
// matches the adapter's bundled presence plugin so a single client
// decoder handles both. Cross-instance forwarding still uses
// 'join' / 'leave' / 'updated' on the internal pubsub channel; those
// events are routed into the local diff buffer on receive so clients
// only ever see the unified wire shape.

import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';
import { relayedEvents } from '../helpers/presence-relay.js';
import { createLocalIndex } from '../../src/redis/presence/local-index.js';
import { createPresence, WsClosedError } from '../../src/redis/presence.js';
import { createPresence as createMemoryPresence } from 'svelte-adapter-uws/plugins/presence';
import { trackedSubscribe, trackedUnsubscribe } from 'svelte-adapter-uws/subscriptions';
import { createCircuitBreaker, CircuitBrokenError } from '../../src/shared/breaker.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { WS_SUBSCRIPTIONS } from '../../src/shared/ws-subscriptions.js';
import { createMetrics } from '../../src/prometheus/index.js';
import { createForgetStore } from '../../src/shared/forget-store.js';

it('keeps delimiter-containing topic and user keys distinct in the local reverse index', () => {
	const index = createLocalIndex(new Map());
	const first = {}, second = {};
	index.indexAdd('a|b', 'c', first);
	index.indexAdd('a', 'b|c', second);
	expect(index.topicKeyCount('a')).toBe(1);
	expect(index.topicKeyCount('a|b')).toBe(1);
	index.indexRemove('a', 'b|c', second);
	expect(index.topicKeyCount('a')).toBe(0);
	expect(index.topicKeyCount('a|b')).toBe(1);
});

function diffsOf(platform) {
	return platform.published.filter((p) => p.event === 'diff');
}
function statesOf(platform) {
	return platform.sent.filter((s) => s.event === 'state');
}
function heartbeatsOf(platform) {
	return platform.published.filter((p) => p.event === 'heartbeat');
}

describe('redis presence', () => {
	let client;
	let platform;
	let presence;

	beforeEach(() => {
		client = mockRedisClient('test:');
		platform = mockPlatform();
		presence = createPresence(client, {
			key: 'id',
			select: (userData) => ({ id: userData.id, name: userData.name }),
			heartbeat: 60000,
			ttlSeconds: 180
		});
	});

	afterEach(() => {
		presence.destroy();
		vi.useRealTimers();
	});

	it('compares field snapshots by JSON shape and skips a reordered object', async () => {
		const ws = mockWs({ id: 'alice' });
		await presence.join(ws, 'room', platform);
		const prefs = { choices: [], extra: { 0: 'red' } };
		await presence.update(ws, 'room', { prefs }, platform);
		prefs.choices.push('blue');
		await presence.update(ws, 'room', { prefs, tags: [] }, platform);
		expect(await presence.list('room')).toEqual([{ id: 'alice', prefs, tags: [] }]);
		const next = { choices: ['blue'], extra: ['red'] };
		await presence.update(ws, 'room', { prefs: next, tags: {} }, platform);
		expect(await presence.list('room')).toEqual([{ id: 'alice', prefs: next, tags: {} }]);
		presence.flushDiffs();
		platform.reset();
		await presence.update(ws, 'room', { prefs: { extra: ['red'], choices: ['blue'] } }, platform);
		presence.flushDiffs();
		expect(diffsOf(platform)).toEqual([]);
	});

	it('refuses a selection that serializes to null or an array before reserving membership', async () => {
		const breaker = createCircuitBreaker();
		for (const select of [
			() => ({ id: 'alice', toJSON: () => null }),
			() => ({ id: 'alice', toJSON: () => ['alice'] }),
			() => ['alice']
		]) {
			const tracker = createPresence(client, { breaker, select });
			try {
				const failure = vi.spyOn(breaker, 'failure');
				await expect(tracker.join(mockWs({}), 'room', platform)).rejects.toThrow(TypeError);
				expect(failure).not.toHaveBeenCalled();
				expect(await tracker.count('room')).toBe(0);
				expect(platform.sent).toEqual([]);
				failure.mockRestore();
			} finally { tracker.destroy(); }
		}
		breaker.destroy();
	});

	it('strips reserved top-level names returned by a custom toJSON at local join and in Redis', async () => {
		const tracker = createPresence(client, {
			select: () => ({ id: 'ignored', toJSON: () => JSON.parse('{"id":"alice","name":"Ada","__secret":"leak","constructor":"bad","__proto__":{"admin":true}}') })
		});
		try {
			await tracker.join(mockWs({}), 'room', platform);
			tracker.flushDiffs();
			const stored = client._hashes.get(client.key('presence:topic:{room}')).get('alice');
			expect(statesOf(platform).at(-1).data.alice).toEqual({ id: 'alice', name: 'Ada' });
			expect(diffsOf(platform).at(-1).data.joins.alice).toEqual({ id: 'alice', name: 'Ada' });
			expect(JSON.parse(stored).data).toEqual({ id: 'alice', name: 'Ada' });
			expect(stored).not.toContain('__secret');
			expect(stored).not.toContain('constructor');
			expect(stored).not.toContain('__proto__');
		} finally { tracker.destroy(); }

		// Plain selections drop non-serializable reserved fields before JSON.stringify.
		const plain = createPresence(client, {
			select: () => ({ id: 'bob', __internal: 1n })
		});
		try {
			await plain.join(mockWs({}), 'room', platform);
			expect(await plain.list('room')).toEqual(expect.arrayContaining([{ id: 'bob' }]));
		} finally { plain.destroy(); }
	});

	it('restores the original selection even if its owner mutates it', async () => {
		const tracker = createPresence(client, { select: u => u.profile });
		const profile = { id: 'alice', tags: [] };
		const second = mockWs({ profile: { id: 'alice', tags: {} } });
		try {
			await tracker.join(mockWs({ profile }), 'room', platform);
			profile.tags.push('changed');
			await tracker.join(second, 'room', platform);
			expect(await tracker.list('room')).toEqual([{ id: 'alice', tags: {} }]);
			await tracker.leave(second, platform, 'room');
			expect(await tracker.list('room')).toEqual([{ id: 'alice', tags: [] }]);
		} finally { tracker.destroy(); }
	});

	it('shares the checked JSON snapshot across durable and transient updates', async () => {
		const tracker = createPresence(client, { binary: false, transient: ['draft'] });
		const ws = mockWs({ id: 'alice' });
		try {
			await tracker.join(ws, 'room', platform);
			await tracker.update(ws, 'room', { color: 'blue' }, platform);
			tracker.flushDiffs();
			platform.reset();
			const toJSON = vi.fn(name => [name, []]);
			const draft = { tags: [] };
			await tracker.update(ws, 'room', { draft, prefs: { toJSON }, color: undefined }, platform);
			draft.tags.push('later');
			tracker.flushDiffs();
			expect(toJSON.mock.calls).toEqual([['prefs']]);
			expect({ ...diffsOf(platform).at(-1).data.updates.alice }).toStrictEqual({ draft: { tags: [] }, prefs: ['prefs', []] });
			expect(await tracker.list('room')).toEqual([{ id: 'alice', color: 'blue', prefs: ['prefs', []] }]);
		} finally { tracker.destroy(); }
	});

	it('keeps JSON identity, field names and values through a tab restore', async () => {
		const data = { id: 'alice', name: 'A\ud83d', items: [[], {}, null], n: Number.MAX_SAFE_INTEGER, d: 0.1234567890123456 };
		const options = { key: 'id', binary: false, select: u => u.profile };
		const tracker = createPresence(client, options), memory = createMemoryPresence(options);
		const first = mockWs({ profile: data }), second = mockWs({ profile: { ...data, name: 'B\ude00' } });
		const key = '"\\\0\n,}]:\ud83d';
		const fields = { [key]: ['a"b', '\\', {}, [], null], status: 'ok', nested: data };
		try {
			const control = mockWs({ profile: data }), local = mockPlatform();
			memory.join(control, 'room', local);
			memory.update(control, 'room', fields, local);
			await tracker.join(first, 'room', platform);
			await tracker.update(first, 'room', fields, platform);
			expect(await tracker.list('room')).toEqual(memory.list('room'));
			await tracker.join(second, 'room', platform);
			expect(await tracker.list('room')).toEqual([{ ...data, name: 'B\ude00', ...fields }]);
			await tracker.update(second, 'room', { [key]: { [key]: [[], null] }, status: undefined }, platform);
			await tracker.leave(second, platform, 'room');
			expect(await tracker.list('room')).toEqual([{ ...data, ...fields, [key]: { [key]: [[], null] } }]);
		} finally { tracker.destroy(); memory.clear(); }
	});

	it('does not match a field name across the end of one string and the start of another', async () => {
		const ws = mockWs({ id: 'alice', name: 'Alice' });
		await presence.join(ws, 'room', platform);
		const topic = client.key('presence:topic:{room}');
		const row = JSON.parse(await client.redis.hget(topic, 'alice'));
		row.fields = { a: 'ends,', ':b': 'second', 'c,': ':third', ',': 1, ':': 2 };
		await client.redis.hset(topic, 'alice', JSON.stringify(row));
		for (const name of [',', ':']) {
			await presence.update(ws, 'room', { [name]: true }, platform);
			row.fields[name] = true;
			expect(JSON.parse(await client.redis.hget(topic, 'alice')).fields).toEqual(row.fields);
		}
	});

	it('keeps empty arrays and precise numbers and skips an identical tab write', async () => {
		const tracker = createPresence(client, { key: 'id', binary: false, select: u => u.profile });
		const profile = { id: 'alice', tags: [], nested: [[], {}], n: Number.MAX_SAFE_INTEGER, d: 0.1234567890123456 };
		try {
			await tracker.join(mockWs({ profile }), 'room', platform);
			tracker.flushDiffs();
			platform.reset();
			const pending = client.key('presence:pending:{room}');
			const before = await client.redis.hget(pending, 'alice');
			await tracker.join(mockWs({ profile }), 'room', platform);
			tracker.flushDiffs();
			expect(await tracker.list('room')).toEqual([profile]);
			expect(await client.redis.hget(pending, 'alice')).toBe(before);
			expect(diffsOf(platform)).toEqual([]);
		} finally { tracker.destroy(); }
	});

	it('compares deeply nested legacy-writer identities without rescanning', async () => {
		const buildNested = (depth, leaf) => {
			let cur = leaf;
			for (let i = 0; i < depth; i++) cur = { a: cur };
			return { id: 'alice', tree: cur };
		};
		const tracker = createPresence(client, { key: 'id', binary: false, select: u => u.profile });
		const topic = client.key('presence:topic:{room}');
		const pending = client.key('presence:pending:{room}');
		try {
			const base = buildNested(250, { x: 1, y: [] });
			const reordered = buildNested(250, { y: [], x: 1 });
			const changed = buildNested(250, { x: 2, y: [] });
			await tracker.join(mockWs({ profile: base }), 'room', platform);
			const beforeRev = JSON.parse(await client.redis.hget(pending, 'alice')).revision;
			// Simulate a legacy writer rewriting the same nested identity with different key order.
			const row = JSON.parse(await client.redis.hget(topic, 'alice'));
			await client.redis.hset(topic, 'alice', JSON.stringify({ ...row, data: reordered }));
			await tracker.join(mockWs({ profile: base }), 'room', platform);
			expect(JSON.parse(await client.redis.hget(pending, 'alice')).revision).toBe(beforeRev);

			// Now simulate a legacy writer changing the leaf at depth 250 -> detected and fenced.
			await client.redis.hset(topic, 'alice', JSON.stringify({ ...row, data: changed }));
			const wsChanged = mockWs({ profile: changed });
			await tracker.join(wsChanged, 'room', platform);
			expect(await tracker.list('room')).toEqual([changed]);
			expect(JSON.parse(await client.redis.hget(pending, 'alice')).revision).toBeGreaterThan(beforeRev);
		} finally { tracker.destroy(); }
	});

	describe('createPresence', () => {
		it('returns a tracker with the expected API', () => {
			expect(typeof presence.join).toBe('function');
			expect(typeof presence.leave).toBe('function');
			expect(typeof presence.sync).toBe('function');
			expect(typeof presence.list).toBe('function');
			expect(typeof presence.count).toBe('function');
			expect(typeof presence.metrics).toBe('function');
			expect(typeof presence.flushDiffs).toBe('function');
			expect(typeof presence.clear).toBe('function');
			expect(typeof presence.destroy).toBe('function');
		});

		it('rejects invalid heartbeat', () => {
			expect(() => createPresence(client, { heartbeat: 0 })).toThrow();
			expect(() => createPresence(client, { heartbeat: -1 })).toThrow();
			expect(() => createPresence(client, { heartbeat: 'fast' })).toThrow();
		});

		it('rejects invalid ttlSeconds', () => {
			expect(() => createPresence(client, { ttlSeconds: 0 })).toThrow();
			expect(() => createPresence(client, { ttlSeconds: -1 })).toThrow();
		});

		it('reads select as the in-memory plugin does: null is not set, anything else but a function is refused at creation', () => {
			for (const select of [false, '', 0, 'identity', {}]) {
				expect(() => createMemoryPresence({ select })).toThrow('presence: select must be a function');
				expect(() => createPresence(client, { select })).toThrow('presence: select must be a function');
			}
			expect(() => createMemoryPresence({ select: null })).not.toThrow();
			createPresence(client, { select: null }).destroy();
		});
	});

	describe('per-field-TTL version gate (Redis 7.4+ / Valkey 9.0+)', () => {
		// The gate probes INFO once on first use. Valkey pins redis_version at
		// 7.2.4 forever and reports its real version in valkey_version, so the
		// probe must be server-aware or it false-negatives a Valkey 9.0 server
		// that has HPEXPIRE.
		it('accepts a Valkey 9.0 server even though it pins redis_version at 7.2.4', async () => {
			client.redis._info = '# Server\nredis_version:7.2.4\nserver_name:valkey\nvalkey_version:9.0.0\n';
			const ws = mockWs({ id: '1', name: 'Alice' });
			await presence.join(ws, 'room', platform);
			// Reaching the snapshot send means the gate let the join through.
			expect(statesOf(platform)).toHaveLength(1);
		});

		it('rejects a Valkey older than 9.0 (no per-field hash TTL before 9.0)', async () => {
			client.redis._info = '# Server\nredis_version:7.2.4\nserver_name:valkey\nvalkey_version:8.1.0\n';
			const ws = mockWs({ id: '2', name: 'Bob' });
			await expect(presence.join(ws, 'room', platform)).rejects.toThrow(/got valkey 8\.1/);
		});

		it('rejects a Redis older than 7.4', async () => {
			client.redis._info = '# Server\nredis_version:7.2.4\n';
			const ws = mockWs({ id: '3', name: 'Cara' });
			await expect(presence.join(ws, 'room', platform)).rejects.toThrow(/got redis 7\.2/);
		});
	});

	describe('join', () => {
		it('sends state to the joining ws as a flat snapshot', async () => {
			const ws = mockWs({ id: '1', name: 'Alice' });
			await presence.join(ws, 'room', platform);

			const states = statesOf(platform);
			expect(states).toHaveLength(1);
			expect(states[0].topic).toBe('__presence:room');
			expect(states[0].data).toEqual({ '1': { id: '1', name: 'Alice' } });
			expect(states[0].ws).toBe(ws);
		});

		it('subscribes ws to the internal presence topic', async () => {
			const ws = mockWs({ id: '1', name: 'Alice' });
			await presence.join(ws, 'room', platform);
			expect(ws.isSubscribed('__presence:room')).toBe(true);
		});

		it('buffers a join entry that flushes as diff on next tick', async () => {
			const ws1 = mockWs({ id: '1', name: 'Alice' });
			const ws2 = mockWs({ id: '2', name: 'Bob' });
			await presence.join(ws1, 'room', platform);
			presence.flushDiffs();
			platform.reset();

			await presence.join(ws2, 'room', platform);
			presence.flushDiffs();

			const diffs = diffsOf(platform);
			expect(diffs).toHaveLength(1);
			expect(diffs[0].topic).toBe('__presence:room');
			expect(diffs[0].data.joins).toEqual({ '2': { id: '2', name: 'Bob' } });
			expect(diffs[0].data.leaves).toEqual({});
			expect(diffs[0].options).toEqual({ relay: false, compress: true, seq: false });
		});

		it('coalesces multiple same-tick joins into one diff per topic', async () => {
			const ws1 = mockWs({ id: '1', name: 'Alice' });
			const ws2 = mockWs({ id: '2', name: 'Bob' });
			const ws3 = mockWs({ id: '3', name: 'Carol' });

			await Promise.all([
				presence.join(ws1, 'room', platform),
				presence.join(ws2, 'room', platform),
				presence.join(ws3, 'room', platform)
			]);
			presence.flushDiffs();

			const diffs = diffsOf(platform).filter((d) => d.topic === '__presence:room');
			expect(diffs).toHaveLength(1);
			expect(Object.keys(diffs[0].data.joins).sort()).toEqual(['1', '2', '3']);
			expect(diffs[0].data.leaves).toEqual({});
		});

		it('emits per-topic diff frames for joins on different topics', async () => {
			const ws1 = mockWs({ id: '1', name: 'Alice' });
			const ws2 = mockWs({ id: '2', name: 'Bob' });
			await presence.join(ws1, 'room-a', platform);
			await presence.join(ws2, 'room-b', platform);
			presence.flushDiffs();

			const topics = diffsOf(platform).map((d) => d.topic).sort();
			expect(topics).toEqual(['__presence:room-a', '__presence:room-b']);
		});

		it('is idempotent for the same ws on the same topic', async () => {
			const ws = mockWs({ id: '1', name: 'Alice' });
			await presence.join(ws, 'room', platform);
			presence.flushDiffs();
			platform.reset();

			await presence.join(ws, 'room', platform);
			presence.flushDiffs();

			expect(diffsOf(platform)).toHaveLength(0);
			expect(statesOf(platform)).toHaveLength(0);
		});

		it('ignores __-prefixed topics', async () => {
			const ws = mockWs({ id: '1', name: 'Alice' });
			await presence.join(ws, '__internal', platform);
			expect(statesOf(platform)).toHaveLength(0);
			expect(diffsOf(platform)).toHaveLength(0);
		});

		it('uses select function to filter userData', async () => {
			const ws = mockWs({ id: '1', name: 'Alice', secret: 's3cr3t' });
			await presence.join(ws, 'room', platform);

			const state = statesOf(platform)[0];
			expect(state.data['1']).toEqual({ id: '1', name: 'Alice' });
			expect(state.data['1']).not.toHaveProperty('secret');
		});

		it('publishes a fresh diff when the same user re-joins with different data', async () => {
			const ws1 = mockWs({ id: '1', name: 'Alice' });
			await presence.join(ws1, 'room', platform);
			presence.flushDiffs();
			platform.reset();

			const ws2 = mockWs({ id: '1', name: 'Alice Renamed' });
			await presence.join(ws2, 'room', platform);
			presence.flushDiffs();

			const diffs = diffsOf(platform);
			expect(diffs).toHaveLength(1);
			expect(diffs[0].data.joins['1'].name).toBe('Alice Renamed');
		});

		it('does not publish a diff when same user re-joins with identical data', async () => {
			const ws1 = mockWs({ id: '1', name: 'Alice' });
			await presence.join(ws1, 'room', platform);
			presence.flushDiffs();
			platform.reset();

			const ws2 = mockWs({ id: '1', name: 'Alice' });
			await presence.join(ws2, 'room', platform);
			presence.flushDiffs();

			expect(diffsOf(platform)).toHaveLength(0);
		});
	});

	describe('multi-tab dedup', () => {
		it('two connections, same key, broadcast one join then collapse on second', async () => {
			const wsA = mockWs({ id: '1', name: 'Alice' });
			const wsB = mockWs({ id: '1', name: 'Alice' });

			await presence.join(wsA, 'room', platform);
			presence.flushDiffs();
			platform.reset();

			await presence.join(wsB, 'room', platform);
			presence.flushDiffs();

			expect(diffsOf(platform)).toHaveLength(0);
			expect(await presence.count('room')).toBe(1);
		});

		it('closing one tab keeps user present, no leave diff fires', async () => {
			const wsA = mockWs({ id: '1', name: 'Alice' });
			const wsB = mockWs({ id: '1', name: 'Alice' });
			await presence.join(wsA, 'room', platform);
			await presence.join(wsB, 'room', platform);
			presence.flushDiffs();
			platform.reset();

			await presence.leave(wsA, platform, 'room');
			presence.flushDiffs();

			expect(diffsOf(platform)).toHaveLength(0);
			expect(await presence.count('room')).toBe(1);
		});

		it('closing last tab buffers a leave diff', async () => {
			const ws = mockWs({ id: '1', name: 'Alice' });
			await presence.join(ws, 'room', platform);
			presence.flushDiffs();
			platform.reset();

			await presence.leave(ws, platform, 'room');
			presence.flushDiffs();

			const diffs = diffsOf(platform);
			expect(diffs).toHaveLength(1);
			expect(diffs[0].data.leaves).toEqual({ '1': { id: '1', name: 'Alice' } });
			expect(diffs[0].data.joins).toEqual({});
		});
	});

	describe('leave (per-topic)', () => {
		it('removes user from only the specified topic and buffers one leave diff', async () => {
			const ws = mockWs({ id: '1', name: 'Alice' });
			await presence.join(ws, 'room-a', platform);
			await presence.join(ws, 'room-b', platform);
			presence.flushDiffs();
			platform.reset();

			await presence.leave(ws, platform, 'room-a');
			presence.flushDiffs();

			const diffs = diffsOf(platform);
			expect(diffs).toHaveLength(1);
			expect(diffs[0].topic).toBe('__presence:room-a');
			expect(diffs[0].data.leaves).toEqual({ '1': { id: '1', name: 'Alice' } });
		});

		it('unsubscribes the ws from the targeted topic only', async () => {
			const ws = mockWs({ id: '1', name: 'Alice' });
			await presence.join(ws, 'room-a', platform);
			await presence.join(ws, 'room-b', platform);

			await presence.leave(ws, platform, 'room-a');

			expect(ws.isSubscribed('__presence:room-a')).toBe(false);
			expect(ws.isSubscribed('__presence:room-b')).toBe(true);
		});

		it('is safe to call for a topic the ws never joined', async () => {
			const ws = mockWs({ id: '1', name: 'Alice' });
			await presence.join(ws, 'room-a', platform);
			await expect(presence.leave(ws, platform, 'unknown')).resolves.toBeUndefined();
		});
	});

	describe('leaveAll', () => {
		it('removes user from every joined topic and buffers a leave diff per topic', async () => {
			const ws = mockWs({ id: '1', name: 'Alice' });
			await presence.join(ws, 'room-a', platform);
			await presence.join(ws, 'room-b', platform);
			presence.flushDiffs();
			platform.reset();

			await presence.leave(ws, platform);
			presence.flushDiffs();

			const diffs = diffsOf(platform);
			expect(diffs.map((d) => d.topic).sort()).toEqual(['__presence:room-a', '__presence:room-b']);
			for (const d of diffs) {
				expect(d.data.leaves['1']).toEqual({ id: '1', name: 'Alice' });
			}
		});

		it('is safe to call for an unknown ws', async () => {
			const ws = mockWs({ id: '1', name: 'Alice' });
			await expect(presence.leave(ws, platform)).resolves.toBeUndefined();
		});
	});

	describe('sync (sync-only observer)', () => {
		it('sends state without joining', async () => {
			const member = mockWs({ id: '1', name: 'Alice' });
			await presence.join(member, 'room', platform);
			platform.reset();

			const observer = mockWs({ id: 'obs' });
			await presence.sync(observer, 'room', platform);

			const states = statesOf(platform);
			expect(states).toHaveLength(1);
			expect(states[0].ws).toBe(observer);
			expect(states[0].data).toEqual({ '1': { id: '1', name: 'Alice' } });

			// Sync did not add the observer to presence
			expect(await presence.count('room')).toBe(1);
		});

		it('coalesces overlapping roster reads and isolates nested data for each observer', async () => {
			await presence.join(mockWs({ id: 'alice', name: { display: 'Alice' } }), 'room', platform);
			platform.reset();
			const stored = await client.redis.hget(client.key('presence:topic:{room}'), 'alice');
			const read = vi.spyOn(client.redis, 'hgetall');
			const parse = vi.spyOn(JSON, 'parse');
			try {
				await Promise.all([
					presence.sync(mockWs({ id: 'first' }), 'room', platform),
					presence.sync(mockWs({ id: 'second' }), 'room', platform)
				]);
				expect(parse.mock.calls.filter(([raw]) => raw === stored)).toHaveLength(1);
			} finally { parse.mockRestore(); }
			expect(read).toHaveBeenCalledTimes(1);
			const [first, second] = statesOf(platform);
			first.data.alice.name.display = 'changed';
			expect(second.data.alice.name.display).toBe('Alice');
		});

		it.each(['local', 'peer'])('starts a new roster read after a %s erasure', async origin => {
			const eraser = origin === 'local' ? presence : createPresence(client);
			const held = Promise.withResolvers(), release = Promise.withResolvers();
			try {
				await presence.join(mockWs({ id: 'alice' }), 'room', platform);
				const get = client.redis.hgetall.bind(client.redis);
				vi.spyOn(client.redis, 'hgetall').mockImplementationOnce(async key => {
					const rows = await get(key);
					held.resolve();
					await release.promise;
					return rows;
				});
				const earlier = mockWs({ id: 'before' });
				const old = presence.sync(earlier, 'room', platform);
				await held.promise;
				expect(await eraser.purgeUser(null, 'alice')).toBe(1);
				const watcher = mockWs({ id: 'after' });
				const fresh = presence.sync(watcher, 'room', platform);
				await new Promise(resolve => setImmediate(resolve));
				release.resolve();
				await Promise.all([old, fresh]);
				expect(statesOf(platform).find(frame => frame.ws === earlier)?.data).toEqual({});
				expect(statesOf(platform).find(frame => frame.ws === watcher)?.data).toEqual({});
			} finally {
				release.resolve();
				if (eraser !== presence) eraser.destroy();
			}
		});

		it('sends empty snapshot for an unknown topic', async () => {
			const observer = mockWs({ id: 'obs' });
			await presence.sync(observer, 'empty-room', platform);
			expect(statesOf(platform)[0].data).toEqual({});
		});

		it('subscribes observer ws to the internal presence topic', async () => {
			const observer = mockWs({ id: 'obs' });
			await presence.sync(observer, 'room', platform);
			expect(observer.isSubscribed('__presence:room')).toBe(true);
		});
	});

	describe('tick coalescing', () => {
		it('a same-tick join+leave on the same key from another instance collapses to leaves only', async () => {
			// Trigger via cross-instance pubsub since two synchronous bufferDiff
			// calls must happen WITHIN one event-loop iteration to collapse.
			// An awaited local join+leave hops past the next timers phase
			// between them and flushes the buffer mid-stream.
			const local = mockWs({ id: 'local' });
			await presence.join(local, 'room', platform);
			presence.flushDiffs();
			platform.reset();

			const ch = client.key('presence:events:room');
			client.redis.publish(ch, JSON.stringify({
				instanceId: 'OTHER', topic: 'room', event: 'join',
				payload: { key: 'remote', data: { id: 'remote' } }
			}));
			client.redis.publish(ch, JSON.stringify({
				instanceId: 'OTHER', topic: 'room', event: 'leave',
				payload: { key: 'remote', data: { id: 'remote' } }
			}));
			await new Promise((r) => setTimeout(r, 30));

			const diffs = diffsOf(platform);
			expect(diffs).toHaveLength(1);
			expect(diffs[0].data.joins).toEqual({});
			expect(diffs[0].data.leaves).toEqual({ remote: { id: 'remote' } });
		});

		it('flushDiffs() called twice is a no-op on the second call', async () => {
			const ws = mockWs({ id: '1' });
			await presence.join(ws, 'room', platform);
			presence.flushDiffs();
			const before = platform.published.length;
			presence.flushDiffs();
			expect(platform.published.length).toBe(before);
		});

		it('flushDiffs() is safe to call when there is nothing buffered', () => {
			expect(() => presence.flushDiffs()).not.toThrow();
		});

		// Pins the structural property the 0.5.x queueMicrotask defer got wrong:
		// uWS dispatches each WS message as its own JS task and N-API drains
		// microtasks at the C++/JS boundary between tasks, so a microtask-
		// deferred flush fires BEFORE the next socket's handler runs and
		// cross-socket coalescing is impossible at the microtask level.
		// setTimeout(0) lands in libuv's timers phase, which fires only after
		// the poll phase has dispatched every ready socket message in the
		// current iteration - so joins arriving in separate JS tasks (the
		// production shape) still collapse into one diff. Mirrors the
		// cross-task-boundary regression test for cursor's always-tick.
		it('cross-task-boundary joins from peer instances coalesce into one diff per topic', async () => {
			vi.useFakeTimers();
			const local = createPresence(client, { key: 'id' });
			const seed = mockWs({ id: 'seed' });
			await local.join(seed, 'room', platform);
			vi.advanceTimersByTime(16);
			platform.reset();

			const ch = client.key('presence:events:room');
			const COUNT = 50;
			for (let i = 0; i < COUNT; i++) {
				client.redis.publish(ch, JSON.stringify({
					instanceId: 'OTHER', topic: 'room', event: 'join',
					payload: { key: 'peer-' + i, data: { id: 'peer-' + i } }
				}));
				await Promise.resolve();
			}
			vi.advanceTimersByTime(16);

			const diffs = diffsOf(platform).filter((d) => d.topic === '__presence:room');
			expect(diffs).toHaveLength(1);
			expect(Object.keys(diffs[0].data.joins)).toHaveLength(COUNT);
			expect(diffs[0].data.leaves).toEqual({});

			local.destroy();
			vi.useRealTimers();
		});
	});

	describe('list / count', () => {
		it('returns current users on a topic', async () => {
			const wsA = mockWs({ id: '1', name: 'Alice' });
			const wsB = mockWs({ id: '2', name: 'Bob' });
			await presence.join(wsA, 'room', platform);
			await presence.join(wsB, 'room', platform);

			const list = await presence.list('room');
			expect(list).toHaveLength(2);
			expect(list.map((u) => u.id).sort()).toEqual(['1', '2']);
			expect(await presence.count('room')).toBe(2);
		});

		it('count does not include an expired field the server has not reclaimed yet', async () => {
			await presence.join(mockWs({ id: '1', name: 'Alice' }), 'room', platform);
			const topicKey = client.key('presence:topic:{room}');
			await client.redis.hset(topicKey, 'ghost', JSON.stringify({ data: { id: 'ghost' }, ts: Date.now() }));
			await client.redis.hpexpire(topicKey, 50, 'FIELDS', 1, 'ghost');
			vi.useFakeTimers({ now: Date.now() + 1000, toFake: ['Date'] });
			// HLEN on a real server keeps counting a field whose TTL has passed
			// until the background expiry cycle removes it.
			client.redis.hlen = async () => 2;
			expect(await presence.count('room')).toBe(1);
			expect((await presence.list('room')).map((u) => u.id)).toEqual(['1']);
		});

		it('returns empty list / zero count for unknown topics', async () => {
			expect(await presence.list('nope')).toEqual([]);
			expect(await presence.count('nope')).toBe(0);
		});
	});

	describe('clear', () => {
		it('drops local + Redis state and unsubscribes ws connections', async () => {
			const ws = mockWs({ id: '1' });
			await presence.join(ws, 'room', platform);
			presence.flushDiffs();

			await presence.clear();

			expect(await presence.count('room')).toBe(0);
			expect(ws.isSubscribed('__presence:room')).toBe(false);
		});

		it('drains pending diffs as well', async () => {
			const ws = mockWs({ id: '1' });
			await presence.join(ws, 'room', platform);
			// pending diff still scheduled
			await presence.clear();
			presence.flushDiffs();
			// after clear, the next flush should not produce any new frames
			const diffsAfter = diffsOf(platform).length;
			presence.flushDiffs();
			expect(diffsOf(platform).length).toBe(diffsAfter);
		});

		it('allows re-joining after clear', async () => {
			const ws1 = mockWs({ id: '1' });
			await presence.join(ws1, 'room', platform);
			await presence.clear();
			platform.reset();

			const ws2 = mockWs({ id: '2' });
			await presence.join(ws2, 'room', platform);
			expect(statesOf(platform)).toHaveLength(1);
		});
	});

	describe('select input', () => {
		it('hands an explicit select the connection userData unchanged', async () => {
			// The in-memory plugin's contract: select sees what the upgrade hook
			// returned, and what it returns is what peers receive.
			let seen;
			const local = createPresence(client, {
				key: 'id',
				select: (ud) => { seen = ud; return { id: ud.id, ip: ud.remoteAddress }; }
			});
			const userData = { id: '1', remoteAddress: '203.0.113.10' };
			await local.join(mockWs(userData), 'room', platform);
			local.destroy();

			expect(seen).toBe(userData);
			expect(statesOf(platform)[0].data['1']).toEqual({ id: '1', ip: '203.0.113.10' });
		});
	});

	describe('default select is identity-only', () => {
		const privateUser = () => ({
			id: '1',
			name: 'Alice',
			medicalDiagnosis: 'private-diagnosis',
			rawHeaders: ['authorization', 'Bearer secret', 'cookie', 'sid=secret'],
			remoteAddress: '203.0.113.10',
			profile: { avatar: 'a.png', sessionToken: 'inner-secret' },
			primaryKey: 'ordinary-identifier'
		});

		it('copies only the key into the state, the diff, the relay, Redis and list()', async () => {
			const local = createPresence(client, { key: 'id' });
			const relayed = relayedEvents(client);
			await local.join(mockWs(privateUser()), 'room', platform);
			local.flushDiffs();
			const hash = client._hashes.get(client.key('presence:topic:{room}'));
			const listed = await local.list('room');
			local.destroy();

			expect(statesOf(platform)[0].data['1']).toEqual({ id: '1' });
			expect(diffsOf(platform)[0].data.joins['1']).toEqual({ id: '1' });
			expect(JSON.parse(hash.get('1')).data).toEqual({ id: '1' });
			expect(listed).toEqual([{ id: '1' }]);
			expect(relayed.map(({ event }) => event)).toEqual(['join']);
			const everything = JSON.stringify([platform.sent, platform.published, [...hash.values()], relayed]);
			for (const value of ['Alice', 'private-diagnosis', 'Bearer secret', 'sid=secret', '203.0.113.10', 'a.png', 'inner-secret', 'ordinary-identifier']) {
				expect(everything).not.toContain(value);
			}
		});

		it('uses a safe custom key and refuses a non-scalar identity value', async () => {
			const byUserKey = createPresence(client, { key: 'userKey' });
			await byUserKey.join(mockWs({ userKey: 42, name: 'Ada' }), 'room', platform);
			const listed = await byUserKey.list('room');
			byUserKey.destroy();
			expect(listed).toEqual([{ userKey: 42 }]);

			const local = createPresence(client, { key: 'id' });
			await local.join(mockWs({ id: { toJSON: () => 'secret-id' }, name: 'Alice' }), 'other', platform);
			const state = statesOf(platform).at(-1).data;
			local.destroy();
			const [onlyKey] = Object.keys(state);
			expect(onlyKey.startsWith('__conn:')).toBe(true);
			expect(state[onlyKey]).toEqual({});
			expect(JSON.stringify(state)).not.toContain('secret-id');
		});

		it('reads nothing but an own key field', async () => {
			const local = createPresence(client, { key: 'id' });
			const nameGetter = vi.fn(() => 'Alice');
			const userData = Object.create({ id: 'inherited' });
			Object.defineProperty(userData, 'name', { enumerable: true, get: nameGetter });
			await local.join(mockWs(userData), 'room', platform);
			const state = statesOf(platform)[0].data;
			local.destroy();

			const [onlyKey] = Object.keys(state);
			expect(onlyKey.startsWith('__conn:')).toBe(true);
			expect(state[onlyKey]).toEqual({});
			expect(nameGetter).not.toHaveBeenCalled();
		});

		it('joins with an empty entry when the key getter throws', async () => {
			const local = createPresence(client, { key: 'id' });
			const userData = {};
			Object.defineProperty(userData, 'id', { enumerable: true, get() { throw new Error('getter'); } });
			await local.join(mockWs(userData), 'room', platform);
			const state = statesOf(platform)[0].data;
			local.destroy();
			expect(Object.values(state)).toEqual([{}]);
		});
	});

	describe('an explicit select is used as-is', () => {
		it('publishes and stores exactly what it returns, nested fields included', async () => {
			const local = createPresence(client, {
				key: 'id',
				select: (ud) => ({ id: ud.id, authorName: ud.authorName, profile: ud.profile })
			});
			const profile = { displayName: 'A', sessionToken: 'shared-by-policy', __note: 'kept' };
			await local.join(mockWs({ id: '1', authorName: 'Ada', profile }), 'room', platform);
			const stored = JSON.parse(client._hashes.get(client.key('presence:topic:{room}')).get('1')).data;
			local.destroy();

			const expected = { id: '1', authorName: 'Ada', profile };
			expect(statesOf(platform)[0].data['1']).toEqual(expected);
			expect(stored).toEqual(expected);
		});

		it('drops a reserved top-level name, as the relay and the read-back do', async () => {
			const local = createPresence(client, {
				key: 'id',
				select: () => JSON.parse('{"id":"1","name":"Ada","__proto__":{"admin":true},"constructor":"forged","__internal":"x"}')
			});
			const relayed = relayedEvents(client);
			await local.join(mockWs({ id: '1' }), 'room', platform);
			local.flushDiffs();
			const stored = client._hashes.get(client.key('presence:topic:{room}')).get('1');
			const state = statesOf(platform)[0].data['1'];
			const joined = diffsOf(platform)[0].data.joins['1'];
			local.destroy();

			for (const entry of [state, joined, JSON.parse(stored).data]) {
				expect(Object.keys(entry)).toEqual(['id', 'name']);
				expect(entry.admin).toBeUndefined();
			}
			const relay = JSON.stringify(relayed);
			for (const name of ['__proto__', 'constructor', '__internal', 'forged']) {
				expect(stored).not.toContain(name);
				expect(relay).not.toContain(name);
			}
		});
	});

	describe('hooks', () => {
		it('exposes subscribe / unsubscribe / message / close', () => {
			expect(typeof presence.hooks.subscribe).toBe('function');
			expect(typeof presence.hooks.unsubscribe).toBe('function');
			expect(typeof presence.hooks.message).toBe('function');
			expect(typeof presence.hooks.close).toBe('function');
		});

		it('message routes {type:"presence-snapshot", topic} through tracker.sync', async () => {
			// Establish a presence entry so the snapshot has something to send.
			const member = mockWs({ id: '1' });
			await presence.join(member, 'room', platform);
			platform.reset();

			const observer = mockWs({ id: 'obs' });
			presence.hooks.message(observer, {
				data: { type: 'presence-snapshot', topic: 'room' },
				platform
			});
			await new Promise((r) => setTimeout(r, 5));

			// tracker.sync emits state via platform.send to the requesting ws.
			expect(statesOf(platform)).toHaveLength(1);
		});

		it('message ignores frames that are not presence-snapshot', () => {
			const observer = mockWs({ id: 'obs' });
			presence.hooks.message(observer, {
				data: { type: 'unrelated', payload: 'x' },
				platform
			});
			expect(platform.published).toHaveLength(0);
			expect(platform.sent).toHaveLength(0);
		});

		it('subscribe routes regular topics through join', async () => {
			const ws = mockWs({ id: '1' });
			await presence.hooks.subscribe(ws, 'room', { platform });
			expect(statesOf(platform)).toHaveLength(1);
			expect(await presence.count('room')).toBe(1);
		});

		it('subscribe routes __presence:* topics through sync', async () => {
			const member = mockWs({ id: '1' });
			await presence.join(member, 'room', platform);
			platform.reset();

			const observer = mockWs({ id: 'obs' });
			await presence.hooks.subscribe(observer, '__presence:room', { platform });

			expect(statesOf(platform)).toHaveLength(1);
			expect(await presence.count('room')).toBe(1); // observer not added
		});

		it('neither joins nor observes on an authorizationOnly check', async () => {
			const ws = mockWs({ id: '1' });
			const check = (topic) => presence.hooks.subscribe(ws, topic, { platform, authorizationOnly: true });
			expect(await check('room')).toBeUndefined();
			expect(await check('__presence:room')).toBeUndefined();
			platform.checkSubscribe = async () => 'PRIVATE';
			expect(await check('__presence:room')).toBe('PRIVATE');
			expect(ws.isSubscribed('__presence:room')).toBe(false);
			expect(statesOf(platform)).toHaveLength(0);
			expect(await presence.count('room')).toBe(0);
		});

		it.each(['__presence:room', 'room'])('cancels a pending snapshot when %s is unsubscribed', async (topic) => {
			const observer = mockWs({ id: 'observer' });
			const grant = Promise.withResolvers();
			platform.checkSubscribe = () => grant.promise;
			const pending = presence.hooks.subscribe(observer, '__presence:room', { platform });
			await presence.hooks.unsubscribe(observer, topic, { platform });
			grant.resolve(null);
			expect(await pending).toBe('FORBIDDEN');
			expect(observer.isSubscribed('__presence:room')).toBe(false);
			expect(statesOf(platform)).toHaveLength(0);
		});

		it('returns RATE_LIMITED and rolls back a refused observer at the subscription cap', async () => {
			const observer = mockWs({ id: 'observer' });
			const subscriptions = observer.getUserData()[WS_SUBSCRIPTIONS];
			for (let i = subscriptions.size; subscriptions.size < 65536; i++) subscriptions.add('cap:' + i);
			const subscribe = () => presence.hooks.subscribe(observer, '__presence:room', { platform });
			const channel = client.key('presence:events:room');
			const dups = [];
			const realDuplicate = client.redis.duplicate.bind(client.redis);
			client.redis.duplicate = (...args) => { const dup = realDuplicate(...args); dups.push(dup); return dup; };
			const subscribed = () => dups.flatMap((d) => [...d._subscribedChannels]).filter((c) => c === channel);
			try {
				expect(await subscribe()).toBe('RATE_LIMITED');
				expect(observer.isSubscribed('__presence:room')).toBe(false);
				expect(statesOf(platform)).toHaveLength(0);
				expect(subscribed()).toEqual([]);

				subscriptions.clear();
				expect(await subscribe()).toBeUndefined();
				expect(observer.isSubscribed('__presence:room')).toBe(true);
				expect(statesOf(platform)).toHaveLength(1);
				expect(subscribed()).toEqual([channel]);

				// Unsubscribing the single admitted observer must drop the Redis channel:
				// a leaked observer count from the refused attempt would keep it subscribed.
				await presence.hooks.unsubscribe(observer, '__presence:room', { platform });
				expect(subscribed()).toEqual([]);
			} finally {
				client.redis.duplicate = realDuplicate;
			}
		});

		it('matches the adapter when a participant join is refused at the subscription cap and records reason="rate_limited"', async () => {
			const metrics = createMetrics();
			const local = createPresence(client, { key: 'id', metrics });
			const memory = createMemoryPresence({ key: 'id' });
			const memPlatform = mockPlatform();
			const wsRedis = mockWs({ id: '1' });
			const wsMem = mockWs({ id: '1' });
			try {
				const subsRedis = wsRedis.getUserData()[WS_SUBSCRIPTIONS];
				const subsMem = wsMem.getUserData()[WS_SUBSCRIPTIONS];
				for (let i = 0; subsRedis.size < 65536; i++) {
					subsRedis.add('cap:' + i);
					subsMem.add('cap:' + i);
				}

				await expect(local.join(wsRedis, 'room', platform)).resolves.toBeUndefined();
				expect(() => memory.join(wsMem, 'room', memPlatform)).not.toThrow();
				local.flushDiffs();
				expect(wsRedis.isSubscribed('__presence:room')).toBe(false);
				expect(wsMem.isSubscribed('__presence:room')).toBe(false);
				expect(await local.count('room')).toBe(0);
				expect(memory.count('room')).toBe(0);
				expect(statesOf(platform)).toHaveLength(0);
				expect(statesOf(memPlatform)).toHaveLength(0);
				expect(diffsOf(platform)).toHaveLength(0);

				const out = await metrics.serialize();
				expect(out).toMatch(/presence_joins_aborted_total\{reason="rate_limited",topic="all"\}\s+1/);
				expect(out).not.toMatch(/reason="ws_closed"/);

				subsRedis.delete('cap:0');
				subsMem.delete('cap:0');
				await expect(local.join(wsRedis, 'room', platform)).resolves.toBeUndefined();
				memory.join(wsMem, 'room', memPlatform);
				expect(wsRedis.isSubscribed('__presence:room')).toBe(true);
				expect(wsMem.isSubscribed('__presence:room')).toBe(true);
				expect(await local.count('room')).toBe(1);
				expect(memory.count('room')).toBe(1);
			} finally {
				local.destroy();
				memory.clear?.();
			}
		});

		it('rolls back and resolves with reason="rate_limited" when the subscription cap is reached during join()', async () => {
			const metrics = createMetrics();
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 1 });
			breaker.failure(new Error('down'));
			await new Promise((r) => setTimeout(r, 5));
			expect(breaker.state).toBe('probing');

			const local = createPresence(client, { key: 'id', metrics, breaker });
			const ws = mockWs({ id: '1' });
			const subs = ws.getUserData()[WS_SUBSCRIPTIONS];
			for (let i = 0; subs.size < 65535; i++) subs.add('cap:' + i);

			const originalHgetall = client.redis.hgetall.bind(client.redis);
			let filled = false;
			client.redis.hgetall = async (...args) => {
				const res = await originalHgetall(...args);
				if (!filled) {
					filled = true;
					subs.add('cap:last');
				}
				return res;
			};

			try {
				await expect(local.join(ws, 'room', platform)).resolves.toBeUndefined();
				// Probe lease was returned without counting a Redis failure.
				expect(breaker.state).toBe('probing');
				local.flushDiffs();
				expect(filled).toBe(true);
				expect(ws.isSubscribed('__presence:room')).toBe(false);
				expect(await local.count('room')).toBe(0);
				expect(statesOf(platform)).toHaveLength(0);
				expect(diffsOf(platform)).toHaveLength(0);

				const out = await metrics.serialize();
				expect(out).toMatch(/presence_joins_aborted_total\{reason="rate_limited",topic="all"\}\s+1/);
				expect(out).not.toMatch(/reason="ws_closed"/);
			} finally {
				client.redis.hgetall = originalHgetall;
				local.destroy();
			}
		});

		it('matches the adapter when a subscription is refused on an open socket', async () => {
			const metrics = createMetrics();
			const local = createPresence(client, { key: 'id', metrics });
			const memory = createMemoryPresence({ key: 'id' });
			const memPlatform = mockPlatform();
			const wsRedis = mockWs({ id: 'alice' }), wsMem = mockWs({ id: 'alice' });
			const topic = 'a'.repeat(257);
			// The transport can refuse a topic while the WebSocket remains open.
			wsRedis.subscribe = wsMem.subscribe = () => { throw new TypeError('Invalid WebSocket subscription topic'); };
			try {
				await expect(local.join(wsRedis, topic, platform)).resolves.toBeUndefined();
				expect(() => memory.join(wsMem, topic, memPlatform)).not.toThrow();
				expect(await local.count(topic)).toBe(0);
				expect(memory.count(topic)).toBe(0);
				expect(() => wsRedis.getBufferedAmount()).not.toThrow();
				expect(statesOf(platform)).toHaveLength(0);
				expect(metrics.serialize()).toContain('presence_joins_aborted_total{reason="subscription_refused",topic="all"} 1');
			} finally {
				local.destroy();
				memory.clear();
			}
		});

		it('allows a capped observer that already holds __presence:topic to join as a participant', async () => {
			const local = createPresence(client, { key: 'id' });
			const ws = mockWs({ id: '1' });
			try {
				await local.sync(ws, 'room', platform);
				const subs = ws.getUserData()[WS_SUBSCRIPTIONS];
				for (let i = 0; subs.size < 65536; i++) subs.add('cap:' + i);

				await expect(local.join(ws, 'room', platform)).resolves.toBeUndefined();
				expect(await local.count('room')).toBe(1);
			} finally {
				local.destroy();
			}
		});

		it('close routes through leaveAll', async () => {
			const ws = mockWs({ id: '1' });
			await presence.join(ws, 'room', platform);
			presence.flushDiffs();
			platform.reset();

			await presence.hooks.close(ws, { platform });
			presence.flushDiffs();

			expect(diffsOf(platform)[0].data.leaves['1']).toBeDefined();
		});
	});

	describe('cross-instance routing', () => {
		it('routes inbound join from another instance through the diff buffer', async () => {
			// Set up subscriber by joining a ws on this instance
			const local = mockWs({ id: 'local' });
			await presence.join(local, 'room', platform);
			presence.flushDiffs();
			platform.reset();

			// Simulate cross-instance join arriving on the pubsub channel
			const ch = client.key('presence:events:room');
			client.redis.publish(ch, JSON.stringify({
				instanceId: 'OTHER',
				topic: 'room',
				event: 'join',
				payload: { key: 'remote', data: { id: 'remote', name: 'Remote' } }
			}));
			await new Promise((r) => setTimeout(r, 5));
			presence.flushDiffs();

			const diffs = diffsOf(platform);
			expect(diffs).toHaveLength(1);
			expect(diffs[0].data.joins).toEqual({ remote: { id: 'remote', name: 'Remote' } });
			expect(diffs[0].options).toEqual({ relay: false, compress: true, seq: false });
		});

		it('routes inbound leave from another instance through the diff buffer', async () => {
			const local = mockWs({ id: 'local' });
			await presence.join(local, 'room', platform);
			presence.flushDiffs();
			platform.reset();

			const ch = client.key('presence:events:room');
			client.redis.publish(ch, JSON.stringify({
				instanceId: 'OTHER',
				topic: 'room',
				event: 'leave',
				payload: { key: 'remote', data: { id: 'remote' } }
			}));
			await new Promise((r) => setTimeout(r, 5));
			presence.flushDiffs();

			const diffs = diffsOf(platform);
			expect(diffs).toHaveLength(1);
			expect(diffs[0].data.leaves).toEqual({ remote: { id: 'remote' } });
		});

		it('routes inbound updated as a join op (latest data wins)', async () => {
			const local = mockWs({ id: 'local' });
			await presence.join(local, 'room', platform);
			presence.flushDiffs();
			platform.reset();

			const ch = client.key('presence:events:room');
			client.redis.publish(ch, JSON.stringify({
				instanceId: 'OTHER',
				topic: 'room',
				event: 'updated',
				payload: { key: 'remote', data: { id: 'remote', name: 'New' } }
			}));
			await new Promise((r) => setTimeout(r, 5));
			presence.flushDiffs();

			const diffs = diffsOf(platform);
			expect(diffs).toHaveLength(1);
			expect(diffs[0].data.joins).toEqual({ remote: { id: 'remote', name: 'New' } });
		});

		it('drops envelopes from this instance (echo suppression)', async () => {
			const local = mockWs({ id: 'local' });
			await presence.join(local, 'room', platform);
			presence.flushDiffs();
			platform.reset();

			// We don't know our own instanceId from outside, but we can confirm
			// that an inbound envelope WITHOUT instanceId === ours produces a
			// diff (proving the suppression branch only blocks self-publishes).
			const ch = client.key('presence:events:room');
			client.redis.publish(ch, JSON.stringify({
				instanceId: 'OTHER',
				topic: 'room',
				event: 'join',
				payload: { key: 'remote', data: { id: 'remote' } }
			}));
			await new Promise((r) => setTimeout(r, 5));
			presence.flushDiffs();
			expect(diffsOf(platform).length).toBeGreaterThan(0);
		});
	});

	describe('metrics', () => {
		it('exposes a synchronous snapshot via metrics()', async () => {
			const ws = mockWs({ id: '1' });
			await presence.join(ws, 'room', platform);
			const snap = presence.metrics();
			expect(snap.totalOnline).toBe(1);
			expect(typeof snap.heartbeatLatencyMs).toBe('number');
			expect(typeof snap.staleCleanedTotal).toBe('number');
		});

		it('emits presence_diff_frames_total per flushed topic', async () => {
			const metrics = createMetrics();
			const local = createPresence(client, { key: 'id', metrics });
			const ws1 = mockWs({ id: '1' });
			await local.join(ws1, 'room-a', platform);
			await local.join(ws1, 'room-b', platform);
			local.flushDiffs();

			const out = await metrics.serialize();
			expect(out).toMatch(/presence_diff_frames_total\{topic="all"\}\s+2/);
			local.destroy();
		});

		it('emits presence_diff_coalesced_total when a buffered key is overwritten in the same tick', async () => {
			const metrics = createMetrics();
			const local = createPresence(client, { key: 'id', metrics });
			const seedWs = mockWs({ id: 'seed' });
			await local.join(seedWs, 'room', platform);
			local.flushDiffs();

			// Two pubsub messages dispatched synchronously by the mock; both
			// bufferDiff calls land in one event-loop iteration before the
			// setTimeout(0) flush fires.
			const ch = client.key('presence:events:room');
			client.redis.publish(ch, JSON.stringify({
				instanceId: 'OTHER', topic: 'room', event: 'join',
				payload: { key: 'remote', data: { id: 'remote', a: 1 } }
			}));
			client.redis.publish(ch, JSON.stringify({
				instanceId: 'OTHER', topic: 'room', event: 'leave',
				payload: { key: 'remote', data: { id: 'remote' } }
			}));
			await new Promise((r) => setTimeout(r, 10));

			const out = await metrics.serialize();
			expect(out).toMatch(/presence_diff_coalesced_total\{topic="all"\}\s+1/);
			local.destroy();
		});

		it('keeps presence_joins_total / presence_leaves_total counting underlying events', async () => {
			const metrics = createMetrics();
			const local = createPresence(client, { key: 'id', metrics });
			const ws = mockWs({ id: '1' });
			await local.join(ws, 'room', platform);
			await local.leave(ws, platform, 'room');

			const out = await metrics.serialize();
			expect(out).toMatch(/presence_joins_total\{topic="all"\}\s+1/);
			expect(out).toMatch(/presence_leaves_total\{topic="all"\}\s+1/);
			local.destroy();
		});
	});

	describe('breaker integration', () => {
		it('skips Redis writes when the breaker is broken on join', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
			breaker.failure(new Error('down'));
			expect(breaker.isHealthy).toBe(false);

			const local = createPresence(client, { key: 'id', breaker });
			const ws = mockWs({ id: '1' });
			await expect(local.join(ws, 'room', platform)).rejects.toBeInstanceOf(CircuitBrokenError);
			local.destroy();
		});

		it('list / count surface CircuitBrokenError when the breaker is broken', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
			breaker.failure(new Error('down'));

			const local = createPresence(client, { key: 'id', breaker });
			await expect(local.list('room')).rejects.toBeInstanceOf(CircuitBrokenError);
			await expect(local.count('room')).rejects.toBeInstanceOf(CircuitBrokenError);
			local.destroy();
		});
	});

	describe('keyspace notifications', () => {
		const flush = () => new Promise((r) => setTimeout(r, 10));

		it('emits empty state when a topic hash is removed (its last field expired)', async () => {
			const local = createPresence(client, { key: 'id', keyspaceNotifications: true });
			const ws = mockWs({ id: '1' });
			await local.join(ws, 'room', platform);
			platform.reset();

			// Mock-redis publish() doesn't dispatch pmessage; reach into the
			// subscriber's listener registry and invoke directly.
			const subscriberHandler = client._pubsubHandlers[client._pubsubHandlers.length - 1];
			const pmessageListener = subscriberHandler.listeners.get('pmessage');
			expect(typeof pmessageListener).toBe('function');

			// Storage layout: the per-topic hash key is `presence:topic:{topic}`.
			// The server removes it when its last field's TTL lapses, firing a
			// `del` keyevent. Mirror that removal, then deliver the event.
			const topicKey = client.key('presence:topic:{room}');
			await client.redis.del(topicKey);
			pmessageListener('__keyevent@*__:del', '__keyevent@0__:del', topicKey);
			await flush(); // the handler re-checks existence (async) before emitting

			const empties = platform.published.filter(
				(p) => p.event === 'state' && p.topic === '__presence:room'
			);
			expect(empties.length).toBeGreaterThan(0);
			expect(empties[0].data).toEqual({});
			expect(empties[0].options).toEqual({ relay: false, compress: true, seq: false });
			local.destroy();
		});

		it('does NOT emit when the deleted key still exists (a join raced the delete)', async () => {
			const local = createPresence(client, { key: 'id', keyspaceNotifications: true });
			const ws = mockWs({ id: '1' });
			await local.join(ws, 'room', platform);
			platform.reset();

			const subscriberHandler = client._pubsubHandlers[client._pubsubHandlers.length - 1];
			const pmessageListener = subscriberHandler.listeners.get('pmessage');

			// Deliver a `del` for the topic key WITHOUT removing it - a fresh join
			// re-created it before the event was processed. The existence re-check
			// finds the key present, so no (wrong) empty snapshot is emitted.
			const topicKey = client.key('presence:topic:{room}');
			pmessageListener('__keyevent@*__:del', '__keyevent@0__:del', topicKey);
			await flush();

			const empties = platform.published.filter(
				(p) => p.event === 'state' && p.topic === '__presence:room'
			);
			expect(empties.length).toBe(0);
			local.destroy();
		});
	});

	describe('heartbeat (event name unchanged)', () => {
		it('publishes heartbeat with {userKey: data} map on the timer tick', async () => {
			vi.useFakeTimers();
			const local = createPresence(client, { key: 'id', heartbeat: 50 });
			const ws = mockWs({ id: '1' });
			await local.join(ws, 'room', platform);
			platform.reset();

			vi.advanceTimersByTime(60);
			await Promise.resolve();
			vi.useRealTimers();
			await new Promise((r) => setTimeout(r, 5));

			const beats = heartbeatsOf(platform).filter((h) => h.topic === '__presence:room');
			expect(beats.length).toBeGreaterThan(0);
			// Wire shape carries `{userKey: data}` (the user object derived from
			// `select()`) so a client whose entry aged out between heartbeats can
			// re-add it from the heartbeat alone. Pre-change this was a
			// key-only array `['1']`; the heartbeat could only refresh
			// existing client entries, not recover swept ones.
			expect(beats[0].data).toEqual({ '1': { id: '1' } });
			local.destroy();
		});

		it('does not publish heartbeat for topics with no active users', async () => {
			vi.useFakeTimers();
			const local = createPresence(client, { key: 'id', heartbeat: 50 });
			const ws = mockWs({ id: '1' });
			await local.join(ws, 'room', platform);
			await local.leave(ws, platform);
			platform.reset();

			vi.advanceTimersByTime(60);
			await Promise.resolve();
			vi.useRealTimers();
			await new Promise((r) => setTimeout(r, 5));

			expect(heartbeatsOf(platform)).toHaveLength(0);
			local.destroy();
		});
	});

	describe('multiple topics', () => {
		it('tracks topics independently', async () => {
			const ws = mockWs({ id: '1' });
			await presence.join(ws, 'room-a', platform);
			await presence.join(ws, 'room-b', platform);
			expect(await presence.count('room-a')).toBe(1);
			expect(await presence.count('room-b')).toBe(1);
		});

		it('per-topic leave allows subsequent leave-all', async () => {
			const ws = mockWs({ id: '1' });
			await presence.join(ws, 'room-a', platform);
			await presence.join(ws, 'room-b', platform);
			await presence.leave(ws, platform, 'room-a');
			await expect(presence.leave(ws, platform)).resolves.toBeUndefined();
			expect(await presence.count('room-a')).toBe(0);
			expect(await presence.count('room-b')).toBe(0);
		});

		it('per-topic leave respects multi-tab dedup', async () => {
			const wsA = mockWs({ id: '1' });
			const wsB = mockWs({ id: '1' });
			await presence.join(wsA, 'room', platform);
			await presence.join(wsB, 'room', platform);
			presence.flushDiffs();
			platform.reset();

			await presence.leave(wsA, platform, 'room');
			presence.flushDiffs();
			expect(diffsOf(platform)).toHaveLength(0);
			expect(await presence.count('room')).toBe(1);
		});

		it('leaves a sync observer from a specific topic only', async () => {
			const observer = mockWs({ id: 'obs' });
			await presence.sync(observer, 'room-a', platform);
			await presence.sync(observer, 'room-b', platform);

			await presence.leave(observer, platform, 'room-a');
			expect(observer.isSubscribed('__presence:room-a')).toBe(false);
			expect(observer.isSubscribed('__presence:room-b')).toBe(true);
		});

		it('keeps a sync-observer subscribed when a co-resident participant leaves (dual-role)', async () => {
			// One socket is BOTH a participant (join) and a
			// sync-observer (presence-snapshot) of the same topic. Leaving the
			// participant role must NOT evict the observer's subscription, or the
			// observer's roster freezes with the departed user still shown.
			const dual = mockWs({ id: 'dual' });
			await presence.join(dual, 'board', platform);
			platform.reset();
			presence.hooks.message(dual, { data: { type: 'presence-snapshot', topic: 'board' }, platform });
			await vi.waitFor(() => expect(statesOf(platform)).toHaveLength(1));
			expect(dual.isSubscribed('__presence:board')).toBe(true);

			await presence.leave(dual, platform, 'board');

			// Observer role intact -> still subscribed -> still receives diffs.
			expect(dual.isSubscribed('__presence:board')).toBe(true);
			expect(await presence.count('board')).toBe(0); // participant role is gone
		});

		it('denies a presence-snapshot for a topic the client cannot subscribe to (authz, no roster leak)', async () => {
			const attacker = mockWs({ id: 'a' });
			const denyPlatform = { ...platform, checkSubscribe: async (_ws, t) => (t === 'board' ? 'FORBIDDEN' : null) };
			await presence.sync(attacker, 'board', denyPlatform);
			expect(attacker.isSubscribed('__presence:board')).toBe(false); // not subscribed

			// An authorized topic still works.
			await presence.sync(attacker, 'lobby', denyPlatform);
			expect(attacker.isSubscribed('__presence:lobby')).toBe(true);
		});
	});

	describe('binary wire codec (presence.protocol:1)', () => {
		// The default mock has no publishWire/sendWire, so the rest of the suite
		// exercises the JSON fallback (byte-identical wire). This block uses a
		// platform that DOES support the binary path and asserts the plugin routes
		// through it with the presence codec. Byte parity of encode/decode is the
		// adapter codec's own test (presence-codec.test.js); here we pin the wiring.
		function wirePlatform() {
			const p = mockPlatform();
			p.publishedWire = [];
			p.sentWire = [];
			p.publishWire = (topic, event, data, wire, options) => {
				p.publishedWire.push({ topic, event, data, wire, options });
				return true;
			};
			p.sendWire = (ws, topic, event, data, wire, options) => {
				p.sentWire.push({ ws, topic, event, data, wire, options });
				return 1;
			};
			return p;
		}

		it('state snapshot routes through sendWire with the presence codec (compress:true)', async () => {
			const wp = wirePlatform();
			const ws = mockWs({ id: '1', name: 'Alice' });
			await presence.join(ws, 'room', wp);

			expect(wp.sent.filter((s) => s.event === 'state')).toHaveLength(0); // not the JSON path
			const states = wp.sentWire.filter((s) => s.event === 'state');
			expect(states).toHaveLength(1);
			expect(states[0].wire.capability).toBe('presence.protocol:1');
			expect(states[0].wire.schemaVersion).toBe(1);
			expect(states[0].options).toEqual({ compress: true });
			// The codec encodes this data to bytes (functional sanity check).
			expect(states[0].wire.encode('state', states[0].data)).toBeInstanceOf(Uint8Array);
		});

		it('encodes only the default identity into the binary state frame', async () => {
			const local = createPresence(client, { key: 'id', heartbeat: 60000, ttlSeconds: 180 });
			const wp = wirePlatform();
			await local.join(mockWs({
				id: '1',
				name: 'Alice',
				email: 'alice@example.test',
				profile: { avatarUrl: '/a.png', remoteAddress: '10.0.0.4' }
			}), 'room', wp);

			const state = wp.sentWire.find((entry) => entry.event === 'state');
			local.destroy();
			expect(state.data['1']).toEqual({ id: '1' });
			const bytes = Buffer.from(state.wire.encode('state', state.data)).toString('latin1');
			expect(bytes).not.toContain('alice@example.test');
			expect(bytes).not.toContain('10.0.0.4');
		});

		it('diff broadcast routes through publishWire with the presence codec (relay:false, compress:true)', async () => {
			const wp = wirePlatform();
			await presence.join(mockWs({ id: '1', name: 'Alice' }), 'room', wp);
			await presence.join(mockWs({ id: '2', name: 'Bob' }), 'room', wp);
			presence.flushDiffs();

			const diffs = wp.publishedWire.filter((p) => p.event === 'diff');
			expect(diffs.length).toBeGreaterThan(0);
			expect(diffs[0].wire.capability).toBe('presence.protocol:1');
			expect(diffs[0].options).toEqual({ relay: false, compress: true, seq: false });
			expect(wp.published.filter((p) => p.event === 'diff')).toHaveLength(0); // not JSON
		});

		it('binary: false forces the JSON path (no wire codec)', async () => {
			const c = createPresence(client, { key: 'id', binary: false });
			const wp = wirePlatform();
			await c.join(mockWs({ id: '1' }), 'room', wp);

			expect(wp.sentWire).toHaveLength(0);
			expect(wp.sent.filter((s) => s.event === 'state')).toHaveLength(1);
			c.destroy();
		});
	});

	describe('WebSocket compression policy (presence frames opt into compression)', () => {
		// Presence frames are low-frequency (diffs coalesce per tick, heartbeat is
		// periodic, state is on-attach), so the plugin opts INTO permessage-deflate
		// with { compress: true } - the deliberate counterpart to the cursor
		// plugin's compress:false. Mirrors the bundled in-memory presence plugin.
		// (diff and state-cleanup compress:true are pinned by the diff/empties
		// assertions above; this block covers the state-send and heartbeat sites.)

		it('state snapshot send carries compress:true', async () => {
			const ws = mockWs({ id: '1', name: 'Alice' });
			await presence.join(ws, 'room', platform);

			const state = statesOf(platform)[0];
			expect(state).toBeDefined();
			expect(state.options).toEqual({ compress: true });
		});

		it('heartbeat carries compress:true', async () => {
			vi.useFakeTimers();
			const local = createPresence(client, { key: 'id', heartbeat: 50 });
			const ws = mockWs({ id: '1' });
			await local.join(ws, 'room', platform);
			platform.reset();

			vi.advanceTimersByTime(60);
			await Promise.resolve();
			vi.useRealTimers();
			await new Promise((r) => setTimeout(r, 5));

			const beat = heartbeatsOf(platform).find((h) => h.topic === '__presence:room');
			expect(beat).toBeDefined();
			expect(beat.options).toEqual({ compress: true, seq: false, relay: false });
			local.destroy();
		});
	});

	describe('sync observer cleanup', () => {
		it('leave() unsubscribes the observer from all sync topics', async () => {
			const observer = mockWs({ id: 'obs' });
			await presence.sync(observer, 'room-a', platform);
			await presence.sync(observer, 'room-b', platform);

			await presence.leave(observer, platform);
			expect(observer.isSubscribed('__presence:room-a')).toBe(false);
			expect(observer.isSubscribed('__presence:room-b')).toBe(false);
		});

		it('does not unsubscribe the Redis channel when joined users remain', async () => {
			const member = mockWs({ id: 'member' });
			const observer = mockWs({ id: 'obs' });
			await presence.join(member, 'room', platform);
			await presence.sync(observer, 'room', platform);

			await presence.leave(observer, platform, 'room');

			// Cross-instance event must still reach the surviving member.
			const ch = client.key('presence:events:room');
			platform.reset();
			client.redis.publish(ch, JSON.stringify({
				instanceId: 'OTHER', topic: 'room', event: 'join',
				payload: { key: 'remote', data: { id: 'remote' } }
			}));
			presence.flushDiffs();
			expect(diffsOf(platform).length).toBeGreaterThan(0);
		});
	});

	describe('clear', () => {
		it('unsubscribes joined ws connections from presence topics', async () => {
			const ws = mockWs({ id: '1' });
			await presence.join(ws, 'room', platform);
			await presence.clear();
			expect(ws.isSubscribed('__presence:room')).toBe(false);
		});

		it('unsubscribes sync observers from presence topics', async () => {
			const observer = mockWs({ id: 'obs' });
			await presence.sync(observer, 'room', platform);
			await presence.clear();
			expect(observer.isSubscribed('__presence:room')).toBe(false);
		});

		it('stops forwarding remote events to the local platform after clear', async () => {
			const ws = mockWs({ id: '1' });
			await presence.join(ws, 'room', platform);
			await presence.clear();
			platform.reset();

			const ch = client.key('presence:events:room');
			client.redis.publish(ch, JSON.stringify({
				instanceId: 'OTHER', topic: 'room', event: 'join',
				payload: { key: 'remote', data: { id: 'remote' } }
			}));
			await new Promise((r) => setTimeout(r, 10));
			presence.flushDiffs();

			expect(diffsOf(platform)).toHaveLength(0);
		});
	});

	describe('no key field in data', () => {
		it('generates a unique connection id when the key field is missing', async () => {
			const local = createPresence(client, { key: 'id' });
			const wsA = mockWs({ name: 'Alice' });
			const wsB = mockWs({ name: 'Bob' });
			await local.join(wsA, 'room', platform);
			await local.join(wsB, 'room', platform);

			expect(await local.count('room')).toBe(2);
			local.destroy();
		});
	});

	describe('default select edge cases', () => {
		it('joins circular userData with the identity alone', async () => {
			const local = createPresence(client, { key: 'id' });
			const data = { id: '1', name: 'Alice' };
			data.self = data;
			await local.join(mockWs(data), 'room', platform);
			const state = statesOf(platform)[0].data;
			local.destroy();
			expect(state['1']).toEqual({ id: '1' });
		});
	});

	describe('key resolution from projected data', () => {
		it('refuses an explicit select that returns a primitive, storing nothing', async () => {
			// Neither the primitive nor the private key behind select may reach
			// the roster hash: the join throws before anything is staged.
			const local = createPresence(client, { key: 'id', select: () => 'public-label' });
			const ws = mockWs({ id: 'private-id' });
			await expect(local.join(ws, 'room', platform)).rejects.toThrow(TypeError);

			const hash = client._hashes.get(client.key('presence:topic:{room}'));
			local.destroy();
			expect(hash ? [...hash.keys()] : []).toEqual([]);
		});

		it('does not leak a key that select omitted through roster property names', async () => {
			// A presence key is itself broadcast and persisted as a roster/hash
			// property. If select omits it, each connection must fall back rather
			// than recovering the private value from raw userData behind select.
			const local = createPresence(client, {
				key: 'id',
				select: (ud) => ({ name: ud.name })
			});
			const wsA = mockWs({ id: '1', name: 'Alice' });
			const wsB = mockWs({ id: '1', name: 'Alice' });
			await local.join(wsA, 'room', platform);
			await local.join(wsB, 'room', platform);

			expect(await local.count('room')).toBe(2);
			expect(
				[...client._hashes.get(client.key('presence:topic:{room}')).keys()]
			).toEqual([expect.stringMatching(/^__conn:[a-f0-9]{16}:1$/), expect.stringMatching(/^__conn:[a-f0-9]{16}:2$/)]);
			local.destroy();
		});

		it('encodes an injected byte-array scope as hexadecimal', async () => {
			setRuntimeEnv({ rng: { bytes: size => new Uint8Array(size).fill(0xa5) } });
			let tracker;
			try {
				tracker = createPresence(client, {});
			} finally {
				resetRuntimeEnv();
			}
			try {
				await tracker.join(mockWs({}), 'room', platform);
				const keys = [...client._hashes.get(client.key('presence:topic:{room}')).keys()];
				expect(keys).toEqual(['__conn:' + 'a5'.repeat(8) + ':1']);
			} finally {
				tracker.destroy();
			}
		});

		it('keeps anonymous and __conn:-prefixed selected keys distinct and deduplicates escaped tabs', async () => {
			const tracker = createPresence(client, {});
			const anon = mockWs({});
			const named = mockWs({ id: '__conn:1' });
			const otherTab = mockWs({ id: '__conn:1' });
			const nested = mockWs({ id: '__conn:user:__conn:1' });
			try {
				await tracker.join(anon, 'room', platform);
				const anonKey = [...client._hashes.get(client.key('presence:topic:{room}')).keys()][0];
				expect(anonKey).toMatch(/^__conn:[a-f0-9]{16}:1$/);
				const spoof = mockWs({ id: anonKey });
				for (const ws of [named, otherTab, nested, spoof]) await tracker.join(ws, 'room', platform);
				const roster = platform.sent.at(-1).data;
				expect(roster[anonKey]).toEqual({});
				expect(roster['__conn:user:__conn:1']).toEqual({ id: '__conn:1' });
				expect(roster['__conn:user:__conn:user:__conn:1']).toEqual({ id: '__conn:user:__conn:1' });
				expect(roster['__conn:user:' + anonKey]).toEqual({ id: anonKey });
				expect(await tracker.count('room')).toBe(4);
				await tracker.leave(named, platform, 'room');
				expect(await tracker.count('room')).toBe(4);
				await tracker.leave(otherTab, platform, 'room');
				expect(await tracker.count('room')).toBe(3);
				await tracker.leave(anon, platform, 'room');
				expect(await tracker.count('room')).toBe(2);
				expect(client._hashes.get(client.key('presence:topic:{room}')).has(anonKey)).toBe(false);
				expect(client._hashes.get(client.key('presence:topic:{room}')).has('__conn:user:' + anonKey)).toBe(true);
				expect(await tracker.purgeUser(null, anonKey)).toBe(1);
				expect(client._hashes.get(client.key('presence:topic:{room}')).has('__conn:user:' + anonKey)).toBe(false);
				expect(await tracker.purgeUser(null, '__conn:user:__conn:1')).toBe(1);
				expect(await tracker.count('room')).toBe(0);
			} finally {
				tracker.destroy();
			}
		});

		it('keeps anonymous memberships distinct across factories sharing one store', async () => {
			const first = createPresence(client, {});
			const second = createPresence(client, {});
			const a = mockWs({ name: 'first' });
			const b = mockWs({ name: 'second' });
			try {
				await first.join(a, 'room', platform);
				await second.join(b, 'room', platform);
				expect(await first.count('room')).toBe(2);
				await first.leave(a, platform, 'room');
				expect(await second.count('room')).toBe(1);
				await second.leave(b, platform, 'room');
				expect(await second.count('room')).toBe(0);
			} finally {
				first.destroy();
				second.destroy();
			}
		});

		it('drops a private default key instead of persisting it as the roster key', async () => {
			const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
			const local = createPresence(client, { key: 'email' });
			const ws = mockWs({ email: 'alice@example.test', name: 'Alice' });
			await local.join(ws, 'room', platform);

			const hash = client._hashes.get(client.key('presence:topic:{room}'));
			const [storedKey, storedValue] = [...hash.entries()][0];
			const warnings = warn.mock.calls.length;
			local.destroy();
			warn.mockRestore();

			expect(warnings).toBe(1);
			expect(storedKey).toMatch(/^__conn:[a-f0-9]{16}:1$/);
			expect(JSON.parse(storedValue).data).toEqual({});
		});

		it('allows an explicit select to opt a non-secret custom key back in', async () => {
			const local = createPresence(client, {
				key: 'email',
				select: (ud) => ({ email: ud.email, name: ud.name })
			});
			const ws = mockWs({ email: 'public-alias@example.test', name: 'Alice' });
			await local.join(ws, 'room', platform);

			const hash = client._hashes.get(client.key('presence:topic:{room}'));
			local.destroy();
			expect([...hash.keys()]).toEqual(['public-alias@example.test']);
		});
	});

	describe('updated event (re-join with changed data)', () => {
		it('flushes a fresh diff frame with the new data in joins', async () => {
			const wsA = mockWs({ id: '1', name: 'Alice' });
			await presence.join(wsA, 'room', platform);
			presence.flushDiffs();
			platform.reset();

			const wsB = mockWs({ id: '1', name: 'Alice Renamed' });
			await presence.join(wsB, 'room', platform);
			presence.flushDiffs();

			const diffs = diffsOf(platform);
			expect(diffs).toHaveLength(1);
			expect(diffs[0].data.joins['1'].name).toBe('Alice Renamed');
		});

		it('does not flush a diff when re-joining with identical data', async () => {
			const wsA = mockWs({ id: '1', name: 'Alice' });
			await presence.join(wsA, 'room', platform);
			presence.flushDiffs();
			platform.reset();

			const wsB = mockWs({ id: '1', name: 'Alice' });
			await presence.join(wsB, 'room', platform);
			presence.flushDiffs();

			expect(diffsOf(platform)).toHaveLength(0);
		});
	});

	describe('hooks (more)', () => {
		it('subscribe ignores other __-prefixed topics without throwing', async () => {
			const ws = mockWs({ id: '1' });
			await expect(
				presence.hooks.subscribe(ws, '__internal', { platform })
			).resolves.toBeUndefined();
			expect(await presence.count('__internal')).toBe(0);
		});

		it('unsubscribe removes presence from a single topic', async () => {
			const ws = mockWs({ id: '1' });
			await presence.join(ws, 'room', platform);
			await presence.hooks.unsubscribe(ws, 'room', { platform });
			expect(await presence.count('room')).toBe(0);
		});

		it('unsubscribe ignores other __-prefixed topics', async () => {
			const ws = mockWs({ id: '1' });
			await presence.join(ws, 'room', platform);
			await expect(
				presence.hooks.unsubscribe(ws, '__random', { platform })
			).resolves.toBeUndefined();
			expect(await presence.count('room')).toBe(1);
		});

		it('unsubscribe handles __presence:* topics for sync-only observers', async () => {
			const observer = mockWs({ id: 'obs' });
			await presence.sync(observer, 'room', platform);
			await presence.hooks.unsubscribe(observer, '__presence:room', { platform });
			expect(observer.isSubscribed('__presence:room')).toBe(false);
		});

		it('destructured hooks work correctly', async () => {
			const { subscribe, close } = presence.hooks;
			const ws = mockWs({ id: '1' });
			await subscribe(ws, 'room', { platform });
			expect(await presence.count('room')).toBe(1);
			await close(ws, { platform });
			expect(await presence.count('room')).toBe(0);
		});
	});

	describe('cross-instance safety', () => {
		it('leave on one instance does not remove a user present on another', async () => {
			const platformA = mockPlatform();
			const platformB = mockPlatform();
			const trackerA = createPresence(client, { key: 'id' });
			const trackerB = createPresence(client, { key: 'id' });

			const wsA = mockWs({ id: 'alice' });
			const wsB = mockWs({ id: 'alice' });
			await trackerA.join(wsA, 'room', platformA);
			await trackerB.join(wsB, 'room', platformB);

			await trackerA.leave(wsA, platformA);
			trackerA.flushDiffs();

			const leaveDiffs = diffsOf(platformA).filter(
				(d) => d.data.leaves && 'alice' in d.data.leaves
			);
			expect(leaveDiffs).toHaveLength(0);
			expect(await trackerB.count('room')).toBe(1);

			trackerA.destroy();
			trackerB.destroy();
		});
	});

	describe('breaker integration (more)', () => {
		it.each([
			['join', 'success'], ['join', 'failure'], ['sync', 'success'], ['sync', 'failure']
		])('a late %s %s leaves a newer probe alone', async (method, outcome) => {
			vi.useFakeTimers();
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 100 });
			const local = createPresence(client, { key: 'id', breaker });
			const original = client.redis.hgetall;
			let release;
			client.redis.hgetall = async (...args) => {
				breaker.failure(new Error('another store failed'));
				vi.advanceTimersByTime(100);
				release = breaker.guard();
				if (outcome === 'failure') throw new Error('late roster failure');
				return original.apply(client.redis, args);
			};
			try {
				const result = local[method](mockWs({ id: 'alice' }), 'room', platform);
				if (outcome === 'failure') await expect(result).rejects.toThrow('late roster failure');
				else await result;
				expect(release).toBeTypeOf('function');
				expect(breaker.state).toBe('probing');
				expect(() => breaker.guard()).toThrow(CircuitBrokenError);
			} finally {
				client.redis.hgetall = original;
				release?.();
				local.destroy();
				breaker.destroy();
				vi.useRealTimers();
			}
		});

		it('leave suppresses cross-instance broadcast when breaker is broken', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
			const local = createPresence(client, { key: 'id', breaker });
			const ws = mockWs({ id: '1' });
			await local.join(ws, 'room', platform);
			local.flushDiffs();
			breaker.failure(new Error('down'));
			platform.reset();

			await local.leave(ws, platform);
			local.flushDiffs();

			// userGone defaulted to -1 (skipped), so no leave diff is buffered.
			expect(diffsOf(platform)).toHaveLength(0);
			local.destroy();
		});

		it('list / count record success and let the breaker recover from probing', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 1 });
			breaker.failure(new Error('down'));
			await new Promise((r) => setTimeout(r, 5));
			expect(breaker.state).toBe('probing');

			const local = createPresence(client, { key: 'id', breaker });
			await local.list('room');
			expect(breaker.isHealthy).toBe(true);
			local.destroy();
		});

		it('join eval failure rolls back local state and records breaker failure', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
			const local = createPresence(client, { key: 'id', breaker });

			const original = client.redis.eval;
			client.redis.eval = async () => { throw new Error('eval down'); };

			const ws = mockWs({ id: '1' });
			await expect(local.join(ws, 'room', platform)).rejects.toThrow();
			expect(breaker.isHealthy).toBe(false);
			expect(await local.count('room').catch(() => 0)).toBe(0);

			client.redis.eval = original;
			local.destroy();
		});
	});

	describe('rollback on join failure', () => {
		it('throws WsClosedError when the socket closes during subscribe and rolls back local state', async () => {
			const local = createPresence(client, { key: 'id' });
			const ws = mockWs({ id: '1' });
			ws.subscribe = (topic) => {
				if (topic === '__presence:room') {
					ws.close();
					throw new Error('closed');
				}
				return true;
			};

			await expect(local.join(ws, 'room', platform)).rejects.toMatchObject({
				name: 'WsClosedError',
				code: 'WS_CLOSED',
				operation: 'presence.join',
				topic: 'room'
			});

			expect(await local.count('room')).toBe(0);
			expect(diffsOf(platform).filter((d) => '1' in (d.data.joins || {}))).toHaveLength(0);
			local.destroy();
		});

		it('does not buffer a join diff when snapshot fetch fails', async () => {
			const local = createPresence(client, { key: 'id' });
			const ws = mockWs({ id: '1' });

			const original = client.redis.hgetall;
			client.redis.hgetall = async () => { throw new Error('snapshot down'); };

			await expect(local.join(ws, 'room', platform)).rejects.toThrow();
			local.flushDiffs();
			expect(diffsOf(platform).filter((d) => '1' in (d.data.joins || {}))).toHaveLength(0);

			client.redis.hgetall = original;
			local.destroy();
		});
	});

	describe('event channel held by an observer that is still syncing', () => {
		// Each case holds the first SUBSCRIBE reply for the room channel. The
		// command itself reaches Redis at once; only its reply is delayed. All
		// local calls share one platform, which receives the relayed diffs.
		let local, remote, dups, held, realDuplicate;
		const until = async (fn) => {
			for (let i = 0; i < 200 && !fn(); i++) await new Promise((r) => setImmediate(r));
		};
		const settle = async () => { for (let i = 0; i < 10; i++) await new Promise((r) => setImmediate(r)); };

		beforeEach(() => {
			local = createPresence(client, { key: 'id', heartbeat: 100000 });
			remote = createPresence(client, { key: 'id', heartbeat: 100000 });
			dups = [];
			held = [];
			let holdNext = true;
			realDuplicate = client.redis.duplicate.bind(client.redis);
			client.redis.duplicate = (...args) => {
				const dup = realDuplicate(...args);
				dups.push(dup);
				const subscribe = dup.subscribe.bind(dup);
				dup.subscribe = (...channels) => {
					const reply = subscribe(...channels);
					if (!holdNext || !channels.some((c) => String(c).includes('room'))) return reply;
					holdNext = false;
					return new Promise((resolve) => held.push(() => resolve(reply)));
				};
				return dup;
			};
		});

		afterEach(() => {
			client.redis.duplicate = realDuplicate;
			local.destroy();
			remote.destroy();
		});

		async function expectObserverHearsRemoteJoins(pO) {
			await settle();
			const subscribed = dups.flatMap((d) => [...d._subscribedChannels]).filter((c) => String(c).includes('room'));
			expect(subscribed).toEqual(['test:presence:events:room']);
			const before = pO.published.length + pO.publishedBatches.length;
			await remote.join(mockWs({ id: 'remote' }), 'room', mockPlatform());
			await settle();
			local.flushDiffs?.(pO);
			await settle();
			expect(pO.published.length + pO.publishedBatches.length).toBeGreaterThan(before);
		}

		it('keeps the channel for an observer that subscribes while a closed join is subscribing it', async () => {
			const pA = platform;
			const pO = platform;
			const A = mockWs({ id: '1' });
			const joinA = local.join(A, 'room', pA).catch((e) => e.code);
			await until(() => held.length === 1);
			await local.leave(A, pA);
			const syncO = local.sync(mockWs({ id: 'obs' }), 'room', pO);
			held.shift()();
			expect(await joinA).toBe('WS_CLOSED');
			await syncO;
			await expectObserverHearsRemoteJoins(pO);
		});

		it('keeps the channel when a failed join rolls back while an observer is syncing', async () => {
			const pO = platform;
			const syncO = local.sync(mockWs({ id: 'obs' }), 'room', pO);
			await until(() => held.length === 1);
			const evalScript = client.redis.eval.bind(client.redis);
			let failed = false;
			client.redis.eval = async (...args) => {
				if (!failed) { failed = true; throw new Error('join refused'); }
				return evalScript(...args);
			};
			try {
				const joinA = local.join(mockWs({ id: '1' }), 'room', platform).catch((e) => e.message);
				await settle();
				held.shift()();
				expect(await joinA).toBe('join refused');
				await syncO;
			} finally {
				client.redis.eval = evalScript;
			}
			await expectObserverHearsRemoteJoins(pO);
		});

		it('keeps the channel when another observer of the topic fails while one is syncing', async () => {
			const pO = platform;
			const syncO = local.sync(mockWs({ id: 'obs' }), 'room', pO);
			await until(() => held.length === 1);
			const gone = mockWs({ id: 'gone' });
			gone.subscribe = () => { throw new Error('closed'); };
			const syncGone = local.sync(gone, 'room', platform);
			await settle();
			held.shift()();
			await syncGone;
			await syncO;
			await expectObserverHearsRemoteJoins(pO);
		});

		it('releases the channel a sync opened when its roster read fails', async () => {
			held.length = 0;
			const original = client.redis.hgetall;
			client.redis.hgetall = async () => { throw new Error('read failed'); };
			const pending = local.sync(mockWs({ id: 'obs' }), 'room', platform);
			await until(() => held.length === 1);
			held.shift()();
			try {
				await expect(pending).rejects.toThrow('read failed');
			} finally {
				client.redis.hgetall = original;
			}
			await settle();
			const subscribed = dups.flatMap((d) => [...d._subscribedChannels]).filter((c) => String(c).includes('room'));
			expect(subscribed).toEqual([]);
		});
	});

	describe('WsClosedError on ws-closed during async gap', () => {
		// Pins the contract that `join()` throws `WsClosedError` (`code:
		// 'WS_CLOSED'`) instead of silently returning when the websocket
		// closes during any of the five internal async gaps. Without this,
		// the RPC wrapper in svelte-realtime reports `status=ok` for joins
		// that never committed - operators trust the metric and the metric
		// lies. State rollback is preserved on every path; the throw is
		// purely an observability signal.

		it('throws when ws.getBufferedAmount probe fails after subscribeToTopic', async () => {
			const local = createPresence(client, { key: 'id' });
			const ws = mockWs({ id: '1' });
			ws.getBufferedAmount = () => { throw new Error('closed'); };

			await expect(local.join(ws, 'room', platform)).rejects.toMatchObject({
				name: 'WsClosedError',
				code: 'WS_CLOSED',
				topic: 'room'
			});
			expect(await local.count('room')).toBe(0);
			local.destroy();
		});

		it('throws when ws closes during the JOIN_SCRIPT eval; rolls back the Redis write', async () => {
			const local = createPresence(client, { key: 'id' });
			const ws = mockWs({ id: '1' });

			const originalEval = client.redis.eval.bind(client.redis);
			let firstEvalSeen = false;
			client.redis.eval = async (...args) => {
				const out = await originalEval(...args);
				// Close the ws between the eval landing and the
				// post-eval wsTopics.has(ws) check. Manual `leave`
				// simulates the close-hook running during the gap.
				if (!firstEvalSeen) {
					firstEvalSeen = true;
					await local.leave(ws, platform);
				}
				return out;
			};

			await expect(local.join(ws, 'room', platform)).rejects.toMatchObject({
				name: 'WsClosedError',
				code: 'WS_CLOSED'
			});
			expect(await local.count('room')).toBe(0);
			local.destroy();
		});

		it('drops the topic channel when ws closes while the join subscribes it', async () => {
			const local = createPresence(client, { key: 'id' });
			const ws = mockWs({ id: '1' });
			const realDuplicate = client.redis.duplicate.bind(client.redis);
			const dups = [];
			client.redis.duplicate = (...args) => {
				const dup = realDuplicate(...args);
				dups.push(dup);
				const subscribe = dup.subscribe.bind(dup);
				dup.subscribe = async (...channels) => {
					// The close hook runs while the SUBSCRIBE is in flight.
					if (channels.some((c) => String(c).includes('room'))) await local.leave(ws, platform);
					return subscribe(...channels);
				};
				return dup;
			};
			try {
				await expect(local.join(ws, 'room', platform)).rejects.toMatchObject({
					name: 'WsClosedError',
					code: 'WS_CLOSED'
				});
				expect(dups.length).toBeGreaterThan(0);
				const channels = dups.flatMap((d) => [...d._subscribedChannels]);
				expect(channels.filter((c) => String(c).includes('room'))).toEqual([]);
				expect(await local.count('room')).toBe(0);
			} finally {
				client.redis.duplicate = realDuplicate;
				local.destroy();
			}
		});

		it('throws when ws closes after Redis state landed but before ws.subscribe', async () => {
			const local = createPresence(client, { key: 'id' });
			const ws = mockWs({ id: '1' });
			ws.subscribe = (topic) => {
				if (topic === '__presence:room') {
					// Simulate the close hook racing in during the ws.subscribe
					// call: leave runs before the post-subscribe wsTopics check.
					local.leave(ws, platform);
					return true;
				}
				return true;
			};

			await expect(local.join(ws, 'room', platform)).rejects.toMatchObject({
				name: 'WsClosedError',
				code: 'WS_CLOSED'
			});
			expect(await local.count('room')).toBe(0);
			local.destroy();
		});

		it('emits a status=ok-shaped successful join unchanged when ws stays open', async () => {
			// Negative control: the happy path must not throw and must not
			// increment the aborted counter. Without this, a future refactor
			// could throw too eagerly and not get caught.
			const local = createPresence(client, { key: 'id' });
			const ws = mockWs({ id: '1' });

			await expect(local.join(ws, 'room', platform)).resolves.toBeUndefined();
			expect(await local.count('room')).toBe(1);
			local.destroy();
		});

		it('increments `presence_joins_aborted_total{topic,reason="ws_closed"}` on the abort path', async () => {
			const metrics = createMetrics();
			const local = createPresence(client, { key: 'id', metrics });
			const ws = mockWs({ id: '1' });
			ws.getBufferedAmount = () => { throw new Error('closed'); };

			await expect(local.join(ws, 'room', platform)).rejects.toThrow();

			const out = await metrics.serialize();
			// Serializer sorts labels alphabetically -> `reason,topic`.
			expect(out).toMatch(/presence_joins_aborted_total\{reason="ws_closed",topic="all"\}\s+1/);
			// Negative control: a clean join must not bump the aborted
			// counter, otherwise an operator would see false positives.
			expect(out).not.toMatch(/presence_joins_aborted_total\{[^}]*\}\s+[2-9]/);
			local.destroy();
		});
	});

	describe('metrics() snapshot', () => {
		it('returns zeros on a fresh tracker', () => {
			const local = createPresence(client, { key: 'id' });
			const snap = local.metrics();
			expect(snap.totalOnline).toBe(0);
			expect(snap.heartbeatLatencyMs).toBe(0);
			expect(snap.staleCleanedTotal).toBe(0);
			local.destroy();
		});

		it('counts unique users per topic, summed across topics', async () => {
			const ws1 = mockWs({ id: '1' });
			const ws2 = mockWs({ id: '2' });
			await presence.join(ws1, 'room-a', platform);
			await presence.join(ws2, 'room-a', platform);
			await presence.join(ws1, 'room-b', platform);

			const snap = presence.metrics();
			expect(snap.totalOnline).toBe(3); // 2 in room-a + 1 in room-b
		});

		it('decrements totalOnline when the last connection for a user leaves a topic', async () => {
			const ws = mockWs({ id: '1' });
			await presence.join(ws, 'room', platform);
			expect(presence.metrics().totalOnline).toBe(1);
			await presence.leave(ws, platform);
			expect(presence.metrics().totalOnline).toBe(0);
		});

		it('exposes presence_total_online and presence_heartbeat_latency_ms once the heartbeat fires', async () => {
			vi.useFakeTimers();
			const metrics = createMetrics();
			const local = createPresence(client, { key: 'id', metrics, heartbeat: 50 });
			const ws = mockWs({ id: '1' });
			await local.join(ws, 'room', platform);

			vi.advanceTimersByTime(60);
			await Promise.resolve();
			vi.useRealTimers();
			await new Promise((r) => setTimeout(r, 5));

			const out = await metrics.serialize();
			expect(out).toMatch(/presence_total_online\{topic="all"\}\s+1/);
			expect(out).toMatch(/presence_heartbeat_latency_ms\s+\d/);
			local.destroy();
		});
	});

	describe('keyspace notifications mode', () => {
		it('does not psubscribe by default', async () => {
			const local = createPresence(client, { key: 'id' });
			const ws = mockWs({ id: '1' });
			await local.join(ws, 'room', platform);

			const handler = client._pubsubHandlers[client._pubsubHandlers.length - 1];
			expect(handler.listeners.get('pmessage')).toBeUndefined();
			local.destroy();
		});

		it('ignores del events for keys outside the per-topic prefix', async () => {
			const local = createPresence(client, { key: 'id', keyspaceNotifications: true });
			const ws = mockWs({ id: '1' });
			await local.join(ws, 'room', platform);
			platform.reset();

			const handler = client._pubsubHandlers[client._pubsubHandlers.length - 1];
			const pmessage = handler.listeners.get('pmessage');
			// An arbitrary key and a per-user presence hash both fail the
			// `presence:topic:{` gate, so neither triggers a topic cleanup.
			pmessage('__keyevent@*__:del', '__keyevent@0__:del', 'unrelated:key');
			pmessage('__keyevent@*__:del', '__keyevent@0__:del', client.key('presence:user:{room}:1'));
			await new Promise((r) => setTimeout(r, 10));

			expect(platform.published.filter((p) => p.event === 'state')).toHaveLength(0);
			local.destroy();
		});

		it('ignores del events for the events sub-prefix (avoids double-firing)', async () => {
			const local = createPresence(client, { key: 'id', keyspaceNotifications: true });
			const ws = mockWs({ id: '1' });
			await local.join(ws, 'room', platform);
			platform.reset();

			const handler = client._pubsubHandlers[client._pubsubHandlers.length - 1];
			const pmessage = handler.listeners.get('pmessage');
			pmessage('__keyevent@*__:del', '__keyevent@0__:del', client.key('presence:events:room'));
			await new Promise((r) => setTimeout(r, 10));

			expect(platform.published.filter((p) => p.event === 'state')).toHaveLength(0);
			local.destroy();
		});
	});

	describe('multi-tab data restoration on leave', () => {
		it('leaving the newer tab restores the older tab data via an updated diff', async () => {
			const wsOld = mockWs({ id: '1', name: 'Alice (old)' });
			const wsNew = mockWs({ id: '1', name: 'Alice (new)' });
			await presence.join(wsOld, 'room', platform);
			await presence.join(wsNew, 'room', platform);
			presence.flushDiffs();
			platform.reset();

			await presence.leave(wsNew, platform, 'room');
			presence.flushDiffs();

			const diffs = diffsOf(platform);
			expect(diffs).toHaveLength(1);
			expect(diffs[0].data.joins['1'].name).toBe('Alice (old)');
			expect(diffs[0].data.leaves).toEqual({});
		});

		it('leaving the older tab keeps the newer tab data unchanged (no diff)', async () => {
			const wsOld = mockWs({ id: '1', name: 'Alice (old)' });
			const wsNew = mockWs({ id: '1', name: 'Alice (new)' });
			await presence.join(wsOld, 'room', platform);
			await presence.join(wsNew, 'room', platform);
			presence.flushDiffs();
			platform.reset();

			await presence.leave(wsOld, platform, 'room');
			presence.flushDiffs();

			expect(diffsOf(platform)).toHaveLength(0);
			expect(await presence.count('room')).toBe(1);
		});

		it('three tabs: leaving newest restores second-newest data', async () => {
			const ws1 = mockWs({ id: '1', name: 'A1' });
			const ws2 = mockWs({ id: '1', name: 'A2' });
			const ws3 = mockWs({ id: '1', name: 'A3' });
			await presence.join(ws1, 'room', platform);
			await presence.join(ws2, 'room', platform);
			await presence.join(ws3, 'room', platform);
			presence.flushDiffs();
			platform.reset();

			await presence.leave(ws3, platform, 'room');
			presence.flushDiffs();

			const diffs = diffsOf(platform);
			expect(diffs).toHaveLength(1);
			expect(diffs[0].data.joins['1'].name).toBe('A2');
		});

		it('leave-all restores remaining-tab data via a join entry on each affected topic', async () => {
			const wsOld = mockWs({ id: '1', name: 'Alice (old)' });
			const wsNew = mockWs({ id: '1', name: 'Alice (new)' });
			await presence.join(wsOld, 'room-a', platform);
			await presence.join(wsNew, 'room-a', platform);
			await presence.join(wsNew, 'room-b', platform);
			presence.flushDiffs();
			platform.reset();

			await presence.leave(wsNew, platform);
			presence.flushDiffs();

			const diffs = diffsOf(platform);
			const roomA = diffs.find((d) => d.topic === '__presence:room-a');
			const roomB = diffs.find((d) => d.topic === '__presence:room-b');
			expect(roomA.data.joins['1'].name).toBe('Alice (old)');
			expect(roomB.data.leaves['1']).toBeDefined();
		});
	});

	describe('soft-fail leave (breaker broken)', () => {
		it('per-topic leave suppresses cross-instance broadcast when breaker is broken', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
			const local = createPresence(client, { key: 'id', breaker });
			const ws = mockWs({ id: '1' });
			await local.join(ws, 'room', platform);
			breaker.failure(new Error('down'));
			platform.reset();

			await local.leave(ws, platform, 'room');
			local.flushDiffs();

			expect(diffsOf(platform).filter((d) => d.data.leaves && '1' in d.data.leaves)).toHaveLength(0);
			local.destroy();
		});

		it('leave-all under a broken breaker suppresses leave broadcasts', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
			const local = createPresence(client, { key: 'id', breaker });
			const ws = mockWs({ id: '1' });
			await local.join(ws, 'room-a', platform);
			await local.join(ws, 'room-b', platform);
			breaker.failure(new Error('down'));
			platform.reset();

			await local.leave(ws, platform);
			local.flushDiffs();

			expect(diffsOf(platform).filter((d) => d.data.leaves && '1' in d.data.leaves)).toHaveLength(0);
			local.destroy();
		});
	});

	describe('subscriber setup during breaker probing', () => {
		it('join in probing state still receives cross-instance events', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 1 });
			breaker.failure(new Error('down'));
			await new Promise((r) => setTimeout(r, 5));
			expect(breaker.state).toBe('probing');

			const local = createPresence(client, { key: 'id', breaker });
			const ws = mockWs({ id: '1' });
			await local.join(ws, 'room', platform);
			platform.reset();

			const ch = client.key('presence:events:room');
			client.redis.publish(ch, JSON.stringify({
				instanceId: 'OTHER', topic: 'room', event: 'join',
				payload: { key: 'remote', data: { id: 'remote' } }
			}));
			await new Promise((r) => setTimeout(r, 5));
			local.flushDiffs();

			const diffs = diffsOf(platform);
			expect(diffs.length).toBeGreaterThan(0);
			expect(diffs.some((d) => 'remote' in (d.data.joins || {}))).toBe(true);
			local.destroy();
		});
	});

	describe('platform update on activate', () => {
		it('uses the latest platform passed in for cross-instance forwarding', async () => {
			const platformA = mockPlatform();
			const platformB = mockPlatform();
			const local = createPresence(client, { key: 'id' });

			const ws = mockWs({ id: '1' });
			await local.join(ws, 'room', platformA);
			// Second join with a different platform - subsequent forwarded events
			// should land on platformB, not platformA.
			const ws2 = mockWs({ id: '2' });
			await local.join(ws2, 'room', platformB);
			platformA.reset();
			platformB.reset();

			const ch = client.key('presence:events:room');
			client.redis.publish(ch, JSON.stringify({
				instanceId: 'OTHER', topic: 'room', event: 'join',
				payload: { key: 'remote', data: { id: 'remote' } }
			}));
			await new Promise((r) => setTimeout(r, 5));
			local.flushDiffs();

			expect(diffsOf(platformB).length).toBeGreaterThan(0);
			expect(diffsOf(platformA).length).toBe(0);
			local.destroy();
		});
	});

	describe('clear stops cross-instance forwarding', () => {
		it('a remote event arriving after clear() does not reach the local platform', async () => {
			const ws = mockWs({ id: '1' });
			await presence.join(ws, 'room', platform);
			await presence.clear();
			platform.reset();

			const ch = client.key('presence:events:room');
			client.redis.publish(ch, JSON.stringify({
				instanceId: 'OTHER', topic: 'room', event: 'join',
				payload: { key: 'remote', data: { id: 'remote' } }
			}));
			await new Promise((r) => setTimeout(r, 10));
			presence.flushDiffs();

			expect(diffsOf(platform)).toHaveLength(0);
		});
	});

	describe('hgetall failure during snapshot', () => {
		it('throws and rolls back without buffering a join diff', async () => {
			const local = createPresence(client, { key: 'id' });
			const ws = mockWs({ id: '1' });

			const original = client.redis.hgetall;
			client.redis.hgetall = async () => { throw new Error('hgetall down'); };

			await expect(local.join(ws, 'room', platform)).rejects.toThrow();
			local.flushDiffs();

			expect(diffsOf(platform).filter((d) => '1' in (d.data.joins || {}))).toHaveLength(0);
			expect(statesOf(platform)).toHaveLength(0);

			client.redis.hgetall = original;
			local.destroy();
		});
	});

	describe('destroy under subscriber failure', () => {
		it('does not throw when subscriber.quit() rejects', async () => {
			const local = createPresence(client, { key: 'id' });
			const ws = mockWs({ id: '1' });
			await local.join(ws, 'room', platform);

			// Replace the subscriber's quit with a rejecting stub
			const handler = client._pubsubHandlers[client._pubsubHandlers.length - 1];
			// We can't reach the subscriber object directly; instead rely on the
			// destroy()-side defensive .catch. This just confirms destroy is
			// idempotent and does not throw on consecutive calls.
			expect(() => local.destroy()).not.toThrow();
			expect(() => local.destroy()).not.toThrow();
		});
	});

	describe('field-level update', () => {
		it('broadcasts a changed field as an updates entry in the next diff', async () => {
			const ws = mockWs({ id: '1', name: 'Alice' });
			await presence.join(ws, 'room', platform);
			presence.flushDiffs();
			platform.reset();

			await presence.update(ws, 'room', { typing: true }, platform);
			presence.flushDiffs();

			const diffs = diffsOf(platform);
			expect(diffs).toHaveLength(1);
			expect(diffs[0].data.updates).toEqual({ '1': { typing: true } });
			expect(diffs[0].data.joins).toEqual({});
			expect(diffs[0].data.leaves).toEqual({});
			expect(diffs[0].options).toEqual({ relay: false, compress: true, seq: false });
		});

		it('broadcasts only the fields that actually changed (per-field delta)', async () => {
			const ws = mockWs({ id: '1', name: 'Alice' });
			await presence.join(ws, 'room', platform);
			await presence.update(ws, 'room', { typing: true, color: 'red' }, platform);
			presence.flushDiffs();
			platform.reset();

			await presence.update(ws, 'room', { typing: true, color: 'blue' }, platform);
			presence.flushDiffs();

			const diffs = diffsOf(platform);
			expect(diffs).toHaveLength(1);
			expect(diffs[0].data.updates).toEqual({ '1': { color: 'blue' } });
		});

		it('is a no-op when no field value changed', async () => {
			const ws = mockWs({ id: '1', name: 'Alice' });
			await presence.join(ws, 'room', platform);
			await presence.update(ws, 'room', { color: 'red' }, platform);
			presence.flushDiffs();
			platform.reset();

			await presence.update(ws, 'room', { color: 'red' }, platform);
			presence.flushDiffs();
			expect(diffsOf(platform)).toHaveLength(0);
		});

		it('is a no-op for a connection not present on the topic', async () => {
			const ws = mockWs({ id: '1', name: 'Alice' });
			await presence.update(ws, 'room', { typing: true }, platform);
			presence.flushDiffs();
			expect(diffsOf(platform)).toHaveLength(0);
		});

		it('ignores __ topics and non-object field args', async () => {
			const ws = mockWs({ id: '1', name: 'Alice' });
			await presence.join(ws, 'room', platform);
			presence.flushDiffs();
			platform.reset();
			await presence.update(ws, '__internal', { x: 1 }, platform);
			await presence.update(ws, 'room', null, platform);
			await presence.update(ws, 'room', [1, 2], platform);
			presence.flushDiffs();
			expect(diffsOf(platform)).toHaveLength(0);
		});

		it('persists a durable field to Redis so a fresh sync sees it', async () => {
			const ws = mockWs({ id: '1', name: 'Alice' });
			await presence.join(ws, 'room', platform);
			await presence.update(ws, 'room', { color: 'red' }, platform);
			presence.flushDiffs();
			platform.reset();

			const observer = mockWs({ id: 'obs' });
			await presence.sync(observer, 'room', platform);
			const state = statesOf(platform).pop();
			expect(state.data).toEqual({ '1': { id: '1', name: 'Alice', color: 'red' } });
		});

		it('drops durable fields on a full leave + rejoin (no stale carryover)', async () => {
			const ws = mockWs({ id: '1', name: 'Alice' });
			await presence.join(ws, 'room', platform);
			await presence.update(ws, 'room', { color: 'red' }, platform);
			presence.flushDiffs();
			await presence.leave(ws, platform);
			presence.flushDiffs();
			platform.reset();

			const ws2 = mockWs({ id: '1', name: 'Alice' });
			await presence.join(ws2, 'room', platform);
			const state = statesOf(platform).pop();
			expect(state.data).toEqual({ '1': { id: '1', name: 'Alice' } });
		});

		it('collapses a same-tick update into the join roster (durable rides, transient follows as an update)', async () => {
			const lp = mockPlatform();
			const local = createPresence(client, {
				key: 'id',
				select: (ud) => ({ id: ud.id, name: ud.name }),
				transient: ['typing'],
				heartbeat: 60000,
				ttlSeconds: 180
			});
			const ws = mockWs({ id: '1', name: 'Alice' });
			await local.join(ws, 'room', lp);
			// The join is still buffered (the next-tick auto-flush has not fired);
			// the same-tick update collapses against it.
			await local.update(ws, 'room', { color: 'red', typing: true }, lp);
			local.flushDiffs();

			const diffs = lp.published.filter((p) => p.event === 'diff');
			expect(diffs).toHaveLength(1);
			expect(diffs[0].data.joins).toEqual({ '1': { id: '1', name: 'Alice', color: 'red' } });
			expect(diffs[0].data.updates).toEqual({ '1': { typing: true } });
			local.destroy();
		});

		describe('with transient fields', () => {
			let local;
			let lp;
			beforeEach(() => {
				lp = mockPlatform();
				local = createPresence(client, {
					key: 'id',
					select: (ud) => ({ id: ud.id, name: ud.name }),
					transient: ['typing'],
					heartbeat: 60000,
					ttlSeconds: 180
				});
			});
			afterEach(() => local.destroy());

			it('broadcasts transient + durable live but excludes transient from a fresh state', async () => {
				const ws = mockWs({ id: '1', name: 'Alice' });
				await local.join(ws, 'room', lp);
				local.flushDiffs();
				lp.reset();
				await local.update(ws, 'room', { typing: true, color: 'red' }, lp);
				local.flushDiffs();

				const diffs = lp.published.filter((p) => p.event === 'diff');
				expect(diffs.pop().data.updates).toEqual({ '1': { typing: true, color: 'red' } });

				lp.reset();
				const observer = mockWs({ id: 'obs' });
				await local.sync(observer, 'room', lp);
				const state = lp.sent.filter((s) => s.event === 'state').pop();
				expect(state.data).toEqual({ '1': { id: '1', name: 'Alice', color: 'red' } });
			});

			it('does not persist a transient-only update to Redis', async () => {
				const ws = mockWs({ id: '1', name: 'Alice' });
				await local.join(ws, 'room', lp);
				await local.update(ws, 'room', { typing: true }, lp);
				const stored = JSON.parse(client._hashes.get(client.key('presence:topic:{room}')).get('1'));
				expect(stored.fields).toBeUndefined();
			});

			it('excludes transient from the heartbeat roster', async () => {
				const hp = mockPlatform();
				const hb = createPresence(client, {
					key: 'id',
					select: (ud) => ({ id: ud.id, name: ud.name }),
					transient: ['typing'],
					heartbeat: 50,
					ttlSeconds: 180
				});
				const ws = mockWs({ id: '1', name: 'Alice' });
				await hb.join(ws, 'room', hp);
				await hb.update(ws, 'room', { typing: true, color: 'red' }, hp);
				hp.reset();
				await new Promise((r) => setTimeout(r, 70));
				const hbs = hp.published.filter((p) => p.event === 'heartbeat');
				expect(hbs.length).toBeGreaterThan(0);
				expect(hbs[0].data).toEqual({ '1': { id: '1', name: 'Alice', color: 'red' } });
				hb.destroy();
			});
		});

		describe('cross-instance', () => {
			it('routes an inbound fields event as an updates diff', async () => {
				const localWs = mockWs({ id: 'local' });
				await presence.join(localWs, 'room', platform);
				presence.flushDiffs();
				platform.reset();

				const ch = client.key('presence:events:room');
				client.redis.publish(ch, JSON.stringify({
					instanceId: 'OTHER',
					topic: 'room',
					event: 'fields',
					payload: { key: 'remote', durable: { color: 'red' }, transient: { typing: true } }
				}));
				await new Promise((r) => setTimeout(r, 5));
				presence.flushDiffs();

				const diffs = diffsOf(platform);
				expect(diffs).toHaveLength(1);
				expect(diffs[0].data.updates).toEqual({ remote: { color: 'red', typing: true } });
			});

			it('does not drop a field update that lands in the same tick as a relayed join', async () => {
				const localWs = mockWs({ id: 'local' });
				await presence.join(localWs, 'room', platform);
				presence.flushDiffs();
				platform.reset();

				const ch = client.key('presence:events:room');
				// Same tick: a relayed join, then a relayed field update for the SAME
				// remote user this instance does not present locally. The update must
				// merge into the relayed join roster, not be dropped by the collapse.
				client.redis.publish(ch, JSON.stringify({
					instanceId: 'OTHER', topic: 'room', event: 'join',
					payload: { key: 'remote', data: { id: 'remote', name: 'Remote' } }
				}));
				client.redis.publish(ch, JSON.stringify({
					instanceId: 'OTHER', topic: 'room', event: 'fields',
					payload: { key: 'remote', durable: { color: 'red' }, transient: {} }
				}));
				await new Promise((r) => setTimeout(r, 5));
				presence.flushDiffs();

				const diffs = diffsOf(platform);
				expect(diffs).toHaveLength(1);
				expect(diffs[0].data.joins.remote).toEqual({ id: 'remote', name: 'Remote', color: 'red' });
			});

			it('relays a local update to a second instance sharing the same Redis', async () => {
				const pa = mockPlatform();
				const pb = mockPlatform();
				const sel = (ud) => ({ id: ud.id, name: ud.name });
				const a = createPresence(client, { key: 'id', select: sel, transient: ['typing'], heartbeat: 60000, ttlSeconds: 180 });
				const b = createPresence(client, { key: 'id', select: sel, transient: ['typing'], heartbeat: 60000, ttlSeconds: 180 });

				const wsA = mockWs({ id: '1', name: 'Alice' });
				await a.join(wsA, 'room', pa);
				a.flushDiffs();
				const wsB = mockWs({ id: '2', name: 'Bob' });
				await b.join(wsB, 'room', pb);
				b.flushDiffs();
				// Let the cross-instance join relays settle and drain them so the
				// next assertions see only the update traffic.
				await new Promise((r) => setTimeout(r, 5));
				a.flushDiffs();
				b.flushDiffs();
				pa.reset();
				pb.reset();

				await a.update(wsA, 'room', { color: 'red', typing: true }, pa);
				a.flushDiffs();
				await new Promise((r) => setTimeout(r, 5));
				b.flushDiffs();

				const aDiffs = pa.published.filter((p) => p.event === 'diff');
				expect(aDiffs.pop().data.updates).toEqual({ '1': { color: 'red', typing: true } });
				const bDiffs = pb.published.filter((p) => p.event === 'diff');
				expect(bDiffs.pop().data.updates).toEqual({ '1': { color: 'red', typing: true } });

				// Durable color persisted to Redis by instance A; a fresh observer
				// on instance B reads it (transient typing is never persisted).
				pb.reset();
				const obs = mockWs({ id: 'obs' });
				await b.sync(obs, 'room', pb);
				const state = pb.sent.filter((s) => s.event === 'state').pop();
				expect(state.data['1']).toEqual({ id: '1', name: 'Alice', color: 'red' });

				a.destroy();
				b.destroy();
			});
		});
	});
});

describe('redis presence - client presence-update message frame', () => {
	let client;
	let platform;
	let presence;

	beforeEach(() => {
		client = mockRedisClient('test:');
		platform = mockPlatform();
		presence = createPresence(client, {
			key: 'id',
			select: (userData) => ({ id: userData.id, name: userData.name }),
			heartbeat: 60000,
			ttlSeconds: 180
		});
	});

	afterEach(() => {
		presence.destroy();
	});

	it('routes an inbound presence-update frame to update()', async () => {
		const ws = mockWs({ id: '1', name: 'Alice' });
		await presence.join(ws, 'room', platform);
		presence.flushDiffs();

		const spy = vi.spyOn(presence, 'update');
		presence.hooks.message(ws, {
			data: { type: 'presence-update', topic: 'room', fields: { typing: true } },
			platform
		});
		// Flagged as a client frame, so update() applies clientUpdateFields.
		expect(spy).toHaveBeenCalledWith(ws, 'room', { typing: true }, platform, true);
		await Promise.resolve();
		spy.mockRestore();
	});

	it('ignores a presence-update frame with no fields object', () => {
		const ws = mockWs({ id: '1', name: 'Alice' });
		const spy = vi.spyOn(presence, 'update');
		presence.hooks.message(ws, { data: { type: 'presence-update', topic: 'room' }, platform });
		expect(spy).not.toHaveBeenCalled();
		spy.mockRestore();
	});
});

describe('redis presence purgeUser failures', () => {
	const cleanup = [];
	afterEach(() => {
		while (cleanup.length) cleanup.pop().destroy();
		vi.useRealTimers();
		vi.restoreAllMocks();
	});

	// Every command of one erasure runs in one script. Refuse one of them the
	// way an ACL does, where only that command answers with an error.
	function refuse(client, command) {
		const evaluate = client.redis.eval.bind(client.redis);
		return vi.spyOn(client.redis, 'eval').mockImplementation((script, ...args) => evaluate(
			script.includes('PRESENCE_ERASE') ? script.replace(`try(${command}`, `try('refused', ${command}`) : script, ...args
		));
	}
	const leavesFor = (platform, key) => platform.published.filter(f => f.event === 'diff' && Object.hasOwn(f.data.leaves, key));

	it('reports a refused leave announcement and lets a different worker retry it after removal', async () => {
		const client = mockRedisClient('purge-leave:');
		const breaker = createCircuitBreaker({ failureThreshold: 2 });
		const tracker = createPresence(client, { heartbeat: 60000, ttlSeconds: 180, breaker });
		const watcher = createPresence(client, { heartbeat: 60000 }), platform = mockPlatform();
		cleanup.push(tracker, watcher, breaker);
		await tracker.join(mockWs({ id: 'u1' }), 'room', mockPlatform());
		await watcher.join(mockWs({ id: 'u2' }), 'room', platform);
		const refused = refuse(client, "'PUBLISH'");
		const error = await tracker.purgeUser(null, 'u1').catch(e => e);
		refused.mockRestore();
		expect(error).toMatchObject({ code: 'ERASURE_INCOMPLETE', erasureIncomplete: true, removed: 1 });
		expect(breaker.failures).toBe(1);
		expect(await tracker.list('room')).toEqual([{ id: 'u2' }]);
		watcher.flushDiffs();
		expect(leavesFor(platform, 'u1')).toEqual([]);
		const retry = createPresence(client);
		cleanup.push(retry);
		expect(await retry.purgeUser(null, 'other')).toBe(0);
		expect(await retry.purgeUser('other', 'u1')).toBe(0);
		expect(await retry.purgeUser(null, 'u1')).toBe(0);
		watcher.flushDiffs();
		expect(leavesFor(platform, 'u1')).toHaveLength(1);
		// Announcing a known erasure again changes nothing for the clients.
		expect(await tracker.purgeUser(null, 'u1')).toBe(0);
		watcher.flushDiffs();
		expect(leavesFor(platform, 'u1')).toHaveLength(1);
		expect(JSON.stringify(await client.redis.hgetall(client.key('presence:pending:{room}')))).not.toContain('u1');
	});

	it('names a presence receipt without the user id and lets it expire with the roster', async () => {
		vi.useFakeTimers();
		const client = mockRedisClient('purge-receipt:');
		const tracker = createPresence(client, { ttlSeconds: 3 });
		cleanup.push(tracker);
		await tracker.join(mockWs({ id: 'alice' }), 'room', mockPlatform());
		expect(await tracker.purgeUser(null, 'alice')).toBe(1);
		const receipts = await client.redis.hgetall(client.key('presence:pending:{room}'));
		expect(Object.keys(receipts)).toEqual(['__conn:left', expect.stringMatching(/^__conn:erase:[0-9a-f]{64}$/)]);
		await vi.advanceTimersByTimeAsync(6001);
		expect(await client.redis.hgetall(client.key('presence:pending:{room}'))).toEqual({});
	});

	it('throws ERASURE_INCOMPLETE with redacted cause when SCAN fails', async () => {
		const client = mockRedisClient('purge-scan:');
		const platform = mockPlatform();
		const breaker = createCircuitBreaker({ failureThreshold: 2 });
		const tracker = createPresence(client, { key: 'id', select: (u) => ({ id: u.id }), heartbeat: 60000, ttlSeconds: 180, breaker });
		cleanup.push(tracker, breaker);

		await tracker.join(mockWs({ id: 'u1' }), 'room', platform);
		const commandErr = Object.assign(new Error('READONLY'), {
			command: { name: 'scan', args: ['0', 'MATCH', 'secret-user-key'] }
		});
		const scanSpy = vi.spyOn(client.redis, 'scan').mockRejectedValueOnce(commandErr);

		const err = await tracker.purgeUser(null, 'u1').catch((e) => e);
		expect(err).toMatchObject({ code: 'ERASURE_INCOMPLETE', erasureIncomplete: true, removed: 0 });
		expect(err.cause.command).toEqual({ name: 'scan' });
		expect(err.cause.command).not.toHaveProperty('args');
		expect(breaker.failures).toBe(1);

		scanSpy.mockRestore();
		expect(await tracker.purgeUser(null, 'u1')).toBe(1);
		expect(await tracker.list('room')).toEqual([]);
	});

	it('throws ERASURE_INCOMPLETE without touching Redis when the circuit breaker is open', async () => {
		const client = mockRedisClient('purge-open:');
		const platform = mockPlatform();
		const breaker = createCircuitBreaker({ failureThreshold: 1 });
		const tracker = createPresence(client, { key: 'id', select: (u) => ({ id: u.id }), heartbeat: 60000, ttlSeconds: 180, breaker });
		cleanup.push(tracker, breaker);

		await tracker.join(mockWs({ id: 'u1' }), 'room', platform);
		breaker.failure(new Error('offline'));
		expect(breaker.state).toBe('broken');

		const scanSpy = vi.spyOn(client.redis, 'scan');
		const err = await tracker.purgeUser(null, 'u1').catch((e) => e);
		expect(err).toMatchObject({ code: 'ERASURE_INCOMPLETE', erasureIncomplete: true, removed: 0 });
		expect(err.cause?.code).toBe('CIRCUIT_BROKEN');
		expect(scanSpy).not.toHaveBeenCalled();

		breaker.reset();
		expect(await tracker.purgeUser(null, 'u1')).toBe(1);
	});

	it('finds a surviving public row after every other deletion succeeded', async () => {
		const client = mockRedisClient('purge-retry:');
		const tracker = createPresence(client);
		cleanup.push(tracker);
		await tracker.join(mockWs({ id: 'u1' }), 'room', mockPlatform());
		const topic = client.key('presence:topic:{room}');
		const member = client.key('presence:user:{room}:u1');
		const pending = client.key('presence:pending:{room}');
		const grace = client.key('presence:grace:{room}:u1');
		await client.redis.hset(grace, 'instance', '1');
		const refused = refuse(client, "'HDEL', topicKey");
		await expect(tracker.purgeUser(null, 'u1')).rejects.toMatchObject({
			code: 'ERASURE_INCOMPLETE', erasureIncomplete: true, removed: 0
		});
		expect(await client.redis.hget(topic, 'u1')).not.toBeNull();
		expect(await client.redis.exists(member)).toBe(0);
		expect(await client.redis.exists(grace)).toBe(0);
		expect(await client.redis.hget(pending, 'u1')).toBeNull();
		refused.mockRestore();
		expect(await tracker.purgeUser(null, 'u1')).toBe(1);
		expect(await client.redis.hget(topic, 'u1')).toBeNull();
		expect(await tracker.list('room')).toEqual([]);
		expect(await tracker.purgeUser(null, 'u1')).toBe(0);
	});

	it('reports confirmed removals on partial delete failure and surfaces them to createForgetStore', async () => {
		const client = mockRedisClient('purge-partial:');
		const platform = mockPlatform();
		const tracker = createPresence(client, { key: 'id', select: (u) => ({ id: u.id }), heartbeat: 60000, ttlSeconds: 180 });
		cleanup.push(tracker);

		await tracker.join(mockWs({ id: 'u1' }), 'room-a', platform);
		await tracker.join(mockWs({ id: 'u1' }), 'room-b', platform);

		const evaluate = client.redis.eval.bind(client.redis);
		let erased = 0;
		const refused = vi.spyOn(client.redis, 'eval').mockImplementation((script, ...args) => {
			if (!script.includes('PRESENCE_ERASE') || ++erased !== 2) return evaluate(script, ...args);
			return Promise.reject(Object.assign(new Error('ERR write failed'), {
				command: { name: 'evalsha', args: ['secret-room-key'] }
			}));
		});

		const store = createForgetStore({ presence: tracker });
		const err = await store.purgeUser(null, 'u1').catch((e) => e);
		expect(err).toMatchObject({
			code: 'ERASURE_INCOMPLETE',
			partialCounts: { presence: 1 },
			failedStores: ['presence']
		});
		expect(err.failures[0]).toMatchObject({ code: 'ERASURE_INCOMPLETE', erasureIncomplete: true, removed: 1 });
		expect(err.failures[0].cause.command).toEqual({ name: 'evalsha' });

		refused.mockRestore();
		expect(await store.purgeUser(null, 'u1')).toEqual({ presence: 1 });
	});

	it('closes a probing breaker on success and re-breaks it on failure', async () => {
		vi.useFakeTimers();
		const client = mockRedisClient('purge-probe:');
		const platform = mockPlatform();
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10 });
		const tracker = createPresence(client, { key: 'id', select: (u) => ({ id: u.id }), heartbeat: 60000, ttlSeconds: 180, breaker });
		cleanup.push(tracker, breaker);

		await tracker.join(mockWs({ id: 'u1' }), 'room', platform);
		breaker.failure(new Error('offline'));
		await vi.advanceTimersByTimeAsync(10);
		expect(breaker.state).toBe('probing');

		const scanSpy = vi.spyOn(client.redis, 'scan').mockRejectedValueOnce(new Error('still down'));
		await expect(tracker.purgeUser(null, 'u1')).rejects.toMatchObject({
			code: 'ERASURE_INCOMPLETE',
			erasureIncomplete: true,
			removed: 0
		});
		expect(breaker.state).toBe('broken');
		scanSpy.mockRestore();

		await vi.advanceTimersByTimeAsync(10);
		expect(breaker.state).toBe('probing');
		expect(await tracker.purgeUser(null, 'u1')).toBe(1);
		expect(breaker.state).toBe('healthy');
	});
});

describe('redis presence - wire presence-snapshot rate limiting', () => {
	let client;
	let platform;
	let presence;
	let mono;

	beforeEach(() => {
		mono = 10_000;
		setRuntimeEnv({ clock: { monotonic: () => mono } });
		client = mockRedisClient('snap-rl:');
		platform = mockPlatform();
		presence = createPresence(client, {
			key: 'id',
			select: (ud) => ({ id: ud.id, name: ud.name }),
			heartbeat: 60000,
			ttlSeconds: 180
		});
	});

	afterEach(() => {
		presence.destroy();
		resetRuntimeEnv();
		vi.restoreAllMocks();
	});

	it('allows a 100-topic reconnect burst on one socket immediately', async () => {
		const ws = mockWs({ id: 'viewer' });
		const hgetallSpy = vi.spyOn(client.redis, 'hgetall');
		for (let i = 0; i < 100; i++) {
			presence.hooks.message(ws, {
				data: { type: 'presence-snapshot', topic: `board-${i}` },
				platform
			});
		}
		await new Promise((r) => setTimeout(r, 20));
		expect(hgetallSpy).toHaveBeenCalledTimes(100);
		expect(platform.sent.filter((s) => s.event === 'state')).toHaveLength(100);
	});

	it('answers rapid repeated presence-snapshot requests for one (ws, topic) with a single later read', async () => {
		const ws = mockWs({ id: 'viewer' });
		const hgetallSpy = vi.spyOn(client.redis, 'hgetall');
		const request = () => presence.hooks.message(ws, { data: { type: 'presence-snapshot', topic: 'room-1' }, platform });
		for (let i = 0; i < 6; i++) {
			expect(request()).toBe(true);
			mono += 20;
		}
		await new Promise((r) => setTimeout(r, 20));
		expect(hgetallSpy).toHaveBeenCalledTimes(1);

		mono += 250;
		await new Promise((r) => setTimeout(r, 300));
		expect(hgetallSpy).toHaveBeenCalledTimes(2);
	});

	it('throttles distinct-topic floods beyond per-socket burst and recovers after refill', async () => {
		const limited = createPresence(client, {
			heartbeat: 60000,
			ttlSeconds: 180,
			snapshotRateLimit: { cooldownMs: 250, burst: 5, refillPerSec: 10 }
		});
		try {
			const ws = mockWs({ id: 'flooder' });
			const hgetallSpy = vi.spyOn(client.redis, 'hgetall');

			for (let i = 0; i < 10; i++) {
				limited.hooks.message(ws, { data: { type: 'presence-snapshot', topic: `t-${i}` }, platform });
			}
			await new Promise((r) => setTimeout(r, 20));
			expect(hgetallSpy).toHaveBeenCalledTimes(5);

			// Advance 200ms at 10 tokens/sec -> 2 tokens refilled.
			mono += 200;
			for (let i = 10; i < 14; i++) {
				limited.hooks.message(ws, { data: { type: 'presence-snapshot', topic: `t-${i}` }, platform });
			}
			await new Promise((r) => setTimeout(r, 20));
			expect(hgetallSpy).toHaveBeenCalledTimes(7);
		} finally {
			limited.destroy();
		}
	});

	describe('repeated joins', () => {
		const later = (ms) => new Promise((r) => setTimeout(r, ms));
		const enter = (ws, topic = 'room', on = presence) => on.hooks.subscribe(ws, topic, { platform });
		const exit = (ws, topic = 'room', on = presence) => on.hooks.unsubscribe(ws, topic, { platform });
		const rosters = (ws) => platform.sent.filter((s) => s.ws === ws && s.event === 'state').length;

		it('joins at once the first time and after the cooldown, and in between when it is over', async () => {
			const ws = mockWs({ id: 'a' });
			await enter(ws);
			expect(rosters(ws)).toBe(1);
			await exit(ws);
			const publish = vi.spyOn(client.redis, 'publish');
			const second = enter(ws);
			await later(20);
			expect([rosters(ws), await presence.count('room'), publish.mock.calls.length]).toEqual([1, 0, 0]);
			mono += 250;
			await second;
			expect([rosters(ws), await presence.count('room')]).toEqual([2, 1]);
			mono += 250;
			await exit(ws);
			await enter(ws);
			expect(rosters(ws)).toBe(3);
		});

		it('asks Redis for nothing when the client is gone before its turn', async () => {
			for (const end of ['unsubscribe', 'leave', 'leave one topic', 'close', 'clear']) {
				const ws = mockWs({ id: 'a' });
				await enter(ws);
				await exit(ws);
				const publish = vi.spyOn(client.redis, 'publish');
				const second = enter(ws);
				if (end === 'unsubscribe') await exit(ws);
				else if (end === 'leave') await presence.leave(ws, platform);
				else if (end === 'leave one topic') await presence.leave(ws, platform, 'room');
				else if (end === 'close') await presence.hooks.close(ws, { platform, code: 1006 });
				else await presence.clear();
				expect(await second, end).toBe('RATE_LIMITED');
				mono += 1000;
				await later(20);
				expect([rosters(ws), await presence.count('room')], end).toEqual([1, 0]);
				if (end !== 'clear') expect(publish, end).not.toHaveBeenCalled();
				publish.mockRestore();
			}
		});

		it('lets the subscribes that wait for one topic share the turn, and refuses one that finds the queue full', async () => {
			const ws = mockWs({ id: 'a' });
			await enter(ws);
			await exit(ws);
			const both = [enter(ws), enter(ws)];
			mono += 250;
			expect(await Promise.all(both)).toEqual([undefined, undefined]);
			expect([rosters(ws), await presence.count('room')]).toEqual([2, 1]);

			const slow = createPresence(client, { heartbeat: 60000, ttlSeconds: 180, maxTopicsPerConnection: 1, snapshotRateLimit: { burst: 1, refillPerSec: 0.001 } });
			try {
				const other = mockWs({ id: 'b' });
				await enter(other, 'first', slow);
				await exit(other, 'first', slow);
				const waiting = Array.from({ length: 512 }, (_, i) => enter(other, 'full-' + i, slow));
				expect(await enter(other, 'one-more', slow)).toBe('RATE_LIMITED');
				await slow.hooks.close(other, { platform, code: 1006 });
				expect(new Set(await Promise.all(waiting))).toEqual(new Set(['RATE_LIMITED']));
			} finally {
				slow.destroy();
			}
		});

		it('joins every topic a connection may hold at once, and a repeated subscribe of a member costs nothing', async () => {
			const limited = createPresence(client, { heartbeat: 60000, ttlSeconds: 180, maxTopicsPerConnection: 30, snapshotRateLimit: { burst: 1 } });
			try {
				const ws = mockWs({ id: 'a' });
				for (let round = 0; round < 3; round++) await Promise.all(Array.from({ length: 30 }, (_, i) => enter(ws, 'many-' + i, limited)));
				expect(await limited.count('many-29')).toBe(1);
				expect(rosters(ws)).toBe(30);
			} finally {
				limited.destroy();
			}
		});

		describe('of a client that says something meanwhile', () => {
			let said;
			afterEach(() => said?.destroy());
			/** A client whose second join waits for its turn. */
			async function waiting(options) {
				said?.destroy();
				said = createPresence(client, {
					heartbeat: 60000, ttlSeconds: 180, select: (ud) => ({ id: ud.id }),
					clientUpdateFields: ['tool', 'status', 'typing'], transient: ['typing'], ...options
				});
				const ws = mockWs({ id: 'a' }), topic = 'said-' + Math.random();
				await enter(ws, topic, said);
				await exit(ws, topic, said);
				said.flushDiffs();
				platform.reset();
				return {
					ws, topic, joined: enter(ws, topic, said),
					say: (fields) => said.hooks.message(ws, { data: { type: 'presence-update', topic, fields }, platform }),
					/** What other members were told, and what Redis keeps. */
					async seen() {
						await later(20);
						said.flushDiffs();
						const told = platform.published.filter((f) => f.event === 'diff').map((f) => f.data);
						return [told.flatMap((diff) => [diff.joins.a, diff.updates?.a]).filter(Boolean), await said.list(topic)];
					}
				};
			}

			it('keeps the fields for its turn, and tells them with the join', async () => {
				const { ws, topic, joined, say, seen } = await waiting();
				say({ tool: 'pen', status: 'here' });
				say({ tool: 'brush', role: 'admin', typing: true });
				await said.update(ws, topic, { status: 'away' }, platform);
				expect(await seen()).toEqual([[], []]);
				mono += 250;
				expect(await joined).toBeUndefined();
				expect(await seen()).toEqual([[{ id: 'a', tool: 'brush', status: 'away' }, { typing: true }], [{ id: 'a', tool: 'brush', status: 'away' }]]);
				// They belong to that join. The next one starts without them.
				await exit(ws, topic, said);
				mono += 250;
				await enter(ws, topic, said);
				expect((await seen())[1]).toEqual([{ id: 'a' }]);
			});

			it('keeps what comes while the join asks Redis, in the order it was said', async () => {
				const { joined, say, seen } = await waiting();
				say({ tool: 'pen', status: 'here' });
				const release = [];
				const read = client.redis.hgetall.bind(client.redis);
				vi.spyOn(client.redis, 'hgetall').mockImplementationOnce(async (key) => {
					await new Promise((resolve) => release.push(resolve));
					return read(key);
				});
				mono += 250;
				await expect.poll(() => release.length).toBe(1);
				say({ tool: 'brush' });
				release[0]();
				expect(await joined).toBeUndefined();
				expect((await seen())[1]).toEqual([{ id: 'a', tool: 'brush', status: 'here' }]);
			});

			it('gives them to the join of server code that comes first', async () => {
				const { ws, topic, joined, say, seen } = await waiting();
				say({ tool: 'pen' });
				await said.join(ws, topic, platform);
				expect((await seen())[1]).toEqual([{ id: 'a', tool: 'pen' }]);
				say({ tool: 'brush' });
				mono += 250;
				await joined;
				expect((await seen())[1]).toEqual([{ id: 'a', tool: 'brush' }]);
			});

			it('forgets them with the join they were meant for', async () => {
				for (const end of ['unsubscribe', 'leave', 'close', 'clear', 'topic lost']) {
					const { ws, topic, joined, say, seen } = await waiting();
					say({ tool: 'pen' });
					if (end === 'unsubscribe') await exit(ws, topic, said);
					else if (end === 'leave') await said.leave(ws, platform);
					else if (end === 'close') await said.hooks.close(ws, { platform, code: 1006 });
					else if (end === 'clear') await said.clear();
					else trackedSubscribe(ws, topic) && trackedUnsubscribe(ws, topic);
					expect(await joined, end).toBe('RATE_LIMITED');
					mono += 1000;
					expect(await enter(end === 'close' ? mockWs({ id: 'a' }) : ws, topic, said), end).toBeUndefined();
					expect((await seen())[1], end).toEqual([{ id: 'a' }]);
				}
			});

			it('keeps no more of them than one update may hold', async () => {
				// {"tool":"xxxxxxx"} has 18 bytes.
				const { joined, say, seen } = await waiting({ maxFieldsBytes: 18 });
				say({ tool: 'x'.repeat(8) });
				say({ tool: 'x'.repeat(7) });
				say({ status: 1 });
				say({ tool: 'y'.repeat(7) });
				mono += 250;
				await joined;
				expect((await seen())[1]).toEqual([{ id: 'a', tool: 'y'.repeat(7) }]);
			});
		});

		it('keeps every join immediate with false, and a direct join always', async () => {
			const unlimited = createPresence(client, { heartbeat: 60000, ttlSeconds: 180, snapshotRateLimit: false });
			try {
				const ws = mockWs({ id: 'a' });
				for (let i = 0; i < 5; i++) {
					await enter(ws, 'open', unlimited);
					await exit(ws, 'open', unlimited);
					await presence.join(ws, 'direct', platform);
					await presence.leave(ws, platform, 'direct');
				}
				expect(rosters(ws)).toBe(10);
			} finally {
				unlimited.destroy();
			}
		});

		it('paces a subscribe to the tap like a snapshot request', async () => {
			const ws = mockWs({ id: 'viewer' });
			expect(await enter(ws, '__presence:room')).toBeUndefined();
			expect(rosters(ws)).toBe(1);
			await exit(ws, '__presence:room');
			const second = enter(ws, '__presence:room');
			await later(20);
			expect(rosters(ws)).toBe(1);
			mono += 250;
			expect(await second).toBeUndefined();
			expect(rosters(ws)).toBe(2);
		});
	});

	it('validates snapshotRateLimit options and allows disabling with false', async () => {
		expect(() => createPresence(client, { snapshotRateLimit: { burst: 0 } })).toThrow(/burst/);
		expect(() => createPresence(client, { snapshotRateLimit: { cooldownMs: -1 } })).toThrow(/cooldownMs/);
		expect(() => createPresence(client, { snapshotRateLimit: { refillPerSec: 0 } })).toThrow(/refillPerSec/);

		const unlimited = createPresence(client, { heartbeat: 60000, ttlSeconds: 180, snapshotRateLimit: false });
		try {
			const ws = mockWs({ id: 'viewer' });
			const hgetallSpy = vi.spyOn(client.redis, 'hgetall');
			unlimited.hooks.message(ws, { data: { type: 'presence-snapshot', topic: 'room' }, platform });
			await new Promise((r) => setTimeout(r, 10));
			unlimited.hooks.message(ws, { data: { type: 'presence-snapshot', topic: 'room' }, platform });
			await new Promise((r) => setTimeout(r, 10));
			expect(hgetallSpy).toHaveBeenCalledTimes(2);
		} finally {
			unlimited.destroy();
		}
	});
});
