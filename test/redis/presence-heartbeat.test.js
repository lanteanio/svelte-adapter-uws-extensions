import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { createPresence } from '../../src/redis/presence.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform, mockWs } from 'svelte-adapter-uws-extensions/testing';

let client;
const trackers = [];
beforeEach(() => {
	vi.useFakeTimers();
	client = mockRedisClient();
});
afterEach(() => {
	for (const tracker of trackers.splice(0)) tracker.destroy();
	vi.useRealTimers();
});

function replica(options = {}) {
	const presence = createPresence(client, { heartbeat: 100, transient: ['typing'], ...options });
	trackers.push(presence);
	return { presence, platform: mockPlatform() };
}
const beats = platform => platform.published.filter(frame => frame.event === 'heartbeat');

it('splits a large room at member boundaries and sends observers no duplicate local identities', async () => {
	const options = { maxEnvelopeBytes: 512, select: user => ({ id: user.id, name: user.name }) };
	const a = replica(options);
	const b = replica(options);
	const observer = replica(options);
	const ids = Array.from({ length: 10 }, (_, i) => 'm' + i);
	for (const id of ids) await a.presence.join(mockWs({ id, name: '\u2603'.repeat(40) }), 'room', a.platform);
	await b.presence.join(mockWs({ id: ids[0], name: 'local' }), 'room', b.platform);
	await observer.presence.sync(mockWs({ id: 'guest' }), 'room', observer.platform);
	const publish = vi.spyOn(client.redis, 'publish');
	await vi.advanceTimersByTimeAsync(100);
	const chunks = publish.mock.calls.filter(([, wire]) => JSON.parse(wire).event === 'heartbeat');
	expect(chunks.length).toBeGreaterThan(2);
	for (const [, wire] of chunks) expect(Buffer.byteLength(wire)).toBeLessThanOrEqual(512);
	expect(beats(b.platform).flatMap(frame => Object.keys(frame.data)).sort()).toEqual(ids);
	expect(Object.keys(Object.assign({}, ...beats(observer.platform).map(frame => frame.data))).sort()).toEqual(ids);
});

it('ignores a missing membership reply after the connection has been replaced', async () => {
	const a = replica(), first = mockWs({ id: 'alice' });
	await a.presence.join(first, 'room', a.platform);
	const release = Promise.withResolvers();
	let observed;
	const pipeline = client.redis.pipeline.bind(client.redis);
	vi.spyOn(client.redis, 'pipeline').mockImplementationOnce(() => {
		return new Proxy(pipeline(), { get(batch, name) {
			if (name !== 'exec') return batch[name];
			return async () => {
				const replies = await batch.exec();
				observed = replies[1][1];
				await release.promise;
				return replies;
			};
		} });
	});
	await client.redis.del(client.key('presence:user:{room}:alice'));
	await vi.advanceTimersByTimeAsync(100);
	expect(observed).toEqual([-2]);
	await a.presence.leave(first, a.platform);
	await a.presence.join(mockWs({ id: 'alice' }), 'room', a.platform);
	release.resolve();
	await vi.advanceTimersByTimeAsync(200);
	expect(a.presence.metrics().totalOnline).toBe(1);
	expect(await a.presence.list('room')).toEqual([{ id: 'alice' }]);
});

it('keeps connected members when their rows disappear and writes the rows again', async () => {
	const a = replica({ select: user => ({ id: user.id, name: user.name }) }), b = replica();
	const alice = mockWs({ id: 'alice', name: 'Alice' });
	await a.presence.join(alice, 'room', a.platform);
	await a.presence.update(alice, 'room', { color: 'red', typing: true }, a.platform);
	await b.presence.join(mockWs({ id: 'bob' }), 'room', b.platform);
	await client.redis.del(...['user:{room}:alice', 'user:{room}:bob', 'topic:{room}', 'pending:{room}'].map(key => client.key('presence:' + key)));
	expect(await a.presence.list('room')).toEqual([]);
	await vi.advanceTimersByTimeAsync(100);
	const members = [{ id: 'alice', name: 'Alice', color: 'red' }, { id: 'bob' }];
	expect((await b.presence.list('room')).sort((x, y) => x.id < y.id ? -1 : 1)).toEqual(members);
	// The member keeps its subscription and can still update its shared row.
	expect(alice.isSubscribed('__presence:room')).toBe(true);
	await a.presence.update(alice, 'room', { color: 'blue' }, a.platform);
	expect(await b.presence.list('room')).toContainEqual({ id: 'alice', name: 'Alice', color: 'blue' });
	const evaluated = vi.spyOn(client.redis, 'eval');
	await vi.advanceTimersByTimeAsync(300);
	expect(evaluated).not.toHaveBeenCalled();
	for (const { presence, platform } of [a, b]) {
		expect(platform.published.some(frame => Object.keys(frame.data.leaves ?? {}).length)).toBe(false);
		expect(Object.keys(Object.assign({}, ...beats(platform).slice(-2).map(frame => frame.data))).sort()).toEqual(['alice', 'bob']);
		expect(presence.metrics().totalOnline).toBe(1);
		expect(presence._consistencyAuditor.runOnce()).toEqual([]);
	}
	await a.presence.leave(alice, a.platform);
	expect(await b.presence.list('room')).toEqual([{ id: 'bob' }]);
});

async function expectOnlyDepartureStamp() {
	const pending = client.key('presence:pending:{room}');
	expect((await client.redis.scan('0'))[1]).toEqual([pending]);
	expect(await client.redis.hgetall(pending)).toEqual({ '__conn:left': expect.stringMatching(/^\d+$/) });
	const [ttl] = await client.redis.hpttl(pending, 'FIELDS', 1, '__conn:left');
	expect(ttl).toBeGreaterThan(90_000);
	expect(ttl).toBeLessThanOrEqual(180_000);
	await vi.advanceTimersByTimeAsync(ttl + 1);
	expect(await client.redis.hgetall(pending)).toEqual({});
	expect((await client.redis.scan('0'))[1]).toEqual([]);
}

it('reserves the membership watermark before a slower-worker rejoin', async () => {
	const a = replica({ heartbeat: 60_000 }), alice = mockWs({ id: 'alice', name: 'Old' });
	await a.presence.join(alice, 'room', a.platform);
	const pending = client.key('presence:pending:{room}');
	const first = JSON.parse(await client.redis.hget(pending, 'alice'));
	const reserved = Number(await client.redis.hget(pending, '__conn:left'));
	expect(reserved).toBe(first.joined);
	const [ttl] = await client.redis.hpttl(pending, 'FIELDS', 1, '__conn:left');
	expect(ttl).toBeGreaterThan(90_000);
	await a.presence.leave(alice, a.platform);
	vi.setSystemTime(Date.now() - 25);
	const b = replica({ heartbeat: 60_000 }), fresh = mockWs({ id: 'alice', name: 'Fresh' });
	await b.presence.join(fresh, 'room', b.platform);
	const rejoined = JSON.parse(await client.redis.hget(pending, 'alice'));
	expect(rejoined.joined).toBeGreaterThan(reserved);
	await b.presence.leave(fresh, b.platform);
	await expectOnlyDepartureStamp();
});

it('restores the watermark when cold pending metadata is rebuilt', async () => {
	const a = replica(), alice = mockWs({ id: 'alice' });
	await a.presence.join(alice, 'room', a.platform);
	const pending = client.key('presence:pending:{room}');
	const joined = JSON.parse(await client.redis.hget(pending, 'alice')).joined;
	await client.redis.del(pending);
	await vi.advanceTimersByTimeAsync(100);
	expect(JSON.parse(await client.redis.hget(pending, 'alice')).joined).toBe(joined);
	expect(Number(await client.redis.hget(pending, '__conn:left'))).toBeGreaterThanOrEqual(joined);
	await a.presence.leave(alice, a.platform);
	await expectOnlyDepartureStamp();
});

it('refreshes the watermark once per active topic, not once per member', async () => {
	const a = replica();
	await a.presence.join(mockWs({ id: 'alice' }), 'room', a.platform);
	await a.presence.join(mockWs({ id: 'bob' }), 'room', a.platform);
	const pending = client.key('presence:pending:{room}');
	const calls = vi.spyOn(client.redis, 'hpexpire');
	await vi.advanceTimersByTimeAsync(100);
	const refresh = calls.mock.calls.filter(([key, ttl, , , field]) => key === pending && ttl === 180_000 && field === '__conn:left');
	expect(refresh).toHaveLength(1);
});

it('retains the watermark through grace and the following roster TTL', async () => {
	const a = replica({ grace: 5000, heartbeat: 60_000 }), alice = mockWs({ id: 'alice' });
	await a.presence.join(alice, 'room', a.platform);
	await a.presence.hooks.close(alice, { platform: a.platform, code: 1006 });
	const pending = client.key('presence:pending:{room}');
	const [ttl] = await client.redis.hpttl(pending, 'FIELDS', 1, '__conn:left');
	expect(ttl).toBeGreaterThan(180_000);
	expect(ttl).toBeLessThanOrEqual(185_000);
	await vi.advanceTimersByTimeAsync(5000);
	await expectOnlyDepartureStamp();
});

it.each(['topic:{room}', 'user:{room}:alice', 'pending:{room}'])('restores a member of which only %s was lost', async lost => {
	const a = replica({ grace: 5000 }), alice = mockWs({ id: 'alice' });
	await a.presence.join(alice, 'room', a.platform);
	await client.redis.del(client.key('presence:' + lost));
	await vi.advanceTimersByTimeAsync(100);
	expect(await a.presence.list('room')).toEqual([{ id: 'alice' }]);
	await a.presence.update(alice, 'room', { color: 'red' }, a.platform);
	expect(await a.presence.list('room')).toEqual([{ id: 'alice', color: 'red' }]);
	await a.presence.leave(alice, a.platform);
	await expectOnlyDepartureStamp();
});

it('keeps members and holds of other workers when one clears Redis', async () => {
	const a = replica({ grace: 1000 }), peer = replica();
	const live = mockWs({ id: 'alice' }), dropped = mockWs({ id: 'bob' });
	await a.presence.join(live, 'room', a.platform);
	await a.presence.join(dropped, 'room', a.platform);
	await a.presence.hooks.close(dropped, { platform: a.platform, code: 1006 });
	await vi.advanceTimersByTimeAsync(100);
	await peer.presence.clear();
	await vi.advanceTimersByTimeAsync(200);
	expect(beats(a.platform).at(-1).data).toEqual({ alice: { id: 'alice' }, bob: { id: 'bob' } });
	expect(live.isSubscribed('__presence:room')).toBe(true);
	expect(await peer.presence.list('room')).toEqual([{ id: 'alice' }]);
	a.platform.reset();
	await vi.advanceTimersByTimeAsync(1000);
	expect(beats(a.platform).at(-1).data).toEqual({ alice: { id: 'alice' } });
	expect(a.presence._consistencyAuditor.runOnce()).toEqual([]);
});

it('ends a hold Redis never recorded and tells every worker', async () => {
	const a = replica({ grace: 1000 }), b = replica();
	const alice = mockWs({ id: 'alice' });
	await a.presence.join(alice, 'room', a.platform);
	await b.presence.join(mockWs({ id: 'bob' }), 'room', b.platform);
	vi.spyOn(client.redis, 'pipeline').mockImplementationOnce(() => new Proxy({}, {
		get: (_, name) => name === 'exec' ? async () => { throw new Error('connection lost'); } : () => {}
	}));
	await a.presence.hooks.close(alice, { platform: a.platform, code: 1006 });
	await vi.advanceTimersByTimeAsync(900);
	expect(beats(b.platform).slice(-2).some(frame => frame.data.alice)).toBe(true);
	await vi.advanceTimersByTimeAsync(200);
	expect(b.platform.published.some(frame => Object.hasOwn(frame.data.leaves ?? {}, 'alice'))).toBe(true);
	expect(await b.presence.list('room')).toEqual([{ id: 'bob' }]);
});

it('keeps both tabs of a member when only the local owner disappeared', async () => {
	const a = replica(), b = replica();
	const ws = mockWs({ id: 'alice' });
	await a.presence.join(ws, 'room', a.platform);
	const key = client.key('presence:user:{room}:alice');
	const [owner] = await client.redis.hkeys(key);
	const peer = mockWs({ id: 'alice' });
	await b.presence.join(peer, 'room', b.platform);
	await client.redis.hdel(key, owner);
	await vi.advanceTimersByTimeAsync(200);
	expect(await client.redis.hkeys(key)).toContain(owner);
	expect(a.presence.metrics().totalOnline).toBe(1);
	expect(b.presence.metrics().totalOnline).toBe(1);
	await b.presence.leave(peer, b.platform);
	expect(await a.presence.list('room')).toEqual([{ id: 'alice' }]);
	expect(a.platform.published.some(frame => Object.hasOwn(frame.data.leaves ?? {}, 'alice'))).toBe(false);
});

it('removes a restored row when the member left while it was being written', async () => {
	const a = replica(), alice = mockWs({ id: 'alice' });
	await a.presence.join(alice, 'room', a.platform);
	await client.redis.del(client.key('presence:user:{room}:alice'), client.key('presence:topic:{room}'), client.key('presence:pending:{room}'));
	const evaluate = client.redis.eval.bind(client.redis);
	const held = Promise.withResolvers(), release = Promise.withResolvers();
	vi.spyOn(client.redis, 'eval').mockImplementation(async (script, ...args) => {
		if (script.includes('PRESENCE_CONFIRM')) { held.resolve(); await release.promise; }
		return evaluate(script, ...args);
	});
	await vi.advanceTimersByTimeAsync(100);
	await held.promise;
	await a.presence.leave(alice, a.platform);
	release.resolve();
	await vi.advanceTimersByTimeAsync(50);
	await expectOnlyDepartureStamp();
});

it('skips overlapping relays without blocking other rooms or local delivery', async () => {
	const a = replica();
	for (const id of ['slow', 'fast']) await a.presence.join(mockWs({ id }), id, a.platform);
	const stalled = Promise.withResolvers();
	const send = client.redis.publish.bind(client.redis);
	const calls = [];
	client.redis.publish = (channel, wire) => {
		const { event, topic } = JSON.parse(wire);
		if (event === 'heartbeat') {
			calls.push(topic);
			if (topic === 'slow') return stalled.promise;
		}
		return send(channel, wire);
	};
	await vi.advanceTimersByTimeAsync(400);
	expect(calls.filter(topic => topic === 'slow')).toHaveLength(1);
	expect(calls.filter(topic => topic === 'fast')).toHaveLength(4);
	expect(beats(a.platform)).toHaveLength(8);
	stalled.resolve(1);
	await vi.advanceTimersByTimeAsync(100);
	expect(calls.filter(topic => topic === 'slow')).toHaveLength(2);
});

it.each([true, false])('keeps quiet peers live only in their rooms without repeating the bus relay (binary %s)', async binary => {
	const a = replica({ binary: !binary });
	const b = replica({ binary });
	const c = replica();
	const alice = mockWs({ id: 'alice' });
	await a.presence.join(alice, 'room', a.platform);
	await a.presence.update(alice, 'room', { color: 'blue', typing: true }, a.platform);
	await b.presence.join(mockWs({ id: 'bob' }), 'room', b.platform);
	await c.presence.join(mockWs({ id: 'eve' }), 'other', c.platform);
	const wire = vi.spyOn(b.platform, 'publishWire');
	const json = vi.spyOn(b.platform, 'publish');
	await vi.advanceTimersByTimeAsync(500);
	for (const { platform } of [a, b]) {
		const frames = beats(platform);
		expect(frames).toHaveLength(10);
		expect(frames.filter(frame => frame.data.alice)).toHaveLength(5);
		expect(frames.filter(frame => frame.data.bob)).toHaveLength(5);
		expect(frames.find(frame => frame.data.alice).data.alice).toEqual({ id: 'alice', color: 'blue' });
		expect(frames.every(frame => frame.topic === '__presence:room' && frame.options.relay === false)).toBe(true);
	}
	expect(beats(c.platform)).toHaveLength(5);
	expect((binary ? wire : json).mock.calls.filter(args => args[1] === 'heartbeat')).toHaveLength(10);
	await a.presence.leave(alice, a.platform, 'room');
	b.platform.reset();
	await vi.advanceTimersByTimeAsync(300);
	expect(beats(b.platform).map(frame => Object.keys(frame.data))).toEqual([['bob'], ['bob'], ['bob']]);
});
