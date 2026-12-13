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
				observed = replies[0][1];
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

it('retires unowned live and grace-held members after a peer clears Redis', async () => {
	const a = replica({ grace: 5000 }), peer = replica();
	const live = mockWs({ id: 'alice' }), dropped = mockWs({ id: 'bob' });
	await a.presence.join(live, 'room', a.platform);
	await a.presence.join(dropped, 'room', a.platform);
	await a.presence.hooks.close(dropped, { platform: a.platform, code: 1006 });
	await vi.advanceTimersByTimeAsync(100);
	expect(beats(a.platform).at(-1).data).toEqual({ alice: { id: 'alice' }, bob: { id: 'bob' } });
	await peer.presence.clear();
	await vi.advanceTimersByTimeAsync(200);
	a.platform.reset();
	await vi.advanceTimersByTimeAsync(300);
	expect(beats(a.platform)).toEqual([]);
	expect(a.presence.metrics().totalOnline).toBe(0);
	expect(live.isSubscribed('__presence:room')).toBe(false);
	expect(a.presence._consistencyAuditor.runOnce()).toEqual([]);
});

it('keeps a peer visible when only the local owner disappeared', async () => {
	const a = replica(), b = replica();
	const ws = mockWs({ id: 'alice' });
	await a.presence.join(ws, 'room', a.platform);
	const key = client.key('presence:user:{room}:alice');
	const [owner] = await client.redis.hkeys(key);
	await b.presence.join(mockWs({ id: 'alice' }), 'room', b.platform);
	await client.redis.hdel(key, owner);
	await vi.advanceTimersByTimeAsync(200);
	expect(a.presence.metrics().totalOnline).toBe(0);
	expect(b.presence.metrics().totalOnline).toBe(1);
	expect(await a.presence.list('room')).toEqual([{ id: 'alice' }]);
	expect(a.platform.published.some(frame => Object.hasOwn(frame.data.leaves ?? {}, 'alice'))).toBe(false);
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
