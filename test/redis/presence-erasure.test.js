import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createPresence } from '../../src/redis/presence.js';
import { FINALIZE_JOIN_SCRIPT, UPDATE_SCRIPT } from '../../src/redis/presence/lua.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { SUBSCRIBER_RESTORED } from '../../src/shared/redis-subscriber.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';
import { announcesErasure, clientRoster, holdFrames, parkFrame } from '../helpers/park-frame.js';

const ROOM = '__presence:room';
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

function worker(options = {}) {
	const tracker = createPresence(client, { heartbeat: 1000, select: user => ({ id: user.id, name: user.name }), ...options });
	trackers.push(tracker);
	const platform = mockPlatform();
	return {
		tracker, platform,
		join: async (id, name = id) => {
			const ws = mockWs({ id, name });
			await tracker.join(ws, 'room', platform);
			return ws;
		},
		roster: () => { tracker.flushDiffs(); return clientRoster(platform.published); }
	};
}

/** A worker whose subscriber receives the first matching frame late. */
function delayed(matches, options) {
	const duplicate = client.duplicate;
	const parked = parkFrame(client, matches);
	const peer = worker(options);
	return { peer, parked, ready: () => { client.duplicate = duplicate; } };
}

it.each(['local', 'held', 'remote', 'third worker'])('ignores a delayed leave after a %s rejoin, then delivers the new departure', async mode => {
	const { peer: viewer, parked, ready } = delayed(
		f => f.event === 'leave' && f.payload.key === 'alice', { grace: 3000 }
	);
	await viewer.join('observer');
	ready();
	const host = worker();
	const first = await host.join('alice', 'Old');
	expect(viewer.roster().alice?.name).toBe('Old');
	await host.tracker.leave(first, host.platform);
	const release = await parked;
	const owner = mode === 'third worker' ? worker() : mode === 'remote' ? host : viewer;
	const fresh = await owner.join('alice', 'New');
	expect(viewer.roster().alice?.name).toBe('New');
	if (mode === 'held') await owner.tracker.hooks.close(fresh, { platform: owner.platform, code: 1006 });
	release();
	expect(viewer.roster().alice?.name).toBe('New');
	if (mode === 'held') {
		await vi.advanceTimersByTimeAsync(1100);
		expect(viewer.platform.published.findLast(f => f.event === 'heartbeat').data.alice.name).toBe('New');
		await vi.advanceTimersByTimeAsync(2000);
	} else await owner.tracker.leave(fresh, owner.platform);
	expect(viewer.roster()).not.toHaveProperty('alice');
});

it('drops delayed joins, identity changes and fields after the last leave but accepts a new membership at the same time', async () => {
	const duplicate = client.duplicate;
	let park = true;
	const held = holdFrames(client, f => park && f.payload?.key === 'alice' && f.event !== 'leave');
	const viewer = worker();
	await viewer.join('bob');
	client.duplicate = duplicate;
	const host = worker();
	const first = await host.join('alice', 'Old');
	const other = await host.join('alice', 'Renamed');
	await host.tracker.update(first, 'room', { color: 'red' }, host.platform);
	await host.tracker.leave(first, host.platform);
	await host.tracker.leave(other, host.platform);
	expect(held.frames.map(item => item.frame.event)).toEqual(['join', 'updated', 'fields']);
	expect(viewer.roster()).not.toHaveProperty('alice');
	park = false;
	held.frames.shift().deliver();
	expect(viewer.roster()).not.toHaveProperty('alice');
	await host.join('alice', 'New');
	held.releaseAll();
	expect(viewer.roster().alice).toEqual({ id: 'alice', name: 'New' });
});

it.each(['unseen', 'delayed'])('keeps the actual departure after a prior %s join and leave arrive out of order', async mode => {
	const duplicate = client.duplicate;
	let park = true;
	const host = worker();
	let first;
	if (mode === 'unseen') first = await host.join('alice', 'Old');
	const held = holdFrames(client, f => park && f.payload?.key === 'alice');
	const viewer = worker();
	await viewer.join('observer');
	client.duplicate = duplicate;
	first ??= await host.join('alice', 'Old');
	await host.tracker.leave(first, host.platform);
	expect(held.frames.map(item => item.frame.event)).toEqual(mode === 'delayed' ? ['join', 'leave'] : ['leave']);
	park = false;
	const fresh = await host.join('alice', 'New');
	expect(viewer.roster().alice?.name).toBe('New');
	held.releaseAll();
	expect(viewer.roster().alice?.name).toBe('New');
	await vi.advanceTimersByTimeAsync(1100);
	await host.tracker.leave(fresh, host.platform);
	expect(viewer.roster()).not.toHaveProperty('alice');
});

it('orders two tabs and a replacement on a different worker after erasure', async () => {
	const duplicate = client.duplicate;
	const held = holdFrames(client, f => f.event === 'leave' && f.payload.key === 'alice' && !announcesErasure(f));
	const viewer = worker();
	await viewer.join('observer');
	client.duplicate = duplicate;
	const host = worker(), next = worker();
	await host.join('alice');
	expect(await viewer.tracker.purgeUser(null, 'alice')).toBe(1);
	const first = await host.join('alice', 'First');
	const second = await host.join('alice', 'Second');
	expect(viewer.roster().alice.name).toBe('Second');
	await host.tracker.leave(first, host.platform);
	await host.tracker.leave(second, host.platform);
	expect(held.frames).toHaveLength(1);
	const fresh = await next.join('alice', 'Fresh');
	held.releaseAll();
	expect(viewer.roster().alice?.name).toBe('Fresh');
	await next.tracker.leave(fresh, next.platform);
	held.releaseAll();
	expect(viewer.roster()).not.toHaveProperty('alice');
});

it('delivers the next worker departure when its clock trails a local final leave', async () => {
	const viewer = worker(), first = worker(), next = worker();
	await viewer.join('bob');
	const remote = await first.join('alice', 'Old');
	const local = await viewer.join('alice', 'Old');
	await first.tracker.leave(remote, first.platform);
	expect(viewer.roster().alice.name).toBe('Old');
	await viewer.tracker.leave(local, viewer.platform);
	expect(viewer.roster()).not.toHaveProperty('alice');
	vi.setSystemTime(Date.now() - 25);
	const fresh = await next.join('alice', 'Fresh');
	const joined = viewer.roster().alice;
	await vi.advanceTimersByTimeAsync(1000);
	expect(viewer.roster().alice.name).toBe('Fresh');
	await next.tracker.leave(fresh, next.platform);
	expect(viewer.roster()).not.toHaveProperty('alice');
	expect(joined?.name).toBe('Fresh');
});

it.each([
	['topic', 'local'], ['topic', 'remote'], ['all', 'local'], ['all', 'remote']
])('ignores a delayed %s leave reply after a %s rejoin', async (mode, where) => {
	const host = worker();
	await host.join('bob');
	const first = await host.join('alice', 'Old');
	expect(host.roster().alice.name).toBe('Old');
	const paused = Promise.withResolvers(), resume = Promise.withResolvers();
	const delay = async result => {
		const reply = await result;
		paused.resolve();
		await resume.promise;
		return reply;
	};
	const redis = client.redis;
	if (mode === 'topic') {
		const evaluate = redis.eval.bind(redis);
		vi.spyOn(redis, 'eval').mockImplementationOnce((...args) => delay(evaluate(...args)));
	} else {
		const pipeline = redis.pipeline.bind(redis);
		vi.spyOn(redis, 'pipeline').mockImplementationOnce((...args) => {
			return new Proxy(pipeline(...args), {
				get: (pipe, name) => name === 'exec' ? () => delay(pipe.exec()) : pipe[name]
			});
		});
	}
	const leaving = host.tracker.leave(first, host.platform, mode === 'topic' ? 'room' : undefined);
	await paused.promise;
	const owner = where === 'local' ? host : worker();
	const fresh = await owner.join('alice', 'New');
	expect(host.roster().alice.name).toBe('New');
	resume.resolve();
	await leaving;
	expect(host.roster().alice?.name).toBe('New');
	expect(await host.tracker.list('room')).toContainEqual({ id: 'alice', name: 'New' });
	await owner.tracker.leave(fresh, owner.platform);
	expect(host.roster()).not.toHaveProperty('alice');
});

it('retires the inherited membership when a read-only duplicate loses the last tab and fails', async () => {
	const duplicate = client.duplicate;
	const held = holdFrames(client, f => f.payload?.key === 'alice');
	const viewer = worker();
	await viewer.join('bob');
	client.duplicate = duplicate;
	const host = worker();
	const first = await host.join('alice', 'Old');
	const paused = Promise.withResolvers(), resume = Promise.withResolvers();
	vi.spyOn(client.redis, 'hgetall').mockImplementationOnce(async () => {
		paused.resolve();
		await resume.promise;
		throw new Error('snapshot unavailable');
	});
	const joining = host.join('alice', 'Old');
	await paused.promise;
	await host.tracker.leave(first, host.platform, 'room');
	resume.resolve();
	await expect(joining).rejects.toThrow('snapshot unavailable');
	expect(await viewer.tracker.list('room')).toEqual([{ id: 'bob', name: 'bob' }]);
	expect(held.frames.map(item => item.frame.event)).toEqual(['join', 'leave']);
	const [join, leave] = held.frames.splice(0);
	leave.deliver();
	expect(viewer.roster()).not.toHaveProperty('alice');
	join.deliver();
	expect(viewer.roster()).not.toHaveProperty('alice');
	expect(leave.frame.payload.incarnation).toBe(join.frame.payload.incarnation);
	await worker().join('alice', 'New');
	held.releaseAll();
	expect(viewer.roster().alice.name).toBe('New');
});

it('orders cluster announcements with the leave script on the roster slot', async () => {
	const redis = client.redis;
	redis.nodes = () => [redis];
	const viewer = worker(), host = worker({ transient: ['typing'] });
	await viewer.join('bob');
	const evaluated = vi.spyOn(redis, 'eval');
	const ws = await host.join('alice');
	const other = await host.join('alice', 'Renamed');
	await host.tracker.update(ws, 'room', { color: 'red' }, host.platform);
	await host.tracker.update(ws, 'room', { typing: true }, host.platform);
	const relays = evaluated.mock.calls.filter(([, , ...args]) => args.includes(client.key('presence:events:room')));
	expect(relays.map(([script]) => script)).toEqual([FINALIZE_JOIN_SCRIPT, FINALIZE_JOIN_SCRIPT, UPDATE_SCRIPT, "return redis.call('PUBLISH', ARGV[1], ARGV[2])"]);
	for (const [, count, ...args] of relays) for (const key of args.slice(0, count)) expect(key).toContain('{room}');
	expect(viewer.roster().alice).toEqual({ id: 'alice', name: 'Renamed', color: 'red', typing: true });
	await host.tracker.leave(ws, host.platform);
	await host.tracker.leave(other, host.platform);
	expect(viewer.roster()).not.toHaveProperty('alice');
});

it('still sends the leave when only the optional token exceeds maxEnvelopeBytes', async () => {
	const viewer = worker(), host = worker({ maxEnvelopeBytes: 170 });
	await viewer.join('bob');
	const ws = await host.join('alice');
	await vi.advanceTimersByTimeAsync(1100);
	expect(viewer.roster().alice?.name).toBe('alice');
	await host.tracker.leave(ws, host.platform);
	expect(viewer.roster()).not.toHaveProperty('alice');
});

async function holdRecovery(subscriber) {
	const read = client.redis.hgetall.bind(client.redis);
	const captured = Promise.withResolvers(), resume = Promise.withResolvers();
	const calls = vi.spyOn(client.redis, 'hgetall').mockImplementationOnce(async key => {
		const snapshot = await read(key);
		captured.resolve();
		await resume.promise;
		return snapshot;
	});
	subscriber.listeners.get(SUBSCRIBER_RESTORED)();
	await captured.promise;
	return { resume, calls };
}

it('retains pending changes if the recovered state cannot be sent', async () => {
	const viewer = worker({ binary: false, topicThrottle: 60000 });
	await viewer.join('local');
	const subscriber = client._pubsubHandlers.find(h => h.channels.has(client.key('presence:events:room')));
	const peer = worker();
	await peer.join('fresh');
	const publish = vi.spyOn(viewer.platform, 'publish').mockImplementationOnce(() => { throw new Error('unavailable'); });
	subscriber.listeners.get(SUBSCRIBER_RESTORED)();
	await vi.advanceTimersByTimeAsync(0);
	expect(publish.mock.calls[0][1]).toBe('state');
	expect(viewer.roster().fresh.name).toBe('fresh');
});

it('replaces buffered changes on recovery without losing other rooms or fresh transient updates', async () => {
	const options = { transient: ['typing'], topicThrottle: 60000 };
	const viewer = worker(options);
	const local = await viewer.join('local');
	const subscriber = client._pubsubHandlers.find(h => h.channels.has(client.key('presence:events:room')));
	viewer.tracker.flushDiffs();
	viewer.platform.reset();
	const host = worker(options);
	const out = await host.join('out');
	const back = await host.join('back', 'Old');
	const keep = await host.join('keep');
	await host.tracker.leave(back, host.platform);
	const channel = client.key('presence:events:room');
	subscriber.channels.delete(channel);
	await host.tracker.leave(out, host.platform);
	await host.join('back', 'Live');
	await host.tracker.update(keep, 'room', { color: 'fresh' }, host.platform);
	subscriber.channels.add(channel);
	const { resume } = await holdRecovery(subscriber);
	await viewer.tracker.join(local, 'other', viewer.platform);
	await host.tracker.update(keep, 'room', { typing: true }, host.platform);
	resume.resolve();
	await vi.advanceTimersByTimeAsync(0);
	const state = viewer.platform.published.find(f => f.event === 'state').data;
	expect(state).toEqual({
		local: { id: 'local', name: 'local' },
		back: { id: 'back', name: 'Live' },
		keep: { id: 'keep', name: 'keep', color: 'fresh' }
	});
	viewer.tracker.flushDiffs();
	const diffs = viewer.platform.published.filter(f => f.event === 'diff');
	expect(diffs.find(f => f.topic === ROOM)?.data).toEqual({ joins: {}, leaves: {}, updates: { keep: { typing: true } } });
	expect(diffs.find(f => f.topic === '__presence:other')?.data.joins.local.id).toBe('local');
});

it('reads a fresh roster once if too many distinct changes arrive during recovery', async () => {
	const viewer = worker();
	await viewer.join('local');
	const channel = client.key('presence:events:room');
	const subscriber = client._pubsubHandlers.find(h => h.channels.has(channel));
	const host = worker();
	const out = await host.join('out');
	const { resume, calls: reads } = await holdRecovery(subscriber);
	await host.tracker.leave(out, host.platform);
	for (let i = 0; i < 4200; i++) {
		await client.redis.publish(channel, JSON.stringify({
			instanceId: 'other', topic: 'room', event: 'leave', payload: { key: 'old' + i, data: {} }
		}));
	}
	resume.resolve();
	await vi.advanceTimersByTimeAsync(0);
	expect(reads).toHaveBeenCalledTimes(2);
	const states = viewer.platform.published.filter(f => f.event === 'state');
	expect(states.map(f => f.data)).toEqual([{ local: { id: 'local', name: 'local' } }]);
});

it('keeps changes delivered while the reconnect roster is in flight', async () => {
	const viewer = worker({ transient: ['typing'] });
	const local = await viewer.join('local');
	const subscriber = client._pubsubHandlers.find(h => h.channels.has(client.key('presence:events:room')));
	const peer = worker({ transient: ['typing'] });
	const old = await peer.join('gone');
	const keep = await peer.join('keep');
	await peer.join('erased');
	await peer.join('back', 'Old');
	viewer.tracker.flushDiffs();
	viewer.platform.reset();

	const { resume, calls } = await holdRecovery(subscriber);
	await peer.tracker.leave(old, peer.platform);
	expect(await peer.tracker.purgeUser(null, 'erased')).toBe(1);
	expect(await peer.tracker.purgeUser(null, 'back')).toBe(1);
	await peer.join('back', 'New');
	const added = await peer.join('new');
	await peer.tracker.update(added, 'room', { color: 'blue', typing: true }, peer.platform);
	await viewer.tracker.update(local, 'room', { color: 'green' }, viewer.platform);
	for (let i = 0; i < 10; i++) {
		await peer.tracker.update(keep, 'room', { value: i, typing: true }, peer.platform);
		viewer.tracker.flushDiffs();
	}
	const reads = calls.mock.calls.length;
	resume.resolve();
	await vi.advanceTimersByTimeAsync(0);
	const states = viewer.platform.published.filter(f => f.event === 'state');
	expect(states).toHaveLength(1);
	expect(states[0].data).toEqual({
		local: { id: 'local', name: 'local', color: 'green' },
		keep: { id: 'keep', name: 'keep', value: 9 },
		back: { id: 'back', name: 'New' },
		new: { id: 'new', name: 'new', color: 'blue' }
	});
	expect(calls.mock.calls.length).toBe(reads);
});

describe.each([0, 5000])('a join that follows an erasure (grace %i)', grace => {
	it('survives the announcement that arrives after it', async () => {
		const { peer: host, parked, ready } = delayed(announcesErasure, { grace });
		const first = await host.join('alice', 'Old');
		ready();
		const eraser = worker({ grace });
		await eraser.join('bob');
		expect(await eraser.tracker.purgeUser(null, 'alice')).toBe(1);
		const release = await parked;
		await host.tracker.leave(first, host.platform);
		const again = await host.join('alice', 'New');
		release();
		await vi.advanceTimersByTimeAsync(2500);
		expect(again.isSubscribed(ROOM)).toBe(true);
		expect(host.tracker.metrics().totalOnline).toBe(1);
		expect(host.roster().alice).toEqual({ id: 'alice', name: 'New' });
		expect(eraser.roster().alice).toEqual({ id: 'alice', name: 'New' });
		expect(await eraser.tracker.list('room')).toContainEqual({ id: 'alice', name: 'New' });
		expect(host.tracker._consistencyAuditor.runOnce()).toEqual([]);
	});

	it.each(['Alice', 'Renamed'])('retires only the older tab of the same worker (second tab named %s)', async name => {
		const { peer: host, parked, ready } = delayed(announcesErasure, { grace });
		const first = await host.join('alice', 'Alice');
		ready();
		const eraser = worker({ grace });
		await eraser.join('bob');
		await host.tracker.update(first, 'room', { color: 'before' }, host.platform);
		expect(host.roster().alice).toEqual({ id: 'alice', name: 'Alice', color: 'before' });
		expect(await eraser.tracker.purgeUser(null, 'alice')).toBe(1);
		const release = await parked;
		// The erased tab is still connected, so this join finds a local member.
		const second = await host.join('alice', name);
		expect(await eraser.tracker.list('room')).toContainEqual({ id: 'alice', name });
		release();
		host.platform.reset();
		eraser.platform.reset();
		await vi.advanceTimersByTimeAsync(2500);
		expect(first.isSubscribed(ROOM)).toBe(false);
		expect(second.isSubscribed(ROOM)).toBe(true);
		for (const { platform, roster } of [host, eraser]) {
			expect(roster().alice).toEqual({ id: 'alice', name });
			expect(JSON.stringify(platform.published)).not.toContain('before');
		}
		await host.tracker.leave(second, host.platform);
		expect(eraser.roster()).not.toHaveProperty('alice');
		expect(await eraser.tracker.list('room')).toEqual([{ id: 'bob', name: 'bob' }]);
	});

	it('removes its row when only the erased tab is left', async () => {
		const { peer: host, parked, ready } = delayed(announcesErasure, { grace });
		const first = await host.join('alice', 'Old');
		ready();
		const eraser = worker({ grace });
		await eraser.join('bob');
		await eraser.tracker.purgeUser(null, 'alice');
		const release = await parked;
		const second = await host.join('alice', 'New');
		await host.tracker.leave(second, host.platform);
		release();
		await vi.advanceTimersByTimeAsync(1500);
		expect(first.isSubscribed(ROOM)).toBe(false);
		expect(eraser.roster()).not.toHaveProperty('alice');
		expect(await eraser.tracker.list('room')).toEqual([{ id: 'bob', name: 'bob' }]);
		expect(host.tracker.metrics().totalOnline).toBe(0);
	});
});

it.each(['PRESENCE_FINALIZE', 'HGETALL'])('completes a join that an erasure overtakes before its %s', async step => {
	const a = worker(), b = worker();
	await a.join('bob');
	await b.join('dan');
	const paused = Promise.withResolvers(), resume = Promise.withResolvers();
	const method = step === 'HGETALL' ? 'hgetall' : 'eval';
	const run = client.redis[method].bind(client.redis);
	const spy = vi.spyOn(client.redis, method).mockImplementation(async (...args) => {
		if (step === 'HGETALL' || args[0].includes(step)) {
			spy.mockRestore();
			paused.resolve();
			await resume.promise;
		}
		return run(...args);
	});
	const joining = b.join('alice');
	await paused.promise;
	await a.tracker.purgeUser(null, 'alice');
	resume.resolve();
	const ws = await joining;
	expect(ws.isSubscribed(ROOM)).toBe(true);
	expect(await a.tracker.list('room')).toContainEqual({ id: 'alice', name: 'alice' });
	expect(a.roster()).toHaveProperty('alice');
	expect(b.roster()).toHaveProperty('alice');
	expect(b.tracker._consistencyAuditor.runOnce()).toEqual([]);
});

describe('a delayed heartbeat from before the erasure', () => {
	// Replies about the roster row take longer than the peer frames around them.
	async function scene() {
		const { peer: viewer, parked, ready } = delayed(frame => frame.event === 'heartbeat' && frame.payload.alice);
		await viewer.join('bob');
		ready();
		const host = worker();
		await host.join('alice', 'Old');
		await vi.advanceTimersByTimeAsync(1000);
		const release = await parked;
		await viewer.tracker.purgeUser(null, 'alice');
		const read = client.redis.hget.bind(client.redis);
		vi.spyOn(client.redis, 'hget').mockImplementation(async (key, field) => {
			const value = await read(key, field);
			if (key === client.key('presence:topic:{room}')) await new Promise(resolve => setTimeout(resolve, 80));
			return value;
		});
		return { viewer, host, release };
	}

	it('does not hide a join that arrives right behind it', async () => {
		const { viewer, host, release } = await scene();
		release();
		await vi.advanceTimersByTimeAsync(20);
		expect(viewer.roster()).not.toHaveProperty('alice');
		await host.join('alice', 'New');
		await vi.advanceTimersByTimeAsync(100);
		expect(viewer.roster().alice).toEqual({ id: 'alice', name: 'New' });
		release();
		expect(viewer.roster().alice).toEqual({ id: 'alice', name: 'New' });
	});

	it('does not bring a member back that joined again and left', async () => {
		const { viewer, host, release } = await scene();
		const again = await host.join('alice', 'New');
		await host.tracker.leave(again, host.platform);
		release();
		await vi.advanceTimersByTimeAsync(200);
		expect(viewer.roster()).not.toHaveProperty('alice');
	});
});

it('ignores an announcement overtaken by the join that followed the erasure', async () => {
	const { peer: viewer, parked, ready } = delayed(announcesErasure);
	await viewer.join('bob');
	ready();
	const host = worker(), eraser = worker();
	await host.join('alice', 'Old');
	await eraser.tracker.purgeUser(null, 'alice');
	const release = await parked;
	await host.join('alice', 'New');
	release();
	expect(viewer.roster().alice).toEqual({ id: 'alice', name: 'New' });
});

it('keeps members that joined again in the heartbeats of a large room', async () => {
	const limits = { maxEnvelopeBytes: 512 }, ids = Array.from({ length: 12 }, (_, i) => 'member' + i);
	const viewer = worker(limits), host = worker(limits);
	await viewer.join('bob');
	for (const id of ids) await host.join(id);
	for (const id of ids.slice(0, 8)) await viewer.tracker.purgeUser(null, id);
	for (const id of ids.slice(0, 8)) await host.join(id);
	viewer.platform.reset();
	const publish = vi.spyOn(client.redis, 'publish');
	await vi.advanceTimersByTimeAsync(1000);
	const sizes = publish.mock.calls.filter(([, wire]) => wire.includes('"heartbeat"')).map(([, wire]) => Buffer.byteLength(wire));
	expect(sizes.length).toBeGreaterThan(2);
	expect(Math.max(...sizes)).toBeLessThanOrEqual(512);
	expect(Object.keys(viewer.roster()).sort()).toEqual([...ids, 'bob'].sort());
});

it('erases its own members of topics that have no trace left in Redis', async () => {
	const duplicate = client.duplicate;
	const held = holdFrames(client, announcesErasure);
	const host = worker({ heartbeat: 60000, ttlSeconds: 2, grace: 60000 });
	const live = await host.join('alice');
	const dropped = mockWs({ id: 'alice', name: 'alice' });
	await host.tracker.join(dropped, 'other', host.platform);
	await host.tracker.hooks.close(dropped, { platform: host.platform, code: 1006 });
	await host.join('bob');
	client.duplicate = duplicate;
	const eraser = worker({ ttlSeconds: 2 });
	expect(await eraser.tracker.purgeUser(null, 'alice')).toBe(2);
	expect(held.frames).toHaveLength(2);
	// The receipts expire as well, and this worker's next heartbeat is far off.
	await vi.advanceTimersByTimeAsync(4001);
	for (const key of (await client.redis.scan('0'))[1]) expect(await client.redis.hgetall(key)).toEqual({});
	// Even if this worker's wall clock stepped backwards below joined, local purge still retires alice.
	vi.setSystemTime(Date.now() - 120_000);
	expect(host.tracker.metrics().totalOnline).toBe(2);
	expect(await host.tracker.purgeUser('tenant', 'alice')).toBe(0);
	expect(host.tracker.metrics().totalOnline).toBe(2);
	expect(await host.tracker.purgeUser(null, 'alice')).toBe(0);
	expect(host.tracker.metrics().totalOnline).toBe(1);
	expect(live.isSubscribed(ROOM)).toBe(false);
	expect(host.roster()).not.toHaveProperty('alice');
	expect(host.tracker._consistencyAuditor.runOnce()).toEqual([]);
	host.platform.reset();
	await vi.advanceTimersByTimeAsync(60000);
	expect(JSON.stringify(host.platform.published)).not.toContain('alice');
});

it.each(['leave', 'close'])('shows the departure of a held member whose returning tab goes again at once (%s)', async how => {
	const host = worker({ grace: 5000 }), viewer = worker();
	await host.join('bob');
	await viewer.join('eve');
	await host.join('alice', 'Old');
	await host.tracker.purgeUser(null, 'alice');
	const back = await host.join('alice', 'New');
	await host.tracker.hooks.close(back, { platform: host.platform, code: 1006 });
	expect([host, viewer].map(server => server.roster().alice?.name)).toEqual(['New', 'New']);
	const ws = mockWs({ id: 'alice', name: 'New' });
	const joining = host.tracker.join(ws, 'room', host.platform).catch(error => error);
	if (how === 'leave') await host.tracker.leave(ws, host.platform, 'room');
	else await host.tracker.hooks.close(ws, { platform: host.platform, code: 1000, leave: true });
	await joining;
	for (const server of [host, viewer]) expect(server.roster()).not.toHaveProperty('alice');
	expect((await host.tracker.list('room')).map(user => user.id).sort()).toEqual(['bob', 'eve']);
});

it('ends a hold whose erasure announcement was missed', async () => {
	const { peer: host, parked, ready } = delayed(announcesErasure, { grace: 60000 });
	const alice = await host.join('alice');
	await host.join('bob');
	await host.tracker.hooks.close(alice, { platform: host.platform, code: 1006 });
	ready();
	await worker().tracker.purgeUser(null, 'alice');
	await parked;
	await vi.advanceTimersByTimeAsync(1100);
	expect(host.roster()).not.toHaveProperty('alice');
	host.platform.reset();
	await vi.advanceTimersByTimeAsync(3000);
	expect(Object.keys(host.roster())).toEqual(['bob']);
});

it('does not restore a member that was erased while its rows were missing', async () => {
	const { peer: host, ready } = delayed(announcesErasure);
	await host.join('alice');
	await host.join('bob');
	ready();
	const eraser = worker();
	await eraser.join('eve');
	await eraser.tracker.purgeUser(null, 'alice');
	await vi.advanceTimersByTimeAsync(1500);
	expect((await eraser.tracker.list('room')).map(user => user.id).sort()).toEqual(['bob', 'eve']);
	expect(host.roster()).not.toHaveProperty('alice');
	expect(host.tracker.metrics().totalOnline).toBe(1);
	expect(host.tracker._consistencyAuditor.runOnce()).toEqual([]);
});

it('orders an erasure by a worker whose clock runs behind', async () => {
	const eraser = worker(), host = worker();
	await eraser.join('bob');
	vi.setSystemTime(Date.now() + 60_000);
	await host.join('alice', 'Old');
	vi.setSystemTime(Date.now() - 120_000);
	await eraser.tracker.purgeUser(null, 'alice');
	expect(host.tracker.metrics().totalOnline).toBe(0);
	await host.join('alice', 'New');
	await vi.advanceTimersByTimeAsync(1500);
	expect(eraser.roster().alice).toEqual({ id: 'alice', name: 'New' });
});

it.each([
	{ event: 'leave', payload: { key: 'bob', data: null, erased: 'soon' } },
	{ event: 'join', payload: { key: 'bob', data: { id: 'bob' }, joined: {}, erased: 1 } },
	{ event: 'heartbeat', payload: { bob: { id: 'bob' } }, joined: 'x' },
	{ event: 'heartbeat', payload: { bob: { id: 'bob' } }, joined: null }
])('ignores malformed stamps in $event frames', async frame => {
	const a = worker();
	const bob = await a.join('bob');
	await client.redis.publish(client.key('presence:events:room'), JSON.stringify({ instanceId: 'other', topic: 'room', ...frame }));
	await vi.advanceTimersByTimeAsync(1500);
	expect(bob.isSubscribed(ROOM)).toBe(true);
	expect(a.roster()).toHaveProperty('bob');
});

it.each(['join', 'updated', 'fields'])('does not let a rejected incarnation poison the departure fence (%s)', async event => {
	const viewer = worker(), host = worker();
	await viewer.join('bob');
	const remote = await host.join('alice', 'Remote');
	const local = await viewer.join('alice', 'Local');
	const pending = client.key('presence:pending:{room}');
	const metadata = JSON.parse(await client.redis.hget(pending, 'alice'));
	const payload = event === 'fields'
		? { key: 'alice', durable: { color: 'red' }, transient: {} }
		: { key: 'alice', data: { id: 'alice', name: 'Ghost' }, identity: true };
	await client.redis.publish(client.key('presence:events:room'), JSON.stringify({
		instanceId: 'forged', topic: 'room', event,
		payload: { ...payload, joined: metadata.joined + 100, incarnation: metadata.epoch + '-stale', revision: 999 }
	}));
	expect(viewer.roster().alice).toEqual({ id: 'alice', name: 'Local' });
	await host.tracker.leave(remote, host.platform);
	await viewer.tracker.leave(local, viewer.platform);
	expect(viewer.roster()).not.toHaveProperty('alice');
});

it('retains the erasure watermark after the receipt is removed', async () => {
	const viewer = worker(), host = worker(), next = worker();
	await viewer.join('bob');
	await host.join('alice', 'Old');
	const now = Date.now();
	vi.setSystemTime(now + 60_000);
	expect(await viewer.tracker.purgeUser(null, 'alice')).toBe(1);
	const pending = client.key('presence:pending:{room}');
	const fields = await client.redis.hgetall(pending);
	const receipt = Object.keys(fields).find(key => key.startsWith('__conn:erase:'));
	expect(receipt).toBeDefined();
	expect(Number(await client.redis.hget(pending, '__conn:left'))).toBeGreaterThan(0);
	await client.redis.hdel(pending, receipt);
	vi.setSystemTime(now - 60_000);
	await next.join('alice', 'Fresh');
	expect(viewer.roster().alice).toEqual({ id: 'alice', name: 'Fresh' });
});

it('accepts a slower worker rejoin after an erasure', async () => {
	const viewer = worker(), host = worker(), next = worker();
	await viewer.join('bob');
	await host.join('alice', 'Old');
	const now = Date.now();
	vi.setSystemTime(now + 60_000);
	expect(await viewer.tracker.purgeUser(null, 'alice')).toBe(1);
	vi.setSystemTime(now - 60_000);
	await next.join('alice', 'Fresh');
	expect(viewer.roster().alice).toEqual({ id: 'alice', name: 'Fresh' });
});

it('retires an older erased tab when a second tab rejoins before the erasure leave arrives', async () => {
	const { peer: host, ready } = delayed(announcesErasure, { heartbeat: 60000 });
	const tab1 = await host.join('alice', 'Old');
	ready();
	const eraser = worker();
	await eraser.join('bob');
	expect(await eraser.tracker.purgeUser(null, 'alice')).toBe(1);
	// Erasure leave is parked and never arrives; tab2 joins on the same worker.
	const tab2 = await host.join('alice', 'New');
	expect(tab1.isSubscribed(ROOM)).toBe(false);
	expect(tab2.isSubscribed(ROOM)).toBe(true);
	expect(host.tracker.metrics().totalOnline).toBe(1);
	// When tab2 leaves, alice leaves completely.
	await host.tracker.leave(tab2, host.platform);
	expect(host.tracker.metrics().totalOnline).toBe(0);
	expect((await eraser.tracker.list('room')).map(u => u.id)).toEqual(['bob']);
});

it('rejects forged string or non-integer joined stamps in heartbeat frames after erasure', async () => {
	const a = worker(), b = worker();
	await a.join('bob');
	await b.join('alice');
	await a.tracker.purgeUser(null, 'alice');
	a.platform.reset();
	await client.redis.publish(client.key('presence:events:room'), JSON.stringify({
		instanceId: 'forged', topic: 'room', event: 'heartbeat',
		payload: { alice: { id: 'alice', name: 'Ghost' } },
		joined: { alice: '9999999999999999' }
	}));
	expect(a.roster()).not.toHaveProperty('alice');
});

it('restores missing rows on the first probing heartbeat after an outage with a shared breaker', async () => {
	const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 500, probeConcurrency: 1 });
	const host = worker({ breaker, heartbeat: 1000, ttlSeconds: 2 });
	const observer = worker({ heartbeat: 1000, ttlSeconds: 2 });
	await host.join('alice');
	await observer.join('bob');
	// Simulate Redis data loss + breaker open -> half-open probe on next tick.
	const [, allKeys] = await client.redis.scan('0');
	if (allKeys.length) await client.redis.del(...allKeys);
	breaker.failure(new Error('down'));
	expect(breaker.state).toBe('broken');
	await vi.advanceTimersByTimeAsync(600);
	expect(breaker.state).toBe('probing');
	await vi.advanceTimersByTimeAsync(500);
	// Probing heartbeat completes, closes breaker, and immediately confirms/restores alice.
	expect(breaker.state).toBe('healthy');
	expect((await observer.tracker.list('room')).map(u => u.id)).toContain('alice');
});

it('expires an unwritten grace hold when the shared circuit breaker is open at close', async () => {
	const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60_000 });
	const a = worker({ breaker, grace: 500, heartbeat: 200 });
	const b = worker({ heartbeat: 200 });
	const alice = await a.join('alice');
	await b.join('bob');
	breaker.failure(new Error('redis down'));
	expect(breaker.state).toBe('broken');
	await a.tracker.hooks.close(alice, { platform: a.platform, code: 1006 });
	breaker.reset();
	await vi.advanceTimersByTimeAsync(700);
	expect(b.roster()).not.toHaveProperty('alice');
	expect((await b.tracker.list('room')).map(u => u.id)).toEqual(['bob']);
});

it('does not trip the shared breaker when an erasure leave exceeds maxEnvelopeBytes', async () => {
	const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60_000 });
	const a = worker({ breaker, maxEnvelopeBytes: 64 });
	await a.join('alice');
	const err = await a.tracker.purgeUser(null, 'alice').catch(e => e);
	expect(err).toMatchObject({ code: 'ERASURE_INCOMPLETE', removed: 1 });
	expect(breaker.state).toBe('healthy');
});

it('carries joined on field updates after an erasure so peers accept updates on the rejoin', async () => {
	const a = worker(), b = worker();
	await a.join('bob');
	await b.join('alice', 'Old');
	await a.tracker.purgeUser(null, 'alice');
	const alice = await b.join('alice', 'New');
	await b.tracker.update(alice, 'room', { status: 'typing' }, b.platform);
	expect(a.roster().alice).toMatchObject({ id: 'alice', name: 'New', status: 'typing' });
});

it('retires a stale local membership when a peer rejoin overtakes the erasure announcement', async () => {
	const { peer: host, parked, ready } = delayed(announcesErasure);
	const oldTab = await host.join('alice', 'Old');
	await host.join('bob');
	ready();
	const eraser = worker();
	const rejoiner = worker();
	await eraser.join('eve');
	expect(await eraser.tracker.purgeUser(null, 'alice')).toBe(1);
	const release = await parked;
	// Peer rejoin arrives on host before the parked erasure LEAVE.
	await rejoiner.join('alice', 'Rejoined');
	expect(oldTab.isSubscribed(ROOM)).toBe(false);
	expect(host.tracker.metrics().totalOnline).toBe(1);
	expect(host.roster().alice).toEqual({ id: 'alice', name: 'Rejoined' });
	// Late erasure announcement must not drop the peer's rejoined entry.
	release();
	expect(host.roster().alice).toEqual({ id: 'alice', name: 'Rejoined' });
	expect(host.tracker._consistencyAuditor.runOnce()).toEqual([]);
});

it('does not evict a live peer rejoin when a heartbeat discovers an erased hold', async () => {
	const duplicate = client.duplicate;
	const held = holdFrames(client, frame => frame.payload?.key === 'alice');
	const host = worker({ grace: 60000 });
	const alice = await host.join('alice', 'Old');
	await host.join('bob');
	await host.tracker.hooks.close(alice, { platform: host.platform, code: 1006 });
	client.duplicate = duplicate;
	const peer = worker();
	await peer.join('eve');
	expect(await peer.tracker.purgeUser(null, 'alice')).toBe(1);
	await peer.join('alice', 'Rejoined');
	// Host missed both the erasure leave and the peer rejoin; its heartbeat
	// reads the receipt and sees alice is publicly visible again in Redis.
	expect(held.frames.length).toBeGreaterThanOrEqual(2);
	host.platform.reset();
	await vi.advanceTimersByTimeAsync(1100);
	const leaves = host.platform.published
		.filter(f => f.topic === ROOM && f.event === 'diff' && f.data?.leaves?.alice !== undefined);
	expect(leaves).toEqual([]);
	expect(await peer.tracker.list('room')).toContainEqual({ id: 'alice', name: 'Rejoined' });
});

it('preserves metadata.after across CONFIRM_MEMBER_SCRIPT so a subsequent worker stamps its join', async () => {
	const host = worker({ heartbeat: 1000, ttlSeconds: 5 });
	const peer = worker({ heartbeat: 1000, ttlSeconds: 5 });
	await host.join('alice', 'Old');
	await peer.join('bob');
	await peer.tracker.purgeUser(null, 'alice');
	await host.join('alice', 'After1');
	// Wipe Redis (e.g. restart without persistence); heartbeat restores alice via CONFIRM_MEMBER_SCRIPT.
	const [, allKeys] = await client.redis.scan('0');
	if (allKeys.length) await client.redis.del(...allKeys);
	await vi.advanceTimersByTimeAsync(1100);
	const pendingRaw = await client.redis.hget(client.key('presence:pending:{room}'), 'alice');
	expect(pendingRaw).toBeTruthy();
	const metadata = JSON.parse(pendingRaw);
	expect(Number(metadata.after)).toBeGreaterThan(0);
	// A new worker joining alice reads metadata.after and includes joined in its heartbeat.
	await peer.join('alice', 'After2');
	const publish = vi.spyOn(client.redis, 'publish');
	await vi.advanceTimersByTimeAsync(1100);
	const heartbeats = publish.mock.calls
		.filter(([, wire]) => wire.includes('"heartbeat"'))
		.map(([, wire]) => JSON.parse(wire))
		.filter(f => f.payload?.alice);
	expect(heartbeats.some(f => f.joined && Number.isSafeInteger(f.joined.alice))).toBe(true);
});

it('omits erased PII from an in-flight sync when a peer rejoin overtakes the erasure leave', async () => {
	const { peer: host, parked, ready } = delayed(announcesErasure, { topicThrottle: 0 });
	const oldTab = await host.join('alice', 'Old');
	await host.join('bob');
	await host.tracker.update(oldTab, 'room', { color: 'before' }, host.platform);
	expect(host.roster().alice).toEqual({ id: 'alice', name: 'Old', color: 'before' });
	ready();
	const eraser = worker();
	const rejoiner = worker();
	await eraser.join('eve');

	// Pause an observer sync() right after its pre-erasure HGETALL resolves.
	const hgetallGate = Promise.withResolvers();
	const hgetallPaused = Promise.withResolvers();
	const origHgetall = client.redis.hgetall.bind(client.redis);
	const spy = vi.spyOn(client.redis, 'hgetall').mockImplementationOnce(async (key) => {
		const res = await origHgetall(key);
		hgetallPaused.resolve();
		await hgetallGate.promise;
		return res;
	});
	const viewerWs = mockWs({ id: 'viewer' });
	const syncing = host.tracker.sync(viewerWs, 'room', host.platform);
	await hgetallPaused.promise;
	spy.mockRestore();

	expect(await eraser.tracker.purgeUser(null, 'alice')).toBe(1);
	const release = await parked;
	// Peer rejoin carrying payload.erased arrives on host before the delayed erasure leave.
	await rejoiner.join('alice', 'New');
	host.tracker.flushDiffs();

	hgetallGate.resolve();
	await syncing;
	const stateFrame = host.platform.sent.find(f => f.ws === viewerWs && f.topic === ROOM && f.event === 'state');
	expect(stateFrame).toBeDefined();
	// The rejoin was broadcast before this viewer heard live changes.
	expect(stateFrame.data.alice).toEqual({ id: 'alice', name: 'New' });
	expect(JSON.stringify(stateFrame.data)).not.toContain('before');

	release();
	expect(host.roster().alice).toEqual({ id: 'alice', name: 'New' });
});

it('omits erased PII from an in-flight sync when a local rejoin overtakes the erasure leave', async () => {
	const { peer: host, parked, ready } = delayed(announcesErasure, { topicThrottle: 0 });
	const oldTab = await host.join('alice', 'Old');
	await host.join('bob');
	await host.tracker.update(oldTab, 'room', { color: 'before' }, host.platform);
	expect(host.roster().alice).toEqual({ id: 'alice', name: 'Old', color: 'before' });
	ready();
	const eraser = worker();
	await eraser.join('eve');

	// Pause an observer sync() right after its pre-erasure HGETALL resolves.
	const hgetallGate = Promise.withResolvers();
	const hgetallPaused = Promise.withResolvers();
	const origHgetall = client.redis.hgetall.bind(client.redis);
	const spy = vi.spyOn(client.redis, 'hgetall').mockImplementationOnce(async (key) => {
		const res = await origHgetall(key);
		hgetallPaused.resolve();
		await hgetallGate.promise;
		return res;
	});
	const viewerWs = mockWs({ id: 'viewer' });
	const syncing = host.tracker.sync(viewerWs, 'room', host.platform);
	await hgetallPaused.promise;
	spy.mockRestore();

	expect(await eraser.tracker.purgeUser(null, 'alice')).toBe(1);
	const release = await parked;
	// Local rejoin on host receives reply[8] receipt and commits before the delayed erasure leave.
	await host.join('alice', 'Old');
	host.tracker.flushDiffs();

	hgetallGate.resolve();
	await syncing;
	const stateFrame = host.platform.sent.find(f => f.ws === viewerWs && f.topic === ROOM && f.event === 'state');
	expect(stateFrame).toBeDefined();
	// The rejoin was broadcast before this viewer heard live changes.
	expect(stateFrame.data.alice).toEqual({ id: 'alice', name: 'Old' });
	expect(JSON.stringify(stateFrame.data)).not.toContain('before');

	release();
	expect(host.roster().alice).toEqual({ id: 'alice', name: 'Old' });
});

it.each(['erased', 'joined again elsewhere'])('keeps the old data of a member who was %s out of a roster when an old tab updates before the erasure arrives', async state => {
	const duplicate = client.duplicate;
	const held = holdFrames(client, frame => announcesErasure(frame) || frame.payload?.data?.name === 'New');
	const host = worker({ topicThrottle: 0 });
	const oldTab = await host.join('alice', 'Old');
	await host.join('bob');
	client.duplicate = duplicate;
	const eraser = worker();
	expect(await eraser.tracker.purgeUser(null, 'alice')).toBe(1);
	if (state !== 'erased') await eraser.join('alice', 'New');
	const read = Promise.withResolvers(), hgetall = client.redis.hgetall.bind(client.redis);
	vi.spyOn(client.redis, 'hgetall').mockImplementationOnce(async key => {
		const rows = await hgetall(key);
		await read.promise;
		return rows;
	});
	const viewer = mockWs({ id: 'viewer' });
	const syncing = host.tracker.sync(viewer, 'room', host.platform);
	await vi.advanceTimersByTimeAsync(0);
	await host.tracker.update(oldTab, 'room', { color: 'red' }, host.platform);
	read.resolve();
	await syncing;
	const { data } = host.platform.sent.find(f => f.ws === viewer && f.event === 'state');
	expect(data).toEqual({ bob: { id: 'bob', name: 'bob' } });
	expect(host.tracker.metrics().totalOnline).toBe(1);
	held.releaseAll();
	expect(host.roster().alice).toEqual(state === 'erased' ? undefined : { id: 'alice', name: 'New' });
});
