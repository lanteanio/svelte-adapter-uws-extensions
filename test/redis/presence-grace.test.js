import { afterEach, describe, expect, it, vi } from 'vitest';
import { createPresence } from '../../src/redis/presence.js';
import { mockRedisClient } from '../../src/testing/mock-redis.js';
import { mockWs } from '../../src/testing/mock-ws.js';
import { mockPlatform } from '../../src/testing/mock-platform.js';
import * as connection from 'svelte-adapter-uws/connection';
import { holdsOnClose } from '../../src/shared/close-codes.js';
const LEAVE_CLOSE_CODE = Reflect.get(connection, 'LEAVE_CLOSE_CODE') ?? 4410;
const REVOKED_CLOSE_CODE = Reflect.get(connection, 'REVOCATION_CLOSE_CODE') ?? 4403;

const trackers = [];
afterEach(() => {
	for (const tracker of trackers.splice(0)) tracker.destroy();
	vi.useRealTimers();
});

/**
 * Two instances on one Redis. Bob watches the room on instance B, Carol on
 * instance A, so both instances' subscribers see every diff.
 */
async function cluster(extra = {}) {
	vi.useFakeTimers();
	const client = mockRedisClient();
	const options = { binary: false, heartbeat: 1000, grace: 5000, select: (u) => ({ id: u.id }), ...extra };
	const a = createPresence(client, options), b = createPresence(client, options);
	trackers.push(a, b);
	const pa = mockPlatform(), pb = mockPlatform();
	await b.join(mockWs({ id: 'bob' }), 'room', pb);
	await a.join(mockWs({ id: 'carol' }), 'room', pa);
	return { client, a, b, pa, pb };
}

/** Flush both instances' diff buffers and return every alice join or leave either published. */
function aliceDiffs({ a, b, pa, pb }) {
	a.flushDiffs(); b.flushDiffs();
	const seen = [];
	for (const [name, platform] of [['a', pa], ['b', pb]]) {
		for (const frame of platform.published) {
			if (frame.event !== 'diff') continue;
			if (frame.data.joins.alice) seen.push(name + ':join');
			if (frame.data.leaves.alice) seen.push(name + ':leave');
		}
	}
	return seen;
}
function reset({ a, b, pa, pb }) { a.flushDiffs(); b.flushDiffs(); pa.reset(); pb.reset(); }
const listed = async (tracker) => (await tracker.list('room')).some((entry) => entry.id === 'alice');

describe('presence grace', () => {
	it('holds a member through a drop and lets a reconnect on the same instance take it back silently', async () => {
		const c = await cluster();
		const dropped = mockWs({ id: 'alice' });
		await c.a.join(dropped, 'room', c.pa);
		reset(c);
		await c.a.hooks.close(dropped, { platform: c.pa, code: 1006 });
		await vi.advanceTimersByTimeAsync(2000);
		expect(await listed(c.b)).toBe(true);
		await c.a.join(mockWs({ id: 'alice' }), 'room', c.pa);
		await vi.advanceTimersByTimeAsync(10000);
		expect(aliceDiffs(c)).toEqual([]);
		expect(await listed(c.b)).toBe(true);
	});

	it('ends only an existing local hold, even when a peer still owns the same member', async () => {
		const c = await cluster();
		const dropped = mockWs({ id: 'alice' });
		await c.a.join(dropped, 'room', c.pa);
		expect(c.a.releaseHeld('room', 'alice')).toBe(false);
		await c.a.hooks.close(dropped, { platform: c.pa, code: 1006 });
		await c.b.join(mockWs({ id: 'alice' }), 'room', c.pb);
		expect(c.b.releaseHeld('room', 'alice')).toBe(false);
		expect(c.a.releaseHeld('room', 'alice')).toBe(true);
		expect(c.a.releaseHeld('room', 'alice')).toBe(false);
		await vi.advanceTimersByTimeAsync(5001);
		expect(await listed(c.b)).toBe(true);
	});

	it('sends the leave once the window runs out', async () => {
		const c = await cluster();
		const alice = mockWs({ id: 'alice' });
		await c.a.join(alice, 'room', c.pa);
		reset(c);
		await c.a.hooks.close(alice, { platform: c.pa, code: 1001 });
		await vi.advanceTimersByTimeAsync(4900);
		expect(aliceDiffs(c)).toEqual([]);
		expect(await listed(c.b)).toBe(true);
		await vi.advanceTimersByTimeAsync(200);
		expect(aliceDiffs(c).sort()).toEqual(['a:leave', 'b:leave']);
		expect(await listed(c.b)).toBe(false);
	});

	it('lets a reconnect on another instance take the member back with no leave or join', async () => {
		const c = await cluster();
		const alice = mockWs({ id: 'alice' });
		await c.a.join(alice, 'room', c.pa);
		reset(c);
		await c.a.hooks.close(alice, { platform: c.pa, code: 1012 });
		await vi.advanceTimersByTimeAsync(1000);
		await c.b.join(mockWs({ id: 'alice' }), 'room', c.pb);
		await vi.advanceTimersByTimeAsync(10000);
		expect(aliceDiffs(c)).toEqual([]);
		expect(await listed(c.a)).toBe(true);
		expect(await c.b.count('room')).toBe(3);
	});

	it('keeps renewing a held entry past its TTL until the window ends', async () => {
		const c = await cluster({ ttlSeconds: 1, heartbeat: 300, grace: 4000 });
		const alice = mockWs({ id: 'alice' });
		await c.a.join(alice, 'room', c.pa);
		reset(c);
		await c.a.hooks.close(alice, { platform: c.pa, code: 1000 });
		await vi.advanceTimersByTimeAsync(3000);
		expect(await listed(c.b)).toBe(true);
		await vi.advanceTimersByTimeAsync(2500);
		expect(await listed(c.b)).toBe(false);
	});

	it.each([
		['the client leave code', { code: LEAVE_CLOSE_CODE }],
		['a leave flag on a drop code', { code: 1006, leave: true }],
		['the revocation code', { code: REVOKED_CLOSE_CODE }],
		['a policy refusal', { code: 1008 }],
		['a try-again-later close', { code: 1013 }],
		['an application code', { code: 4000 }],
		['a context without a code', {}]
	])('leaves at once after %s', async (_label, close) => {
		const c = await cluster();
		const alice = mockWs({ id: 'alice' });
		await c.a.join(alice, 'room', c.pa);
		reset(c);
		await c.a.hooks.close(alice, { platform: c.pa, ...close });
		expect(aliceDiffs(c).sort()).toEqual(['a:leave', 'b:leave']);
		expect(await listed(c.b)).toBe(false);
	});

	it.each([
		['an explicit leave of every topic', (c, ws) => c.a.leave(ws, c.pa)],
		['an explicit leave of the topic', (c, ws) => c.a.leave(ws, c.pa, 'room')],
		['an unsubscribe', (c, ws) => c.a.hooks.unsubscribe(ws, 'room', { platform: c.pa })]
	])('leaves at once after %s', async (_label, leave) => {
		const c = await cluster();
		const alice = mockWs({ id: 'alice' });
		await c.a.join(alice, 'room', c.pa);
		reset(c);
		await leave(c, alice);
		expect(aliceDiffs(c).sort()).toEqual(['a:leave', 'b:leave']);
	});

	it('does not hold a connection whose selected data has no key field', async () => {
		const c = await cluster({ select: (u) => (u.id === 'alice' ? { name: 'Alice' } : { id: u.id }) });
		const anonymous = mockWs({ id: 'alice' });
		await c.a.join(anonymous, 'room', c.pa);
		reset(c);
		await c.a.hooks.close(anonymous, { platform: c.pa, code: 1006 });
		c.a.flushDiffs(); c.b.flushDiffs();
		const leaves = c.pb.published.filter((frame) => frame.event === 'diff' && Object.keys(frame.data.leaves).length > 0);
		expect(leaves).toHaveLength(1);
		expect(Object.keys(leaves[0].data.leaves)[0].startsWith('__conn:')).toBe(true);
	});

	it('leaves at once with the default window of 0', async () => {
		const c = await cluster({ grace: undefined });
		const alice = mockWs({ id: 'alice' });
		await c.a.join(alice, 'room', c.pa);
		reset(c);
		await c.a.hooks.close(alice, { platform: c.pa, code: 1006 });
		expect(aliceDiffs(c).sort()).toEqual(['a:leave', 'b:leave']);
	});

	it('keeps a member present while another of its connections stays, and holds it after the last', async () => {
		const c = await cluster();
		const tabs = [mockWs({ id: 'alice' }), mockWs({ id: 'alice' })];
		for (const tab of tabs) await c.a.join(tab, 'room', c.pa);
		reset(c);
		await c.a.hooks.close(tabs[0], { platform: c.pa, code: LEAVE_CLOSE_CODE });
		await c.a.hooks.close(tabs[1], { platform: c.pa, code: 1006 });
		await vi.advanceTimersByTimeAsync(1000);
		expect(aliceDiffs(c)).toEqual([]);
		expect(await listed(c.b)).toBe(true);
		await vi.advanceTimersByTimeAsync(4100);
		expect(aliceDiffs(c).sort()).toEqual(['a:leave', 'b:leave']);
	});

	it('does not hold an erased user', async () => {
		const c = await cluster();
		const alice = mockWs({ id: 'alice' });
		await c.a.join(alice, 'room', c.pa);
		await c.a.hooks.close(alice, { platform: c.pa, code: 1006 });
		expect(await c.a.purgeUser(null, 'alice')).toBe(1);
		reset(c);
		await vi.advanceTimersByTimeAsync(10000);
		expect(await listed(c.b)).toBe(false);
		const heartbeats = c.pa.published.filter((frame) => frame.event === 'heartbeat');
		expect(heartbeats.length).toBeGreaterThan(0);
		expect(heartbeats.some((frame) => 'alice' in frame.data)).toBe(false);
	});

	it('releases holds on clear without sending their leaves', async () => {
		const c = await cluster();
		const alice = mockWs({ id: 'alice' });
		await c.a.join(alice, 'room', c.pa);
		await c.a.hooks.close(alice, { platform: c.pa, code: 1006 });
		await c.a.clear();
		reset(c);
		const evals = vi.spyOn(c.client.redis, 'evalsha');
		await vi.advanceTimersByTimeAsync(10000);
		expect(evals).not.toHaveBeenCalled();
		expect(aliceDiffs(c)).toEqual([]);
	});

	it('holds an escaped __conn:-prefixed selected key across a drop and lets a reconnect reclaim it', async () => {
		const c = await cluster();
		const dropped = mockWs({ id: '__conn:1' });
		await c.a.join(dropped, 'room', c.pa);
		reset(c);
		await c.a.hooks.close(dropped, { platform: c.pa, code: 1006 });
		await vi.advanceTimersByTimeAsync(2000);
		expect((await c.b.list('room')).some((entry) => entry.id === '__conn:1')).toBe(true);
		await c.a.join(mockWs({ id: '__conn:1' }), 'room', c.pa);
		await vi.advanceTimersByTimeAsync(10000);
		c.a.flushDiffs();
		c.b.flushDiffs();
		const escapedDiffs = [...c.pa.published, ...c.pb.published].filter(
			(frame) => frame.event === 'diff' && ('__conn:user:__conn:1' in frame.data.joins || '__conn:user:__conn:1' in frame.data.leaves)
		);
		expect(escapedDiffs).toEqual([]);
		expect((await c.b.list('room')).some((entry) => entry.id === '__conn:1')).toBe(true);
	});

	it('releases a grace hold by its exact roster key', async () => {
		const c = await cluster();
		const plain = mockWs({ id: '__conn:1' });
		const nested = mockWs({ id: '__conn:user:__conn:1' });
		await c.a.join(plain, 'room', c.pa);
		await c.a.join(nested, 'room', c.pa);
		await c.a.hooks.close(plain, { platform: c.pa, code: 1006 });
		await c.a.hooks.close(nested, { platform: c.pa, code: 1006 });
		expect((await c.b.list('room')).map((entry) => entry.id).filter((id) => id.startsWith('__conn:')).sort()).toEqual(['__conn:1', '__conn:user:__conn:1']);

		expect(c.a.releaseHeld('room', '__conn:1')).toBe(false);
		expect(c.a.releaseHeld('room', '__conn:user:__conn:1')).toBe(true);
		expect(c.a.releaseHeld('room', '__conn:user:__conn:1')).toBe(false);
		expect((await c.b.list('room')).map((entry) => entry.id).filter((id) => id.startsWith('__conn:'))).toEqual(['__conn:user:__conn:1']);

		expect(c.a.releaseHeld('room', '__conn:user:__conn:user:__conn:1')).toBe(true);
		expect(c.a.releaseHeld('room', '__conn:user:__conn:user:__conn:1')).toBe(false);
		expect((await c.b.list('room')).map((entry) => entry.id).filter((id) => id.startsWith('__conn:'))).toEqual([]);
	});

	it('retires a cross-node hold on peer reconnect so a willful close on the peer leaves immediately', async () => {
		const c = await cluster({ grace: 10000, heartbeat: 500 });
		const dropped = mockWs({ id: 'alice' });
		await c.a.join(dropped, 'room', c.pa);
		reset(c);

		await c.a.hooks.close(dropped, { platform: c.pa, code: 1006 });
		expect(await c.client.redis.exists(c.client.key('presence:grace:{room}:alice'))).toBe(1);

		await vi.advanceTimersByTimeAsync(1000);
		const resumed = mockWs({ id: 'alice' });
		await c.b.join(resumed, 'room', c.pb);
		expect(aliceDiffs(c)).toEqual([]);
		expect(await c.client.redis.exists(c.client.key('presence:grace:{room}:alice'))).toBe(0);
		expect(await c.client.redis.hkeys(c.client.key('presence:user:{room}:alice'))).toHaveLength(1);

		await c.b.hooks.close(resumed, { platform: c.pb, code: LEAVE_CLOSE_CODE });
		expect(aliceDiffs(c).sort()).toEqual(['a:leave', 'b:leave']);
		expect(await listed(c.a)).toBe(false);
		expect(await listed(c.b)).toBe(false);

		reset(c);
		await vi.advanceTimersByTimeAsync(15000);
		expect(aliceDiffs(c)).toEqual([]);
		const heartbeatsA = c.pa.published.filter((frame) => frame.event === 'heartbeat');
		expect(heartbeatsA.length).toBeGreaterThan(0);
		expect(heartbeatsA.some((frame) => 'alice' in frame.data)).toBe(false);
	});

	it('does not resurrect or overwrite a peer-resumed member from the original worker heartbeat', async () => {
		const c = await cluster({ grace: 10000, heartbeat: 400, select: (u) => ({ id: u.id, name: u.name }) });
		const dropped = mockWs({ id: 'alice', name: 'Old' });
		await c.a.join(dropped, 'room', c.pa);
		reset(c);

		await c.a.hooks.close(dropped, { platform: c.pa, code: 1006 });
		const resumed = mockWs({ id: 'alice', name: 'New' });
		await c.b.join(resumed, 'room', c.pb);
		reset(c);

		await vi.advanceTimersByTimeAsync(1000);
		const heartbeatsA = c.pa.published.filter((frame) => frame.event === 'heartbeat');
		expect(heartbeatsA.length).toBeGreaterThan(0);
		// Carol's local heartbeat must drop the old hold. Bob's remote
		// heartbeat carries Alice's resumed identity to this worker.
		expect(heartbeatsA.filter(frame => frame.data.carol).map(frame => frame.data.alice)).toEqual([undefined, undefined]);
		expect(heartbeatsA.filter(frame => frame.data.alice).map(frame => frame.data.alice.name)).toEqual(['New', 'New']);
		const heartbeatsB = c.pb.published.filter((frame) => frame.event === 'heartbeat');
		expect(heartbeatsB.some((frame) => frame.data.alice?.name === 'New')).toBe(true);
	});

	it('keeps a held member in the holding worker heartbeats past the client maxAge without renewing its TTL', async () => {
		const c = await cluster({ ttlSeconds: 30, heartbeat: 5000, grace: 120000 });
		const alice = mockWs({ id: 'alice' });
		await c.a.join(alice, 'room', c.pa);
		reset(c);
		await c.a.hooks.close(alice, { platform: c.pa, code: 1006 });

		// Past the client's default 90 s maxAge sweep, which only a heartbeat refreshes.
		await vi.advanceTimersByTimeAsync(100000);
		const carried = c.pa.published.filter((frame) => frame.event === 'heartbeat' && frame.data.carol).map((frame) => 'alice' in frame.data);
		expect(carried.length).toBeGreaterThanOrEqual(19);
		expect(carried.every(Boolean)).toBe(true);
		expect(await listed(c.b)).toBe(true);
		// Redis still times the window from the close: a renewal would have
		// pushed the roster row back out to the 30 s TTL.
		const [ttl] = await c.client.redis.hpttl(c.client.key('presence:topic:{room}'), 'FIELDS', 1, 'alice');
		expect(ttl).toBeGreaterThan(0);
		expect(ttl).toBeLessThanOrEqual(20000);

		reset(c);
		await vi.advanceTimersByTimeAsync(20100);
		expect(aliceDiffs(c).sort()).toEqual(['a:leave', 'b:leave']);
		expect(await listed(c.b)).toBe(false);
		c.pa.reset();
		await vi.advanceTimersByTimeAsync(20000);
		const after = c.pa.published.filter((frame) => frame.event === 'heartbeat');
		expect(after.length).toBeGreaterThan(0);
		expect(after.some((frame) => 'alice' in frame.data)).toBe(false);
	});

	it('stops carrying a held member once a peer resumes it, after the last live member left the holder', async () => {
		vi.useFakeTimers();
		const client = mockRedisClient();
		const options = { binary: false, heartbeat: 400, grace: 10000, select: (u) => ({ id: u.id, name: u.name }) };
		const a = createPresence(client, options), b = createPresence(client, options);
		trackers.push(a, b);
		const pa = mockPlatform(), pb = mockPlatform();
		await b.join(mockWs({ id: 'bob' }), 'room', pb);
		const carol = mockWs({ id: 'carol' });
		const dropped = mockWs({ id: 'alice', name: 'Old' });
		await a.join(carol, 'room', pa);
		await a.join(dropped, 'room', pa);
		await a.hooks.close(dropped, { platform: pa, code: 1006 });
		await a.hooks.close(carol, { platform: pa, code: LEAVE_CLOSE_CODE });
		await vi.advanceTimersByTimeAsync(1000);
		expect(pa.published.some((frame) => frame.event === 'heartbeat' && frame.data.alice?.name === 'Old')).toBe(true);

		await b.join(mockWs({ id: 'alice', name: 'New' }), 'room', pb);
		a.flushDiffs(); b.flushDiffs(); pa.reset(); pb.reset();
		await vi.advanceTimersByTimeAsync(2000);
		expect(pa.published.some((frame) => frame.event === 'heartbeat' && 'alice' in frame.data)).toBe(false);
		expect(pb.published.some((frame) => frame.event === 'heartbeat' && frame.data.alice?.name === 'New')).toBe(true);

		// The hold kept the holder on the topic's event channel; its end releases it.
		const channel = client.key('presence:events:room');
		expect(await client.redis.publish(channel, '{}')).toBe(2);
		await vi.advanceTimersByTimeAsync(10000);
		expect(await client.redis.publish(channel, '{}')).toBe(1);
	});

	it('expires a held member on Redis at grace without heartbeat renewal when the holding worker stops', async () => {
		const c = await cluster({ ttlSeconds: 90, grace: 2000, heartbeat: 500 });
		const alice = mockWs({ id: 'alice' });
		await c.a.join(alice, 'room', c.pa);
		reset(c);

		await c.a.hooks.close(alice, { platform: c.pa, code: 1006 });
		// Simulate the disconnecting worker crashing before its grace timer runs.
		c.a.destroy();

		await vi.advanceTimersByTimeAsync(1000);
		expect(await listed(c.b)).toBe(true);

		await vi.advanceTimersByTimeAsync(1200);
		expect(await listed(c.b)).toBe(false);
	});

	it('lets a peer take back a held member after the holding worker stops', async () => {
		const c = await cluster({ ttlSeconds: 90, grace: 3000, heartbeat: 500 });
		const alice = mockWs({ id: 'alice' });
		await c.a.join(alice, 'room', c.pa);
		reset(c);

		await c.a.hooks.close(alice, { platform: c.pa, code: 1006 });
		c.a.destroy();

		await vi.advanceTimersByTimeAsync(1000);
		await c.b.join(mockWs({ id: 'alice' }), 'room', c.pb);
		expect(aliceDiffs({ a: { flushDiffs() {} }, b: c.b, pa: c.pa, pb: c.pb })).toEqual([]);
		await vi.advanceTimersByTimeAsync(5000);
		expect(await listed(c.b)).toBe(true);
	});

	it('preserves a longer grace TTL across durable updates on another worker', async () => {
		const c = await cluster({ ttlSeconds: 1, grace: 4000, heartbeat: 300 });
		const wsA = mockWs({ id: 'alice' });
		const wsB = mockWs({ id: 'alice' });
		await c.a.join(wsA, 'room', c.pa);
		await c.b.join(wsB, 'room', c.pb);

		await c.a.hooks.close(wsA, { platform: c.pa, code: 1006 });
		await c.b.update(wsB, 'room', { status: 'busy' }, c.pb);
		// Worker B stops without closing gracefully; Worker A's grace TTL must remain intact.
		c.b.destroy();

		await vi.advanceTimersByTimeAsync(2500);
		const entries = await c.a.list('room');
		expect(entries).toContainEqual({ id: 'alice', status: 'busy' });
	});

	it('restores the held grace TTL when a reconnecting join rolls back before committing', async () => {
		const c = await cluster({ ttlSeconds: 90, grace: 2000, heartbeat: 500 });
		const wsA = mockWs({ id: 'alice' });
		await c.a.join(wsA, 'room', c.pa);
		await c.a.hooks.close(wsA, { platform: c.pa, code: 1006 });
		c.a.destroy();

		const aborted = mockWs({ id: 'alice' });
		vi.spyOn(c.client.redis, 'hgetall').mockRejectedValueOnce(new Error('snapshot failed'));
		await expect(c.b.join(aborted, 'room', c.pb)).rejects.toThrow('snapshot failed');

		// Rollback must preserve the held member AND restore its remaining grace TTL (not 90s).
		expect(await listed(c.b)).toBe(true);
		const topicTtl = await c.client.redis.hpttl(c.client.key('presence:topic:{room}'), 'FIELDS', 1, 'alice');
		expect(topicTtl[0]).toBeGreaterThan(0);
		expect(topicTtl[0]).toBeLessThanOrEqual(2000);

		await vi.advanceTimersByTimeAsync(2500);
		expect(await listed(c.b)).toBe(false);
	});

	it('announces leave exactly once when two workers hold and expire the same member together', async () => {
		const c = await cluster({ grace: 2000, heartbeat: 500 });
		const wsA = mockWs({ id: 'alice' });
		const wsB = mockWs({ id: 'alice' });
		await c.a.join(wsA, 'room', c.pa);
		await c.b.join(wsB, 'room', c.pb);
		reset(c);

		await c.a.hooks.close(wsA, { platform: c.pa, code: 1006 });
		await c.b.hooks.close(wsB, { platform: c.pb, code: 1006 });
		await vi.advanceTimersByTimeAsync(2500);

		expect(aliceDiffs(c).sort()).toEqual(['a:leave', 'b:leave']);
		expect(await listed(c.b)).toBe(false);
		expect(await c.client.redis.exists(c.client.key('presence:grace:{room}:alice'))).toBe(0);
	});

	it('serializes a same-instance reconnect behind an in-flight hold write and cleans up failed holds', async () => {
		const c = await cluster({ grace: 5000, heartbeat: 500 });
		const first = mockWs({ id: 'alice' });
		await c.a.join(first, 'room', c.pa);
		reset(c);

		const origPipe = c.client.redis.pipeline.bind(c.client.redis);
		let releaseHoldWrite;
		const holdBlocked = new Promise((resolve) => { releaseHoldWrite = resolve; });
		let interceptNext = true;
		c.client.redis.pipeline = () => {
			const pipe = origPipe();
			if (!interceptNext) return pipe;
			interceptNext = false;
			const origExec = pipe.exec.bind(pipe);
			pipe.exec = async () => {
				await holdBlocked;
				return origExec();
			};
			return pipe;
		};

		const closePromise = c.a.hooks.close(first, { platform: c.pa, code: 1006 });
		const second = mockWs({ id: 'alice' });
		const joinPromise = c.a.join(second, 'room', c.pa);
		releaseHoldWrite();
		await Promise.all([closePromise, joinPromise]);
		c.client.redis.pipeline = origPipe;

		expect(aliceDiffs(c)).toEqual([]);
		expect(await c.client.redis.exists(c.client.key('presence:grace:{room}:alice'))).toBe(0);
		expect(await c.client.redis.hkeys(c.client.key('presence:user:{room}:alice'))).toHaveLength(1);

		await c.a.hooks.close(second, { platform: c.pa, code: LEAVE_CLOSE_CODE });
		expect(aliceDiffs(c).sort()).toEqual(['a:leave', 'b:leave']);
		expect(await listed(c.b)).toBe(false);
	});

	it('cleans up an orphaned live generation when a hold write fails before same-instance reconnect', async () => {
		const c = await cluster({ grace: 5000, heartbeat: 500 });
		const first = mockWs({ id: 'alice' });
		await c.a.join(first, 'room', c.pa);
		reset(c);

		const origPipe = c.client.redis.pipeline.bind(c.client.redis);
		let failOnce = true;
		c.client.redis.pipeline = () => {
			const pipe = origPipe();
			if (!failOnce) return pipe;
			failOnce = false;
			pipe.exec = async () => [[new Error('transient'), undefined]];
			return pipe;
		};
		await c.a.hooks.close(first, { platform: c.pa, code: 1006 });
		c.client.redis.pipeline = origPipe;

		const second = mockWs({ id: 'alice' });
		await c.a.join(second, 'room', c.pa);
		expect(await c.client.redis.hkeys(c.client.key('presence:user:{room}:alice'))).toHaveLength(1);

		await c.a.hooks.close(second, { platform: c.pa, code: LEAVE_CLOSE_CODE });
		expect(aliceDiffs(c).sort()).toEqual(['a:leave', 'b:leave']);
		expect(await listed(c.b)).toBe(false);
	});

	it('erases lingering grace witness keys in purgeUser even after the roster entry expired', async () => {
		const c = await cluster({ ttlSeconds: 90, grace: 1000, heartbeat: 500 });
		const alice = mockWs({ id: 'alice' });
		await c.a.join(alice, 'room', c.pa);
		await c.a.hooks.close(alice, { platform: c.pa, code: 1006 });
		c.a.destroy();

		await vi.advanceTimersByTimeAsync(1500);
		expect(await listed(c.b)).toBe(false);
		expect(await c.client.redis.exists(c.client.key('presence:grace:{room}:alice'))).toBe(1);

		expect(await c.b.purgeUser(null, 'alice')).toBe(1);
		expect(await c.client.redis.exists(c.client.key('presence:grace:{room}:alice'))).toBe(0);
	});

	it('preserves a pending grace witness across a rolled-back uncommitted peer join after Redis expiry', async () => {
		const c = await cluster({ ttlSeconds: 90, grace: 1000, heartbeat: 500 });
		const wsA = mockWs({ id: 'alice' });
		await c.a.join(wsA, 'room', c.pa);
		reset(c);

		await c.a.hooks.close(wsA, { platform: c.pa, code: 1006 });
		// Advance mock Redis server time past grace WITHOUT firing JS timers yet (simulating a delayed timer).
		vi.setSystemTime(Date.now() + 1500);
		expect(await listed(c.b)).toBe(false);
		expect(await c.client.redis.exists(c.client.key('presence:grace:{room}:alice'))).toBe(1);

		// Peer B starts an uncommitted join that rolls back before writing topicKey.
		vi.spyOn(c.client.redis, 'hgetall').mockRejectedValueOnce(new Error('snapshot failed'));
		await expect(c.b.join(mockWs({ id: 'alice' }), 'room', c.pb)).rejects.toThrow('snapshot failed');

		// Worker A's witness must survive so Worker A's late timer still announces the final leave once.
		expect(await c.client.redis.exists(c.client.key('presence:grace:{room}:alice'))).toBe(1);
		await vi.advanceTimersByTimeAsync(1100);
		expect(aliceDiffs(c).sort()).toEqual(['a:leave', 'b:leave']);
		expect(await c.client.redis.exists(c.client.key('presence:grace:{room}:alice'))).toBe(0);
	});

	it('announces leave once when a willful close on an uncommitted peer join retires an expired grace witness', async () => {
		const c = await cluster({ ttlSeconds: 90, grace: 1000, heartbeat: 500 });
		const wsA = mockWs({ id: 'alice' });
		await c.a.join(wsA, 'room', c.pa);
		reset(c);

		await c.a.hooks.close(wsA, { platform: c.pa, code: 1006 });
		vi.setSystemTime(Date.now() + 1500);
		expect(await c.client.redis.exists(c.client.key('presence:grace:{room}:alice'))).toBe(1);

		const wsB = mockWs({ id: 'alice' });
		const origHgetall = c.client.redis.hgetall.bind(c.client.redis);
		let closed = false;
		c.client.redis.hgetall = async (...args) => {
			if (!closed) {
				closed = true;
				await c.b.hooks.close(wsB, { platform: c.pb, code: LEAVE_CLOSE_CODE });
			}
			return origHgetall(...args);
		};
		await expect(c.b.join(wsB, 'room', c.pb)).rejects.toMatchObject({ code: 'WS_CLOSED' });
		c.client.redis.hgetall = origHgetall;

		expect(aliceDiffs(c).sort()).toEqual(['a:leave', 'b:leave']);
		reset(c);
		await vi.advanceTimersByTimeAsync(1100);
		expect(aliceDiffs(c)).toEqual([]);
	});

	it('preserves a pending grace witness on a non-retiring close of an uncommitted peer join after expiry', async () => {
		const c = await cluster({ ttlSeconds: 90, grace: 1000, heartbeat: 500 });
		const wsA = mockWs({ id: 'alice' });
		await c.a.join(wsA, 'room', c.pa);
		reset(c);

		await c.a.hooks.close(wsA, { platform: c.pa, code: 1006 });
		vi.setSystemTime(Date.now() + 1500);

		const wsB = mockWs({ id: 'alice' });
		const origHgetall = c.client.redis.hgetall.bind(c.client.redis);
		let closed = false;
		c.client.redis.hgetall = async (...args) => {
			if (!closed) {
				closed = true;
				await c.b.hooks.close(wsB, { platform: c.pb, code: 1006 });
			}
			return origHgetall(...args);
		};
		await expect(c.b.join(wsB, 'room', c.pb)).rejects.toMatchObject({ code: 'WS_CLOSED' });
		c.client.redis.hgetall = origHgetall;

		expect(aliceDiffs(c)).toEqual([]);
		expect(await c.client.redis.exists(c.client.key('presence:grace:{room}:alice'))).toBe(1);
		await vi.advanceTimersByTimeAsync(1100);
		expect(aliceDiffs(c).sort()).toEqual(['a:leave', 'b:leave']);
	});

	it('does not double-count an in-flight same-instance reconnect against maxConnections', async () => {
		vi.useFakeTimers();
		const client = mockRedisClient();
		const opts = { binary: false, heartbeat: 1000, grace: 5000, maxConnections: 2, select: (u) => ({ id: u.id }) };
		const a = createPresence(client, opts);
		const b = createPresence(client, opts);
		trackers.push(a, b);
		const pa = mockPlatform(), pb = mockPlatform();
		await b.join(mockWs({ id: 'observer' }), 'room', pb);

		const ws1 = mockWs({ id: 'alice' });
		await a.join(ws1, 'room', pa);
		await a.hooks.close(ws1, { platform: pa, code: 1006 });
		reset({ a, b, pa, pb });

		// Pause alice's reconnect before JOIN_SCRIPT runs while bob joins under maxConnections: 2.
		const origInfo = client.redis.info.bind(client.redis);
		let releaseInfo;
		const infoGate = new Promise((resolve) => { releaseInfo = resolve; });
		const origHgetall = client.redis.hgetall.bind(client.redis);
		let pauseFirst = true;
		client.redis.hgetall = async (...args) => {
			if (pauseFirst) {
				pauseFirst = false;
				await infoGate;
			}
			return origHgetall(...args);
		};

		const ws2 = mockWs({ id: 'alice' });
		const aliceRejoin = a.join(ws2, 'room', pa);
		const bobJoin = a.join(mockWs({ id: 'bob' }), 'room', pa);
		releaseInfo();
		await Promise.all([aliceRejoin, bobJoin]);
		client.redis.hgetall = origHgetall;
		client.redis.info = origInfo;

		expect(aliceDiffs({ a, b, pa, pb })).toEqual([]);
		expect((await b.list('room')).map((e) => e.id).sort()).toEqual(['alice', 'bob', 'observer']);
	});

	it('releases the local hold when a reconnect aborts right after RESUME_MEMBERSHIP_SCRIPT succeeds', async () => {
		const c = await cluster({ grace: 5000, heartbeat: 500 });
		const ws1 = mockWs({ id: 'alice' });
		await c.a.join(ws1, 'room', c.pa);
		await c.a.hooks.close(ws1, { platform: c.pa, code: 1006 });
		reset(c);

		const ws2 = mockWs({ id: 'alice' });
		const origEval = c.client.redis.eval.bind(c.client.redis);
		c.client.redis.eval = async (...args) => {
			const res = await origEval(...args);
			if (typeof args[0] === 'string' && args[0].includes('PRESENCE_RESUME_MEMBERSHIP')) {
				ws2.getBufferedAmount = () => { throw new Error('closed'); };
			}
			return res;
		};
		await expect(c.a.join(ws2, 'room', c.pa)).rejects.toMatchObject({ code: 'WS_CLOSED' });
		c.client.redis.eval = origEval;

		expect(c.a.releaseHeld('room', 'alice')).toBe(false);
		expect(await listed(c.b)).toBe(false);
		expect(aliceDiffs(c).sort()).toEqual(['a:leave', 'b:leave']);
	});

	it('does not retire a peer grace lease when heartbeat reaps a dead socket on another worker', async () => {
		const c = await cluster({ grace: 5000, heartbeat: 500, selfPreservation: false });
		const wsA = mockWs({ id: 'alice' });
		const wsB = mockWs({ id: 'alice' });
		await c.a.join(wsA, 'room', c.pa);
		await c.b.join(wsB, 'room', c.pb);
		reset(c);

		await c.a.hooks.close(wsA, { platform: c.pa, code: 1006 });
		// Simulate dropped close event on Worker B -> heartbeat reaps wsB.
		wsB.getBufferedAmount = () => { throw new Error('closed'); };
		await vi.advanceTimersByTimeAsync(600);

		expect(await listed(c.b)).toBe(true);
		expect(aliceDiffs(c)).toEqual([]);
		expect(await c.client.redis.exists(c.client.key('presence:grace:{room}:alice'))).toBe(1);
	});

	it('writes no grace witness keys and keeps plain instanceId fields when grace is 0', async () => {
		const c = await cluster({ grace: 0 });
		const alice = mockWs({ id: 'alice' });
		await c.a.join(alice, 'room', c.pa);

		const userFields = await c.client.redis.hkeys(c.client.key('presence:user:{room}:alice'));
		expect(userFields).toHaveLength(1);
		expect(userFields[0]).toMatch(/^[0-9a-f]{16}$/);
		expect(await c.client.redis.exists(c.client.key('presence:grace:{room}:alice'))).toBe(0);

		await c.a.hooks.close(alice, { platform: c.pa, code: 1006 });
		expect(await c.client.redis.exists(c.client.key('presence:grace:{room}:alice'))).toBe(0);
		expect(await listed(c.b)).toBe(false);
	});
});

describe('the hold rule', () => {
	it.each([1000, 1001, 1005, 1006, 1011, 1012, 1014])('holds after %i', (code) => {
		expect(holdsOnClose({ code })).toBe(true);
	});
	it.each([1002, 1003, 1007, 1008, 1009, 1010, 1013, 1015, 4000, 4401, 4403, 4410, undefined, '1000'])('leaves at once after %s', (code) => {
		expect(holdsOnClose({ code })).toBe(false);
	});
	it('passes a native recovery flag through to the installed peer contract', async () => {
		const c = await cluster(), ws = mockWs({ id: 'alice' });
		await c.a.join(ws, 'room', c.pa);
		const close = { platform: c.pa, code: 1013, recovery: true };
		const peerRule = Reflect.get(connection, 'mayHoldAfterClose');
		await c.a.hooks.close(ws, close);
		expect(await listed(c.b)).toBe(peerRule ? peerRule(close) : false);
	});

	it('leaves at once when the client said it left, whatever the code', () => {
		expect(holdsOnClose({ code: 1000, leave: true })).toBe(false);
		expect(holdsOnClose(undefined)).toBe(false);
	});
});
