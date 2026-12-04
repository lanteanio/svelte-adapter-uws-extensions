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
		const c = await cluster({ ttl: 1, heartbeat: 300, grace: 4000 });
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
