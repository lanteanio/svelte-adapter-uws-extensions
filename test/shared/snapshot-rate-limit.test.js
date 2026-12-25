import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { createSnapshotRateLimit } from '../../src/shared/snapshot-rate-limit.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';
import { createCursor } from '../../src/redis/cursor.js';
import { createPresence } from '../../src/redis/presence.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockWs } from '../helpers/mock-ws.js';

beforeEach(() => {
	vi.useFakeTimers({ now: 0 });
	setRuntimeEnv({ clock: { monotonic: () => Date.now() } });
});
afterEach(() => {
	vi.useRealTimers();
	resetRuntimeEnv();
});

it('refills the default burst every 25 ms without shortening the same-topic cooldown', async () => {
	const limit = createSnapshotRateLimit('redis cursor');
	const socket = {};
	for (let i = 0; i < 240; i++) expect(limit.request(socket, 'room-' + i)).toBeUndefined();
	const ready = [];
	for (const topic of ['room-0', 'a', 'b']) {
		limit.request(socket, topic).then(ok => { if (ok) ready.push([topic, Date.now()]); });
	}
	await vi.advanceTimersByTimeAsync(249);
	expect(ready).toEqual([['a', 25], ['b', 50]]);
	await vi.advanceTimersByTimeAsync(1);
	expect(ready.at(2)).toEqual(['room-0', 250]);
	expect(vi.getTimerCount()).toBe(0);
});

it('answers only the newest of several waiting requests, at the first deadline', async () => {
	const limit = createSnapshotRateLimit('redis presence', { cooldownMs: 100 });
	const socket = {}, answers = [];
	expect(limit.request(socket, 'room')).toBeUndefined();
	for (const name of ['first', 'second', 'third']) {
		await vi.advanceTimersByTimeAsync(20);
		limit.request(socket, 'room').then(ok => answers.push([name, ok, Date.now()]));
	}
	expect(vi.getTimerCount()).toBe(1);
	await vi.advanceTimersByTimeAsync(40);
	expect(answers).toEqual([['first', false, 40], ['second', false, 60], ['third', true, 100]]);
	expect(limit.request(socket, 'room')).toBeInstanceOf(Promise);
	limit.clear();
});

it('bounds waiting topics and releases only the closing socket until clear', async () => {
	const limit = createSnapshotRateLimit('redis presence', { burst: 1, refillPerSec: 0.01 });
	const a = {}, b = {};
	const queued = [];
	for (const socket of [a, b]) expect(limit.request(socket, 'first')).toBeUndefined();
	for (let i = 0; i < 512; i++) queued.push(limit.request(a, 'room-' + i));
	expect(queued.at(-1)).toBeInstanceOf(Promise);
	expect(limit.request(a, 'extra')).toBe(false);
	const other = limit.request(b, 'other');
	expect(vi.getTimerCount()).toBe(2);
	limit.close(a);
	expect(vi.getTimerCount()).toBe(1);
	expect((await Promise.all(queued)).every(value => value === false)).toBe(true);
	expect(limit.request(a, 'first')).toBeUndefined();
	expect(limit.request(b, 'first')).toBeInstanceOf(Promise);
	limit.clear();
	await expect(other).resolves.toBe(false);
	expect(vi.getTimerCount()).toBe(0);
});

const stops = {
	close: (tracker, ws, platform) => tracker.hooks.close(ws, { platform }),
	clear: tracker => tracker.clear(),
	destroy: tracker => tracker.destroy()
};
it.each(Object.keys(stops).flatMap(stop => [['presence', stop, createPresence], ['cursor', stop, createCursor]]))('frees the timer of a waiting %s request on %s', async (kind, stop, create) => {
	const tracker = create(mockRedisClient('closing:'), { snapshotRateLimit: { cooldownMs: 12_345 } });
	const ws = mockWs({ id: 'viewer' }), platform = mockPlatform();
	const set = vi.spyOn(globalThis, 'setTimeout'), clear = vi.spyOn(globalThis, 'clearTimeout');
	for (let i = 0; i < 2; i++) tracker.hooks.message(ws, { data: { type: kind + '-snapshot', topic: 'room' }, platform });
	const timer = set.mock.results[set.mock.calls.findIndex(([, ms]) => ms === 12_345)].value;
	expect(clear).not.toHaveBeenCalledWith(timer);
	await stops[stop](tracker, ws, platform);
	expect(clear).toHaveBeenCalledWith(timer);
	tracker.destroy();
});

it('refuses settings it cannot apply and turns off for false only', () => {
	for (const option of ['false', [], 0, { cooldownMs: -1 }, { cooldownMs: Infinity }, { cooldownMs: 2 ** 31 }, { burst: 1.5 }, { refillPerSec: 0 }]) {
		expect(() => createSnapshotRateLimit('redis cursor', option)).toThrow(/^redis cursor: snapshotRateLimit|redis cursor: snapshotRateLimit\.cooldownMs/);
	}
	expect(createSnapshotRateLimit('redis cursor', false)).toBeNull();
	for (const option of [undefined, true, {}, { cooldownMs: 0 }]) expect(createSnapshotRateLimit('redis cursor', option)).toBeTruthy();
});

it('shares one turn between requests that ask for it, and starts no wait after an unserved one', async () => {
	const limit = createSnapshotRateLimit('redis group', { cooldownMs: 100 });
	const socket = {}, answers = [];
	expect(limit.request(socket, 'room', true)).toBeUndefined();
	for (let i = 0; i < 3; i++) {
		await vi.advanceTimersByTimeAsync(20);
		limit.request(socket, 'room', true).then(ok => answers.push([ok, Date.now()]));
	}
	await vi.advanceTimersByTimeAsync(40);
	expect(answers).toEqual([[true, 100], [true, 100], [true, 100]]);
	limit.unserved(socket, 'room');
	expect(limit.request(socket, 'room', true)).toBeUndefined();
	const both = [limit.request(socket, 'room', true), limit.request(socket, 'room', true)];
	limit.cancel(socket, 'room');
	expect(await Promise.all(both)).toEqual([false, false]);
	expect(vi.getTimerCount()).toBe(0);
});
