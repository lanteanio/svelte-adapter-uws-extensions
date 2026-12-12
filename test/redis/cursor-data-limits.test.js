import { describe, it, expect, afterEach, vi } from 'vitest';
import { createCursor } from '../../src/redis/cursor.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';

const trackers = [];
afterEach(() => { for (const tracker of trackers.splice(0)) tracker.destroy(); });
function setup(options = {}) {
	const client = mockRedisClient();
	const tracker = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, ...options });
	trackers.push(tracker);
	return { tracker, client, platform: mockPlatform(), ws: mockWs({ id: 'mover' }) };
}

describe('cursor data limits', () => {
	it.each([0, -1, 1.5, NaN, Infinity, '8192'])('rejects invalid cap %s', (maxDataBytes) => {
		expect(() => setup({ maxDataBytes })).toThrow('maxDataBytes must be a positive integer');
	});
	it('admits small flat moves without encoding them solely to measure their size', () => {
		const { tracker, platform, ws } = setup({ maxDataBytes: 128 });
		const position = { x: 7, y: 9 };
		const oversized = { x: 7, y: 9, label: 'x'.repeat(128) };
		const encode = vi.spyOn(JSON, 'stringify');
		try {
			tracker.update(ws, 'board', position, platform);
			tracker.update(ws, 'board', oversized, platform);
			expect(encode.mock.calls.some(([input]) => input === position)).toBe(false);
			expect(encode.mock.calls.some(([input]) => input === oversized)).toBe(true);
		} finally { encode.mockRestore(); }
		expect(platform.published.filter(frame => frame.event === 'update').map(frame => frame.data.data)).toEqual([position]);
	});

	it('counts UTF-8 bytes and accepts the exact limit', async () => {
		const { tracker, platform, ws } = setup({ maxDataBytes: 6 });
		tracker.update(ws, 'board', '\u00e9\u00e9', platform);
		tracker.update(ws, 'board', '\u00e9\u00e9x', platform);
		expect(platform.published.filter((frame) => frame.event === 'update').map((frame) => frame.data.data)).toEqual(['\u00e9\u00e9']);
		expect((await tracker.list('board'))[0].data).toBe('\u00e9\u00e9');
	});
	it('drops oversized, cyclic, unserializable and deep data before allocating state', async () => {
		const { tracker, platform, ws } = setup();
		const cyclic = {}; cyclic.self = cyclic;
		let deep = {}; for (let i = 0; i < 70; i++) deep = { child: deep };
		for (const data of ['x'.repeat(8192), cyclic, 1n, () => {}, deep]) {
			expect(() => tracker.update(ws, 'board', data, platform)).not.toThrow();
		}
		expect(platform.published).toHaveLength(0);
		expect(platform.sent).toHaveLength(0);
		expect(tracker.stats().activeTopicsTotal).toBe(0);
		expect(await tracker.list('board')).toEqual([]);
	});
	it('judges depth on flat values, arrays and nested values alike', async () => {
		const { tracker, platform, ws } = setup();
		let deep = 1; for (let i = 0; i < 70; i++) deep = [deep];
		let nested = 1; for (let i = 0; i < 62; i++) nested = { n: nested };
		let reads = 0;
		const flaky = { get x() { if (++reads > 1) throw new Error('second read'); return 1; } };
		const accepted = [{ x: 1, y: 2, label: 'a' }, [1, 2, 3], { x: 1, n: nested }];
		for (const data of [...accepted, { x: 1, n: deep }, [1, deep], flaky]) tracker.update(ws, 'board', data, platform);
		expect(platform.published.filter((frame) => frame.event === 'update').map((frame) => frame.data.data)).toEqual(accepted);
	});
	it('walks an array by index, as the depth limit does, whatever its own keys say', async () => {
		const { tracker, platform, ws } = setup();
		let deep = 1; for (let i = 0; i < 70; i++) deep = [deep];
		const hidden = [0];
		Object.defineProperty(hidden, 0, { value: deep, enumerable: false });
		const proxied = new Proxy([deep], { ownKeys: () => ['length'] });
		for (const data of [hidden, proxied]) tracker.update(ws, 'board', data, platform);
		expect(platform.published).toHaveLength(0);
		expect(tracker.stats().activeTopicsTotal).toBe(0);
	});
});
