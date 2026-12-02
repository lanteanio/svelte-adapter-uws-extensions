import { afterEach, describe, expect, it } from 'vitest';
import { createCursor } from '../../src/redis/cursor.js';
import { mockRedisClient } from '../../src/testing/mock-redis.js';
import { mockPlatform } from '../../src/testing/mock-platform.js';
import { mockWs } from '../../src/testing/mock-ws.js';

const options = { binary: false, throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 };
const rect = { x: 0, y: 0, w: 10, h: 10 };
const trackers = [];
afterEach(() => { for (const cursor of trackers.splice(0)) cursor.destroy(); });

function setup(extra = {}) {
	const cursor = createCursor(mockRedisClient('viewport-release:'), { ...options, ...extra });
	trackers.push(cursor);
	return { cursor, platform: mockPlatform(), ws: mockWs({ id: 'spectator' }) };
}
const report = (cursor, ws, platform, topic = 'board') =>
	cursor.hooks.message(ws, { data: { type: 'cursor-viewport', topic, rect }, platform });

describe('spectator viewport ownership', () => {
	it.each([false, true])('releases the report on every detach across attach cycles with viewport %s', async (viewport) => {
		const { cursor, platform, ws } = setup({ viewport });
		for (let i = 0; i < 3; i++) {
			await cursor.attach(ws, 'board', platform);
			report(cursor, ws, platform);
			expect(cursor.stats().viewportsReported).toBe(1);
			cursor.detach(ws, 'board', platform);
			expect(cursor.viewportFor(ws, 'board')).toBeNull();
			expect(cursor.stats().viewportsReported).toBe(0);
		}
		await cursor.hooks.close(ws, { platform });
		expect(cursor.stats().viewportsReported).toBe(0);
	});

	it('releases the report when the tap is withdrawn without a call into the tracker', async () => {
		const { cursor, platform, ws } = setup({ viewport: true });
		await cursor.attach(ws, 'board', platform);
		report(cursor, ws, platform);
		platform.unsubscribe(ws, '__cursor:board');
		report(cursor, ws, platform);
		expect(cursor.viewportFor(ws, 'board')).toBeNull();
		expect(cursor.stats().viewportsReported).toBe(0);
	});

	it.each([
		{ type: 'cursor', topic: 'board', data: { x: 1, y: 1 } },
		{ type: 'cursor-viewport', topic: 'board', rect }
	])('releases a server-managed report when a $type frame finds its tap gone', (data) => {
		const { cursor, platform, ws } = setup({ viewport: true });
		platform.subscribe(ws, '__cursor:board');
		cursor.viewport(ws, 'board', rect);
		expect(cursor.stats().viewportsReported).toBe(1);

		platform.unsubscribe(ws, '__cursor:board');
		cursor.hooks.message(ws, { data, platform });
		expect(cursor.viewportFor(ws, 'board')).toBeNull();
		expect(cursor.stats().viewportsReported).toBe(0);
	});

	it('keeps the report for another room when one room is detached', async () => {
		const { cursor, platform, ws } = setup({ viewport: true });
		await cursor.attach(ws, 'board', platform);
		await cursor.attach(ws, 'other', platform);
		report(cursor, ws, platform, 'board');
		report(cursor, ws, platform, 'other');
		cursor.detach(ws, 'board', platform);
		expect(cursor.viewportFor(ws, 'board')).toBeNull();
		expect(cursor.viewportFor(ws, 'other')).toEqual({ ...rect, zoom: 1 });
		expect(cursor.stats().viewportsReported).toBe(1);
		await cursor.hooks.close(ws, { platform });
		expect(cursor.stats().viewportsReported).toBe(0);
	});

	it('releases a report recorded while the connection closes', async () => {
		const { cursor, platform, ws } = setup({ viewport: true });
		await cursor.attach(ws, 'board', platform);
		cursor.update(ws, 'board', { x: 1, y: 1 }, platform);
		// The close awaits Redis; meanwhile the room is detached (dropping the
		// now idle record) and a new report recreates one.
		const closing = cursor.hooks.close(ws, { platform });
		cursor.detach(ws, 'board', platform);
		cursor.viewport(ws, 'lobby', rect);
		await closing;
		expect(cursor.viewportFor(ws, 'lobby')).toBeNull();
		expect(cursor.stats().viewportsReported).toBe(0);
	});

	it('keeps a socket that still owns a report until it closes', async () => {
		const { cursor, platform, ws } = setup({ viewport: true });
		// A trusted server path records a report for a room the tracker never
		// granted; leaving another room must not orphan it.
		cursor.viewport(ws, 'lobby', rect);
		await cursor.attach(ws, 'board', platform);
		cursor.detach(ws, 'board', platform);
		expect(cursor.viewportFor(ws, 'lobby')).toEqual({ ...rect, zoom: 1 });
		await cursor.hooks.close(ws, { platform });
		expect(cursor.viewportFor(ws, 'lobby')).toBeNull();
		expect(cursor.stats().viewportsReported).toBe(0);
	});
});
