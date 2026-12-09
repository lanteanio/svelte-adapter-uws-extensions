import { afterEach, describe, expect, it } from 'vitest';
import { runSim } from 'svelte-adapter-uws/sim';
import { createCursor } from '../../src/redis/cursor.js';
import { mockRedisClient } from '../../src/testing/mock-redis.js';
import { mockPlatform } from '../../src/testing/mock-platform.js';
import { mockWs } from '../../src/testing/mock-ws.js';
import { walkPlatform } from '../helpers/walk-platform.js';

let uWS;
try { uWS = (await import('svelte-adapter-uws/internal/native')).default; } catch { uWS = null; }
if (!uWS && process.env.REQUIRE_UWS === '1') throw new Error('uWebSockets.js is required');
const describeUWS = uWS ? describe : describe.skip;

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

/**
 * Per-subscriber flushes one move in `topic` causes: 1 while the room has a
 * viewport reporter, 0 once it has none and is back on the shared fan-out.
 */
function walksFor(cursor, platform, topic) {
	const before = cursor.stats().perSubscriberFlushes;
	cursor.update(mockWs({ id: 'mover:' + topic }), topic, { x: 1, y: 1 }, platform);
	return cursor.stats().perSubscriberFlushes - before;
}

describe('viewport reports from a closed socket', () => {
	it('records nothing when application code reports after the close', async () => {
		const { cursor, platform, ws } = setup({ viewport: true });
		await cursor.attach(ws, 'board', platform);
		report(cursor, ws, platform);
		ws.close();
		await cursor.hooks.close(ws, { platform });
		cursor.viewport(ws, 'board', rect);
		cursor.viewport(ws, 'lobby', rect);
		expect(cursor.viewportFor(ws, 'board')).toBeNull();
		expect(cursor.viewportFor(ws, 'lobby')).toBeNull();
		expect(cursor.stats().viewportsReported).toBe(0);
	});

	it('creates no per-socket record for it', () => {
		// With room for one identity, a record for the closed socket would
		// evict the live socket and the report it owns.
		const { cursor, ws } = setup({ viewport: true, maxConnections: 1 });
		cursor.viewport(ws, 'board', rect);
		const gone = mockWs({ id: 'gone' });
		gone.close();
		cursor.viewport(gone, 'board', rect);
		expect(cursor.viewportFor(gone, 'board')).toBeNull();
		expect(cursor.viewportFor(ws, 'board')).toEqual({ ...rect, zoom: 1 });
		expect(cursor.stats().viewportsReported).toBe(1);
	});

	it('adds no reporter to the room', () => {
		const { cursor } = setup({ viewport: true });
		const platform = walkPlatform();
		const gone = mockWs({ id: 'gone' });
		gone.close();
		cursor.viewport(gone, 'board', rect);
		expect(walksFor(cursor, platform, 'board')).toBe(0);
	});
});

describe('viewport reports per connection', () => {
	it('keeps at most maxTopics reports, dropping the oldest', () => {
		const { cursor, ws } = setup({ viewport: true, maxTopics: 2 });
		const platform = walkPlatform();
		cursor.viewport(ws, 'a', rect);
		cursor.viewport(ws, 'b', rect);
		// A new rect for a room already reported keeps that report's place.
		cursor.viewport(ws, 'a', { ...rect, x: 5 });
		cursor.viewport(ws, 'c', rect);
		expect(cursor.viewportFor(ws, 'a')).toBeNull();
		expect(cursor.viewportFor(ws, 'b')).toEqual({ ...rect, zoom: 1 });
		expect(cursor.viewportFor(ws, 'c')).toEqual({ ...rect, zoom: 1 });
		expect(cursor.stats().viewportsReported).toBe(1);
		expect(walksFor(cursor, platform, 'a')).toBe(0);
		expect(walksFor(cursor, platform, 'b')).toBe(1);
		expect(walksFor(cursor, platform, 'c')).toBe(1);
	});

	it('keeps reporter counts exact when a dropped report shares its room', () => {
		const { cursor, ws } = setup({ viewport: true, maxTopics: 1 });
		const platform = walkPlatform();
		const other = mockWs({ id: 'other' });
		cursor.viewport(ws, 'a', rect);
		cursor.viewport(other, 'a', rect);
		// Each drop releases one connection's report and nothing more.
		cursor.viewport(ws, 'b', rect);
		expect(cursor.viewportFor(ws, 'a')).toBeNull();
		expect(walksFor(cursor, platform, 'a')).toBe(1);
		cursor.viewport(other, 'b', rect);
		expect(walksFor(cursor, platform, 'a')).toBe(0);
		expect(walksFor(cursor, platform, 'b')).toBe(1);
		// The surviving reports release to zero, not below or above it.
		cursor.detach(ws, 'b', platform);
		expect(walksFor(cursor, platform, 'b')).toBe(1);
		cursor.detach(other, 'b', platform);
		expect(walksFor(cursor, platform, 'b')).toBe(0);
		cursor.viewport(ws, 'b', rect);
		expect(walksFor(cursor, platform, 'b')).toBe(1);
		expect(cursor.stats().viewportsReported).toBe(1);
	});
});

describe('viewport reports on the adapter subscription lifecycle', () => {
	it('releases reports immediately on wire room removal, platform tap removal, and socket close', async () => {
		const cursor = createCursor(mockRedisClient('viewport-release-sim:'), { ...options, viewport: true });
		trackers.push(cursor);
		await runSim({
			handler: { subscribe: () => true },
			async scenario(api) {
				const client = api.connect();
				await api.advance();
				const ws = client.serverWs;
				const { platform } = api.server;
				await platform.subscribe(ws, 'room');
				await cursor.attach(ws, 'tap-room', platform);
				for (const topic of ['room', 'tap-room', 'other']) cursor.viewport(ws, topic, rect);
				expect(cursor.stats().viewportsReported).toBe(1);

				client.unsubscribe('room');
				await api.advance();
				expect(ws.isSubscribed('room')).toBe(false);
				expect(cursor.viewportFor(ws, 'room')).toBeNull();
				expect(cursor.viewportFor(ws, 'tap-room')).toEqual({ ...rect, zoom: 1 });

				platform.unsubscribe(ws, '__cursor:tap-room');
				expect(cursor.viewportFor(ws, 'tap-room')).toBeNull();
				expect(cursor.viewportFor(ws, 'other')).toEqual({ ...rect, zoom: 1 });

				client.close();
				await api.advance();
				expect(cursor.viewportFor(ws, 'other')).toBeNull();
				expect(cursor.stats().viewportsReported).toBe(0);
			}
		});
	});
});

describeUWS('viewport reports on the adapter test server', () => {
	const cleanups = [];
	afterEach(async () => { for (const cleanup of cleanups.splice(0).reverse()) await cleanup(); });

	it('records nothing for a socket whose connection has closed', async () => {
		const { createTestServer } = await import('svelte-adapter-uws/testing');
		const { WebSocket } = await import('ws');
		const cursor = createCursor(mockRedisClient('viewport-release-server:'), { ...options, viewport: true });
		const sockets = [], closes = [];
		const server = await createTestServer({
			handler: {
				upgrade: () => ({ id: 'spectator' }),
				open(ws) { sockets.push(ws); },
				close(ws, context) {
					const closing = cursor.hooks.close(ws, context);
					closes.push(closing);
					return closing;
				}
			}
		});
		cleanups.push(() => server.close(), () => cursor.destroy());
		const socket = new WebSocket(server.wsUrl);
		cleanups.push(() => socket.terminate());
		await new Promise((resolve, reject) => { socket.once('open', resolve); socket.once('error', reject); });
		await expect.poll(() => sockets.length, { timeout: 3000 }).toBe(1);
		const ws = sockets[0];
		cursor.viewport(ws, 'lobby', rect);
		expect(cursor.viewportFor(ws, 'lobby')).toEqual({ ...rect, zoom: 1 });

		socket.close();
		await expect.poll(() => closes.length, { timeout: 3000 }).toBe(1);
		await closes[0];
		cursor.viewport(ws, 'board', rect);
		expect(cursor.viewportFor(ws, 'board')).toBeNull();
		expect(cursor.viewportFor(ws, 'lobby')).toBeNull();
		expect(cursor.stats().viewportsReported).toBe(0);
	});
});
