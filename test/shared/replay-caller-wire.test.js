import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { WebSocket } from 'ws';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPgClient } from '../helpers/mock-pg.js';
import { createReplay as redisReplay } from '../../src/redis/replay.js';
import { createReplay as pgReplay } from '../../src/postgres/replay.js';

const leadPath = process.env.REPLAY_LEAD_ENTRY;
const testing = leadPath ? new URL('../../testing.js', leadPath).href : 'svelte-adapter-uws/testing';
const client = leadPath ? new URL('../../client.js', leadPath).href : 'svelte-adapter-uws/client';
const native = await import('svelte-adapter-uws/internal/native').then(() => true, error => {
	if (process.env.REQUIRE_UWS === '1') throw error;
	return false;
});
const cleanup = [];
afterEach(async () => { for (const stop of cleanup.splice(0).reverse()) await stop(); });

describe.skipIf(!native)('caller-numbered publications on a real adapter socket', () => {
	// Load the adapter once so the first store has the same wire deadline as the others.
	let createTestServer, connect;
	beforeAll(async () => {
		({ createTestServer } = await import(/* @vite-ignore */ testing));
		vi.stubGlobal('WebSocket', WebSocket);
		({ connect } = await import(/* @vite-ignore */ client));
	}, 60_000);
	afterAll(() => vi.unstubAllGlobals());

	for (const [label, create] of [
		['sorted set', () => redisReplay(mockRedisClient(), { size: 5 })],
		['stream', () => redisReplay(mockRedisClient(), { storage: 'stream', size: 5 })],
		['postgres', () => pgReplay(mockPgClient(), { size: 5, cleanupInterval: 0 })]
	]) {
		it(label + ' delivers sparse caller numbers and the generation of each write', async () => {
			const server = await createTestServer();
			cleanup.push(() => server.close());
			const store = create();
			cleanup.push(() => store.destroy?.());
			const connection = connect({ url: server.wsUrl });
			cleanup.push(() => connection.close());
			const frames = [];
			cleanup.push(connection.events.subscribe(frame => { if (frame) frames.push(frame); }));
			connection.subscribe('feed');
			await expect.poll(() => server.platform.subscribers('feed')).toBe(1);
			await store.publish(server.platform, 'feed', 'change', 1, { seq: 41n });
			await expect(store.publish(server.platform, 'feed', 'bad', 2, { seq: 41 })).rejects.toMatchObject({ code: 'REPLAY_SEQ_NOT_INCREASING' });
			await expect(store.publish(server.platform, 'feed', 'bad', 3)).rejects.toMatchObject({ code: 'REPLAY_SEQ_MODE' });
			await store.publish(server.platform, 'feed', 'change', 4, { seq: 53 });
			await expect.poll(() => frames.some(frame => frame.seq === 53)).toBe(true);
			const epoch = await store.currentEpoch('feed');
			expect(frames.map(frame => [frame.event, frame.seq, frame.epoch])).toEqual([['change', 41, epoch], ['change', 53, epoch]]);
			await store.clearTopic('feed');
			await store.publish(server.platform, 'feed', 'reset', 5);
			await expect.poll(() => frames.some(frame => frame.event === 'reset')).toBe(true);
			const reset = frames.find(frame => frame.event === 'reset');
			expect(reset.seq).toBe(1);
			expect(reset.epoch).toBe(await store.currentEpoch('feed'));
			expect(reset.epoch).not.toBe(epoch);
		});
	}
});
