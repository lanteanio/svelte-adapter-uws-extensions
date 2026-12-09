import { afterEach, describe, expect, it } from 'vitest';
import { WebSocket } from 'ws';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPgClient } from '../helpers/mock-pg.js';
import { createReplay as redisReplay } from '../../src/redis/replay.js';
import { createReplay as pgReplay } from '../../src/postgres/replay.js';

const leadPath = process.env.REPLAY_LEAD_ENTRY;
const testing = leadPath ? new URL('../../testing.js', leadPath).href : 'svelte-adapter-uws/testing';
const native = await import('svelte-adapter-uws/internal/native').then(() => true, () => false);
const cleanup = [];
afterEach(async () => { for (const stop of cleanup.splice(0).reverse()) await stop(); });

describe.skipIf(!native)('caller-numbered publications on a real adapter socket', () => {
	for (const [label, create] of [
		['sorted set', () => redisReplay(mockRedisClient(), { size: 5 })],
		['stream', () => redisReplay(mockRedisClient(), { storage: 'stream', size: 5 })],
		['postgres', () => pgReplay(mockPgClient(), { size: 5, cleanupInterval: 0 })]
	]) {
		it.each([true, false])(label + ' stamps sparse caller numbers with generation capability %s', async (capable) => {
			const { createTestServer } = await import(/* @vite-ignore */ testing);
			const server = await createTestServer();
			cleanup.push(() => server.close());
			const store = create();
			cleanup.push(() => store.destroy?.());
			const ws = new WebSocket(server.wsUrl);
			cleanup.push(() => ws.terminate());
			const frames = [];
			ws.on('message', (bytes, binary) => { if (!binary) frames.push(JSON.parse(bytes.toString())); });
			await new Promise((ok, fail) => { ws.once('open', ok); ws.once('error', fail); });
			if (capable) ws.send(JSON.stringify({ type: 'hello', caps: ['seq.epoch:1'] }));
			ws.send(JSON.stringify({ type: 'subscribe', topic: 'feed', ref: 1 }));
			await expect.poll(() => frames.some(frame => frame.type === 'subscribed')).toBe(true);
			await store.publish(server.platform, 'feed', 'change', 1, { seq: 41n });
			await expect(store.publish(server.platform, 'feed', 'bad', 2, { seq: 41 })).rejects.toMatchObject({ code: 'REPLAY_SEQ_NOT_INCREASING' });
			await expect(store.publish(server.platform, 'feed', 'bad', 3)).rejects.toMatchObject({ code: 'REPLAY_SEQ_MODE' });
			await store.publish(server.platform, 'feed', 'change', 4, { seq: 53 });
			await expect.poll(() => frames.some(frame => frame.seq === 53)).toBe(true);
			const epoch = await store.currentEpoch('feed');
			const wireEpoch = capable ? epoch : undefined;
			expect(frames.filter(frame => frame.event).map(frame => [frame.event, frame.seq, frame.epoch])).toEqual([['change', 41, wireEpoch], ['change', 53, wireEpoch]]);
			await store.clearTopic('feed');
			await store.publish(server.platform, 'feed', 'reset', 5);
			await expect.poll(() => frames.some(frame => frame.event === 'reset')).toBe(true);
			const reset = frames.find(frame => frame.event === 'reset');
			expect(reset.seq).toBe(1);
			if (capable) {
				expect(reset.epoch).toBe(await store.currentEpoch('feed'));
				expect(reset.epoch).not.toBe(epoch);
			} else {
				expect(reset).not.toHaveProperty('epoch');
			}
		});
	}
});
