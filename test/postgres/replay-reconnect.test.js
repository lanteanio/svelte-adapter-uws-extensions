import { describe, expect, it, vi } from 'vitest';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { TEST_PLATFORM_CONTRACT } from 'svelte-adapter-uws/platform-contract';
import { connect, on } from 'svelte-adapter-uws/client';
import { createReplay } from '../../src/postgres/replay.js';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { mockPgClient } from '../helpers/mock-pg.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { replayEdgeCases, replayReconnectCases } from '../helpers/replay-reconnect.js';

const WAIT = { timeout: 10000 };

describe('postgres replay reconnect', () => {
	replayReconnectCases(() => {
		const pg = mockPgClient();
		return {
			store: (options) => createReplay(pg, { size: 10, cleanupInterval: 0, ...options })
		};
	});

	replayEdgeCases(() => {
		const pg = mockPgClient();
		return {
			store: (options) => createReplay(pg, { size: 10, cleanupInterval: 0, ...options })
		};
	});

	it('recovers the first gap after cold subscribe when events are written via publishBatch', async () => {
		const pg = mockPgClient();
		const redis = mockRedisClient();
		const replay = createReplay(pg, { size: 10, cleanupInterval: 0 });
		const bus = createPubSubBus(redis, { platformContract: TEST_PLATFORM_CONTRACT });
		const topic = 'batch-room';
		const frames = [];
		const seen = [];
		let closes = 0;
		let server, client, release;
		try {
			vi.stubGlobal('WebSocket', class extends WebSocket {
				constructor(url) {
					super(url);
					this.on('message', (raw, binary) => { if (!binary) frames.push(JSON.parse(raw.toString())); });
				}
			});
			server = await createTestServer({ handler: {
				open: bus.hooks.open,
				resume: replay.resumeHook(),
				close() { closes++; }
			} });
			server.platform.replay = replay;
			const wrapped = bus.wrap(server.platform);
			await bus.activate(server.platform);

			client = connect({ url: server.wsUrl });
			release = on(topic).subscribe(event => { if (event) seen.push(event.data); });
			const acks = () => frames.filter(m => m.type === 'subscribed' && m.topic === topic && m.ref !== undefined);
			await expect.poll(() => acks().length, WAIT).toBe(1);
			expect(acks()[0].epoch).toBeUndefined();

			await replay.publishBatch(wrapped, [
				{ topic, event: 'change', data: 1 },
				{ topic, event: 'change', data: 2 }
			]);
			await expect.poll(() => seen.at(-1), WAIT).toBe(2);

			client.simulateOffline();
			await expect.poll(() => closes, WAIT).toBe(1);
			await replay.publishBatch(wrapped, [
				{ topic, event: 'change', data: 3 },
				{ topic, event: 'change', data: 4 }
			]);
			const before = frames.length;
			client.resumeOnline();
			await expect.poll(() => acks().length, WAIT).toBe(2);
			const answer = frames.slice(before).filter(m => m.topic === '__replay:' + topic);
			expect(answer.filter(m => m.event === 'msg').map(m => m.data.data)).toEqual([3, 4]);
			expect(acks()[1].epoch).toBe(await replay.currentEpoch(topic));
			expect(frames.filter(m => m.type === 'subscribed' && m.ref === undefined)).toEqual([]);
		} finally {
			release?.();
			client?.close();
			await server?.close();
			await bus.deactivate();
			replay.destroy();
			vi.unstubAllGlobals();
		}
	});
});
