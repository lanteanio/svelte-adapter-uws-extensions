import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { afterEach, describe, expect, it } from 'vitest';
import { createReplay } from '../../../src/redis/replay.js';
import { allMasters } from '../../../src/shared/cluster.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { gaps, replayLossCases, replayLossRequestCases } from '../../helpers/replay-loss.js';
import { createBackendClient, isClusterBackend } from '../helpers/backend.js';

describe.each(['sortedset', 'stream'])('events lost by a Redis %s replay store', storage => {
	const ends = [];
	async function open() {
		const keyPrefix = 'inttest-replay-loss:' + randomUUID() + ':';
		const clients = [createBackendClient({ keyPrefix }), createBackendClient({ keyPrefix })];
		const [writer, sender, other] = [[clients[0], {}], [clients[0], { localFanoutOnStorageFailure: true }], [clients[1], {}]]
			.map(([client, options]) => createReplay(client, { storage, maxTopics: 3, ttlSeconds: 600, ...options }));
		await clients[0].redis.ping();
		// Every primary refuses each write with NOREPLICAS.
		const refuse = async on => {
			for (const node of await allMasters(clients[0].redis)) await node.config('SET', 'min-replicas-to-write', on ? 9 : 0);
		};
		ends.push(async () => {
			await refuse(false);
			for (const store of [writer, sender, other]) store.destroy();
			for (const client of clients) await client.quit();
		});
		return { client: clients[0], writer, sender, other, refuse };
	}
	afterEach(async () => { for (const end of ends.splice(0)) await end(); });

	replayLossCases(open, delay);
	if (storage === 'stream') replayLossRequestCases(open, delay);

	it('leaves no key without an expiry behind', async () => {
		const { client, writer } = await open(), platform = mockPlatform();
		await writer.publish(platform, 'room', 'add', 1);
		await writer.currentEpoch('empty');
		for (const topic of ['room', 'empty']) await expect(writer.publish(platform, topic, 'add', 1n)).rejects.toMatchObject({ code: 'REPLAY_SERIALIZATION_FAILED' });
		await delay(2000);
		expect(gaps(platform)).toHaveLength(2);
		for (const key of ['seq:{room}', 'epoch:{room}', 'vacant:{room}', 'vacant:{empty}']) {
			expect(await client.redis.pttl(client.key('replay:' + key)), key).toBeGreaterThan(0);
		}
	});

	it.skipIf(isClusterBackend())('gives a topic without a stored epoch one that lives as long as its number', async () => {
		const { client, writer } = await open(), platform = mockPlatform();
		await writer.publish(platform, 'room', 'add', 1);
		await client.redis.unlink(client.key('replay:epoch:{room}'), client.key('replay:vacant:{room}'));
		await expect(writer.publish(platform, 'room', 'add', 1n)).rejects.toMatchObject({ code: 'REPLAY_SERIALIZATION_FAILED' });
		await delay(2000);
		expect((await writer.read('room', 1, 0)).complete).toBe(false);
		for (const key of ['epoch:{room}', 'vacant:{room}']) expect(await client.redis.pttl(client.key('replay:' + key)), key).toBeGreaterThan(0);
	});
});
