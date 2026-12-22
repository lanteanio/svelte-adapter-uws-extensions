// While a slot moves to another node, Redis refuses a command when some of its
// keys are missing. A topic never has all of its possible keys.
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { clusterClient } from '../helpers/cluster-client.js';
import { slotOwner } from '../helpers/cluster-reshard.js';
import { resetBackendKeys } from '../helpers/backend.js';
import { createRedisClusterClient } from '../../../src/redis/index.js';
import { createReplay } from '../../../src/redis/replay.js';
import { keySlot } from '../../../src/shared/cluster.js';

const platform = { publish: () => true };
const slot = keySlot('{lobby}');
let client, store, from, to, move;

beforeEach(async () => {
	client = createRedisClusterClient(clusterClient(), { keyPrefix: 'inttest-replay-clear-move:', autoShutdown: false });
	await client.redis.ping();
	await resetBackendKeys(client);
	const masters = new Map();
	for (const node of client.redis.nodes('master')) masters.set(await node.cluster('MYID'), node);
	const fromId = slotOwner(await client.redis.cluster('SLOTS'), slot);
	const toId = [...masters.keys()].find((id) => id !== fromId);
	from = masters.get(fromId);
	to = masters.get(toId);
	move = async () => {
		await to.cluster('SETSLOT', slot, 'IMPORTING', fromId);
		await from.cluster('SETSLOT', slot, 'MIGRATING', toId);
	};
});

const stay = async () => { for (const node of [to, from]) await node.cluster('SETSLOT', slot, 'STABLE'); };

afterEach(async () => {
	await stay();
	store?.destroy();
	await resetBackendKeys(client);
	await client.quit();
});

describe.each(['sortedset', 'stream'])('replay clear() while a slot moves (%s)', (storage) => {
	it('deletes every topic and leaves none with only part of its state', async () => {
		store = createReplay(client, { storage, ttlSeconds: 600 });
		for (const topic of ['lobby', 'other']) await store.publish(platform, topic, 'event', 0);
		await move();

		let on = true;
		const loop = (async () => { for (let n = 1; on && n <= 5000; n++) await store.publish(platform, 'lobby', 'event', n); })();
		try {
			await store.clear();
			expect(await store.seq('other')).toBe(0);
		} finally {
			on = false;
			await stay();
			await loop;
		}
		const seq = await store.seq('lobby');
		expect((await store.since('lobby', 0)).map((row) => row.seq)).toEqual(Array.from({ length: seq }, (_, i) => i + 1));
		if (seq > 0) expect(await store.currentEpoch('lobby')).toBeGreaterThan(0);
		await store.clear();
		expect(await store.seq('lobby')).toBe(0);
	});
});
