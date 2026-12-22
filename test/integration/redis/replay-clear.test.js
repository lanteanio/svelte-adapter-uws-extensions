// clear() while events keep coming. Every topic must afterwards be gone or
// whole: numbered from 1, with an epoch, and in the registry.
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { createReplay } from '../../../src/redis/replay.js';

const TOPICS = ['a', 'b', 'c', 'd'];
const platform = { publish: () => true };
let client, store;

beforeEach(async () => {
	client = createBackendClient({ keyPrefix: 'inttest-replay-clear:' });
	await resetBackendKeys(client);
	// Other keys, so that the scan needs many rounds.
	for (let page = 0; page < 40; page++) await Promise.all(Array.from({ length: 250 }, (_, i) => client.redis.set(client.key('other:' + page + ':' + i), 1)));
});
afterEach(async () => {
	store?.destroy?.();
	await resetBackendKeys(client);
	await client.quit();
});

describe.each(['sortedset', 'stream'])('replay clear() under load (%s)', (storage) => {
	it('leaves no topic with only part of its state', async () => {
		store = createReplay(client, { storage, size: 100000, ttlSeconds: 600 });
		for (let round = 0; round < 15; round++) {
			let on = true;
			const loops = TOPICS.map(async (topic) => {
				for (let n = 0; on; n++) {
					await store.publish(platform, topic, 'event', n);
					await new Promise((resolve) => setTimeout(resolve, 1));
				}
			});
			await new Promise((resolve) => setTimeout(resolve, 5));
			await store.clear();
			on = false;
			await Promise.all(loops);
			for (const topic of TOPICS) {
				const seq = await store.seq(topic);
				if (seq === 0) continue;
				const rows = await store.since(topic, 0);
				expect(rows.map((row) => row.seq)).toEqual(Array.from({ length: seq }, (_, i) => i + 1));
				expect(await store.currentEpoch(topic)).toBeGreaterThan(0);
				expect(await client.redis.zscore(client.key('replay:topics:{replay-topics}'), topic)).not.toBeNull();
			}
		}
		await store.clear();
		expect(await client.redis.zcard(client.key('replay:topics:{replay-topics}'))).toBe(0);
		for (const topic of TOPICS) expect(await store.seq(topic)).toBe(0);
		expect(await client.redis.get(client.key('other:0:0'))).toBe('1');
	}, 60000);
});

it('keeps the dedup entry of an event published during clear()', async () => {
	store = createReplay(client, { storage: 'stream', size: 100000, ttlSeconds: 600 });
	for (let round = 0; round < 15; round++) {
		let on = true;
		const sent = [];
		const loops = TOPICS.map(async (topic) => {
			for (let n = 0; on; n++) {
				const opts = { producerId: 'p', requestId: round + ':' + n };
				sent.push([topic, opts, (await store.publishIdempotent(platform, topic, 'event', opts.requestId, opts)).seq]);
			}
		});
		await new Promise((resolve) => setTimeout(resolve, 5));
		await store.clear();
		on = false;
		await Promise.all(loops);
		for (const topic of TOPICS) {
			const stored = new Map((await store.since(topic, 0)).map((row) => [row.data, row.seq]));
			const last = sent.filter(([name, { requestId }]) => name === topic && stored.has(requestId)).slice(-50);
			for (const [, opts, seq] of last) expect(await store.publishIdempotent(platform, topic, 'event', opts.requestId, opts)).toEqual({ seq, isDuplicate: true });
		}
	}
}, 60000);
