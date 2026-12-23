import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { replayDroppedCases } from '../../helpers/replay-dropped.js';
import { createReplay } from '../../../src/redis/replay.js';
import { EXTENSIONS_ERROR_IDS } from '../../../src/error-registry.js';
import { MAX_DROPPED_TOPICS } from '../../../src/shared/replay-dropped.js';

describe.each(['sortedset', 'stream'])('topics dropped by redis replay (%s, integration)', storage => {
	let client, platform;
	const stores = [];
	beforeAll(() => { client = createBackendClient({ keyPrefix: 'dropped-' + storage + ':' }); });
	beforeEach(async () => {
		await resetBackendKeys(client);
		platform = mockPlatform();
	});
	afterAll(async () => {
		for (const store of stores) store.destroy();
		await client.quit();
	});
	const key = (kind, topic) => client.key(`replay:${kind}:{${topic}}`);

	replayDroppedCases(() => ({
		create(options) {
			const store = createReplay(client, { storage, ...options });
			stores.push(store);
			return store;
		},
		platform, warning: EXTENSIONS_ERROR_IDS.REDIS_REPLAY_DROPPED_TOPICS_IN_USE,
		settled: () => expect.poll(() => client.redis.hget(client.key('replay:seed:{replay-topics}'), 'seeded')).toBe('1'),
		async expireRecords(topics) {
			for (const topic of topics) expect(await client.redis.del(key('vacant', topic))).toBe(1);
		},
		async expireEvents(_replay, topic) {
			const buffer = storage === 'stream' ? 'streambuf' : 'buf';
			// What the server does after ttlSeconds: these two keys go first.
			const [events, used, seq, epoch, state] = await Promise.all([buffer, 'used', 'seq', 'epoch', 'vacant'].map(kind => client.redis.pttl(key(kind, topic))));
			expect(events).toBeLessThan(61_000);
			expect(Math.abs(used - events)).toBeLessThan(1000);
			for (const kept of [seq, epoch, state]) expect(Math.abs(kept - events - 86_400_000)).toBeLessThan(1000);
			for (const kind of [buffer, 'used']) expect(await client.redis.del(key(kind, topic))).toBe(1);
		}
	}));

	it('forgets no topic that is in use again', async () => {
		const replay = createReplay(client, { storage, maxTopics: 2 }), dropped = client.key('replay:dropped:{replay-topics}');
		stores.push(replay);
		await replay.publish(platform, 'log', 'said', 1, { seq: 10 });
		await expect.poll(() => client.redis.hget(client.key('replay:seed:{replay-topics}'), 'seeded')).toBe('1');
		await replay.publish(platform, 'a', 'said', 1);
		await replay.publish(platform, 'b', 'said', 1);
		expect(await client.redis.zrange(dropped, 0, -1)).toEqual(['log']);
		await replay.publish(platform, 'log', 'said', 2, { seq: 20 });
		expect(await client.redis.zrange(dropped, 0, -1)).toEqual(['a']);
		// It returned after its name was read: the state key decides.
		const [seconds] = await client.redis.time();
		await client.redis.zadd(dropped, (Number(seconds) - 60) * 1000, 'log', ...Array.from({ length: MAX_DROPPED_TOPICS }, (_, i) => [(Number(seconds) + 1) * 1000, 'filler-' + i]).flat());
		await replay.publish(platform, 'c', 'said', 1);
		expect(await client.redis.exists(key('vacant', 'a'))).toBe(0);
		expect(await client.redis.get(key('vacant', 'log'))).toBe('f:10');
		expect(await replay.read('log', 5)).toMatchObject({ seq: 20, complete: false });
	});
});
