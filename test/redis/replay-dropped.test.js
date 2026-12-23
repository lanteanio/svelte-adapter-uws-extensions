import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { replayDroppedCases } from '../helpers/replay-dropped.js';
import { createReplay } from '../../src/redis/replay.js';
import { MAX_DROPPED_TOPICS } from '../../src/shared/replay-dropped.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';
import { EXTENSIONS_ERROR_IDS } from '../../src/error-registry.js';

let clock, client, platform;
beforeEach(() => {
	clock = 1_700_000_000_000;
	const now = () => clock++;
	setRuntimeEnv({ clock: { now, wallEpoch: now, monotonic: now } });
	client = mockRedisClient('t:');
	platform = mockPlatform();
});
afterEach(() => resetRuntimeEnv());

describe.each(['sortedset', 'stream'])('topics dropped by redis replay (%s)', storage => {
	const create = options => createReplay(client, { storage, ...options });
	const settled = () => new Promise(resolve => setImmediate(resolve));
	const droppedKey = () => client.key('replay:dropped:{replay-topics}');
	replayDroppedCases(() => ({
		create, platform, settled, warning: EXTENSIONS_ERROR_IDS.REDIS_REPLAY_DROPPED_TOPICS_IN_USE,
		async expireRecords() { clock += 86_400_000; },
		async expireEvents() { clock += 61_000; }
	}));

	it('answers a stored duplicate of a dropped topic without bringing it back', async () => {
		if (storage !== 'stream') return;
		const replay = create({ maxTopics: 1 });
		const opts = { producerId: 'p', requestId: 'r' };
		await replay.publishIdempotent(platform, 'room', 'said', 1, opts);
		await settled();
		await replay.publish(platform, 'other', 'said', 1);
		expect(await replay.publishIdempotent(platform, 'room', 'said', 1, opts)).toEqual({ seq: 1, isDuplicate: true });
		expect(await client.redis.exists(client.key('replay:seq:{room}'))).toBe(0);
		await replay.publish(platform, 'log', 'said', 1, { seq: 5 });
		await replay.publish(platform, 'other', 'said', 2);
		await expect(replay.publishIdempotent(platform, 'log', 'said', 1, opts)).rejects.toMatchObject({ code: 'REPLAY_SEQ_MODE' });
	});

	it('remembers a bounded number of dropped topics and forgets the first ones', async () => {
		const replay = create({ maxTopics: 1 });
		await replay.publish(platform, 'first', 'said', 1);
		await settled();
		await replay.publish(platform, 'second', 'said', 1);
		const at = clock;
		const names = Array.from({ length: MAX_DROPPED_TOPICS }, (_, i) => [at, 'filler-' + i]).flat();
		await client.redis.zadd(droppedKey(), ...names);
		await replay.publish(platform, 'third', 'said', 1);
		expect(await client.redis.zcard(droppedKey())).toBe(MAX_DROPPED_TOPICS);
		expect(await client.redis.exists(client.key('replay:vacant:{first}'))).toBe(0);
		expect(await client.redis.exists(client.key('replay:vacant:{second}'))).toBe(1);
		// Names whose day has passed go with the next dropped topic.
		clock += 86_400_000;
		await replay.publish(platform, 'fourth', 'said', 1);
		expect(await client.redis.zrange(droppedKey(), 0, -1)).toEqual(['third']);
	});

	it('does not count dropped topics as topics in use, also not in the first scan', async () => {
		const replay = create({ maxTopics: 2 });
		for (const topic of ['a', 'b', 'c', 'd']) { await replay.publish(platform, topic, 'said', 1); await settled(); }
		expect(await client.redis.zrange(droppedKey(), 0, -1)).toEqual(['a', 'b']);
		// A deployment whose bookkeeping was lost scans the keys again.
		for (const key of ['seed', 'topics', 'dropped']) await client.redis.del(client.key(`replay:${key}:{replay-topics}`));
		const fresh = create({ maxTopics: 10 });
		await fresh.publish(platform, 'e', 'said', 1);
		await settled();
		expect((await client.redis.zrange(client.key('replay:topics:{replay-topics}'), 0, -1)).sort()).toEqual(['c', 'd', 'e']);
		expect(await fresh.publish(platform, 'a', 'said', 2)).toMatchObject({ seq: 2 });
		expect((await client.redis.zrange(client.key('replay:topics:{replay-topics}'), 0, -1)).sort()).toEqual(['a', 'c', 'd', 'e']);
	});

	it('forgets no topic that is in use again', async () => {
		const replay = create({ maxTopics: 2 });
		await replay.publish(platform, 'log', 'said', 1, { seq: 10 });
		await settled();
		await replay.publish(platform, 'a', 'said', 1);
		await replay.publish(platform, 'b', 'said', 1);
		expect(await client.redis.zrange(droppedKey(), 0, -1)).toEqual(['log']);
		await replay.publish(platform, 'log', 'said', 2, { seq: 20 });
		expect(await client.redis.zrange(droppedKey(), 0, -1)).toEqual(['a']);
		// It returned after its name was read: the state key decides.
		await client.redis.zadd(droppedKey(), clock - 60_000, 'log', ...Array.from({ length: MAX_DROPPED_TOPICS }, (_, i) => [clock, 'filler-' + i]).flat());
		await replay.publish(platform, 'c', 'said', 1);
		expect(await client.redis.exists(client.key('replay:vacant:{a}'))).toBe(0);
		expect(await client.redis.get(client.key('replay:vacant:{log}'))).toBe('f:10');
		expect(await replay.read('log', 5)).toMatchObject({ seq: 20, complete: false });
	});
});
