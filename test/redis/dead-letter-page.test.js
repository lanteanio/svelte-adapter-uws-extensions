import { beforeEach, describe, expect, it } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { redisPageCases } from '../helpers/redis-dead-letter-page.js';

describe('Redis dead-letter paging', () => {
	let client;
	beforeEach(() => { client = mockRedisClient('page:'); });
	redisPageCases(() => [client, client]);

	it('models MATCH and COUNT independently when scanning legacy sorted-set metadata', async () => {
		await client.redis.zadd('legacy', 1, 'other');
		await client.redis.zadd('legacy', 2, 'row2');
		const [cursor, first] = await client.redis.zscan('legacy', '0', 'MATCH', 'row*', 'COUNT', 1);
		expect(first).toEqual([]);
		expect(await client.redis.zscan('legacy', cursor, 'COUNT', 1, 'MATCH', 'row*')).toEqual(['0', ['row2', '2']]);
	});
});
