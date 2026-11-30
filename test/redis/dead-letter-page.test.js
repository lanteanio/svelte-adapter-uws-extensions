import { beforeEach, describe } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { redisPageCases } from '../helpers/redis-dead-letter-page.js';

describe('Redis dead-letter paging', () => {
	let client;
	beforeEach(() => { client = mockRedisClient('page:'); });
	redisPageCases(() => [client, client]);
});
