import { beforeEach, describe } from 'vitest';
import { mockRedisClient } from '../../src/testing/mock-redis.js';
import { redisPageCases } from '../helpers/redis-dead-letter-page.js';

describe('Redis dead-letter paging on the mock', () => {
	let client;
	beforeEach(() => { client = mockRedisClient('page:'); });
	redisPageCases(() => [client, client]);
});
