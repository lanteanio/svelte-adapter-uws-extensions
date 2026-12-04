import { beforeEach, describe, vi } from 'vitest';
import { mockRedisClient } from '../../src/testing/mock-redis.js';
import { redisPageCases } from '../helpers/redis-dead-letter-page.js';

vi.mock('../../src/testing/_mock-lua.js', () => ({ hasLua: false, createMockLua: vi.fn() }));

describe('Redis dead-letter paging on the mock without a Lua VM', () => {
	let client;
	beforeEach(() => { client = mockRedisClient('page:'); });
	redisPageCases(() => [client, client]);
});
