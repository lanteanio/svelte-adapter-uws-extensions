import { beforeEach, expect, it, vi } from 'vitest';
import { createReplay } from '../../src/redis/replay.js';
import { createReplay as createPgReplay } from '../../src/postgres/replay.js';
import { isRoomOwnerEvent, roomOwnerKey } from '../../src/shared/room-owner-event.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPgClient } from '../helpers/mock-pg.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { roomOwnerErasureContract } from '../helpers/room-owner-erasure-contract.js';

let redis, pg, platform;
beforeEach(() => {
	redis = mockRedisClient('owners:');
	pg = mockPgClient();
	platform = mockPlatform();
});
const stores = {
	'redis sorted set': options => createReplay(redis, options),
	'redis stream': options => createReplay(redis, { storage: 'stream', ...options }),
	postgres: options => createPgReplay(pg, { cleanupInterval: 0, ...options })
};
for (const [name, create] of Object.entries(stores)) roomOwnerErasureContract(name, { create, platform: () => platform });

it('reads only owner topics from Redis without an extractor', async () => {
	for (const storage of ['sortedset', 'stream']) {
		const store = createReplay(redis, { storage });
		await store.publish(platform, 'chat', 'created', { id: 1 });
		await store.publish(platform, 'room:owner', 'set', { key: 'ann', reason: 'claimed' });
		const read = vi.spyOn(redis.redis, storage === 'stream' ? 'xrange' : 'zrange');
		expect(await store.purgeUser(null, 'ann')).toBe(1);
		expect(read.mock.calls.length).toBeGreaterThan(0);
		expect(read.mock.calls.every(([key]) => key.includes('{room:owner}'))).toBe(true);
		read.mockRestore();
	}
});

it('recognizes owner entries by topic, event and exact fields', () => {
	expect(isRoomOwnerEvent('r:owner', 'set', { key: null, reason: null })).toBe(true);
	expect(isRoomOwnerEvent('r:owners', 'set', { key: null, reason: null })).toBe(false);
	expect(isRoomOwnerEvent('r:owner', 'set', { key: 'a', reason: undefined })).toBe(false);
	expect(roomOwnerKey(false, 'a', 'ann')).toBe('ann');
	expect(roomOwnerKey(true, 'a', '@x')).toBe('@t/a/@x');
	expect(roomOwnerKey(true, null, '@x')).toBe('__auth_@x');
});
