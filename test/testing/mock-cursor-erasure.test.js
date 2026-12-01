import { expect, it, vi } from 'vitest';
import { ERASE_FIELD, ERASE_SCRIPT } from '../../src/redis/cursor/erase.js';
import { mockRedisClient } from '../../src/testing/mock-redis.js';

vi.mock('../../src/testing/_mock-lua.js', () => ({ hasLua: false, createMockLua: vi.fn() }));

it.each([false, true])('returns and relays the selected generation without a Lua VM (old receipt retired: %s)', async retired => {
	const client = mockRedisClient(), peer = client.duplicate(), key = 'cursor:{room}', field = 'instance:1';
	try {
		const frames = [];
		peer.on('message', (_, message) => frames.push(JSON.parse(message)));
		await peer.subscribe('cursor:events');
		const value = JSON.stringify({ user: 'user', activation: 2, data: { x: 2 } });
		const prior = JSON.stringify({ subject: 'subject', activation: '1', state: 'deleted', nonce: 'old', ts: '100' });
		await client.redis.hset(key, field, value, ERASE_FIELD + field, prior);
		const erase = (expected, activation) => client.redis.eval(ERASE_SCRIPT, 1, key, field, ERASE_FIELD + field,
			'subject', expected, prior, 'user', '1', '200', 60, 'cursor:events', JSON.stringify({ payload: { key: field } }), 'new', activation);
		expect(await erase(value, '1')).toBe(0);
		expect(await client.redis.hget(key, field)).toBe(value);
		if (retired) await client.redis.hdel(key, ERASE_FIELD + field);
		expect(await erase('', '2')).toEqual([1, '2']);
		expect(await client.redis.hget(key, field)).toBeNull();
		await vi.waitFor(() => expect(frames).toEqual([{ payload: { key: field }, activation: '2' }]));
	} finally { await peer.quit(); await client.quit(); }
});
