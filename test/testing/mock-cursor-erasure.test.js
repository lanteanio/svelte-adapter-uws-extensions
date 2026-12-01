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
		expect(await client.redis.hget(key, ERASE_FIELD + field)).toBeNull();
		if (!retired) await client.redis.hset(key, ERASE_FIELD + field, prior);
		expect(await erase('', '2')).toEqual([1, '2']);
		expect(await client.redis.hget(key, field)).toBeNull();
		await vi.waitFor(() => expect(frames).toEqual([{ payload: { key: field }, activation: '2' }]));

		// A retry that sees a replacement incomplete receipt for the selected row fails closed.
		const nextValue = JSON.stringify({ user: 'user', activation: 3, data: { x: 3 } });
		const incomplete = JSON.stringify({ subject: 'subject', activation: '3', state: 'prepared', nonce: 'other', ts: '250' });
		await client.redis.hset(key, field, nextValue, ERASE_FIELD + field, incomplete);
		expect(await erase(nextValue, '3')).toBe(-1);
		expect(await client.redis.hget(key, field)).toBe(nextValue);

		// A retry for an older activation never deletes a live newer-activation incomplete receipt.
		expect(await client.redis.eval(ERASE_SCRIPT, 1, key, field, ERASE_FIELD + field,
			'subject', '', incomplete, 'user', '1', '260', 60, 'cursor:events',
			JSON.stringify({ payload: { key: field } }), 'old-retry', '2')).toBe(-1);
		expect(await client.redis.hget(key, ERASE_FIELD + field)).toBe(incomplete);
	} finally { await peer.quit(); await client.quit(); }
});
