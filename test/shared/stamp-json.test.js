import { afterEach, describe, expect, it } from 'vitest';
import { ERASE_FIELD, SNAPSHOT_SCRIPT, erasureStateKey } from '../../src/redis/cursor/erase.js';
import { READ_REDIS_NOW, REDIS_NOW, STAMP_JSON } from '../../src/shared/scripts.js';
import { mockRedisClient } from '../helpers/mock-redis.js';

const clients = [];
afterEach(async () => { for (const client of clients.splice(0)) await client.quit(); });

const STAMP_ALL = `${REDIS_NOW}\n${STAMP_JSON}\nfor i = 1, #ARGV do ARGV[i] = stamp(ARGV[i]) end\nreturn ARGV`;

describe('primary-clock JSON stamp', () => {
	it('formats the stamp once per script call', () => {
		expect(STAMP_JSON.match(/string\.format/g)).toHaveLength(1);
		expect(STAMP_JSON.slice(STAMP_JSON.indexOf('local function stamp'))).not.toContain('string.format');
	});

	it('stamps every value of one call with the identical primary-clock stamp', async () => {
		const client = mockRedisClient(); clients.push(client);
		const values = ['{}', '{"a":1}', '{"user":{"id":"u"},"data":{"list":[]}}', ...Array.from({ length: 64 }, (_, i) => JSON.stringify({ i }))];
		const before = await client.redis.eval(READ_REDIS_NOW, 1, 'stamp:{k}');
		const stamped = await client.redis.eval(STAMP_ALL, 1, 'stamp:{k}', ...values);
		const after = await client.redis.eval(READ_REDIS_NOW, 1, 'stamp:{k}');
		const stamps = stamped.map(value => JSON.parse(value).ts);
		expect(new Set(stamps).size).toBe(1);
		const [ts] = stamps;
		expect(Number.isSafeInteger(ts)).toBe(true);
		expect(ts).toBeGreaterThanOrEqual(Number(before));
		expect(ts).toBeLessThanOrEqual(Number(after));
		expect(stamped[0]).toBe(`{"ts":${ts}}`);
		expect(stamped[2]).toBe(`{"user":{"id":"u"},"data":{"list":[]},"ts":${ts}}`);
	});

	it('stores one stamp for every cursor in a snapshot write', async () => {
		const client = mockRedisClient(); clients.push(client);
		const hash = client.key('cursor:{room}');
		const args = [];
		for (let i = 0; i < 8; i++) args.push(`instance:${i}`, JSON.stringify({ user: { id: `u${i}` }, data: { x: i }, activation: i + 1 }));
		expect(await client.redis.eval(SNAPSHOT_SCRIPT, 2, hash, erasureStateKey(hash), ERASE_FIELD, 30, ...args)).toBe(8);
		const stored = Object.values(await client.redis.hgetall(hash)).map(value => JSON.parse(value));
		expect(stored).toHaveLength(8);
		expect(new Set(stored.map(entry => entry.ts)).size).toBe(1);
		expect(stored.map(entry => entry.activation).sort((a, b) => a - b)).toEqual([1, 2, 3, 4, 5, 6, 7, 8]);
	});
});
