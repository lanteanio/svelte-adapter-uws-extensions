import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { createDeadLetter } from '../../../src/redis/dead-letter.js';
import { monotonicNow } from '../../../src/shared/runtime.js';
import { keySlot } from '../../../src/shared/cluster.js';

const byAuthor = rec => rec.data?.author;
const rec = (over = {}) => ({ webhookId: 'hook', topic: 'orders', event: 'created', data: { author: 'u1' }, attempts: 1, error: 'failed', ...over });

describe('redis dead-letter keyed captures on a real server', () => {
	let client, other;
	const k = name => client.key('dlq:' + name + ':{dlq}');
	beforeAll(() => {
		client = createBackendClient({ keyPrefix: 'inttest-dlq-keyed:' });
		other = createBackendClient({ keyPrefix: 'inttest-dlq-keyed:' });
	});
	beforeEach(async () => { await resetBackendKeys(client); });
	afterAll(async () => { await resetBackendKeys(client); await client.quit(); await other.quit(); });

	it('keeps every key of the collection, receipts and byte lengths included, on one slot', () => {
		const slot = keySlot(k('recs'));
		for (const name of ['seq', 'order', 'tenant', 'tenant-order', 'tenant-size', 'tenant-rank', 'capture', 'capture-owner', 'bytes']) expect(keySlot(k(name))).toBe(slot);
		expect(keySlot(client.key('dlq:tombstone:v2:{dlq}:' + JSON.stringify([null, 'u1'])))).toBe(slot);
	});

	it('stores one record for concurrent identical keyed captures from two connections', async () => {
		const a = createDeadLetter(client), b = createDeadLetter(other);
		const ids = await Promise.all(Array.from({ length: 20 }, (_, i) => (i % 2 ? a : b).add(rec({ key: 'k1', data: { author: 'u1', n: i } }))));
		expect(new Set(ids).size).toBe(1);
		expect(await a.count()).toBe(1);
		expect(Object.keys(await client.redis.hgetall(k('capture')))).toHaveLength(1);
		expect(Object.keys(await client.redis.hgetall(k('bytes')))).toEqual([ids[0]]);
	});

	it('returns the retained receipt across stores and releases the key with its record', async () => {
		const a = createDeadLetter(client), b = createDeadLetter(other);
		const id = await a.add(rec({ key: 'k1' }));
		expect(await b.add(rec({ key: 'k1', data: { author: 'u1', changed: true } }))).toBe(id);
		expect((await b.get(id)).key).toBe('k1');
		expect(await b.remove(id)).toBe(true);
		expect(await client.redis.hget(k('bytes'), id)).toBeNull();
		expect(await client.redis.hget(k('capture-owner'), id)).toBeNull();
		expect(await a.add(rec({ key: 'k1' }))).not.toBe(id);
	});

	it('drops a capture of an erased user before the receipt another user holds for the same key', async () => {
		const store = createDeadLetter(client, { forgetUserId: byAuthor });
		const keeper = await store.add(rec({ key: 'shared', data: { author: 'keeper' } }));
		const startedAt = monotonicNow();
		await store.purgeUser(null, 'u1');
		expect(await store.add(rec({ key: 'shared', startedAt }))).toBeNull();
		expect((await store.get(keeper)).data.author).toBe('keeper');
		expect(await store.add(rec({ key: 'shared', data: { author: 'u2' } }))).toBe(keeper);
	});

	it('keeps retention on the rank after a keyed repeat or serialization refusal expires another record', async () => {
		const store = createDeadLetter(client, { ttlMs: 60000 });
		const old = await store.add(rec());
		const holder = await store.add(rec({ key: 'held' }));
		await client.redis.zadd(k('order'), 'XX', 1, old);
		expect(await store.add(rec({ key: 'held' }))).toBe(holder);
		expect(await store.get(old)).toBeNull();
		expect(await client.redis.pttl(k('tenant-rank'))).toBeGreaterThan(0);

		const old2 = await store.add(rec());
		await client.redis.zadd(k('order'), 'XX', 1, old2);
		await expect(store.add(rec({ key: 'absent', data: { n: 1n } }))).rejects.toThrow(TypeError);
		expect(await store.get(old2)).toBeNull();
		expect(await client.redis.pttl(k('tenant-rank'))).toBeGreaterThan(0);
	});

	it('records the byte length of the data JSON and stores failedAt on the server clock', async () => {
		const store = createDeadLetter(client);
		const id = await store.add(rec({ data: { text: '\u00e9' }, failedAt: Date.now() + 3_600_000 }));
		expect(Number(await client.redis.hget(k('bytes'), id))).toBe(Buffer.byteLength(JSON.stringify({ text: '\u00e9' })));
		const stored = await store.get(id);
		expect(stored.failedAt).toBeLessThanOrEqual(Date.now() + 1000);
		expect(stored.data).toEqual({ text: '\u00e9' });
	});

	it('preserves an undefined serialization failure and omits data without JSON text', async () => {
		const store = createDeadLetter(client);
		const bad = { toJSON() { throw undefined; } };
		await expect(store.add(rec({ data: bad }))).rejects.toBeUndefined();
		await expect(store.add(rec({ data: bad, key: 'absent' }))).rejects.toBeUndefined();
		const holder = await store.add(rec({ key: 'held' }));
		expect(await store.add(rec({ data: bad, key: 'held' }))).toBe(holder);
		for (const data of [undefined, Symbol('no JSON'), () => {}, { toJSON() {} }]) {
			const id = await store.add(rec({ data }));
			expect(await client.redis.hget(k('bytes'), id)).toBe('0');
			expect(JSON.parse(await client.redis.hget(k('recs'), id))).not.toHaveProperty('data');
		}
	});

	it('releases keys and byte lengths on eviction and clear', async () => {
		const store = createDeadLetter(client, { max: 2 });
		const first = await store.add(rec({ key: 'k1' }));
		await store.add(rec({ key: 'k2' }));
		await store.add(rec({ key: 'k3' }));
		expect(await client.redis.hget(k('bytes'), first)).toBeNull();
		expect(Object.keys(await client.redis.hgetall(k('capture')))).toHaveLength(2);
		await store.clear();
		for (const name of ['capture', 'capture-owner', 'bytes']) expect(await client.redis.exists(k(name))).toBe(0);
	});
});
