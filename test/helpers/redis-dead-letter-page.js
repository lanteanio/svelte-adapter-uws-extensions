import { expect, it } from 'vitest';
import { createDeadLetter } from '../../src/redis/dead-letter.js';

export const capture = (topic, at, data) => ({ topic, data, failedAt: at, webhookId: 'w', event: 'failed', attempts: 1, error: 'failed' });
const ids = result => result.records.map(row => row.id);
export function redisPageCases(connections) {
	const key = (client, name) => client.key('dlq:' + name + ':{dlq}');

	it('continues exact topic and bigint order across workers, deletes and new arrivals', async () => {
		const [client, other] = connections();
		const a = createDeadLetter(client), b = createDeadLetter(other);
		await client.redis.set(key(client, 'seq'), '9007199254740991');
		const old = await a.add(capture('rare', 10, 'older'));
		const tied = [];
		for (let i = 0; i < 4; i++) tied.push(await a.add(capture('rare', 50, i)));
		await a.add(capture('rarer', 100, 'other'));
		const first = await a.page({ limit: 2, topic: 'rare' });
		expect(ids(first)).toEqual([tied[3], tied[2]]);
		await b.remove(tied[2]);
		await b.add(capture('rare', 75, 'above'));
		const below = await b.add(capture('rare', 25, 'below'));
		const next = await b.page({ topic: 'rare', after: first.next });
		expect(ids(next)).toEqual([tied[1], tied[0], below, old]);
		expect(next.next).toBeNull();
		expect(await a.count({ topic: 'rare' })).toBe(6);
		await expect(b.page({ after: first.next })).rejects.toMatchObject({ name: 'TypeError', code: 'INVALID_REQUEST' });
		await expect(b.page({ topic: 'rarer', after: first.next })).rejects.toMatchObject({ code: 'INVALID_REQUEST' });
	});

	it('charges UTF-8 bytes and isolates first oversize and legacy rows', async () => {
		const [client] = connections();
		const store = createDeadLetter(client);
		const older = await store.add(capture('t', 10, 0));
		const unknown = await store.add(capture('t', 20, 'legacy'));
		const over = await store.add(capture('t', 30, '?'));
		const first = await store.add(capture('t', 40, 1));
		await client.redis.hdel(key(client, 'bytes'), unknown);
		let next = null;
		for (const expected of [first, over, unknown, older]) {
			const page = await store.page({ after: next, maxBytes: 3 });
			expect(ids(page)).toEqual([expected]);
			next = page.next;
		}
		expect(next).toBeNull();
	});

	it('charges orphaned candidates to the limit and invalidates cursors when IDs can be reused', async () => {
		const [client] = connections();
		const store = createDeadLetter(client);
		const older = await store.add(capture('t', 10, 'older'));
		const missing = await store.add(capture('t', 20, 'missing'));
		await client.redis.hdel(key(client, 'recs'), missing);
		const hole = await store.page({ topic: 't', limit: 1 });
		expect(hole.records).toEqual([]);
		expect(typeof hole.next).toBe('string');
		expect(ids(await store.page({ topic: 't', after: hole.next }))).toEqual([older]);
		await store.clear();
		expect(await store.add(capture('t', 10, 'new queue'))).toBe(older);
		await expect(store.page({ topic: 't', after: hole.next })).rejects.toMatchObject({ code: 'INVALID_REQUEST' });
	});

	it('binds cursors to their namespace even if its generation was copied, and rejects malformed requests', async () => {
		const [client] = connections();
		const a = createDeadLetter(client);
		await a.add(capture('rare', 10, 'older'));
		await a.add(capture('rare', 20, 'newer'));
		const first = await a.page({ topic: 'rare', limit: 1 });
		const other = { redis: client.redis, key: suffix => client.key('foreign:' + suffix) };
		await client.redis.set(key(other, 'page-generation'), await client.redis.get(key(client, 'page-generation')));
		await expect(createDeadLetter(other).page({ topic: 'rare', after: first.next })).rejects.toMatchObject({ name: 'TypeError', code: 'INVALID_REQUEST' });
		for (const request of [{ limit: 0 }, { limit: 1001 }, { maxBytes: 67108865 }, { after: 'bad' }, { topic: null }]) {
			await expect(a.page(request)).rejects.toMatchObject({ name: 'TypeError', code: 'INVALID_REQUEST' });
		}
	});

	it('prepares legacy rows outside the read path and preserves exact escaped topic names', async () => {
		const [client, other] = connections();
		const a = createDeadLetter(client), b = createDeadLetter(other);
		for (const [id, topic] of [['1', '\ud800'], ['2', '\ud801'], ['3', '']]) {
			await client.redis.hset(key(client, 'recs'), id, JSON.stringify(capture(topic, 10, id)));
			await client.redis.zadd(key(client, 'order'), 10, id);
		}
		await client.redis.set(key(client, 'seq'), 3);
		await expect(a.page({ limit: 1 })).rejects.toThrow('ready()');
		await Promise.all([a.ready(), a.ready(), b.ready()]);
		expect(ids(await b.page({ topic: '\ud800' }))).toEqual(['1']);
		expect(ids(await b.page({ topic: '\ud801' }))).toEqual(['2']);
		expect(await b.count({ topic: '' })).toBe(1);
		expect(ids(await a.page())).toEqual(['3']);
	});

	it('preserves the full ordered Redis double scores accepted by legacy writers', async () => {
		const [client, other] = connections();
		const a = createDeadLetter(client), b = createDeadLetter(other);
		const values = [-Number.MAX_VALUE, -2.75, -2.25, -1, -Number.MIN_VALUE, 0, Number.MIN_VALUE, 1.25, 1.75, Number.MAX_VALUE];
		for (const [offset, at] of values.entries()) {
			const id = String(20 - offset); // IDs deliberately oppose the failure-time order.
			await client.redis.hset(key(client, 'recs'), id, JSON.stringify(capture('legacy', at, id)));
			await client.redis.zadd(key(client, 'order'), at, id);
		}
		await client.redis.set(key(client, 'seq'), 20);
		await a.ready();
		for (const topic of [undefined, 'legacy']) {
			let next = null;
			const result = [];
			for (let step = 0; step <= values.length; step++) {
				const page = await b.page({ topic, limit: 1, after: next });
				result.push(...page.records.map(row => row.failedAt));
				next = page.next;
				if (next === null) break;
			}
			expect(next).toBeNull();
			expect(result).toEqual(values.toReversed());
		}
	});

	it('updates both order indexes on eviction, erasure and retention', async () => {
		const [client] = connections();
		const store = createDeadLetter(client, { max: 2, forgetUserId: row => row.data });
		await store.add(capture('one', 5, 'u0'));
		await store.add(capture('two', 10, 'u1'));
		const kept = await store.add(capture('one', 20, 'u2'));
		expect(await store.count({ topic: 'one' })).toBe(1);
		expect(await store.purgeUser(null, 'u1')).toBe(1);
		expect(await store.count({ topic: 'two' })).toBe(0);
		expect(ids(await store.page())).toEqual([kept]);
		const expiring = createDeadLetter(client, { ttlMs: 20000 });
		expect(await expiring.count({ topic: 'one' })).toBe(0);
		expect(await expiring.page({ topic: 'one' })).toEqual({ records: [], next: null });
		await expiring.add(capture('live', 0, 'fresh'));
		expect(await client.redis.zcard(key(client, 'topic-page'))).toBe(1);
	});
}
