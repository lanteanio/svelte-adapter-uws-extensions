import { expect, it } from 'vitest';
import { createDeadLetter } from '../../src/redis/dead-letter.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';

export const capture = (topic, at, data) => ({ topic, data, failedAt: at, webhookId: 'w', event: 'failed', attempts: 1, error: 'failed' });
const ids = result => result.records.map(row => row.id);
/** The IDs of every page of one traversal, in order. */
async function walk(store, topic) {
	const out = [];
	let after = null;
	for (let step = 0; step < 50; step++) {
		const page = await store.page({ topic, after });
		out.push(...ids(page));
		after = page.next;
		if (after === null) return out;
	}
	throw new Error('the traversal did not end');
}
export function redisPageCases(connections) {
	const key = (client, name) => client.key('dlq:' + name + ':{dlq}');
	/** Store rows the way a writer of an earlier release did: record and order only. */
	async function legacy(client, rows) {
		for (const [id, at, json] of rows) {
			await client.redis.hset(key(client, 'recs'), id, json);
			await client.redis.zadd(key(client, 'order'), at, id);
		}
	}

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

	it('charges the UTF-8 bytes of the data JSON and isolates first oversize and legacy rows', async () => {
		const [client] = connections();
		const store = createDeadLetter(client);
		// Two, three and four UTF-8 bytes for one, one and two UTF-16 code units.
		const [two, three, four] = [0xe9, 0x20ac, 0x1f600].map(code => String.fromCodePoint(code));
		const older = await store.add(capture('t', 10, 0));
		const unknown = await store.add(capture('t', 20, 'legacy'));
		const over = await store.add(capture('t', 30, four + four));
		const fits = await store.add(capture('t', 40, three));
		const first = await store.add(capture('t', 50, two));
		expect((await client.redis.hmget(key(client, 'bytes'), first, fits, over)).map(Number)).toEqual([4, 5, 10]);
		await client.redis.hdel(key(client, 'bytes'), unknown);
		// UTF-16 lengths (3, 3 and 6) would put first and fits on one page of 8.
		for (const [maxBytes, expected] of [[8, [[first], [fits], [over], [unknown], [older]]], [9, [[first, fits], [over], [unknown], [older]]]]) {
			const pages = [];
			let next = null;
			for (let i = 0; i < expected.length; i++) {
				const page = await store.page({ after: next, maxBytes });
				pages.push(ids(page));
				next = page.next;
			}
			expect(pages).toEqual(expected);
			expect(next).toBeNull();
		}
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

	it('pages a queue that 0.6.0-next.66 indexed before and after ready() rebuilds it', async () => {
		const [client, other] = connections();
		const store = createDeadLetter(client, { max: 4 });
		const stored = [];
		for (let i = 1; i <= 3; i++) stored.unshift(await store.add(capture(i === 2 ? 'other' : 'topic', i, i)));
		// That release kept the last indexed ID without the generation.
		await client.redis.set(key(client, 'page-seq'), stored[0]);
		const upgraded = createDeadLetter(other, { max: 4 });
		expect(await walk(upgraded)).toEqual(stored);
		expect(await upgraded.count({ topic: 'topic' })).toBe(2);
		for (let i = 4; i <= 5; i++) stored.unshift(await upgraded.add(capture('topic', i, i)));
		stored.pop();
		await upgraded.remove(stored.splice(1, 1)[0]);
		expect(await walk(upgraded)).toEqual(stored);
		expect(await walk(upgraded, 'topic')).toEqual([stored[0], stored[1]]);
		await upgraded.ready();
		expect(await client.redis.get(key(client, 'page-seq'))).toBe(await client.redis.get(key(client, 'page-generation')) + ':' + stored[0]);
		expect(await walk(upgraded)).toEqual(stored);
		// A record that release did not index itself still needs ready().
		await client.redis.set(key(client, 'page-seq'), stored[1]);
		await expect(upgraded.page()).rejects.toThrow('call ready()');
	});

	it('keeps pages bounded at capacity while another connection captures', async () => {
		const [client, other] = connections();
		const store = createDeadLetter(client, { max: 3 }), writer = createDeadLetter(other, { max: 3 });
		for (let i = 1; i <= 3; i++) await writer.add(capture('t', i, i));
		await store.ready();
		const own = Object.hasOwn(client.redis, 'zscan');
		const zscan = client.redis.zscan;
		client.redis.zscan = () => { throw new Error('page read scanned the order set'); };
		try {
			for (let i = 4; i <= 6; i++) await writer.add(capture('t', i, i));
			expect(await walk(store, 't')).toEqual(['6', '5', '4']);
			expect(await store.count({ topic: 't' })).toBe(3);
		} finally {
			if (own) client.redis.zscan = zscan;
			else delete client.redis.zscan;
		}
	});

	it('rebuilds stale topic and ordering metadata after a restore reuses every id', async () => {
		const [client, other] = connections();
		const previous = createDeadLetter(client);
		await previous.add(capture('removed', 30, 0));
		await previous.add(capture('removed', 40, 0));
		const cursor = (await previous.page({ limit: 1 })).next;
		// The retained rows have the same ids, count and sequence as the
		// restored indexes. Only the authoritative record and order keys agree.
		await legacy(client, [
			['1', 60, JSON.stringify(capture('restored', 60, 'larger payload'))],
			['2', 40, JSON.stringify(capture('restored', 40, 'other'))]
		]);
		await client.redis.set(key(client, 'page-seq'), '2');
		const store = createDeadLetter(other);
		await Promise.all([store.ready(), previous.ready()]);
		expect(await walk(store, 'restored')).toEqual(['1', '2']);
		expect(await walk(previous)).toEqual(['1', '2']);
		expect(await store.count({ topic: 'removed' })).toBe(0);
		expect(await store.count({ topic: 'restored' })).toBe(2);
		expect(ids(await store.page({ maxBytes: 2 }))).toEqual(['1']);
		await expect(store.page({ after: cursor })).rejects.toMatchObject({ code: 'INVALID_REQUEST' });
		const next = (await store.page({ limit: 1 })).next;
		await store.ready();
		expect(ids(await previous.page({ after: next }))).toEqual(['2']);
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

	it('indexes a legacy record that does not parse in the global order only, without a breaker failure', async () => {
		const [client, other] = connections();
		const breaker = createCircuitBreaker({ failureThreshold: 1 });
		const a = createDeadLetter(client, { breaker }), b = createDeadLetter(other);
		await legacy(client, [['1', 10, JSON.stringify(capture('t', 10, 'one'))], ['2', 10, '{"topic":"t",'], ['3', 10, 'null'], ['4', 10, JSON.stringify(capture('t', 10, 'four'))]]);
		await client.redis.set(key(client, 'seq'), 4);
		await a.ready();
		expect(breaker.state).toBe('healthy');
		expect(breaker.failures).toBe(0);
		expect(await client.redis.zcard(key(client, 'page'))).toBe(4);
		expect(await client.redis.zcard(key(client, 'topic-page'))).toBe(2);
		expect(await walk(b)).toEqual(['4', '1']);
		expect(await walk(b, 't')).toEqual(['4', '1']);
		expect(await b.count({ topic: 't' })).toBe(2);
		expect(await b.remove('2')).toBe(true);
		expect(await client.redis.zcard(key(client, 'page'))).toBe(3);
		expect(await client.redis.hlen(key(client, 'page-member'))).toBe(3);
	});

	it.each([false, true])('repairs orphan and missing page entries (balanced counts: %s)', async balanced => {
		const [client, other] = connections();
		const a = createDeadLetter(client, { max: 150 }), b = createDeadLetter(other);
		const kept = await a.add(capture('t', 10, 'kept'));
		const gone = [await a.add(capture('u', 20, 'gone'))];
		// Put the last orphan beyond the first pruning window.
		for (let i = 0; i < 100; i++) await a.add(capture('other', 25, i));
		gone.push(await a.add(capture('u', 30, 'gone')));
		// Simulate incomplete indexes after restoring the collection.
		for (const id of gone) {
			await client.redis.hdel(key(client, 'recs'), id);
			await client.redis.zrem(key(client, 'order'), id);
		}
		const added = String(await client.redis.incr(key(client, 'seq')));
		const rows = [[added, 40, JSON.stringify(capture('t', 40, 'added'))]];
		if (balanced) {
			const second = String(await client.redis.incr(key(client, 'seq')));
			rows.push([second, 45, JSON.stringify(capture('other', 45, 'added'))]);
		}
		await legacy(client, rows);
		// Reads stay bounded. Only preparation traverses the collection.
		await expect(b.count({ topic: 't' })).rejects.toThrow('ready()');
		await expect(b.page()).rejects.toThrow('ready()');
		await b.ready();
		for (const name of ['page', 'topic-page']) {
			expect(await client.redis.zcard(key(client, name))).toBe(balanced ? 103 : 102);
		}
		expect(await client.redis.hlen(key(client, 'page-member'))).toBe(balanced ? 103 : 102);
		expect(await a.count({ topic: 't' })).toBe(2);
		expect(await a.count({ topic: 'u' })).toBe(0);
		expect(await walk(a, 't')).toEqual([added, kept]);
		expect(await walk(a)).toContain(added);
	});

	it('rejects an incomplete index after an interrupted restore without a breaker failure', async () => {
		const [client] = connections();
		const breaker = createCircuitBreaker({ failureThreshold: 1 });
		const store = createDeadLetter(client, { breaker });
		await legacy(client, [['1', 10, JSON.stringify(capture('t', 10, 'one'))]]);
		await client.redis.set(key(client, 'seq'), 1);
		const own = Object.hasOwn(client.redis, 'zscan');
		const zscan = client.redis.zscan;
		// An incomplete restore leaves an unindexed row behind the scan.
		client.redis.zscan = async (...args) => {
			const reply = await zscan.apply(client.redis, args);
			await legacy(client, [['2', 20, JSON.stringify(capture('t', 20, 'two'))]]);
			return reply;
		};
		try {
			await expect(store.ready()).rejects.toThrow('call ready() again');
		} finally {
			if (own) client.redis.zscan = zscan;
			else delete client.redis.zscan;
		}
		expect(breaker.state).toBe('healthy');
		expect(breaker.failures).toBe(0);
		await store.ready();
		expect(await walk(store)).toEqual(['2', '1']);
	});
}
