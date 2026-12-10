import { describe, it, expect } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createDeadLetter } from '../../src/redis/dead-letter.js';
import { createDeadLetter as createNext65DeadLetter } from '../fixtures/dead-letter-next65.js';

const capture = (n, topic = 't') => ({ webhookId: 'w', topic, event: 'e', data: { n }, attempts: 1, error: 'x', failedAt: 1000 + n });
const numbers = (records) => records.map((row) => row.data.n);

async function walk(store, topic) {
	const out = [];
	let after = null;
	for (let step = 0; step < 20; step++) {
		const page = await store.page({ topic, after, limit: 2 });
		out.push(...numbers(page.records));
		after = page.next;
		if (after === null) return out;
	}
	throw new Error('the traversal did not end');
}

// Both releases share one collection. The older store runs on its own
// connection, as a separate process does, so its scripts never meet ours.
function stores(options) {
	const client = mockRedisClient();
	const store = createDeadLetter(client, options);
	const older = createNext65DeadLetter({ redis: client.redis.duplicate(), key: client.key }, options);
	return { client, store, older };
}

describe('redis dead-letter paging while a 0.6.0-next.65 writer shares the queue', () => {
	const options = { max: 3, forgetUserId: () => null };

	it('pages and counts a record the older writer captured at the cap', async () => {
		const { store, older } = stores(options);
		for (let n = 1; n <= 3; n++) await store.add(capture(n));
		await store.ready();
		expect(numbers((await store.page({ topic: 't' })).records)).toEqual([3, 2, 1]);
		// It evicts record 1 and stores record 4 without a page entry.
		await older.add(capture(4));
		expect(numbers(await store.list({ topic: 't' }))).toEqual([4, 3, 2]);
		// The older writer stores no byte size, so its record is a page of its own.
		const page = await store.page({ topic: 't' });
		expect(numbers(page.records)).toEqual([4]);
		expect(numbers((await store.page({ topic: 't', after: page.next })).records)).toEqual([3, 2]);
		expect(await walk(store)).toEqual([4, 3, 2]);
		expect(await store.count({ topic: 't' })).toBe(3);
	});

	it('keeps that record visible after later captures of the current release', async () => {
		const { store, older } = stores(options);
		for (let n = 1; n <= 3; n++) await store.add(capture(n));
		await store.ready();
		await older.add(capture(4));
		await store.add(capture(5));
		expect(numbers(await store.list({ topic: 't' }))).toEqual([5, 4, 3]);
		expect(await walk(store, 't')).toEqual([5, 4, 3]);
		expect(await walk(store)).toEqual([5, 4, 3]);
		expect(await store.count({ topic: 't' })).toBe(3);
	});

	it('counts and pages correctly after the older writer removes, purges and captures between reads', async () => {
		const { store, older } = stores({ max: 10, forgetUserId: (row) => row.data.user });
		const user = (n, name) => ({ ...capture(n, n % 2 ? 'odd' : 'even'), data: { n, user: name } });
		for (let n = 1; n <= 6; n++) await store.add(user(n, n === 2 ? 'gone' : 'kept'));
		await store.ready();
		const ids = (await store.list()).map((row) => row.id);
		expect(await older.remove(ids.at(-1))).toBe(true);
		expect(await older.purgeUser(null, 'gone')).toBe(1);
		await older.add(user(7, 'kept'));
		expect(await store.count({ topic: 'odd' })).toBe(3);
		expect(await store.count({ topic: 'even' })).toBe(2);
		expect(await walk(store, 'odd')).toEqual([7, 5, 3]);
		await older.add(user(8, 'kept'));
		expect(await walk(store)).toEqual([8, 7, 6, 5, 4, 3]);
	});

	it('serves pages from the index without scanning while only current writers capture', async () => {
		const { client, store } = stores(options);
		for (let n = 1; n <= 3; n++) await store.add(capture(n));
		await store.ready();
		const zscan = client.redis.zscan;
		let scans = 0;
		client.redis.zscan = (...args) => { scans++; return zscan.apply(client.redis, args); };
		for (let n = 4; n <= 6; n++) await store.add(capture(n));
		expect(await walk(store, 't')).toEqual([6, 5, 4]);
		expect(await store.count({ topic: 't' })).toBe(3);
		expect(scans).toBe(0);
	});
});
