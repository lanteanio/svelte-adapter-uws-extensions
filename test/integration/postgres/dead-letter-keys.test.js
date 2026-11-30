import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createDeadLetter } from '../../../src/postgres/dead-letter.js';
import { monotonicNow } from '../../../src/shared/runtime.js';

const table = 'svti_dlq_keys';
const byAuthor = rec => rec.data?.author;
const record = (over = {}) => ({ webhookId: 'hook', topic: 'room', event: 'event', data: { author: 'u1' }, attempts: 1, error: 'failed', ...over });

describe('postgres dead-letter capture keys', () => {
	let client, other, stores = [];
	const open = (options = {}, on = client) => { const store = createDeadLetter(on, { table, cleanupInterval: 0, ...options }); stores.push(store); return store; };
	const column = async (id, name) => (await client.query(`SELECT ${name} FROM ${table} WHERE ${table}_id = $1`, [id])).rows[0]?.[name];
	beforeAll(() => {
		client = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
		other = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
	});
	afterEach(async () => {
		for (const store of stores.splice(0)) store.destroy();
		await client.query(`DROP TABLE IF EXISTS ${table}, ${table}_purges, ${table}_scopes`);
		await client.query(`DROP FUNCTION IF EXISTS ${table}_scopes_sync()`);
		await client.query('DELETE FROM svti_schema_migrations WHERE table_name = $1', [table]);
	});
	afterAll(async () => { await client.end(); await other.end(); });

	it('stores one row for concurrent identical keyed captures from two pools', async () => {
		const a = open(), b = open({}, other);
		await a.ready();
		const ids = await Promise.all(Array.from({ length: 20 }, (_, i) => (i % 2 ? a : b).add(record({ key: 'k1', data: { author: 'u1', n: i } }))));
		expect(new Set(ids).size).toBe(1);
		expect(await a.count()).toBe(1);
		expect((await a.get(ids[0])).key).toBe('k1');
	});

	it('keeps keys apart by webhook and tenant, and returns the receipt without comparing content', async () => {
		const store = open();
		const ids = new Set();
		for (const over of [{}, { webhookId: 'other' }, { topic: '@t/a/room' }, { topic: '@t/~/room' }, { topic: '@t//room' }]) ids.add(await store.add(record({ key: 'shared', ...over })));
		expect(ids.size).toBe(5);
		const first = await store.add(record({ key: 'k1', data: { n: 1 } }));
		expect(await store.add(record({ key: 'k1', data: { n: 2 }, event: 'changed' }))).toBe(first);
		expect((await store.get(first)).data).toEqual({ n: 1 });
	});

	it('keeps keys with NUL and lone surrogates exact', async () => {
		const store = open();
		const keys = ['a\u0000b', 'a\ud800', 'a\ufffd', 'a\udc00'];
		const ids = [];
		for (const key of keys) ids.push(await store.add(record({ key })));
		expect(new Set(ids).size).toBe(4);
		for (let i = 0; i < keys.length; i++) {
			expect((await store.get(ids[i])).key).toBe(keys[i]);
			expect(await store.add(record({ key: keys[i] }))).toBe(ids[i]);
		}
	});

	it('releases a key with its record on remove, purge, expiry and eviction', async () => {
		const store = open({ forgetUserId: byAuthor, max: 2, ttlMs: 60000 });
		const removed = await store.add(record({ key: 'k1' }));
		expect(await store.remove(removed)).toBe(true);
		const replacement = await store.add(record({ key: 'k1' }));
		expect(replacement).not.toBe(removed);
		await store.purgeUser(null, 'u1');
		expect(await store.get(replacement)).toBeNull();
		expect(await store.add(record({ key: 'k1', data: { author: 'u2' } }))).not.toBe(replacement);
		const old = await store.add(record({ key: 'k2', data: { author: 'u2' } }));
		await client.query(`UPDATE ${table} SET failed_at = failed_at - 3600000 WHERE ${table}_id = $1`, [old]);
		expect(await store.add(record({ key: 'k2', data: { author: 'u2' } }))).not.toBe(old);
		for (const key of ['k3', 'k4', 'k5']) await store.add(record({ key, data: { author: 'u2' } }));
		expect(await store.count()).toBeLessThanOrEqual(2);
		const holders = (await client.query(`SELECT count(*)::int AS n FROM ${table} WHERE capture_hash IS NOT NULL`)).rows[0].n;
		expect(holders).toBe(await store.count());
	});

	it('drops a capture of an erased user before the receipt another user holds for the same key', async () => {
		const store = open({ forgetUserId: byAuthor });
		const keeper = await store.add(record({ key: 'shared', data: { author: 'keeper' } }));
		const startedAt = monotonicNow();
		await store.purgeUser(null, 'u1');
		expect(await store.add(record({ key: 'shared', startedAt }))).toBeNull();
		expect(await store.add(record({ key: 'shared', data: { author: 'u2' } }))).toBe(keeper);
	});

	it('writes the byte length of the data JSON with every new row', async () => {
		const store = open();
		const cases = [[{ text: '\u00e9' }, 13], [null, 4], [undefined, 4], [() => {}, 4], [{ toJSON() {} }, 4]];
		for (const [data, bytes] of cases) {
			const id = await store.add(record({ data, key: null }));
			expect(Number(await column(id, 'data_bytes'))).toBe(bytes);
		}
		const keyed = await store.add(record({ key: 'k1', data: { text: '\u00e9' } }));
		expect(Number(await column(keyed, 'data_bytes'))).toBe(13);
	});
});
