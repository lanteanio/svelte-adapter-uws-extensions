import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createDeadLetter } from '../../../src/postgres/dead-letter.js';
import { monotonicNow } from '../../../src/shared/runtime.js';

const table = 'svti_dlq_keys';
const byAuthor = rec => rec.data?.author;
const record = (over = {}) => ({ webhookId: 'hook', topic: 'room', event: 'event', data: { author: 'u1' }, attempts: 1, error: 'failed', ...over });

describe('postgres dead-letter capture keys', () => {
	let client, other, stores = [];
	async function open(options = {}, on = client) {
		const store = createDeadLetter(on, { table, cleanupInterval: 0, ...options });
		stores.push(store);
		// Prepare the fresh schema outside each capture's five-second deadline.
		await store.ready();
		return store;
	}
	const column = async (id, name) => (await client.query(`SELECT ${name} FROM ${table} WHERE ${table}_id = $1`, [id])).rows[0]?.[name];
	beforeAll(() => {
		client = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
		other = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
	});
	afterEach(async () => {
		for (const store of stores.splice(0)) store.destroy();
		await client.query(`DROP TABLE IF EXISTS ${table}, ${table}_purges, ${table}_scopes`);
		await client.query(`DROP FUNCTION IF EXISTS ${table}_scopes_sync()`);
		await client.query('DROP FUNCTION IF EXISTS svti_dlq_pause_keyed()');
		await client.query('DELETE FROM svti_schema_migrations WHERE table_name = $1', [table]);
	});
	afterAll(async () => { await client.end(); await other.end(); });

	it('stores one row for concurrent identical keyed captures from two pools', async () => {
		const a = await open(), b = await open({}, other);
		const ids = await Promise.all(Array.from({ length: 20 }, (_, i) => (i % 2 ? a : b).add(record({ key: 'k1', data: { author: 'u1', n: i } }))));
		expect(new Set(ids).size).toBe(1);
		expect(await a.count()).toBe(1);
		expect((await a.get(ids[0])).key).toBe('k1');
	});

	it('replaces an expired holder that commits while a fresh capture waits on its key', async () => {
		const withoutCleanup = base => ({
			...base,
			async query(sql, values) {
				if (typeof sql === 'string' && sql.trim().startsWith('WITH expired AS')) throw new Error('cleanup paused');
				return base.query(sql, values);
			},
			async connect() {
				const tx = await base.connect();
				return {
					...tx,
					async query(sql, values) {
						if (typeof sql === 'string' && sql.trim().startsWith('WITH expired AS')) throw new Error('cleanup paused');
						return tx.query(sql, values);
					},
					release: error => tx.release(error),
					on: (...args) => tx.on(...args),
					removeListener: (...args) => tx.removeListener(...args)
				};
			}
		});
		const a = await open({ ttlMs: 1000 }, withoutCleanup(client));
		const b = await open({ ttlMs: 1000 }, withoutCleanup(other));
		await client.query(`CREATE FUNCTION svti_dlq_pause_keyed() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF NEW.data->>'author' = 'slow' THEN
				IF TG_WHEN = 'BEFORE' THEN
					NEW.failed_at := (extract(epoch from now()) * 1000)::bigint - 10000;
				ELSE
					PERFORM pg_advisory_xact_lock(918273645);
				END IF;
			END IF;
			RETURN NEW;
		END $$`);
		await client.query(`CREATE TRIGGER age_keyed BEFORE INSERT ON ${table}
			FOR EACH ROW EXECUTE FUNCTION svti_dlq_pause_keyed()`);
		await client.query(`CREATE TRIGGER pause_keyed AFTER INSERT ON ${table}
			FOR EACH ROW EXECUTE FUNCTION svti_dlq_pause_keyed()`);
		const activeInserts = async () => (await client.query(
			"SELECT count(*)::int AS n FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND state = 'active' AND query LIKE $1",
			['%INSERT INTO ' + table + '%']
		)).rows[0].n;
		let gate, slow, fresh;
		try {
			gate = await client.connect();
			await gate.query('SELECT pg_advisory_lock(918273645)');
			slow = a.add(record({ key: 'shared', data: { author: 'slow' }, failedAt: Date.now() }));
			await expect.poll(activeInserts).toBe(1);
			fresh = b.add(record({ key: 'shared', data: { author: 'fresh' }, failedAt: Date.now() }));
			await expect.poll(activeInserts).toBe(2);
			await gate.query('SELECT pg_advisory_unlock(918273645)');
			gate.release(); gate = null;
			const [first, second] = await Promise.all([slow, fresh]);
			expect(second).not.toBe(first);
			expect(await b.get(first)).toBeNull();
			expect((await b.get(second)).data).toEqual({ author: 'fresh' });
		} finally {
			if (gate) {
				await gate.query('SELECT pg_advisory_unlock(918273645)').catch(() => {});
				gate.release();
			}
			await slow?.catch(() => {});
			await fresh?.catch(() => {});
		}
	});

	it('keeps keys apart by webhook and tenant, and returns the receipt without comparing content', async () => {
		const store = await open();
		const ids = new Set();
		for (const over of [{}, { webhookId: 'other' }, { topic: '@t/a/room' }, { topic: '@t/~/room' }, { topic: '@t//room' }]) ids.add(await store.add(record({ key: 'shared', ...over })));
		expect(ids.size).toBe(5);
		const first = await store.add(record({ key: 'k1', data: { n: 1 } }));
		expect(await store.add(record({ key: 'k1', data: { n: 2 }, event: 'changed' }))).toBe(first);
		expect((await store.get(first)).data).toEqual({ n: 1 });
	});

	it('keeps keys with NUL and lone surrogates exact', async () => {
		const store = await open();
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
		const store = await open({ forgetUserId: byAuthor, max: 2, ttlMs: 60000 });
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
		const newest = [];
		for (const key of ['k3', 'k4', 'k5']) newest.push(await store.add(record({ key, data: { author: 'u2' } })));
		// When a bounded pass runs out of time, its queued pass finishes the
		// eviction even with periodic cleanup disabled.
		await expect.poll(() => store.count(), { timeout: 5000 }).toBe(2);
		expect((await store.list()).map(row => row.id).sort()).toEqual(newest.slice(-2).sort());
		const holders = (await client.query(`SELECT count(*)::int AS n FROM ${table} WHERE capture_hash IS NOT NULL`)).rows[0].n;
		expect(holders).toBe(await store.count());
	});

	it('drops a capture of an erased user before the receipt another user holds for the same key', async () => {
		const store = await open({ forgetUserId: byAuthor });
		const keeper = await store.add(record({ key: 'shared', data: { author: 'keeper' } }));
		const startedAt = monotonicNow();
		await store.purgeUser(null, 'u1');
		expect(await store.add(record({ key: 'shared', startedAt }))).toBeNull();
		expect(await store.add(record({ key: 'shared', data: { author: 'u2' } }))).toBe(keeper);
	});

	it('writes the byte length of the data JSON with every new row', async () => {
		const store = await open();
		const cases = [[{ text: '\u00e9' }, 13], [null, 4], [undefined, 4], [() => {}, 4], [{ toJSON() {} }, 4]];
		for (const [data, bytes] of cases) {
			const id = await store.add(record({ data, key: null }));
			expect(Number(await column(id, 'data_bytes'))).toBe(bytes);
		}
		const keyed = await store.add(record({ key: 'k1', data: { text: '\u00e9' } }));
		expect(Number(await column(keyed, 'data_bytes'))).toBe(13);
	});
});
