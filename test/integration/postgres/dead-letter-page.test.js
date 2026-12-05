import { afterAll, beforeAll, expect, it } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createDeadLetter } from '../../../src/postgres/dead-letter.js';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';

const table = 'svti_dlq_page';
let client, a, b;
const record = (topic, at, data) => ({ topic, data, failedAt: at, webhookId: 'w', event: 'failed', attempts: 1, error: 'failed' });
beforeAll(async () => {
	client = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
	a = createDeadLetter(client, { table, cleanupInterval: 0 });
	b = createDeadLetter(client, { table, cleanupInterval: 0 });
	await a.ready();
});
afterAll(async () => {
	a?.destroy(); b?.destroy();
	await client.query(`DROP TABLE IF EXISTS ${table}, ${table}_scopes, ${table}_purges, ${table}_pages`);
	await client.query(`DROP FUNCTION IF EXISTS ${table}_scopes_sync()`);
	await forgetFixtureMigrations(client, [table]);
	await client.end();
});

it('seeks exactly by failure time and bigint id through ties, deletions and backdated inserts', async () => {
	await a.clear();
	await client.query(`SELECT setval(pg_get_serial_sequence($1, $2), '9007199254740991'::bigint, true)`, [table, table + '_id']);
	const old = await a.add(record('hot', 10, 'old'));
	const tied = [];
	for (let i = 0; i < 4; i++) tied.push(await a.add(record('hot', 50, i)));
	await a.add(record('other', 100, 'ignored'));
	const first = await a.page({ topic: 'hot', limit: 2 });
	expect(first.records.map(r => r.id)).toEqual([tied[3], tied[2]]);
	await a.remove(tied[2]);
	await a.add(record('hot', 75, 'above'));
	const backdated = await a.add(record('hot', 25, 'below'));
	const last = await b.page({ topic: 'hot', limit: 10, after: first.next });
	expect(last.records.map(r => r.id)).toEqual([tied[1], tied[0], backdated, old]);
	expect(last.next).toBeNull();
	await expect(b.page({ topic: 'other', after: first.next })).rejects.toMatchObject({ name: 'TypeError', code: 'INVALID_REQUEST' });
	await expect(b.page({ after: first.next })).rejects.toMatchObject({ code: 'INVALID_REQUEST' });
});

it('continues past negative failure times retained from earlier writers', async () => {
	await a.clear();
	const { rows } = await client.query(`INSERT INTO ${table} (topic, failed_at, data_bytes)
		VALUES ('legacy', '-9223372036854775808'::bigint, 0), ('legacy', -2, 0), ('legacy', -1, 0)
		RETURNING ${table}_id AS id, failed_at`);
	const expected = rows.toSorted((left, right) => BigInt(left.failed_at) > BigInt(right.failed_at) ? -1 : 1).map(row => String(row.id));
	for (const topic of [undefined, 'legacy']) {
		let next = null;
		const traversed = [];
		do {
			const page = await a.page({ topic, after: next, limit: 1 });
			traversed.push(...page.records.map(row => row.id));
			next = page.next;
		} while (next !== null);
		expect(traversed).toEqual(expected);
	}
});

it('does not continue a topic page from a row at the expired TTL boundary', async () => {
	await a.clear();
	const expiring = createDeadLetter(client, { table, ttlMs: 60000, cleanupInterval: 0 });
	try {
		await client.query(`INSERT INTO ${table} (topic, failed_at, data_bytes)
			VALUES ('expired', (extract(epoch from now()) * 1000)::bigint - 60000, 0)`);
		expect(await expiring.page({ topic: 'expired', limit: 1 })).toEqual({ records: [], next: null });
	} finally { expiring.destroy(); }
});

it('loads only budgeted data, returning legacy and oversize payloads alone', async () => {
	await a.clear();
	const older = await a.add(record('t', 10, 0));
	const unknown = await a.add(record('t', 20, 'legacy'));
	const huge = await a.add(record('t', 30, 'over budget'));
	const small = await a.add(record('t', 40, 1));
	await client.query(`UPDATE ${table} SET data_bytes=NULL WHERE ${table}_id=$1`, [unknown]);
	const query = client.query.bind(client);
	const read = [];
	client.query = (sql, values) => {
		if (typeof sql === 'string' && sql.includes('= ANY($1::bigint[])')) read.push(...values[0]);
		return query(sql, values);
	};
	try {
		let next = null;
		for (const expected of [small, huge, unknown, older]) {
			const page = await a.page({ limit: 10, maxBytes: 2, after: next });
			expect(page.records.map(row => row.id)).toEqual([expected]);
			next = page.next;
		}
		expect(next).toBeNull();
		expect(read).toEqual([small, huge, unknown, older]);
	} finally { client.query = query; }
});

it('can return an empty continuation when selected rows disappear before hydration', async () => {
	await a.clear();
	const older = await a.add(record('t', 10, 'still here'));
	const boundary = await a.add(record('t', 20, 'removed'));
	const query = client.query.bind(client);
	client.query = async (sql, values) => {
		const result = await query(sql, values);
		if (typeof sql === 'string' && sql.includes('data_bytes AS bytes')) await query(`DELETE FROM ${table} WHERE ${table}_id=$1`, [boundary]);
		return result;
	};
	let page;
	try { page = await a.page({ limit: 1 }); } finally { client.query = query; }
	expect(page.records).toEqual([]);
	expect(typeof page.next).toBe('string');
	expect((await b.page({ after: page.next })).records.map(row => row.id)).toEqual([older]);
});

it('seeks both metadata indexes through a large equal-time group', async () => {
	await a.clear();
	await client.query(`INSERT INTO ${table} (topic, failed_at, data_bytes)
		SELECT CASE WHEN n % 20 = 0 THEN 'rare' ELSE 'busy' END, 100, 4 FROM generate_series(1,6000) AS n`);
	await client.query(`ANALYZE ${table}`);
	const query = client.query.bind(client);
	const plans = [];
	client.query = async (sql, args) => {
		if (typeof sql === 'string' && sql.includes('data_bytes AS bytes') && args.length >= (sql.includes('topic DESC') ? 4 : 3)) {
			plans.push((await query('EXPLAIN (ANALYZE, FORMAT JSON) ' + sql, args)).rows[0]['QUERY PLAN'][0].Plan);
		}
		return query(sql, args);
	};
	try {
		for (const topic of [undefined, 'rare']) {
			const first = await a.page({ topic, limit: 3 });
			const following = await b.page({ topic, limit: 3, after: first.next });
			expect(following.records).toHaveLength(3);
		}
	} finally { client.query = query; }
	expect(plans.map(plan => plan.Plans[0]['Index Name'])).toEqual([`idx_${table}_page`, `idx_${table}_topic_page`]);
	for (const plan of plans) {
		expect(plan.Plans[0]).toMatchObject({ 'Scan Direction': 'Backward', 'Actual Rows': 3 });
		expect(plan.Plans[0]['Index Cond']).toContain('ROW(');
	}
});

it('rejects a cursor from another store generation with the same topic', async () => {
	await a.clear();
	await a.add(record('t', 10, 'older'));
	await a.add(record('t', 20, 'newer'));
	const page = await a.page({ topic: 't', limit: 1 });
	await client.query(`UPDATE ${table}_pages SET identity = gen_random_uuid()::text WHERE slot = 'store'`);
	await expect(b.page({ topic: 't', after: page.next })).rejects.toMatchObject({ code: 'INVALID_REQUEST' });
});

it('distinguishes request refusals and backend read errors', async () => {
	for (const options of [{ limit: 0 }, { limit: 1001 }, { maxBytes: 0 }, { maxBytes: 67108865 }, { after: 'bad' }]) {
		await expect(a.page(options)).rejects.toMatchObject({ name: 'TypeError', code: 'INVALID_REQUEST' });
	}
	const query = client.query.bind(client);
	const failure = new TypeError('driver read failed');
	client.query = () => Promise.reject(failure);
	try { await expect(a.page()).rejects.toBe(failure); } finally { client.query = query; }
});
