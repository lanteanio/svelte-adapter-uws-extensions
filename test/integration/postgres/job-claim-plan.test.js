import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createJobQueue } from '../../../src/postgres/jobs.js';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';

const TABLE = 'svti_jobs_claim_plan';
const ROWS = 100000;

function relationScanRows(node) {
	const own = node['Relation Name'] && /Scan$/.test(node['Node Type'])
		? ((node['Actual Rows'] ?? 0) + (node['Rows Removed by Filter'] ?? 0) + (node['Rows Removed by Index Recheck'] ?? 0)) * (node['Actual Loops'] ?? 0)
		: 0;
	return own + (node.Plans ?? []).reduce((n, child) => n + relationScanRows(child), 0);
}

describe('PostgreSQL job claim scan bounds', () => {
	let client, jobs, claimSql;
	beforeAll(async () => {
		if (!process.env.INTEGRATION_POSTGRES_URL) throw new Error('INTEGRATION_POSTGRES_URL is required');
		client = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
		const observed = { ...client, query(input, values) {
			if (input && typeof input === 'object' && input.name?.startsWith('jobs_claim_')) claimSql = input.text;
			return client.query(input, values);
		} };
		jobs = createJobQueue(observed, { table: TABLE });
		await jobs.ready();
		expect(await jobs.claim('capture')).toEqual([]);
		expect(claimSql).toBeTypeOf('string');
	});
	afterAll(async () => {
		try {
			jobs?.destroy();
			await client.query(`DROP TABLE IF EXISTS ${TABLE}`);
			await forgetFixtureMigrations(client, [TABLE]);
		} finally { await client?.end(); }
	});

	it.each([
		['all leases live', 'work', 0],
		['absent target queue', 'missing', 0],
		['five expired tail rows', 'work', 5]
	])('uses bounded index work with %s', async (_label, queue, expired) => {
		await client.query(`TRUNCATE ${TABLE} RESTART IDENTITY`);
		await client.query(`INSERT INTO ${TABLE} (queue, payload, claimed_at, claimed_until, claim_token, attempts)
			SELECT 'work', '{"kept":true}', clock_timestamp() - interval '2 minutes',
				CASE WHEN i > $1::int - $2::int THEN clock_timestamp() - interval '1 minute' ELSE clock_timestamp() + interval '1 hour' END,
				gen_random_uuid(), 1 FROM generate_series(1, $1::int) i`, [ROWS, expired]);
		await client.query(`VACUUM (ANALYZE) ${TABLE}`);
		const tx = await client.connect();
		try {
			await tx.query('BEGIN');
			const result = await tx.query({ text: 'EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON, TIMING OFF) ' + claimSql, values: [queue, 25, '300000'] });
			const raw = result.rows[0]['QUERY PLAN'];
			const plan = (typeof raw === 'string' ? JSON.parse(raw) : raw)[0].Plan;
			// Assert scan work instead of timing so a full scan of retained live
			// leases cannot hide behind a fast local machine or query noise.
			expect(relationScanRows(plan)).toBeLessThan(1000);
			expect((plan['Shared Hit Blocks'] ?? 0) + (plan['Shared Read Blocks'] ?? 0)).toBeLessThan(1000);
			expect((await tx.query(`SELECT count(*)::int AS n FROM ${TABLE} WHERE attempts = 2`)).rows[0].n).toBe(expired);
		} finally {
			try { await tx.query('ROLLBACK'); } finally { tx.release(); }
		}
		expect((await client.query(`SELECT count(*)::int AS n FROM ${TABLE} WHERE attempts <> 1`)).rows[0].n).toBe(0);
		const claimed = await jobs.claim(queue, { batchSize: 25, visibilityTimeoutMs: 300000 });
		expect(claimed.map(job => String(job.id))).toEqual(Array.from({ length: expired }, (_, i) => String(ROWS - expired + i + 1)));
		for (const job of claimed) {
			expect(job.attempts).toBe(2);
			expect(job.claimToken).toMatch(/^[0-9a-f-]{36}$/);
		}
	});
});
