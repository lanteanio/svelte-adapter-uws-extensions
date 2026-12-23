import { afterEach, describe, expect, it, vi } from 'vitest';
import pg from 'pg';
import { createJobQueue } from '../../../src/postgres/jobs.js';
import { createPgClient } from '../../../src/postgres/index.js';
import { createMetrics } from '../../../src/prometheus/index.js';
import { createCircuitBreaker, withBreaker } from '../../../src/shared/breaker.js';

const clients = [];
function create(options = {}) {
	const client = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false, ...options });
	clients.push(client);
	return client;
}
afterEach(async () => { await Promise.all(clients.splice(0).map((client) => client.end())); });

describe('PostgreSQL pool bounds against the real driver', () => {
	it('applies startup options to pooled and dedicated sessions before their first query', async () => {
		const client = create({ options: { options: '-c search_path=pg_catalog -c default_transaction_read_only=on' } });
		const sql = "SELECT current_schema() AS schema, current_setting('transaction_read_only') AS readonly";
		const expected = [{ schema: 'pg_catalog', readonly: 'on' }];
		expect((await client.query(sql)).rows).toEqual(expected);
		const dedicated = client.createClient();
		try {
			await dedicated.connect();
			expect((await dedicated.query(sql)).rows).toEqual(expected);
		} finally { await dedicated.end(); }
	});

	it('lets the server notice a lost client within two minutes, unless the application sets its own limits', async () => {
		const settings = (client) => client.query("SELECT current_setting('tcp_keepalives_idle') AS idle, current_setting('tcp_keepalives_interval') AS interval, current_setting('tcp_keepalives_count') AS count").then((result) => result.rows[0]);
		expect(await settings(create())).toEqual({ idle: '60', interval: '10', count: '3' });
		const untouched = await settings(create({ preparedStatements: false }));
		expect(await settings(create({ options: { options: '-c tcp_keepalives_idle=20 -c tcp_keepalives_count=9' } }))).toEqual({ idle: '20', interval: untouched.interval, count: '9' });
		const own = create({ options: { onConnect: (connection) => connection.query('SET tcp_keepalives_idle = 300') } });
		expect(await settings(own)).toEqual({ idle: '300', interval: '10', count: '3' });
	});

	it('sets what a Windows server reports as unknown, and leaves what its system does not have', async () => {
		const client = create();
		let statement;
		const query = pg.Client.prototype.query;
		const spy = vi.spyOn(pg.Client.prototype, 'query').mockImplementation(function (text, ...rest) {
			if (typeof text === 'string' && text.includes('tcp_keepalives')) statement = text;
			return query.call(this, text, ...rest);
		});
		try { await client.query('SELECT 1'); }
		finally { spy.mockRestore(); }
		const applied = async (reported) => (await client.query(statement.replace('current_setting(name)', "'" + reported + "'"))).rowCount;
		expect(await applied(-1)).toBe(3);
		expect(await applied(0)).toBe(0);
		expect(await applied(7200)).toBe(3);
		expect(await applied(1)).toBe(0);
	});

	it('sheds five excess writes in a healthy 105-call burst without opening the store breaker', async () => {
		const client = create({ options: { max: 1 } });
		const breaker = createCircuitBreaker({ failureThreshold: 5 });
		const jobs = createJobQueue(client, { table: 'capacity_burst_jobs', breaker });
		await jobs.ready();
		const lease = await client.pool.connect();
		let released = false;
		try {
			const admitted = Array.from({ length: 100 }, () => jobs.enqueue('work', {}).catch(error => error));
			// Let all admitted operations enter the driver checkout queue.
			await new Promise(resolve => setImmediate(resolve));
			expect(client.pool.waitingCount).toBe(100);
			for (let i = 0; i < 5; i++) await expect(jobs.enqueue('work', {})).rejects.toHaveProperty('code', 'PG_CAPACITY_EXCEEDED');
			expect(breaker.state).toBe('healthy');
			expect(breaker.failures).toBe(0);
			lease.release(); released = true;
			for (const result of await Promise.all(admitted)) expect(result).not.toBeInstanceOf(Error);
			await expect(jobs.enqueue('work', {})).resolves.toBeDefined();
			expect(breaker.state).toBe('healthy');
		} finally { if (!released) lease.release(); breaker.destroy(); }
	});

	it('limits queued work and expires checkout waits behind a held connection', async () => {
		const metrics = createMetrics();
		const client = create({ maxInFlight: 2, metrics, options: { max: 1 } });
		const lease = await client.connect();
		// pg-pool shares this limit between fresh connections and queued
		// checkouts. Bound only the waiters behind the acquired lease.
		const startupTimeout = client.pool.options.connectionTimeoutMillis;
		client.pool.options.connectionTimeoutMillis = 100;
		try {
			const first = client.query('SELECT 1').catch((error) => error);
			const second = client.connect().catch((error) => error);
			await expect(client.query('SELECT 2')).rejects.toHaveProperty('code', 'PG_CAPACITY_EXCEEDED');
			expect(client.pool.waitingCount).toBe(2);
			expect(metrics.serialize()).toContain('postgres_pool_waiters 2');
			for (const result of await Promise.all([first, second])) expect(result).toMatchObject({ code: 'OPERATION_TIMEOUT', cause: { message: 'timeout exceeded when trying to connect' } });
			expect(client.pool.waitingCount).toBe(0);
			expect(metrics.serialize()).toContain('postgres_operation_timeouts_total{operation="connect"} 1');
		} finally {
			client.pool.options.connectionTimeoutMillis = startupTimeout;
			lease.release();
		}
		await expect(client.query({ text: 'SELECT $1::int AS value', values: [42] })).resolves.toMatchObject({ rows: [{ value: 42 }] });
	});

	it('lets server statement deadlines trip a breaker for slow queries and recovers the pool', async () => {
		const metrics = createMetrics();
		const client = create({ maxInFlight: 1, metrics, options: { max: 1, statement_timeout: 60, query_timeout: 2000 } });
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
		try {
			await expect(withBreaker(breaker, () => client.query('SELECT pg_sleep(1)'))).rejects.toMatchObject({ code: 'OPERATION_TIMEOUT', cause: { code: '57014' } });
			expect(breaker.state).toBe('broken');
			expect(metrics.serialize()).toContain('postgres_operation_timeouts_total{operation="query"} 1');
			await expect(client.query('SELECT 1')).resolves.toHaveProperty('rowCount', 1);
		} finally { breaker.destroy(); }
	});

	it('bounds client query reads with the server deadline disabled', async () => {
		const client = create({ maxInFlight: 1, options: { max: 1, query_timeout: 60, statement_timeout: 0 } });
		await expect(client.query('SELECT pg_sleep(1)')).rejects.toMatchObject({ code: 'OPERATION_TIMEOUT', cause: { message: 'Query read timeout' } });
		await expect(client.query('SELECT 1')).resolves.toHaveProperty('rowCount', 1);
	});

	it('keeps capacity reserved while an aborted query continues on the server', async () => {
		const client = create({ maxInFlight: 1, options: { max: 1 } });
		const controller = new AbortController();
		const pending = client.query('SELECT pg_sleep(0.12)', undefined, { signal: controller.signal });
		controller.abort();
		await expect(pending).rejects.toHaveProperty('name', 'AbortError');
		await expect(client.query('SELECT 1')).rejects.toHaveProperty('code', 'PG_CAPACITY_EXCEEDED');
		// Wait for the driver release, then its promise settlement reactions.
		await new Promise((resolve) => client.pool.once('release', resolve));
		await new Promise((resolve) => setImmediate(resolve));
		await expect(client.query('SELECT 1')).resolves.toHaveProperty('rowCount', 1);
	});

	it('returns an aborted late checkout to the real pool exactly once', async () => {
		const client = create({ maxInFlight: 1, options: { max: 1 } });
		const lease = await client.connect();
		const controller = new AbortController();
		const pending = client.connect({ signal: controller.signal });
		controller.abort();
		await expect(pending).rejects.toHaveProperty('name', 'AbortError');
		await expect(client.connect()).rejects.toHaveProperty('code', 'PG_CAPACITY_EXCEEDED');
		lease.release();
		await new Promise((resolve) => setImmediate(resolve));
		expect(client.pool.idleCount).toBe(1);
		expect(client.pool.waitingCount).toBe(0);
		const returned = await client.connect();
		returned.release();
		expect(client.pool.idleCount).toBe(1);
	});

	it('honors disabled owned deadlines and leaves supplied pool settings and ownership intact', async () => {
		const client = create({ maxInFlight: 0, options: { connectionTimeoutMillis: 0, query_timeout: 0, statement_timeout: 0 } });
		expect((await client.query('SHOW statement_timeout')).rows[0].statement_timeout).toBe('0');
		await expect(client.query('SELECT pg_sleep(0.07)')).resolves.toHaveProperty('rowCount', 1);
		const pool = new pg.Pool({ connectionString: process.env.INTEGRATION_POSTGRES_URL, max: 1 });
		try {
			const wrapped = createPgClient({ pool });
			expect((await wrapped.query('SHOW statement_timeout')).rows[0].statement_timeout).toBe('0');
			expect(pool.options.query_timeout).toBeUndefined();
			await wrapped.end();
			await expect(pool.query('SELECT 1')).resolves.toHaveProperty('rowCount', 1);
		} finally { await pool.end(); }
	});
});
