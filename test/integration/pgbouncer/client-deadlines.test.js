import { afterEach, expect, it } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createMetrics } from '../../../src/prometheus/index.js';
import { createJobQueue } from '../../../src/postgres/jobs.js';
import { createNotifyBridge } from '../../../src/postgres/notify.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';

const clients = [];
function create(connectionString, options = {}) {
	const client = createPgClient({ connectionString, autoShutdown: false, options });
	clients.push(client);
	return client;
}
afterEach(async () => { await Promise.all(clients.splice(0).map(client => client.end())); });
for (const mode of ['session', 'transaction']) {
	const url = () => process.env['INTEGRATION_PGBOUNCER_' + mode.toUpperCase() + '_URL'];
	it(mode + ' proxy rejects the owned startup statement_timeout by default', async () => {
		const client = create(url());
		await expect(client.query('SELECT 1')).rejects.toMatchObject({ code: 'CONNECTION_FAILED', cause: { code: '08P01', message: expect.stringContaining('statement_timeout') } });
		const standalone = client.createClient();
		await expect(standalone.connect()).rejects.toMatchObject({ code: 'CONNECTION_FAILED', cause: { code: '08P01', message: expect.stringContaining('statement_timeout') } });
	});
	it(mode + ' proxy honors the server role deadline with the startup parameter omitted', async () => {
		const deployment = create(process.env.INTEGRATION_POSTGRES_URL);
		const table = 'proxy_jobs_' + mode;
		const owner = createJobQueue(deployment, { table });
		await owner.ready();
		const runtime = create(url(), { statement_timeout: 0, query_timeout: 2000 });
		const metrics = createMetrics();
		const poolOnly = createPgClient({ pool: runtime.pool, preparedStatements: mode !== 'transaction' });
		const jobs = createJobQueue(poolOnly, { table, autoMigrate: false, metrics });
		await jobs.ready();
		expect((await runtime.query('SHOW statement_timeout')).rows[0].statement_timeout).toBe('125ms');
		await expect(jobs.enqueue('work', { mode })).resolves.toBeDefined();
		await expect.poll(() => metrics.serialize(), { timeout: 8000 }).toContain('svelte_realtime_background_queued{kind="job"} 1');
		jobs.destroy();
		await expect(runtime.query('SELECT pg_sleep(1)')).rejects.toMatchObject({ code: 'OPERATION_TIMEOUT', cause: { code: '57014' } });
		await expect(runtime.query('SELECT 1')).resolves.toHaveProperty('rowCount', 1);
		const standalone = runtime.createClient();
		await standalone.connect();
		try {
			expect((await standalone.query('SHOW statement_timeout')).rows[0].statement_timeout).toBe('125ms');
			await expect(standalone.query('SELECT pg_sleep(1)')).rejects.toMatchObject({ code: 'OPERATION_TIMEOUT', cause: { code: '57014' } });
		} finally { await standalone.end(); }
	});
}

it('omits statement names through a transaction proxy with tracking disabled', async () => {
	const runtime = createPgClient({
		connectionString: process.env.INTEGRATION_PGBOUNCER_TRANSACTION_URL,
		options: { statement_timeout: 0 }, preparedStatements: false, autoShutdown: false
	});
	clients.push(runtime);
	expect(runtime.preparedStatements).toBe(false);
	const checkout = await runtime.connect();
	try {
		await checkout.query('BEGIN');
		const query = { name: 'proxy_probe', text: 'SELECT $1::int AS answer', values: [42] };
		expect((await checkout.query(query)).rows).toEqual([{ answer: 42 }]);
		expect((await checkout.query("SELECT name FROM pg_prepared_statements WHERE name = 'proxy_probe'")).rows).toEqual([]);
		expect(query.name).toBe('proxy_probe');
	} finally {
		try { await checkout.query('ROLLBACK'); } finally { checkout.release(); }
	}
});

for (const multiListener of ['all', 'advisory']) {
	it('activates the ' + multiListener + ' notification bridge through the documented session proxy route', async () => {
		const publisher = create(process.env.INTEGRATION_POSTGRES_URL);
		const runtime = create(process.env.INTEGRATION_PGBOUNCER_SESSION_URL, { statement_timeout: 0 });
		const channel = 'proxy_notify_' + multiListener;
		const bridge = createNotifyBridge(runtime, { channel, multiListener, lockId: 814309, autoReconnect: false, ...(multiListener === 'advisory' ? { gapTopics: [] } : {}) });
		const platform = mockPlatform();
		try {
			await bridge.activate(platform);
			await publisher.query('SELECT pg_notify($1, $2)', [channel, JSON.stringify({ topic: 'proxy', event: 'ready', data: { mode: multiListener } })]);
			await expect.poll(() => platform.published.length, { timeout: 5000 }).toBe(1);
			expect(platform.published[0]).toMatchObject({ topic: 'proxy', event: 'ready', data: { mode: multiListener } });
			await runtime.end();
			await expect(bridge.activate(platform)).rejects.toThrow('closing');
		} finally { await bridge.deactivate(); }
	});
}

for (const multiListener of ['all', 'advisory']) {
	it('refuses the ' + multiListener + ' notification bridge through the transaction proxy route without leaking its lock', async () => {
		const direct = create(process.env.INTEGRATION_POSTGRES_URL);
		const proxied = create(process.env.INTEGRATION_PGBOUNCER_TRANSACTION_URL, { statement_timeout: 0 });
		const channel = 'txmode_notify_' + multiListener, lockId = 814311;
		const breaker = createCircuitBreaker({ failureThreshold: 1 });
		const advisoryGap = multiListener === 'advisory' ? { gapTopics: [] } : {};
		const refused = createNotifyBridge(proxied, { channel, multiListener, lockId, autoReconnect: false, breaker, ...advisoryGap });
		await expect(refused.activate(mockPlatform())).rejects.toMatchObject({ name: 'ConnectionError', code: 'PG_NOTIFY_SESSION_UNSTABLE' });
		await refused.deactivate();
		// A routing error is not a dependency failure: a breaker shared with the stores stays closed.
		expect(breaker.state).toBe('healthy'); breaker.destroy();
		const locks = await direct.query("SELECT count(*)::int AS held FROM pg_locks WHERE locktype = 'advisory' AND objid = $1", [lockId]);
		expect(locks.rows[0].held).toBe(0);
		const bridge = createNotifyBridge(direct, { channel, multiListener, lockId, autoReconnect: false, ...advisoryGap });
		const platform = mockPlatform();
		try {
			await bridge.activate(platform);
			await direct.query('SELECT pg_notify($1, $2)', [channel, JSON.stringify({ topic: 'txmode', event: 'ready', data: { mode: multiListener } })]);
			await expect.poll(() => platform.published.length, { timeout: 5000 }).toBe(1);
		} finally { await bridge.deactivate(); }
	});
}
