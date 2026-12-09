import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createJobQueue } from '../../../src/postgres/jobs.js';
import { createTaskRunner } from '../../../src/postgres/tasks.js';
import { createDeadLetter } from '../../../src/postgres/dead-letter.js';
import { createMetrics } from '../../../src/prometheus/index.js';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';

const JOBS = 'svti_bg_jobs', TASKS = 'svti_bg_tasks', TASKS_B = 'svti_bg_tasks_b', DLQ = 'svti_bg_dlq';
function gauge(m, suffix, kind) {
	const prefix = `svelte_realtime_background_${suffix}{kind="${kind}"} `;
	const line = m.serialize().split('\n').find(line => line.startsWith(prefix));
	return line ? Number(line.slice(prefix.length)) : 0;
}
async function until(predicate) {
	const deadline = Date.now() + 8000;
	while (!(await predicate())) {
		if (Date.now() >= deadline) throw new Error('background queue gauge did not converge');
		await new Promise(resolve => setTimeout(resolve, 25));
	}
}

describe('PostgreSQL background queue metrics', () => {
	let client;
	const stores = [];
	beforeAll(() => {
		if (!process.env.INTEGRATION_POSTGRES_URL) throw new Error('INTEGRATION_POSTGRES_URL is required');
		client = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
	});
	afterEach(async () => {
		for (const store of stores.splice(0)) store.destroy();
		await client.query(`DROP TABLE IF EXISTS ${JOBS}, ${TASKS}, ${TASKS}_receipts, ${TASKS}_pending, ${TASKS_B}, ${TASKS_B}_receipts, ${TASKS_B}_pending, ${DLQ}, ${DLQ}_purges, ${DLQ}_scopes, ${DLQ}_pages`);
		await client.query(`DROP FUNCTION IF EXISTS ${DLQ}_scopes_sync(), ${TASKS}_pending_sync(), ${TASKS_B}_pending_sync()`);
		await forgetFixtureMigrations(client, [JOBS, TASKS, TASKS_B, DLQ]);
	});
	afterAll(async () => { await client.end(); });

	it('samples job readiness and records local processing through the real SQL mutations', async () => {
		const m = createMetrics();
		const jobs = createJobQueue(client, { table: JOBS, metrics: m });
		stores.push(jobs);
		await jobs.enqueue('work', 1);
		await client.query(`UPDATE ${JOBS} SET created_at = now() - interval '5 seconds'`);
		// Depth can already be one from a sample taken before the backdate.
		await until(() => gauge(m, 'queued', 'job') === 1 && gauge(m, 'oldest_age_seconds', 'job') >= 4.9);
		const [claim] = await jobs.claim('work');
		await until(() => gauge(m, 'queued', 'job') === 0);
		expect(gauge(m, 'inflight', 'job')).toBe(1);
		await jobs.complete(claim);
		await until(() => gauge(m, 'inflight', 'job') === 0);
		expect(m.serialize()).toContain('svelte_realtime_background_total{kind="job",result="ok"} 1');
	});

	it('expires an abandoned local observation while a remote generation completes', async () => {
		const m = createMetrics();
		const local = createJobQueue(client, { table: JOBS, metrics: m, visibilityTimeout: 1000 });
		const remote = createJobQueue(client, { table: JOBS });
		stores.push(local, remote);
		await local.enqueue('work', 1);
		const [old] = await local.claim('work');
		await until(() => gauge(m, 'inflight', 'job') === 1);
		await until(() => gauge(m, 'inflight', 'job') === 0);
		await client.query(`UPDATE ${JOBS} SET claimed_at = now() - interval '2 seconds', claimed_until = now() - interval '1 second'`);
		const [current] = await remote.claim('work');
		expect(current.claimToken).not.toBe(old.claimToken);
		expect(await remote.complete(current)).toBe(1);
		expect(await local.complete(old)).toBe(0);
		expect(m.serialize()).toContain('svelte_realtime_background_total{kind="job",result="timeout"} 1');
		expect(m.serialize()).not.toContain('svelte_realtime_background_total{kind="job",result="ok"}');
		expect(m.serialize()).not.toContain('duration_seconds_count{kind="job",result="timeout"}');
	});

	it('matches the actual SQL winner when a released row has two submitted token aliases', async () => {
		const metrics = createMetrics();
		const local = createJobQueue(client, { table: JOBS, metrics });
		const remote = createJobQueue(client, { table: JOBS });
		stores.push(local, remote);
		await local.enqueue('work', 1);
		const [stale] = await local.claim('work', { visibilityTimeoutMs: 30000 });
		// Expire only the server lease. This worker still has a live local metric
		// observation and must not credit it for another generation's mutation.
		await client.query(`UPDATE ${JOBS} SET claimed_at = now() - interval '2 seconds', claimed_until = now() - interval '1 second'`);
		const [winner] = await remote.claim('work');
		expect(await local.fail([winner, stale])).toBe(1);
		expect(gauge(metrics, 'inflight', 'job')).toBe(0);
		expect(metrics.serialize()).not.toContain('svelte_realtime_background_total{kind="job",result="error"} 1');
		const [fresh] = await local.claim('work');
		expect(await local.fail([stale, fresh])).toBe(1);
		expect(metrics.serialize()).toContain('svelte_realtime_background_total{kind="job",result="error"} 1');
	});

	it('does not restart an expired observation when its unreplaced SQL token settles', async () => {
		const m = createMetrics();
		const jobs = createJobQueue(client, { table: JOBS, metrics: m, visibilityTimeout: 1000 });
		stores.push(jobs);
		await jobs.enqueue('work', 1);
		const [job] = await jobs.claim('work');
		await until(() => gauge(m, 'inflight', 'job') === 1);
		await until(() => gauge(m, 'inflight', 'job') === 0);
		expect(await jobs.complete(job)).toBe(1);
		expect(m.serialize()).toContain('svelte_realtime_background_total{kind="job",result="timeout"} 1');
		expect(m.serialize()).not.toContain('svelte_realtime_background_total{kind="job",result="ok"}');
	});

	it('counts pending durable tasks and actual retry attempts on the shared schema', async () => {
		const m = createMetrics();
		const tasks = createTaskRunner(client, { table: TASKS, metrics: m, dispatchInterval: 0, recoveryInterval: 0, cleanupInterval: 0 });
		stores.push(tasks);
		tasks.register('queued', async () => 1);
		await tasks.enqueue('queued', { input: 1 });
		await until(() => gauge(m, 'queued', 'task') === 1);
		expect(m.serialize()).toMatch(/^tasks_pending_input_bytes 1$/m);
		tasks.register('failing', async () => { throw new Error('failed'); }, { retry: { maxAttempts: 2, backoff: () => 0 } });
		await expect(tasks.run('failing')).rejects.toThrow('failed');
		expect(m.serialize()).toContain('svelte_realtime_background_total{kind="task",result="error"} 2');
		expect(gauge(m, 'retries_exhausted_total', 'task')).toBe(1);
	});

	it('removes only the released table from the retained byte count across a shared registry', async () => {
		const metrics = createMetrics();
		const options = { metrics, dispatchInterval: 0, recoveryInterval: 0, cleanupInterval: 0 };
		const first = createTaskRunner(client, { ...options, table: TASKS });
		const second = createTaskRunner(client, { ...options, table: TASKS_B });
		stores.push(first, second);
		for (const runner of [first, second]) runner.register('queued', async () => 1);
		await first.enqueue('queued', { input: '\u00e9' });
		await second.enqueue('queued', { input: 123 });
		const reportsBytes = bytes => metrics.serialize().split('\n').includes('tasks_pending_input_bytes ' + bytes);
		await until(() => reportsBytes(7));
		first.destroy();
		expect(reportsBytes(3)).toBe(true);
		second.destroy();
		expect(reportsBytes(0)).toBe(true);
	});

	it('hands durable DLQ sampling to another sampler without duplicate depth', async () => {
		const ma = createMetrics(), mb = createMetrics();
		const a = createDeadLetter(client, { table: DLQ, metrics: ma, ttlMs: 60000, cleanupInterval: 0 });
		const b = createDeadLetter(client, { table: DLQ, metrics: mb, ttlMs: 60000, cleanupInterval: 0 });
		stores.push(a, b);
		const serverNow = Number((await client.query('SELECT extract(epoch from clock_timestamp()) * 1000 AS now')).rows[0].now);
		await a.add({ webhookId: 'hook', topic: 'orders', event: 'created', data: 1, attempts: 3, error: 'delivery failed', failedAt: serverNow - 2000 });
		await until(() => gauge(ma, 'queued', 'dlq') + gauge(mb, 'queued', 'dlq') === 1);
		const [owner, oldMetrics, nextMetrics] = gauge(ma, 'queued', 'dlq') ? [a, ma, mb] : [b, mb, ma];
		expect(gauge(oldMetrics, 'oldest_age_seconds', 'dlq')).toBeGreaterThanOrEqual(1.9);
		owner.destroy();
		expect(gauge(oldMetrics, 'queued', 'dlq')).toBe(0);
		expect(gauge(oldMetrics, 'oldest_age_seconds', 'dlq')).toBe(0);
		await until(() => gauge(nextMetrics, 'queued', 'dlq') === 1);
		expect(nextMetrics.serialize()).not.toContain('svelte_realtime_background_total{kind="dlq"');
	});

	it('clears queue gauges when the owning PgClient shuts down', async () => {
		const owner = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
		const m = createMetrics();
		const jobs = createJobQueue(owner, { table: JOBS, metrics: m });
		stores.push(jobs);
		try {
			await jobs.enqueue('work', 1);
			await until(() => gauge(m, 'queued', 'job') === 1);
			await owner.end();
			expect(gauge(m, 'queued', 'job')).toBe(0);
			expect(gauge(m, 'oldest_age_seconds', 'job')).toBe(0);
		} finally { await owner.end(); }
	});

	for (const [winnerMethod, loserMethod] of [['complete', 'complete'], ['complete', 'fail'], ['fail', 'complete'], ['fail', 'fail']]) {
		it(`counts the SQL ${winnerMethod} winner when ${loserMethod}'s zero result arrives first`, async () => {
			const m = createMetrics();
			const jobs = createJobQueue(client, { table: JOBS, metrics: m });
			stores.push(jobs);
			await jobs.enqueue('work', 1);
			const [job] = await jobs.claim('work');
			const alias = { id: String(job.id).padStart(5, '0'), claimToken: job.claimToken.toUpperCase() };
			const original = client.query.bind(client);
			let readyResolve, readyReject, release;
			const ready = new Promise((resolve, reject) => { readyResolve = resolve; readyReject = reject; });
			client.query = async (input, values, options) => {
				const result = await original(input, values, options);
				if (typeof input === 'object' && input.name?.startsWith(`jobs_ack_${winnerMethod[0]}`) && result.rowCount === 1) {
					return new Promise(resolve => { release = () => resolve(result); readyResolve(); });
				}
				return result;
			};
			let winner;
			try {
				winner = jobs[winnerMethod]([job, alias]);
				winner.catch(readyReject);
				await ready;
				// An independent query sees the committed mutation before delivery.
				const { rows } = await original(`SELECT claim_token FROM ${JOBS} WHERE svti_jobs_id = $1`, [job.id]);
				if (winnerMethod === 'complete') expect(rows).toHaveLength(0);
				else { expect(rows).toHaveLength(1); expect(rows[0].claim_token).toBeNull(); }
				expect(await jobs[loserMethod]([alias, job])).toBe(0);
				expect(gauge(m, 'inflight', 'job')).toBe(1);
				release();
				expect(await winner).toBe(1);
				await until(() => gauge(m, 'inflight', 'job') === 0);
				const result = winnerMethod === 'complete' ? 'ok' : 'error';
				expect(m.serialize()).toContain(`svelte_realtime_background_total{kind="job",result="${result}"} 1`);
				expect(m.serialize()).toContain(`svelte_realtime_background_duration_seconds_count{kind="job",result="${result}"} 1`);
				expect(m.serialize()).not.toContain('svelte_realtime_background_total{kind="job",result="timeout"}');
			} finally {
				release?.();
				if (winner) await winner.catch(() => {});
				client.query = original;
			}
		});
	}

});
