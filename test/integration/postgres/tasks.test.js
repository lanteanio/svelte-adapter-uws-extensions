import { createHash, randomUUID } from 'node:crypto';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';
import { outageProxy } from '../helpers/outage-proxy.js';
import { captureRegistered } from '../../helpers/diagnostic-line.js';
import { loadDocExample } from '../../helpers/doc-example.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { mockRedisClient } from '../../helpers/mock-redis.js';
import { createMetrics } from '../../../src/prometheus/index.js';
import { createPubSubBus } from '../../../src/redis/pubsub.js';
/**
 * Integration tests for postgres/tasks against a real Postgres 16 server.
 *
 * Exercises the synchronous run() + await() path against actual SQL: row
 * insertion with status='running', fence-guarded conditional commit, the
 * jsonb round-trip for input/result/error columns, and the read-row contract.
 * The mock-based suite at test/postgres/tasks.test.js stays alive and
 * covers pure JS validation; this file covers what the mock cannot fake.
 */
import { describe, it, expect, beforeAll, beforeEach, afterEach, afterAll, vi } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createTaskRunner, UnknownTaskError, TaskInFlightError } from '../../../src/postgres/tasks.js';
import { createIdempotencyStore } from '../../../src/postgres/idempotency.js';
import { createCircuitBreaker, CircuitBrokenError } from '../../../src/shared/breaker.js';
import { createForgetStore } from '../../../src/shared/forget-store.js';
import { createTaskSql } from '../../../src/postgres/_tasks-sql.js';

function wait(ms) {
	return new Promise((r) => setTimeout(r, ms));
}

const TABLE = 'svti_tasks';

describe('postgres tasks core (integration)', () => {
	let client;
	let runner;

	beforeAll(() => {
		const url = process.env.INTEGRATION_POSTGRES_URL;
		if (!url) {
			throw new Error('INTEGRATION_POSTGRES_URL not set; global-setup did not run');
		}
		client = createPgClient({
			connectionString: url,
			autoShutdown: false
		});
	});

	beforeEach(async () => {
		// Ensure the table exists then wipe between tests so rows do not
		// leak across cases. Using an inline runner with autoMigrate=true
		// guarantees the schema is present before TRUNCATE.
		const seed = createTaskRunner(client, {
			recoveryInterval: 0,
			cleanupInterval: 0,
			dispatchInterval: 0
		});
		seed.register('noop', async () => null);
		await seed.run('noop', { input: null });
		seed.destroy();

		await client.query(`TRUNCATE ${TABLE}, ${TABLE}_receipts`);
	});

	afterEach(() => {
		if (runner) {
			runner.destroy();
			runner = undefined;
		}
	});

	afterAll(async () => {
		await client.end();
	});

	it('stores a rejection without a reason as failed', async () => {
		runner = createTaskRunner(client, { recoveryInterval: 0, cleanupInterval: 0, dispatchInterval: 0 });
		let runs = 0;
		runner.register('convert', () => { runs++; return Promise.reject(); }, { retry: { maxAttempts: 2, backoff: () => 0 } });
		const message = 'The handler of task "convert" rejected without a reason';
		await expect(runner.run('convert', { input: null })).rejects.toThrow(message);
		expect(runs).toBe(2);
		const { rows } = await client.query(`SELECT svti_tasks_id AS id, status, error->>'message' AS message FROM ${TABLE}`);
		expect(rows).toEqual([{ id: expect.any(String), status: 'failed', message }]);
		await expect(runner.await(rows[0].id)).rejects.toThrow(message);
	});

	describe('concurrent first-use (CREATE TABLE race-safety)', () => {
		it('two fresh runners racing their first run() both succeed', async () => {
			// Concurrent cold starts serialize migration under the schema advisory lock,
			// then validate the same completed schema and ledger before writing.
			await client.query(`DROP TABLE IF EXISTS ${TABLE}`); await forgetFixtureMigrations(client, [TABLE]);

			const a = createTaskRunner(client, {
				recoveryInterval: 0, cleanupInterval: 0, dispatchInterval: 0
			});
			const b = createTaskRunner(client, {
				recoveryInterval: 0, cleanupInterval: 0, dispatchInterval: 0
			});
			a.register('echo', async ({ input }) => input);
			b.register('echo', async ({ input }) => input);

			const [resA, resB] = await Promise.all([
				a.run('echo', { input: { who: 'a' } }),
				b.run('echo', { input: { who: 'b' } })
			]);

			expect(resA).toEqual({ who: 'a' });
			expect(resB).toEqual({ who: 'b' });

			a.destroy();
			b.destroy();
		});
	});

	describe('run + commit', () => {
		it('runs a registered handler and returns its result', async () => {
			runner = createTaskRunner(client, {
				recoveryInterval: 0,
				cleanupInterval: 0,
				dispatchInterval: 0
			});
			runner.register('add', async ({ input }) => input.a + input.b);

			const result = await runner.run('add', { input: { a: 2, b: 3 } });
			expect(result).toBe(5);
		});

		it('writes a row with status=committed and the result in the jsonb column', async () => {
			runner = createTaskRunner(client, {
				recoveryInterval: 0,
				cleanupInterval: 0,
				dispatchInterval: 0
			});
			runner.register('echo', async ({ input }) => ({ echoed: input }));

			await runner.run('echo', { input: { greeting: 'hello' } });

			const res = await client.query(`SELECT status, input, result FROM ${TABLE}`);
			expect(res.rows).toHaveLength(1);
			expect(res.rows[0].status).toBe('committed');
			expect(res.rows[0].input).toEqual({ greeting: 'hello' });
			expect(res.rows[0].result).toEqual({ echoed: { greeting: 'hello' } });
		});

		it('round-trips complex jsonb input and result through real postgres', async () => {
			runner = createTaskRunner(client, {
				recoveryInterval: 0,
				cleanupInterval: 0,
				dispatchInterval: 0
			});
			runner.register('shape', async ({ input }) => ({
				received: input,
				meta: { keys: Object.keys(input).length, ts: '2026-01-01' }
			}));

			const input = {
				nested: { a: [1, 2, 3], b: null, c: true },
				utf8: 'cafe',
				empty: {}
			};
			const result = await runner.run('shape', { input });

			expect(result).toEqual({
				received: input,
				meta: { keys: 3, ts: '2026-01-01' }
			});

			const res = await client.query(`SELECT input, result FROM ${TABLE}`);
			expect(res.rows[0].input).toEqual(input);
			expect(res.rows[0].result.received).toEqual(input);
		});

		it('passes a fresh fence UUID and an AbortSignal to the handler', async () => {
			runner = createTaskRunner(client, {
				recoveryInterval: 0,
				cleanupInterval: 0,
				dispatchInterval: 0
			});

			let captured;
			runner.register('peek', async (ctx) => {
				captured = ctx;
				return 'ok';
			});

			await runner.run('peek', { input: null });

			expect(typeof captured.fence).toBe('string');
			// UUID v4 string length is 36 characters.
			expect(captured.fence).toHaveLength(36);
			expect(captured.signal).toBeInstanceOf(AbortSignal);
			expect(captured.attempt).toBe(1);
		});

		it('forwards idempotencyKey to the handler context and column', async () => {
			runner = createTaskRunner(client, {
				recoveryInterval: 0,
				cleanupInterval: 0,
				dispatchInterval: 0
			});

			let seen;
			runner.register('echo', async ({ idempotencyKey }) => {
				seen = idempotencyKey;
				return 'ok';
			});

			await runner.run('echo', { input: null, idempotencyKey: 'stable-key-1' });
			expect(seen).toBe('stable-key-1');

			const res = await client.query(`SELECT svti_idempotency_key FROM ${TABLE}`);
			expect(res.rows[0].svti_idempotency_key).toBe('stable-key-1');
		});

		it('persists requestId on the row and exposes ctx.requestId to the handler', async () => {
			runner = createTaskRunner(client, {
				recoveryInterval: 0,
				cleanupInterval: 0,
				dispatchInterval: 0
			});

			let seen;
			runner.register('echo', async ({ requestId }) => {
				seen = requestId;
				return 'ok';
			});

			await runner.run('echo', { input: null, requestId: 'req-end-to-end' });
			expect(seen).toBe('req-end-to-end');

			const res = await client.query(`SELECT request_id FROM ${TABLE}`);
			expect(res.rows[0].request_id).toBe('req-end-to-end');
		});

		it('extracts requestId from a passed platform.requestId', async () => {
			runner = createTaskRunner(client, {
				recoveryInterval: 0,
				cleanupInterval: 0,
				dispatchInterval: 0
			});

			let seen;
			runner.register('echo', async ({ requestId }) => { seen = requestId; });
			await runner.run('echo', { input: null, platform: { requestId: 'req-platform-real' } });

			expect(seen).toBe('req-platform-real');
			const res = await client.query(`SELECT request_id FROM ${TABLE}`);
			expect(res.rows[0].request_id).toBe('req-platform-real');
		});
	});

	describe('run + fail', () => {
		it('marks the row as failed with serialised error in the jsonb column', async () => {
			runner = createTaskRunner(client, {
				recoveryInterval: 0,
				cleanupInterval: 0,
				dispatchInterval: 0
			});
			runner.register('boom', async () => {
				const err = new Error('handler exploded');
				err.code = 'E_FAIL';
				throw err;
			});

			await expect(runner.run('boom', { input: null })).rejects.toThrow('handler exploded');

			const res = await client.query(`SELECT status, error FROM ${TABLE}`);
			expect(res.rows).toHaveLength(1);
			expect(res.rows[0].status).toBe('failed');
			expect(res.rows[0].error.message).toBe('handler exploded');
			expect(res.rows[0].error.name).toBe('Error');
			expect(res.rows[0].error.code).toBe('E_FAIL');
			expect(typeof res.rows[0].error.stack).toBe('string');
		});

		it('throws UnknownTaskError when no handler is registered', async () => {
			runner = createTaskRunner(client, {
				recoveryInterval: 0,
				cleanupInterval: 0,
				dispatchInterval: 0
			});
			await expect(runner.run('missing', { input: null })).rejects.toThrow(UnknownTaskError);
		});
	});

	describe('retry policy under real postgres', () => {
		it('retries up to maxAttempts, rotates the fence each attempt, and commits on success', async () => {
			runner = createTaskRunner(client, {
				recoveryInterval: 0,
				cleanupInterval: 0,
				dispatchInterval: 0
			});

			const seenFences = [];
			runner.register('flaky', async ({ attempt, fence }) => {
				seenFences.push(fence);
				if (attempt < 3) throw new Error('try again');
				return 'finally';
			}, {
				retry: { maxAttempts: 3, backoff: () => 0 }
			});

			const result = await runner.run('flaky', { input: null });
			expect(result).toBe('finally');
			expect(seenFences).toHaveLength(3);
			// Each attempt rotates the fence.
			expect(new Set(seenFences).size).toBe(3);

			const res = await client.query(`SELECT status, attempts, fence FROM ${TABLE}`);
			expect(res.rows[0].status).toBe('committed');
			expect(res.rows[0].attempts).toBe(3);
			// Final fence in the row matches the last seen fence.
			expect(res.rows[0].fence).toBe(seenFences[2]);
		});

		it('records attempts=N when retries are exhausted', async () => {
			runner = createTaskRunner(client, {
				recoveryInterval: 0,
				cleanupInterval: 0,
				dispatchInterval: 0
			});
			runner.register('always', async () => {
				throw new Error('persistent');
			}, {
				retry: { maxAttempts: 2, backoff: () => 0 }
			});

			await expect(runner.run('always', { input: null })).rejects.toThrow('persistent');

			const res = await client.query(`SELECT status, attempts FROM ${TABLE}`);
			expect(res.rows[0].status).toBe('failed');
			expect(res.rows[0].attempts).toBe(2);
		});
	});

	describe('schema and indexes', () => {
		it('creates the table with the expected columns', async () => {
			runner = createTaskRunner(client, {
				recoveryInterval: 0,
				cleanupInterval: 0,
				dispatchInterval: 0
			});
			runner.register('echo', async () => null);
			// Force migration to run.
			await runner.run('echo', { input: null });

			const res = await client.query(`
				SELECT column_name, data_type
				  FROM information_schema.columns
				 WHERE table_name = $1
				 ORDER BY ordinal_position
			`, [TABLE]);

			const cols = Object.fromEntries(res.rows.map((r) => [r.column_name, r.data_type]));
			expect(cols.svti_tasks_id).toBe('uuid');
			expect(cols.name).toBe('text');
			expect(cols.input).toBe('jsonb');
			expect(cols.status).toBe('text');
			expect(cols.result).toBe('jsonb');
			expect(cols.error).toBe('jsonb');
			expect(cols.fence).toBe('uuid');
			expect(cols.fence_expires_at).toBe('timestamp with time zone');
			expect(cols.attempts).toBe('integer');
		});

		it('creates the partial indexes on running and terminal rows', async () => {
			runner = createTaskRunner(client, {
				recoveryInterval: 0,
				cleanupInterval: 0,
				dispatchInterval: 0
			});
			runner.register('echo', async () => null);
			await runner.run('echo', { input: null });

			const res = await client.query(`
				SELECT indexname FROM pg_indexes
				 WHERE tablename = $1
				 ORDER BY indexname
			`, [TABLE]);
			const names = res.rows.map((r) => r.indexname);
			expect(names).toContain(`idx_${TABLE}_running_fence`);
			expect(names).toContain(`idx_${TABLE}_terminal_updated`);
		});
	});

	it('dispatches again after an outage that only its sweeps have seen', async () => {
		const url = new URL(process.env.INTEGRATION_POSTGRES_URL);
		const proxy = await outageProxy({ host: url.hostname, port: Number(url.port || 5432), postgres: true });
		url.hostname = proxy.host;
		url.port = String(proxy.port);
		const via = createPgClient({ connectionString: url.href, autoShutdown: false });
		const breaker = createCircuitBreaker({ failureThreshold: 2, resetTimeout: 300 });
		const worker = createTaskRunner(via, { breaker, dispatchInterval: 50, recoveryInterval: 50, cleanupInterval: 0 });
		const waitForState = async (state) => { for (let i = 0; i < 100 && breaker.state !== state; i++) await wait(50); expect(breaker.state).toBe(state); };
		try {
			runner = createTaskRunner(client, { dispatchInterval: 0, recoveryInterval: 0, cleanupInterval: 0 });
			worker.register('job', async ({ input }) => input);
			await worker.ready();
			proxy.cut();
			await waitForState('broken');
			const id = await runner.enqueue('job', { input: 'queued' });
			proxy.restore();
			await expect(runner.await(id, { timeout: 5000, pollInterval: 20 })).resolves.toBe('queued');
			await waitForState('healthy');
		} finally {
			worker.destroy();
			breaker.destroy();
			await via.end();
			await proxy.down();
		}
	});

	describe('idempotency store + task runner across two instances', () => {
		// Both runners share one Postgres-backed idempotency store. The
		// store is the cross-instance coordination point: only one runner
		// runs the handler; the other observes 'pending' or the cached
		// 'committed' result.
		let store;
		let runnerA;
		let runnerB;
		let separate;

		beforeAll(() => {
			separate = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
		});
		afterAll(() => separate.end());

		beforeEach(async () => {
			store = createIdempotencyStore(client, {
				cleanupInterval: 0,
				autoMigrate: true
			});
			// Wipe the idempotency table too. ensureTable() runs implicitly
			// on first acquire(); pre-clean so prior tests do not leak.
			try {
				await client.query('TRUNCATE svti_idempotency');
			} catch {
				// Table may not exist yet; ensure it then truncate.
				await store.acquire('seed-key').then((s) => s.acquired && s.abort());
				await client.query('TRUNCATE svti_idempotency');
			}
		});

		afterEach(() => {
			if (runnerA) { runnerA.destroy(); runnerA = undefined; }
			if (runnerB) { runnerB.destroy(); runnerB = undefined; }
			if (store) { store.destroy(); store = undefined; }
		});

		const quiet = { recoveryInterval: 0, dispatchInterval: 0, cleanupInterval: 0 };

		it('erases a cached task and its owner without affecting the same user in another tenant', async () => {
			runnerA = createTaskRunner(client, { ...quiet, idempotency: store, forgetIdentity: input => input });
			let calls = 0;
			runnerA.register('profile', async () => ++calls);
			const run = tenantId => runnerA.run('profile', {
				input: { tenantId, userId: 'user' }, idempotencyKey: tenantId + '-user'
			});
			expect(await run('alpha')).toBe(1);
			expect(await run('beta')).toBe(2);
			expect(await run('alpha')).toBe(1);
			const forget = createForgetStore({ tasks: runnerA, idempotency: store });
			expect(await forget.purgeUser('alpha', 'user')).toEqual({ tasks: 1, idempotency: 1 });
			expect((await client.query(`SELECT tenant_id FROM ${TABLE}`)).rows).toEqual([{ tenant_id: 'beta' }]);
			expect((await client.query('SELECT tenant_id FROM svti_idempotency')).rows).toEqual([{ tenant_id: 'beta' }]);
			expect((await client.query(`SELECT * FROM ${TABLE}_receipts`)).rowCount).toBe(0);
			expect(await run('beta')).toBe(2);
			expect(await run('alpha')).toBe(3);
		});

		it('blocks a live receipt of unknown cache origin without returning its result', async () => {
			runnerA = createTaskRunner(client, { ...quiet, idempotency: store, forgetIdentity: input => input });
			let calls = 0;
			runnerA.register('work', async () => ++calls);
			const args = { input: { userId: 'owner', tenantId: null }, idempotencyKey: 'older' };
			await runnerA.run('work', args);
			await store.purge('task:work:older');
			const scope = createHash('sha256').update(JSON.stringify(['work', 'older', null, null, 'owner'])).digest('hex');
			await client.query(`INSERT INTO ${TABLE}_receipts (scope, svti_tasks_id, input, user_id, created_at, dedup_expires_at)
				SELECT $1, svti_tasks_id, 'null', user_id, 0, 60000 FROM ${TABLE}`, [scope]);
			await expect(runnerA.run('work', args)).rejects.toBeInstanceOf(TaskInFlightError);
			expect(calls).toBe(1);
			expect((await client.query('SELECT * FROM svti_idempotency')).rowCount).toBe(0);
			await client.query(`UPDATE ${TABLE} SET updated_at = 'epoch'`);
			expect(await runnerA.run('work', args)).toBe(2);
		});

		it('isolates receipts for distinct cache tables sharing one task table', async () => {
			const table = 'svti_other_cache';
			const small = createIdempotencyStore(client, { cleanupInterval: 0, maxResultBytes: 1 });
			const other = createIdempotencyStore(separate, { table, cleanupInterval: 0 });
			const cap = captureRegistered();
			try {
				runnerA = createTaskRunner(client, { ...quiet, idempotency: small });
				runnerB = createTaskRunner(client, { ...quiet, idempotency: other });
				let calls = 0;
				runnerA.register('work', async () => ({ call: ++calls }));
				runnerB.register('work', async () => 'independent');
				const args = { idempotencyKey: 'same' };
				expect(await runnerA.run('work', args)).toEqual({ call: 1 });
				expect(await runnerB.run('work', args)).toBe('independent');
				expect((await client.query(`SELECT * FROM ${TABLE}_receipts`)).rowCount).toBe(1);
				await client.query("UPDATE svti_idempotency SET expires_at = 'epoch'");
				expect(await runnerA.run('work', args)).toEqual({ call: 1 });
				expect(calls).toBe(1);
				expect(await runnerA.list()).toHaveLength(2);
			} finally {
				cap.stop();
				small.destroy();
				other.destroy();
				await client.query(`DROP TABLE IF EXISTS ${table}`);
				await forgetFixtureMigrations(client, [table]);
			}
		});

		it.each([false, true])('excludes the same untenanted user across identity extractors (qualified first: %s)', async qualified => {
			const legacy = { forgetUserId: input => input.userId };
			const current = { forgetIdentity: input => input };
			const options = { ...quiet, idempotency: store };
			runnerA = createTaskRunner(client, { ...options, ...qualified ? current : legacy });
			runnerB = createTaskRunner(client, { ...options, ...qualified ? legacy : current });
			const started = Promise.withResolvers(), resume = Promise.withResolvers();
			const args = { input: { userId: 'owner', tenantId: null }, idempotencyKey: 'same' };
			runnerA.register('work', async () => { started.resolve(); return resume.promise; });
			runnerB.register('work', async () => 'duplicate');
			const first = runnerA.run('work', args);
			try {
				await started.promise;
				await client.query("UPDATE svti_idempotency SET expires_at = 'epoch'");
				await expect(runnerB.run('work', args)).rejects.toBeInstanceOf(TaskInFlightError);
			} finally {
				resume.resolve('first');
				await first;
			}
			expect(await runnerB.run('work', args)).toBe('first');
			expect(await runnerB.list()).toHaveLength(1);
		});

		it('recovers one execution after losing the combined task and cache commit reply', async () => {
			const url = new URL(process.env.INTEGRATION_POSTGRES_URL);
			const proxy = await outageProxy({ host: url.hostname, port: Number(url.port || 5432), postgres: true });
			url.hostname = proxy.host;
			url.port = String(proxy.port);
			const via = createPgClient({ connectionString: url.toString(), autoShutdown: false });
			const paired = createIdempotencyStore(via, { cleanupInterval: 0 });
			const statements = [];
			const query = via.query.bind(via);
			via.query = (config, values) => {
				statements.push(config);
				return query(config, values);
			};
			try {
				runnerA = createTaskRunner(via, { ...quiet, idempotency: paired });
				runnerB = createTaskRunner(client, { ...quiet, idempotency: store });
				const args = { idempotencyKey: 'lost-combined-reply' };
				let calls = 0;
				runnerA.register('work', async () => { calls++; return 'combined-marker'; });
				runnerB.register('work', async () => { calls++; return 'duplicate'; });
				proxy.loseRepliesTo('WITH committed AS');
				await expect(runnerA.run('work', args)).rejects.toThrow();
				expect(proxy.lost).toBe(1);
				expect(statements.filter(config => config.text?.startsWith('WITH committed AS'))).toHaveLength(1);
				expect(statements.filter(config => config.name?.startsWith('tasks_commit_'))).toHaveLength(0);
				expect((await client.query(`SELECT status, result FROM ${TABLE}`)).rows)
					.toEqual([{ status: 'committed', result: 'combined-marker' }]);
				expect((await client.query('SELECT status, result FROM svti_idempotency')).rows)
					.toEqual([{ status: 'committed', result: 'combined-marker' }]);
				await expect(runnerB.run('work', args)).resolves.toBe('combined-marker');
				expect(calls).toBe(1);
				expect((await client.query(`SELECT * FROM ${TABLE}_receipts`)).rowCount).toBe(0);
			} finally {
				paired.destroy();
				runnerA?.destroy();
				await via.end();
				await proxy.down();
			}
		});

		it('recovers the committed result when only the task commit reply is lost', async () => {
			const url = new URL(process.env.INTEGRATION_POSTGRES_URL);
			const proxy = await outageProxy({ host: url.hostname, port: Number(url.port || 5432), postgres: true });
			url.hostname = proxy.host;
			url.port = String(proxy.port);
			const via = createPgClient({ connectionString: url.toString(), autoShutdown: false });
			try {
				runnerA = createTaskRunner(via, { ...quiet, idempotency: store });
				runnerB = createTaskRunner(client, { ...quiet, idempotency: store });
				const args = { idempotencyKey: 'lost-reply' };
				let calls = 0;
				runnerA.register('work', async () => { calls++; return 'lost-commit-marker'; });
				runnerB.register('work', async () => { calls++; return 'duplicate'; });
				proxy.loseRepliesTo('lost-commit-marker');
				await expect(runnerA.run('work', args)).rejects.toThrow();
				expect(proxy.lost).toBe(1);
				expect((await client.query(`SELECT status, result FROM ${TABLE}`)).rows)
					.toEqual([{ status: 'committed', result: 'lost-commit-marker' }]);
				await expect(runnerB.run('work', args)).resolves.toBe('lost-commit-marker');
				expect(calls).toBe(1);
				expect((await client.query(`SELECT * FROM ${TABLE}_receipts`)).rowCount).toBe(0);
			} finally {
				await via.end();
				await proxy.down();
			}
		});

		it('keeps an interrupted run reserved until another runner recovers that task', async () => {
			const args = { idempotencyKey: 'interrupted' };
			runnerA = createTaskRunner(client, { ...quiet, idempotency: store });
			runnerA.register('work', async () => {
				runnerA.destroy();
				throw new Error('interrupted');
			}, { retry: { maxAttempts: 2 } });
			await expect(runnerA.run('work', args)).rejects.toMatchObject({ code: 'TASK_RUNNER_DESTROYED' });

			runnerB = createTaskRunner(client, { ...quiet, recoveryInterval: 100, idempotency: store });
			const attempts = [];
			runnerB.register('work', async ({ attempt }) => { attempts.push(attempt); return 'recovered'; });
			const [row] = await runnerB.list({ status: 'running' });
			await expect(runnerB.run('work', args)).rejects.toBeInstanceOf(TaskInFlightError);
			expect(await runnerB.takeover(row.id)).toBe(true);
			expect(await runnerB.await(row.id, { pollInterval: 20, timeout: 5000 })).toBe('recovered');
			expect(await runnerB.run('work', args)).toBe('recovered');
			expect(attempts).toEqual([2]);
			expect(await runnerB.list()).toHaveLength(1);
			expect((await client.query(`SELECT * FROM ${TABLE}_receipts`)).rowCount).toBe(0);
		});

		it('keeps a running task exclusive past cache lease expiry, then replays its result', async () => {
			const options = { ...quiet, idempotency: store, rowTtl: 30, forgetIdentity: input => input };
			runnerA = createTaskRunner(client, options);
			runnerB = createTaskRunner(client, options);
			const args = { input: { userId: 'user', tenantId: 'tenant' }, idempotencyKey: 'expired-lease' };
			const started = Promise.withResolvers();
			const finish = Promise.withResolvers();
			runnerA.register('slow', async () => { started.resolve(); return finish.promise; });
			runnerB.register('slow', async () => 'duplicate');
			const first = runnerA.run('slow', args);
			await started.promise;
			const sql = createTaskSql({ client, table: TABLE, fenceTtl: 30, rowTtl: 30, autoMigrate: true });
			const budget = { remove: async (text, values) => (await client.query(text, values)).rowCount };
			try {
				await client.query("UPDATE svti_idempotency SET expires_at = now() - interval '1 second'");
				// Simulate a handler outliving its initial receipt deadline.
				await client.query(`UPDATE ${TABLE}_receipts SET created_at = created_at - 60000, dedup_expires_at = dedup_expires_at - 60000`);
				expect(await sql.deleteExpiredReceipts(budget, 10)).toBe(0);
				await expect(runnerB.run('slow', args)).rejects.toBeInstanceOf(TaskInFlightError);
			} finally {
				finish.resolve('original');
				await first;
			}
			expect(await sql.deleteExpiredReceipts(budget, 10)).toBe(0);
			expect((await client.query(`SELECT status, result FROM ${TABLE}`)).rows)
				.toEqual([{ status: 'committed', result: 'original' }]);
			expect((await client.query('SELECT * FROM svti_idempotency')).rowCount).toBe(0);
			expect((await client.query(`SELECT * FROM ${TABLE}_receipts`)).rowCount).toBe(1);
			await expect(runnerB.run('slow', args)).resolves.toBe('original');
			expect((await client.query(`SELECT * FROM ${TABLE}`)).rowCount).toBe(1);
			expect((await client.query(`SELECT * FROM ${TABLE}_receipts`)).rowCount).toBe(0);
		});

		it('never publishes a stale local result after the paired task fence is stolen', async () => {
			runnerA = createTaskRunner(client, { ...quiet, idempotency: store });
			const started = Promise.withResolvers(), resume = Promise.withResolvers();
			let calls = 0;
			runnerA.register('work', async () => {
				calls++;
				started.resolve();
				await resume.promise;
				return 'stale';
			});
			const args = { idempotencyKey: 'stolen-fence' };
			const first = runnerA.run('work', args);
			await started.promise;
			await client.query(`UPDATE ${TABLE} SET fence = gen_random_uuid(), status = 'committed',
				result = '"canonical"'::jsonb, updated_at = now() WHERE status = 'running'`);
			resume.resolve();
			await expect(first).resolves.toBe('canonical');
			expect((await client.query('SELECT status, result FROM svti_idempotency')).rows)
				.toEqual([{ status: 'committed', result: 'canonical' }]);
			expect((await client.query(`SELECT status, result FROM ${TABLE}`)).rows)
				.toEqual([{ status: 'committed', result: 'canonical' }]);
			expect((await client.query(`SELECT * FROM ${TABLE}_receipts`)).rowCount).toBe(0);
			await expect(runnerA.run('work', args)).resolves.toBe('canonical');
			expect(calls).toBe(1);
		});

		it('preserves the durable task when PostgreSQL refuses the cache update', async () => {
			runnerA = createTaskRunner(client, { ...quiet, idempotency: store });
			let calls = 0;
			runnerA.register('work', async () => ++calls);
			const args = { idempotencyKey: 'cache-refused' };
			const cap = captureRegistered();
			try {
				await client.query(`CREATE FUNCTION refuse_task_cache_update() RETURNS trigger LANGUAGE plpgsql AS $$
					BEGIN RAISE EXCEPTION 'cache update refused'; END $$`);
				await client.query(`CREATE TRIGGER refuse_cache_update BEFORE UPDATE ON svti_idempotency
					FOR EACH ROW EXECUTE FUNCTION refuse_task_cache_update()`);
				await expect(runnerA.run('work', args)).resolves.toBe(1);
				expect((await client.query(`SELECT status, result FROM ${TABLE}`)).rows)
					.toEqual([{ status: 'committed', result: 1 }]);
				expect((await client.query('SELECT status FROM svti_idempotency')).rows).toEqual([{ status: 'pending' }]);
				expect((await client.query(`SELECT * FROM ${TABLE}_receipts`)).rowCount).toBe(1);
				expect(cap.records.some(record => record.attributes?.recorded === true)).toBe(true);
			} finally {
				cap.stop();
				await client.query('DROP TRIGGER IF EXISTS refuse_cache_update ON svti_idempotency');
				await client.query('DROP FUNCTION IF EXISTS refuse_task_cache_update()');
			}
			await client.query("UPDATE svti_idempotency SET expires_at = now() - interval '1 second'");
			await expect(runnerA.run('work', args)).resolves.toBe(1);
			expect(calls).toBe(1);
			expect((await client.query(`SELECT * FROM ${TABLE}`)).rowCount).toBe(1);
			expect((await client.query(`SELECT * FROM ${TABLE}_receipts`)).rowCount).toBe(0);
		});

		it.each([
			['DELETE', 'raise'],
			['DELETE OR UPDATE', 'raise'],
			['DELETE OR UPDATE', 'skip'],
			['DELETE OR UPDATE', 'keep old expiry']
		])('handles refused receipt cleanup (%s, %s) after caching a committed result', async (operations, behavior) => {
			runnerA = createTaskRunner(client, { ...quiet, idempotency: store });
			let calls = 0;
			runnerA.register('work', async () => ++calls);
			const run = key => runnerA.run('work', { idempotencyKey: key });
			const cap = captureRegistered();
			try {
				const refusal = behavior === 'raise' ? "RAISE EXCEPTION 'receipt cleanup unavailable'" :
					behavior === 'skip' ? 'RETURN NULL' : "IF TG_OP = 'UPDATE' THEN RETURN OLD; END IF; RETURN NULL";
				await client.query(`CREATE FUNCTION refuse_task_receipt_cleanup() RETURNS trigger LANGUAGE plpgsql AS $$
					BEGIN ${refusal}; END $$`);
				await client.query(`CREATE TRIGGER refuse_cleanup BEFORE ${operations} ON ${TABLE}_receipts
					FOR EACH ROW EXECUTE FUNCTION refuse_task_receipt_cleanup()`);
				expect(await run('purged')).toBe(1);
				expect((await client.query(`SELECT status FROM ${TABLE}`)).rows).toEqual([{ status: 'committed' }]);
				expect(await run('expired')).toBe(2);
				expect(await run('purged')).toBe(1);
			} finally {
				cap.stop();
				await client.query(`DROP TRIGGER IF EXISTS refuse_cleanup ON ${TABLE}_receipts`);
				await client.query('DROP FUNCTION IF EXISTS refuse_task_receipt_cleanup()');
			}
			const uncertain = operations.includes('UPDATE');
			expect(cap.records.filter(record => record.attributes?.operation === 'release')).toHaveLength(uncertain ? 2 : 0);
			await store.purge('task:work:purged');
			await client.query("UPDATE svti_idempotency SET expires_at = now() - interval '1 second'");
			expect(await run('purged')).toBe(uncertain ? 1 : 3);
			expect(await run('expired')).toBe(uncertain ? 2 : 4);
			expect(calls).toBe(uncertain ? 2 : 4);
			expect((await client.query(`SELECT * FROM ${TABLE}_receipts`)).rowCount).toBe(0);
		});

		it('does not call the handler if PostgreSQL skips the task insert', async () => {
			runnerA = createTaskRunner(client, { ...quiet, idempotency: store });
			let calls = 0;
			runnerA.register('work', async () => ++calls);
			const run = () => runnerA.run('work', { idempotencyKey: 'skipped' });
			try {
				await client.query(`CREATE FUNCTION skip_task_insert() RETURNS trigger LANGUAGE plpgsql AS $$
					BEGIN RETURN NULL; END $$`);
				await client.query(`CREATE TRIGGER skip_insert BEFORE INSERT ON ${TABLE}
					FOR EACH ROW EXECUTE FUNCTION skip_task_insert()`);
				await expect(run()).rejects.toThrow('did not insert the reserved task');
				expect(calls).toBe(0);
			} finally {
				await client.query(`DROP TRIGGER IF EXISTS skip_insert ON ${TABLE}`);
				await client.query('DROP FUNCTION IF EXISTS skip_task_insert()');
			}
			expect(await run()).toBe(1);
			expect((await client.query(`SELECT * FROM ${TABLE}_receipts`)).rowCount).toBe(0);
		});

		it('allows another attempt after a confirmed handler failure', async () => {
			runnerA = createTaskRunner(client, { ...quiet, idempotency: store });
			let calls = 0;
			runnerA.register('work', async () => {
				if (++calls === 1) throw new Error('try again');
				return 'done';
			});
			const args = { idempotencyKey: 'failed' };
			await expect(runnerA.run('work', args)).rejects.toThrow('try again');
			expect((await client.query(`SELECT * FROM ${TABLE}_receipts`)).rowCount).toBe(0);
			await expect(runnerA.run('work', args)).resolves.toBe('done');
			expect(calls).toBe(2);
		});

		it.each([
			[false, false, false], [true, false, false], [true, true, false],
			[false, false, true], [true, true, true]
		])('rejects a superseded lease before dispatch (receipt: %s, separate pool: %s, public fields: %s)', async (recover, split, wrap) => {
			const args = { idempotencyKey: 'delayed' };
			let calls = 0;
			const work = async () => ({ call: ++calls });
			if (recover) {
				const small = createIdempotencyStore(client, { cleanupInterval: 0, maxResultBytes: 1 });
				const first = createTaskRunner(client, { ...quiet, idempotency: small });
				const cap = captureRegistered();
				try {
					first.register('work', work);
					expect(await first.run('work', args)).toEqual({ call: 1 });
					expect(cap.records[0].attributes.recorded).toBe(true);
				} finally { cap.stop(); first.destroy(); small.destroy(); }
				await store.purge('task:work:delayed');
			}
			const held = Promise.withResolvers(), resume = Promise.withResolvers();
			const delayed = {
				async acquire(...params) {
					const slot = await store.acquire(...params);
					held.resolve(slot.acquired);
					await resume.promise;
					if (!wrap) return slot;
					return { acquired: true, commit: value => slot.commit(value), abort: () => slot.abort() };
				}
			};
			runnerA = createTaskRunner(split ? separate : client, { ...quiet, idempotency: delayed });
			runnerB = createTaskRunner(client, { ...quiet, idempotency: store });
			runnerA.register('work', work);
			runnerB.register('work', work);
			const late = runnerA.run('work', args).catch(err => err);
			try {
				expect(await held.promise).toBe(true);
				await client.query("UPDATE svti_idempotency SET expires_at = now() - interval '1 second'");
				expect(await runnerB.run('work', args)).toEqual({ call: 1 });
			} finally { resume.resolve(); }
			const outcome = await late;
			expect(calls).toBe(1);
			expect(outcome).toBeInstanceOf(TaskInFlightError);
			expect(await runnerB.run('work', args)).toEqual({ call: 1 });
			expect((await client.query(`SELECT status, result FROM ${TABLE}`)).rows)
				.toEqual([{ status: 'committed', result: { call: 1 } }]);
			expect((await client.query(`SELECT * FROM ${TABLE}_receipts`)).rowCount).toBe(0);
		});

		it.each([
			['purge', false, false], ['expiry', false, false], ['purge', true, false], ['purge', false, true]
		])('honors %s while the cache commit reply is delayed (separate pool: %s, skipped delete: %s)', async (invalidation, split, skip) => {
			const visible = Promise.withResolvers(), resume = Promise.withResolvers();
			const delayed = {
				async acquire(...params) {
					const slot = await store.acquire(...params);
					return { ...slot, async commit(value) {
						await slot.commit(value);
						visible.resolve();
						await resume.promise;
					} };
				}
			};
			runnerA = createTaskRunner(split ? separate : client, { ...quiet, idempotency: delayed });
			runnerB = createTaskRunner(client, { ...quiet, idempotency: store });
			let calls = 0;
			const work = async () => ++calls;
			runnerA.register('work', work);
			runnerB.register('work', work);
			const args = { idempotencyKey: 'published' };
			if (skip) {
				await client.query(`CREATE FUNCTION skip_release() RETURNS trigger LANGUAGE plpgsql AS $$
					BEGIN RETURN NULL; END $$`);
				await client.query(`CREATE TRIGGER skip_release BEFORE DELETE ON ${TABLE}_receipts
					FOR EACH ROW EXECUTE FUNCTION skip_release()`);
			}
			const first = runnerA.run('work', args);
			try {
				await visible.promise;
				expect(await runnerB.run('work', args)).toBe(1);
				if (invalidation === 'purge') await store.purge('task:work:published');
				else await client.query("UPDATE svti_idempotency SET expires_at = now() - interval '1 second'");
				if (split) await expect(runnerB.run('work', args)).rejects.toBeInstanceOf(TaskInFlightError);
				else expect(await runnerB.run('work', args)).toBe(2);
			} finally {
				resume.resolve();
				await first;
				if (skip) {
					await client.query(`DROP TRIGGER skip_release ON ${TABLE}_receipts`);
					await client.query('DROP FUNCTION skip_release()');
				}
			}
			expect(await runnerB.run('work', args)).toBe(2);
			expect(calls).toBe(2);
		});

		it('keeps a successful cache write when the receipt is already gone', async () => {
			runnerA = createTaskRunner(client, { ...quiet, idempotency: store });
			const cap = captureRegistered();
			let calls = 0;
			runnerA.register('work', async () => {
				expect((await client.query(`DELETE FROM ${TABLE}_receipts`)).rowCount).toBe(1);
				return ++calls;
			});
			const args = { idempotencyKey: 'gone' };
			try {
				expect(await runnerA.run('work', args)).toBe(1);
				expect(await runnerA.run('work', args)).toBe(1);
				expect(calls).toBe(1);
				expect(cap.records).toHaveLength(0);
			} finally { cap.stop(); }
		});

		it('publishes the committed bytes once even if receipt deletion is refused', async () => {
			runnerA = createTaskRunner(client, { ...quiet, idempotency: store });
			let encodes = 0;
			runnerA.register('work', async () => ({ toJSON() { return { value: ++encodes }; } }));
			const args = { idempotencyKey: 'encoded' };
			try {
				await client.query(`CREATE FUNCTION refuse_deletion() RETURNS trigger LANGUAGE plpgsql AS $$
					BEGIN RAISE EXCEPTION 'cannot delete'; END $$`);
				await client.query(`CREATE TRIGGER refuse_deletion BEFORE DELETE ON ${TABLE}_receipts
					FOR EACH ROW EXECUTE FUNCTION refuse_deletion()`);
				await runnerA.run('work', args);
				expect(await runnerA.run('work', args)).toEqual({ value: 1 });
				expect(encodes).toBe(1);
				expect((await client.query(`SELECT result FROM ${TABLE}`)).rows).toEqual([{ result: { value: 1 } }]);
				expect((await client.query(`SELECT dedup_expires_at = 0 AS expired FROM ${TABLE}_receipts`)).rows)
					.toEqual([{ expired: true }]);
			} finally {
				await client.query(`DROP TRIGGER IF EXISTS refuse_deletion ON ${TABLE}_receipts`);
				await client.query('DROP FUNCTION IF EXISTS refuse_deletion()');
			}
		});

		it('recovers the same task after losing the reservation reply before dispatch', async () => {
			const url = new URL(process.env.INTEGRATION_POSTGRES_URL);
			const proxy = await outageProxy({ host: url.hostname, port: Number(url.port || 5432), postgres: true });
			url.hostname = proxy.host;
			url.port = String(proxy.port);
			const via = createPgClient({ connectionString: url.toString(), autoShutdown: false });
			const paired = createIdempotencyStore(via, { cleanupInterval: 0 });
			try {
				runnerA = createTaskRunner(via, { ...quiet, idempotency: paired });
				runnerB = createTaskRunner(client, { ...quiet, idempotency: store, recoveryInterval: 100 });
				const args = { idempotencyKey: 'reserve-reply' };
				const attempts = [];
				const work = async ({ attempt }) => { attempts.push(attempt); return 'done'; };
				runnerA.register('work', work);
				runnerB.register('work', work);
				proxy.loseRepliesTo('WITH prior_run AS');
				await expect(runnerA.run('work', args)).rejects.toThrow();
				expect(proxy.lost).toBe(1);
				const [row] = await runnerB.list();
				expect(row).toMatchObject({ status: 'running', attempts: 1 });
				await expect(runnerB.run('work', args)).rejects.toBeInstanceOf(TaskInFlightError);
				expect(attempts).toEqual([]);
				expect(await runnerB.takeover(row.id)).toBe(true);
				expect(await runnerB.await(row.id, { pollInterval: 20, timeout: 5000 })).toBe('done');
				expect(await runnerB.run('work', args)).toBe('done');
				expect(attempts).toEqual([2]);
				expect(await runnerB.list()).toHaveLength(1);
			} finally {
				paired.destroy();
				runnerA?.destroy();
				await via.end();
				await proxy.down();
			}
		});

		it.each([
			[false, false, false], [true, false, false], [true, true, false], [true, true, true]
		])('does not replay after lost cache replies and purge (separate pool: %s, breaker: %s, confirmation lost: %s)', async (split, trip, unknown) => {
			const url = new URL(process.env.INTEGRATION_POSTGRES_URL);
			const proxy = await outageProxy({ host: url.hostname, port: Number(url.port || 5432), postgres: true });
			url.hostname = proxy.host;
			url.port = String(proxy.port);
			const via = createPgClient({ connectionString: url.toString(), autoShutdown: false, options: { max: 1 } });
			const breaker = trip ? createCircuitBreaker({ failureThreshold: 1 }) : undefined;
			const paired = createIdempotencyStore(via, { cleanupInterval: 0, breaker });
			const cap = captureRegistered();
			try {
				runnerA = createTaskRunner(split ? client : via, { ...quiet, idempotency: paired });
				runnerB = createTaskRunner(client, { ...quiet, idempotency: store });
				const args = { idempotencyKey: 'cache-reply' };
				let calls = 0;
				const inline = !split;
				runnerA.register('work', async () => {
					proxy.loseRepliesTo(unknown ? 'owner_token' : inline ? 'WITH committed AS' : split ? 'UPDATE svti_idempotency' : 'WITH cached AS');
					return ++calls;
				});
				runnerB.register('work', async () => ++calls);
				if (inline) await expect(runnerA.run('work', args)).rejects.toThrow();
				else expect(await runnerA.run('work', args)).toBe(1);
				expect(proxy.lost).toBe(unknown ? 2 : 1);
				if (!split && !inline) expect(cap.records.some(record => record.attributes?.recorded === false)).toBe(true);
				if (trip) expect(breaker.state).toBe('broken');
				expect(await runnerB.run('work', args)).toBe(1);
				await store.purge('task:work:cache-reply');
				expect((await client.query('SELECT * FROM svti_idempotency')).rowCount).toBe(0);
				if (unknown) {
					expect(cap.records.some(record => record.attributes?.operation === 'confirm')).toBe(true);
					await expect(runnerB.run('work', args)).rejects.toBeInstanceOf(TaskInFlightError);
					expect(calls).toBe(1);
					expect((await client.query('SELECT * FROM svti_idempotency')).rowCount).toBe(0);
					await client.query(`UPDATE ${TABLE} SET updated_at = 'epoch'`);
					await client.query(`UPDATE ${TABLE}_receipts SET created_at = 0, dedup_expires_at = 1`);
				}
				expect(await runnerB.run('work', args)).toBe(2);
				expect(calls).toBe(2);
				expect((await client.query(`SELECT * FROM ${TABLE}_receipts`)).rowCount).toBe(0);
			} finally {
				cap.stop();
				breaker?.destroy();
				paired.destroy();
				runnerA?.destroy();
				await via.end();
				await proxy.down();
			}
		});

		it('keeps the original handler error when receipt cleanup and slot abort both fail', async () => {
			runnerA = createTaskRunner(client, { ...quiet, idempotency: store });
			const original = new Error('work failed');
			let calls = 0;
			runnerA.register('work', async () => {
				if (++calls === 1) throw original;
				return calls;
			});
			const args = { idempotencyKey: 'masked' };
			try {
				await client.query(`CREATE FUNCTION refuse_removal() RETURNS trigger LANGUAGE plpgsql AS $$
					BEGIN RAISE EXCEPTION 'cannot remove'; END $$`);
				for (const table of [TABLE + '_receipts', 'svti_idempotency']) {
					await client.query(`CREATE TRIGGER refuse_removal BEFORE DELETE ON ${table}
						FOR EACH ROW EXECUTE FUNCTION refuse_removal()`);
				}
				await expect(runnerA.run('work', args)).rejects.toBe(original);
				expect((await client.query(`SELECT status FROM ${TABLE}`)).rows).toEqual([{ status: 'failed' }]);
				await expect(runnerA.run('work', args)).rejects.toBeInstanceOf(TaskInFlightError);
			} finally {
				for (const table of [TABLE + '_receipts', 'svti_idempotency']) {
					await client.query(`DROP TRIGGER IF EXISTS refuse_removal ON ${table}`);
				}
				await client.query('DROP FUNCTION IF EXISTS refuse_removal()');
			}
			await store.purge('task:work:masked');
			expect(await runnerA.run('work', args)).toBe(2);
		});

		it.each([false, true])('opens the breaker on repeated task insert failures (shared: %s)', async shared => {
			const breaker = createCircuitBreaker({ failureThreshold: 2 });
			if (shared) {
				store.destroy();
				store = createIdempotencyStore(client, { cleanupInterval: 0, breaker });
			}
			runnerA = createTaskRunner(client, { ...quiet, idempotency: store, breaker });
			let calls = 0;
			runnerA.register('work', async () => ++calls);
			const run = () => runnerA.run('work', { idempotencyKey: 'refused' });
			try {
				await runnerA.ready();
				await client.query(`ALTER TABLE ${TABLE} ADD CONSTRAINT refuse_work CHECK (name <> 'work')`);
				for (let i = 0; i < 2; i++) await expect(run()).rejects.toMatchObject({ code: '23514' });
				expect(breaker.state).toBe('broken');
				await expect(run()).rejects.toBeInstanceOf(CircuitBrokenError);
				expect(calls).toBe(0);
				expect((await client.query(`SELECT * FROM ${TABLE}_receipts`)).rowCount).toBe(0);
				expect((await client.query('SELECT * FROM svti_idempotency')).rowCount).toBe(0);
			} finally {
				breaker.destroy();
				await client.query(`ALTER TABLE ${TABLE} DROP CONSTRAINT IF EXISTS refuse_work`);
			}
		});

		it('only one runner executes; the other returns the cached result', async () => {
			let aRanCount = 0;
			let bRanCount = 0;
			runnerA = createTaskRunner(client, {
				idempotency: store,
				recoveryInterval: 0, dispatchInterval: 0, cleanupInterval: 0
			});
			runnerB = createTaskRunner(client, {
				idempotency: store,
				recoveryInterval: 0, dispatchInterval: 0, cleanupInterval: 0
			});
			runnerA.register('echo', async ({ input }) => {
				aRanCount += 1;
				return { who: 'A', echoed: input };
			});
			runnerB.register('echo', async ({ input }) => {
				bRanCount += 1;
				return { who: 'B', echoed: input };
			});

			// First call lands on A, runs, commits to the idempotency store.
			const first = await runnerA.run('echo', {
				input: { v: 1 }, idempotencyKey: 'idem-shared'
			});
			expect(first).toEqual({ who: 'A', echoed: { v: 1 } });
			expect(aRanCount).toBe(1);
			expect(bRanCount).toBe(0);

			// Second call from a DIFFERENT runner with the same key returns
			// the cached result - B's handler does NOT run.
			const second = await runnerB.run('echo', {
				input: { v: 2 }, idempotencyKey: 'idem-shared'
			});
			expect(second).toEqual({ who: 'A', echoed: { v: 1 } });
			expect(bRanCount).toBe(0);
		});

		it('a concurrent in-flight call from another instance throws TaskInFlightError', async () => {
			runnerA = createTaskRunner(client, {
				idempotency: store,
				recoveryInterval: 0, dispatchInterval: 0, cleanupInterval: 0
			});
			runnerB = createTaskRunner(client, {
				idempotency: store,
				recoveryInterval: 0, dispatchInterval: 0, cleanupInterval: 0
			});
			let started;
			const aStarted = new Promise((resolve) => { started = resolve; });
			const refused = Promise.withResolvers();
			runnerA.register('slow', async () => {
				started();
				await refused.promise;
				return { ok: true };
			});
			runnerB.register('slow', async () => {
				return { unexpected: true };
			});

			const aPromise = runnerA.run('slow', {
				input: null, idempotencyKey: 'idem-inflight'
			});
			// A's handler runs only after A holds the idempotency slot.
			await aStarted;

			await expect(
				runnerB.run('slow', { input: null, idempotencyKey: 'idem-inflight' })
			).rejects.toBeInstanceOf(TaskInFlightError);
			refused.resolve();

			// A's promise still completes successfully.
			const aResult = await aPromise;
			expect(aResult).toEqual({ ok: true });

			// After A commits, a fresh call from B returns the cached result
			// rather than throwing again.
			const replay = await runnerB.run('slow', {
				input: null, idempotencyKey: 'idem-inflight'
			});
			expect(replay).toEqual({ ok: true });
		});
	});

	// An idempotencyKey is scoped to its task name: the cache slot is
	// namespaced by task, so tasks.run('public_task', {idempotencyKey:'abc'})
	// after a privileged tasks.run('private_task', {idempotencyKey:'abc'})
	// runs public_task and never returns the private task's cached result.
	describe('cross-task idempotency isolation', () => {
		it('same idempotencyKey on two task names returns DIFFERENT cached results', async () => {
			const idemStore = createIdempotencyStore(client, { autoMigrate: true });
			runner = createTaskRunner(client, {
				idempotency: idemStore,
				recoveryInterval: 0, cleanupInterval: 0, dispatchInterval: 0
			});

			let privateRan = 0;
			let publicRan = 0;
			runner.register('private_task', async () => {
				privateRan++;
				return { from: 'private_task', secret: 'victim-only' };
			});
			runner.register('public_task', async () => {
				publicRan++;
				return { from: 'public_task' };
			});

			const privResult = await runner.run('private_task', { idempotencyKey: 'abc' });
			expect(privResult).toEqual({ from: 'private_task', secret: 'victim-only' });
			expect(privateRan).toBe(1);

			// Same idempotencyKey, different task name: must NOT return the
			// private cached result.
			const pubResult = await runner.run('public_task', { idempotencyKey: 'abc' });
			expect(pubResult).toEqual({ from: 'public_task' });
			expect(pubResult.secret).toBeUndefined();
			expect(publicRan).toBe(1);
		});

		it('rejects idempotencyKey longer than 256 characters', async () => {
			runner = createTaskRunner(client, {
				idempotency: createIdempotencyStore(client, { autoMigrate: true }),
				recoveryInterval: 0, cleanupInterval: 0, dispatchInterval: 0
			});
			runner.register('echo', async ({ input }) => input);
			const longKey = 'a'.repeat(300);
			await expect(runner.run('echo', { input: null, idempotencyKey: longKey }))
				.rejects.toThrow(/at most 256/);
			await expect(runner.enqueue('echo', { input: null, idempotencyKey: longKey }))
				.rejects.toThrow(/at most 256/);
		});

		it('charges each order of the documented form action once', async () => {
			const store = createIdempotencyStore(client, { cleanupInterval: 0 });
			runner = createTaskRunner(client, { idempotency: store, recoveryInterval: 0, cleanupInterval: 0, dispatchInterval: 0 });
			const charged = [];
			runner.register('charge-customer', async ({ input, idempotencyKey }) => {
				charged.push(input.amount);
				return { id: 'payment for ' + idempotencyKey };
			});
			const userId = randomUUID();
			const orders = { first: { id: 'first', owner: userId, amount: 1500 }, second: { id: 'second', owner: userId, amount: 2500 }, foreign: { id: 'foreign', owner: 'someone else', amount: 9 } };
			const { actions } = await loadDocExample('docs/extensions/tasks.md', 'export const actions', { modules: {
				'@sveltejs/kit': await import('@sveltejs/kit'),
				'#lib/server/orders.js': { getOrder: async (id, user) => orders[id]?.owner === user ? orders[id] : null },
				'#lib/server/tasks.js': { tasks: runner }
			} });
			// A browser posts the form without any custom header.
			const pay = fields => actions.pay({
				request: new Request('https://shop.example/checkout?/pay', { method: 'POST', body: new URLSearchParams(fields) }),
				locals: { user: { id: userId, stripeCustomerId: 'cus_1' } }
			});

			const first = await pay({ orderId: 'first', amount: '1' });
			const second = await pay({ orderId: 'second' });
			expect(first.success && second.success).toBe(true);
			expect(second.paymentIntentId).not.toBe(first.paymentIntentId);
			expect(await pay({ orderId: 'first' })).toEqual(first);
			for (const fields of [{}, { orderId: '' }, { orderId: 'unknown' }, { orderId: 'foreign' }]) {
				expect((await pay(fields)).status).toBe(400);
			}
			expect(charged).toEqual([1500, 2500]);
		});

		it('counts every transition and publishes committed results in the documented observer', async () => {
			const page = 'docs/extensions/tasks.md';
			const redis = mockRedisClient('task-observer:');
			const bus = createPubSubBus(redis), peerBus = createPubSubBus(redis);
			const peer = mockPlatform(), platform = mockPlatform();
			// Several workers per process: the adapter refuses its own counter.
			const publish = platform.publish;
			platform.publish = (topic, event, data, options) => {
				if (options?.seq === undefined) throw new Error('clustered publish requires { seq: false }');
				return publish.call(platform, topic, event, data, options);
			};
			const metrics = createMetrics();
			const captured = captureRegistered();
			try {
				const example = await loadDocExample(page, 'function publishTasksTo', { modules: {
					'./pg.js': { pg: client }, './metrics.js': { metrics },
					'svelte-adapter-uws-extensions/postgres/tasks': { createTaskRunner: (pg, options) =>
						createTaskRunner(pg, { ...options, metrics, recoveryInterval: 0, cleanupInterval: 0, dispatchInterval: 0 }) }
				} });
				runner = example.tasks;
				runner.register('charge-customer', async ({ input }) => {
					if (!input.cents) throw new Error('declined');
					return { paid: input.cents };
				});
				await runner.run('charge-customer', { input: { cents: 1 } }); // before startup finished
				const { init } = await loadDocExample(page, 'publishTasksTo(bus.wrap(platform))', { modules: {
					'#lib/server/bus.js': { bus }, '#lib/server/tasks.js': example
				} });
				await peerBus.activate(peer);
				await init({ platform });
				await runner.run('charge-customer', { input: { cents: 999 } });
				await expect(runner.run('charge-customer', { input: {} })).rejects.toThrow('declined');

				const [{ id }] = await runner.list({ status: 'committed', limit: 1 });
				await vi.waitFor(() => expect(peer.published.map(({ topic, event, data }) => [topic, event, data]))
					.toEqual([['task:' + id, 'committed', { result: { paid: 999 } }]]));
				const text = metrics.serialize();
				for (const [status, count] of [['running', 3], ['committed', 2], ['failed', 1]]) {
					expect(text).toContain(`tasks_transitions_total{name="charge-customer",status="${status}"} ${count}`);
				}
				expect(captured.records.filter(record => record.event === 'postgres.tasks.state-listener.failed')).toEqual([]);
			} finally {
				captured.stop();
				await bus.deactivate();
				await peerBus.deactivate();
			}
		});
	});
});
