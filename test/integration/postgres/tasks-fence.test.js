/**
 * Integration tests for the fence-guarded state machine in postgres/tasks.
 *
 * Targets the parts that real Postgres timestamptz, conditional UPDATE
 * row counts, and the SKIP LOCKED reclaim CTE actually enforce:
 *
 *   - heartbeat extends fence_expires_at past now() in real time
 *   - commit / fail UPDATEs only succeed when fence matches the current row
 *   - the reclaim sweep rotates the fence and bumps attempts on stuck rows
 *   - concurrent reclaim sweeps each pick disjoint rows, never the same one
 *
 * The mock-based tests at test/postgres/tasks-fence.test.js cover the
 * Redis fence provider against an in-memory Redis; this file focuses on
 * what only real Postgres semantics can prove.
 */
import { describe, it, expect, beforeAll, beforeEach, afterEach, afterAll, vi } from 'vitest';
import { randomUUID } from 'node:crypto';
import { createPgClient } from '../../../src/postgres/index.js';
import { createTaskRunner, TaskFenceLostError } from '../../../src/postgres/tasks.js';
import { createTaskSql } from '../../../src/postgres/_tasks-sql.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../../src/shared/runtime.js';

function wait(ms) {
	return new Promise((r) => setTimeout(r, ms));
}

async function waitFor(fn, timeoutMs = 5000) {
	const start = Date.now();
	while (Date.now() - start < timeoutMs) {
		if (await fn()) return;
		await wait(20);
	}
	throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

const TABLE = 'svti_tasks';

async function ensureTable(client) {
	const seed = createTaskRunner(client, {
		recoveryInterval: 0,
		cleanupInterval: 0,
		dispatchInterval: 0
	});
	seed.register('noop', async () => null);
	await seed.run('noop', { input: null });
	seed.destroy();
}

describe('postgres tasks fence semantics (integration)', () => {
	let client;
	let runners;

	beforeAll(async () => {
		const url = process.env.INTEGRATION_POSTGRES_URL;
		if (!url) {
			throw new Error('INTEGRATION_POSTGRES_URL not set; global-setup did not run');
		}
		client = createPgClient({
			connectionString: url,
			autoShutdown: false
		});
		await ensureTable(client);
	});

	beforeEach(async () => {
		await client.query(`TRUNCATE ${TABLE}`);
		runners = [];
	});

	afterEach(() => {
		for (const r of runners) r.destroy();
		runners = [];
	});

	afterAll(async () => {
		await client.end();
	});

	function makeRunner(opts = {}) {
		const r = createTaskRunner(client, {
			recoveryInterval: 0,
			cleanupInterval: 0,
			dispatchInterval: 0,
			...opts
		});
		runners.push(r);
		return r;
	}

	describe('heartbeat extends fence_expires_at', () => {
		it('moves fence_expires_at into the future on each heartbeat tick', async () => {
			// fenceTtl=2 sets expiry to now()+2s on insert; heartbeat
			// rewrites it to now()+2s every tick. Both stamps come from
			// Postgres now(), so poll the column until a heartbeat has
			// visibly advanced it past the value captured at handler entry
			// (generous host timeout) instead of sleeping a fixed host
			// window that host/VM clock drift could undercut.
			const runner = makeRunner({ fenceTtl: 2, heartbeatInterval: 150 });

			let initialExpiry;
			let observedExpiry;
			runner.register('long', async () => {
				const before = await client.query(`SELECT fence_expires_at FROM ${TABLE} LIMIT 1`);
				initialExpiry = before.rows[0].fence_expires_at;

				await waitFor(async () => {
					const after = await client.query(`SELECT fence_expires_at FROM ${TABLE} LIMIT 1`);
					observedExpiry = after.rows[0].fence_expires_at;
					return observedExpiry.getTime() > initialExpiry.getTime();
				}, 10_000);

				return 'done';
			});

			const result = await runner.run('long', { input: null });
			expect(result).toBe('done');

			// Heartbeats should have rewritten fence_expires_at, pushing it
			// beyond the value captured at handler entry.
			expect(observedExpiry.getTime()).toBeGreaterThan(initialExpiry.getTime());
		});

		it('keeps fence_expires_at strictly greater than now() throughout a long run', async () => {
			const runner = makeRunner({ fenceTtl: 2, heartbeatInterval: 200 });

			let stayedFresh = true;
			runner.register('long', async () => {
				for (let i = 0; i < 6; i++) {
					await wait(150);
					const r = await client.query(
						`SELECT fence_expires_at > now() AS fresh FROM ${TABLE} LIMIT 1`
					);
					if (!r.rows[0].fresh) {
						stayedFresh = false;
						break;
					}
				}
				return 'ok';
			});

			await runner.run('long', { input: null });
			expect(stayedFresh).toBe(true);
		});
	});

	describe('conditional commit / fail with fence', () => {
		it('commit UPDATE affects 0 rows when the fence does not match', async () => {
			// Plant a running row with a known fence.
			const taskId = randomUUID();
			const ourFence = randomUUID();
			const otherFence = randomUUID();

			await client.query(
				`INSERT INTO ${TABLE}
				    (svti_tasks_id, name, input, status, fence, fence_expires_at, attempts)
				 VALUES
				    ($1, 'manual', '{}'::jsonb, 'running', $2, now() + interval '60 seconds', 1)`,
				[taskId, ourFence]
			);

			// Try to commit using a different fence: the conditional UPDATE
			// must miss because fence != $current.
			const res = await client.query(
				`UPDATE ${TABLE}
				    SET status = 'committed',
				        result = '"sneaky"'::jsonb,
				        updated_at = now()
				  WHERE svti_tasks_id = $1 AND fence = $2 AND status = 'running'`,
				[taskId, otherFence]
			);
			expect(res.rowCount).toBe(0);

			// Row still in running state with original fence.
			const after = await client.query(
				`SELECT status, fence, result FROM ${TABLE} WHERE svti_tasks_id = $1`,
				[taskId]
			);
			expect(after.rows[0].status).toBe('running');
			expect(after.rows[0].fence).toBe(ourFence);
			expect(after.rows[0].result).toBeNull();
		});

		it('a runner whose fence has been stolen ends up reading the canonical row', async () => {
			// Start a long handler. While it runs, rotate the fence column
			// directly so the runner's commit UPDATE will affect 0 rows. The
			// runner falls back to readRow() and yields whatever the row
			// currently says.
			const runner = makeRunner({ fenceTtl: 60, heartbeatInterval: 0 });

			let started = false;
			runner.register('slow', async () => {
				started = true;
				await wait(400);
				return 'i-thought-i-was-the-owner';
			});

			const promise = runner.run('slow', { input: null });
			await waitFor(() => started);

			// Steal the fence and pre-commit the row to a different result
			// while the handler is still running.
			await client.query(
				`UPDATE ${TABLE}
				    SET fence = $1,
				        status = 'committed',
				        result = '"stolen-result"'::jsonb,
				        updated_at = now()
				  WHERE name = 'slow'`,
				[randomUUID()]
			);

			// run() resolves with whatever the row currently says when its
			// own commit misses. Because the row is already 'committed' with
			// the stolen result, that wins.
			const value = await promise;
			expect(value).toBe('stolen-result');
		});
	});

	describe('takeover()', () => {
		const read = async id => (await client.query(
			`SELECT status, result, attempts, fence_seq::int, fence, fence_expires_at < now() AS expired
			   FROM ${TABLE} WHERE svti_tasks_id = $1`, [id]
		)).rows[0];

		it.each(['before', 'after'])('rejects a result that arrives %s the next heartbeat', async (when) => {
			const runner = makeRunner({ heartbeatInterval: when === 'before' ? 20_000 : 200, awaitTimeout: 100, awaitPollInterval: 10 });
			const finish = Promise.withResolvers();
			let context;
			runner.register('slow', async (ctx) => {
				context = ctx;
				await finish.promise;
				return 'stale';
			});
			const outcome = runner.run('slow').catch(error => error);
			await waitFor(() => context);
			const [{ id }] = await runner.list();
			expect(await makeRunner().takeover(id)).toBe(true);
			if (when === 'after') await waitFor(() => context.signal.aborted);
			expect(context.signal.aborted).toBe(when === 'after');
			expect((await read(id)).expired).toBe(true);
			finish.resolve();
			expect(await outcome).toBeInstanceOf(TaskFenceLostError);
			const row = await read(id);
			expect(row.fence).not.toBe(context.fence);
			expect(row).toMatchObject({ expired: true, status: 'running', attempts: 1, fence_seq: 1, result: null });
		});

		it('runs the task once more on a sweeping runner and keeps that result', async () => {
			const runner = makeRunner({ heartbeatInterval: 200, awaitPollInterval: 20 });
			const finish = Promise.withResolvers();
			let started = false;
			runner.register('slow', async () => { started = true; await finish.promise; return 'stale'; });
			const outcome = runner.run('slow');
			await waitFor(() => started);
			const [{ id }] = await runner.list();
			const sweeper = makeRunner({ recoveryInterval: 50 });
			const attempts = [];
			sweeper.register('slow', async ({ attempt }) => { attempts.push(attempt); return 'successor'; });
			expect(await sweeper.takeover(id)).toBe(true);
			expect(await sweeper.await(id, { timeout: 5000, pollInterval: 20 })).toBe('successor');
			finish.resolve();
			expect(await outcome).toBe('successor');
			expect(attempts).toEqual([2]);
			expect(await read(id)).toMatchObject({ status: 'committed', result: 'successor', attempts: 2, fence_seq: 2 });
			expect(await sweeper.takeover(id)).toBe(false);
			expect(await sweeper.takeover(randomUUID())).toBe(false);
		});

		it('returns the fence it replaced while the attempt rearms for a retry', async () => {
			const sql = createTaskSql({ client, table: TABLE, fenceTtl: 30, rowTtl: 3600, autoMigrate: false });
			const id = randomUUID(), first = randomUUID(), second = randomUUID();
			await client.query(`INSERT INTO ${TABLE} (svti_tasks_id, name, status, fence, fence_expires_at, attempts) VALUES ($1, 'x', 'running', $2, now() + interval '30 seconds', 1)`, [id, first]);
			const holder = await client.connect();
			let replaced;
			try {
				await holder.query('BEGIN');
				await holder.query(`UPDATE ${TABLE} SET fence = $2 WHERE svti_tasks_id = $1`, [id, second]);
				replaced = sql.expireFence(id);
				await waitFor(async () => (await client.query("SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE 'WITH previous AS%'")).rowCount);
				await holder.query('COMMIT');
			} finally { holder.release(); }
			expect(await replaced).toBe(second);
			expect([first, second]).not.toContain((await read(id)).fence);
		});
	});

	describe('reclaim sweep rotates fence on stuck rows', () => {
		it('reclaims a row whose fence_expires_at is in the past and rotates the fence', async () => {
			// Plant a stuck row directly with an expired fence.
			const taskId = randomUUID();
			const oldFence = randomUUID();
			await client.query(
				`INSERT INTO ${TABLE}
				    (svti_tasks_id, name, input, status, fence, fence_expires_at, attempts, created_at, updated_at)
				 VALUES
				    ($1, 'worker', '{}'::jsonb, 'running', $2, now() - interval '10 seconds', 1, now() - interval '60 seconds', now() - interval '60 seconds')`,
				[taskId, oldFence]
			);

			let calls = 0;
			const runner = makeRunner({ recoveryInterval: 50 });
			runner.register('worker', async () => {
				calls += 1;
				return 'reclaimed';
			});

			await waitFor(async () => {
				const r = await client.query(
					`SELECT status FROM ${TABLE} WHERE svti_tasks_id = $1`, [taskId]
				);
				return r.rows[0].status === 'committed';
			});

			const res = await client.query(
				`SELECT status, fence, attempts, result FROM ${TABLE} WHERE svti_tasks_id = $1`,
				[taskId]
			);
			expect(res.rows[0].status).toBe('committed');
			expect(res.rows[0].fence).not.toBe(oldFence);
			expect(res.rows[0].attempts).toBeGreaterThanOrEqual(2);
			expect(res.rows[0].result).toBe('reclaimed');
			expect(calls).toBeGreaterThanOrEqual(1);
		});

		it('does not reclaim rows whose fence_expires_at is still in the future', async () => {
			const taskId = randomUUID();
			const freshFence = randomUUID();
			await client.query(
				`INSERT INTO ${TABLE}
				    (svti_tasks_id, name, input, status, fence, fence_expires_at, attempts)
				 VALUES
				    ($1, 'worker', '{}'::jsonb, 'running', $2, now() + interval '60 seconds', 1)`,
				[taskId, freshFence]
			);

			let calls = 0;
			const runner = makeRunner({ recoveryInterval: 50 });
			runner.register('worker', async () => {
				calls += 1;
				return 'should-not-run';
			});

			await wait(250);

			const res = await client.query(
				`SELECT status, fence, attempts FROM ${TABLE} WHERE svti_tasks_id = $1`,
				[taskId]
			);
			expect(res.rows[0].status).toBe('running');
			expect(res.rows[0].fence).toBe(freshFence);
			expect(res.rows[0].attempts).toBe(1);
			expect(calls).toBe(0);
		});

		it('two concurrent reclaim sweeps cooperatively claim disjoint stuck rows via SKIP LOCKED', async () => {
			// Plant 6 stuck rows. Spawn two runners with reclaim sweeps; the
			// SKIP LOCKED CTE ensures each row is claimed by exactly one
			// sweep, so the total handler invocation count must equal 6 and
			// each task_id ends up committed exactly once.
			const ids = [];
			for (let i = 0; i < 6; i++) {
				const id = randomUUID();
				ids.push(id);
				await client.query(
					`INSERT INTO ${TABLE}
					    (svti_tasks_id, name, input, status, fence, fence_expires_at, attempts, created_at, updated_at)
					 VALUES
					    ($1, 'worker', $2::jsonb, 'running', gen_random_uuid(),
					     now() - interval '5 seconds', 1,
					     now() - interval '60 seconds', now() - interval '60 seconds')`,
					[id, JSON.stringify({ idx: i })]
				);
			}

			let calls = 0;
			const seenIds = new Set();
			const runnerA = makeRunner({ recoveryInterval: 30, recoveryBatchSize: 10 });
			const runnerB = makeRunner({ recoveryInterval: 30, recoveryBatchSize: 10 });

			const handler = async ({ input }) => {
				calls += 1;
				seenIds.add(input.idx);
				// A small wait lets the second sweep race with the first.
				await wait(10);
				return { idx: input.idx };
			};
			runnerA.register('worker', handler);
			runnerB.register('worker', handler);

			await waitFor(async () => {
				const r = await client.query(
					`SELECT count(*)::int AS n FROM ${TABLE}
					  WHERE status = 'committed' AND name = 'worker'`
				);
				return r.rows[0].n === ids.length;
			}, 8000);

			expect(seenIds.size).toBe(ids.length);
			// Each row claimed exactly once means handler ran exactly N times.
			expect(calls).toBe(ids.length);

			const res = await client.query(
				`SELECT status, attempts FROM ${TABLE} WHERE name = 'worker'`
			);
			expect(res.rows.every((r) => r.status === 'committed')).toBe(true);
			expect(res.rows.every((r) => r.attempts >= 2)).toBe(true);
		});
	});

	it.each(['dispatch', 'recovery'])('hands late %s claims to a live runner after destroy', async sweep => {
		const dispatch = sweep === 'dispatch';
		const ticks = new Map();
		setRuntimeEnv({ timers: {
			setInterval: (fn, ms) => { ticks.set(ms, fn); return { unref() {} }; },
			clearInterval: () => {}
		} });
		const options = dispatch ? { dispatchInterval: 1000 } : { recoveryInterval: 1000 };
		const events = [];
		const retired = makeRunner({ ...options, onStateChange: event => events.push(event) });
		const handler = vi.fn(async () => 'retired');
		retired.register('work', handler);
		const query = client.query.bind(client);
		const statement = (dispatch ? 'tasks_claim_reg_' : 'tasks_reclaim_reg_') + TABLE;
		const ids = Array.from({ length: 6 }, () => randomUUID());
		const insert = async () => query(`INSERT INTO ${TABLE}
			(svti_tasks_id, name, input, status, fence, fence_expires_at, attempts)
			SELECT id, 'work', '{}'::jsonb, $2, gen_random_uuid(), '2000-01-01', $3 FROM unnest($1::uuid[]) AS u(id)`,
		[ids, dispatch ? 'pending' : 'running', dispatch ? 0 : 1]);
		let claimed;
		const spy = vi.spyOn(client, 'query').mockImplementation(async (...args) => {
			if (args[0]?.name !== statement) return query(...args);
			// Dispatch has already selected eligible scopes. Recovery can see
			// work created entirely after the old runner shut down.
			retired.destroy();
			if (!dispatch) await insert();
			const reply = await query(...args);
			claimed = reply.rows.length;
			return reply;
		});
		try {
			if (dispatch) await insert();
			await ticks.get(1000)();
			spy.mockRestore();
			expect(claimed).toBe(ids.length);
			expect(handler).not.toHaveBeenCalled();
			const status = dispatch ? 'pending' : 'running';
			for (const taskId of ids) expect(events.filter(e => e.taskId === taskId)).toMatchObject([
				{ oldStatus: status, newStatus: 'running', attempt: dispatch ? 1 : 2 },
				{ oldStatus: 'running', newStatus: status, attempt: dispatch ? 0 : 1 }
			]);
			const current = makeRunner(options);
			const live = vi.fn(async () => 'live');
			current.register('work', live);
			const before = await current.list({ name: 'work' });
			expect(before).toHaveLength(ids.length);
			for (const row of before) expect(row).toMatchObject(dispatch
				? { status: 'pending', attempts: 0 } : { status: 'running', attempts: 1 });
			expect((await current.pendingStats()).pending).toBe(dispatch ? ids.length : 0);
			await ticks.get(1000)();
			const results = await Promise.all(ids.map(id => current.await(id, { timeout: 5000, pollInterval: 20 })));
			expect(results).toEqual(ids.map(() => 'live'));
			expect(handler).not.toHaveBeenCalled();
			expect(live).toHaveBeenCalledTimes(ids.length);
			for (const row of await current.list({ name: 'work' })) expect(row.attempts).toBe(dispatch ? 1 : 2);
		} finally {
			spy.mockRestore();
			resetRuntimeEnv();
		}
	});

	describe('terminal-row cleanup', () => {
		it('deletes terminal rows whose updated_at is older than rowTtl', async () => {
			const runner = makeRunner({ rowTtl: 1, cleanupInterval: 50 });
			runner.register('echo', async () => 'ok');

			await runner.run('echo', { input: null });

			// Age the row past rowTtl by manipulating updated_at directly.
			await client.query(
				`UPDATE ${TABLE} SET updated_at = now() - interval '5 seconds' WHERE name = 'echo'`
			);

			await waitFor(async () => {
				const r = await client.query(
					`SELECT count(*)::int AS n FROM ${TABLE} WHERE name = 'echo'`
				);
				return r.rows[0].n === 0;
			});

			const res = await client.query(
				`SELECT count(*)::int AS n FROM ${TABLE} WHERE name = 'echo'`
			);
			expect(res.rows[0].n).toBe(0);
		});

		it('keeps terminal rows that are still within rowTtl', async () => {
			const runner = makeRunner({ rowTtl: 7 * 24 * 3600, cleanupInterval: 50 });
			runner.register('echo', async () => 'ok');

			await runner.run('echo', { input: null });
			await wait(150);

			const res = await client.query(
				`SELECT count(*)::int AS n FROM ${TABLE} WHERE name = 'echo'`
			);
			expect(res.rows[0].n).toBe(1);
		});
	});
});
