import { AsyncLocalStorage } from 'node:async_hooks';
import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { mockPgClient } from '../helpers/mock-pg.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createRedisFence } from '../../src/redis/fence.js';
import { createTaskRunner, TaskFenceLostError, TaskInFlightError, UnknownTaskError } from '../../src/postgres/tasks.js';
import { createIdempotencyStore } from '../../src/postgres/idempotency.js';
import { createCircuitBreaker, withBreaker } from '../../src/shared/breaker.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { EXTENSIONS_ERROR_IDS } from '../../src/error-registry.js';
import { registeredRecord } from '../helpers/diagnostic-line.js';

const TRACE_A = '00-0123456789abcdef0123456789abcdef-0123456789abcdef-01';
const TRACE_B = '00-fedcba9876543210fedcba9876543210-fedcba9876543210-00';

describe('postgres tasks', () => {
	let client;
	let runner;

	beforeEach(() => {
		vi.restoreAllMocks();
		client = mockPgClient();
		runner = createTaskRunner(client, {
			recoveryInterval: 0,
			cleanupInterval: 0
		});
	});

	afterEach(() => {
		runner.destroy();
	});

	describe('createTaskRunner', () => {
		it('returns a runner with the expected API', () => {
			expect(typeof runner.register).toBe('function');
			expect(typeof runner.run).toBe('function');
			expect(typeof runner.destroy).toBe('function');
		});

		it('throws on invalid table name', () => {
			expect(() => createTaskRunner(client, { table: '123bad', recoveryInterval: 0, cleanupInterval: 0 })).toThrow('invalid table name');
			expect(() => createTaskRunner(client, { table: 'drop;--', recoveryInterval: 0, cleanupInterval: 0 })).toThrow('invalid table name');
		});

		it('throws on reserved Postgres schema names', () => {
			expect(() => createTaskRunner(client, { table: 'pg_class', recoveryInterval: 0, cleanupInterval: 0 })).toThrow('reserved Postgres schema');
			expect(() => createTaskRunner(client, { table: 'information_schema_tables', recoveryInterval: 0, cleanupInterval: 0 })).toThrow('reserved Postgres schema');
		});

		it('throws on non-positive fenceTtl', () => {
			expect(() => createTaskRunner(client, { fenceTtl: 0, recoveryInterval: 0, cleanupInterval: 0 })).toThrow('fenceTtl');
			expect(() => createTaskRunner(client, { fenceTtl: -1, recoveryInterval: 0, cleanupInterval: 0 })).toThrow('fenceTtl');
		});

		it('throws on negative recoveryInterval', () => {
			expect(() => createTaskRunner(client, { recoveryInterval: -1, cleanupInterval: 0 })).toThrow('recoveryInterval');
		});

		it('throws on non-positive recoveryBatchSize', () => {
			expect(() => createTaskRunner(client, { recoveryBatchSize: 0, recoveryInterval: 0, cleanupInterval: 0 })).toThrow('recoveryBatchSize');
		});

		it('rejects non-function mapTask', () => {
			expect(() => createTaskRunner(client, { mapTask: 'fixed', recoveryInterval: 0, cleanupInterval: 0 })).toThrow(/mapTask/);
		});
	});

	describe('register', () => {
		it('throws on invalid task name', () => {
			expect(() => runner.register('123bad', () => {})).toThrow('invalid task name');
			expect(() => runner.register('with spaces', () => {})).toThrow('invalid task name');
			expect(() => runner.register('', () => {})).toThrow('invalid task name');
		});

		it('throws on non-function handler', () => {
			expect(() => runner.register('foo', 'not a function')).toThrow('must be a function');
			expect(() => runner.register('foo', null)).toThrow('must be a function');
		});

		it('throws when re-registering an existing name', () => {
			runner.register('foo', async () => 1);
			expect(() => runner.register('foo', async () => 2)).toThrow('already registered');
		});

		it('throws on invalid retry.maxAttempts', () => {
			expect(() => runner.register('foo', async () => 1, { retry: { maxAttempts: 0 } })).toThrow('maxAttempts');
			expect(() => runner.register('foo', async () => 1, { retry: { maxAttempts: -1 } })).toThrow('maxAttempts');
		});

		it('throws on non-function retry.backoff or retry.on', () => {
			expect(() => runner.register('foo', async () => 1, { retry: { maxAttempts: 3, backoff: 'no' } })).toThrow('backoff');
			expect(() => runner.register('bar', async () => 1, { retry: { maxAttempts: 3, on: 'no' } })).toThrow('on');
		});
	});

	describe('run - basic flow', () => {
		it('runs a registered task and returns the result', async () => {
			runner.register('add', async ({ input }) => input.a + input.b);
			const result = await runner.run('add', { input: { a: 2, b: 3 } });
			expect(result).toBe(5);
		});

		it('throws UnknownTaskError when no handler is registered', async () => {
			await expect(runner.run('missing', { input: null })).rejects.toThrow(UnknownTaskError);
		});

		it('passes idempotencyKey through to the handler context', async () => {
			let seenKey;
			runner.register('echo', async ({ idempotencyKey }) => {
				seenKey = idempotencyKey;
				return 'ok';
			});
			await runner.run('echo', { input: null, idempotencyKey: 'abc' });
			expect(seenKey).toBe('abc');
		});

		it('passes a fence and abort signal in the handler context', async () => {
			let ctx;
			runner.register('echo', async (c) => {
				ctx = c;
				return 'ok';
			});
			await runner.run('echo', { input: null });
			expect(typeof ctx.fence).toBe('string');
			expect(ctx.fence.length).toBeGreaterThan(0);
			expect(ctx.signal).toBeInstanceOf(AbortSignal);
			expect(ctx.attempt).toBe(1);
		});

		it('writes a row with status=running then commits to status=committed', async () => {
			runner.register('add', async ({ input }) => input.a + input.b);
			await runner.run('add', { input: { a: 1, b: 1 } });

			const rows = [...client._getTaskRows().values()];
			expect(rows).toHaveLength(1);
			expect(rows[0].status).toBe('committed');
			expect(rows[0].result).toBe(2);
		});

		it('marks the row as failed when the handler throws and no retry is configured', async () => {
			runner.register('boom', async () => {
				throw new Error('handler exploded');
			});

			await expect(runner.run('boom', { input: null })).rejects.toThrow('handler exploded');

			const rows = [...client._getTaskRows().values()];
			expect(rows).toHaveLength(1);
			expect(rows[0].status).toBe('failed');
			expect(rows[0].error.message).toBe('handler exploded');
			expect(rows[0].error.name).toBe('Error');
		});
	});

	describe('requestId threading', () => {
		it('exposes ctx.requestId = null when no requestId is provided', async () => {
			let seen;
			runner.register('echo', async ({ requestId }) => { seen = requestId; });
			await runner.run('echo', { input: null });
			expect(seen).toBeNull();
		});

		it('persists explicit requestId on the row and exposes it via ctx.requestId', async () => {
			let seen;
			runner.register('echo', async ({ requestId }) => { seen = requestId; return 'ok'; });
			await runner.run('echo', { input: null, requestId: 'req-abc-123' });

			expect(seen).toBe('req-abc-123');
			const rows = [...client._getTaskRows().values()];
			expect(rows[0].request_id).toBe('req-abc-123');
		});

		it('extracts requestId from a passed platform.requestId', async () => {
			let seen;
			runner.register('echo', async ({ requestId }) => { seen = requestId; });
			await runner.run('echo', { input: null, platform: { requestId: 'req-from-platform' } });

			expect(seen).toBe('req-from-platform');
		});

		it('falls back to the runner-level platform, read when each task starts', async () => {
			let current = 'req-1';
			const r = createTaskRunner(client, {
				recoveryInterval: 0,
				cleanupInterval: 0,
				platform: { get requestId() { return current; } }
			});
			const seen = [];
			r.register('echo', async ({ requestId }) => { seen.push(requestId); });
			await r.run('echo', { input: null });
			current = 'req-2';
			await r.run('echo', { input: null });
			await r.run('echo', { input: null, platform: { requestId: 'per-call' } });
			expect(seen).toEqual(['req-1', 'req-2', 'per-call']);
			r.destroy();
		});

		it('explicit requestId wins over platform.requestId when both are given', async () => {
			let seen;
			runner.register('echo', async ({ requestId }) => { seen = requestId; });
			await runner.run('echo', {
				input: null,
				requestId: 'req-explicit',
				platform: { requestId: 'req-from-platform' }
			});
			expect(seen).toBe('req-explicit');
		});

		it('treats empty-string requestId as null', async () => {
			let seen;
			runner.register('echo', async ({ requestId }) => { seen = requestId; });
			await runner.run('echo', { input: null, requestId: '' });
			expect(seen).toBeNull();
		});

		it('persists request_id through retry attempts', async () => {
			let attempts = 0;
			let lastRequestId;
			runner.register('flaky', async ({ requestId }) => {
				attempts++;
				lastRequestId = requestId;
				if (attempts < 2) throw new Error('not yet');
				return 'ok';
			}, {
				retry: { maxAttempts: 3, backoff: () => 0 }
			});

			const result = await runner.run('flaky', { input: null, requestId: 'req-retry' });

			expect(result).toBe('ok');
			expect(attempts).toBe(2);
			expect(lastRequestId).toBe('req-retry');
		});

		it('persists explicit trace context and restores it for handlers and list DTOs', async () => {
			let seen;
			runner.register('traceable', async ({ input, traceContext }) => {
				seen = traceContext;
				return input;
			});
			await runner.run('traceable', {
				input: { traceparent: 'application-data' },
				traceContext: { traceparent: TRACE_A, tracestate: 'vendor=value' },
				platform: { traceContext: { traceparent: TRACE_B } }
			});

			expect(seen).toEqual({ traceparent: TRACE_A, tracestate: 'vendor=value' });
			const [row] = await runner.list({ name: 'traceable' });
			expect(row.traceContext).toEqual({ traceparent: TRACE_A, tracestate: 'vendor=value' });
			expect(row.input).toEqual({ traceparent: 'application-data' });
		});

		it('treats explicit null as an override of Platform trace context', async () => {
			let seen = 'unset';
			runner.register('trace-null', async ({ traceContext }) => { seen = traceContext; });
			await runner.run('trace-null', {
				input: null,
				traceContext: null,
				platform: { traceContext: { traceparent: TRACE_B } }
			});
			expect(seen).toBeNull();
			expect([...client._getTaskRows().values()][0].traceparent).toBeNull();
		});

		it('opts run() and enqueue() out of tracing on an explicit null, even under a provider', async () => {
			const spans = [];
			const active = { traceparent: TRACE_B };
			const platform = {
				traceContext: active,
				trace: {
					enabled: true,
					current: () => active,
					// Like the adapter's run(): a null parent falls back to the
					// active context, so an operation here would re-attach it.
					run(name, options, fn) {
						spans.push({ name, options });
						return fn();
					}
				}
			};
			let seen = 'unset';
			runner.register('trace-opt-out', async ({ traceContext }) => { seen = traceContext; });
			await runner.run('trace-opt-out', { input: null, traceContext: null, platform });
			const taskId = await runner.enqueue('trace-opt-out', { input: null, traceContext: null, platform });

			expect(spans).toEqual([]);
			expect(seen).toBeNull();
			for (const row of client._getTaskRows().values()) expect(row.traceparent).toBeNull();
			expect(typeof taskId).toBe('string');
		});

		it('starts structural producer and consumer spans around storage and execution', async () => {
			const spans = [];
			let current = null;
			const platform = {
				traceContext: { traceparent: TRACE_A },
				trace: {
					enabled: true,
					current: () => current,
					run(name, options, fn) {
						spans.push({ name, options });
						current = { traceparent: TRACE_B };
						try { return fn(); } finally { current = null; }
					}
				}
			};
			let seen;
			runner.register('trace-spans', async ({ traceContext }) => {
				seen = traceContext;
				return 'ok';
			});
			await runner.run('trace-spans', { input: null, platform });
			expect(seen).toEqual({ traceparent: TRACE_B });
			expect(spans.map((span) => span.name)).toEqual([
				'postgres.tasks.enqueue',
				'postgres.tasks.execute'
			]);
			expect(spans.map((span) => span.options.kind)).toEqual(['producer', 'consumer']);
		});
	});

	describe('idempotency integration', () => {
		it('returns the cached result on second run with the same key', async () => {
			const idempotency = createIdempotencyStore(client, { cleanupInterval: 0 });
			const r = createTaskRunner(client, {
				idempotency,
				recoveryInterval: 0,
				cleanupInterval: 0
			});

			let calls = 0;
			r.register('count', async () => {
				calls += 1;
				return calls;
			});

			const a = await r.run('count', { input: null, idempotencyKey: 'k' });
			const b = await r.run('count', { input: null, idempotencyKey: 'k' });
			expect(a).toBe(1);
			expect(b).toBe(1);
			expect(calls).toBe(1);

			r.destroy();
		});

		it('throws TaskInFlightError when the idempotency slot is pending', async () => {
			const fakeStore = {
				async acquire() { return { acquired: false, pending: true }; },
				async purge() {},
				async clear() {}
			};
			const r = createTaskRunner(client, {
				idempotency: fakeStore,
				recoveryInterval: 0,
				cleanupInterval: 0
			});
			r.register('echo', async () => 'ok');

			await expect(r.run('echo', { input: null, idempotencyKey: 'k' }))
				.rejects.toBeInstanceOf(TaskInFlightError);

			r.destroy();
		});

		it('skips the cache when idempotencyKey is omitted', async () => {
			const idempotency = createIdempotencyStore(client, { cleanupInterval: 0 });
			const r = createTaskRunner(client, {
				idempotency,
				recoveryInterval: 0,
				cleanupInterval: 0
			});

			let calls = 0;
			r.register('count', async () => {
				calls += 1;
				return calls;
			});

			await r.run('count', { input: null });
			await r.run('count', { input: null });
			expect(calls).toBe(2);

			r.destroy();
		});
	});

	describe('retry policy', () => {
		it.each([undefined, null])('counts a handler that rejects with %s as failed', async (reason) => {
			const seen = [];
			const r = createTaskRunner(client, {
				idempotency: createIdempotencyStore(client, { cleanupInterval: 0 }),
				recoveryInterval: 0,
				cleanupInterval: 0,
				onStateChange: ({ newStatus, error }) => { if (newStatus === 'failed') seen.push(['failed', error.message]); }
			});
			let runs = 0;
			r.register('convert', () => { runs++; return Promise.reject(reason); }, {
				retry: {
					maxAttempts: 2,
					on: (error) => { seen.push(['on', error.message]); return true; },
					backoff: (_attempt, error) => { seen.push(['backoff', error.message]); return 0; }
				}
			});
			const message = 'The handler of task "convert" rejected without a reason';
			try {
				await expect(r.run('convert', { idempotencyKey: 'file' })).rejects.toThrow(new Error(message));
				expect(seen).toEqual([['on', message], ['backoff', message], ['failed', message]]);
				await expect(r.run('convert', { idempotencyKey: 'file' })).rejects.toThrow(message);
				expect(runs).toBe(4);
			} finally { r.destroy(); }
		});

		it('commits a handler that resolves with undefined', async () => {
			runner.register('quiet', async () => {});
			expect(await runner.run('quiet', { input: null })).toBeUndefined();
		});

		it('retries up to maxAttempts when the handler throws', async () => {
			let attempts = 0;
			runner.register('flaky', async ({ attempt }) => {
				attempts = attempt;
				if (attempt < 3) throw new Error('try again');
				return 'finally';
			}, {
				retry: { maxAttempts: 3, backoff: () => 0 }
			});

			const result = await runner.run('flaky', { input: null });
			expect(result).toBe('finally');
			expect(attempts).toBe(3);
		});

		it('respects retry.on predicate to skip retries for non-matching errors', async () => {
			let calls = 0;
			runner.register('selective', async () => {
				calls += 1;
				const err = new Error('nope');
				err.code = 'permanent';
				throw err;
			}, {
				retry: {
					maxAttempts: 5,
					backoff: () => 0,
					on: (err) => err.code === 'transient'
				}
			});

			await expect(runner.run('selective', { input: null })).rejects.toThrow('nope');
			expect(calls).toBe(1);
		});

		it('passes the attempt number and error to backoff', async () => {
			const seen = [];
			runner.register('flaky', async ({ attempt }) => {
				if (attempt < 3) throw new Error('again');
				return 'done';
			}, {
				retry: {
					maxAttempts: 3,
					backoff: (attempt, err) => {
						seen.push({ attempt, msg: err.message });
						return 0;
					}
				}
			});

			await runner.run('flaky', { input: null });
			expect(seen).toEqual([
				{ attempt: 1, msg: 'again' },
				{ attempt: 2, msg: 'again' }
			]);
		});

		it('marks the row as failed once retries exhaust', async () => {
			runner.register('always', async () => {
				throw new Error('persistent');
			}, {
				retry: { maxAttempts: 2, backoff: () => 0 }
			});

			await expect(runner.run('always', { input: null })).rejects.toThrow('persistent');

			const rows = [...client._getTaskRows().values()];
			expect(rows[0].status).toBe('failed');
			expect(rows[0].attempts).toBe(2);
		});
	});

	describe('recovery', () => {
		it('reclaims rows whose fence_expires_at is in the past', async () => {
			const r = createTaskRunner(client, {
				fenceTtl: 1,
				recoveryInterval: 0,
				cleanupInterval: 0
			});

			let calls = 0;
			r.register('worker', async () => {
				calls += 1;
				return 'done';
			});

			// Plant a stuck row directly: status='running', fence_expires_at in the past
			const taskRows = client._getTaskRows();
			taskRows.set('stuck-1', {
				id: 'stuck-1',
				name: 'worker',
				input: null,
				idempotency_key: null,
				status: 'running',
				result: null,
				error: null,
				fence: 'old-fence',
				fence_expires_at: Date.now() - 10000,
				attempts: 1,
				created_at: Date.now() - 60000,
				updated_at: Date.now() - 60000
			});

			// Manually trigger one recovery sweep via the internal path: we
			// can drive it by creating a runner with a tiny interval and
			// waiting one tick.
			const r2 = createTaskRunner(client, {
				recoveryInterval: 30,
				cleanupInterval: 0
			});
			r2.register('worker', async () => {
				calls += 1;
				return 'done';
			});

			await new Promise((resolve) => setTimeout(resolve, 80));

			const row = client._getTaskRows().get('stuck-1');
			expect(row.status).toBe('committed');
			expect(row.attempts).toBeGreaterThan(1);
			expect(row.fence).not.toBe('old-fence');
			expect(calls).toBeGreaterThanOrEqual(1);

			r.destroy();
			r2.destroy();
		});

		it('does not reclaim rows whose fence_expires_at is in the future', async () => {
			const taskRows = client._getTaskRows();
			taskRows.set('fresh-1', {
				id: 'fresh-1',
				name: 'worker',
				input: null,
				idempotency_key: null,
				status: 'running',
				result: null,
				error: null,
				fence: 'fresh-fence',
				fence_expires_at: Date.now() + 60000,
				attempts: 1,
				created_at: Date.now(),
				updated_at: Date.now()
			});

			const r = createTaskRunner(client, {
				recoveryInterval: 30,
				cleanupInterval: 0
			});
			r.register('worker', async () => 'done');

			await new Promise((resolve) => setTimeout(resolve, 80));

			const row = client._getTaskRows().get('fresh-1');
			expect(row.status).toBe('running');
			expect(row.fence).toBe('fresh-fence');

			r.destroy();
		});
	});

	describe('cleanup', () => {
		it('deletes terminal rows older than rowTtl', async () => {
			const r = createTaskRunner(client, {
				rowTtl: 1,
				recoveryInterval: 0,
				cleanupInterval: 30
			});
			r.register('echo', async () => 'ok');

			await r.run('echo', { input: null });

			// Age the row past rowTtl
			for (const row of client._getTaskRows().values()) {
				row.updated_at = Date.now() - 5000;
			}

			await new Promise((resolve) => setTimeout(resolve, 80));

			expect(client._getTaskRows().size).toBe(0);

			r.destroy();
		});

		it('keeps fresh terminal rows', async () => {
			const r = createTaskRunner(client, {
				rowTtl: 7 * 24 * 3600,
				recoveryInterval: 0,
				cleanupInterval: 30
			});
			r.register('echo', async () => 'ok');

			await r.run('echo', { input: null });

			await new Promise((resolve) => setTimeout(resolve, 80));

			expect(client._getTaskRows().size).toBe(1);

			r.destroy();
		});
	});

	describe('error serialisation', () => {
		it('preserves error name, message, stack, and code', async () => {
			runner.register('boom', async () => {
				const err = new Error('something');
				err.code = 'E_FAIL';
				throw err;
			});

			await expect(runner.run('boom', { input: null })).rejects.toThrow('something');

			const row = [...client._getTaskRows().values()][0];
			expect(row.error.message).toBe('something');
			expect(row.error.code).toBe('E_FAIL');
			expect(typeof row.error.stack).toBe('string');
		});
	});

	describe('ready()', () => {
		it('resolves once construction completes', async () => {
			const r = createTaskRunner(client, { recoveryInterval: 0, cleanupInterval: 0 });
			await expect(r.ready()).resolves.toBeUndefined();
			r.destroy();
		});

		it('is idempotent (returns the same resolved promise)', async () => {
			const r = createTaskRunner(client, { recoveryInterval: 0, cleanupInterval: 0 });
			await r.ready();
			await r.ready();
			await r.ready();
			r.destroy();
		});

		it('validates the deployed schema when autoMigrate is false', async () => {
			await runner.ready();
			const r = createTaskRunner(client, { autoMigrate: false, recoveryInterval: 0, cleanupInterval: 0 });
			await expect(r.ready()).resolves.toBeUndefined();
			r.destroy();
		});
	});

	describe('list()', () => {
		beforeEach(() => {
			runner.register('alpha', async (ctx) => ctx.input);
			runner.register('beta', async (ctx) => ctx.input);
		});

		it('returns rows shaped for the public API', async () => {
			await runner.run('alpha', { input: { x: 1 } });
			const rows = await runner.list();
			expect(rows).toHaveLength(1);
			const row = rows[0];
			expect(row.name).toBe('alpha');
			expect(row.status).toBe('committed');
			expect(row.result).toEqual({ x: 1 });
			expect(row.attempts).toBe(1);
			expect(row.error).toBe(null);
			expect(row.createdAt).toBeInstanceOf(Date);
			expect(row.updatedAt).toBeInstanceOf(Date);
			expect(row.fenceExpiresAt).toBeInstanceOf(Date);
			expect('fence' in row).toBe(false); // internal UUID is not exposed
		});

		it('keeps stored diagnostic details available to an explicit operator list', async () => {
			runner.register('broken', async () => { throw Object.assign(new Error('job failed'), { code: 'E_JOB' }); });
			await expect(runner.run('broken', { input: null })).rejects.toThrow('job failed');
			const stored = [...client._getTaskRows().values()][0].error;
			stored.cause = { message: 'operator detail', stack: 'operator path' };
			const [visible] = await runner.list();
			expect(visible.error).toEqual({ name: 'Error', message: 'job failed', code: 'E_JOB' });
			const [operator] = await runner.list({ includeStack: true });
			expect(operator.error).toEqual(stored);
			expect(operator.error.stack).toEqual(expect.any(String));
			stored.code = { stack: 'nested operator path' };
			expect((await runner.list())[0].error).toEqual({ name: 'Error', message: 'job failed' });
			stored.code = true;
			expect((await runner.list())[0].error).toEqual({ name: 'Error', message: 'job failed' });
			expect((await runner.list({ includeStack: true }))[0].error.code).toBe(true);
			await expect(runner.list({ includeStack: 'false' })).rejects.toThrow(/includeStack/);
		});

		it('newest first by createdAt', async () => {
			await runner.run('alpha', { input: 1 });
			await new Promise((r) => setTimeout(r, 5));
			await runner.run('alpha', { input: 2 });
			const rows = await runner.list();
			expect(rows.map((r) => r.result)).toEqual([2, 1]);
		});

		it('filters by name', async () => {
			await runner.run('alpha', { input: 'a' });
			await runner.run('beta', { input: 'b' });
			const rows = await runner.list({ name: 'alpha' });
			expect(rows.map((r) => r.name)).toEqual(['alpha']);
		});

		it('filters by status', async () => {
			runner.register('boom', async () => { throw new Error('x'); });
			await runner.run('alpha', { input: 1 });
			await runner.run('boom', { input: null }).catch(() => {});
			const ok = await runner.list({ status: 'committed' });
			const bad = await runner.list({ status: 'failed' });
			expect(ok.every((r) => r.status === 'committed')).toBe(true);
			expect(bad.every((r) => r.status === 'failed')).toBe(true);
		});

		it('honors limit and offset', async () => {
			for (let i = 0; i < 5; i++) {
				await runner.run('alpha', { input: i });
			}
			const page1 = await runner.list({ limit: 2 });
			const page2 = await runner.list({ limit: 2, offset: 2 });
			expect(page1).toHaveLength(2);
			expect(page2).toHaveLength(2);
			expect(page1[0].id).not.toBe(page2[0].id);
		});

		it('rejects invalid filters', async () => {
			await expect(runner.list({ name: '' })).rejects.toThrow(/name/);
			await expect(runner.list({ status: 'bogus' })).rejects.toThrow(/status/);
			await expect(runner.list({ limit: 0 })).rejects.toThrow(/limit/);
			await expect(runner.list({ limit: 5000 })).rejects.toThrow(/limit/);
			await expect(runner.list({ offset: -1 })).rejects.toThrow(/offset/);
		});
	});

	describe('counts()', () => {
		beforeEach(() => {
			runner.register('alpha', async (ctx) => ctx.input);
			runner.register('boom', async () => { throw new Error('x'); });
		});

		it('returns the full bucket set including zeros', async () => {
			await runner.run('alpha', { input: 1 });
			const c = await runner.counts();
			expect(c).toEqual({
				pending: 0,
				running: 0,
				committed: 1,
				failed: 0,
				total: 1
			});
		});

		it('aggregates across statuses', async () => {
			await runner.run('alpha', { input: 1 });
			await runner.run('alpha', { input: 2 });
			await runner.run('boom').catch(() => {});
			const c = await runner.counts();
			expect(c.committed).toBe(2);
			expect(c.failed).toBe(1);
			expect(c.total).toBe(3);
		});

		it('filters by name', async () => {
			await runner.run('alpha', { input: 1 });
			await runner.run('boom').catch(() => {});
			const c = await runner.counts({ name: 'alpha' });
			expect(c.committed).toBe(1);
			expect(c.failed).toBe(0);
			expect(c.total).toBe(1);
		});
	});

	describe('takeover()', () => {
		it('returns false if the row is not running', async () => {
			runner.register('alpha', async (ctx) => ctx.input);
			await runner.run('alpha', { input: 1 });
			const taskId = [...client._getTaskRows().keys()][0];
			expect(await runner.takeover(taskId)).toBe(false); // already committed
		});

		it('returns false for an unknown taskId', async () => {
			expect(await runner.takeover('does-not-exist')).toBe(false);
		});

		it.each(['without', 'with'])('takes the row from the running attempt %s an external provider', async (mode) => {
			const provider = mode === 'with' ? {
				acquire: async () => true,
				heartbeat: async () => true,
				release: vi.fn(async () => {})
			} : undefined;
			const r = createTaskRunner(client, {
				recoveryInterval: 0, cleanupInterval: 0, dispatchInterval: 0,
				awaitTimeout: 50, awaitPollInterval: 5, fence: provider
			});
			const entered = Promise.withResolvers();
			const finish = Promise.withResolvers();
			r.register('slow', async ({ fence }) => {
				entered.resolve(fence);
				return finish.promise;
			});
			const outcome = r.run('slow').catch(error => error);
			const oldFence = await entered.promise;
			const [taskId] = client._getTaskRows().keys();
			expect(await r.takeover(taskId)).toBe(true);
			const row = client._getTaskRows().get(taskId);
			expect(row.fence_expires_at).toBeLessThan(Date.now());
			expect(row.fence).not.toBe(oldFence);
			if (provider) expect(provider.release.mock.calls).toEqual([[taskId, oldFence]]);

			finish.resolve('stale');
			expect(await outcome).toBeInstanceOf(TaskFenceLostError);
			expect(row.status).toBe('running');
			r.destroy();
		});

		it.each([undefined, { maxAttempts: 3, backoff: () => 0 }])('does not fail the row when the handler throws its abort reason, retry %j', async (retry) => {
			const options = {
				cleanupInterval: 0, dispatchInterval: 0, heartbeatInterval: 10, awaitPollInterval: 5,
				fence: createRedisFence(mockRedisClient())
			};
			const r = createTaskRunner(client, { ...options, recoveryInterval: 0 });
			const entered = Promise.withResolvers();
			r.register('slow', ({ signal }) => new Promise((_, reject) => {
				signal.addEventListener('abort', () => reject(signal.reason));
				entered.resolve();
			}), { retry });
			const outcome = r.run('slow');
			await entered.promise;
			const [taskId] = client._getTaskRows().keys();
			// The old attempt notices the loss well before this runner sweeps.
			const other = createTaskRunner(client, { ...options, recoveryInterval: 200 });
			const attempts = [];
			other.register('slow', async ({ attempt }) => { attempts.push(attempt); return 'successor'; });
			expect(await other.takeover(taskId)).toBe(true);
			expect(await outcome).toBe('successor');
			expect(attempts).toEqual([2]);
			expect(client._getTaskRows().get(taskId)).toMatchObject({ status: 'committed', result: 'successor' });
			r.destroy();
			other.destroy();
		});

		it('rejects empty taskId', async () => {
			await expect(runner.takeover('')).rejects.toThrow(/taskId/);
		});
	});

	describe('onStateChange', () => {
		it('fires for every state-machine transition on a successful run', async () => {
			const events = [];
			const r = createTaskRunner(client, {
				recoveryInterval: 0,
				cleanupInterval: 0,
				onStateChange: (e) => events.push(e)
			});
			r.register('alpha', async (ctx) => ({ ok: ctx.input }));

			await r.run('alpha', { input: 'hi' });

			// Expect: null -> running, then running -> committed.
			expect(events).toHaveLength(2);
			expect(events[0]).toMatchObject({ oldStatus: null, newStatus: 'running', name: 'alpha', attempt: 1 });
			expect(events[1]).toMatchObject({ oldStatus: 'running', newStatus: 'committed', name: 'alpha', attempt: 1 });
			expect(events[1].result).toEqual({ ok: 'hi' });
			expect(events[0].taskId).toBe(events[1].taskId);

			r.destroy();
		});

		it('fires for failed transitions with the safe error summary by default', async () => {
			const events = [];
			const r = createTaskRunner(client, {
				recoveryInterval: 0,
				cleanupInterval: 0,
				serializeErrorCause: true,
				onStateChange: (e) => events.push(e)
			});
			r.register('boom', async () => {
				const err = Object.assign(new Error('nope'), { code: 'E_BOOM', cause: { secret: 'dsn' } });
				throw err;
			});
			r.register('bool-code', async () => {
				throw Object.assign(new Error('bad code'), { code: true });
			});
			r.register('num-code', async () => {
				throw Object.assign(new Error('numeric code'), { code: 409 });
			});
			r.register('nonfinite-code', async () => {
				throw Object.assign(new Error('inf code'), { code: Infinity });
			});
			r.register('nan-code', async () => {
				throw Object.assign(new Error('nan code'), { code: Number.NaN });
			});
			r.register('bad-result', async () => ({
				toJSON() { throw new Error('inner toJSON'); }
			}));

			await r.run('boom').catch(() => {});
			await r.run('bool-code').catch(() => {});
			await r.run('num-code').catch(() => {});
			await r.run('nonfinite-code').catch(() => {});
			await r.run('nan-code').catch(() => {});
			await r.run('bad-result').catch(() => {});

			const failedBoom = events.find((e) => e.name === 'boom' && e.newStatus === 'failed');
			expect(failedBoom.error).toEqual({ message: 'nope', name: 'Error', code: 'E_BOOM' });
			expect('stack' in failedBoom.error).toBe(false);
			expect('cause' in failedBoom.error).toBe(false);

			const failedBool = events.find((e) => e.name === 'bool-code' && e.newStatus === 'failed');
			expect(failedBool.error).toEqual({ message: 'bad code', name: 'Error' });
			expect('code' in failedBool.error).toBe(false);

			const failedNum = events.find((e) => e.name === 'num-code' && e.newStatus === 'failed');
			expect(failedNum.error).toEqual({ message: 'numeric code', name: 'Error', code: 409 });

			const failedInf = events.find((e) => e.name === 'nonfinite-code' && e.newStatus === 'failed');
			expect(failedInf.error).toEqual({ message: 'inf code', name: 'Error' });
			expect('code' in failedInf.error).toBe(false);

			const failedNan = events.find((e) => e.name === 'nan-code' && e.newStatus === 'failed');
			expect(failedNan.error).toEqual({ message: 'nan code', name: 'Error' });
			expect('code' in failedNan.error).toBe(false);

			const failedResult = events.find((e) => e.name === 'bad-result' && e.newStatus === 'failed');
			expect(failedResult.error.name).toBe('Error');
			expect(failedResult.error.message).toMatch(/not JSON-serialisable/);
			expect('stack' in failedResult.error).toBe(false);
			expect('cause' in failedResult.error).toBe(false);

			r.destroy();
		});

		it('includes stack and saved cause on onStateChange when includeStack is true', async () => {
			const events = [];
			const r = createTaskRunner(client, {
				recoveryInterval: 0,
				cleanupInterval: 0,
				includeStack: true,
				serializeErrorCause: true,
				onStateChange: (e) => events.push(e)
			});
			r.register('boom', async () => {
				throw Object.assign(new Error('nope'), { code: 'E_BOOM', cause: { detail: 'why' } });
			});
			r.register('bad-result', async () => ({
				toJSON() { throw new Error('inner toJSON'); }
			}));

			await r.run('boom').catch(() => {});
			await r.run('bad-result').catch(() => {});

			const failed = events.find((e) => e.name === 'boom' && e.newStatus === 'failed');
			expect(failed.error).toMatchObject({ message: 'nope', name: 'Error', code: 'E_BOOM', cause: { detail: 'why' } });
			expect(typeof failed.error.stack).toBe('string');

			const failedResult = events.find((e) => e.name === 'bad-result' && e.newStatus === 'failed');
			expect(typeof failedResult.error.stack).toBe('string');
			expect(failedResult.error.cause).toMatchObject({ message: 'inner toJSON', name: 'Error' });

			// Runner includeStack does not change list()'s default safe view.
			const [listed] = await r.list({ name: 'boom' });
			expect(listed.error).toEqual({ message: 'nope', name: 'Error', code: 'E_BOOM' });

			r.destroy();
		});

		it('encodes terminal errors once so stateful getters stay identical between row and onStateChange', async () => {
			const events = [];
			const r = createTaskRunner(client, {
				recoveryInterval: 0,
				cleanupInterval: 0,
				maxPayloadBytes: 256,
				onStateChange: (e) => events.push(e)
			});
			let reads = 0;
			r.register('stateful', async () => {
				const err = new Error('boom');
				Object.defineProperty(err, 'code', {
					enumerable: true,
					get() { return `READ_${++reads}`; }
				});
				throw err;
			});
			let oversizedReads = 0;
			r.register('oversized-stateful', async () => {
				const err = new Error('x'.repeat(120));
				Object.defineProperty(err, 'code', {
					enumerable: true,
					get() { return `BIG_${++oversizedReads}`; }
				});
				throw err;
			});

			await r.run('stateful').catch(() => {});
			await r.run('oversized-stateful').catch(() => {});

			expect(reads).toBe(1);
			expect(oversizedReads).toBe(1);
			const [row] = await r.list({ name: 'stateful' });
			const ev = events.find((e) => e.name === 'stateful' && e.newStatus === 'failed');
			expect(ev.error).toEqual(row.error);
			expect(ev.error.code).toBe('READ_1');

			const [bigRow] = await r.list({ name: 'oversized-stateful' });
			const bigEv = events.find((e) => e.name === 'oversized-stateful' && e.newStatus === 'failed');
			expect(bigEv.error).toEqual(bigRow.error);
			expect(bigEv.error.truncated).toBe(true);

			r.destroy();
		});

		it('rejects non-boolean includeStack on createTaskRunner', () => {
			expect(() => createTaskRunner(client, {
				recoveryInterval: 0,
				cleanupInterval: 0,
				includeStack: 'true'
			})).toThrow(/includeStack/);
		});

		it('fires for pending->running on dispatch claim', async () => {
			const events = [];
			const r = createTaskRunner(client, {
				recoveryInterval: 0,
				dispatchInterval: 0, // don't auto-tick
				cleanupInterval: 0,
				onStateChange: (e) => events.push(e)
			});
			r.register('alpha', async (ctx) => ctx.input);

			const taskId = await r.enqueue('alpha', { input: 1 });
			expect(events.find((e) => e.taskId === taskId && e.oldStatus === null && e.newStatus === 'pending')).toBeDefined();
			events.length = 0;

			// Manually trigger a dispatch tick (the runner's claim path is
			// public via the timer; here we use the mock's internal state to
			// confirm the call wires through). The simplest way is to call
			// run() on a different instance pointing at the same store, but
			// for this unit test we exercise the public path: enqueue + a
			// short dispatchInterval.
			const r2 = createTaskRunner(client, {
				recoveryInterval: 0,
				dispatchInterval: 5,
				cleanupInterval: 0,
				onStateChange: (e) => events.push(e)
			});
			r2.register('alpha', async (ctx) => ctx.input);

			// Wait for dispatch to claim the row.
			await new Promise((res) => setTimeout(res, 50));

			const transition = events.find((e) => e.taskId === taskId && e.oldStatus === 'pending' && e.newStatus === 'running');
			expect(transition).toBeDefined();
			expect(transition.attempt).toBeGreaterThanOrEqual(1);

			r.destroy();
			r2.destroy();
		});

		it('listener errors are caught and do not break the state machine', async () => {
			const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
			const r = createTaskRunner(client, {
				recoveryInterval: 0,
				cleanupInterval: 0,
				onStateChange: () => { throw new Error('listener exploded'); }
			});
			r.register('alpha', async (ctx) => ctx.input);

			// Run completes successfully despite the listener throwing on
			// every transition.
			await expect(r.run('alpha', { input: 42 })).resolves.toBe(42);
			expect(warn).toHaveBeenCalled();

			r.destroy();
			warn.mockRestore();
		});

		it('async listener rejections are isolated', async () => {
			const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
			const r = createTaskRunner(client, {
				recoveryInterval: 0,
				cleanupInterval: 0,
				onStateChange: async () => { throw new Error('async listener exploded'); }
			});
			r.register('alpha', async (ctx) => ctx.input);

			await expect(r.run('alpha', { input: 1 })).resolves.toBe(1);
			// Allow microtasks to drain so the rejection is observed.
			await new Promise((res) => setTimeout(res, 5));
			expect(warn).toHaveBeenCalled();

			r.destroy();
			warn.mockRestore();
		});

		it('rejects non-function onStateChange', () => {
			expect(() => createTaskRunner(client, {
				recoveryInterval: 0,
				cleanupInterval: 0,
				onStateChange: 'not a function'
			})).toThrow(/onStateChange/);
		});
	});
});

describe('postgres tasks recovery', () => {
	afterEach(() => {
		resetRuntimeEnv();
	});

	it('runs a recovered attempt under the trace context persisted with the task', async () => {
		const ticks = new Map();
		setRuntimeEnv({ timers: {
			setInterval: (cb, ms) => { ticks.set(ms, cb); return { unref() {} }; },
			clearInterval: () => {}
		} });
		const client = mockPgClient();
		const runner = createTaskRunner(client, { recoveryInterval: 1000, dispatchInterval: 0, cleanupInterval: 0 });
		let seen;
		runner.register('worker', async ({ traceContext }) => { seen = traceContext; return 'done'; });
		client._getTaskRows().set('stuck-traced', {
			id: 'stuck-traced',
			name: 'worker',
			input: null,
			idempotency_key: null,
			status: 'running',
			result: null,
			error: null,
			fence: 'old-fence',
			fence_expires_at: Date.now() - 10000,
			attempts: 1,
			created_at: Date.now() - 60000,
			updated_at: Date.now() - 60000,
			traceparent: TRACE_A,
			tracestate: 'vendor=value'
		});
		try {
			await ticks.get(1000)();
			await vi.waitFor(() => expect(client._getTaskRows().get('stuck-traced').status).toBe('committed'));
			expect(seen).toEqual({ traceparent: TRACE_A, tracestate: 'vendor=value' });
		} finally {
			runner.destroy();
		}
	});

	it('clears ambient trace context during sweeps and propagates carried traceContext via defaultTracePlatform', async () => {
		const ticks = new Map();
		setRuntimeEnv({ timers: {
			setInterval: (cb, ms) => { ticks.set(ms, cb); return { unref() {} }; },
			clearInterval: () => {}
		} });
		const client = mockPgClient();
		const als = new AsyncLocalStorage();
		const runs = [];
		const withContextCalls = [];
		const platform = {
			trace: {
				enabled: true,
				current: () => als.getStore() ?? null,
				withContext: (ctx, fn) => {
					withContextCalls.push(ctx);
					return als.run(ctx, fn);
				},
				run: (name, meta, fn) => {
					runs.push({ name, kind: meta.kind, parent: meta.parent, ambientBefore: als.getStore() ?? null });
					const active = meta.parent ? { traceparent: meta.parent.traceparent, tracestate: meta.parent.tracestate } : null;
					return als.run(active, fn);
				}
			}
		};
		const runner = createTaskRunner(client, {
			platform,
			dispatchInterval: 1000,
			recoveryInterval: 2000,
			cleanupInterval: 0
		});
		const seen = [];
		runner.register('worker', async ({ input, traceContext }) => {
			seen.push({ input, traceContext, store: als.getStore() ?? null });
			return 'ok';
		});
		try {
			const pendingTracedId = await runner.enqueue('worker', {
				input: 'dispatched-traced',
				traceContext: { traceparent: TRACE_A, tracestate: 'k=dispatch' }
			});
			const pendingUntracedId = await runner.enqueue('worker', {
				input: 'dispatched-untraced',
				traceContext: null
			});
			client._getTaskRows().set('stuck-traced-platform', {
				id: 'stuck-traced-platform',
				name: 'worker',
				input: 'recovered',
				idempotency_key: null,
				status: 'running',
				result: null,
				error: null,
				fence: 'old-fence',
				fence_expires_at: Date.now() - 10000,
				attempts: 1,
				created_at: Date.now() - 60000,
				updated_at: Date.now() - 60000,
				traceparent: TRACE_A,
				tracestate: 'k=recovery'
			});

			runs.length = 0;
			withContextCalls.length = 0;
			await als.run({ traceparent: TRACE_B }, () => ticks.get(1000)());
			await vi.waitFor(() => {
				expect(client._getTaskRows().get(pendingTracedId).status).toBe('committed');
				expect(client._getTaskRows().get(pendingUntracedId).status).toBe('committed');
			});

			await als.run({ traceparent: TRACE_B }, () => ticks.get(2000)());
			await vi.waitFor(() => expect(client._getTaskRows().get('stuck-traced-platform').status).toBe('committed'));

			// Both sweeps cleared ambient TRACE_B before querying Postgres and running tasks.
			expect(withContextCalls).toContain(null);
			expect(runs).toEqual([
				{
					name: 'postgres.tasks.execute',
					kind: 'consumer',
					parent: { traceparent: TRACE_A, tracestate: 'k=dispatch' },
					ambientBefore: null
				},
				{
					name: 'postgres.tasks.execute',
					kind: 'consumer',
					parent: null,
					ambientBefore: null
				},
				{
					name: 'postgres.tasks.execute',
					kind: 'consumer',
					parent: { traceparent: TRACE_A, tracestate: 'k=recovery' },
					ambientBefore: null
				}
			]);
			expect(seen).toEqual([
				{ input: 'dispatched-traced', traceContext: { traceparent: TRACE_A, tracestate: 'k=dispatch' }, store: { traceparent: TRACE_A, tracestate: 'k=dispatch' } },
				{ input: 'dispatched-untraced', traceContext: null, store: null },
				{ input: 'recovered', traceContext: { traceparent: TRACE_A, tracestate: 'k=recovery' }, store: { traceparent: TRACE_A, tracestate: 'k=recovery' } }
			]);
		} finally {
			runner.destroy();
		}
	});
});

describe('postgres tasks mapTask metrics and error sanitization', () => {
	it('maps task metric labels via opt-in mapTask and preserves identity by default', async () => {
		const { createMetrics } = await import('../../src/prometheus/index.js');
		const client = mockPgClient();
		const defaultMetrics = createMetrics();
		const defaultRunner = createTaskRunner(client, {
			metrics: defaultMetrics,
			recoveryInterval: 0,
			dispatchInterval: 0,
			cleanupInterval: 0
		});
		try {
			await defaultRunner.enqueue('producer-only', { input: { a: 1 } });
			expect(defaultMetrics.serialize()).toMatch(/tasks_enqueued_total\{name="producer-only"\} 1/);
		} finally {
			defaultRunner.destroy();
		}

		const mappedMetrics = createMetrics();
		const mappedRunner = createTaskRunner(client, {
			metrics: mappedMetrics,
			recoveryInterval: 0,
			dispatchInterval: 0,
			cleanupInterval: 0,
			mapTask: (name) => {
				if (name === 'throw-mapper') throw new Error('bad mapper');
				if (name === 'empty-mapper') return '';
				return name.startsWith('dyn_') ? 'dyn' : name;
			}
		});
		try {
			mappedRunner.register('dyn_alpha', async () => 'ok');
			mappedRunner.register('throw-mapper', async () => 'ok');
			mappedRunner.register('empty-mapper', async () => 'ok');

			await mappedRunner.run('dyn_alpha');
			await mappedRunner.enqueue('dyn_unregistered');
			await mappedRunner.run('throw-mapper');
			await mappedRunner.run('empty-mapper');

			const out = mappedMetrics.serialize();
			expect(out).toMatch(/tasks_started_total\{name="dyn"\} 1/);
			expect(out).toMatch(/tasks_committed_total\{name="dyn"\} 1/);
			expect(out).toMatch(/tasks_enqueued_total\{name="dyn"\} 1/);
			expect(out).toMatch(/tasks_started_total\{name="other"\} 2/);
			expect(out).toMatch(/tasks_committed_total\{name="other"\} 2/);
			expect(out).not.toContain('dyn_alpha');
			expect(out).not.toContain('dyn_unregistered');
		} finally {
			mappedRunner.destroy();
		}
	});

	it('sanitizes credentials and bounds persisted task error fields while preserving includeStack and serializeErrorCause', async () => {
		const client = mockPgClient();
		const r = createTaskRunner(client, {
			recoveryInterval: 0,
			dispatchInterval: 0,
			cleanupInterval: 0,
			includeStack: true,
			serializeErrorCause: true
		});
		const jwt = 'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.signaturetoken123456';
		try {
			r.register('leaky', async () => {
				const cause = new Error('upstream postgres://svc:supersecret@db.internal:5432/app Authorization: Bearer tok_secret_999');
				cause.stack = 'Error: Bearer tok_stack_secret\n    at inner (app.js:1:1)';
				const err = new Error('failed redis://user:pw123@cache.internal:6379 token=' + jwt, { cause });
				err.stack = 'Error: ' + err.message + '\n    at outer (app.js:2:2)';
				throw err;
			});
			r.register('oversized', async () => {
				const err = new Error('m'.repeat(5000));
				err.name = 'N'.repeat(500);
				err.code = 'C'.repeat(500);
				err.stack = 'S'.repeat(20000);
				// Cyclic cause chain must terminate cleanly without blowing stack.
				err.cause = err;
				throw err;
			});

			await r.run('leaky').catch(() => {});
			await r.run('oversized').catch(() => {});

			const [leakyRow] = await r.list({ name: 'leaky', includeStack: true });
			const serialized = JSON.stringify(leakyRow.error);
			expect(serialized).not.toContain('pw123');
			expect(serialized).not.toContain('supersecret');
			expect(serialized).not.toContain('tok_secret_999');
			expect(serialized).not.toContain('tok_stack_secret');
			expect(serialized).not.toContain('signaturetoken123456');
			expect(leakyRow.error.message).toContain('redis://user:***@cache.internal:6379');
			expect(leakyRow.error.message).toContain('token=***');
			expect(leakyRow.error.cause.message).toContain('postgres://svc:***@db.internal:5432/app');
			expect(leakyRow.error.cause.message).toContain('Authorization: Bearer ***');

			// Default list() view still hides stack and cause.
			const [leakySummary] = await r.list({ name: 'leaky' });
			expect('stack' in leakySummary.error).toBe(false);
			expect('cause' in leakySummary.error).toBe(false);
			expect(leakySummary.error.message).not.toContain('pw123');

			const [oversizedRow] = await r.list({ name: 'oversized', includeStack: true });
			expect(oversizedRow.error.name.length).toBeLessThanOrEqual(256);
			expect(oversizedRow.error.message.length).toBeLessThanOrEqual(2048);
			expect(oversizedRow.error.code.length).toBeLessThanOrEqual(256);
			expect(oversizedRow.error.stack.length).toBeLessThanOrEqual(8192);
			expect(oversizedRow.error.cause).toBeDefined();

			// Non-Error object causes must also be recursively sanitized and bounded.
			r.register('obj-cause', async () => {
				const big = {};
				for (let i = 0; i < 100; i++) big['k' + i] = 'v'.repeat(3000);
				const err = new Error('upstream failed');
				err.cause = {
					dsn: 'postgres://svc:objsecret@db.internal:5432/app',
					headers: { authorization: 'Bearer tok_obj_secret_42' },
					nested: big
				};
				throw err;
			});
			await r.run('obj-cause').catch(() => {});
			const [objRow] = await r.list({ name: 'obj-cause', includeStack: true });
			const objJson = JSON.stringify(objRow.error);
			expect(objJson).not.toContain('objsecret');
			expect(objJson).not.toContain('tok_obj_secret_42');
			expect(objRow.error.cause.dsn).toContain('postgres://svc:***@db.internal:5432/app');
			expect(objRow.error.cause.headers.authorization).toContain('Bearer ***');
			expect(Object.keys(objRow.error.cause.nested).length).toBeLessThanOrEqual(64);
			expect(objRow.error.cause.nested.k0.length).toBeLessThanOrEqual(2048);
			expect(objRow.error.truncated).toBe(true);

			// Sensitive object keys and self-generating toJSON() chains are also bounded.
			r.register('hostile-cause', async () => {
				const err = new Error('hostile cause');
				const chain = { toJSON() { return { toJSON: this.toJSON }; } };
				err.cause = {
					'postgres://svc:keysecret@db.internal:5432/app': 'timeout',
					chain
				};
				throw err;
			});
			await r.run('hostile-cause').catch(() => {});
			const [hostileRow] = await r.list({ name: 'hostile-cause', includeStack: true });
			const hostileJson = JSON.stringify(hostileRow.error);
			expect(hostileJson).not.toContain('keysecret');
			expect(hostileRow.error.cause['postgres://svc:***@db.internal:5432/app']).toBe('timeout');
			expect(hostileRow.error.cause.chain).toBe('[Truncated]');
		} finally {
			r.destroy();
		}
	});
});

describe('postgres tasks sweep failure report', () => {
	/** @type {Map<number, () => Promise<void>>} interval callbacks by period */
	let ticks;
	beforeEach(() => {
		ticks = new Map();
		setRuntimeEnv({ rng: { float: () => 1 }, timers: {
			set: (cb, ms) => { ticks.set(ms, cb); return { unref() {} }; },
			clear: () => {},
			setInterval: (cb, ms) => { ticks.set(ms, cb); return { unref() {} }; },
			clearInterval: () => {}
		} });
	});
	afterEach(() => {
		resetRuntimeEnv();
		vi.restoreAllMocks();
	});

	it.each([
		['dispatch', 1000, 'sync'], ['dispatch', 1000, 'async'],
		['recovery', 2000, 'sync'], ['recovery', 2000, 'async']
	])('contains %s trace provider failures at %d ms (%s)', async (sweep, interval, mode) => {
		const client = mockPgClient();
		const error = new Error('timer provider exploded');
		let calls = 0;
		const platform = { trace: {
			enabled: true,
			current: () => null,
			withContext: (_context, fn) => {
				if (calls++ === 0) {
					if (mode === 'sync') throw error;
					return Promise.reject(error);
				}
				return fn();
			},
			run: (_name, _meta, fn) => fn()
		} };
		const runner = createTaskRunner(client, { platform, dispatchInterval: 1000, recoveryInterval: 2000, cleanupInterval: 0 });
		runner.register('local', async () => 'done');
		vi.spyOn(console, 'error').mockImplementation(() => {});
		try {
			await runner.ready();
			const id = await runner.enqueue('local', { traceContext: null });
			if (sweep === 'recovery') Object.assign(client._getTaskRows().get(id), {
				status: 'running', fence: 'expired', fence_expires_at: Date.now() - 1000, attempts: 1
			});
			await expect(ticks.get(interval)()).resolves.toBeUndefined();
			expect(client._getTaskRows().get(id).status).not.toBe('committed');
			expect(runner.sweepFailures()[sweep]).toBeDefined();
			await ticks.get(interval)();
			await vi.waitFor(() => expect(client._getTaskRows().get(id).status).toBe('committed'));
			expect(calls).toBeGreaterThanOrEqual(2);
		} finally { runner.destroy(); }
	});

	it.each([
		['dispatch', 1000, 'query'], ['recovery', 2000, 'query'], ['cleanup', 3000, 'connect']
	])('keeps late %s sweep results from settling a newer breaker probe', async (sweep, interval, method) => {
		const client = mockPgClient();
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10, probeTimeout: 20 });
		const runner = createTaskRunner(client, { breaker, dispatchInterval: 1000, recoveryInterval: 2000, cleanupInterval: 3000 });
		runner.register('local', async () => null);
		vi.spyOn(console, 'error').mockImplementation(() => {});
		try {
			await runner.ready();
			const original = client[method].bind(client);
			const operation = vi.spyOn(client, method);
			for (const fail of [false, true]) {
				const started = Promise.withResolvers(), held = Promise.withResolvers(), reply = Promise.withResolvers();
				operation.mockImplementationOnce(async (...args) => {
					started.resolve();
					await held.promise;
					return original(...args);
				});
				const tick = ticks.get(interval)();
				await started.promise;
				breaker.failure();
				ticks.get(10)();
				const probe = withBreaker(breaker, () => reply.promise);
				if (fail) held.reject(new Error('late failure'));
				else held.resolve();
				await tick;
				expect(breaker.state).toBe('probing');
				if (fail) {
					expect(runner.sweepFailures()[sweep]).toBeDefined();
					reply.resolve(42);
					await expect(probe).resolves.toBe(42);
					expect(breaker.state).toBe('healthy');
				} else {
					reply.reject(new Error('still down'));
					await expect(probe).rejects.toThrow('still down');
					expect(breaker.state).toBe('broken');
					breaker.reset();
				}
			}
		} finally { runner.destroy(); breaker.destroy(); }
	});

	it('returns dispatch claims instead of starting handlers under another probe window', async () => {
		const client = mockPgClient();
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10, probeConcurrency: 2 });
		const runner = createTaskRunner(client, { breaker, dispatchInterval: 1000, recoveryInterval: 0, cleanupInterval: 0 });
		const handler = vi.fn(), reply = Promise.withResolvers();
		runner.register('local', handler);
		try {
			const id = await runner.enqueue('local');
			const query = client.query.bind(client);
			let probe;
			vi.spyOn(client, 'query').mockImplementation(async (...args) => {
				const result = await query(...args);
				if (args[0]?.name === 'tasks_claim_reg_svti_tasks') {
					breaker.failure();
					ticks.get(10)();
					probe = withBreaker(breaker, () => reply.promise);
				}
				return result;
			});
			await ticks.get(1000)();
			expect(breaker.state).toBe('probing');
			expect(handler).not.toHaveBeenCalled();
			expect(client._getTaskRows().get(id)).toMatchObject({ status: 'pending', attempts: 0 });
			reply.resolve(42);
			await expect(probe).resolves.toBe(42);
			expect(breaker.state).toBe('healthy');
		} finally { reply.resolve(); runner.destroy(); breaker.destroy(); }
	});

	describe('with a half-open breaker', () => {
		let client, breaker, runner, query, error;
		beforeEach(() => {
			client = mockPgClient();
			breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10 });
			runner = createTaskRunner(client, { breaker, dispatchInterval: 1000, recoveryInterval: 2000, cleanupInterval: 3000 });
			query = vi.spyOn(client, 'query');
			error = vi.spyOn(console, 'error').mockImplementation(() => {});
		});
		afterEach(() => { runner.destroy(); breaker.destroy(); });
		function halfOpen() {
			breaker.failure(new Error('down'));
			ticks.get(10)();
			expect(breaker.state).toBe('probing');
		}
		function probeIsFree() {
			expect(breaker.state).toBe('probing');
			breaker.guard()();
		}

		it.each([['dispatch', 1000], ['recovery', 2000]])('lets a %s sweep close it and start the rows it claimed', async (sweep, interval) => {
			const handler = vi.fn(async () => 'done');
			runner.register('job', handler);
			const row = client._getTaskRows().get(await runner.enqueue('job'));
			if (sweep === 'recovery') Object.assign(row, { status: 'running', attempts: 1, fence_expires_at: 0 });
			query.mockRejectedValueOnce(new Error('down'));
			await ticks.get(interval)();
			expect(breaker.state).toBe('broken');

			// No statement and no second report while the circuit is open.
			query.mockClear();
			for (const ms of [1000, 2000, 3000]) await ticks.get(ms)();
			expect(query).not.toHaveBeenCalled();
			expect(error).toHaveBeenCalledTimes(1);

			ticks.get(10)();
			query.mockRejectedValueOnce(new Error('still down'));
			await ticks.get(interval)();
			expect(breaker.state).toBe('broken');

			ticks.get(10)();
			await ticks.get(interval)();
			expect(breaker.state).toBe('healthy');
			expect(handler).toHaveBeenCalledTimes(1);
			await vi.waitFor(() => expect(row.status).toBe('committed'));
			expect(runner.sweepFailures()).toEqual({});
		});

		it('leaves the probe of one sweep alone in the other', async () => {
			const reply = Promise.withResolvers();
			runner.register('job', async () => {});
			await runner.ready();
			halfOpen();
			query.mockClear();
			query.mockImplementationOnce(() => reply.promise);
			const dispatch = ticks.get(1000)();
			await vi.waitFor(() => expect(query).toHaveBeenCalledTimes(1));
			await ticks.get(2000)();
			expect(query).toHaveBeenCalledTimes(1);
			expect(breaker.state).toBe('probing');
			reply.resolve({ rows: [], rowCount: 0 });
			await dispatch;
			expect(breaker.state).toBe('healthy');
			expect(error).not.toHaveBeenCalled();
		});

		it.each(['reply', 'error'])('returns the probe when destroy() comes before the %s of the claim', async (kind) => {
			const reply = Promise.withResolvers();
			runner.register('job', async () => {});
			await runner.ready();
			halfOpen();
			query.mockClear();
			query.mockImplementationOnce(() => reply.promise);
			const dispatch = ticks.get(1000)();
			await vi.waitFor(() => expect(query).toHaveBeenCalledTimes(1));
			runner.destroy();
			if (kind === 'reply') reply.resolve({ rows: [], rowCount: 0 });
			else reply.reject(new Error('Connection terminated'));
			await dispatch;
			probeIsFree();
		});

		it('returns the probe after an error that says nothing about the database', async () => {
			runner.register('job', async () => {});
			await runner.ready();
			halfOpen();
			query.mockRejectedValueOnce(Object.assign(new Error('invalid input syntax'), { severity: 'ERROR', code: '22P02' }));
			await ticks.get(1000)();
			expect(error).toHaveBeenCalledTimes(1);
			probeIsFree();
		});

		// Both fail on every sweep. Counted as failed probes, they would keep the
		// circuit open for the other stores that share the breaker.
		it.each(['statement', 'schema'])('returns the probe when the %s of the sweep is refused', async kind => {
			if (kind === 'schema') {
				runner.destroy();
				client.connect = async () => { throw new Error('postgres schema: missing column'); };
				runner = createTaskRunner(client, { breaker, dispatchInterval: 1000, recoveryInterval: 2000, cleanupInterval: 0 });
			}
			runner.register('job', async () => {});
			await runner.ready().catch(() => {});
			expect(runner.status().state).toBe(kind === 'schema' ? 'failed' : 'ready');
			halfOpen();
			query.mockRejectedValue(Object.assign(new Error('permission denied'), { severity: 'ERROR', code: '42501' }));
			for (const interval of [1000, 2000]) {
				await ticks.get(interval)();
				probeIsFree();
			}
			expect(error).toHaveBeenCalledTimes(2);
			// With a healthy circuit they count as before.
			breaker.success();
			await ticks.get(1000)();
			expect(breaker.state).toBe('broken');
		});

		it('returns the probe while every worker is busy, and still resumes a turn that waited for one', async () => {
			const path = new URL('../helpers/workers/slow.js', import.meta.url);
			runner.register('cpu', null, { worker: { path, pool: { size: 1 } } });
			await runner.ready();
			const busy = runner.run('cpu', { input: { delayMs: 200 } });
			await vi.waitFor(() => expect(client._getTaskRows().size).toBe(1));
			const row = client._getTaskRows().get(await runner.enqueue('cpu', { input: { delayMs: 1 } }));
			await ticks.get(1000)();
			expect(row.status).toBe('pending');
			halfOpen();
			query.mockClear();
			await ticks.get(1000)();
			expect(query).not.toHaveBeenCalled();
			probeIsFree();

			// The thread becomes free while somebody else holds the probe.
			const release = breaker.guard();
			await busy.catch(() => {});
			expect(row.status).toBe('pending');
			release();
			await ticks.get(2000)();
			await vi.waitFor(() => expect(row.status).toBe('committed'));
			expect(breaker.state).toBe('healthy');
		});
	});

	// A table managed with autoMigrate: false that lacks a column this release
	// reads fails every sweep with Postgres's undefined-column error. Without a
	// breaker nothing else surfaces that, so each sweep reports it once per
	// failure streak, and a successful sweep re-arms the report.
	it('reports each failing sweep once per streak and re-arms on success', async () => {
		const client = mockPgClient();
		const query = client.query.bind(client);
		const connect = client.connect.bind(client);
		let failing = true;
		client.connect = () => failing ? Promise.reject(Object.assign(new Error('column \"traceparent\" does not exist'), { code: '42703' })) : connect();
		client.query = (...args) => {
			if (!failing) return query(...args);
			return Promise.reject(Object.assign(new Error('column "traceparent" does not exist', { cause: new Error('test cause') }), {
				code: '42703', detail: 'test detail', hint: 'test hint', where: 'test query', extra: { fixture: true }
			}));
		};
		const error = vi.spyOn(console, 'error').mockImplementation(() => {});
		const runner = createTaskRunner(client, {
			autoMigrate: false,
			dispatchInterval: 1000,
			recoveryInterval: 2000,
			cleanupInterval: 3000
		});
		runner.register('worker', async () => null);
		try {
			const dispatch = ticks.get(1000);
			const recovery = ticks.get(2000);
			const cleanup = ticks.get(3000);
			for (let i = 0; i < 3; i++) await dispatch();
			for (let i = 0; i < 2; i++) await recovery();
			await cleanup();
			const records = error.mock.calls.map((call) => registeredRecord(call[0], EXTENSIONS_ERROR_IDS.POSTGRES_TASKS_SWEEP));
			expect(records.map((r) => r.attributes.sweep)).toEqual(['dispatch', 'recovery', 'cleanup']);
			expect(records[0].attributes.error).toMatchObject({ name: 'Error', code: '42703', message: 'column "traceparent" does not exist' });
			const snapshot = runner.sweepFailures();
			expect(snapshot.dispatch).toEqual({ name: 'PostgresSweepError', code: '42703' });
			snapshot.dispatch.code = 'edited';
			snapshot.dispatch.extra = 'edited';
			delete snapshot.recovery;
			expect(runner.sweepFailures()).toEqual({
				dispatch: { name: 'PostgresSweepError', code: '42703' },
				recovery: { name: 'PostgresSweepError', code: '42703' },
				cleanup: { name: 'PostgresSweepError', code: '42703' }
			});

			// A success ends the streak; the next failure is reported again.
			failing = false;
			await dispatch();
			expect(error).toHaveBeenCalledTimes(3);
			failing = true;
			await dispatch();
			await dispatch();
			expect(error).toHaveBeenCalledTimes(4);
			expect(registeredRecord(error.mock.calls[3][0], EXTENSIONS_ERROR_IDS.POSTGRES_TASKS_SWEEP).attributes.sweep).toBe('dispatch');
		} finally {
			runner.destroy();
		}
	});
});
