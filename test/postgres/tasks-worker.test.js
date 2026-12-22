import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { EXTENSIONS_ERROR_IDS } from '../../src/error-registry.js';
import { registeredRecord } from '../helpers/diagnostic-line.js';
import { mockPgClient } from '../helpers/mock-pg.js';
import { runTogether } from '../helpers/workers/overlap.js';
import { createTaskRunner } from '../../src/postgres/tasks.js';

const echoUrl = new URL('../helpers/workers/echo.js', import.meta.url);
const throwsUrl = new URL('../helpers/workers/throws.js', import.meta.url);
const causeUrl = new URL('../helpers/workers/throws-with-cause.js', import.meta.url);
const uncloneableCauseUrl = new URL('../helpers/workers/throws-uncloneable-cause.js', import.meta.url);
const uncloneableCodeUrl = new URL('../helpers/workers/throws-uncloneable-code.js', import.meta.url);
const hostileStackUrl = new URL('../helpers/workers/throws-hostile-stack.js', import.meta.url);
const uncloneableStackUrl = new URL('../helpers/workers/throws-uncloneable-stack.js', import.meta.url);
const abortableUrl = new URL('../helpers/workers/abortable.js', import.meta.url);
const slowUrl = new URL('../helpers/workers/slow.js', import.meta.url);
const missingUrl = new URL('../helpers/workers/does-not-exist.js', import.meta.url);

describe('postgres tasks (worker thread executor)', () => {
	let client;
	let runner;

	beforeEach(() => {
		client = mockPgClient();
		runner = createTaskRunner(client, {
			recoveryInterval: 0,
			cleanupInterval: 0,
			fenceTtl: 30
		});
	});

	afterEach(() => {
		runner.destroy();
	});

	describe('register validation', () => {
		it('accepts a URL as the worker shorthand', () => {
			runner.register('echo', null, { worker: echoUrl });
		});

		it('accepts a URL string as the worker shorthand', () => {
			runner.register('echo', null, { worker: echoUrl.href });
		});

		it('accepts an object with path and pool config', () => {
			runner.register('echo', null, {
				worker: { path: echoUrl, pool: { size: 2, idleTimeout: 5000 } }
			});
		});

		it('throws when handler is provided alongside worker', () => {
			expect(() => runner.register('echo', async () => 1, { worker: echoUrl }))
				.toThrow('must be null/undefined when worker is provided');
		});

		it('throws on invalid worker.path', () => {
			expect(() => runner.register('echo', null, { worker: { path: 42 } }))
				.toThrow('worker.path');
		});

		it('reports a missing worker file at once and still uses a file added later', async () => {
			const dir = mkdtempSync(join(tmpdir(), 'late-worker-'));
			const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
			try {
				const file = join(dir, 'late.mjs');
				const late = pathToFileURL(file);
				runner.register('late', null, { worker: late });
				expect(warn).toHaveBeenCalledTimes(1);
				expect(registeredRecord(warn.mock.calls[0][0], EXTENSIONS_ERROR_IDS.POSTGRES_TASKS_WORKER_FILE).attributes)
					.toEqual({ task: 'late', path: late.href });
				writeFileSync(file, 'export default async ({ input }) => input * 2;');
				await expect(runner.run('late', { input: 21 })).resolves.toBe(42);
			} finally {
				warn.mockRestore();
				runner.destroy();
				rmSync(dir, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
			}
		});

		it('says nothing about a worker file that exists, with or without a query', () => {
			const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
			try {
				runner.register('echo', null, { worker: echoUrl });
				runner.register('echo-query', null, { worker: echoUrl.href + '?v=1' });
				expect(warn).not.toHaveBeenCalled();
			} finally { warn.mockRestore(); }
		});

		it('throws on non-positive worker.pool.size', () => {
			expect(() => runner.register('echo', null, {
				worker: { path: echoUrl, pool: { size: 0 } }
			})).toThrow('pool.size');
		});

		it('throws on negative worker.pool.idleTimeout', () => {
			expect(() => runner.register('echo', null, {
				worker: { path: echoUrl, pool: { idleTimeout: -1 } }
			})).toThrow('idleTimeout');
		});
	});

	describe('execution', () => {
		it('runs the worker handler and returns its result', async () => {
			runner.register('echo', null, { worker: echoUrl });
			const result = await runner.run('echo', {
				input: { greeting: 'hello' },
				idempotencyKey: 'k1'
			});

			expect(result).toMatchObject({
				echoed: { greeting: 'hello' },
				idempotencyKey: 'k1',
				attempt: 1
			});
			expect(typeof result.fence).toBe('string');
		});

		it('commits the row on success', async () => {
			runner.register('echo', null, { worker: echoUrl });
			await runner.run('echo', { input: { x: 1 } });

			const rows = [...client._getTaskRows().values()];
			expect(rows).toHaveLength(1);
			expect(rows[0].status).toBe('committed');
			expect(rows[0].result.echoed).toEqual({ x: 1 });
		});

		it('rejects with the worker handler\'s error and preserves code/stack', async () => {
			runner.register('boom', null, {
				worker: throwsUrl
				// no retry: rejects on first attempt
			});

			let caught;
			try {
				await runner.run('boom', { input: { x: 1 } });
			} catch (err) {
				caught = err;
			}

			expect(caught).toBeDefined();
			expect(caught.message).toBe('worker handler exploded');
			expect(caught.code).toBe('WORKER_BOOM');
			expect(typeof caught.stack).toBe('string');

			const row = [...client._getTaskRows().values()][0];
			expect(row.status).toBe('failed');
			expect(row.error.message).toBe('worker handler exploded');
			expect(row.error.code).toBe('WORKER_BOOM');
		});

		it('carries err.cause across the thread boundary, so retry predicates still work', async () => {
			// The worker transport is in-process: nothing is persisted and
			// nothing reaches a dashboard, so the reason `cause` is withheld
			// on the PERSISTENCE path does not apply here. Dropping it makes
			// `retry.on(e => e.cause?.retryable)` silently false, and the
			// runner's `serializeErrorCause` option cannot reach the harness
			// to put it back.
			const seen = [];
			runner.register('upstream', null, {
				worker: causeUrl,
				retry: {
					maxAttempts: 2,
					backoff: () => 0,
					on: (err) => { seen.push(err.cause); return err.cause?.retryable === true; }
				}
			});

			await expect(runner.run('upstream', { input: null })).rejects.toThrow('upstream 503');
			expect(seen[0]).toEqual({ retryable: true, status: 503 });
			const row = [...client._getTaskRows().values()][0];
			expect(row.attempts).toBe(2);
		});

		it('drops an uncloneable cause rather than losing the whole reply', async () => {
			// A handler can attach anything to `cause`. An uncloneable value
			// would make postMessage throw inside the harness, and the pool
			// could only resolve that by timing out.
			runner.register('weird', null, { worker: uncloneableCauseUrl });
			await expect(runner.run('weird', { input: null })).rejects.toThrow('bad cause');
		});

		it('survives an uncloneable code, not just an uncloneable cause', async () => {
			// `code` is copied verbatim exactly as `cause` is, so it makes
			// postMessage throw inside the harness the same way - and there the
			// failure is unrecoverable: the reply is lost and the pool can only
			// time out. The handler's own message must still reach the caller.
			runner.register('badcode', null, { worker: uncloneableCodeUrl });
			await expect(runner.run('badcode', { input: null })).rejects.toThrow('bad code');
			const row = [...client._getTaskRows().values()][0];
			expect(row.status).toBe('failed');
			expect(row.error.message).toBe('bad code');
		});

		it('survives an uncloneable value on any field, not just cause and code', async () => {
			// A `toJSON` makes the value pass a JSON round-trip and still fail
			// structuredClone, so a field-by-field JSON repair does not catch
			// it. The whole shape has to be clone-checked.
			runner.register('badstack', null, { worker: uncloneableStackUrl });
			await expect(runner.run('badstack', { input: null })).rejects.toThrow('the real handler failure');
			const row = [...client._getTaskRows().values()][0];
			expect(row.status).toBe('failed');
			expect(row.error.message).toBe('the real handler failure');
		});

		it('reports the handler error when the error refuses to be read', async () => {
			// Building the transport shape reads `stack`; a throwing accessor
			// replaced the handler's failure with the getter's on BOTH the row
			// and the caller's rejection.
			runner.register('hostile', null, { worker: hostileStackUrl });
			await expect(runner.run('hostile', { input: null })).rejects.toThrow('the real handler failure');
			const row = [...client._getTaskRows().values()][0];
			expect(row.status).toBe('failed');
			expect(row.error.message).toBe('the real handler failure');
		});

		it('honours retry policy across worker attempts', async () => {
			// throws.js always throws, so this exercises the retry loop.
			// We expect maxAttempts attempts then rejection.
			runner.register('flaky', null, {
				worker: throwsUrl,
				retry: { maxAttempts: 3, backoff: () => 0 }
			});

			await expect(runner.run('flaky', { input: null })).rejects.toThrow('worker handler exploded');

			const row = [...client._getTaskRows().values()][0];
			expect(row.status).toBe('failed');
			expect(row.attempts).toBe(3);
		});

		it('surfaces a missing worker file as a typed error', async () => {
			runner.register('missing', null, { worker: missingUrl });

			let caught;
			try {
				await runner.run('missing', { input: null });
			} catch (err) {
				caught = err;
			}
			expect(caught).toBeDefined();
			// Either the dynamic import fails, or the worker exits cleanly --
			// in both cases the run rejects with a meaningful message.
			expect(typeof caught.message).toBe('string');
			expect(caught.message.length).toBeGreaterThan(0);
		});
	});

	describe('pool concurrency', () => {
		it('runs concurrent calls in parallel up to pool size', async () => {
			expect(new Set(await runTogether(runner, 3)).size).toBe(3);
		});

		it('queues calls beyond pool size', async () => {
			runner.register('slow', null, {
				worker: { path: slowUrl, pool: { size: 1 } }
			});

			const start = Date.now();
			await Promise.all([
				runner.run('slow', { input: { delayMs: 80 } }),
				runner.run('slow', { input: { delayMs: 80 } })
			]);
			const elapsed = Date.now() - start;

			// Two 80ms tasks serialised through a pool of 1 take >=160ms.
			expect(elapsed).toBeGreaterThanOrEqual(150);
		});
	});

	describe('lifecycle', () => {
		it('destroy() terminates workers and rejects pending runs', async () => {
			runner.register('slow', null, {
				worker: { path: slowUrl, pool: { size: 1 } }
			});

			const inflight = runner.run('slow', { input: { delayMs: 5000 } });
			// Give the worker a tick to spawn and accept the message.
			await new Promise((r) => setTimeout(r, 50));

			runner.destroy();

			await expect(inflight).rejects.toThrow('task runner destroyed');
		});

		it('surfaces a mid-run fence theft as TaskFenceLostError when no successor commits', async () => {
			const r = createTaskRunner(client, {
				fenceTtl: 1,
				heartbeatInterval: 100,
				recoveryInterval: 0,
				cleanupInterval: 0,
				awaitPollInterval: 20,
				awaitTimeout: 400
			});
			r.register('abortable', null, { worker: abortableUrl });

			const promise = r.run('abortable', { input: null });

			// Wait for the row to be inserted and the worker to start the
			// 5s wait loop, then rotate the row's fence so the next
			// heartbeat tick returns rowCount=0 and aborts the worker handler.
			await new Promise((res) => setTimeout(res, 200));
			const rows = [...client._getTaskRows().values()];
			expect(rows).toHaveLength(1);
			rows[0].fence = 'stolen-fence';

			// The next heartbeat detects the loss and aborts the worker handler;
			// the handler rejects, but the fence is gone so the failure cannot be
			// recorded. run() then polls the durable row for the canonical outcome
			// rather than surfacing the local abort reason, and since the simulated
			// successor never commits, it rejects with TaskFenceLostError once
			// awaitTimeout elapses. (The abort mechanism itself is covered by the
			// Redis-fence tests, which do not rotate the durable row's fence.)
			await expect(promise).rejects.toMatchObject({ code: 'TASK_FENCE_LOST' });

			r.destroy();
		}, 5000);
	});
});
