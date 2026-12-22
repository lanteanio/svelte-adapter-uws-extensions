import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { mockPgClient } from '../helpers/mock-pg.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createTaskRunner } from '../../src/postgres/tasks.js';
import { createRedisFence } from '../../src/redis/fence.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';

describe('postgres tasks (Redis fence provider)', () => {
	let pg;
	let redis;
	let fence;
	let runner;

	beforeEach(() => {
		pg = mockPgClient();
		redis = mockRedisClient('test:');
		fence = createRedisFence(redis);
		runner = createTaskRunner(pg, {
			fence,
			recoveryInterval: 0,
			cleanupInterval: 0
		});
	});

	afterEach(() => {
		runner.destroy();
	});

	describe('option validation', () => {
		it('throws when fence is missing required methods', () => {
			expect(() => createTaskRunner(pg, {
				fence: {},
				recoveryInterval: 0,
				cleanupInterval: 0
			})).toThrow('fence must implement');

			expect(() => createTaskRunner(pg, {
				fence: { acquire: () => {}, heartbeat: () => {} },
				recoveryInterval: 0,
				cleanupInterval: 0
			})).toThrow('fence must implement');
		});

		it('accepts a valid fence provider', () => {
			const r = createTaskRunner(pg, {
				fence,
				recoveryInterval: 0,
				cleanupInterval: 0
			});
			r.destroy();
		});
	});

	describe('acquire / release lifecycle', () => {
		it('writes the fence to Redis on insert and deletes it on commit', async () => {
			runner.register('echo', async ({ fence: f }) => f);

			const result = await runner.run('echo', { input: null });

			// The fence should have been written and then released (deleted)
			const keys = [...redis._store.keys()].filter((k) => k.includes('fence:'));
			expect(keys).toHaveLength(0);
			expect(typeof result).toBe('string');
		});

		it('releases the fence on terminal failure', async () => {
			runner.register('boom', async () => {
				throw new Error('handler exploded');
			});

			await expect(runner.run('boom', { input: null })).rejects.toThrow('handler exploded');

			const keys = [...redis._store.keys()].filter((k) => k.includes('fence:'));
			expect(keys).toHaveLength(0);
		});
	});

	describe('heartbeat with Redis check', () => {
		it('aborts the handler when the Redis fence is force-deleted mid-run', async () => {
			const r = createTaskRunner(pg, {
				fence,
				fenceTtl: 5,
				heartbeatInterval: 50,
				recoveryInterval: 0,
				cleanupInterval: 0
			});

			let observedAbort = false;
			r.register('long', async ({ signal }) => {
				return await new Promise((resolve, reject) => {
					const timer = setTimeout(() => resolve('completed'), 5000);
					signal.addEventListener('abort', () => {
						clearTimeout(timer);
						observedAbort = true;
						reject(new Error('aborted'));
					}, { once: true });
				});
			});

			const promise = r.run('long', { input: null });

			// Wait for the row to be inserted and Redis fence written
			await new Promise((res) => setTimeout(res, 100));
			const fenceKeys = [...redis._store.keys()].filter((k) => k.includes('fence:'));
			expect(fenceKeys).toHaveLength(1);

			// Force-takeover: remove the Redis fence to simulate another
			// instance forcibly releasing the lock.
			redis._store.delete(fenceKeys[0]);

			await expect(promise).rejects.toMatchObject({ code: 'TASK_FENCE_LOST', cause: { message: 'aborted' } });
			expect(observedAbort).toBe(true);

			r.destroy();
		}, 5000);

		it('aborts when the Redis fence value is overwritten by another owner', async () => {
			const r = createTaskRunner(pg, {
				fence,
				fenceTtl: 5,
				heartbeatInterval: 50,
				recoveryInterval: 0,
				cleanupInterval: 0
			});

			r.register('long', async ({ signal }) => {
				return await new Promise((resolve, reject) => {
					const timer = setTimeout(() => resolve('completed'), 5000);
					signal.addEventListener('abort', () => {
						clearTimeout(timer);
						reject(new Error('aborted'));
					}, { once: true });
				});
			});

			const promise = r.run('long', { input: null });

			await new Promise((res) => setTimeout(res, 100));
			const fenceKeys = [...redis._store.keys()].filter((k) => k.includes('fence:'));
			redis._store.set(fenceKeys[0], 'someone-else');

			await expect(promise).rejects.toMatchObject({ code: 'TASK_FENCE_LOST', cause: { message: 'aborted' } });

			r.destroy();
		}, 5000);
	});

	describe('generation fencing and stale-worker protection', () => {
		it('skips handler execution and returns canonical terminal outcome when acquire() rejects a stale generation', async () => {
			let releaseStall;
			const stalled = new Promise((resolve) => { releaseStall = resolve; });
			let reachedAcquire;
			const atAcquire = new Promise((resolve) => { reachedAcquire = resolve; });

			const gatedFence = {
				async acquire(taskId, f, ttl, gen) {
					if (gen === 1) {
						reachedAcquire({ taskId, f, ttl, gen });
						await stalled;
					}
					return fence.acquire(taskId, f, ttl, gen);
				},
				heartbeat: (taskId, f, ttl) => fence.heartbeat(taskId, f, ttl),
				release: (taskId, f) => fence.release(taskId, f)
			};

			const r = createTaskRunner(pg, {
				fence: gatedFence,
				recoveryInterval: 0,
				dispatchInterval: 0,
				cleanupInterval: 0,
				awaitPollInterval: 5,
				awaitTimeout: 2000
			});
			const staleHandler = vi.fn(async () => ({ winner: 'stale-A' }));
			r.register('work', staleHandler);

			const runPromise = r.run('work', { input: { id: 1 } });
			const { taskId, ttl } = await atAcquire;

			// Simulate Worker B reclaiming the task in Postgres with a higher
			// fence_seq, acquiring Redis at generation 2, and committing.
			const row = pg._getTaskRows().get(taskId);
			row.fence = '22222222-2222-4222-8222-222222222222';
			row.fence_seq = 2;
			expect(await fence.acquire(taskId, row.fence, ttl, 2)).toBe(true);
			row.status = 'committed';
			row.result = { winner: 'B' };

			// Unstall Worker A: its late generation-1 acquire must return false,
			// leave Worker B's Redis fence untouched, skip staleHandler, and
			// return Worker B's canonical result.
			releaseStall();
			expect(await runPromise).toEqual({ winner: 'B' });
			expect(staleHandler).not.toHaveBeenCalled();
			expect(await fence.heartbeat(taskId, row.fence, ttl)).toBe(true);

			r.destroy();
		});

		it('does not clobber a live successor Redis fence when a stalled background worker wakes up late', async () => {
			let releaseStall;
			const stalled = new Promise((resolve) => { releaseStall = resolve; });
			let reachedAcquire;
			const atAcquire = new Promise((resolve) => { reachedAcquire = resolve; });

			const gatedFence = {
				async acquire(taskId, f, ttl, gen) {
					if (gen === 1) {
						reachedAcquire({ taskId, f, ttl, gen });
						await stalled;
					}
					return fence.acquire(taskId, f, ttl, gen);
				},
				heartbeat: (taskId, f, ttl) => fence.heartbeat(taskId, f, ttl),
				release: (taskId, f) => fence.release(taskId, f)
			};

			const r = createTaskRunner(pg, {
				fence: gatedFence,
				recoveryInterval: 0,
				dispatchInterval: 10,
				cleanupInterval: 0
			});
			const handler = vi.fn(async () => 'ran');
			r.register('bg', handler);

			const taskId = await r.enqueue('bg', { input: null });
			const { ttl } = await atAcquire;

			// Successor reclaims in Postgres at generation 2 and holds the Redis fence.
			const row = pg._getTaskRows().get(taskId);
			const successorFence = '33333333-3333-4333-8333-333333333333';
			row.fence = successorFence;
			row.fence_seq = 2;
			expect(await fence.acquire(taskId, successorFence, ttl, 2)).toBe(true);

			// Stale Worker A resumes; acquire(gen=1) returns false and skips handler.
			releaseStall();
			await new Promise((resolve) => setTimeout(resolve, 40));

			expect(handler).not.toHaveBeenCalled();
			expect(await fence.heartbeat(taskId, successorFence, ttl)).toBe(true);

			r.destroy();
		});

		it('never decrements fence_seq in releaseClaims() so a subsequent worker takes over even if Redis release failed', async () => {
			let finishAcquire;
			const blocked = new Promise((resolve) => { finishAcquire = resolve; });
			let acquiredInRedis;
			const atRedis = new Promise((resolve) => { acquiredInRedis = resolve; });

			const retiringFence = {
				async acquire(taskId, f, ttl, gen) {
					const ok = await fence.acquire(taskId, f, ttl, gen);
					acquiredInRedis({ taskId, f, gen });
					await blocked;
					return ok;
				},
				heartbeat: (taskId, f, ttl) => fence.heartbeat(taskId, f, ttl),
				async release() {
					// Simulate best-effort release failing during shutdown, leaving
					// generation 1 in Redis.
					throw new Error('redis release failed');
				}
			};

			const workerA = createTaskRunner(pg, {
				fence: retiringFence,
				dispatchInterval: 10,
				recoveryInterval: 0,
				cleanupInterval: 0
			});
			const handlerA = vi.fn(async () => 'A');
			workerA.register('retire-job', handlerA);

			const taskId = await workerA.enqueue('retire-job', { input: null });
			const first = await atRedis;
			expect(first.gen).toBe(1);

			// Destroy Worker A while its claim has not started yet; releaseClaims()
			// restores pending (attempts 1 -> 0) but MUST NOT decrement fence_seq.
			workerA.destroy();
			finishAcquire();
			await vi.waitFor(() => {
				expect(pg._getTaskRows().get(taskId)).toMatchObject({ status: 'pending', attempts: 0, fence_seq: 1 });
			});
			expect(handlerA).not.toHaveBeenCalled();

			// Generation 1 is still sitting in Redis because Worker A's release threw.
			expect(await fence.heartbeat(taskId, first.f, 60)).toBe(true);

			// Worker B claims the returned pending row: attempts is 1 again, but
			// fence_seq advances to 2 (> 1) so Redis acquire succeeds cleanly.
			const workerB = createTaskRunner(pg, {
				fence,
				dispatchInterval: 10,
				recoveryInterval: 0,
				cleanupInterval: 0
			});
			const handlerB = vi.fn(async () => 'B-won');
			workerB.register('retire-job', handlerB);

			await vi.waitFor(() => {
				expect(pg._getTaskRows().get(taskId)).toMatchObject({ status: 'committed', result: 'B-won', attempts: 1, fence_seq: 2 });
			});
			expect(handlerB).toHaveBeenCalledOnce();

			workerB.destroy();
		});

		it('treats custom fence providers whose acquire() returns undefined as acquired', async () => {
			const customFence = {
				acquire: vi.fn(async () => undefined),
				heartbeat: vi.fn(async () => true),
				release: vi.fn(async () => undefined)
			};
			const r = createTaskRunner(pg, {
				fence: customFence,
				recoveryInterval: 0,
				dispatchInterval: 0,
				cleanupInterval: 0
			});
			r.register('custom', async () => 'ok');
			expect(await r.run('custom', { input: null })).toBe('ok');
			expect(customFence.acquire).toHaveBeenCalledOnce();
			r.destroy();
		});
	});

	describe('Postgres circuit breaker decoupling', () => {
		it('does not trip Postgres circuit breaker and fails the inserted row with onStateChange when fence.acquire throws on run()', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
			const events = [];
			const failingFence = {
				acquire: vi.fn(async () => { throw new Error('redis unreachable'); }),
				heartbeat: vi.fn(async () => true),
				release: vi.fn(async () => {})
			};
			const r = createTaskRunner(pg, {
				fence: failingFence,
				breaker,
				onStateChange: (e) => events.push(e),
				recoveryInterval: 0,
				dispatchInterval: 0,
				cleanupInterval: 0
			});
			const handler = vi.fn(async () => 'never');
			r.register('work', handler);

			await expect(r.run('work', { input: { n: 1 } })).rejects.toThrow('redis unreachable');

			expect(handler).not.toHaveBeenCalled();
			expect(breaker.isHealthy).toBe(true);
			expect(breaker.failures).toBe(0);

			const rows = [...pg._getTaskRows().values()];
			expect(rows).toHaveLength(1);
			expect(rows[0].status).toBe('failed');
			expect(rows[0].error.message).toBe('redis unreachable');

			expect(events).toMatchObject([
				{ oldStatus: null, newStatus: 'running', attempt: 1 },
				{ oldStatus: 'running', newStatus: 'failed', attempt: 1, error: { message: 'redis unreachable' } }
			]);

			r.destroy();
			breaker.destroy();
		});

		it('does not trip Postgres circuit breaker and rolls back background dispatch claims when fence.acquire throws', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
			const events = [];
			let failRedis = true;
			const flakyFence = {
				acquire: vi.fn(async (taskId, f, ttl, gen) => {
					if (failRedis) throw new Error('redis outage');
					return fence.acquire(taskId, f, ttl, gen);
				}),
				heartbeat: (taskId, f, ttl) => fence.heartbeat(taskId, f, ttl),
				release: (taskId, f) => fence.release(taskId, f)
			};

			const r = createTaskRunner(pg, {
				fence: flakyFence,
				breaker,
				onStateChange: (e) => events.push(e),
				recoveryInterval: 0,
				dispatchInterval: 15,
				cleanupInterval: 0
			});
			const handler = vi.fn(async () => 'recovered');
			r.register('bg-job', handler);

			const taskId = await r.enqueue('bg-job', { input: null });

			// First dispatch claims the row, hits Redis outage, and returns it to pending.
			await vi.waitFor(() => {
				expect(flakyFence.acquire).toHaveBeenCalled();
				expect(pg._getTaskRows().get(taskId)).toMatchObject({ status: 'pending', attempts: 0 });
			});
			expect(handler).not.toHaveBeenCalled();
			expect(breaker.isHealthy).toBe(true);
			expect(breaker.failures).toBe(0);
			expect(pg._getTaskRows().get(taskId).fence_seq).toBeGreaterThanOrEqual(1);
			expect(events.some((e) => e.oldStatus === 'running' && e.newStatus === 'pending')).toBe(true);

			// Once Redis recovers, the next dispatch claims and commits cleanly.
			failRedis = false;
			await vi.waitFor(() => {
				expect(pg._getTaskRows().get(taskId)).toMatchObject({ status: 'committed', result: 'recovered' });
			});
			expect(handler).toHaveBeenCalledOnce();
			expect(breaker.isHealthy).toBe(true);

			r.destroy();
			breaker.destroy();
		});
	});
});
