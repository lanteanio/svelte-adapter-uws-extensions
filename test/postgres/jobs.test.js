import { describe, it, expect, beforeEach } from 'vitest';
import { mockPgClient } from '../helpers/mock-pg.js';
import { createJobQueue } from '../../src/postgres/jobs.js';
import { createCircuitBreaker, CircuitBrokenError } from '../../src/shared/breaker.js';

const TRACE_A = '00-0123456789abcdef0123456789abcdef-0123456789abcdef-01';
const TRACE_B = '00-fedcba9876543210fedcba9876543210-fedcba9876543210-00';

describe('postgres job queue', () => {
	let client;
	let queue;

	beforeEach(() => {
		client = mockPgClient();
		queue = createJobQueue(client);
	});

	describe('construction', () => {
		it('rejects bad table names', () => {
			expect(() => createJobQueue(client, { table: 'drop table;--' })).toThrow('invalid table name');
		});

		it('rejects reserved Postgres schema names', () => {
			expect(() => createJobQueue(client, { table: 'pg_class' })).toThrow('reserved Postgres schema');
			expect(() => createJobQueue(client, { table: 'information_schema_tables' })).toThrow('reserved Postgres schema');
		});

		it('rejects non-positive visibilityTimeout', () => {
			expect(() => createJobQueue(client, { visibilityTimeout: 0 })).toThrow('positive number');
		});

		it('bounds visibilityTimeout against Postgres interval overflow', () => {
			expect(() => createJobQueue(client, { visibilityTimeout: 315_360_000_001 })).toThrow(/at most 315360000000/);
			expect(() => createJobQueue(client, { visibilityTimeout: 315_360_000_000 })).not.toThrow();
		});

		it('rejects non-function mapQueue', () => {
			expect(() => createJobQueue(client, { mapQueue: 'static' })).toThrow(/mapQueue/);
		});

		it('returns the expected API shape', () => {
			expect(typeof queue.enqueue).toBe('function');
			expect(typeof queue.claim).toBe('function');
			expect(typeof queue.complete).toBe('function');
			expect(typeof queue.fail).toBe('function');
			expect(typeof queue.extend).toBe('function');
			expect(typeof queue.pending).toBe('function');
			expect(typeof queue.clear).toBe('function');
			expect(typeof queue.destroy).toBe('function');
		});
	});

	describe('enqueue', () => {
		it('rejects an empty queue name', async () => {
			await expect(queue.enqueue('', { x: 1 })).rejects.toThrow('non-empty string');
		});

		it('returns the inserted job id', async () => {
			const id = await queue.enqueue('email', { to: 'a@b.c' });
			expect(typeof id).toBe('number');
			expect(id).toBeGreaterThan(0);
		});

		it('stores the payload', async () => {
			await queue.enqueue('email', { to: 'a@b.c', subject: 'hi' });
			const claimed = await queue.claim('email');
			expect(claimed[0].payload).toEqual({ to: 'a@b.c', subject: 'hi' });
		});

		it('bounds encoded bytes and keeps serialization failures outside the breaker', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			const bounded = createJobQueue(client, { maxPayloadBytes: 4, breaker });
			for (const value of ['abc', 1n, Symbol(), { toJSON: () => undefined }]) {
				await expect(bounded.enqueue('q', value)).rejects.toThrow();
			}
			expect(breaker.failures).toBe(0);
			await bounded.enqueue('q', 'é');
			await expect(bounded.enqueue('q', 'éé')).rejects.toThrow('maxPayloadBytes');
			expect((await bounded.claim('q')).map(job => job.payload)).toEqual(['é']);
		});

		it('enforces the producer attempt ceiling across workers and excludes exhausted rows from pending', async () => {
			const producer = createJobQueue(client, { maxAttempts: 1 });
			await producer.enqueue('work', 'first');
			await queue.enqueue('work', 'next');
			const [poison] = await queue.claim('work', { batchSize: 1 });
			await queue.fail(poison);
			expect(await queue.pending('work')).toBe(1);
			expect(await queue.pending()).toBe(1);
			expect((await producer.claim('work')).map(row => row.payload)).toEqual(['next']);
		});

		it('handles null payload', async () => {
			await queue.enqueue('ping', null);
			const claimed = await queue.claim('ping');
			expect(claimed[0].payload).toBe(null);
		});

		it('persists explicit requestId on the row', async () => {
			await queue.enqueue('email', { x: 1 }, { requestId: 'req-job-1' });
			const claimed = await queue.claim('email');
			expect(claimed[0].requestId).toBe('req-job-1');
		});

		it('extracts requestId from a passed platform.requestId', async () => {
			await queue.enqueue('email', { x: 1 }, { platform: { requestId: 'req-from-platform' } });
			const claimed = await queue.claim('email');
			expect(claimed[0].requestId).toBe('req-from-platform');
		});

		it('explicit requestId wins over platform.requestId when both are given', async () => {
			await queue.enqueue('email', null, {
				requestId: 'req-explicit',
				platform: { requestId: 'req-from-platform' }
			});
			const claimed = await queue.claim('email');
			expect(claimed[0].requestId).toBe('req-explicit');
		});

		it('returns requestId: null on jobs enqueued without a requestId', async () => {
			await queue.enqueue('email', { x: 1 });
			const claimed = await queue.claim('email');
			expect(claimed[0].requestId).toBeNull();
		});

		it('treats empty-string requestId as null', async () => {
			await queue.enqueue('email', null, { requestId: '' });
			const claimed = await queue.claim('email');
			expect(claimed[0].requestId).toBeNull();
		});

		it('persists an explicit W3C context separately from the payload', async () => {
			await queue.enqueue('email', { traceparent: 'application-data' }, {
				traceContext: { traceparent: TRACE_A, tracestate: 'vendor=value' },
				platform: { traceContext: { traceparent: TRACE_B } }
			});
			const [job] = await queue.claim('email');
			expect(job.traceContext).toEqual({ traceparent: TRACE_A, tracestate: 'vendor=value' });
			expect(job.payload).toEqual({ traceparent: 'application-data' });
		});

		it('uses live Platform context unless explicit null suppresses it', async () => {
			await queue.enqueue('email', 1, { platform: { traceContext: { traceparent: TRACE_B } } });
			await queue.enqueue('email', 2, {
				traceContext: null,
				platform: { traceContext: { traceparent: TRACE_B } }
			});
			const jobs = await queue.claim('email', { batchSize: 2 });
			expect(jobs[0].traceContext).toEqual({ traceparent: TRACE_B });
			expect(jobs[1].traceContext).toBeNull();
		});

		it('starts a producer span on enqueue and hands the stored context back on claim without a span of its own', async () => {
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
			await queue.enqueue('email', null, { platform });
			const [job] = await queue.claim('email');
			expect(job.traceContext).toEqual({ traceparent: TRACE_B });
			// The worker continues the stored context around its own processing;
			// a span around building the claimed record would end before the
			// caller ever saw the job.
			expect(spans.map((span) => span.name)).toEqual(['postgres.jobs.enqueue']);
			expect(spans[0].options.kind).toBe('producer');
		});

		it('opts a job out of tracing on an explicit null, even under a provider', async () => {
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
			await queue.enqueue('email', null, { traceContext: null, platform });
			const [job] = await queue.claim('email');
			expect(spans).toEqual([]);
			expect(job.traceContext).toBeNull();
		});
	});

	describe('claim', () => {
		it('returns pending jobs in id order (FIFO)', async () => {
			const a = await queue.enqueue('email', { id: 1 });
			const b = await queue.enqueue('email', { id: 2 });
			const c = await queue.enqueue('email', { id: 3 });

			const claimed = await queue.claim('email', { batchSize: 10 });
			expect(claimed.map((j) => j.id)).toEqual([a, b, c]);
		});

		it('respects batchSize', async () => {
			for (let i = 0; i < 5; i++) await queue.enqueue('email', { i });
			const claimed = await queue.claim('email', { batchSize: 2 });
			expect(claimed).toHaveLength(2);
		});

		it('does not return jobs that are already claimed and within visibility window', async () => {
			await queue.enqueue('email', { id: 1 });
			await queue.claim('email');

			const second = await queue.claim('email');
			expect(second).toEqual([]);
		});

		it('re-claims jobs whose visibility has expired', async () => {
			await queue.enqueue('email', { id: 1 });
			const first = await queue.claim('email', { visibilityTimeoutMs: 1 });
			expect(first).toHaveLength(1);

			await new Promise((r) => setTimeout(r, 5));

			const reclaim = await queue.claim('email');
			expect(reclaim).toHaveLength(1);
			expect(reclaim[0].id).toBe(first[0].id);
			expect(reclaim[0].attempts).toBe(2);
		});

		it('increments attempts on each claim', async () => {
			const id = await queue.enqueue('email', { id: 1 });
			const c1 = await queue.claim('email', { visibilityTimeoutMs: 1 });
			expect(c1[0].attempts).toBe(1);

			await new Promise((r) => setTimeout(r, 5));
			const c2 = await queue.claim('email');
			expect(c2[0].attempts).toBe(2);
		});

		it('isolates queues (claim on A does not return B jobs)', async () => {
			await queue.enqueue('email', { id: 1 });
			await queue.enqueue('image', { id: 2 });

			const emails = await queue.claim('email', { batchSize: 10 });
			expect(emails).toHaveLength(1);
			expect(emails[0].payload).toEqual({ id: 1 });
		});

		it('returns empty array when queue is empty', async () => {
			expect(await queue.claim('email')).toEqual([]);
		});

		it('rejects non-integer batchSize', async () => {
			await expect(queue.claim('email', { batchSize: 1.5 })).rejects.toThrow('positive integer');
		});

		it('rejects non-positive visibilityTimeoutMs', async () => {
			await expect(queue.claim('email', { visibilityTimeoutMs: 0 })).rejects.toThrow('positive number');
		});
	});

	describe('complete', () => {
		it('deletes the claimed job', async () => {
			const id = await queue.enqueue('email', { id: 1 });
			const [job] = await queue.claim('email');
			await queue.complete(job);

			expect(await queue.pending('email')).toBe(0);
			expect(client._getJobRows().has(Number(id))).toBe(false);
		});

		it('handles an array of claims', async () => {
			await queue.enqueue('email', { id: 1 });
			await queue.enqueue('email', { id: 2 });
			const claimed = await queue.claim('email', { batchSize: 2 });

			await queue.complete(claimed);
			expect(await queue.pending('email')).toBe(0);
		});

		it('is a no-op when given an empty array', async () => {
			await queue.complete([]);  // should not throw
		});
	});

	describe('fail', () => {
		it('releases the claim so the job becomes claimable again', async () => {
			await queue.enqueue('email', { id: 1 });
			const [job] = await queue.claim('email');
			await queue.fail(job);

			const reclaim = await queue.claim('email');
			expect(reclaim).toHaveLength(1);
			expect(reclaim[0].id).toBe(job.id);
		});

		it('preserves the attempts counter (caller decides when to give up)', async () => {
			await queue.enqueue('email', { id: 1 });
			const c1 = await queue.claim('email');
			await queue.fail(c1[0]);
			const c2 = await queue.claim('email');
			expect(c2[0].attempts).toBe(2);
		});

		it('handles an array of claims', async () => {
			await queue.enqueue('email', { id: 1 });
			await queue.enqueue('email', { id: 2 });
			const claimed = await queue.claim('email', { batchSize: 2 });
			await queue.fail(claimed);
			const reclaim = await queue.claim('email', { batchSize: 2 });
			expect(reclaim).toHaveLength(2);
		});
	});

	describe('extend', () => {
		it('pushes back the visibility deadline', async () => {
			await queue.enqueue('email', { id: 1 });
			const [job] = await queue.claim('email', { visibilityTimeoutMs: 1 });
			await queue.extend(job, 5000);

			await new Promise((r) => setTimeout(r, 5));
			// Without extend the job would have been re-claimable; with extend it stays claimed.
			const second = await queue.claim('email');
			expect(second).toEqual([]);
		});

		it('rejects non-positive additionalMs', async () => {
			await expect(queue.extend(1, 0)).rejects.toThrow('positive number');
		});

		it('rejects additionalMs above the Postgres interval bound without querying', async () => {
			await queue.enqueue('email', { id: 1 });
			const [job] = await queue.claim('email');
			let queried = false;
			const orig = client.query.bind(client);
			client.query = async (...args) => { queried = true; return orig(...args); };
			try {
				await expect(queue.extend(job, 315_360_000_001)).rejects.toThrow(/at most 315360000000/);
				expect(queried).toBe(false);
				await expect(queue.claim('email', { visibilityTimeoutMs: 315_360_000_001 })).rejects.toThrow(/at most 315360000000/);
				expect(queried).toBe(false);
			} finally {
				client.query = orig;
			}
		});

		it('does not affect unclaimed rows without a current ownership token', async () => {
			const id = await queue.enqueue('email', { id: 1 });
			await expect(queue.extend({ id, claimToken: '00000000-0000-4000-8000-000000000001' }, 5000)).resolves.toBe(0);  // no-op since not claimed
			expect(await queue.pending('email')).toBe(1);
		});
	});

	describe('pending', () => {
		it('counts unclaimed jobs in a queue', async () => {
			await queue.enqueue('email', { id: 1 });
			await queue.enqueue('email', { id: 2 });
			await queue.enqueue('image', { id: 3 });

			expect(await queue.pending('email')).toBe(2);
			expect(await queue.pending('image')).toBe(1);
		});

		it('counts across all queues when no name is given', async () => {
			await queue.enqueue('email', { id: 1 });
			await queue.enqueue('image', { id: 2 });

			expect(await queue.pending()).toBe(2);
		});

		it('does not count claimed jobs', async () => {
			await queue.enqueue('email', { id: 1 });
			await queue.enqueue('email', { id: 2 });
			await queue.claim('email');

			expect(await queue.pending('email')).toBe(1);
		});

		it('counts visibility-expired leases in per-queue and all-queue pending()', async () => {
			await queue.enqueue('email', { id: 1 });
			await queue.enqueue('email', { id: 2 });
			await queue.enqueue('image', { id: 3 });

			await queue.claim('email', { visibilityTimeoutMs: 1 });
			await queue.claim('email', { visibilityTimeoutMs: 60000 });
			await new Promise((r) => setTimeout(r, 10));

			// One email lease expired (ready again), one is still active, image is unclaimed.
			expect(await queue.pending('email')).toBe(1);
			expect(await queue.pending()).toBe(2);

			// Exhausted rows are never counted even after their visibility window expires.
			const exhaustedQueue = createJobQueue(client, { maxAttempts: 1 });
			await exhaustedQueue.enqueue('once', { id: 4 });
			await exhaustedQueue.claim('once', { visibilityTimeoutMs: 1 });
			await new Promise((r) => setTimeout(r, 10));
			expect(await exhaustedQueue.pending('once')).toBe(0);
			exhaustedQueue.destroy();
		});

		it('uses statement_timestamp() consistently in claim() and UNION ALL in pending()', async () => {
			const queries = [];
			const orig = client.query.bind(client);
			client.query = async (arg, ...rest) => {
				queries.push(typeof arg === 'string' ? arg : arg.text);
				return orig(arg, ...rest);
			};
			try {
				await queue.enqueue('email', { id: 1 });
				await queue.claim('email');
				await queue.pending('email');
				await queue.pending();
			} finally {
				client.query = orig;
			}

			const claimSql = queries.find((sql) => sql.includes('WITH claimed'));
			expect(claimSql).toBeDefined();
			expect(claimSql).toContain('claimed_until < statement_timestamp()');
			expect(claimSql).toContain('claimed_at = statement_timestamp()');
			expect(claimSql).toContain('claimed_until = statement_timestamp() +');
			expect(claimSql).not.toContain('now()');
			expect(claimSql).not.toContain('clock_timestamp()');

			const pendingSqls = queries.filter((sql) => sql.includes('AS pending_count'));
			expect(pendingSqls).toHaveLength(2);
			for (const sql of pendingSqls) {
				expect(sql).toContain('UNION ALL');
				expect(sql).toContain('claimed_until < statement_timestamp()');
			}
		});
	});

	describe('clear', () => {
		it('clears one queue', async () => {
			await queue.enqueue('email', { id: 1 });
			await queue.enqueue('image', { id: 2 });

			await queue.clear('email');
			expect(await queue.pending('email')).toBe(0);
			expect(await queue.pending('image')).toBe(1);
		});

		it('clears all queues', async () => {
			await queue.enqueue('email', { id: 1 });
			await queue.enqueue('image', { id: 2 });

			await queue.clear();
			expect(await queue.pending()).toBe(0);
		});
	});

	describe('breaker accounting', () => {
		it('claim throws CircuitBrokenError when broken', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			breaker.failure();

			const q = createJobQueue(client, { breaker });
			await expect(q.claim('email')).rejects.toBeInstanceOf(CircuitBrokenError);

			breaker.destroy();
		});

		it('records failure when query fails', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 5 });
			const q = createJobQueue(client, { breaker });

			const orig = client.query;
			client.query = async () => { throw new Error('connection lost'); };

			await expect(q.enqueue('email', { id: 1 })).rejects.toThrow('connection lost');
			expect(breaker.failures).toBe(1);

			client.query = orig;
			breaker.destroy();
		});
	});

	describe('metrics', () => {
		it('counts enqueue, claim, complete, fail per queue', async () => {
			const { createMetrics } = await import('../../src/prometheus/index.js');
			const metrics = createMetrics();
			const q = createJobQueue(client, { metrics });

			await q.enqueue('email', { id: 1 });
			await q.enqueue('email', { id: 2 });
			const claimed = await q.claim('email', { batchSize: 2 });
			await q.complete(claimed[0]);
			await q.fail(claimed[1]);

			const out = metrics.serialize();
			expect(out).toMatch(/jobs_enqueued_total\{queue="email"\} 2/);
			expect(out).toMatch(/jobs_claimed_total\{queue="email"\} 2/);
			expect(out).toMatch(/jobs_completed_total\{queue="email"\} 1/);
			expect(out).toMatch(/jobs_failed_total\{queue="email"\} 1/);
		});

		it('maps queue labels via opt-in mapQueue and falls back cleanly on errors or invalid returns', async () => {
			const { createMetrics } = await import('../../src/prometheus/index.js');
			const metrics = createMetrics();
			const q = createJobQueue(client, {
				metrics,
				mapQueue: (name) => {
					if (name === 'boom') throw new Error('mapper exploded');
					if (name === 'empty') return '';
					if (name === 'bad') return 123;
					return name.startsWith('tenant:') ? 'tenant' : name;
				}
			});

			await q.enqueue('tenant:alpha', { id: 1 });
			await q.enqueue('tenant:beta', { id: 2 });
			const [a] = await q.claim('tenant:alpha');
			const [b] = await q.claim('tenant:beta');
			await q.complete(a);
			await q.fail(b);

			await q.enqueue('boom', { id: 3 });
			await q.enqueue('empty', { id: 4 });
			await q.enqueue('bad', { id: 5 });

			const out = metrics.serialize();
			expect(out).toMatch(/jobs_enqueued_total\{queue="tenant"\} 2/);
			expect(out).toMatch(/jobs_claimed_total\{queue="tenant"\} 2/);
			expect(out).toMatch(/jobs_completed_total\{queue="tenant"\} 1/);
			expect(out).toMatch(/jobs_failed_total\{queue="tenant"\} 1/);
			expect(out).toMatch(/jobs_enqueued_total\{queue="other"\} 3/);
			expect(out).not.toContain('tenant:alpha');
			expect(out).not.toContain('tenant:beta');
			q.destroy();
		});
	});
});
