import { describe, it, expect, beforeEach, afterEach, beforeAll, afterAll, vi } from 'vitest';
import { mkdtempSync, writeFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createIdempotencyStore as createRedisStore } from '../../src/redis/idempotency.js';
import { mockPgClient } from '../helpers/mock-pg.js';
import { createTaskRunner, TaskInFlightError } from '../../src/postgres/tasks.js';
import { createTaskSql } from '../../src/postgres/_tasks-sql.js';
import {
	createIdempotencyStore,
	IdempotencyLeaseLostError
} from '../../src/postgres/idempotency.js';
import { createForgetStore } from '../../src/shared/forget-store.js';
import { createCircuitBreaker, CircuitBrokenError } from '../../src/shared/breaker.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { captureRegistered } from '../helpers/diagnostic-line.js';
import { EXTENSIONS_ERROR_IDS } from '../../src/error-registry.js';

const TRACE_A = '00-0123456789abcdef0123456789abcdef-0123456789abcdef-01';
const TRACE_B = '00-fedcba9876543210fedcba9876543210-fedcba9876543210-00';

const quiet = { recoveryInterval: 0, cleanupInterval: 0, dispatchInterval: 0 };

describe('postgres tasks paired idempotency erasure', () => {
	const cleaners = [];

	afterEach(() => {
		while (cleaners.length) cleaners.pop()();
	});

	it('stamps tenant-qualified identity onto cached idempotency entries and erases only the matching scope', async () => {
		const client = mockPgClient();
		const idempotency = createIdempotencyStore(client, { cleanupInterval: 0 });
		const runner = createTaskRunner(client, {
			...quiet,
			idempotency,
			forgetIdentity: (input) => input?.owner ?? null
		});
		cleaners.push(() => runner.destroy(), () => idempotency.destroy());

		let calls = 0;
		runner.register('profile', async ({ input }) => {
			calls += 1;
			return { email: input.email, run: calls };
		});

		const first = await runner.run('profile', {
			input: { owner: { tenantId: 'team-a', userId: 'u1' }, email: 'a@example.test' },
			idempotencyKey: 'k-tenant'
		});
		expect(first).toEqual({ email: 'a@example.test', run: 1 });

		const row = client._getIdemRows().get('task:profile:k-tenant');
		expect(row).toMatchObject({ user_id: 'u1', tenant_id: 'team-a', status: 'committed' });

		// Cache hit before erasure.
		const cached = await runner.run('profile', {
			input: { owner: { tenantId: 'team-a', userId: 'u1' }, email: 'a@example.test' },
			idempotencyKey: 'k-tenant'
		});
		expect(cached).toEqual({ email: 'a@example.test', run: 1 });
		expect(calls).toBe(1);

		// Different tenant and untenanted scope must not erase this row.
		expect(await idempotency.purgeUser('team-b', 'u1')).toBe(0);
		expect(await idempotency.purgeUser(null, 'u1')).toBe(0);
		expect(client._getIdemRows().has('task:profile:k-tenant')).toBe(true);

		// Matching tenant and user erases the cached entry.
		expect(await idempotency.purgeUser('team-a', 'u1')).toBe(1);
		expect(client._getIdemRows().has('task:profile:k-tenant')).toBe(false);

		// Subsequent run re-executes rather than serving erased data.
		const afterErase = await runner.run('profile', {
			input: { owner: { tenantId: 'team-a', userId: 'u1' }, email: 'a@example.test' },
			idempotencyKey: 'k-tenant'
		});
		expect(afterErase).toEqual({ email: 'a@example.test', run: 2 });
		expect(calls).toBe(2);
	});

	it('stamps untenanted forgetIdentity and forgetUserId entries so purgeUser(null, userId) removes them', async () => {
		const client = mockPgClient();
		const idempotency = createIdempotencyStore(client, { cleanupInterval: 0 });
		const qualifiedRunner = createTaskRunner(client, {
			...quiet,
			idempotency,
			forgetIdentity: (input) => input?.owner ?? null
		});
		const legacyRunner = createTaskRunner(client, {
			...quiet,
			idempotency,
			forgetUserId: (input) => input?.userId
		});
		cleaners.push(() => qualifiedRunner.destroy(), () => legacyRunner.destroy(), () => idempotency.destroy());

		qualifiedRunner.register('untenanted', async () => ({ ok: 'q' }));
		legacyRunner.register('legacy', async () => ({ ok: 'l' }));

		await qualifiedRunner.run('untenanted', {
			input: { owner: { tenantId: null, userId: 'u9' } },
			idempotencyKey: 'k1'
		});
		await legacyRunner.run('legacy', {
			input: { userId: 'u9' },
			idempotencyKey: 'k2'
		});

		expect(client._getIdemRows().get('task:untenanted:k1')).toMatchObject({ user_id: 'u9', tenant_id: null });
		expect(client._getIdemRows().get('task:legacy:k2')).toMatchObject({ user_id: 'u9', tenant_id: null });

		expect(await idempotency.purgeUser('other-tenant', 'u9')).toBe(0);
		expect(await idempotency.purgeUser(null, 'u9')).toBe(2);
		expect(client._getIdemRows().size).toBe(0);
	});

	it('erases both task rows and cached idempotency rows through createForgetStore', async () => {
		const client = mockPgClient();
		const idempotency = createIdempotencyStore(client, { cleanupInterval: 0 });
		const tasks = createTaskRunner(client, {
			...quiet,
			idempotency,
			forgetIdentity: (input) => input?.owner ?? null
		});
		cleaners.push(() => tasks.destroy(), () => idempotency.destroy());

		tasks.register('export', async () => ({ report: 'pii' }));
		await tasks.run('export', {
			input: { owner: { tenantId: 'acme', userId: 'user-7' } },
			idempotencyKey: 'exp-1'
		});

		const forget = createForgetStore({ tasks, idempotency });
		expect(await forget.purgeUser('acme', 'user-7')).toEqual({ tasks: 1, idempotency: 1 });
		expect(client._getTaskRows().size).toBe(0);
		expect(client._getIdemRows().size).toBe(0);
	});

	it('erases globally keyed task results through a tenant-specific purge and keeps other tenant caches', async () => {
		const client = mockPgClient();
		const idempotency = createIdempotencyStore(client, { cleanupInterval: 0 });
		const tasks = createTaskRunner(client, { ...quiet, idempotency, forgetUserId: input => input.userId });
		cleaners.push(() => tasks.destroy(), () => idempotency.destroy());
		tasks.register('export', async () => 'private');
		await tasks.run('export', { input: { userId: 'user-7' }, idempotencyKey: 'exp-1' });
		const other = await idempotency.acquire('other', undefined, { user: 'user-7', tenant: 'beta' });
		await other.commit('other');
		const forget = createForgetStore({ tasks, idempotency });
		await expect(forget.purgeUser('acme', 'user-7')).resolves.toMatchObject({ tasks: 1 });
		expect(client._getTaskRows().size).toBe(0);
		expect([...client._getIdemRows().keys()]).toEqual(['other']);
	});

	it('refuses impossible takeover IDs before querying or touching the breaker', async () => {
		const client = mockPgClient();
		const tasks = createTaskRunner(client, quiet);
		cleaners.push(() => tasks.destroy());
		const query = vi.spyOn(client, 'query');
		expect(await tasks.takeover('bad UUID')).toBe(false);
		expect(query).not.toHaveBeenCalled();
	});

	it('invokes idempotency.acquire with only cacheKey when forgetIdentity returns null', async () => {
		const client = mockPgClient();
		const acquireArgs = [];
		const customStore = {
			async acquire(...args) {
				acquireArgs.push(args);
				return {
					acquired: true,
					async commit() {},
					async abort() {}
				};
			}
		};
		const runner = createTaskRunner(client, {
			...quiet,
			idempotency: customStore,
			forgetIdentity: () => null
		});
		cleaners.push(() => runner.destroy());

		runner.register('anon', async () => 'ok');
		await expect(runner.run('anon', { input: { x: 1 }, idempotencyKey: 'k-anon' })).resolves.toBe('ok');
		expect(acquireArgs).toEqual([['task:anon:k-anon']]);
	});
});

describe('postgres tasks post-commit idempotency slot handling', () => {
	const cleaners = [];

	afterEach(() => {
		while (cleaners.length) cleaners.pop()();
	});

	it('charges a failed Redis ownership read only to the cache breaker', async () => {
		const client = mockPgClient(), redis = mockRedisClient('work:');
		const breaker = createCircuitBreaker({ failureThreshold: 1 });
		const cache = createCircuitBreaker({ failureThreshold: 1 });
		const store = createRedisStore(redis, { breaker: cache });
		const runner = createTaskRunner(client, { ...quiet, idempotency: store, breaker });
		cleaners.push(() => runner.destroy(), () => breaker.destroy(), () => cache.destroy());
		let calls = 0;
		runner.register('work', async () => ++calls);
		vi.spyOn(redis.redis, 'get').mockRejectedValueOnce(new Error('Redis unavailable'));
		await expect(runner.run('work', { idempotencyKey: 'key' })).rejects.toThrow('Redis unavailable');
		expect(cache.state).toBe('broken');
		expect(breaker.state).toBe('healthy');
		expect(client._getTaskRows().size).toBe(0);
		expect(client._getReceiptRows().size).toBe(0);
		expect(await runner.run('work')).toBe(1);
	});

	it('counts failed inserts with a shared Redis breaker and resets on a cache hit', async () => {
		const client = mockPgClient(), redis = mockRedisClient('work:');
		const breaker = createCircuitBreaker({ failureThreshold: 2 });
		const idempotency = createRedisStore(redis, { breaker });
		const runner = createTaskRunner(client, { ...quiet, idempotency, breaker });
		cleaners.push(() => runner.destroy(), () => breaker.destroy());
		let calls = 0;
		runner.register('work', async () => ++calls);
		const run = key => runner.run('work', { idempotencyKey: key });
		const failInsert = async () => {
			client._injectFault({ kind: '40001', match: /^WITH prior_run AS/ });
			await expect(run('refused')).rejects.toMatchObject({ code: '40001' });
		};
		expect(await run('cached')).toBe(1);
		await failInsert();
		expect(breaker.failures).toBe(1);
		expect(await run('cached')).toBe(1);
		expect(breaker.failures).toBe(0);
		await failInsert();
		await failInsert();
		expect(breaker.state).toBe('broken');
		await expect(run('refused')).rejects.toBeInstanceOf(CircuitBrokenError);
		expect(calls).toBe(1);
	});

	it('keeps Redis prefixes independent and restores a receipt on a rejected write', async () => {
		const client = mockPgClient(), redis = mockRedisClient('work:');
		const small = createRedisStore(redis, { keyPrefix: 'first:', maxResultBytes: 1 });
		const other = createRedisStore(redis, { keyPrefix: 'other:' });
		const retry = createRedisStore(redis, { keyPrefix: 'first:' });
		let calls = 0;
		const run = idempotency => {
			const runner = createTaskRunner(client, { ...quiet, idempotency });
			cleaners.push(() => runner.destroy());
			runner.register('work', async () => ({ call: ++calls }));
			return runner.run('work', { idempotencyKey: 'key' });
		};
		const cap = captureRegistered();
		cleaners.push(cap.stop);
		expect(await run(small)).toEqual({ call: 1 });
		expect(cap.records[0].attributes.recorded).toBe(true);
		expect(await run(other)).toEqual({ call: 2 });
		await small.purge('task:work:key');
		expect(await run(retry)).toEqual({ call: 1 });
		expect(calls).toBe(2);
		expect(client._getReceiptRows().size).toBe(0);
	});

	it('rolls back a delayed reservation when the Redis slot has changed hands', async () => {
		const client = mockPgClient(), redis = mockRedisClient('work:');
		const store = createRedisStore(redis);
		const held = Promise.withResolvers(), resume = Promise.withResolvers();
		const delayed = {
			async acquire(...params) {
				const slot = await store.acquire(...params);
				held.resolve();
				await resume.promise;
				return { acquired: slot.acquired, commit: slot.commit, abort: slot.abort };
			}
		};
		const first = createTaskRunner(client, { ...quiet, idempotency: delayed });
		const next = createTaskRunner(client, { ...quiet, idempotency: store });
		cleaners.push(() => first.destroy(), () => next.destroy());
		let calls = 0;
		const work = async () => ++calls;
		first.register('work', work);
		next.register('work', work);
		const args = { idempotencyKey: 'key' };
		const late = first.run('work', args).catch(err => err);
		try {
			await held.promise;
			await store.purge('task:work:key');
			expect(await next.run('work', args)).toBe(1);
		} finally { resume.resolve(); }
		expect(await late).toBeInstanceOf(TaskInFlightError);
		expect(await next.run('work', args)).toBe(1);
		expect(calls).toBe(1);
		expect(client._getTaskRows().size).toBe(1);
		expect(client._getReceiptRows().size).toBe(0);
	});

	it('does not abort the idempotency slot when slot.commit throws IdempotencyResultTooLargeError after durable commit', async () => {
		let now = 100000;
		setRuntimeEnv({ clock: { wallEpoch: () => now } });
		const cap = captureRegistered();
		cleaners.push(resetRuntimeEnv, cap.stop);
		const client = mockPgClient();
		const idempotency = createIdempotencyStore(client, { cleanupInterval: 0, maxResultBytes: 16 });
		const abortCalls = [];
		const wrappedStore = {
			...idempotency,
			async acquire(key, ttlSec, meta) {
				const slot = await idempotency.acquire(key, ttlSec, meta);
				if (!slot.acquired) return slot;
				return {
					...slot,
					async abort() {
						abortCalls.push(key);
						return slot.abort();
					}
				};
			}
		};
		const runner = createTaskRunner(client, { ...quiet, idempotency: wrappedStore });
		cleaners.push(() => runner.destroy(), () => idempotency.destroy());

		let executions = 0;
		runner.register('big', async () => {
			executions += 1;
			return { payload: 'x'.repeat(64) };
		});

		await expect(runner.run('big', { input: null, idempotencyKey: 'k-big' }))
			.resolves.toEqual({ payload: 'x'.repeat(64) });
		expect(cap.ids()).toEqual([EXTENSIONS_ERROR_IDS.POSTGRES_TASKS_RESULT_CACHE]);
		expect(cap.records[0].attributes.recorded).toBe(true);
		expect(JSON.stringify(cap.records)).not.toContain('k-big');

		// Durable task row committed and idempotency slot was NOT aborted.
		expect(executions).toBe(1);
		expect(abortCalls).toEqual([]);
		expect([...client._getTaskRows().values()][0].status).toBe('committed');
		expect(client._getIdemRows().get('task:big:k-big')?.status).toBe('pending');

		// Immediate retry sees the pending slot rather than re-running side effects.
		await expect(runner.run('big', { input: null, idempotencyKey: 'k-big' }))
			.rejects.toBeInstanceOf(TaskInFlightError);
		expect(executions).toBe(1);

		now += 61000;
		const restarted = createTaskRunner(client, { ...quiet, idempotency });
		cleaners.push(() => restarted.destroy());
		restarted.register('big', async () => { executions++; return 'duplicate'; });
		expect(await restarted.run('big', { input: null, idempotencyKey: 'k-big' })).toEqual({ payload: 'x'.repeat(64) });
		expect(executions).toBe(1);
		expect(client._getTaskRows().size).toBe(1);
	});

	it('honors explicit invalidation after a disconnect during receipt deletion', async () => {
		const client = mockPgClient();
		const idempotency = createIdempotencyStore(client, { cleanupInterval: 0 });
		const runner = createTaskRunner(client, { ...quiet, idempotency });
		cleaners.push(() => runner.destroy(), () => idempotency.destroy());
		let calls = 0;
		runner.register('work', async () => ++calls);
		// Force the separate delete after the combined write rolls back.
		client._injectFault({ kind: '40001', match: /^WITH committed AS/ });
		client._injectFault({ kind: '40001', match: /^WITH cached AS .*DELETE FROM svti_tasks_receipts/ });
		client._injectFault({ kind: 'DISCONNECT', match: /^DELETE FROM svti_tasks_receipts/ });
		const run = () => runner.run('work', { idempotencyKey: 'key' });
		expect(await run()).toBe(1);
		expect(client._getReceiptRows().size).toBe(1);
		expect(await run()).toBe(1);
		await idempotency.purge('task:work:key');
		expect(await run()).toBe(2);
		expect(client._getReceiptRows().size).toBe(0);
	});

	it('bounds an uncached result by the original row TTL counted from commit', async () => {
		let now = 100000;
		setRuntimeEnv({ clock: { wallEpoch: () => now } });
		const client = mockPgClient();
		const idempotency = createIdempotencyStore(client, { cleanupInterval: 0, maxResultBytes: 1 });
		const first = createTaskRunner(client, { ...quiet, idempotency, rowTtl: 10 });
		const peer = createTaskRunner(client, { ...quiet, idempotency });
		cleaners.push(resetRuntimeEnv, captureRegistered().stop, () => first.destroy(), () => peer.destroy(), () => idempotency.destroy());
		first.register('slow', async () => { now += 15000; return 'original'; });
		peer.register('slow', async () => 'new');
		const args = { idempotencyKey: 'ttl', traceContext: { traceparent: TRACE_A } };
		expect(await first.run('slow', args)).toBe('original');
		await idempotency.purge('task:slow:ttl');
		now += 9000;
		expect(await peer.run('slow', args)).toBe('original');
		await idempotency.purge('task:slow:ttl');
		now += 1000;
		expect(await peer.run('slow', args)).toBe('new');
		expect(client._getTaskRows().size).toBe(2);
	});

	it('keeps fallback receipts separate for reused keys across task owners', async () => {
		const client = mockPgClient();
		const idempotency = createIdempotencyStore(client, { cleanupInterval: 0, maxResultBytes: 1 });
		const runner = createTaskRunner(client, { ...quiet, idempotency, forgetIdentity: input => input });
		const cap = captureRegistered();
		cleaners.push(cap.stop, () => runner.destroy(), () => idempotency.destroy());
		let calls = 0;
		runner.register('work', async ({ input }) => ({ ...input, call: ++calls }));
		async function run(tenantId, userId) {
			// A later acquisition after a failed write sees no cached result.
			await idempotency.purge('task:work:reused');
			return runner.run('work', { input: { tenantId, userId }, idempotencyKey: 'reused' });
		}
		const alice = await run('acme', 'alice');
		const bob = await run('acme', 'bob');
		const other = await run('other', 'alice');
		expect(await run('acme', 'alice')).toEqual(alice);
		expect(await run('acme', 'bob')).toEqual(bob);
		expect(await run('other', 'alice')).toEqual(other);
		expect(calls).toBe(3);
		expect(await runner.purgeUser('acme', 'alice')).toBe(2);
		expect(await run('acme', 'alice')).toMatchObject({ call: 4 });
		expect(await run('other', 'alice')).toEqual(other);
	});

	it('does not abort the idempotency slot when slot.commit throws IdempotencyLeaseLostError after durable commit', async () => {
		const client = mockPgClient();
		const abort = vi.fn(async () => {});
		const fakeStore = {
			async acquire(key) {
				return {
					acquired: true,
					async commit() { throw new IdempotencyLeaseLostError(key); },
					abort
				};
			}
		};
		const runner = createTaskRunner(client, { ...quiet, idempotency: fakeStore });
		cleaners.push(() => runner.destroy());

		runner.register('work', async () => ({ done: true }));

		await expect(runner.run('work', { input: null, idempotencyKey: 'k-lost' }))
			.resolves.toEqual({ done: true });
		expect(abort).not.toHaveBeenCalled();
		expect([...client._getTaskRows().values()][0].status).toBe('committed');
	});

	it('preserves the original task error when slot.abort fails', async () => {
		const client = mockPgClient();
		const abort = vi.fn(async () => {
			throw new Error('idempotency backend unavailable');
		});
		const fakeStore = {
			async acquire() {
				return {
					acquired: true,
					async commit() {},
					abort
				};
			}
		};
		const runner = createTaskRunner(client, { ...quiet, idempotency: fakeStore });
		cleaners.push(() => runner.destroy());

		const originalError = Object.assign(new Error('payment declined'), { code: 'E_DECLINED' });
		runner.register('charge', async () => { throw originalError; });

		await expect(runner.run('charge', { input: null, idempotencyKey: 'k-fail' }))
			.rejects.toBe(originalError);
		expect(abort).toHaveBeenCalledTimes(1);
	});

	it.each([false, true])('uses exactly three statements for a fresh paired run (shared breaker: %s)', async shared => {
		const client = mockPgClient();
		const breaker = shared ? createCircuitBreaker({ failureThreshold: 2 }) : undefined;
		const idempotency = createIdempotencyStore(client, { cleanupInterval: 0, breaker });
		const runner = createTaskRunner(client, { ...quiet, idempotency, breaker });
		cleaners.push(() => runner.destroy(), () => idempotency.destroy(), () => breaker?.destroy());
		await runner.ready();
		await idempotency.ready();
		const queries = [];
		const query = client.query.bind(client);
		client.query = (config, values) => {
			queries.push(config);
			return query(config, values);
		};
		let encodes = 0;
		const output = { toJSON() { return { value: ++encodes }; } };
		runner.register('work', async () => output);

		const value = await runner.run('work', { idempotencyKey: 'three' });

		expect(value).toBe(output);
		expect(encodes).toBe(1);
		expect(queries).toHaveLength(3);
		expect(queries.map(config => config.name ?? config.text)).toEqual([
			expect.stringMatching(/^idem_acquire_/),
			expect.stringMatching(/^tasks_retry_/),
			expect.stringMatching(/^WITH committed AS/)
		]);
		expect(queries.some(config => config.name?.startsWith('tasks_commit_'))).toBe(false);
		expect([...client._getTaskRows().values()]).toHaveLength(1);
		expect(client._getIdemRows().get('task:work:three')).toMatchObject({ status: 'committed', result: { value: 1 } });
		expect(client._getReceiptRows().size).toBe(0);
	});

	it('commits once when local capacity refuses the combined statement', async () => {
		const client = mockPgClient();
		const idempotency = createIdempotencyStore(client, { cleanupInterval: 0 });
		const runner = createTaskRunner(client, { ...quiet, idempotency });
		cleaners.push(() => runner.destroy(), () => idempotency.destroy());
		await runner.ready();
		await idempotency.ready();
		let calls = 0;
		runner.register('work', async () => ++calls);
		const query = client.query.bind(client);
		client.query = (config, values) => {
			if (config.text?.startsWith('WITH committed AS')) {
				return Promise.reject(Object.assign(new Error('local capacity'), { code: 'PG_CAPACITY_EXCEEDED' }));
			}
			return query(config, values);
		};

		expect(await runner.run('work', { idempotencyKey: 'capacity' })).toBe(1);
		expect(await runner.run('work', { idempotencyKey: 'capacity' })).toBe(1);
		expect(calls).toBe(1);
		expect([...client._getTaskRows().values()]).toHaveLength(1);
		expect([...client._getTaskRows().values()][0].status).toBe('committed');
	});

	it.each(['separate pool', 'distinct breakers', 'zero TTL'])('keeps the separate commit protocol for %s', async boundary => {
		const client = mockPgClient();
		const cacheClient = boundary === 'separate pool' ? mockPgClient() : client;
		const taskBreaker = boundary === 'distinct breakers' ? createCircuitBreaker({ failureThreshold: 2 }) : undefined;
		const cacheBreaker = boundary === 'distinct breakers' ? createCircuitBreaker({ failureThreshold: 2 }) : undefined;
		const store = createIdempotencyStore(cacheClient, { cleanupInterval: 0, breaker: cacheBreaker });
		const idempotency = boundary === 'zero TTL' ? {
			...store,
			acquire(key, _ttl, meta) { return store.acquire(key, 0, meta); }
		} : store;
		const runner = createTaskRunner(client, { ...quiet, idempotency, breaker: taskBreaker });
		cleaners.push(() => runner.destroy(), () => store.destroy(), () => taskBreaker?.destroy(), () => cacheBreaker?.destroy());
		await runner.ready();
		await store.ready();
		const queries = [];
		for (const current of new Set([client, cacheClient])) {
			const query = current.query.bind(current);
			current.query = (config, values) => {
				queries.push(config);
				return query(config, values);
			};
		}
		let calls = 0;
		runner.register('work', async () => ++calls);

		expect(await runner.run('work', { idempotencyKey: 'boundary' })).toBe(1);

		expect(queries.filter(config => config.text?.startsWith('WITH committed AS'))).toHaveLength(0);
		expect(queries.filter(config => config.name?.startsWith('tasks_commit_'))).toHaveLength(1);
		if (boundary === 'zero TTL') {
			expect(queries.filter(config => config.name?.startsWith('idem_discard_'))).toHaveLength(1);
			expect(await runner.run('work', { idempotencyKey: 'boundary' })).toBe(2);
		} else {
			expect(queries.some(config => config.name?.startsWith('idem_commit_') || config.text?.startsWith('WITH cached AS'))).toBe(true);
			expect(await runner.run('work', { idempotencyKey: 'boundary' })).toBe(1);
		}
		expect(calls).toBe(boundary === 'zero TTL' ? 2 : 1);
	});

	it('does not retry the task write after an ambiguous combined-statement failure', async () => {
		const client = mockPgClient();
		const idempotency = createIdempotencyStore(client, { cleanupInterval: 0 });
		const runner = createTaskRunner(client, { ...quiet, idempotency });
		cleaners.push(() => runner.destroy(), () => idempotency.destroy());
		await runner.ready();
		await idempotency.ready();
		let calls = 0;
		runner.register('work', async () => ++calls);
		const query = vi.spyOn(client, 'query');
		client._injectFault({ kind: 'DISCONNECT', match: /^WITH committed AS/ });

		await expect(runner.run('work', { idempotencyKey: 'ambiguous' })).rejects.toThrow();

		expect(query.mock.calls.filter(([config]) => config.text?.startsWith('WITH committed AS'))).toHaveLength(1);
		expect(query.mock.calls.filter(([config]) => config.name?.startsWith('tasks_commit_'))).toHaveLength(0);
		expect(calls).toBe(1);
	});
});

describe('postgres tasks retry backoff fence liveness and destroy cancellation', () => {
	let client;
	let runner;

	beforeEach(() => {
		vi.useFakeTimers();
		setRuntimeEnv({ clock: { monotonic: () => Date.now(), now: () => Date.now() } });
		client = mockPgClient();
	});

	afterEach(() => {
		runner?.destroy();
		runner = null;
		resetRuntimeEnv();
		vi.useRealTimers();
	});

	it('keeps the fence alive during retry backoff longer than fenceTtl so recovery sweeps do not reclaim it', async () => {
		const query = vi.spyOn(client, 'query');
		runner = createTaskRunner(client, {
			...quiet,
			fenceTtl: 1,
			heartbeatInterval: 100
		});
		const sql = createTaskSql({
			client,
			table: 'svti_tasks',
			fenceTtl: 1,
			rowTtl: 3600,
			autoMigrate: true
		});

		let attempts = 0;
		runner.register('flaky', async ({ attempt }) => {
			attempts += 1;
			if (attempt === 1) throw new Error('transient');
			return 'recovered';
		}, {
			retry: { maxAttempts: 2, backoff: () => 2500 }
		});

		const runPromise = runner.run('flaky', { input: null });

		// Advance past fenceTtl (1000ms) while still inside the 2500ms backoff.
		await vi.advanceTimersByTimeAsync(1500);
		expect(attempts).toBe(1);

		const heartbeats = query.mock.calls.filter(([cfg]) => cfg?.name?.startsWith('tasks_heartbeat_'));
		expect(heartbeats.length).toBeGreaterThanOrEqual(10);

		// A concurrent recovery sweep must not reclaim the sleeping task.
		const reclaimed = await sql.reclaimStuck(10, ['flaky']);
		expect(reclaimed).toEqual([]);

		// Finish backoff and allow attempt 2 to commit.
		await vi.advanceTimersByTimeAsync(1100);
		await expect(runPromise).resolves.toBe('recovered');
		expect(attempts).toBe(2);
		expect([...client._getTaskRows().values()][0]).toMatchObject({ status: 'committed', attempts: 2 });
	});

	it('aborts retry backoff immediately when the fence is stolen mid-backoff', async () => {
		const fenceProvider = {
			acquire: vi.fn(async () => true),
			heartbeat: vi.fn(async () => true),
			release: vi.fn(async () => {})
		};
		runner = createTaskRunner(client, {
			...quiet,
			fence: fenceProvider,
			fenceTtl: 1,
			heartbeatInterval: 100,
			awaitPollInterval: 20,
			awaitTimeout: 200
		});

		let attempts = 0;
		runner.register('flaky', async () => {
			attempts += 1;
			throw new Error('attempt 1 failed');
		}, {
			retry: { maxAttempts: 3, backoff: () => 30000 }
		});

		const outcome = runner.run('flaky', { input: null }).catch((err) => err);

		// Let attempt 1 fail and enter backoff, with at least one healthy heartbeat.
		await vi.advanceTimersByTimeAsync(150);
		expect(attempts).toBe(1);
		expect(fenceProvider.heartbeat).toHaveBeenCalled();

		// Simulate another worker taking over and committing the row during backoff.
		const row = [...client._getTaskRows().values()][0];
		row.fence = 'successor-fence';
		row.status = 'committed';
		row.result = { winner: 'successor' };
		fenceProvider.heartbeat.mockResolvedValue(false);

		// Next heartbeat detects fence loss and wakes backoff immediately (well before 30s).
		await vi.advanceTimersByTimeAsync(150);
		expect(await outcome).toEqual({ winner: 'successor' });
		expect(attempts).toBe(1);
	});

	it('cancels retry backoff timer and stops heartbeat immediately on destroy()', async () => {
		const query = vi.spyOn(client, 'query');
		runner = createTaskRunner(client, {
			...quiet,
			fenceTtl: 1,
			heartbeatInterval: 100
		});

		let attempts = 0;
		runner.register('flaky', async () => {
			attempts += 1;
			throw new Error('retry me');
		}, {
			retry: { maxAttempts: 3, backoff: () => 60000 }
		});

		const outcome = runner.run('flaky', { input: null }).catch((err) => err);
		await vi.advanceTimersByTimeAsync(150);
		expect(attempts).toBe(1);

		const heartbeatsBeforeDestroy = query.mock.calls.filter(([cfg]) => cfg?.name?.startsWith('tasks_heartbeat_')).length;
		runner.destroy();

		const err = await outcome;
		expect(err).toMatchObject({ code: 'TASK_RUNNER_DESTROYED', message: 'task runner destroyed' });
		expect(vi.getTimerCount()).toBe(0);

		await vi.advanceTimersByTimeAsync(70000);
		const heartbeatsAfterDestroy = query.mock.calls.filter(([cfg]) => cfg?.name?.startsWith('tasks_heartbeat_')).length;
		expect(heartbeatsAfterDestroy).toBe(heartbeatsBeforeDestroy);
		expect(attempts).toBe(1);
	});

	it('cancels await() poll timer immediately on destroy()', async () => {
		runner = createTaskRunner(client, {
			...quiet,
			awaitPollInterval: 5000,
			awaitTimeout: 60000
		});

		const taskId = await runner.enqueue('pending-job', { input: null });
		const waiting = runner.await(taskId).catch((err) => err);
		await vi.advanceTimersByTimeAsync(10);

		runner.destroy();
		const err = await waiting;
		expect(err).toMatchObject({ code: 'TASK_RUNNER_DESTROYED', message: 'task runner destroyed' });
		expect(vi.getTimerCount()).toBe(0);
	});

	it('does not increment retry metrics or invoke backoff when already destroyed before retry', async () => {
		const retryCount = { inc: vi.fn() };
		const noopMetric = { inc: vi.fn(), observe: vi.fn(), set: vi.fn() };
		const metrics = {
			counter: (name) => (name === 'tasks_retried_total' ? retryCount : noopMetric),
			gauge: () => noopMetric,
			histogram: () => noopMetric
		};
		const backoff = vi.fn(() => 500);
		let rejectHandler;
		runner = createTaskRunner(client, {
			...quiet,
			fenceTtl: 1,
			heartbeatInterval: 100,
			metrics
		});

		let attempts = 0;
		runner.register('work', async () => {
			attempts += 1;
			return new Promise((_, reject) => { rejectHandler = reject; });
		}, {
			retry: { maxAttempts: 3, backoff }
		});

		const outcome = runner.run('work', { input: null }).catch((err) => err);
		await vi.advanceTimersByTimeAsync(10);
		expect(attempts).toBe(1);

		runner.destroy();
		rejectHandler(new Error('failed after destroy'));

		const err = await outcome;
		expect(err).toMatchObject({ code: 'TASK_RUNNER_DESTROYED', message: 'task runner destroyed' });
		expect(retryCount.inc).not.toHaveBeenCalled();
		expect(backoff).not.toHaveBeenCalled();
		expect(attempts).toBe(1);
		expect(vi.getTimerCount()).toBe(0);
	});

	it('aborts with TASK_RUNNER_DESTROYED when destroyed while external fence heartbeat finish is pending after backoff', async () => {
		let resolveHeartbeat;
		const fenceProvider = {
			acquire: vi.fn(async () => true),
			heartbeat: vi.fn(() => new Promise((resolve) => { resolveHeartbeat = resolve; })),
			release: vi.fn(async () => {})
		};
		runner = createTaskRunner(client, {
			...quiet,
			fence: fenceProvider,
			fenceTtl: 1,
			heartbeatInterval: 100
		});

		let attempts = 0;
		runner.register('work', async () => {
			attempts += 1;
			throw new Error('transient');
		}, {
			retry: { maxAttempts: 3, backoff: () => 150 }
		});

		const outcome = runner.run('work', { input: null }).catch((err) => err);

		// Advance past heartbeatInterval (100ms) and backoff (150ms) so heartbeat is
		// in-flight and runRegisteredTask is awaiting lease.heartbeat.finish().
		await vi.advanceTimersByTimeAsync(160);
		expect(attempts).toBe(1);
		expect(fenceProvider.heartbeat).toHaveBeenCalledTimes(1);

		runner.destroy();
		const err = await outcome;
		expect(err).toMatchObject({ code: 'TASK_RUNNER_DESTROYED', message: 'task runner destroyed' });
		expect(attempts).toBe(1);
		expect(vi.getTimerCount()).toBe(0);

		resolveHeartbeat(true);
		await vi.advanceTimersByTimeAsync(1000);
		expect(attempts).toBe(1);
		expect(vi.getTimerCount()).toBe(0);
	});

	it('reports TASK_RUNNER_DESTROYED when fence loss and destroy occur on the same tick during backoff', async () => {
		let resolveHeartbeat;
		const fenceProvider = {
			acquire: vi.fn(async () => true),
			heartbeat: vi.fn(() => new Promise((resolve) => { resolveHeartbeat = resolve; })),
			release: vi.fn(async () => {})
		};
		runner = createTaskRunner(client, {
			...quiet,
			fence: fenceProvider,
			fenceTtl: 1,
			heartbeatInterval: 100
		});

		let attempts = 0;
		runner.register('work', async () => {
			attempts += 1;
			throw new Error('transient');
		}, {
			retry: { maxAttempts: 3, backoff: () => 5000 }
		});

		const outcome = runner.run('work', { input: null }).catch((err) => err);
		await vi.advanceTimersByTimeAsync(120);
		expect(attempts).toBe(1);

		// Fence loss resolves, and destroy() runs on the same tick before backoff resumes.
		resolveHeartbeat(false);
		runner.destroy();

		const err = await outcome;
		expect(err).toMatchObject({ code: 'TASK_RUNNER_DESTROYED', message: 'task runner destroyed' });
		expect(attempts).toBe(1);
		expect(vi.getTimerCount()).toBe(0);
	});
});

describe('postgres tasks rearmAttempt status guard', () => {
	it('includes status = running in SQL and refuses to rearm committed or failed rows', async () => {
		const client = mockPgClient();
		const queries = [];
		const rawQuery = client.query.bind(client);
		client.query = (config, values) => {
			queries.push(config);
			return rawQuery(config, values);
		};
		const sql = createTaskSql({
			client,
			table: 'svti_tasks',
			fenceTtl: 30,
			rowTtl: 3600,
			autoMigrate: true
		});
		await sql.ensureTable();

		const stamp = { version: null, tenantId: null, userId: null };
		const id1 = '11111111-1111-4111-8111-111111111111';
		const fence1 = 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa';
		const fence2 = 'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb';
		const fence3 = 'cccccccc-cccc-4ccc-8ccc-cccccccccccc';

		await sql.insertAttempt(id1, 'job', 'null', null, fence1, null, stamp, null);

		// While running with matching fence, rearm succeeds.
		expect(await sql.rearmAttempt(id1, fence1, fence2, 2)).toBe(true);
		const rearmSql = queries.find((q) => q?.name === 'tasks_rearm_svti_tasks');
		expect(rearmSql?.text).toContain("AND status = 'running'");
		expect(client._getTaskRows().get(id1)).toMatchObject({ fence: fence2, attempts: 2, status: 'running' });

		// Once committed (with the same fence), rearm must refuse.
		expect(await sql.commitRow(id1, fence2, '{"ok":true}')).toBe(true);
		expect(await sql.rearmAttempt(id1, fence2, fence3, 3)).toBe(false);
		expect(client._getTaskRows().get(id1)).toMatchObject({ fence: fence2, attempts: 2, status: 'committed' });

		// Once failed (with the same fence), rearm must also refuse.
		const id2 = '22222222-2222-4222-8222-222222222222';
		await sql.insertAttempt(id2, 'job', 'null', null, fence1, null, stamp, null);
		expect(await sql.failRow(id2, fence1, new Error('boom'))).toBe(true);
		expect(await sql.rearmAttempt(id2, fence1, fence2, 2)).toBe(false);
		expect(client._getTaskRows().get(id2)).toMatchObject({ fence: fence1, attempts: 1, status: 'failed' });
	});
});

describe('postgres tasks await() UUID validation and circuit breaker', () => {
	const cleaners = [];

	afterEach(() => {
		while (cleaners.length) cleaners.pop()();
	});

	it('rejects malformed non-UUID taskId before touching storage or the circuit breaker', async () => {
		const client = mockPgClient();
		const querySpy = vi.spyOn(client, 'query');
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10000 });
		const runner = createTaskRunner(client, { ...quiet, breaker });
		cleaners.push(() => runner.destroy(), () => breaker.destroy());
		await runner.ready();
		querySpy.mockClear();

		for (const badId of ['not-a-uuid', '12345', '00000000-0000-0000-0000-00000000000g', '11111111-1111-4111-8111-11111111111']) {
			await expect(runner.await(badId)).rejects.toThrow('valid UUID');
		}
		expect(querySpy).not.toHaveBeenCalled();
		expect(breaker.failures).toBe(0);
		expect(breaker.state).toBe('healthy');
	});

	it('routes await() reads through withBreaker so an open breaker fails fast and query errors trip it', async () => {
		const client = mockPgClient();
		const breaker = createCircuitBreaker({ failureThreshold: 2, resetTimeout: 30000 });
		const runner = createTaskRunner(client, { ...quiet, breaker });
		cleaners.push(() => runner.destroy(), () => breaker.destroy());
		await runner.ready();

		const taskId = '11111111-1111-4111-8111-111111111111';
		const rawQuery = client.query.bind(client);
		let readCalls = 0;
		client.query = (config, values) => {
			if (config?.name?.startsWith('tasks_read_')) {
				readCalls += 1;
				return Promise.reject(new Error('connection reset'));
			}
			return rawQuery(config, values);
		};

		await expect(runner.await(taskId)).rejects.toThrow('connection reset');
		expect(breaker.failures).toBe(1);
		await expect(runner.await(taskId)).rejects.toThrow('connection reset');
		expect(breaker.state).toBe('broken');

		// While broken, await() fails fast without issuing another SQL read.
		const callsBeforeBroken = readCalls;
		await expect(runner.await(taskId)).rejects.toBeInstanceOf(CircuitBrokenError);
		expect(readCalls).toBe(callsBeforeBroken);
	});
});

describe('postgres tasks worker-thread requestId and traceContext forwarding', () => {
	let tempDir;
	let contextWorkerUrl;
	let retryContextWorkerUrl;
	const cleaners = [];

	beforeAll(() => {
		tempDir = mkdtempSync(join(tmpdir(), 'svti-task-worker-ctx-'));
		const ctxFile = join(tempDir, 'ctx-echo.mjs');
		writeFileSync(ctxFile, [
			'export default async function handler(ctx) {',
			'\treturn {',
			'\t\tinput: ctx.input,',
			'\t\tidempotencyKey: ctx.idempotencyKey ?? null,',
			'\t\trequestId: ctx.requestId,',
			'\t\ttraceContext: ctx.traceContext,',
			'\t\tattempt: ctx.attempt',
			'\t};',
			'}'
		].join('\n'));
		contextWorkerUrl = pathToFileURL(ctxFile);

		const retryFile = join(tempDir, 'ctx-retry.mjs');
		writeFileSync(retryFile, [
			'export default async function handler(ctx) {',
			'\tif (ctx.attempt < 2) throw new Error("retry once");',
			'\treturn {',
			'\t\trequestId: ctx.requestId,',
			'\t\ttraceContext: ctx.traceContext,',
			'\t\tattempt: ctx.attempt',
			'\t};',
			'}'
		].join('\n'));
		retryContextWorkerUrl = pathToFileURL(retryFile);
	});

	afterEach(() => {
		while (cleaners.length) cleaners.pop()();
	});

	afterAll(() => {
		if (tempDir) rmSync(tempDir, { recursive: true, force: true });
	});

	it('forwards explicit requestId and traceContext to worker handlers on run()', async () => {
		const client = mockPgClient();
		const runner = createTaskRunner(client, quiet);
		cleaners.push(() => runner.destroy());
		runner.register('ctx', null, { worker: contextWorkerUrl });

		const result = await runner.run('ctx', {
			input: { v: 1 },
			idempotencyKey: 'k-ctx',
			requestId: 'req-worker-1',
			traceContext: { traceparent: TRACE_A, tracestate: 'vendor=ok' }
		});

		expect(result).toEqual({
			input: { v: 1 },
			idempotencyKey: 'k-ctx',
			requestId: 'req-worker-1',
			traceContext: { traceparent: TRACE_A, tracestate: 'vendor=ok' },
			attempt: 1
		});
	});

	it('forwards platform requestId and traceContext and defaults absent values to null', async () => {
		const client = mockPgClient();
		const runner = createTaskRunner(client, quiet);
		cleaners.push(() => runner.destroy());
		runner.register('ctx', null, { worker: contextWorkerUrl });

		const withPlatform = await runner.run('ctx', {
			input: null,
			platform: { requestId: 'req-plat-2', traceContext: { traceparent: TRACE_B } }
		});
		expect(withPlatform.requestId).toBe('req-plat-2');
		expect(withPlatform.traceContext).toEqual({ traceparent: TRACE_B });

		const withoutContext = await runner.run('ctx', { input: null });
		expect(withoutContext.requestId).toBeNull();
		expect(withoutContext.traceContext).toBeNull();
	});

	it('preserves requestId and traceContext across background dispatch and worker retries', async () => {
		const client = mockPgClient();
		const runner = createTaskRunner(client, {
			recoveryInterval: 0,
			cleanupInterval: 0,
			dispatchInterval: 15
		});
		cleaners.push(() => runner.destroy());
		runner.register('retry-ctx', null, {
			worker: retryContextWorkerUrl,
			retry: { maxAttempts: 2, backoff: () => 0 }
		});

		const taskId = await runner.enqueue('retry-ctx', {
			input: null,
			requestId: 'req-bg-3',
			traceContext: { traceparent: TRACE_A, tracestate: 'k=v' }
		});

		const result = await runner.await(taskId, { timeout: 5000, pollInterval: 15 });
		expect(result).toEqual({
			requestId: 'req-bg-3',
			traceContext: { traceparent: TRACE_A, tracestate: 'k=v' },
			attempt: 2
		});
	});
});
