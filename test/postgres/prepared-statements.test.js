import { describe, it, expect, vi } from 'vitest';
import { readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createPgClient } from '../../src/postgres/index.js';
import { createAlarmStore } from '../../src/postgres/alarm-store.js';
import { createIdempotencyStore } from '../../src/postgres/idempotency.js';
import { createJobQueue } from '../../src/postgres/jobs.js';
import { createReplay } from '../../src/postgres/replay.js';
import { createTaskSql } from '../../src/postgres/_tasks-sql.js';
import { createMetrics } from '../../src/prometheus/index.js';
import { assertSafeTableName } from '../../src/shared/pg-migrate.js';
import { withTransaction } from '../../src/shared/pg-tx.js';
import { mockPgClient } from '../../src/testing/mock-pg.js';
import { mockPlatform } from '../helpers/mock-platform.js';

const MAX_TABLE_NAME_BYTES = 42;
const PG_MAX_IDENTIFIER_BYTES = 63;

function recordStatementNames(client) {
	const names = new Set();
	const rawQuery = client.query.bind(client);
	client.query = (input, ...rest) => {
		if (input && typeof input === 'object' && typeof input.name === 'string') {
			names.add(input.name);
		}
		return rawQuery(input, ...rest);
	};
	const rawConnect = client.connect.bind(client);
	client.connect = async (...args) => {
		const conn = await rawConnect(...args);
		const rawConnQuery = conn.query.bind(conn);
		conn.query = (input, ...rest) => {
			if (input && typeof input === 'object' && typeof input.name === 'string') {
				names.add(input.name);
			}
			return rawConnQuery(input, ...rest);
		};
		return conn;
	};
	return names;
}

async function exerciseAllStores(table) {
	const client = mockPgClient();
	const names = recordStatementNames(client);
	const platform = mockPlatform();

	// Alarm store: all 12 prepared statements including paginated executions after cursor
	const alarmClient = {
		query: async (input) => {
			if (input && typeof input === 'object' && typeof input.name === 'string') {
				names.add(input.name);
				if (input.name.startsWith('alarm_reserve_')) return { rows: [{ generation: '1' }], rowCount: 1 };
				if (input.name.startsWith('alarm_claim_')) return { rows: [{ attempt: '1', available: true, present: false }], rowCount: 1 };
			}
			return { rows: [], rowCount: 1 };
		}
	};
	const alarms = createAlarmStore(alarmClient, { table, autoMigrate: false });
	const gen = await alarms.nextGeneration('room:1');
	await alarms.set('room:1', Date.now() + 1000, { tenantId: 't1' }, gen);
	await alarms.get('room:1');
	await alarms.due(Date.now() + 2000);
	const claimed = await alarms.claim('room:1', gen);
	await alarms.getExecution('room:1', gen);
	await alarms.executions({ limit: 5 });
	await alarms.executions({ limit: 5, after: { topic: 'room:1', generation: gen } });
	await alarms.fail('room:1', gen, claimed.attempt, { errorClass: 'handler', failedAt: Date.now() });
	await alarms.requeue('room:1', gen, claimed.attempt, { at: Date.now() + 5000 });
	const claimed2 = await alarms.claim('room:1', gen);
	await alarms.complete('room:1', gen, claimed2.attempt);
	await alarms.delete('room:2', gen);
	await alarms.destroy();

	// Idempotency store: acquire, read, commit, discard (ttl 0), abort, purge, purgeUser
	const idem = createIdempotencyStore(client, { table, autoMigrate: false, cleanupInterval: 0 });
	const s1 = await idem.acquire('k1', 60, { user: 'u1', tenant: 't1' });
	await idem.acquire('k1'); // pending read
	await s1.commit({ ok: true });
	const s2 = await idem.acquire('k2', 0);
	await s2.commit({ discard: true });
	const s3 = await idem.acquire('k3', 60);
	await s3.abort();
	await idem.purge('k1');
	await idem.purgeUser('t1', 'u1');
	idem.destroy();

	// Job queue: enqueue (plain + traced), claim, complete/fail/extend across shapes, pending
	for (const withMetrics of [false, true]) {
		const metrics = withMetrics ? createMetrics() : undefined;
		const jobs = createJobQueue(client, { table, autoMigrate: false, metrics });
		await jobs.enqueue('q1', { a: 1 }, { traceContext: null });
		await jobs.enqueue('q1', { a: 2 }, {
			traceContext: { traceparent: '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01' }
		});
		await jobs.pending('q1');
		await jobs.pending();
		const batch = await jobs.claim('q1', { batchSize: 2 });
		if (batch.length === 2) {
			await jobs.extend(batch[0], 1000);
			await jobs.extend(batch, 1000);
			await jobs.extend([batch[0], { id: batch[0].id, claimToken: '00000000-0000-4000-8000-000000000000' }], 1000);
			await jobs.fail(batch[0]);
			await jobs.fail(batch);
			await jobs.fail([batch[0], { id: batch[0].id, claimToken: '00000000-0000-4000-8000-000000000000' }]);
			const batch2 = await jobs.claim('q1', { batchSize: 2 });
			if (batch2.length === 2) {
				await jobs.complete(batch2[0]);
				await jobs.complete(batch2);
				await jobs.complete([batch2[0], { id: batch2[0].id, claimToken: '00000000-0000-4000-8000-000000000000' }]);
			}
		}
		jobs.destroy();
	}

	// Replay store: publish, publishBatch, seq, since, gap, currentEpoch, resumeHook (currentEpochs), trim, caller trim, evict
	const replay = createReplay(client, { table, autoMigrate: false, cleanupInterval: 0, size: 1, maxTopics: 1, ttlSeconds: 3600 });
	await replay.publish(platform, 't-a', 'ev', { n: 1 });
	await replay.publish(platform, 't-a', 'ev', { n: 2 }); // triggers trimTopicTo
	await replay.publish(platform, 't-caller', 'ev', { n: 1 }, { seq: 1 }); // triggers trimCallerTopic + enforceMaxTopics
	await replay.publishBatch(platform, [{ topic: 't-b', event: 'ev', data: { n: 1 } }]);
	await replay.currentEpoch('t-vacant');
	const resume = replay.resumeHook();
	await resume({}, { topics: { 't-a': { seq: 0, epoch: 1 }, 't-b': { seq: 0, epoch: 1 } }, reqId: 'r1' }, platform);
	await replay.seq('t-a'); // stamps _used
	await replay.seq('t-a'); // cached without _used
	await replay.since('t-b', 0); // stamps _used
	await replay.since('t-b', 0); // cached without _used
	await replay.gap('t-c', 1); // replay_fill + _used
	await replay.gap('t-c', 1); // replay_fill without _used
	replay.destroy();

	// Task SQL helper: every prepared statement including traced, fenced, receipts, claim, reclaim, erasure
	const taskSql = createTaskSql({ client, table, fenceTtl: 30, rowTtl: 3600, autoMigrate: false });
	const trace = { traceparent: '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01', tracestate: 'k=v' };
	const legacyStamp = { version: null, tenantId: null, userId: null };
	const fencedStamp = { version: 1, tenantId: 'ten1', userId: 'usr1' };
	await taskSql.insertAttempt('00000000-0000-4000-8000-000000000001', 'job', '{}', null, null, null, legacyStamp, null);
	await taskSql.insertAttempt('00000000-0000-4000-8000-000000000002', 'job', '{}', null, null, null, fencedStamp, null);
	await taskSql.insertAttempt('00000000-0000-4000-8000-000000000003', 'job', '{}', null, null, null, legacyStamp, trace);
	await taskSql.insertAttempt('00000000-0000-4000-8000-000000000004', 'job', '{}', null, null, null, fencedStamp, trace);
	await taskSql.insertPending('00000000-0000-4000-8000-000000000005', 'job', '{}', null, null, legacyStamp, null);
	await taskSql.insertPending('00000000-0000-4000-8000-000000000006', 'job', '{}', null, null, fencedStamp, trace);
	await taskSql.rearmAttempt('00000000-0000-4000-8000-000000000001', 'f1', 'f2', 2);
	await taskSql.heartbeatFence('00000000-0000-4000-8000-000000000001', 'f2', 1000);
	await taskSql.commitRow('00000000-0000-4000-8000-000000000001', 'f2', '{}');
	await taskSql.failRow('00000000-0000-4000-8000-000000000002', 'f1', new Error('boom'));
	await taskSql.readRow('00000000-0000-4000-8000-000000000001');
	await taskSql.pendingStats();
	await taskSql.expireFence('00000000-0000-4000-8000-000000000003');
	await taskSql.insertReceiptTask('s1', '00000000-0000-4000-8000-000000000007', 'job', '{}', 'ik1', null, legacyStamp, null, 60000);
	await taskSql.insertReceiptTask('s2', '00000000-0000-4000-8000-000000000008', 'job', '{}', 'ik2', null, fencedStamp, trace, 60000);
	await taskSql.readReceipt('s1');
	await taskSql.claimPending(5, ['job']);
	await taskSql.reclaimStuck(5, ['job']);
	await taskSql.deleteByUser('usr1');
	await taskSql.deleteByIdentity({ tenantId: 'ten1', userId: 'usr1' });
	await taskSql.deleteByIdentity({ tenantId: null, userId: 'usr1' });

	return names;
}

describe('PostgreSQL prepared statement identifier limits', () => {
	it('keeps every prepared statement name within 63 UTF-8 bytes and unique across 42-byte tables sharing a 37-char prefix', async () => {
		const prefix = 'a'.repeat(37);
		const tableA = prefix + '_one1';
		const tableB = prefix + '_two2';
		expect(Buffer.byteLength(tableA, 'utf8')).toBe(MAX_TABLE_NAME_BYTES);
		expect(Buffer.byteLength(tableB, 'utf8')).toBe(MAX_TABLE_NAME_BYTES);
		expect(() => assertSafeTableName(tableA, 'test')).not.toThrow();
		expect(() => assertSafeTableName(tableB, 'test')).not.toThrow();
		expect(() => assertSafeTableName('a'.repeat(MAX_TABLE_NAME_BYTES + 1), 'test')).toThrow();

		const namesA = await exerciseAllStores(tableA);
		const namesB = await exerciseAllStores(tableB);

		// Sanity check that we exercised a broad set of prepared statements
		expect(namesA.size).toBeGreaterThanOrEqual(45);
		expect(namesB.size).toBe(namesA.size);

		const truncatedA = new Set();
		for (const name of namesA) {
			const bytes = Buffer.byteLength(name, 'utf8');
			expect(bytes, `${name} (${bytes} bytes)`).toBeLessThanOrEqual(PG_MAX_IDENTIFIER_BYTES);
			const truncated = name.slice(0, PG_MAX_IDENTIFIER_BYTES);
			expect(truncatedA.has(truncated), `duplicate name within store A: ${name}`).toBe(false);
			truncatedA.add(truncated);
		}
		for (const name of namesB) {
			const bytes = Buffer.byteLength(name, 'utf8');
			expect(bytes, `${name} (${bytes} bytes)`).toBeLessThanOrEqual(PG_MAX_IDENTIFIER_BYTES);
			const truncated = name.slice(0, PG_MAX_IDENTIFIER_BYTES);
			expect(truncatedA.has(truncated), `collision with store A after 63-byte truncation: ${name}`).toBe(false);
		}
	});

	it('audits every prepared statement prefix in src/postgres/*.js against the 42-byte table name limit', () => {
		const dir = fileURLToPath(new URL('../../src/postgres', import.meta.url));
		const maxPrefixBytes = PG_MAX_IDENTIFIER_BYTES - MAX_TABLE_NAME_BYTES; // 21
		const found = [];
		for (const file of readdirSync(dir)) {
			if (!file.endsWith('.js')) continue;
			const src = readFileSync(join(dir, file), 'utf8');
			// Direct `name: '<prefix>' + table` and `readStatement(..., '<prefix>' + table, ...)`
			for (const match of src.matchAll(/(?:name:\s*|readStatement\([^,]+,\s*)'([a-z0-9_]+)'\s*\+\s*table\b/g)) {
				const prefix = match[1];
				const suffix = match[0].startsWith('readStatement') ? '_used' : '';
				const total = Buffer.byteLength(prefix + suffix, 'utf8');
				found.push({ file, prefix: prefix + suffix, total });
				expect(total, `${file}: ${prefix}${suffix} (${total}B > ${maxPrefixBytes}B)`).toBeLessThanOrEqual(maxPrefixBytes);
			}
			// Ternary `name: (cond ? '<a_>' : '<b_>') + table`
			for (const match of src.matchAll(/name:\s*\([^)]*\?\s*'([a-z0-9_]+)'\s*:\s*'([a-z0-9_]+)'\)\s*\+\s*table\b/g)) {
				for (const prefix of [match[1], match[2]]) {
					const total = Buffer.byteLength(prefix, 'utf8');
					found.push({ file, prefix, total });
					expect(total, `${file}: ${prefix} (${total}B > ${maxPrefixBytes}B)`).toBeLessThanOrEqual(maxPrefixBytes);
				}
			}
			// `insertStatement(cond ? '<a_>' : '<b_>', ...)` (with optional `f_` fenced suffix)
			for (const match of src.matchAll(/insertStatement\([^)]*\?\s*'([a-z0-9_]+)'\s*:\s*'([a-z0-9_]+)'/g)) {
				for (const base of [match[1], match[2]]) {
					const full = base.startsWith('tasks_insert_') ? base + 'f_' : base;
					const total = Buffer.byteLength(full, 'utf8');
					found.push({ file, prefix: full, total });
					expect(total, `${file}: ${full} (${total}B > ${maxPrefixBytes}B)`).toBeLessThanOrEqual(maxPrefixBytes);
				}
			}
		}
		expect(found.length).toBeGreaterThanOrEqual(42);
	});
});

describe('createPgClient preparedStatements option', () => {
	function makeFakePool() {
		const poolQueries = [];
		const clientQueries = [];
		const rawClient = {
			query: vi.fn((...args) => {
				clientQueries.push(args[0]);
				const last = args[args.length - 1];
				if (typeof last === 'function') {
					last(null, { rows: [], rowCount: 0 });
					return undefined;
				}
				if (args[0] && typeof args[0].submit === 'function') return args[0];
				return Promise.resolve({ rows: [], rowCount: 0 });
			}),
			release: vi.fn()
		};
		const pool = {
			query: vi.fn((input, values) => {
				poolQueries.push({ input, values });
				return Promise.resolve({ rows: [], rowCount: 0 });
			}),
			connect: vi.fn(async () => rawClient),
			end: vi.fn(async () => {}),
			on: vi.fn()
		};
		return { pool, rawClient, poolQueries, clientQueries };
	}

	it('defaults preparedStatements to true and preserves query name', async () => {
		const { pool, poolQueries, clientQueries } = makeFakePool();
		const pg = createPgClient({ pool });
		expect(pg.preparedStatements).toBe(true);

		const cfg = Object.freeze({ name: 'stmt_keep', text: 'SELECT $1', values: [1] });
		await pg.query(cfg);
		expect(poolQueries[0].input).toBe(cfg);

		const conn = await pg.connect();
		await conn.query(cfg);
		conn.release();
		expect(clientQueries[0]).toBe(cfg);
	});

	it('strips name across pool.query fast paths, metrics/signal path, two-arg config, connect(), and withTransaction() without mutating caller objects', async () => {
		for (const extra of [{}, { maxInFlight: 10 }, { metrics: createMetrics() }]) {
			const { pool, poolQueries, clientQueries } = makeFakePool();
			const pg = createPgClient({ pool, preparedStatements: false, ...extra });
			expect(pg.preparedStatements).toBe(false);

			const frozenCfg = Object.freeze({
				name: 'stmt_strip',
				text: 'SELECT $1',
				values: [42],
				query_timeout: 5000
			});
			const twoArgCfg = Object.freeze({ name: 'stmt_two_arg', text: 'SELECT $1' });

			// Pool query (including with AbortSignal and two-arg config + values)
			await pg.query(frozenCfg);
			await pg.query(frozenCfg, undefined, { signal: new AbortController().signal });
			await pg.query(twoArgCfg, [99]);
			await pg.query('SELECT 1', [1]);

			expect(poolQueries[0].input).toEqual({ text: 'SELECT $1', values: [42], query_timeout: 5000 });
			expect('name' in poolQueries[0].input).toBe(false);
			expect(poolQueries[1].input).toEqual({ text: 'SELECT $1', values: [42], query_timeout: 5000 });
			expect('name' in poolQueries[1].input).toBe(false);
			expect(poolQueries[2].input).toEqual({ text: 'SELECT $1' });
			expect('name' in poolQueries[2].input).toBe(false);
			expect(poolQueries[2].values).toEqual([99]);
			expect(poolQueries[3].input).toBe('SELECT 1');
			expect(frozenCfg.name).toBe('stmt_strip');
			expect(twoArgCfg.name).toBe('stmt_two_arg');

			// Pooled client via connect()
			const conn = await pg.connect();
			await conn.query(frozenCfg);
			// Callback form also strips name
			await new Promise((resolve) => conn.query(frozenCfg, () => resolve()));
			// Submittable passes through untouched by identity
			const submittable = { submit() {}, name: 'cursor_submittable' };
			expect(conn.query(submittable)).toBe(submittable);
			conn.release();

			expect(clientQueries[0]).toEqual({ text: 'SELECT $1', values: [42], query_timeout: 5000 });
			expect('name' in clientQueries[0]).toBe(false);
			expect(clientQueries[1]).toEqual({ text: 'SELECT $1', values: [42], query_timeout: 5000 });
			expect('name' in clientQueries[1]).toBe(false);
			expect(clientQueries[2]).toBe(submittable);

			// Transaction helper
			await withTransaction(pg, async (tx) => {
				await tx.query(frozenCfg);
			});
			const txQuery = clientQueries.at(-2); // right before COMMIT
			expect(txQuery).toEqual({ text: 'SELECT $1', values: [42], query_timeout: 5000 });
			expect('name' in txQuery).toBe(false);
			expect(frozenCfg.name).toBe('stmt_strip');
		}
	});

	it('resets stripPrepared on client.release() before returning to a shared external pool so pool.query() and preparedStatements: true callers are never poisoned', async () => {
		// Model real pg-pool (max: 1): pool.query() checks out the idle client and
		// calls client.query() directly; release() creates a fresh closure per checkout
		// and synchronously pulses waiters.
		const observed = [];
		const baseClient = {
			query(input) {
				observed.push(input);
				return Promise.resolve({ rows: [], rowCount: 0 });
			}
		};
		let checkedOut = false;
		const waiters = [];
		function handOut() {
			checkedOut = true;
			let released = false;
			baseClient.release = () => {
				if (released) return;
				released = true;
				checkedOut = false;
				const next = waiters.shift();
				if (next) next();
			};
			return baseClient;
		}
		const realLikePool = {
			connect() {
				if (!checkedOut) return Promise.resolve(handOut());
				return new Promise((resolve) => {
					waiters.push(() => resolve(handOut()));
				});
			},
			query(input, values) {
				const runOnClient = (client) => {
					let res;
					try { res = client.query(input, values); }
					catch (err) { client.release(err); return Promise.reject(err); }
					return Promise.resolve(res).finally(() => client.release());
				};
				if (!checkedOut) return runOnClient(handOut());
				return new Promise((resolve, reject) => {
					waiters.push(() => runOnClient(handOut()).then(resolve, reject));
				});
			},
			end: async () => {},
			on: () => {}
		};

		const pgWithout = createPgClient({ pool: realLikePool, preparedStatements: false });
		const pgWith = createPgClient({ pool: realLikePool, preparedStatements: true });

		// 1. Checkout via preparedStatements: false, query, queue a raw pool.query() waiter, then release
		const c1 = await pgWithout.connect();
		const c1Release = c1.release;
		await c1.query({ name: 'from_without', text: 'SELECT 1' });
		const queuedRawQuery = realLikePool.query({ name: 'queued_raw', text: 'SELECT 2' });
		c1Release();
		await queuedRawQuery;

		// 2. Subsequent pgWith.query(), raw pool.query(), and raw pool.connect() must keep .name
		await pgWith.query({ name: 'from_with_query', text: 'SELECT 3' });
		await realLikePool.query({ name: 'from_raw_query', text: 'SELECT 4' });
		const rawConn = await realLikePool.connect();
		await rawConn.query({ name: 'from_raw_connect', text: 'SELECT 5' });
		rawConn.release();

		// 3. Double-release on stale c1Release must NOT clobber an active pgWithout checkout
		const c2 = await pgWithout.connect();
		c1Release(); // stale double-release from checkout 1
		await c2.query({ name: 'after_stale_double_release', text: 'SELECT 6' });
		c2.release();

		expect(observed).toHaveLength(6);
		expect('name' in observed[0]).toBe(false);
		expect(observed[1].name).toBe('queued_raw');
		expect(observed[2].name).toBe('from_with_query');
		expect(observed[3].name).toBe('from_raw_query');
		expect(observed[4].name).toBe('from_raw_connect');
		expect('name' in observed[5]).toBe(false);
	});

	it('does not stack release wrappers when a mock pool reuses a single release function across many checkouts', async () => {
		const { pool, rawClient } = makeFakePool();
		const pgWithout = createPgClient({ pool, preparedStatements: false });
		const first = await pgWithout.connect();
		const firstRelease = first.release;
		first.release();
		for (let i = 0; i < 1000; i++) {
			const c = await pgWithout.connect();
			expect(c.release).toBe(firstRelease);
			c.release();
		}
		expect(rawClient.release).toBe(firstRelease);
	});

	it('honors per-client preparedStatements mode when two clients wrap the same external pool', async () => {
		const { pool, rawClient, clientQueries } = makeFakePool();
		const rawQuerySpy = rawClient.query;
		const pgWith = createPgClient({ pool, preparedStatements: true });
		const pgWithout = createPgClient({ pool, preparedStatements: false });
		const cfg = { name: 'shared_stmt', text: 'SELECT 1' };

		const c1 = await pgWith.connect();
		const wrappedFn = c1.query;
		await c1.query(cfg);
		c1.release();

		const c2 = await pgWithout.connect();
		expect(c2.query).toBe(wrappedFn); // no wrapper stacking
		await c2.query(cfg);
		c2.release();

		const c3 = await pgWith.connect();
		expect(c3.query).toBe(wrappedFn);
		await c3.query(cfg);
		c3.release();

		expect(rawQuerySpy).toHaveBeenCalledTimes(3);
		expect(clientQueries).toHaveLength(3);
		expect(clientQueries[0].name).toBe('shared_stmt');
		expect('name' in clientQueries[1]).toBe(false);
		expect(clientQueries[2].name).toBe('shared_stmt');
	});
});
