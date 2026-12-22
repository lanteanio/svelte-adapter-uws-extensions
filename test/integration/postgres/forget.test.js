import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';
/**
 * Integration tests for the Postgres right-to-erasure (`live.forget`) purge
 * paths against a real Postgres 16 server.
 *
 * The four Postgres forget stores (idempotency, dead-letter, replay, tasks)
 * stamp a denormalized `user_id` (idempotency also `tenant_id`) via an
 * `ALTER TABLE ADD COLUMN IF NOT EXISTS` forward-migration and erase with
 * `DELETE WHERE user_id = $1`. The mock (`mock-pg`) approximates DDL and
 * NULL tenant matching with in-memory JS, so the
 * actual DELETE row-counts, the real-NULL tenant match, and the forward
 * migration against a pre-existing table are only proven here. These are the
 * durable erasure paths a GDPR Article 17 request leans on, so the deletion
 * must be verified against a real server, not just the mock.
 */
import { describe, it, expect, beforeAll, beforeEach, afterEach, afterAll, vi } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createIdempotencyStore } from '../../../src/postgres/idempotency.js';
import { createDeadLetter } from '../../../src/postgres/dead-letter.js';
import { createReplay } from '../../../src/postgres/replay.js';
import { createTaskRunner } from '../../../src/postgres/tasks.js';
import { monotonicNow } from '../../../src/shared/runtime.js';
import { EXTENSIONS_ERROR_IDS } from '../../../src/error-registry.js';
import { registeredRecord } from '../../helpers/diagnostic-line.js';

// The replay/stream publish path only calls platform.publish on a storage
// failure fallback; a no-op stub is enough for the happy path.
const platform = { publish() {} };

describe('postgres right-to-erasure (purgeUser, integration)', () => {
	let client;

	beforeAll(() => {
		const url = process.env.INTEGRATION_POSTGRES_URL;
		if (!url) throw new Error('INTEGRATION_POSTGRES_URL not set; global-setup did not run');
		client = createPgClient({ connectionString: url, autoShutdown: false });
	});

	afterAll(async () => { await client.end(); });

	describe('idempotency.purgeUser', () => {
		const TABLE = 'svti_idem_forget_it';
		let store;

		beforeEach(async () => {
			await client.query(`DROP TABLE IF EXISTS ${TABLE}`); await forgetFixtureMigrations(client, [TABLE]);
			store = createIdempotencyStore(client, { table: TABLE, cleanupInterval: 0 });
		});
		afterEach(() => { if (store) store.destroy(); });
		afterAll(async () => { await client.query(`DROP TABLE IF EXISTS ${TABLE}`); await forgetFixtureMigrations(client, [TABLE]); });

		it('deletes only the (tenant,user) rows and matches the NULL tenant', async () => {
			await store.acquire('k-alice-t1', 60, { user: 'alice', tenant: 't1' });
			await store.acquire('k-bob-t1', 60, { user: 'bob', tenant: 't1' });
			await store.acquire('k-alice-t2', 60, { user: 'alice', tenant: 't2' });
			await store.acquire('k-alice-null', 60, { user: 'alice' }); // tenant null

			// Erase alice in t1 only: bob (other user), alice@t2 (other tenant),
			// and alice@null (NULL is not 't1') all survive.
			expect(await store.purgeUser('t1', 'alice')).toBe(1);
			let keys = (await client.query(`SELECT svti_idempotency_key AS k FROM ${TABLE} ORDER BY k`)).rows.map((r) => r.k);
			expect(keys).toEqual(['k-alice-null', 'k-alice-t2', 'k-bob-t1']);

			// NULL tenant matches ONLY the NULL-stamped row (not t1/t2 alice).
			expect(await store.purgeUser(null, 'alice')).toBe(1);
			keys = (await client.query(`SELECT svti_idempotency_key AS k FROM ${TABLE} ORDER BY k`)).rows.map((r) => r.k);
			expect(keys).toEqual(['k-alice-t2', 'k-bob-t1']);

			expect(await store.purgeUser('t2', 'alice')).toBe(1);
			expect(await store.purgeUser('t1', 'alice')).toBe(0); // nothing left
		});
	});

	// Own describe + unique table: createIdempotencyStore eagerly auto-migrates at
	// construction, so a store-creating beforeEach would race this test's explicit
	// legacy CREATE TABLE. Here the legacy table is created before any store exists.
	describe('idempotency forward-migration (ADD COLUMN IF NOT EXISTS)', () => {
		const TABLE = 'svti_idem_fwdmig_it';
		let s;
		afterEach(() => { if (s) s.destroy(); });
		afterAll(async () => { await client.query(`DROP TABLE IF EXISTS ${TABLE}`); await forgetFixtureMigrations(client, [TABLE]); });

		it('migrates a pre-existing table, then stamps + erases', async () => {
			await client.query(`DROP TABLE IF EXISTS ${TABLE}`); await forgetFixtureMigrations(client, [TABLE]);
			// A table created by a pre-erasure deployment: base columns only, no
			// user_id / tenant_id. Constructing the store must ALTER it forward.
			await client.query(`CREATE TABLE ${TABLE} (
				svti_idempotency_key TEXT PRIMARY KEY,
				status TEXT NOT NULL,
				result JSONB,
				expires_at TIMESTAMPTZ NOT NULL
			)`);
			s = createIdempotencyStore(client, { table: TABLE, cleanupInterval: 0 });
			await s.acquire('k', 60, { user: 'alice', tenant: 't1' }); // awaits ensureTable (the ALTER), then stamps
			const cols = (await client.query(
				`SELECT column_name FROM information_schema.columns WHERE table_name = $1`, [TABLE]
			)).rows.map((r) => r.column_name);
			expect(cols).toContain('user_id');
			expect(cols).toContain('tenant_id');
			const row = (await client.query(`SELECT user_id, tenant_id FROM ${TABLE} WHERE svti_idempotency_key = 'k'`)).rows[0];
			expect(row.user_id).toBe('alice');
			expect(row.tenant_id).toBe('t1');
			expect(await s.purgeUser('t1', 'alice')).toBe(1);
		});
	});

	describe('dead-letter.purgeUser', () => {
		const TABLE = 'svti_dlq_forget_it';
		beforeEach(async () => { await client.query(`DROP TABLE IF EXISTS ${TABLE}, ${TABLE}_purges, ${TABLE}_scopes`); await forgetFixtureMigrations(client, [TABLE]); });
		afterAll(async () => { await client.query(`DROP TABLE IF EXISTS ${TABLE}, ${TABLE}_purges, ${TABLE}_scopes`); await forgetFixtureMigrations(client, [TABLE]); });

		const rec = (u) => ({ webhookId: 'w', topic: 'hooks', event: 'e', data: { user: u }, attempts: 1, error: 'boom', failedAt: 1 });

		it('deletes the records the forgetUserId extractor maps to the user', async () => {
			const store = createDeadLetter(client, { table: TABLE, forgetUserId: (r) => r.data && r.data.user });
			await store.add(rec('alice'));
			await store.add(rec('alice'));
			await store.add(rec('bob'));
			expect(await store.purgeUser(null, 'alice')).toBe(2);
			expect(await store.count()).toBe(1);
			const left = await store.list();
			expect(left.every((r) => r.data.user === 'bob')).toBe(true);
		});

		it('fences old captures by tenant and preserves post-purge deliveries', async () => {
			const store = createDeadLetter(client, { table: TABLE, forgetUserId: r => r.data?.user });
			try {
				const startedAt = monotonicNow();
				await store.purgeUser('acme', 'alice');
				expect(await store.add({ ...rec('alice'), topic: '@t/acme/hooks', startedAt })).toBeNull();
				const other = await store.add({ ...rec('alice'), topic: '@t/globex/hooks', startedAt });
				expect(other).not.toBeNull();
				const newStart = monotonicNow();
				const fresh = await store.add({ ...rec('alice'), topic: '@t/acme/hooks', startedAt: newStart });
				expect(fresh).not.toBeNull();
				expect((await store.list()).map(r => r.id).sort()).toEqual([other, fresh].sort());
			} finally { store.destroy(); }
		});

		it('is a no-op without a forgetUserId extractor', async () => {
			const store = createDeadLetter(client, { table: TABLE });
			await store.add(rec('alice'));
			expect(await store.purgeUser(null, 'alice')).toBe(0);
			expect(await store.count()).toBe(1);
		});

		it('erases records whose forgetUserId returns 42 or 42n and warns once on invalid values', async () => {
			const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
			const store = createDeadLetter(client, {
				table: TABLE,
				cleanupInterval: 0,
				forgetUserId: (r) => r.data?.user === 'bigint-42' ? 42n : r.data?.user
			});
			try {
				await store.add(rec(42));
				await store.add(rec('bigint-42'));
				await store.add(rec('42'));
				await store.add(rec(99));
				await store.add(rec(''));
				expect(await store.purgeUser(null, '42')).toBe(3);
				expect(await store.count()).toBe(2);
				expect(warn).not.toHaveBeenCalled();

				await store.add(rec({ secret: 'PG_DLQ_SECRET' }));
				await store.add(rec(false));
				expect(warn).toHaveBeenCalledTimes(1);
				expect(warn.mock.calls[0][0]).not.toContain('PG_DLQ_SECRET');
				expect(registeredRecord(warn.mock.calls[0][0], EXTENSIONS_ERROR_IDS.FORGET_USER_ID_INVALID).attributes)
					.toEqual({ store: 'postgres dead-letter' });
			} finally {
				warn.mockRestore();
				store.destroy();
			}
		});
	});

	describe('replay.purgeUser', () => {
		const TABLE = 'svti_replay_forget_it';
		const drop = async () => { await client.query(`DROP TABLE IF EXISTS ${TABLE}, ${TABLE}_seq`); await forgetFixtureMigrations(client, [TABLE]); };
		beforeEach(drop);
		afterAll(drop);

		it('deletes the buffered messages the forgetUserId extractor maps to the user', async () => {
			const store = createReplay(client, { table: TABLE, cleanupInterval: 0, forgetUserId: ({ data }) => data && data.user });
			try {
				await store.publish(platform, 'room', 'msg', { user: 'alice', n: 1 });
				await store.publish(platform, 'room', 'msg', { user: 'bob', n: 2 });
				await store.publish(platform, 'room', 'msg', { user: 'alice', n: 3 });

				expect(await store.purgeUser(null, 'alice')).toBe(2);
				const left = await store.since('room', 0);
				expect(left.map((m) => m.data.user)).toEqual(['bob']);
			} finally { store.destroy(); }
		});

		it('refuses invalid tenantIds without erasing any topic and erases exact valid scopes', async () => {
			const store = createReplay(client, { table: TABLE, cleanupInterval: 0, forgetUserId: ({ data }) => data && data.user });
			const withoutExtractor = createReplay(client, { table: TABLE, cleanupInterval: 0, ttlSeconds: 60 });
			const topics = ['lobby', '@t/a/b/x', '@t/5/room', '@t/acme/room', '@t/acme.com/room', '@t/acme:eu/room'];
			try {
				for (const topic of topics) {
					await store.publish(platform, topic, 'msg', { user: 'alice', topic });
				}
				await store.publish(platform, 'lobby', 'msg', { user: 'bob' });
				await store.publish(platform, '@t/acme/room', 'msg', { user: 'bob' });

				for (const bad of ['', undefined, 5, 'a/b', 'a'.repeat(65)]) {
					await expect(store.purgeUser(bad, 'alice')).rejects.toThrow(TypeError);
					await expect(withoutExtractor.purgeUser(bad, 'alice')).rejects.toThrow(TypeError);
				}
				for (const topic of topics) {
					expect((await store.since(topic, 0)).map((m) => m.data.user)).toContain('alice');
				}

				expect(await store.purgeUser(null, 'alice')).toBe(1);
				expect((await store.since('lobby', 0)).map((m) => m.data.user)).toEqual(['bob']);
				for (const topic of topics.slice(1)) {
					expect((await store.since(topic, 0)).map((m) => m.data.user)).toContain('alice');
				}

				expect(await store.purgeUser('acme', 'alice')).toBe(1);
				expect((await store.since('@t/acme/room', 0)).map((m) => m.data.user)).toEqual(['bob']);

				expect(await store.purgeUser('acme.com', 'alice')).toBe(1);
				expect(await store.since('@t/acme.com/room', 0)).toEqual([]);

				expect(await store.purgeUser('acme:eu', 'alice')).toBe(1);
				expect(await store.since('@t/acme:eu/room', 0)).toEqual([]);

				expect((await store.since('@t/a/b/x', 0)).map((m) => m.data.user)).toEqual(['alice']);
				expect((await store.since('@t/5/room', 0)).map((m) => m.data.user)).toEqual(['alice']);
			} finally {
				store.destroy();
				withoutExtractor.destroy();
			}
		});

		it('erases buffered messages whose forgetUserId returns 42 or 42n and warns once on invalid values', async () => {
			const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
			const store = createReplay(client, {
				table: TABLE,
				cleanupInterval: 0,
				forgetUserId: ({ data }) => data?.user === 'bigint-42' ? 42n : data?.user
			});
			try {
				await store.publish(platform, 'room', 'msg', { user: 42 });
				await store.publish(platform, 'room', 'msg', { user: 'bigint-42' });
				await store.publishBatch(platform, [
					{ topic: 'room', event: 'msg', data: { user: 42 } },
					{ topic: 'room', event: 'msg', data: { user: 'bigint-42' } },
					{ topic: 'room', event: 'msg', data: { user: 99 } },
					{ topic: 'room', event: 'msg', data: { user: '' } }
				]);
				expect(await store.purgeUser(null, '42')).toBe(4);
				expect((await store.since('room', 0)).map((m) => m.data.user)).toEqual([99, '']);
				expect(warn).not.toHaveBeenCalled();

				await store.publish(platform, 'room', 'msg', { user: { secret: 'PG_REPLAY_SECRET' } });
				await store.publishBatch(platform, [{ topic: 'room', event: 'msg', data: { user: true } }]);
				expect(warn).toHaveBeenCalledTimes(1);
				expect(warn.mock.calls[0][0]).not.toContain('PG_REPLAY_SECRET');
				expect(registeredRecord(warn.mock.calls[0][0], EXTENSIONS_ERROR_IDS.FORGET_USER_ID_INVALID).attributes)
					.toEqual({ store: 'postgres replay' });
			} finally {
				warn.mockRestore();
				store.destroy();
			}
		});
	});

	describe('tasks.purgeUser', () => {
		const TABLE = 'svti_tasks_forget_it';
		let runner;
		beforeEach(async () => { await client.query(`DROP TABLE IF EXISTS ${TABLE}`); await forgetFixtureMigrations(client, [TABLE]); });
		afterEach(() => { if (runner) runner.destroy(); });
		afterAll(async () => { await client.query(`DROP TABLE IF EXISTS ${TABLE}`); await forgetFixtureMigrations(client, [TABLE]); });

		it('deletes the task rows the forgetUserId extractor maps to the user', async () => {
			// Never call start() - we only enqueue (inserts pending rows stamped with
			// user_id) and purge; no worker/dispatch loop is needed.
			runner = createTaskRunner(client, { table: TABLE, forgetUserId: (input) => input && input.user });
			await runner.enqueue('send', { input: { user: 'alice', m: 1 } });
			await runner.enqueue('send', { input: { user: 'alice', m: 2 } });
			await runner.enqueue('send', { input: { user: 'bob', m: 3 } });

			expect(await runner.purgeUser(null, 'alice')).toBe(2);
			const remaining = (await client.query(`SELECT count(*)::int AS n FROM ${TABLE}`)).rows[0].n;
			expect(remaining).toBe(1);
		});

		it('erases task rows whose forgetUserId returns 42 or 42n and warns once on invalid values', async () => {
			const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
			runner = createTaskRunner(client, {
				table: TABLE,
				cleanupInterval: 0,
				forgetUserId: (input) => input?.user === 'bigint-42' ? 42n : input?.user
			});
			try {
				await runner.enqueue('send', { input: { user: 42 } });
				await runner.enqueue('send', { input: { user: 'bigint-42' } });
				await runner.enqueue('send', { input: { user: 99 } });
				await runner.enqueue('send', { input: { user: '' } });
				expect(await runner.purgeUser(null, '42')).toBe(2);
				expect(warn).not.toHaveBeenCalled();

				await runner.enqueue('send', { input: { user: { secret: 'PG_TASK_SECRET' } } });
				await runner.enqueue('send', { input: { user: true } });
				expect(warn).toHaveBeenCalledTimes(1);
				expect(warn.mock.calls[0][0]).not.toContain('PG_TASK_SECRET');
				expect(registeredRecord(warn.mock.calls[0][0], EXTENSIONS_ERROR_IDS.FORGET_USER_ID_INVALID).attributes)
					.toEqual({ store: 'postgres tasks' });
			} finally {
				warn.mockRestore();
			}
		});

		it('erases task rows whose forgetIdentity returns 42 or 42n in the matching tenant only', async () => {
			runner = createTaskRunner(client, {
				table: TABLE,
				cleanupInterval: 0,
				forgetIdentity: (input) => input?.owner == null
					? null
					: { tenantId: input.tenant, userId: input.owner === 'bigint-42' ? 42n : input.owner }
			});
			await runner.enqueue('send', { input: { tenant: 'acme', owner: 42 } });
			await runner.enqueue('send', { input: { tenant: 'acme', owner: 'bigint-42' } });
			await runner.enqueue('send', { input: { tenant: 'other', owner: 42 } });

			expect(await runner.purgeUser('acme', '42')).toBe(2);
			const remaining = (await client.query(`SELECT tenant_id, user_id FROM ${TABLE}`)).rows;
			expect(remaining).toEqual([{ tenant_id: 'other', user_id: '42' }]);
		});
	});
});
