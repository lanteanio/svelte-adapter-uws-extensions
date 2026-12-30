import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';
/**
 * Integration tests for postgres/idempotency against a real Postgres 16 server.
 *
 * Exercises the actual INSERT ... ON CONFLICT (key) DO UPDATE WHERE
 * expires_at < now() race resistance and the timestamptz / interval
 * arithmetic the mock approximates with Date.now(). Concurrent acquires
 * on the same key must elect exactly one winner; the rest must report
 * pending. Real Postgres timestamps + intervals are also exercised so
 * that committed results, pending takeovers, and expired-row sweeping
 * all line up with the SQL the module ships.
 */
import { checkPendingRenewal } from '../helpers/idempotency-renewal.js';
import { describe, it, expect, beforeAll, beforeEach, afterEach, afterAll } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createIdempotencyStore } from '../../../src/postgres/idempotency.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { createMetrics } from '../../../src/prometheus/index.js';
import { waitPgMs } from '../helpers/backend-clock.js';

function wait(ms) {
	return new Promise((r) => setTimeout(r, ms));
}

describe('postgres idempotency (integration)', () => {
	let client;
	let store;
	const TABLE = 'svti_idempotency_inttest';

	beforeAll(() => {
		const url = process.env.INTEGRATION_POSTGRES_URL;
		if (!url) {
			throw new Error('INTEGRATION_POSTGRES_URL not set; global-setup did not run');
		}
		client = createPgClient({
			connectionString: url,
			// Deliberate 100-way cold-start DDL/acquire race needs extra admission
			// for construction-time migration running alongside the contenders.
			maxInFlight: 256,
			autoShutdown: false
		});
	});

	beforeEach(async () => {
		// Drop and recreate per test so DDL is exercised and rows from
		// other tests cannot leak in.
		await client.query(`DROP TABLE IF EXISTS ${TABLE}`); await forgetFixtureMigrations(client, [TABLE]);
		store = createIdempotencyStore(client, { table: TABLE, cleanupInterval: 0 });
	});

	afterEach(() => {
		if (store) store.destroy();
	});

	afterAll(async () => {
		await client.query(`DROP TABLE IF EXISTS ${TABLE}`); await forgetFixtureMigrations(client, [TABLE]);
		await client.end();
	});

	checkPendingRenewal(() => {
		store.destroy();
		return store = createIdempotencyStore(client, { table: TABLE, acquireTtl: 1, cleanupInterval: 0 });
	}, ms => waitPgMs(client, ms));

	it('checks expiry after a row lock clears, including a second commit', async () => {
		store.destroy();
		store = createIdempotencyStore(client, { table: TABLE, acquireTtl: 1, cleanupInterval: 0 });
		const first = await store.acquire('slow');
		const second = await store.acquire('receipt');
		await expect(second.commit({ count: 10n })).rejects.toThrow(TypeError);
		const session = await client.pool.connect();
		let renewal, receipt;
		try {
			await session.query('BEGIN');
			await session.query(`SELECT * FROM ${TABLE} FOR UPDATE`);
			renewal = first.renew();
			receipt = second.commit('done').catch(error => error);
			await waitPgMs(client, 1100);
		} finally {
			await session.query('ROLLBACK');
			session.release();
		}
		expect(await renewal).toBe(false);
		expect(await receipt).toMatchObject({ name: 'IdempotencyLeaseLostError' });
	});

	it('starts result retention when the row can be written, even for a receipt', async () => {
		const first = await store.acquire('value', 1);
		const second = await store.acquire('receipt', 1);
		await expect(second.commit(10n)).rejects.toThrow(TypeError);
		const session = await client.pool.connect();
		let writes;
		try {
			await session.query('BEGIN');
			await session.query(`SELECT * FROM ${TABLE} FOR UPDATE`);
			writes = Promise.all([first.commit('small'), second.commit('done')]);
			await waitPgMs(client, 1100);
		} finally {
			await session.query('ROLLBACK');
			session.release();
		}
		await writes;
		expect((await store.acquire('receipt')).result).toBe('done');
		expect((await store.acquire('value')).result).toBe('small');
	});

	it('prepares different statements for a retry and a table with a retry prefix', async () => {
		const db = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, options: { max: 1 }, autoShutdown: false });
		const table = 'retry_' + TABLE;
		const normal = createIdempotencyStore(db, { table, cleanupInterval: 0 });
		const other = createIdempotencyStore(db, { table: TABLE, cleanupInterval: 0 });
		try {
			await (await normal.acquire('normal')).commit(1);
			const receipt = await other.acquire('two');
			await expect(receipt.commit(1n)).rejects.toThrow(TypeError);
			await receipt.commit('done');
			expect((await other.acquire('two')).result).toBe('done');
		} finally {
			normal.destroy();
			other.destroy();
			await db.query(`DROP TABLE IF EXISTS ${table}`);
			await forgetFixtureMigrations(db, [table]);
			await db.end();
		}
	});

	it('keeps invalid text out of the database and the shared breaker', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 1 });
		const guarded = createIdempotencyStore(client, { table: TABLE, cleanupInterval: 0, breaker });
		try {
			const invalid = 'rpc:save:' + 'a'.repeat(32) + '\0request';
			await expect(guarded.acquire(invalid)).rejects.toThrow(/postgres idempotency: idempotencyKey.*NUL/);
			await expect(guarded.purge(invalid)).rejects.toThrow(/idempotencyKey.*NUL/);
			await expect(guarded.acquire('key', 0, { user: 'a\0b' })).rejects.toThrow(/user.*NUL/);
			await expect(guarded.acquire('key', 0, { tenant: 'a\0b' })).rejects.toThrow(/tenant.*NUL/);
			await expect(guarded.purgeUser('a\0b', 'user')).rejects.toThrow(/tenant.*NUL/);
			await expect(guarded.purgeUser(null, 'a\0b')).rejects.toThrow(/user.*NUL/);
			await expect(guarded.acquire('key\ud800')).rejects.toThrow(/idempotencyKey.*Unicode/);
			const wide = Array.from({ length: 897 }, (_, i) => String.fromCharCode(0x4e00 + i)).join('');
			await expect(guarded.acquire(wide + 'ab')).rejects.toThrow(/2692 UTF-8 bytes/);
			await expect(guarded.acquire('user', 0, { user: wide.slice(0, 895) })).rejects.toThrow(/2684 UTF-8 bytes/);
			await expect(guarded.acquire('both', 0, { user: wide.slice(0, 450), tenant: wide.slice(450) })).rejects.toThrow(/2684 UTF-8 bytes/);
			expect(breaker.state).toBe('healthy');
			const slot = await guarded.acquire(wide + 'a', 60, { user: wide.slice(0, 894) + 'ab' });
			await slot.commit('ok');
			expect(await guarded.acquire(wide + 'a')).toEqual({ acquired: false, result: 'ok' });
		} finally {
			guarded.destroy();
			breaker.destroy();
		}
	});

	it('counts hits and pending replies even when the caller can only read', async () => {
		await store.ready();
		store.destroy();
		const metrics = createMetrics();
		store = createIdempotencyStore(client, { table: TABLE, cleanupInterval: 0, metrics });
		const meta = { user: 'x'.repeat(3000) };
		const owner = await store.acquire('shared', 0);
		expect(await store.acquire('shared', 60, meta)).toEqual({ acquired: false, pending: true });
		const waiter = store.acquire('shared', 0, meta);
		await owner.commit('ok');
		expect(await waiter).toEqual({ acquired: false, result: 'ok' });
		const next = await store.acquire('shared');
		await next.commit('saved');
		expect(await store.acquire('shared', 60, meta)).toEqual({ acquired: false, result: 'saved' });
		expect(metrics.serialize()).toContain('idempotency_hits_total 2');
		expect(metrics.serialize()).toContain('idempotency_pending_total 1');
	});

	it('reads and purges compressed keys written before the byte limit', async () => {
		await store.ready();
		const key = '一'.repeat(1024);
		await client.query(`INSERT INTO ${TABLE} (svti_idempotency_key, status, result, expires_at)
			VALUES ($1, 'committed', '42', now() + interval '1 minute')`, [key]);
		expect(await store.acquire(key)).toEqual({ acquired: false, result: 42 });
		await store.purge(key);
		await expect(store.acquire(key)).rejects.toThrow(/2692 UTF-8 bytes/);
	});

	it('round trips distinct authenticated, tenant and anonymous RPC keys', async () => {
		const user = 'a'.repeat(32);
		const keys = [`rpc:save:${user}:req`, `team:rpc:save:${user}:req`, 'rpc:save:a:req'];
		for (const key of keys) {
			const slot = await store.acquire(key);
			expect(slot.acquired).toBe(true);
			await slot.commit({ key });
		}
		for (const key of keys) {
			expect(await store.acquire(key)).toEqual({ acquired: false, result: { key } });
		}
	});

	it('stores the longest pending lifetime independently of the result lifetime', async () => {
		const max = 2_251_799_813_685;
		await store.ready();
		store.destroy();
		store = createIdempotencyStore(client, { table: TABLE, ttlSeconds: max, acquireTtl: max, cleanupInterval: 0 });
		const slot = await store.acquire('long', 60);
		const remaining = async () => Number((await client.query(
			`SELECT EXTRACT(EPOCH FROM (expires_at - now())) AS seconds FROM ${TABLE} WHERE svti_idempotency_key = 'long'`
		)).rows[0].seconds);
		expect(await remaining()).toBeGreaterThan(max - 5);
		expect(await remaining()).toBeLessThanOrEqual(max);
		await slot.commit('stored');
		expect(await remaining()).toBeGreaterThan(55);
		expect(await remaining()).toBeLessThanOrEqual(60);
		expect(await store.acquire('long')).toEqual({ acquired: false, result: 'stored' });
	});

	it('keeps the result of a handler that outlived its lease while the key was still its own', async () => {
		const slot = await store.acquire('late');
		await client.query(`UPDATE ${TABLE} SET expires_at = now() - interval '1 second'`);
		await slot.commit('done');
		expect(await store.acquire('late')).toEqual({ acquired: false, result: 'done' });
	});

	it.each([undefined, 0, 5, 864000, 315_360_001, 2_251_799_813_685])('per-acquire retention %s replaces the pending lease', async (ttl) => {

		const slot = await store.acquire('retention', ttl);
		expect((await store.acquire('retention')).pending).toBe(true);
		await slot.commit({ ok: true });
		if (ttl === 0) {
			expect((await store.acquire('retention')).acquired).toBe(true);
		} else {
			expect(await store.acquire('retention')).toEqual({ acquired: false, result: { ok: true } });
			const { rows } = await client.query(`SELECT EXTRACT(EPOCH FROM (expires_at - now())) AS remaining FROM ${TABLE} WHERE svti_idempotency_key = $1`, ['retention']);
			expect(Number(rows[0].remaining)).toBeGreaterThan((ttl ?? 172800) - 2);
			expect(Number(rows[0].remaining)).toBeLessThanOrEqual(ttl ?? 172800);
		}
	});

	describe('concurrent first-use (CREATE TABLE race-safety)', () => {
		it('two fresh stores racing their first acquire both succeed', async () => {
			// Concurrent cold starts serialize migration under the schema advisory lock,
			// then validate the same completed schema and ledger before writing.
			await store.ready(); store.destroy();
			await client.query(`DROP TABLE IF EXISTS ${TABLE}`); await forgetFixtureMigrations(client, [TABLE]);

			const a = createIdempotencyStore(client, { table: TABLE, cleanupInterval: 0 });
			const b = createIdempotencyStore(client, { table: TABLE, cleanupInterval: 0 });

			const [first, second] = await Promise.all([
				a.acquire('race-key'),
				b.acquire('race-key')
			]);

			// Exactly one should be acquired; the other sees pending.
			const acquired = [first, second].filter((r) => r && r.acquired === true).length;
			const pending = [first, second].filter((r) => r && r.acquired === false && r.pending === true).length;
			expect(acquired).toBe(1);
			expect(pending).toBe(1);

			a.destroy();
			b.destroy();
		});
	});

	describe('basic acquire flow', () => {
		it('first acquire wins; second is pending', async () => {
			const first = await store.acquire('order:1');
			expect(first.acquired).toBe(true);

			const second = await store.acquire('order:1');
			expect(second.acquired).toBe(false);
			expect(second.pending).toBe(true);
		});

		it('after commit, subsequent acquires return the cached jsonb result', async () => {
			const first = await store.acquire('order:2');
			await first.commit({ id: 2, total: 99.99, items: ['a', 'b'] });

			const second = await store.acquire('order:2');
			expect(second.acquired).toBe(false);
			expect(second.result).toEqual({ id: 2, total: 99.99, items: ['a', 'b'] });
		});

		it('after abort, the next acquire owns the slot again', async () => {
			const first = await store.acquire('order:3');
			await first.abort();

			const second = await store.acquire('order:3');
			expect(second.acquired).toBe(true);
		});

		it('purge drops a single committed result', async () => {
			const a = await store.acquire('k');
			await a.commit('cached');
			expect((await store.acquire('k')).result).toBe('cached');

			await store.purge('k');
			const fresh = await store.acquire('k');
			expect(fresh.acquired).toBe(true);
		});

		it('clear drops every row in the table', async () => {
			const a = await store.acquire('k1');
			await a.commit(1);
			const b = await store.acquire('k2');
			await b.commit(2);

			await store.clear();

			expect((await store.acquire('k1')).acquired).toBe(true);
			expect((await store.acquire('k2')).acquired).toBe(true);
		});
	});

	describe('jsonb result round-trip', () => {
		it('preserves primitives, null, and undefined-as-null', async () => {
			const a = await store.acquire('a');
			await a.commit(42);
			expect((await store.acquire('a')).result).toBe(42);

			const b = await store.acquire('b');
			await b.commit(null);
			expect((await store.acquire('b')).result).toBe(null);

			const c = await store.acquire('c');
			await c.commit(undefined);
			expect((await store.acquire('c')).result).toBe(null);

			const d = await store.acquire('d');
			await d.commit('hello \u00e9 \u4e2d\u6587');
			expect((await store.acquire('d')).result).toBe('hello \u00e9 \u4e2d\u6587');

			const e = await store.acquire('e');
			await e.commit(true);
			expect((await store.acquire('e')).result).toBe(true);
		});

		it('preserves nested objects and arrays', async () => {
			const payload = {
				items: [1, { nested: 'value', deeper: { x: [null, false, 0] } }],
				count: 2
			};
			const a = await store.acquire('k');
			await a.commit(payload);
			expect((await store.acquire('k')).result).toEqual(payload);
		});
	});

	describe('ON CONFLICT race resistance', () => {
		it('concurrent acquires on the same key elect exactly one winner', async () => {
			const results = await Promise.all(
				Array.from({ length: 10 }, () => store.acquire('race:1'))
			);

			const winners = results.filter((r) => r.acquired);
			const pending = results.filter((r) => !r.acquired && r.pending);

			expect(winners).toHaveLength(1);
			expect(pending).toHaveLength(9);
		});

		it('high-fan-out concurrent acquires across many keys keep one winner each', async () => {
			const keys = Array.from({ length: 20 }, (_, i) => `multi:${i}`);
			const results = await Promise.all(
				keys.flatMap((k) =>
					Array.from({ length: 5 }, () => store.acquire(k).then((r) => ({ k, r })))
				)
			);

			const byKey = new Map();
			for (const { k, r } of results) {
				if (!byKey.has(k)) byKey.set(k, []);
				byKey.get(k).push(r);
			}

			for (const [, rs] of byKey) {
				const winners = rs.filter((r) => r.acquired);
				expect(winners).toHaveLength(1);
				expect(rs.filter((r) => !r.acquired && r.pending).length).toBe(rs.length - 1);
			}
		});

		it('after commit, late concurrent acquires all see the cached result', async () => {
			const owner = await store.acquire('cached');
			await owner.commit({ value: 'final' });

			const results = await Promise.all(
				Array.from({ length: 8 }, () => store.acquire('cached'))
			);

			expect(results.every((r) => !r.acquired)).toBe(true);
			expect(results.every((r) => r.pending !== true)).toBe(true);
			for (const r of results) {
				expect(r.result).toEqual({ value: 'final' });
			}
		});
	});

	describe('expires_at semantics with real timestamptz / interval', () => {
		it('acquireTtl expiry lets a new caller take over a stuck pending row', async () => {
			const s = createIdempotencyStore(client, {
				table: TABLE, acquireTtl: 1, cleanupInterval: 0
			});
			try {
				const first = await s.acquire('stuck');
				expect(first.acquired).toBe(true);
				// Owner crashes; do not commit/abort.

				// Wait well past the 1s acquireTtl on Postgres's OWN clock
				// (now()): the expires_at deadline lives in Postgres, so a
				// backend-clock wait is immune to host/VM clock drift under
				// full-suite load.
				await waitPgMs(client, 3000);

				const second = await s.acquire('stuck');
				expect(second.acquired).toBe(true);
			} finally {
				s.destroy();
			}
		});

		it('committed row whose ttl has passed is treated as missing', async () => {
			const s = createIdempotencyStore(client, {
				table: TABLE, ttlSeconds: 1, cleanupInterval: 0
			});
			try {
				const first = await s.acquire('ephemeral');
				await first.commit('temp');
				expect((await s.acquire('ephemeral')).result).toBe('temp');

				// Wait well past the 1s ttl on Postgres's OWN clock (now()),
				// where the expires_at deadline lives - drift-immune.
				await waitPgMs(client, 3000);

				const fresh = await s.acquire('ephemeral');
				expect(fresh.acquired).toBe(true);
			} finally {
				s.destroy();
			}
		});

		it('pending row inside its acquireTtl blocks other callers as pending', async () => {
			const s = createIdempotencyStore(client, {
				table: TABLE, acquireTtl: 30, cleanupInterval: 0
			});
			try {
				const first = await s.acquire('held');
				expect(first.acquired).toBe(true);

				const second = await s.acquire('held');
				expect(second.acquired).toBe(false);
				expect(second.pending).toBe(true);
			} finally {
				s.destroy();
			}
		});

		it('expires_at column moves forward to ttl after commit', async () => {
			const s = createIdempotencyStore(client, {
				table: TABLE, ttlSeconds: 7200, acquireTtl: 5, cleanupInterval: 0
			});
			try {
				const first = await s.acquire('exp');
				const beforeCommit = await client.query(
					`SELECT expires_at FROM ${TABLE} WHERE svti_idempotency_key = $1`, ['exp']
				);
				const beforeMs = new Date(beforeCommit.rows[0].expires_at).getTime();

				await first.commit('done');

				const afterCommit = await client.query(
					`SELECT expires_at, status FROM ${TABLE} WHERE svti_idempotency_key = $1`, ['exp']
				);
				const afterMs = new Date(afterCommit.rows[0].expires_at).getTime();

				expect(afterCommit.rows[0].status).toBe('committed');
				// Commit pushed the deadline by at least an hour past the
				// acquire deadline; tolerate clock drift.
				expect(afterMs - beforeMs).toBeGreaterThan(3600 * 1000);
			} finally {
				s.destroy();
			}
		});
	});

	describe('cleanup sweep', () => {
		it('periodic cleanup deletes rows whose expires_at has passed', async () => {
			const s = createIdempotencyStore(client, {
				table: TABLE, acquireTtl: 1, cleanupInterval: 200
			});
			try {
				await s.acquire('sweep:1');
				await s.acquire('sweep:2');
				let count = await client.query(
					`SELECT COUNT(*)::int AS n FROM ${TABLE} WHERE svti_idempotency_key LIKE 'sweep:%'`
				);
				expect(count.rows[0].n).toBe(2);

				// The rows expire on Postgres's clock (expires_at vs now()) and
				// the sweep deletes them on a host-side interval timer, so poll
				// the table until the sweep has run - with a generous host
				// timeout - instead of sleeping a fixed window that host/VM
				// clock drift could undercut.
				const deadline = Date.now() + 20_000;
				for (;;) {
					count = await client.query(
						`SELECT COUNT(*)::int AS n FROM ${TABLE} WHERE svti_idempotency_key LIKE 'sweep:%'`
					);
					if (count.rows[0].n === 0 || Date.now() >= deadline) break;
					await wait(50);
				}
				expect(count.rows[0].n).toBe(0);
			} finally {
				s.destroy();
			}
		});
	});
});
