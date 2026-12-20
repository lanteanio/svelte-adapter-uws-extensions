import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { mockPgClient } from '../helpers/mock-pg.js';
import { createIdempotencyStore } from '../../src/postgres/idempotency.js';
import { createTaskRunner } from '../../src/postgres/tasks.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';

describe('postgres idempotency', () => {
	let client;
	let store;

	beforeEach(() => {
		vi.restoreAllMocks();
		client = mockPgClient();
		store = createIdempotencyStore(client, { cleanupInterval: 0 });
	});

	afterEach(() => {
		store.destroy();
	});

	describe('createIdempotencyStore', () => {
		it('returns a store with the expected API', () => {
			expect(typeof store.acquire).toBe('function');
			expect(typeof store.purge).toBe('function');
			expect(typeof store.clear).toBe('function');
			expect(typeof store.destroy).toBe('function');
		});

		it('throws on non-positive ttlSeconds', () => {
			expect(() => createIdempotencyStore(client, { ttlSeconds: 0, cleanupInterval: 0 })).toThrow('positive integer');
			expect(() => createIdempotencyStore(client, { ttlSeconds: -1, cleanupInterval: 0 })).toThrow('positive integer');
			expect(() => createIdempotencyStore(client, { ttlSeconds: 1.5, cleanupInterval: 0 })).toThrow('positive integer');
		});

		it('throws on non-positive acquireTtl', () => {
			expect(() => createIdempotencyStore(client, { acquireTtl: 0, cleanupInterval: 0 })).toThrow('positive integer');
			expect(() => createIdempotencyStore(client, { acquireTtl: -1, cleanupInterval: 0 })).toThrow('positive integer');
		});

		it('rejects ttlSeconds, acquireTtl, and per-call ttlSec above the Postgres-safe MAX_TTL_SECONDS cap before hitting Postgres', async () => {
			const MAX_TTL_SECONDS = 315_360_000;
			const maxTtlStore = createIdempotencyStore(client, { ttlSeconds: MAX_TTL_SECONDS, autoMigrate: false, cleanupInterval: 0 });
			const maxAcquireStore = createIdempotencyStore(client, { acquireTtl: MAX_TTL_SECONDS, autoMigrate: false, cleanupInterval: 0 });
			maxTtlStore.destroy();
			maxAcquireStore.destroy();

			for (const bad of [MAX_TTL_SECONDS + 1, 2_147_483_648, Number.MAX_SAFE_INTEGER]) {
				expect(() => createIdempotencyStore(client, { ttlSeconds: bad, cleanupInterval: 0 })).toThrow(`at most ${MAX_TTL_SECONDS}`);
				expect(() => createIdempotencyStore(client, { acquireTtl: bad, cleanupInterval: 0 })).toThrow(`at most ${MAX_TTL_SECONDS}`);
			}

			await store.ready();
			const querySpy = vi.spyOn(client, 'query');
			await expect(store.acquire('too-long', MAX_TTL_SECONDS + 1)).rejects.toThrow(`at most ${MAX_TTL_SECONDS}`);
			await expect(store.acquire('way-too-long', Number.MAX_SAFE_INTEGER)).rejects.toThrow(`at most ${MAX_TTL_SECONDS}`);
			expect(querySpy).not.toHaveBeenCalled();
			expect(client._getIdemRows().size).toBe(0);
		});

		it('throws on invalid table name', () => {
			expect(() => createIdempotencyStore(client, { table: 'drop table;--', cleanupInterval: 0 })).toThrow('invalid table name');
			expect(() => createIdempotencyStore(client, { table: '123bad', cleanupInterval: 0 })).toThrow('invalid table name');
		});

		it('throws on reserved Postgres schema names (pg_*, information_schema*)', () => {
			expect(() => createIdempotencyStore(client, { table: 'pg_class', cleanupInterval: 0 })).toThrow('reserved Postgres schema');
			expect(() => createIdempotencyStore(client, { table: 'pg_authid', cleanupInterval: 0 })).toThrow('reserved Postgres schema');
			expect(() => createIdempotencyStore(client, { table: 'PG_TYPE', cleanupInterval: 0 })).toThrow('reserved Postgres schema');
			expect(() => createIdempotencyStore(client, { table: 'information_schema_tables', cleanupInterval: 0 })).toThrow('reserved Postgres schema');
			expect(() => createIdempotencyStore(client, { table: 'INFORMATION_SCHEMA_columns', cleanupInterval: 0 })).toThrow('reserved Postgres schema');
		});

		it('throws on invalid maxResultBytes', () => {
			expect(() => createIdempotencyStore(client, { maxResultBytes: 0, cleanupInterval: 0 })).toThrow('maxResultBytes');
			expect(() => createIdempotencyStore(client, { maxResultBytes: -1, cleanupInterval: 0 })).toThrow('maxResultBytes');
			expect(() => createIdempotencyStore(client, { maxResultBytes: 1.5, cleanupInterval: 0 })).toThrow('maxResultBytes');
		});

		it('accepts Infinity for maxResultBytes (opt-out)', () => {
			expect(() => createIdempotencyStore(client, { maxResultBytes: Infinity, cleanupInterval: 0 })).not.toThrow();
		});
	});

	describe('maxResultBytes cap', () => {
		it('commit rejects results exceeding the default 256 KB cap', async () => {
			const s = createIdempotencyStore(client, { cleanupInterval: 0 });
			const slot = await s.acquire('k-too-big');
			expect(slot.acquired).toBe(true);
			const tooBig = { payload: 'x'.repeat(257 * 1024) };
			await expect(slot.commit(tooBig)).rejects.toMatchObject({
				name: 'IdempotencyResultTooLargeError',
				code: 'IDEMPOTENCY_RESULT_TOO_LARGE'
			});
			s.destroy();
		});

		it('refuses non-JSON result values and leaves the owner able to commit', async () => {
			const s = createIdempotencyStore(client, { cleanupInterval: 0 });
			const slot = await s.acquire('no-json');
			await expect(slot.commit(Symbol())).rejects.toThrow('result must be JSON serializable');
			await expect(slot.commit('valid')).resolves.toBeUndefined();
			s.destroy();
		});

		it('commit succeeds for results under the cap', async () => {
			const s = createIdempotencyStore(client, { cleanupInterval: 0 });
			const slot = await s.acquire('k-ok');
			expect(slot.acquired).toBe(true);
			await expect(slot.commit({ result: 'small' })).resolves.toBeUndefined();
			s.destroy();
		});

		it('error carries bytes and maxBytes properties', async () => {
			const s = createIdempotencyStore(client, { maxResultBytes: 10, cleanupInterval: 0 });
			const slot = await s.acquire('k-err');
			expect(slot.acquired).toBe(true);
			try {
				await slot.commit({ longField: 'longer than ten bytes' });
				throw new Error('should have rejected');
			} catch (err) {
				expect(err.code).toBe('IDEMPOTENCY_RESULT_TOO_LARGE');
				expect(err.maxBytes).toBe(10);
				expect(err.bytes).toBeGreaterThan(10);
			}
			s.destroy();
		});

		it('failed commit does NOT issue an UPDATE (row stays pending)', async () => {
			const s = createIdempotencyStore(client, { maxResultBytes: 10, cleanupInterval: 0 });
			const slot = await s.acquire('k-pending');
			const querySpy = vi.spyOn(client, 'query');
			await expect(slot.commit({ x: 'too long' })).rejects.toMatchObject({ code: 'IDEMPOTENCY_RESULT_TOO_LARGE' });
			// commit() should have thrown BEFORE calling client.query for the UPDATE.
			const commitCalls = querySpy.mock.calls.filter(([q]) => {
				const text = typeof q === 'string' ? q : q?.text;
				return text && text.includes('SET status');
			});
			expect(commitCalls.length).toBe(0);
			s.destroy();
		});

		it('Infinity disables the cap', async () => {
			const s = createIdempotencyStore(client, { maxResultBytes: Infinity, cleanupInterval: 0 });
			const slot = await s.acquire('k-huge');
			expect(slot.acquired).toBe(true);
			const huge = { payload: 'x'.repeat(1024 * 1024) };
			await expect(slot.commit(huge)).resolves.toBeUndefined();
			s.destroy();
		});
	});

	describe('acquire - basic flow', () => {
		it('first acquire returns acquired with commit and abort', async () => {
			const slot = await store.acquire('order:42');
			expect(slot.acquired).toBe(true);
			expect(typeof slot.commit).toBe('function');
			expect(typeof slot.abort).toBe('function');
		});

		it('throws on empty key', async () => {
			await expect(store.acquire('')).rejects.toThrow('non-empty');
			await expect(store.acquire(null)).rejects.toThrow('non-empty');
			await expect(store.acquire(undefined)).rejects.toThrow('non-empty');
		});

		it('second acquire while pending returns pending', async () => {
			await store.acquire('order:42');
			const second = await store.acquire('order:42');
			expect(second.acquired).toBe(false);
			expect(second.pending).toBe(true);
			expect(second.result).toBeUndefined();
		});

		it('after commit, subsequent acquires return the cached result', async () => {
			const first = await store.acquire('order:42');
			await first.commit({ orderId: 42, total: 99.99 });

			const second = await store.acquire('order:42');
			expect(second.acquired).toBe(false);
			expect(second.result).toEqual({ orderId: 42, total: 99.99 });
		});

		it('after abort, next acquire owns the slot again', async () => {
			const first = await store.acquire('order:42');
			await first.abort();

			const second = await store.acquire('order:42');
			expect(second.acquired).toBe(true);
		});
	});

	describe('refused keys and owners', () => {
		it('refuses NUL and malformed text before sending a query', async () => {
			await store.ready();
			const query = vi.spyOn(client, 'query');
			for (const bad of ['a\0b', 'a\ud83d']) {
				await expect(store.acquire(bad)).rejects.toThrow('postgres idempotency: idempotencyKey');
				await expect(store.purge(bad)).rejects.toThrow('postgres idempotency: idempotencyKey');
				await expect(store.acquire('key', 60, { user: bad })).rejects.toThrow('postgres idempotency: user');
				await expect(store.acquire('key', 60, { user: 'u', tenant: bad })).rejects.toThrow('postgres idempotency: tenant');
				await expect(store.purgeUser(null, bad)).rejects.toThrow('postgres idempotency: user');
				await expect(store.purgeUser(bad, 'u')).rejects.toThrow('postgres idempotency: tenant');
			}
			expect(query).not.toHaveBeenCalled();
		});

		it('leaves a breaker shared with tasks healthy when an owner is too long', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			const shared = createIdempotencyStore(client, { cleanupInterval: 0, breaker });
			const runner = createTaskRunner(client, {
				idempotency: shared, breaker, forgetUserId: () => 'x'.repeat(3000),
				cleanupInterval: 0, recoveryInterval: 0, dispatchInterval: 0
			});
			try {
				runner.register('work', async () => 'done');
				await expect(runner.run('work', { idempotencyKey: 'key' })).rejects.toThrow('2684 UTF-8 bytes');
				expect(breaker.state).toBe('healthy');
			} finally {
				runner.destroy();
				shared.destroy();
				breaker.destroy();
			}
		});
	});

	describe('result types', () => {
		it('handles primitives, null, and undefined-as-null', async () => {
			const a = await store.acquire('a');
			await a.commit(42);
			expect((await store.acquire('a')).result).toBe(42);

			const b = await store.acquire('b');
			await b.commit(null);
			expect((await store.acquire('b')).result).toBe(null);

			const c = await store.acquire('c');
			await c.commit(undefined);
			expect((await store.acquire('c')).result).toBe(null);
		});

		it('handles nested objects and arrays', async () => {
			const a = await store.acquire('k');
			const payload = { items: [1, { nested: 'value' }], count: 2 };
			await a.commit(payload);
			expect((await store.acquire('k')).result).toEqual(payload);
		});
	});

	describe('takeover after expiration', () => {
		it('a pending row whose acquireTtl has passed can be taken over', async () => {
			const s = createIdempotencyStore(client, { acquireTtl: 1, cleanupInterval: 0 });
			const now = Date.now();
			vi.spyOn(Date, 'now').mockReturnValue(now);

			const first = await s.acquire('k');
			expect(first.acquired).toBe(true);
			// Owner crashes; slot is left pending.

			// Advance time past the acquireTtl (1 second).
			Date.now.mockReturnValue(now + 2000);

			const second = await s.acquire('k');
			expect(second.acquired).toBe(true);

			s.destroy();
		});

		it('a committed row whose ttl has passed is treated as missing', async () => {
			const s = createIdempotencyStore(client, { ttlSeconds: 1, cleanupInterval: 0 });
			const now = Date.now();
			vi.spyOn(Date, 'now').mockReturnValue(now);

			const first = await s.acquire('k');
			await first.commit('cached');
			expect((await s.acquire('k')).result).toBe('cached');

			// Advance time past the result ttl (1 second).
			Date.now.mockReturnValue(now + 2000);

			const fresh = await s.acquire('k');
			expect(fresh.acquired).toBe(true);

			s.destroy();
		});
	});

	describe('cleanup', () => {
		it('cleanup removes expired rows', async () => {
			const s = createIdempotencyStore(client, { acquireTtl: 1, cleanupInterval: 50 });
			const now = Date.now();
			vi.spyOn(Date, 'now').mockReturnValue(now);

			await s.acquire('k1');
			await s.acquire('k2');
			expect(client._getIdemRows().size).toBe(2);

			Date.now.mockReturnValue(now + 2000);

			// Wait for one cleanup tick.
			await new Promise((r) => setTimeout(r, 80));

			expect(client._getIdemRows().size).toBe(0);

			s.destroy();
		});

		it('disabling cleanup keeps the timer off', () => {
			const s = createIdempotencyStore(client, { cleanupInterval: 0 });
			s.destroy();
		});
	});

	describe('purge / clear', () => {
		it('purge drops a single committed result', async () => {
			const a = await store.acquire('k');
			await a.commit('cached');
			expect((await store.acquire('k')).result).toBe('cached');

			await store.purge('k');
			const fresh = await store.acquire('k');
			expect(fresh.acquired).toBe(true);
		});

		it('purge throws on empty key', async () => {
			await expect(store.purge('')).rejects.toThrow('non-empty');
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

	describe('stale owner (owner token)', () => {
		it('a stale commit throws IdempotencyLeaseLostError and leaves the successor row intact', async () => {
			const s = createIdempotencyStore(client, { acquireTtl: 1, cleanupInterval: 0 });
			const now = Date.now();
			vi.spyOn(Date, 'now').mockReturnValue(now);

			const a = await s.acquire('order:99');
			expect(a.acquired).toBe(true);

			// Advance past the acquireTtl so a successor can take the row over,
			// re-stamping the owner_token.
			Date.now.mockReturnValue(now + 2000);
			const b = await s.acquire('order:99');
			expect(b.acquired).toBe(true);

			// The stale owner's commit matches zero rows (its token was replaced).
			await expect(a.commit({ from: 'A' })).rejects.toMatchObject({
				name: 'IdempotencyLeaseLostError',
				code: 'IDEMPOTENCY_LEASE_LOST'
			});

			// The successor's row is untouched and it can still commit its result.
			await b.commit({ from: 'B' });
			expect((await s.acquire('order:99')).result).toEqual({ from: 'B' });

			s.destroy();
		});

		it('a stale abort is a no-op that leaves the successor row intact', async () => {
			const s = createIdempotencyStore(client, { acquireTtl: 1, cleanupInterval: 0 });
			const now = Date.now();
			vi.spyOn(Date, 'now').mockReturnValue(now);

			const a = await s.acquire('order:100');
			Date.now.mockReturnValue(now + 2000);
			const b = await s.acquire('order:100');
			expect(b.acquired).toBe(true);

			// The stale owner's abort must not delete the successor's row.
			await expect(a.abort()).resolves.toBeUndefined();

			// The successor still owns the pending row and can commit.
			expect((await s.acquire('order:100')).pending).toBe(true);
			await b.commit({ from: 'B' });
			expect((await s.acquire('order:100')).result).toEqual({ from: 'B' });

			s.destroy();
		});

		it('the owning caller still commits and aborts normally (token matches)', async () => {
			const a = await store.acquire('order:101');
			await expect(a.commit({ ok: 1 })).resolves.toBeUndefined();
			expect((await store.acquire('order:101')).result).toEqual({ ok: 1 });

			const c = await store.acquire('order:102');
			await expect(c.abort()).resolves.toBeUndefined();
			expect((await store.acquire('order:102')).acquired).toBe(true);
		});

		it('abort() after commit() is a no-op and leaves the committed result intact', async () => {
			const slot = await store.acquire('order:post-commit-abort');
			await slot.commit({ charged: true });

			await expect(slot.abort()).resolves.toBeUndefined();

			// Committed row must remain cached rather than re-arming retries.
			const retry = await store.acquire('order:post-commit-abort');
			expect(retry.acquired).toBe(false);
			expect(retry.pending).toBeUndefined();
			expect(retry.result).toEqual({ charged: true });
		});

		it('double commit() throws IdempotencyLeaseLostError and does not overwrite the committed result', async () => {
			const slot = await store.acquire('order:double-commit');
			await slot.commit({ version: 1 });

			await expect(slot.commit({ version: 2 })).rejects.toMatchObject({
				name: 'IdempotencyLeaseLostError',
				code: 'IDEMPOTENCY_LEASE_LOST'
			});

			const cached = await store.acquire('order:double-commit');
			expect(cached.acquired).toBe(false);
			expect(cached.result).toEqual({ version: 1 });
		});

		it('discard (ttlSec = 0) only deletes pending rows and never deletes a committed row', async () => {
			const slot = await store.acquire('order:discard-once', 0);
			await expect(slot.commit({ ignored: true })).resolves.toBeUndefined();
			// Repeat discard after row is gone throws lease-lost.
			await expect(slot.commit({ ignored: true })).rejects.toMatchObject({
				name: 'IdempotencyLeaseLostError',
				code: 'IDEMPOTENCY_LEASE_LOST'
			});

			// Even if the row with matching owner_token is already committed,
			// discard must not delete it and must reject with IdempotencyLeaseLostError.
			const committedSlot = await store.acquire('order:discard-committed', 0);
			const row = client._getIdemRows().get('order:discard-committed');
			row.status = 'committed';
			row.result = { durable: true };

			await expect(committedSlot.commit({ ignored: true })).rejects.toMatchObject({
				name: 'IdempotencyLeaseLostError',
				code: 'IDEMPOTENCY_LEASE_LOST'
			});
			expect((await store.acquire('order:discard-committed')).result).toEqual({ durable: true });
		});
	});

	describe('ttlSec = 0 concurrent in-flight dedup', () => {
		it('deduplicates concurrent in-flight callers without caching sequential calls', async () => {
			let executions = 0;
			let release;
			const gate = new Promise((resolve) => { release = resolve; });

			async function runOnce() {
				const slot = await store.acquire('zero-ttl:concurrent', 0);
				if (!slot.acquired) return slot;
				executions++;
				await gate;
				const value = { run: executions, ok: true };
				await slot.commit(value);
				return { acquired: true, result: value };
			}

			const first = runOnce();
			const second = runOnce();
			const third = runOnce();

			release();
			const [r1, r2, r3] = await Promise.all([first, second, third]);
			expect(executions).toBe(1);
			expect(r1).toEqual({ acquired: true, result: { run: 1, ok: true } });
			expect(r2).toEqual({ acquired: false, result: { run: 1, ok: true } });
			expect(r3).toEqual({ acquired: false, result: { run: 1, ok: true } });

			// Sequential call after commit must NOT see a cached result.
			const seq = await store.acquire('zero-ttl:concurrent', 0);
			expect(seq.acquired).toBe(true);
			await seq.commit({ run: 2 });
			expect(client._getIdemRows().has('zero-ttl:concurrent')).toBe(false);
		});

		it('boxes committed thenables so Promise resolution does not assimilate them', async () => {
			let thenCalls = 0;
			const thenable = {
				marker: 'exact-object',
				then(resolve) {
					thenCalls++;
					resolve('assimilated');
				}
			};

			const first = await store.acquire('zero-ttl:thenable', 0);
			expect(first.acquired).toBe(true);
			const waiter = store.acquire('zero-ttl:thenable', 0);
			await first.commit(thenable);

			const second = await waiter;
			expect(second.acquired).toBe(false);
			expect(second.result).toBe(thenable);
			expect(thenCalls).toBe(0);
		});

		it('resolves concurrent waiters as pending on abort or purgeUser', async () => {
			const first = await store.acquire('zero-ttl:abort', 0);
			const waiter = store.acquire('zero-ttl:abort', 0);
			await first.abort();
			expect(await waiter).toEqual({ acquired: false, pending: true });

			const owner = await store.acquire('zero-ttl:erased', 0, { user: 'u1', tenant: 42 });
			const waiter2 = store.acquire('zero-ttl:erased', 0, { user: 'u1', tenant: 42 });
			expect(await store.purgeUser(42, 'u1')).toBe(1);
			expect(await waiter2).toEqual({ acquired: false, pending: true });
			await expect(owner.commit({ secret: true })).rejects.toMatchObject({ code: 'IDEMPOTENCY_LEASE_LOST' });
		});

		it('does not double-execute when owner commits immediately after waiter starts', async () => {
			const first = await store.acquire('zero-ttl:immediate-commit', 0);
			expect(first.acquired).toBe(true);
			const waiter = store.acquire('zero-ttl:immediate-commit', 0);
			await first.commit({ charged: 1 });
			expect(await waiter).toEqual({ acquired: false, result: { charged: 1 } });
		});

		it('lets a waiter acquire for itself when the owner never reached the database', async () => {
			const query = client.query.bind(client);
			let failures = 1;
			client.query = async (config, ...rest) => {
				if (typeof config === 'object' && String(config.name).startsWith('idem_acquire_') && failures > 0) {
					failures--;
					throw Object.assign(new Error('connection reset'), { code: 'ECONNRESET' });
				}
				return query(config, ...rest);
			};
			const owner = store.acquire('zero-ttl:owner-fails', 0);
			const waiter = store.acquire('zero-ttl:owner-fails', 0);
			const others = [store.acquire('zero-ttl:owner-fails', 0), store.acquire('zero-ttl:owner-fails', 0)];
			await expect(owner).rejects.toThrow('connection reset');
			const slot = await waiter;
			expect(slot.acquired).toBe(true);
			await slot.commit({ charged: 1 });
			expect(await Promise.all(others)).toEqual([
				{ acquired: false, result: { charged: 1 } },
				{ acquired: false, result: { charged: 1 } }
			]);
			expect(client._getIdemRows().has('zero-ttl:owner-fails')).toBe(false);
		});

		it('tries once more for the waiters when the owner fails, then hands them that error', async () => {
			const query = client.query.bind(client);
			let attempts = 0;
			client.query = async (config, ...rest) => {
				if (typeof config === 'object' && String(config.name).startsWith('idem_acquire_')) {
					attempts++;
					throw Object.assign(new Error('connection reset ' + attempts), { code: 'ECONNRESET' });
				}
				return query(config, ...rest);
			};
			const calls = Array.from({ length: 5 }, () => store.acquire('zero-ttl:down', 0));
			const outcomes = await Promise.allSettled(calls);
			expect(outcomes.map((o) => o.status === 'rejected' && o.reason.message)).toEqual([
				'connection reset 1', 'connection reset 2', 'connection reset 2', 'connection reset 2', 'connection reset 2'
			]);
			expect(attempts).toBe(2);
		});

		it('gives callers that arrive during the retry a retry of their own', async () => {
			const query = client.query.bind(client);
			let attempts = 0;
			const gates = [];
			client.query = async (config, ...rest) => {
				if (typeof config === 'object' && String(config.name).startsWith('idem_acquire_') && ++attempts <= 2) {
					const attempt = attempts;
					await new Promise((release) => gates.push(release));
					throw Object.assign(new Error('connection reset ' + attempt), { code: 'ECONNRESET' });
				}
				return query(config, ...rest);
			};
			const settle = (p) => p.then((v) => v, (e) => e.message);
			const until = async (check) => { for (let i = 0; i < 100 && !check(); i++) await new Promise((r) => setImmediate(r)); };
			const first = Array.from({ length: 3 }, () => settle(store.acquire('zero-ttl:blip', 0)));
			await until(() => gates.length === 1);
			gates[0]();
			await until(() => gates.length === 2);
			const later = Array.from({ length: 3 }, () => settle(store.acquire('zero-ttl:blip', 0)));
			gates[1]();
			expect(await Promise.all(first)).toEqual(['connection reset 1', 'connection reset 2', 'connection reset 2']);
			const slot = await later[0];
			expect(slot.acquired).toBe(true);
			await slot.commit({ charged: 1 });
			expect(await Promise.all(later.slice(1))).toEqual([
				{ acquired: false, result: { charged: 1 } },
				{ acquired: false, result: { charged: 1 } }
			]);
			expect(attempts).toBe(3);
		});

		it('rejects waiters with the error of a failed retry even when it is undefined', async () => {
			const query = client.query.bind(client);
			let attempts = 0;
			client.query = async (config, ...rest) => {
				if (typeof config === 'object' && String(config.name).startsWith('idem_acquire_')) {
					attempts++;
					throw undefined;
				}
				return query(config, ...rest);
			};
			const outcomes = await Promise.allSettled(Array.from({ length: 4 }, () => store.acquire('zero-ttl:undefined', 0)));
			expect(outcomes).toEqual(Array.from({ length: 4 }, () => ({ status: 'rejected', reason: undefined })));
			expect(attempts).toBe(2);
		});

		it('keeps waiters across destroy so the running owner still answers them', async () => {
			const local = createIdempotencyStore(client, { cleanupInterval: 0 });
			const owner = await local.acquire('zero-ttl:destroy', 0);
			const waiter = local.acquire('zero-ttl:destroy', 0);
			local.destroy();
			await owner.commit({ kept: true });
			expect(await waiter).toEqual({ acquired: false, result: { kept: true } });
		});
	});

	describe('ready()', () => {
		it('resolves once the table migration completes', async () => {
			await expect(store.ready()).resolves.toBeUndefined();
		});

		it('is idempotent', async () => {
			await store.ready();
			await store.ready();
		});
	});
});
