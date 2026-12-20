import { describe, it, expect, beforeEach } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createIdempotencyStore } from '../../src/redis/idempotency.js';
import { ACQUIRE_SCRIPT } from '../../src/redis/_idempotency-ownership.js';

describe('redis idempotency', () => {
	let client;
	let store;

	beforeEach(() => {
		client = mockRedisClient('test:');
		store = createIdempotencyStore(client);
	});

	describe('createIdempotencyStore', () => {
		it('returns a store with the expected API', () => {
			expect(typeof store.acquire).toBe('function');
			expect(typeof store.purge).toBe('function');
			expect(typeof store.clear).toBe('function');
		});

		it('rejects deadlines that cannot be represented before writing a pending claim', async () => {
			for (const bad of [2_251_799_813_686, Number.MAX_SAFE_INTEGER]) {
				for (const opt of ['ttlSeconds', 'acquireTtl']) {
					expect(() => createIdempotencyStore(client, { [opt]: bad })).toThrow('at most');
				}
				await expect(store.acquire('long', bad, { user: 'one' })).rejects.toThrow('at most');
			}
			expect(await client.redis.get(client.key('idem:long'))).toBeNull();
		});

		it('does not interpret an absent driver reply as a committed JSON null', async () => {
			client.redis.eval = async () => [0, null, 0];
			expect(await store.acquire('missing')).toEqual({ acquired: false, pending: true });
		});

		it('throws on non-positive ttlSeconds', () => {
			expect(() => createIdempotencyStore(client, { ttlSeconds: 0 })).toThrow('positive integer');
			expect(() => createIdempotencyStore(client, { ttlSeconds: -1 })).toThrow('positive integer');
			expect(() => createIdempotencyStore(client, { ttlSeconds: 1.5 })).toThrow('positive integer');
		});

		it('throws on non-positive acquireTtl', () => {
			expect(() => createIdempotencyStore(client, { acquireTtl: 0 })).toThrow('positive integer');
			expect(() => createIdempotencyStore(client, { acquireTtl: -1 })).toThrow('positive integer');
			expect(() => createIdempotencyStore(client, { acquireTtl: 1.5 })).toThrow('positive integer');
		});

		it('throws on non-string keyPrefix', () => {
			expect(() => createIdempotencyStore(client, { keyPrefix: 123 })).toThrow('keyPrefix');
		});

		it('accepts an empty keyPrefix', () => {
			const s = createIdempotencyStore(client, { keyPrefix: '' });
			expect(typeof s.acquire).toBe('function');
		});

		it('throws on invalid maxResultBytes', () => {
			expect(() => createIdempotencyStore(client, { maxResultBytes: 0 })).toThrow('maxResultBytes');
			expect(() => createIdempotencyStore(client, { maxResultBytes: -1 })).toThrow('maxResultBytes');
			expect(() => createIdempotencyStore(client, { maxResultBytes: 1.5 })).toThrow('maxResultBytes');
		});

		it('accepts Infinity for maxResultBytes (opt-out)', () => {
			expect(() => createIdempotencyStore(client, { maxResultBytes: Infinity })).not.toThrow();
		});
	});

	describe('maxResultBytes cap', () => {
		it('commit rejects results exceeding the default 256 KB cap', async () => {
			const s = createIdempotencyStore(client);
			const slot = await s.acquire('k-too-big');
			expect(slot.acquired).toBe(true);
			// 257 KB string -> >262144 byte JSON payload.
			const tooBig = { payload: 'x'.repeat(257 * 1024) };
			await expect(slot.commit(tooBig)).rejects.toMatchObject({
				name: 'IdempotencyResultTooLargeError',
				code: 'IDEMPOTENCY_RESULT_TOO_LARGE'
			});
		});

		it('commit succeeds for results under the cap', async () => {
			const s = createIdempotencyStore(client);
			const slot = await s.acquire('k-ok');
			expect(slot.acquired).toBe(true);
			await expect(slot.commit({ result: 'small' })).resolves.toBeUndefined();
		});

		it('honors a custom maxResultBytes', async () => {
			const s = createIdempotencyStore(client, { maxResultBytes: 32 });
			const slot = await s.acquire('k-tight');
			expect(slot.acquired).toBe(true);
			// JSON.stringify(this) is well over 32 bytes
			await expect(slot.commit({ a: 'longer than thirty-two bytes when serialized' })).rejects.toMatchObject({
				code: 'IDEMPOTENCY_RESULT_TOO_LARGE'
			});
		});

		it('error carries bytes and maxBytes properties', async () => {
			const s = createIdempotencyStore(client, { maxResultBytes: 10 });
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
		});

		it('failed commit leaves the slot as pending so abort() or expiry can clean up', async () => {
			const s = createIdempotencyStore(client, { maxResultBytes: 10 });
			const slot = await s.acquire('k-pending');
			await expect(slot.commit({ x: 'too long' })).rejects.toMatchObject({ code: 'IDEMPOTENCY_RESULT_TOO_LARGE' });

			// A second acquire should still see the slot as pending (sentinel still in place).
			const slot2 = await s.acquire('k-pending');
			expect(slot2.acquired).toBe(false);
			expect(slot2.pending).toBe(true);

			// Caller can release via the original slot.
			await slot.abort();
		});

		it('Infinity disables the cap', async () => {
			const s = createIdempotencyStore(client, { maxResultBytes: Infinity });
			const slot = await s.acquire('k-huge');
			expect(slot.acquired).toBe(true);
			const huge = { payload: 'x'.repeat(1024 * 1024) };
			await expect(slot.commit(huge)).resolves.toBeUndefined();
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
			await expect(store.acquire(42)).rejects.toThrow('non-empty');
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
			expect(second.pending).toBeUndefined();
			expect(second.result).toEqual({ orderId: 42, total: 99.99 });
		});

		it('after abort, next acquire owns the slot again', async () => {
			const first = await store.acquire('order:42');
			await first.abort();

			const second = await store.acquire('order:42');
			expect(second.acquired).toBe(true);
		});
	});

	describe('result types', () => {
		it('handles primitives', async () => {
			const a = await store.acquire('k1');
			await a.commit(42);
			expect((await store.acquire('k1')).result).toBe(42);

			const b = await store.acquire('k2');
			await b.commit('hello');
			expect((await store.acquire('k2')).result).toBe('hello');

			const c = await store.acquire('k3');
			await c.commit(true);
			expect((await store.acquire('k3')).result).toBe(true);
		});

		it('handles null', async () => {
			const a = await store.acquire('k');
			await a.commit(null);
			const b = await store.acquire('k');
			expect(b.acquired).toBe(false);
			expect(b.result).toBe(null);
		});

		it('treats undefined as null', async () => {
			const a = await store.acquire('k');
			await a.commit(undefined);
			const b = await store.acquire('k');
			expect(b.acquired).toBe(false);
			expect(b.result).toBe(null);
		});

		it('handles arrays and nested objects', async () => {
			const a = await store.acquire('k');
			const payload = { items: [1, { nested: 'value' }], count: 2 };
			await a.commit(payload);
			expect((await store.acquire('k')).result).toEqual(payload);
		});
	});

	describe('keyPrefix', () => {
		it('uses the default idem: prefix', async () => {
			await store.acquire('order:42');
			const allKeys = [...client._store.keys()];
			expect(allKeys).toContain('test:idem:order:42');
		});

		it('respects a custom keyPrefix', async () => {
			const s = createIdempotencyStore(client, { keyPrefix: 'rpc:' });
			await s.acquire('charge');
			const allKeys = [...client._store.keys()];
			expect(allKeys).toContain('test:rpc:charge');
		});

		it('isolates stores with different prefixes', async () => {
			const a = createIdempotencyStore(client, { keyPrefix: 'a:' });
			const b = createIdempotencyStore(client, { keyPrefix: 'b:' });

			const slotA = await a.acquire('shared-key');
			await slotA.commit('A wins');

			// Same key under a different prefix is a different slot
			const slotB = await b.acquire('shared-key');
			expect(slotB.acquired).toBe(true);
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

		it('purge on a missing key is a no-op', async () => {
			await store.purge('nope');
		});

		it('purge throws on empty key', async () => {
			await expect(store.purge('')).rejects.toThrow('non-empty');
		});

		it('clear drops every key under the prefix', async () => {
			const a = await store.acquire('k1');
			await a.commit(1);
			const b = await store.acquire('k2');
			await b.commit(2);

			await store.clear();

			expect((await store.acquire('k1')).acquired).toBe(true);
			expect((await store.acquire('k2')).acquired).toBe(true);
		});

		it('clear only touches keys under the configured prefix', async () => {
			const idem = createIdempotencyStore(client, { keyPrefix: 'idem:' });
			const other = createIdempotencyStore(client, { keyPrefix: 'other:' });

			const a = await idem.acquire('k');
			await a.commit('A');
			const b = await other.acquire('k');
			await b.commit('B');

			await idem.clear();

			expect((await idem.acquire('k')).acquired).toBe(true);
			// Other store untouched
			expect((await other.acquire('k')).result).toBe('B');
		});
	});

	describe('commit semantics', () => {
		it('commit overwrites a prior pending sentinel', async () => {
			const a = await store.acquire('k');
			// Before commit, a peek would see pending
			const peek = await store.acquire('k');
			expect(peek.pending).toBe(true);

			await a.commit('done');

			// After commit, it's a result
			const after = await store.acquire('k');
			expect(after.result).toBe('done');
		});

		it('a stored value that does not parse as JSON is treated as missing', async () => {
			// Plant a corrupted entry directly
			client._store.set('test:idem:k', 'not-valid-json{');

			const slot = await store.acquire('k');
			// Mock returns the raw value; the store falls back to pending
			// rather than throwing, so callers can recover.
			expect(slot.acquired).toBe(false);
			expect(slot.pending).toBe(true);
		});
	});

	describe('stale owner (lease token)', () => {
		it('a stale commit throws IdempotencyLeaseLostError and leaves the successor slot intact', async () => {
			const a = await store.acquire('order:99');
			expect(a.acquired).toBe(true);

			// Simulate the pending acquireTtl expiring: Redis drops the key.
			client._store.delete('test:idem:order:99');

			// A successor re-acquires the freed slot with a fresh owner token.
			const b = await store.acquire('order:99');
			expect(b.acquired).toBe(true);

			// The stale owner, unaware it lost the lease, tries to commit.
			await expect(a.commit({ from: 'A' })).rejects.toMatchObject({
				name: 'IdempotencyLeaseLostError',
				code: 'IDEMPOTENCY_LEASE_LOST'
			});

			// The successor's slot is untouched: it can still commit its own result.
			await b.commit({ from: 'B' });
			expect((await store.acquire('order:99')).result).toEqual({ from: 'B' });
		});

		it('a stale abort is a no-op that leaves the successor slot intact', async () => {
			const a = await store.acquire('order:100');
			client._store.delete('test:idem:order:100');
			const b = await store.acquire('order:100');
			expect(b.acquired).toBe(true);

			// The stale owner's abort must not release the successor's slot.
			await expect(a.abort()).resolves.toBeUndefined();

			// The successor is still the pending owner and can still commit.
			expect((await store.acquire('order:100')).pending).toBe(true);
			await b.commit({ from: 'B' });
			expect((await store.acquire('order:100')).result).toEqual({ from: 'B' });
		});

		it('the owning caller still commits and aborts normally (token matches)', async () => {
			const a = await store.acquire('order:101');
			await expect(a.commit({ ok: 1 })).resolves.toBeUndefined();
			expect((await store.acquire('order:101')).result).toEqual({ ok: 1 });

			const c = await store.acquire('order:102');
			await expect(c.abort()).resolves.toBeUndefined();
			expect((await store.acquire('order:102')).acquired).toBe(true);
		});

		it('a lost-lease commit does not index the key under the losing owner (no cross-user over-delete)', async () => {
			// User A acquires with right-to-erasure metadata, then its slot expires.
			const a = await store.acquire('order:shared', undefined, { user: 'uA', tenant: 't1' });
			expect(a.acquired).toBe(true);
			client._store.delete('test:idem:order:shared');

			// A DIFFERENT user re-acquires the freed slot and commits its own result.
			const b = await store.acquire('order:shared', undefined, { user: 'uB', tenant: 't1' });
			expect(b.acquired).toBe(true);
			await b.commit({ owner: 'B' });

			// The stale owner commits late -> lease lost -> writes NOTHING, not even
			// the forget index (the cache key now holds uB's result).
			await expect(a.commit({ owner: 'A' })).rejects.toMatchObject({ code: 'IDEMPOTENCY_LEASE_LOST' });

			// uA's erasure must not touch uB's committed result.
			expect(await store.purgeUser('t1', 'uA')).toBe(0);
			expect((await store.acquire('order:shared')).result).toEqual({ owner: 'B' });

			// uB's own erasure still finds and removes it.
			expect(await store.purgeUser('t1', 'uB')).toBe(1);
			expect((await store.acquire('order:shared')).acquired).toBe(true);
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
			expect(await client.redis.get(client.key('idem:zero-ttl:concurrent'))).toBeNull();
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

		it('resolves concurrent waiters as pending when the zero-ttl owner aborts or is purged', async () => {
			const first = await store.acquire('zero-ttl:abort', 0);
			const waiter = store.acquire('zero-ttl:abort', 0);
			await first.abort();
			expect(await waiter).toEqual({ acquired: false, pending: true });

			const owner = await store.acquire('zero-ttl:erased', 0, { user: 'u1', tenant: 't1' });
			const waiter2 = store.acquire('zero-ttl:erased', 0, { user: 'u1', tenant: 't1' });
			expect(await store.purgeUser('t1', 'u1')).toBe(1);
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

		it('lets a waiter acquire for itself when the owner never reached Redis', async () => {
			const failing = mockRedisClient('test:');
			let failures = 1;
			const define = failing.redis.defineCommand.bind(failing.redis);
			failing.redis.defineCommand = (name, definition) => {
				define(name, definition);
				const run = failing.redis[name].bind(failing.redis);
				failing.redis[name] = async (...args) => {
					if (definition.lua === ACQUIRE_SCRIPT && failures > 0) {
						failures--;
						throw new Error('ECONNRESET');
					}
					return run(...args);
				};
			};
			const zero = createIdempotencyStore(failing);
			const owner = zero.acquire('zero-ttl:owner-fails', 0);
			const waiter = zero.acquire('zero-ttl:owner-fails', 0);
			const others = [zero.acquire('zero-ttl:owner-fails', 0), zero.acquire('zero-ttl:owner-fails', 0)];
			await expect(owner).rejects.toThrow('ECONNRESET');
			const slot = await waiter;
			expect(slot.acquired).toBe(true);
			await slot.commit({ charged: 1 });
			expect(await Promise.all(others)).toEqual([
				{ acquired: false, result: { charged: 1 } },
				{ acquired: false, result: { charged: 1 } }
			]);
			expect(await failing.redis.get(failing.key('idem:zero-ttl:owner-fails'))).toBeNull();
		});

		it('tries once more for the waiters when the owner fails, then hands them that error', async () => {
			const failing = mockRedisClient('test:');
			let attempts = 0;
			const define = failing.redis.defineCommand.bind(failing.redis);
			failing.redis.defineCommand = (name, definition) => {
				define(name, definition);
				const run = failing.redis[name].bind(failing.redis);
				failing.redis[name] = async (...args) => {
					if (definition.lua === ACQUIRE_SCRIPT) {
						attempts++;
						throw new Error('ECONNRESET ' + attempts);
					}
					return run(...args);
				};
			};
			const zero = createIdempotencyStore(failing);
			const calls = Array.from({ length: 5 }, () => zero.acquire('zero-ttl:down', 0));
			const outcomes = await Promise.allSettled(calls);
			expect(outcomes.map((o) => o.status === 'rejected' && o.reason.message)).toEqual([
				'ECONNRESET 1', 'ECONNRESET 2', 'ECONNRESET 2', 'ECONNRESET 2', 'ECONNRESET 2'
			]);
			expect(attempts).toBe(2);
		});

		it('gives callers that arrive during the retry a retry of their own', async () => {
			const flaky = mockRedisClient('test:');
			let attempts = 0;
			const gates = [];
			const define = flaky.redis.defineCommand.bind(flaky.redis);
			flaky.redis.defineCommand = (name, definition) => {
				define(name, definition);
				const run = flaky.redis[name].bind(flaky.redis);
				flaky.redis[name] = async (...args) => {
					if (definition.lua === ACQUIRE_SCRIPT && ++attempts <= 2) {
						const attempt = attempts;
						await new Promise((release) => gates.push(release));
						throw new Error('ECONNRESET ' + attempt);
					}
					return run(...args);
				};
			};
			const settle = (p) => p.then((v) => v, (e) => e.message);
			const until = async (check) => { for (let i = 0; i < 100 && !check(); i++) await new Promise((r) => setImmediate(r)); };
			const zero = createIdempotencyStore(flaky);
			const first = Array.from({ length: 3 }, () => settle(zero.acquire('zero-ttl:blip', 0)));
			await until(() => gates.length === 1);
			gates[0]();
			await until(() => gates.length === 2);
			const later = Array.from({ length: 3 }, () => settle(zero.acquire('zero-ttl:blip', 0)));
			gates[1]();
			expect(await Promise.all(first)).toEqual(['ECONNRESET 1', 'ECONNRESET 2', 'ECONNRESET 2']);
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
			const failing = mockRedisClient('test:');
			let attempts = 0;
			const define = failing.redis.defineCommand.bind(failing.redis);
			failing.redis.defineCommand = (name, definition) => {
				define(name, definition);
				const run = failing.redis[name].bind(failing.redis);
				failing.redis[name] = async (...args) => {
					if (definition.lua === ACQUIRE_SCRIPT) {
						attempts++;
						throw undefined;
					}
					return run(...args);
				};
			};
			const zero = createIdempotencyStore(failing);
			const outcomes = await Promise.allSettled(Array.from({ length: 4 }, () => zero.acquire('zero-ttl:undefined', 0)));
			expect(outcomes).toEqual(Array.from({ length: 4 }, () => ({ status: 'rejected', reason: undefined })));
			expect(attempts).toBe(2);
		});
	});

	describe('ready()', () => {
		it('resolves immediately (no DDL on Redis)', async () => {
			await expect(store.ready()).resolves.toBeUndefined();
		});
	});
});
