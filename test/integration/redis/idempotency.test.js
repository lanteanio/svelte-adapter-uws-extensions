import { hashFieldTtl } from '../helpers/capabilities.js';
/**
 * Integration tests for redis/idempotency against a real Redis 7 server.
 *
 * Exercises the ACQUIRE_SCRIPT body (SET NX EX + sentinel disambiguation)
 * end-to-end against real SET semantics: NX-collision behaviour, the EX
 * acquireTtl bound on pending slots, the long-TTL replacement on commit,
 * and the JSON round-trip through Redis strings. The mock-based suite at
 * test/redis/idempotency.test.js stays as-is; this file is additive.
 */
import { checkPendingRenewal } from '../helpers/idempotency-renewal.js';
import { describe, it, expect, beforeAll, beforeEach, afterAll } from 'vitest';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { waitRedisMs } from '../helpers/backend-clock.js';
import { createIdempotencyStore } from '../../../src/redis/idempotency.js';
import { createHashFieldTTLProbe } from '../../../src/shared/redis-version.js';

describe('redis idempotency (integration)', () => {
	let client;

	beforeAll(() => {
		client = createBackendClient({
			keyPrefix: 'inttest-idem:'
		});
	});

	beforeEach(async () => {
		await resetBackendKeys(client);
	});

	afterAll(async () => {
		await client.quit();
	});

	checkPendingRenewal(() => createIdempotencyStore(client, { acquireTtl: 1 }), ms => waitRedisMs(client, ms));

	it('renews an owner and its erasure field sharing one cluster slot', async () => {
		const store = createIdempotencyStore(client, { keyPrefix: '{owner}:', acquireTtl: 1 });
		const owner = await store.acquire('one', 1, { user: 'bob' });
		await waitRedisMs(client, 600);
		expect(await owner.renew()).toBe(true);
		await waitRedisMs(client, 600);
		expect((await store.acquire('one')).pending).toBe(true);
		await store.purgeUser(null, 'bob');
		expect(await owner.renew()).toBe(false);
	});

	it('old-server index retains long-lived results after a shorter commit', async () => {
		const info = client.redis.info;
		client.redis.info = async () => '# Server\r\nredis_version:6.2.0\r\n';
		try {
			const store = createIdempotencyStore(client);
			await (await store.acquire('long', 60, { user: 'alice' })).commit('long');
			await (await store.acquire('short', 1, { user: 'alice' })).commit('short');
			const index = client.key('idem:byuser:v2' + String.fromCharCode(0) + String.fromCharCode(0) + 'alice');
			expect(await client.redis.pttl(index)).toBeGreaterThan(55_000);
			await waitRedisMs(client.redis, 1100);
			expect(await store.purgeUser(null, 'alice')).toBeGreaterThanOrEqual(1);
			expect((await store.acquire('long')).acquired).toBe(true);
		} finally {
			client.redis.info = info;
			// Stores on one client share the capability probe; forget the faked answer.
			createHashFieldTTLProbe(client.redis).invalidate();
		}
	});

	it('keeps user erasure available beyond the hash field expiry range', async () => {
		const max = 2_251_799_813_685;
		const store = createIdempotencyStore(client, { ttlSeconds: max, acquireTtl: max });
		const slot = await store.acquire('long', undefined, { user: 'alice' });
		const key = client.key('idem:long');
		const index = client.key('idem:byuser:v2\0\0alice');
		expect(await client.redis.pttl(index)).toBeGreaterThan(max * 2000 - 5000);
		expect(await client.redis.pttl(key)).toBeGreaterThan(max * 1000 - 5000);
		await slot.commit('stored');
		expect(await client.redis.pttl(key)).toBeGreaterThan(max * 1000 - 5000);
		expect(await store.acquire('long')).toEqual({ acquired: false, result: 'stored' });
		expect(await store.purgeUser(null, 'alice')).toBe(1);
		expect(await client.redis.exists(key)).toBe(0);
	});

	it.each([undefined, 0, 5, 864000, 2_251_799_813_685])('per-acquire retention %s replaces the pending lease', async (ttl) => {
		const store = createIdempotencyStore(client);
		const slot = await store.acquire('retention', ttl);
		expect((await store.acquire('retention')).pending).toBe(true);
		await slot.commit({ ok: true });
		if (ttl === 0) {
			expect((await store.acquire('retention')).acquired).toBe(true);
		} else {
			expect(await store.acquire('retention')).toEqual({ acquired: false, result: { ok: true } });
			const remaining = await client.redis.pttl(client.key('idem:retention'));
			expect(remaining).toBeGreaterThan((ttl ?? 172800) * 1000 - 2000);
			expect(remaining).toBeLessThanOrEqual((ttl ?? 172800) * 1000);
		}
	});

	describe('ACQUIRE_SCRIPT three-state flow', () => {
		it('first acquire returns acquired with commit + abort', async () => {
			const store = createIdempotencyStore(client);
			const slot = await store.acquire('order:1');
			expect(slot.acquired).toBe(true);
			expect(typeof slot.commit).toBe('function');
			expect(typeof slot.abort).toBe('function');
		});

		it('second acquire while pending reports pending=true', async () => {
			const store = createIdempotencyStore(client);
			await store.acquire('order:2');
			const second = await store.acquire('order:2');
			expect(second.acquired).toBe(false);
			expect(second.pending).toBe(true);
			expect(second.result).toBeUndefined();
		});

		it('after commit, subsequent acquires return the cached JSON-decoded result', async () => {
			const store = createIdempotencyStore(client);
			const first = await store.acquire('order:3');
			await first.commit({ id: 3, total: 99.99, items: ['a', 'b'] });

			const second = await store.acquire('order:3');
			expect(second.acquired).toBe(false);
			expect(second.pending).toBeUndefined();
			expect(second.result).toEqual({ id: 3, total: 99.99, items: ['a', 'b'] });
		});

		it('after abort, the next acquire owns the slot again', async () => {
			const store = createIdempotencyStore(client);
			const first = await store.acquire('order:4');
			await first.abort();
			const second = await store.acquire('order:4');
			expect(second.acquired).toBe(true);
		});
	});

	describe('SET NX EX semantics (real Redis)', () => {
		it('100 concurrent acquires of the same key yield exactly one acquired and 99 pending', async () => {
			const store = createIdempotencyStore(client);
			const slots = await Promise.all(
				Array.from({ length: 100 }, () => store.acquire('race:1'))
			);
			const acquired = slots.filter((s) => s.acquired);
			const pending = slots.filter((s) => !s.acquired && s.pending);
			expect(acquired).toHaveLength(1);
			expect(pending).toHaveLength(99);
		});

		it('pending sentinel respects the acquireTtl on the Redis key', async () => {
			const store = createIdempotencyStore(client, { acquireTtl: 30 });
			await store.acquire('pending-ttl');
			const ttl = await client.redis.ttl(client.key('idem:pending-ttl'));
			expect(ttl).toBeGreaterThan(0);
			expect(ttl).toBeLessThanOrEqual(30);
		});

		it('commit replaces the sentinel with the long ttl', async () => {
			const store = createIdempotencyStore(client, { acquireTtl: 30, ttlSeconds: 7200 });
			const slot = await store.acquire('commit-ttl');
			await slot.commit({ ok: true });
			const ttl = await client.redis.ttl(client.key('idem:commit-ttl'));
			expect(ttl).toBeGreaterThan(30);
			expect(ttl).toBeLessThanOrEqual(7200);
		});

		// Runs on both backends: the single-key ACQUIRE_SCRIPT is cluster-safe and the
		// 3s backend-clock wait (waitRedisMs reads Redis TIME) is a 3x margin over the
		// 1s sentinel TTL, well past any cluster per-command latency variance.
		it('a pending sentinel that expires lets the next caller re-acquire', async () => {
			const store = createIdempotencyStore(client, { acquireTtl: 1 });
			await store.acquire('expire-me');

			// Wait well past the 1-second TTL on Redis's OWN clock (TIME): the
			// EX deadline lives in Redis, so a backend-clock wait is immune to
			// host/VM clock drift under full-suite load.
			await waitRedisMs(client, 3000);

			const next = await store.acquire('expire-me');
			expect(next.acquired).toBe(true);
		});
	});

	describe('payload JSON round-trip through Redis strings', () => {
		it('handles primitives', async () => {
			const store = createIdempotencyStore(client);
			const a = await store.acquire('p:num');
			await a.commit(42);
			expect((await store.acquire('p:num')).result).toBe(42);

			const b = await store.acquire('p:str');
			await b.commit('hello');
			expect((await store.acquire('p:str')).result).toBe('hello');

			const c = await store.acquire('p:bool');
			await c.commit(false);
			expect((await store.acquire('p:bool')).result).toBe(false);
		});

		it('treats undefined as null on commit', async () => {
			const store = createIdempotencyStore(client);
			const a = await store.acquire('p:undef');
			await a.commit(undefined);
			expect((await store.acquire('p:undef')).result).toBe(null);
		});

		it('preserves nested objects and arrays verbatim', async () => {
			const store = createIdempotencyStore(client);
			const payload = { items: [1, { nested: 'value', arr: [true, null] }], count: 2 };
			const a = await store.acquire('p:nested');
			await a.commit(payload);
			expect((await store.acquire('p:nested')).result).toEqual(payload);
		});
	});

	describe('keyPrefix isolation', () => {
		it('default idem: prefix on the wire', async () => {
			const store = createIdempotencyStore(client);
			const slot = await store.acquire('k1');
			await slot.commit('done');
			const exists = await client.redis.exists(client.key('idem:k1'));
			expect(exists).toBe(1);
		});

		it('two stores with different prefixes do not collide', async () => {
			const a = createIdempotencyStore(client, { keyPrefix: 'a:' });
			const b = createIdempotencyStore(client, { keyPrefix: 'b:' });
			const sa = await a.acquire('shared');
			await sa.commit('A wins');

			const sb = await b.acquire('shared');
			expect(sb.acquired).toBe(true);
		});
	});

	describe('purge / clear (SCAN+UNLINK)', () => {
		it('purge drops a single committed result', async () => {
			const store = createIdempotencyStore(client);
			const a = await store.acquire('purge:1');
			await a.commit('cached');
			await store.purge('purge:1');
			const fresh = await store.acquire('purge:1');
			expect(fresh.acquired).toBe(true);
		});

		it('clear wipes only keys under the prefix and leaves the rest', async () => {
			const idem = createIdempotencyStore(client, { keyPrefix: 'idem*:' });
			const other = createIdempotencyStore(client, { keyPrefix: 'idem-other:' });

			const sa = await idem.acquire('k');
			await sa.commit('A');
			const sb = await other.acquire('k');
			await sb.commit('B');

			await idem.clear();

			expect((await idem.acquire('k')).acquired).toBe(true);
			expect((await other.acquire('k')).result).toBe('B');
		});
	});

	describe('corruption resilience', () => {
		it('a stored value that does not parse as JSON is reported as pending', async () => {
			const store = createIdempotencyStore(client);
			// Plant a non-JSON, non-sentinel value directly.
			await client.redis.set(client.key('idem:corrupt'), 'not-valid-json{');
			const slot = await store.acquire('corrupt');
			expect(slot.acquired).toBe(false);
			expect(slot.pending).toBe(true);
		});
	});

	describe.skipIf(!hashFieldTtl)('byuser index field TTL', () => {
		it('keeps a second live owner discoverable among expired hash fields after an abort', async () => {
			const store = createIdempotencyStore(client);
			const meta = { user: 'sparse' };
			const keep = await store.acquire('keep', 60, meta);
			await keep.commit({ kept: true });
			const discard = await store.acquire('discard', 60, meta);
			const index = client.key('idem:byuser:v2\0\0sparse');
			await client.redis.eval(`for batch=1,16 do
				local fields = {}
				for offset=1,128 do
					local field = 'expired:' .. batch .. ':' .. offset
					redis.call('HSET', KEYS[1], field, 'aold')
					fields[#fields+1] = field
				end
				redis.call('HPEXPIRE', KEYS[1], 1, 'FIELDS', #fields, unpack(fields))
			end return 1`, 1, index);
			await waitRedisMs(client, 10);
			await discard.abort();
			expect((await store.acquire('keep')).result).toEqual({ kept: true });
			expect(await store.purgeUser(null, 'sparse')).toBe(1);
			expect(await client.redis.get(client.key('idem:keep'))).toBeNull();
		});

		// Proves the HPEXPIRE call shape against the real server (the mock
		// cannot catch an argument-order mistake the server would reject).
		// The Valkey tiers re-run this on a real Valkey 9.0+.
		it('each index field has a TTL covering the pending lease and result lifetime', async () => {
			const store = createIdempotencyStore(client, { ttlSeconds: 30 });
			const slot = await store.acquire('idx-k', undefined, { user: 'u-idx', tenant: 't1' });
			await slot.commit({ ok: 1 });

			const idxKey = client.key('idem:byuser:v2\0t1\0u-idx');
			const owner = (await client.redis.hkeys(idxKey)).find(field => field.startsWith('__idem_pending__:'));
			expect(owner).toBeDefined();
			const [ttlMs] = await client.redis.hpttl(idxKey, 'FIELDS', 1, owner);
			expect(ttlMs).toBeGreaterThan(0);
			expect(ttlMs).toBeLessThanOrEqual(90 * 1000);

			expect(await store.purgeUser('t1', 'u-idx')).toBe(1);
			expect((await store.acquire('idx-k')).acquired).toBe(true);
		});

		it('an expired owner field does not keep an otherwise empty index alive', async () => {
			const store = createIdempotencyStore(client);
			const slot = await store.acquire('idx-live', undefined, { user: 'u-live' });
			const idxKey = client.key('idem:byuser:v2\0\0u-live');
			await client.redis.hset(idxKey, '__idem_pending__:dead', 'a' + client.key('idem:idx-dead'));
			await client.redis.hpexpire(idxKey, 100, 'FIELDS', 1, '__idem_pending__:dead');
			// Past the field's TTL, but usually before the server's background
			// expiry has reclaimed it, so HLEN would still count it.
			await waitRedisMs(client, 150);

			await slot.abort();

			expect(await client.redis.exists(idxKey)).toBe(0);
		});
	});
});
