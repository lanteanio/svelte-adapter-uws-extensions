import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { inspect } from 'node:util';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createRateLimit } from '../../src/redis/ratelimit.js';
import { createMetrics } from '../../src/prometheus/index.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { EXTENSIONS_ERROR_IDS } from '../../src/error-registry.js';
import { registeredRecord } from '../helpers/diagnostic-line.js';

function mockWs(userData = {}) {
	return { getUserData: () => userData };
}

describe('redis ratelimit', () => {
	let client;
	let limiter;

	beforeEach(() => {
		vi.restoreAllMocks();
		client = mockRedisClient('test:');
		limiter = createRateLimit(client, { points: 5, interval: 1000 });
	});

	describe('createRateLimit', () => {
		it('returns a limiter with the expected API', () => {
			expect(typeof limiter.consume).toBe('function');
			expect(typeof limiter.reset).toBe('function');
			expect(typeof limiter.ban).toBe('function');
			expect(typeof limiter.unban).toBe('function');
			expect(typeof limiter.clear).toBe('function');
		});

		it('throws on missing options', () => {
			expect(() => createRateLimit(client)).toThrow('options object is required');
		});

		it('throws on non-positive points', () => {
			expect(() => createRateLimit(client, { points: 0, interval: 1000 })).toThrow('positive integer');
			expect(() => createRateLimit(client, { points: -1, interval: 1000 })).toThrow('positive integer');
			expect(() => createRateLimit(client, { points: 1.5, interval: 1000 })).toThrow('positive integer');
		});

		it('throws on non-positive interval', () => {
			expect(() => createRateLimit(client, { points: 5, interval: 0 })).toThrow('positive number');
			expect(() => createRateLimit(client, { points: 5, interval: -100 })).toThrow('positive number');
		});

		it('throws on negative blockDuration', () => {
			expect(() => createRateLimit(client, { points: 5, interval: 1000, blockDuration: -1 })).toThrow('non-negative');
		});

		it('throws on invalid keyBy', () => {
			expect(() => createRateLimit(client, { points: 5, interval: 1000, keyBy: 'bad' })).toThrow('keyBy');
		});

		it('throws on a non-function tenant resolver', () => {
			expect(() => createRateLimit(client, { points: 5, interval: 1000, tenant: 'bad' })).toThrow('tenant must be a function');
		});
	});

	describe('tenant scoping', () => {
		it('scopes the bucket key by an explicit tenant/principal tuple', async () => {
			const lim = createRateLimit(client, { points: 5, interval: 1000, tenant: (ws) => ws.getUserData().org });
			await lim.consume(mockWs({ ip: '1.2.3.4', org: 'a' }));
			await lim.consume(mockWs({ ip: '1.2.3.4', org: 'b' }));
			const rlKeys = [...client._hashes.keys()].filter((k) => k.includes('ratelimit')).sort();
			expect(rlKeys).toEqual(['test:v2:ratelimit:5/1000/0:["a","1.2.3.4"]', 'test:v2:ratelimit:5/1000/0:["b","1.2.3.4"]']);
		});

		it('gives two tenants on the SAME ip independent buckets', async () => {
			const lim = createRateLimit(client, { points: 1, interval: 60000, tenant: (ws) => ws.getUserData().org });
			expect((await lim.consume(mockWs({ ip: '9.9.9.9', org: 'a' }))).allowed).toBe(true);
			// B is not exhausted by A - separate bucket.
			expect((await lim.consume(mockWs({ ip: '9.9.9.9', org: 'b' }))).allowed).toBe(true);
			// A's own bucket (points:1) is now exhausted.
			expect((await lim.consume(mockWs({ ip: '9.9.9.9', org: 'a' }))).allowed).toBe(false);
		});

		it('clear(tenant) drops only that tenant; clear() drops all', async () => {
			const lim = createRateLimit(client, { points: 5, interval: 1000, tenant: (ws) => ws.getUserData().org });
			await lim.consume(mockWs({ ip: '1.1.1.1', org: 'a' }));
			await lim.consume(mockWs({ ip: '1.1.1.1', org: 'b' }));
			await lim.clear('a');
			expect([...client._hashes.keys()].filter((k) => k.includes('ratelimit'))).toEqual(['test:v2:ratelimit:5/1000/0:["b","1.1.1.1"]']);
			await lim.clear();
			expect([...client._hashes.keys()].filter((k) => k.includes('ratelimit'))).toEqual([]);
		});

		it('refuses clear(\'\') instead of widening it to every tenant', async () => {
			const lim = createRateLimit(client, { points: 5, interval: 1000, tenant: (ws) => ws.getUserData().org });
			await lim.consume(mockWs({ ip: '1.1.1.1', org: 'a' }));
			await lim.consume(mockWs({ ip: '1.1.1.1', org: 'b' }));
			// '' is a string, so the type guard passes it, and it is falsy, so
			// it lands in the no-tenant branch and scans `*`. A caller whose
			// tenant resolver returned '' would write to the untenanted segment
			// and then wipe every OTHER tenant's buckets.
			await expect(lim.clear('')).rejects.toThrow(/needs a non-empty tenant id/);
			expect([...client._hashes.keys()].filter((k) => k.includes('ratelimit')).sort())
				.toEqual(['test:v2:ratelimit:5/1000/0:["a","1.1.1.1"]', 'test:v2:ratelimit:5/1000/0:["b","1.1.1.1"]']);
		});

		it('reset(key, tenant) targets the tenant-scoped bucket', async () => {
			const lim = createRateLimit(client, { points: 5, interval: 1000, tenant: (ws) => ws.getUserData().org });
			await lim.consume(mockWs({ ip: '5.5.5.5', org: 'a' }));
			await lim.consume(mockWs({ ip: '5.5.5.5', org: 'b' }));
			await lim.reset('5.5.5.5', 'a');
			const rlKeys = [...client._hashes.keys()].filter((k) => k.includes('ratelimit'));
			expect(rlKeys).toEqual(['test:v2:ratelimit:5/1000/0:["b","5.5.5.5"]']);
		});

		it('no tenant resolver uses the null tuple scope', async () => {
			await limiter.consume(mockWs({ ip: '2.2.2.2' }));
			expect([...client._hashes.keys()].filter((k) => k.includes('ratelimit'))).toEqual(['test:v2:ratelimit:5/1000/0:[null,"2.2.2.2"]']);
		});

		it('rejects a tenant id containing the NUL delimiter (injection-safety)', async () => {
			const lim = createRateLimit(client, { points: 5, interval: 1000, tenant: () => 'a\0b' });
			await expect(lim.consume(mockWs({ ip: '1.2.3.4' }))).rejects.toThrow('NUL byte');
		});

		it('aggregates tenant identifiers in rate-limit counters by default', async () => {
			const metrics = createMetrics();
			const lim = createRateLimit(client, { points: 5, interval: 1000, tenant: (ws) => ws.getUserData().org, metrics });
			await lim.consume(mockWs({ ip: '1.2.3.4', org: 'a' }));
			await lim.consume(mockWs({ ip: '1.2.3.4', org: 'b' }));
			const out = metrics.serialize();
			expect(out).toContain('ratelimit_allowed_total{tenant_id="all"} 2');
		});

		it('no tenant resolver -> counters carry no tenant_id label (byte-identical metrics)', async () => {
			const metrics = createMetrics();
			const lim = createRateLimit(client, { points: 5, interval: 1000, metrics });
			await lim.consume(mockWs({ ip: '2.2.2.2' }));
			const out = metrics.serialize();
			expect(out).toContain('ratelimit_allowed_total 1');
			expect(out).not.toContain('tenant_id');
		});
	});

	describe('key versioning', () => {
		it('uses versioned key prefix to isolate Lua script versions', async () => {
			const ws = mockWs({ ip: '1.2.3.4' });
			await limiter.consume(ws);

			const allKeys = [...client._hashes.keys()];
			const rlKeys = allKeys.filter((k) => k.includes('ratelimit'));
			expect(rlKeys).toHaveLength(1);
			expect(rlKeys[0]).toBe('test:v2:ratelimit:5/1000/0:[null,"1.2.3.4"]');
		});

		it('clear() only scans versioned keys', async () => {
			const ws = mockWs({ ip: '1.2.3.4' });
			await limiter.consume(ws);

			// Plant an unversioned key that should NOT be cleared
			client._hashes.set('test:ratelimit:old', new Map([['points', '5']]));

			await limiter.clear();

			const allKeys = [...client._hashes.keys()];
			const rlKeys = allKeys.filter((k) => k.includes('ratelimit'));
			// The old unversioned key should survive
			expect(rlKeys).toEqual(['test:ratelimit:old']);
		});
	});

	describe('consume - basic token bucket', () => {
		it('first consume is allowed and decrements remaining', async () => {
			const ws = mockWs({ ip: '1.2.3.4' });
			const result = await limiter.consume(ws);

			expect(result.allowed).toBe(true);
			expect(result.remaining).toBe(4);
			expect(result.resetMs).toBeGreaterThan(0);
		});

		it('consuming all points succeeds', async () => {
			const ws = mockWs({ ip: '1.2.3.4' });
			for (let i = 0; i < 5; i++) {
				expect((await limiter.consume(ws)).allowed).toBe(true);
			}
			expect((await limiter.consume(ws)).remaining).toBe(0);
		});

		it('exceeding points is rejected', async () => {
			const ws = mockWs({ ip: '1.2.3.4' });
			for (let i = 0; i < 5; i++) await limiter.consume(ws);

			const result = await limiter.consume(ws);
			expect(result.allowed).toBe(false);
		});

		it('custom cost deducts multiple points', async () => {
			const ws = mockWs({ ip: '1.2.3.4' });
			const result = await limiter.consume(ws, 3);

			expect(result.allowed).toBe(true);
			expect(result.remaining).toBe(2);
		});

		it('cost exceeding remaining is rejected', async () => {
			const ws = mockWs({ ip: '1.2.3.4' });
			await limiter.consume(ws, 4); // 1 left

			const result = await limiter.consume(ws, 2);
			expect(result.allowed).toBe(false);
		});
	});

	describe('consume - cost validation', () => {
		it('throws on negative cost', async () => {
			const ws = mockWs({ ip: '1.2.3.4' });
			await expect(limiter.consume(ws, -2)).rejects.toThrow('positive integer');
		});

		it('throws on zero cost', async () => {
			const ws = mockWs({ ip: '1.2.3.4' });
			await expect(limiter.consume(ws, 0)).rejects.toThrow('positive integer');
		});

		it('throws on fractional cost', async () => {
			const ws = mockWs({ ip: '1.2.3.4' });
			await expect(limiter.consume(ws, 1.5)).rejects.toThrow('positive integer');
		});

		it('throws on non-number cost', async () => {
			const ws = mockWs({ ip: '1.2.3.4' });
			await expect(limiter.consume(ws, 'abc')).rejects.toThrow('positive integer');
		});
	});

	describe('consume - refill', () => {
		it('refills after interval passes', async () => {
			const ws = mockWs({ ip: '1.2.3.4' });
			const now = Date.now();
			vi.spyOn(Date, 'now').mockReturnValue(now);

			for (let i = 0; i < 5; i++) await limiter.consume(ws);
			expect((await limiter.consume(ws)).allowed).toBe(false);

			Date.now.mockReturnValue(now + 1001);
			const result = await limiter.consume(ws);
			expect(result.allowed).toBe(true);
			expect(result.remaining).toBe(4);
		});

		it('partial interval does not refill', async () => {
			const ws = mockWs({ ip: '1.2.3.4' });
			const now = Date.now();
			vi.spyOn(Date, 'now').mockReturnValue(now);

			for (let i = 0; i < 5; i++) await limiter.consume(ws);

			Date.now.mockReturnValue(now + 500);
			expect((await limiter.consume(ws)).allowed).toBe(false);
		});
	});

	describe('consume - auto-ban', () => {
		it('bans when points exhausted and blockDuration set', async () => {
			const rl = createRateLimit(client, { points: 2, interval: 1000, blockDuration: 5000 });
			const ws = mockWs({ ip: '1.2.3.4' });
			const now = Date.now();
			vi.spyOn(Date, 'now').mockReturnValue(now);

			await rl.consume(ws);
			await rl.consume(ws);
			const result = await rl.consume(ws);

			expect(result.allowed).toBe(false);
			expect(result.resetMs).toBe(5000);
		});

		it('ban expires after blockDuration', async () => {
			const rl = createRateLimit(client, { points: 2, interval: 1000, blockDuration: 5000 });
			const ws = mockWs({ ip: '1.2.3.4' });
			const now = Date.now();
			vi.spyOn(Date, 'now').mockReturnValue(now);

			await rl.consume(ws);
			await rl.consume(ws);
			await rl.consume(ws); // triggers ban

			Date.now.mockReturnValue(now + 5001);
			const result = await rl.consume(ws);
			expect(result.allowed).toBe(true);
		});

		it('during ban, resetMs reflects ban expiry', async () => {
			const rl = createRateLimit(client, { points: 1, interval: 1000, blockDuration: 3000 });
			const ws = mockWs({ ip: '1.2.3.4' });
			const now = Date.now();
			vi.spyOn(Date, 'now').mockReturnValue(now);

			await rl.consume(ws);
			await rl.consume(ws); // triggers ban

			Date.now.mockReturnValue(now + 1000);
			const result = await rl.consume(ws);
			expect(result.allowed).toBe(false);
			expect(result.resetMs).toBe(2000);
		});
	});

	describe('keyBy modes', () => {
		it('ip mode: same IP shares bucket', async () => {
			const ws1 = mockWs({ ip: '1.2.3.4' });
			const ws2 = mockWs({ ip: '1.2.3.4' });

			await limiter.consume(ws1, 3);
			const result = await limiter.consume(ws2, 1);
			expect(result.remaining).toBe(1);
		});

		it('ip mode: different IPs get separate buckets', async () => {
			const ws1 = mockWs({ ip: '1.2.3.4' });
			const ws2 = mockWs({ ip: '5.6.7.8' });

			await limiter.consume(ws1, 5);
			expect((await limiter.consume(ws1)).allowed).toBe(false);
			expect((await limiter.consume(ws2)).allowed).toBe(true);
		});

		it('connection mode: each ws gets its own bucket', async () => {
			const rl = createRateLimit(client, { points: 3, interval: 1000, keyBy: 'connection' });
			const ws1 = mockWs({});
			const ws2 = mockWs({});

			await rl.consume(ws1, 3);
			expect((await rl.consume(ws1)).allowed).toBe(false);
			expect((await rl.consume(ws2)).allowed).toBe(true);
		});

		for (const refill of ['window', 'sliding', 'gcra']) {
			it(`connection mode (${refill}): two limiters on one store never share a bucket or a ban`, async () => {
				// Each limiter numbers its connections from 1, as two instances,
				// two workers or two limiters of one process do.
				const options = { points: 3, interval: 60000, blockDuration: 30000, keyBy: 'connection', refill };
				const first = createRateLimit(client, options);
				const second = createRateLimit(client, options);
				const exhausted = mockWs({});
				const unrelated = mockWs({});

				for (let i = 0; i < 3; i++) expect((await first.consume(exhausted)).allowed).toBe(true);
				expect(await first.consume(exhausted)).toMatchObject({ allowed: false, remaining: 0, resetMs: 30000 });

				// The first connection of the other limiter has spent nothing and
				// must not inherit the ban.
				expect((await second.peek(unrelated)).allowed).toBe(true);
				expect((await second.consume(unrelated)).allowed).toBe(true);
				expect((await first.peek(exhausted)).allowed).toBe(false);

				const buckets = [...client._hashes.keys()].filter((k) => k.includes('__conn:'));
				expect(buckets).toHaveLength(2);
				for (const bucket of buckets) expect(bucket).toMatch(/\[null,\["__conn:[0-9a-f]{16}:1"\]\]$/);
			});
		}

		it('connection mode: the bucket follows the tenant the resolver answers', async () => {
			const rl = createRateLimit(client, {
				points: 2, interval: 60000, keyBy: 'connection',
				tenant: (ws) => ws.getUserData().org
			});
			const data = { org: 'acme' };
			const ws = mockWs(data);

			await rl.consume(ws, 2);
			expect((await rl.consume(ws)).allowed).toBe(false);
			data.org = 'globex';
			expect((await rl.peek(ws)).allowed).toBe(true);
			expect((await rl.consume(ws)).remaining).toBe(1);
			data.org = 'acme';
			expect((await rl.peek(ws)).allowed).toBe(false);
			expect((await rl.consume(ws)).allowed).toBe(false);
			data.org = null;
			expect((await rl.consume(ws)).remaining).toBe(1);

			const buckets = [...client._hashes.keys()].filter((k) => k.includes('__conn:')).sort();
			expect(buckets).toHaveLength(3);
			expect(buckets.map((k) => k.slice(k.indexOf('[')).replace(/[0-9a-f]{16}/, 'id'))).toEqual([
				'["acme",["__conn:id:1"]]', '["globex",["__conn:id:1"]]', '[null,["__conn:id:1"]]'
			]);
		});

		it('connection mode: a refused tenant id rejects each call and stores nothing', async () => {
			const rl = createRateLimit(client, {
				points: 2, interval: 60000, keyBy: 'connection',
				tenant: (ws) => ws.getUserData().org
			});
			const data = { org: 'bad\0id' };
			const ws = mockWs(data);
			await expect(rl.consume(ws)).rejects.toThrow('tenant id must not contain a NUL byte');
			await expect(rl.peek(ws)).rejects.toThrow('tenant id must not contain a NUL byte');
			expect([...client._hashes.keys()].filter((k) => k.includes('__conn:'))).toEqual([]);
			data.org = 'acme';
			expect((await rl.consume(ws)).remaining).toBe(1);
		});

		it('connection mode: clear() removes connection buckets, and a tenant clear only that tenant\'s', async () => {
			const rl = createRateLimit(client, {
				points: 1, interval: 60000, keyBy: 'connection',
				tenant: (ws) => ws.getUserData().org
			});
			const acme = mockWs({ org: 'acme' });
			const globex = mockWs({ org: 'globex' });
			await rl.consume(acme);
			await rl.consume(globex);
			await rl.clear('acme');
			expect((await rl.peek(acme)).allowed).toBe(true);
			expect((await rl.peek(globex)).allowed).toBe(false);
			await rl.clear();
			expect((await rl.peek(globex)).allowed).toBe(true);
		});

		it('custom function: uses return value as key', async () => {
			const rl = createRateLimit(client, {
				points: 3,
				interval: 1000,
				keyBy: (ws) => ws.getUserData().room
			});
			const ws1 = mockWs({ room: 'A' });
			const ws2 = mockWs({ room: 'A' });
			const ws3 = mockWs({ room: 'B' });

			await rl.consume(ws1, 3);
			expect((await rl.consume(ws2)).allowed).toBe(false);
			expect((await rl.consume(ws3)).allowed).toBe(true);
		});

		// Keyed as the adapter's in-memory limiter keys a keyBy result.
		it('custom function: a number shares the bucket of its string form', async () => {
			const rl = createRateLimit(client, { points: 1, interval: 60000, keyBy: (ws) => ws.getUserData().key });
			expect((await rl.consume(mockWs({ key: 42 }))).allowed).toBe(true);
			expect((await rl.consume(mockWs({ key: '42' }))).allowed).toBe(false);
		});

		it('custom function: undefined and null share one injective no-key bucket apart from every string including NUL sentinels', async () => {
			for (const refill of ['window', 'sliding', 'gcra']) {
				const rl = createRateLimit(client, { points: 1, interval: 60000, refill, keyBy: (ws) => ws.getUserData().key });
				expect((await rl.consume(mockWs({ key: undefined }))).allowed).toBe(true);
				expect((await rl.consume(mockWs({ key: null }))).allowed).toBe(false);
				for (const literal of ['undefined', 'null', '\0', '\0no-key', '\0\0', '\0\0conn:1']) {
					expect((await rl.consume(mockWs({ key: literal }))).allowed, `${refill}:${JSON.stringify(literal)}`).toBe(true);
					expect((await rl.peek(mockWs({ key: literal }))).allowed, `${refill}:peek:${JSON.stringify(literal)}`).toBe(false);
				}
				// reset(null) restores only the no-key bucket; literal string buckets stay exhausted.
				await rl.reset(null);
				expect((await rl.peek(mockWs({ key: undefined }))).allowed).toBe(true);
				expect((await rl.peek(mockWs({ key: '\0no-key' }))).allowed).toBe(false);
				expect((await rl.peek(mockWs({ key: 'null' }))).allowed).toBe(false);
				// ban(null) / unban(null) act on the no-key bucket only.
				await rl.ban(null, 60000);
				expect((await rl.consume(mockWs({ key: undefined }))).allowed).toBe(false);
				expect((await rl.consume(mockWs({ key: null }))).allowed).toBe(false);
				await rl.reset('\0no-key');
				expect((await rl.peek(mockWs({ key: '\0no-key' }))).allowed).toBe(true);
				expect((await rl.peek(mockWs({ key: undefined }))).allowed).toBe(false);
				await rl.unban(null);
				expect((await rl.consume(mockWs({ key: null }))).allowed).toBe(true);
				expect((await rl.consume(mockWs({ key: undefined }))).allowed).toBe(false);
				// Literal string admin ops never touch the no-key bucket.
				await rl.reset(null);
				await rl.ban('\0no-key', 60000);
				await rl.ban('null', 60000);
				await rl.ban('undefined', 60000);
				expect((await rl.peek(mockWs({ key: undefined }))).allowed).toBe(true);
				expect((await rl.peek(mockWs({ key: '\0no-key' }))).allowed).toBe(false);
				expect((await rl.peek(mockWs({ key: 'null' }))).allowed).toBe(false);
				expect((await rl.peek(mockWs({ key: 'undefined' }))).allowed).toBe(false);
				await rl.clear();
			}
		});

		it('admin reset/ban/unban handle null, numbers, and refuse undefined and non-primitives matching consume', async () => {
			const breaker = { guard: vi.fn(), failure: vi.fn(), success: vi.fn() };
			const guarded = createRateLimit(client, {
				points: 1, interval: 60000,
				keyBy: (ws) => ws.getUserData().key,
				tenant: (ws) => ws.getUserData().tenant,
				breaker
			});

			for (const [op, call] of [
				['reset', () => guarded.reset(undefined)],
				['reset', () => guarded.reset()],
				['ban', () => guarded.ban(undefined, 1000)],
				['ban', () => guarded.ban()],
				['unban', () => guarded.unban(undefined)],
				['unban', () => guarded.unban()]
			]) {
				const err = await call().catch((e) => e);
				expect(err).toBeInstanceOf(TypeError);
				expect(err.message).toContain(`redis ratelimit: ${op} got no key (undefined)`);
			}

			for (const [key, kind] of [
				[{ userId: 'u1', secret: 'canary-999' }, 'an object'],
				[['u1'], 'an object'],
				[() => 'u1', 'a function'],
				[Symbol('canary-999'), 'a symbol']
			]) {
				for (const [op, call] of [
					['reset', () => guarded.reset(key)],
					['ban', () => guarded.ban(key, 1000)],
					['unban', () => guarded.unban(key)]
				]) {
					const err = await call().catch((e) => e);
					expect(err).toBeInstanceOf(Error);
					expect(err.message).toBe(
						`redis ratelimit: ${op} takes a key that is a string (or a number) - got ${kind}. ` +
						'Join the parts into one string yourself, e.g. `${user}:${ip}`.'
					);
					expect(inspect(err, { depth: 4 })).not.toContain('canary-999');
				}
			}
			expect(breaker.guard).not.toHaveBeenCalled();

			// Numbers/bigints/booleans share the bucket of their string form across consume and admin ops.
			const rl = createRateLimit(client, {
				points: 2, interval: 60000,
				keyBy: (ws) => ws.getUserData().key,
				tenant: (ws) => ws.getUserData().tenant
			});
			await rl.consume(mockWs({ key: 42, tenant: 'acme' }), 2);
			expect((await rl.peek(mockWs({ key: '42', tenant: 'acme' }))).allowed).toBe(false);
			await rl.reset(42n, 'acme');
			expect((await rl.peek(mockWs({ key: '42', tenant: 'acme' }))).allowed).toBe(true);
			await rl.consume(mockWs({ key: '42', tenant: 'acme' }));
			await rl.ban(42, 60000, 'acme');
			expect((await rl.peek(mockWs({ key: '42', tenant: 'acme' }))).allowed).toBe(false);
			await rl.unban(42, 'acme');
			expect((await rl.peek(mockWs({ key: '42', tenant: 'acme' }))).allowed).toBe(true);
			// Tenant-scoped null admin ops affect only that tenant's no-key bucket.
			await rl.consume(mockWs({ key: null, tenant: 'acme' }));
			await rl.ban(null, 60000, 'acme');
			expect((await rl.peek(mockWs({ key: undefined, tenant: 'acme' }))).allowed).toBe(false);
			expect((await rl.peek(mockWs({ key: undefined, tenant: 'other' }))).allowed).toBe(true);
			await rl.unban(null, 'acme');
			expect((await rl.peek(mockWs({ key: null, tenant: 'acme' }))).allowed).toBe(true);
			// Local floor also preserves injective no-key separation during store outages.
			const offlineClient = mockRedisClient();
			offlineClient.redis.eval = async () => { throw new Error('offline'); };
			offlineClient.redis.evalsha = async () => { throw new Error('offline'); };
			const floored = createRateLimit(offlineClient, {
				points: 1, interval: 60000,
				keyBy: (ws) => ws.getUserData().key,
				localFloorOnStorageFailure: true
			});
			expect((await floored.consume(mockWs({ key: undefined }))).allowed).toBe(true);
			expect((await floored.consume(mockWs({ key: null }))).allowed).toBe(false);
			expect((await floored.consume(mockWs({ key: '\0no-key' }))).allowed).toBe(true);
			expect((await floored.consume(mockWs({ key: 'null' }))).allowed).toBe(true);
		});

		it.each([
			['an object', { user: 'u1' }, 'an object'],
			['a function', () => 'u1', 'a function'],
			['a symbol', Symbol('u1'), 'a symbol'],
			['an array', ['u1'], 'an object'],
			['a class instance', new Map([['user', 'u1']]), 'an object']
		])('custom function: %s is refused on consume and peek', async (_kind, key, shown) => {
			const rl = createRateLimit(client, { points: 1, interval: 60000, keyBy: () => key });
			const message = 'redis ratelimit: keyBy must return a string (or a number) - got ' + shown +
				'. Join the parts into one string yourself, e.g. `${user}:${ip}`.';
			await expect(rl.consume(mockWs())).rejects.toThrow(message);
			await expect(rl.peek(mockWs())).rejects.toThrow(message);
		});

		it('custom function: a refused result is named by its kind, so user data never reaches the error', async () => {
			// The whole user data object is the usual way to hit this refusal.
			const rl = createRateLimit(client, { points: 1, interval: 60000, keyBy: (ws) => ws.getUserData() });
			const ws = mockWs({ userId: 'user-7', sessionToken: 'canary-session-0451', email: 'user@example.test' });
			for (const call of [() => rl.consume(ws), () => rl.peek(ws)]) {
				const error = await call().catch((e) => e);
				expect(error.message).toMatch(/- got an object\. Join/);
				expect(inspect(error, { depth: 6 })).not.toMatch(/canary-session-0451|user-7|example\.test/);
			}
		});
	});

	describe('reset / ban / unban / clear', () => {
		it('reset clears a key bucket', async () => {
			const ws = mockWs({ ip: '1.2.3.4' });
			for (let i = 0; i < 5; i++) await limiter.consume(ws);
			expect((await limiter.consume(ws)).allowed).toBe(false);

			await limiter.reset('1.2.3.4');
			const result = await limiter.consume(ws);
			expect(result.allowed).toBe(true);
			expect(result.remaining).toBe(4);
		});

		it('ban makes consume return false', async () => {
			const ws = mockWs({ ip: '1.2.3.4' });
			await limiter.ban('1.2.3.4', 5000);

			const result = await limiter.consume(ws);
			expect(result.allowed).toBe(false);
			expect(result.resetMs).toBeGreaterThan(0);
		});

		it('unban allows consume again', async () => {
			const ws = mockWs({ ip: '1.2.3.4' });
			await limiter.consume(ws); // 4 remaining
			await limiter.ban('1.2.3.4', 60000);
			expect((await limiter.consume(ws)).allowed).toBe(false);

			await limiter.unban('1.2.3.4');
			expect((await limiter.consume(ws)).allowed).toBe(true);
		});

		it('operations on unknown keys are safe', async () => {
			await limiter.reset('nope');
			await limiter.ban('nope');
			await limiter.unban('nope');
			// Should not throw
		});

		it('checks the ban deadline against the clock used by Redis', async () => {
			const start = 1_800_000_000_000;
			let time = start;
			setRuntimeEnv({ clock: { wallEpoch: () => time } });
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			const guarded = createRateLimit(client, { points: 2, interval: 60000, breaker });
			const ws = mockWs({ ip: '192.0.2.1' });
			const run = client.redis.eval.bind(client.redis);
			vi.spyOn(client.redis, 'eval').mockImplementation((...args) => {
				time = start + 1000;
				return run(...args);
			});
			try {
				await expect(guarded.ban('192.0.2.1', Number.MAX_SAFE_INTEGER - start - 500))
					.rejects.toThrow('ban duration exceeds the safe timestamp range');
				expect(client._hashes.size).toBe(0);
				await expect(guarded.consume(ws)).resolves.toMatchObject({ allowed: true, remaining: 1 });
			} finally {
				resetRuntimeEnv();
			}
		});

		it('ban validates duration as a finite positive number within safe timestamp range before touching Redis or breaker', async () => {
			const breaker = { guard: vi.fn(), failure: vi.fn(), success: vi.fn() };
			const guarded = createRateLimit(client, { points: 2, interval: 60000, blockDuration: 5000, breaker });

			for (const bad of [null, 'tenant-secret', '5000', true, false, {}, [], 5000n, Symbol('dur')]) {
				const err = await guarded.ban('1.2.3.4', bad).catch((e) => e);
				expect(err).toBeInstanceOf(TypeError);
				expect(err.message).toMatch(/redis ratelimit: ban duration must be a positive finite number/);
				expect(err.message).not.toContain('tenant-secret');
				expect(err.message).not.toContain('5000');
			}
			for (const bad of [0, -1, -0, NaN, Infinity, -Infinity]) {
				const err = await guarded.ban('1.2.3.4', bad).catch((e) => e);
				expect(err).toBeInstanceOf(RangeError);
				expect(err.message).toBe('redis ratelimit: ban duration must be a positive finite number');
			}
			for (const huge of [Number.MAX_SAFE_INTEGER, Number.MAX_VALUE, Number.MAX_SAFE_INTEGER - 1]) {
				const err = await guarded.ban('1.2.3.4', huge).catch((e) => e);
				expect(err).toBeInstanceOf(RangeError);
				expect(err.message).toBe('redis ratelimit: ban duration exceeds the safe timestamp range');
			}
			expect(breaker.guard).not.toHaveBeenCalled();

			// Passing undefined before tenantId applies the default duration to that tenant.
			const scoped = createRateLimit(client, { points: 2, interval: 60000, blockDuration: 5000, tenant: (ws) => ws.getUserData().tenant });
			await scoped.ban('1.2.3.4', undefined, 'acme');
			expect((await scoped.peek(mockWs({ ip: '1.2.3.4', tenant: 'acme' }))).allowed).toBe(false);
			expect((await scoped.peek(mockWs({ ip: '1.2.3.4', tenant: 'other' }))).allowed).toBe(true);

			// Extra positional arguments are refused with TypeError.
			await expect(guarded.reset('1.2.3.4', 'acme', 'extra')).rejects.toThrow(TypeError);
			await expect(guarded.ban('1.2.3.4', 1000, 'acme', 'extra')).rejects.toThrow(TypeError);
			await expect(guarded.unban('1.2.3.4', 'acme', 'extra')).rejects.toThrow(TypeError);
			await expect(guarded.clear('acme', 'extra')).rejects.toThrow(TypeError);
		});

		it('clear resets all state', async () => {
			const ws1 = mockWs({ ip: '1.2.3.4' });
			const ws2 = mockWs({ ip: '5.6.7.8' });
			await limiter.consume(ws1, 5);
			await limiter.consume(ws2, 5);

			await limiter.clear();

			const r1 = await limiter.consume(ws1);
			expect(r1.allowed).toBe(true);
			expect(r1.remaining).toBe(4);
			expect((await limiter.consume(ws2)).allowed).toBe(true);
		});
	});

	describe('proxy-collapse warning (keyBy: ip)', () => {
		let warnSpy;
		let savedAddressHeaders;

		// Snapshot AND clear every env name isAddressHeaderConfigured() matches (the
		// unprefixed ADDRESS_HEADER and any *_ADDRESS_HEADER envPrefix form), so the
		// positive-warning tests are deterministic regardless of a CI/dev shell that
		// injects a prefixed address-header var. Restored verbatim afterwards.
		function addressHeaderKeys() {
			return Object.keys(process.env).filter((k) => k === 'ADDRESS_HEADER' || k.endsWith('_ADDRESS_HEADER'));
		}

		beforeEach(() => {
			savedAddressHeaders = {};
			for (const k of addressHeaderKeys()) {
				savedAddressHeaders[k] = process.env[k];
				delete process.env[k];
			}
			warnSpy = vi.spyOn(console, 'warn').mockImplementation(() => {});
		});

		afterEach(() => {
			for (const k of addressHeaderKeys()) delete process.env[k];
			for (const [k, v] of Object.entries(savedAddressHeaders)) process.env[k] = v;
		});

		it('warns once on the first denial keyed on a private/loopback address with ADDRESS_HEADER unset', async () => {
			const lim = createRateLimit(client, { points: 1, interval: 60000 });
			const ws = mockWs({ remoteAddress: '172.17.0.1' });
			await lim.consume(ws);
			const denied = await lim.consume(ws);
			expect(denied.allowed).toBe(false);
			expect(warnSpy).toHaveBeenCalledTimes(1);
			const warning = warnSpy.mock.calls[0][0];
			expect(warning).not.toContain('172.17.0.1');
			expect(warning).toContain('event=redis.ratelimit.proxy-collapse-risk');
			expect(warning).toContain('"addressClass":"private-or-loopback"');
			expect(warning).toContain('ADDRESS_HEADER');
		});

		it('fires at most once (latched) across further denials', async () => {
			const lim = createRateLimit(client, { points: 1, interval: 60000 });
			const ws = mockWs({ remoteAddress: '10.0.0.5' });
			for (let i = 0; i < 4; i++) await lim.consume(ws);
			expect(warnSpy).toHaveBeenCalledTimes(1);
		});

		it('does not warn on an allowed consume', async () => {
			const lim = createRateLimit(client, { points: 5, interval: 60000 });
			const r = await lim.consume(mockWs({ remoteAddress: '127.0.0.1' }));
			expect(r.allowed).toBe(true);
			expect(warnSpy).not.toHaveBeenCalled();
		});

		it('does not warn when the keyed address is public', async () => {
			const lim = createRateLimit(client, { points: 1, interval: 60000 });
			const ws = mockWs({ remoteAddress: '8.8.8.8' });
			await lim.consume(ws);
			expect((await lim.consume(ws)).allowed).toBe(false);
			expect(warnSpy).not.toHaveBeenCalled();
		});

		it('does not warn when ADDRESS_HEADER is configured', async () => {
			process.env.ADDRESS_HEADER = 'x-forwarded-for';
			const lim = createRateLimit(client, { points: 1, interval: 60000 });
			const ws = mockWs({ remoteAddress: '10.0.0.1' });
			await lim.consume(ws);
			expect((await lim.consume(ws)).allowed).toBe(false);
			expect(warnSpy).not.toHaveBeenCalled();
		});

		it('does not warn in connection mode (no IP keying)', async () => {
			const lim = createRateLimit(client, { points: 1, interval: 60000, keyBy: 'connection' });
			const ws = mockWs({ remoteAddress: '10.0.0.1' });
			await lim.consume(ws);
			expect((await lim.consume(ws)).allowed).toBe(false);
			expect(warnSpy).not.toHaveBeenCalled();
		});

		it('does not warn with a custom keyBy function', async () => {
			const lim = createRateLimit(client, { points: 1, interval: 60000, keyBy: () => 'room:a' });
			const ws = mockWs({ remoteAddress: '10.0.0.1' });
			await lim.consume(ws);
			expect((await lim.consume(ws)).allowed).toBe(false);
			expect(warnSpy).not.toHaveBeenCalled();
		});
	});

	describe('localFloorOnStorageFailure', () => {
		/** A client whose every Redis call fails, as during an outage. */
		function downClient() {
			const down = () => Promise.reject(new Error('redis down'));
			// evalCached (the shared helper) registers the script via defineCommand
			// then invokes the generated command; a down backend rejects the call
			// but defineCommand itself is local. Mirror that so the failure surfaces
			// as the backend error, not a missing method.
			const redis = { eval: down };
			redis.defineCommand = (name) => { redis[name] = down; };
			return { redis, key: (s) => 'test:' + s };
		}

		let warnSpy;
		let wallMs;

		beforeEach(() => {
			warnSpy = vi.spyOn(console, 'warn').mockImplementation(() => {});
			wallMs = 1_000_000;
			setRuntimeEnv({ clock: {
				now: () => wallMs,
				monotonic: () => wallMs,
				wallEpoch: () => wallMs
			} });
		});

		afterEach(() => {
			resetRuntimeEnv();
		});

		it('rejects to the caller by default (floor off)', async () => {
			const lim = createRateLimit(downClient(), { points: 5, interval: 1000 });
			await expect(lim.consume(mockWs({ ip: '1.2.3.4' }))).rejects.toThrow('redis down');
		});

		it('validates the option shape', () => {
			expect(() => createRateLimit(downClient(), { points: 5, interval: 1000, localFloorOnStorageFailure: 'yes' }))
				.toThrow('localFloorOnStorageFailure');
			expect(() => createRateLimit(downClient(), { points: 5, interval: 1000, localFloorOnStorageFailure: { points: 0 } }))
				.toThrow('positive integer');
			expect(() => createRateLimit(downClient(), { points: 5, interval: 1000, localFloorOnStorageFailure: { interval: -1 } }))
				.toThrow('positive number');
		});

		it('decides on the in-process bucket while the store is down', async () => {
			const lim = createRateLimit(downClient(), { points: 2, interval: 60000, localFloorOnStorageFailure: true });
			const ws = mockWs({ ip: '1.2.3.4' });
			expect((await lim.consume(ws)).allowed).toBe(true);
			expect((await lim.consume(ws)).allowed).toBe(true);
			const denied = await lim.consume(ws);
			expect(denied.allowed).toBe(false);
			expect(denied.resetMs).toBeGreaterThan(0);
		});

		it('keeps distinct keys on distinct floor buckets', async () => {
			const lim = createRateLimit(downClient(), { points: 1, interval: 60000, localFloorOnStorageFailure: true });
			expect((await lim.consume(mockWs({ ip: '1.1.1.1' }))).allowed).toBe(true);
			expect((await lim.consume(mockWs({ ip: '2.2.2.2' }))).allowed).toBe(true);
			expect((await lim.consume(mockWs({ ip: '1.1.1.1' }))).allowed).toBe(false);
		});

		it.each(['window', 'sliding', 'gcra'])('refills the %s floor on elapsed time across wall-clock steps', async refill => {
			let elapsed = 0;
			setRuntimeEnv({ clock: { now: () => wallMs, wallEpoch: () => wallMs, monotonic: () => elapsed } });
			const lim = createRateLimit(downClient(), { points: 1, interval: 1000, refill, localFloorOnStorageFailure: true });
			const ws = mockWs({ ip: '1.2.3.4' });
			expect((await lim.consume(ws)).allowed).toBe(true);
			wallMs += 60000;
			expect((await lim.peek(ws)).allowed).toBe(false);
			expect((await lim.consume(ws)).allowed).toBe(false);
			wallMs -= 120000;
			elapsed += 2001;
			expect((await lim.peek(ws)).allowed).toBe(true);
			expect((await lim.consume(ws)).allowed).toBe(true);
		});

		it('refills the floor bucket after the interval', async () => {
			const lim = createRateLimit(downClient(), { points: 1, interval: 60000, localFloorOnStorageFailure: true });
			const ws = mockWs({ ip: '1.2.3.4' });
			expect((await lim.consume(ws)).allowed).toBe(true);
			expect((await lim.consume(ws)).allowed).toBe(false);
			wallMs += 60001;
			expect((await lim.consume(ws)).allowed).toBe(true);
		});

		it('applies blockDuration bans on the floor', async () => {
			const lim = createRateLimit(downClient(), { points: 1, interval: 1000, blockDuration: 120000, localFloorOnStorageFailure: true });
			const ws = mockWs({ ip: '1.2.3.4' });
			expect((await lim.consume(ws)).allowed).toBe(true);
			const banned = await lim.consume(ws);
			expect(banned.allowed).toBe(false);
			expect(banned.resetMs).toBe(120000);
			// The interval refill alone does not lift a ban.
			wallMs += 5000;
			expect((await lim.consume(ws)).allowed).toBe(false);
			wallMs += 120001;
			expect((await lim.consume(ws)).allowed).toBe(true);
		});

		it('honors a tighter per-instance floor budget', async () => {
			const lim = createRateLimit(downClient(), {
				points: 10, interval: 60000,
				localFloorOnStorageFailure: { points: 1 }
			});
			const ws = mockWs({ ip: '1.2.3.4' });
			expect((await lim.consume(ws)).allowed).toBe(true);
			expect((await lim.consume(ws)).allowed).toBe(false);
		});

		it('counts floor verdicts in the fallback metric alongside allow/deny', async () => {
			const metrics = createMetrics();
			const lim = createRateLimit(downClient(), { points: 1, interval: 60000, metrics, localFloorOnStorageFailure: true });
			const ws = mockWs({ ip: '1.2.3.4' });
			await lim.consume(ws);
			await lim.consume(ws);
			const out = metrics.serialize();
			expect(out).toContain('ratelimit_storage_fallbacks_total 2');
			expect(out).toContain('ratelimit_allowed_total 1');
			expect(out).toContain('ratelimit_denied_total 1');
		});

		it('warns once, not per verdict', async () => {
			const lim = createRateLimit(downClient(), { points: 5, interval: 1000, localFloorOnStorageFailure: true });
			const ws = mockWs({ ip: '1.2.3.4' });
			await lim.consume(ws);
			await lim.consume(ws);
			expect(warnSpy).toHaveBeenCalledOnce();
			const record = registeredRecord(warnSpy.mock.calls[0][0], EXTENSIONS_ERROR_IDS.RATELIMIT_STORE_FLOOR);
			expect(record.attributes).toEqual({ error: { name: 'Error', code: null, message: 'redis down' } });
		});

		it('cuts the bucket key out of an error that repeats it', async () => {
			const client = downClient();
			// A backend or proxy that repeats the key it refused; the key embeds the client address.
			const refuse = (_numKeys, key) => Promise.reject(new Error("backend refused '" + key + "'"));
			client.redis.defineCommand = (name) => { client.redis[name] = refuse; };
			const lim = createRateLimit(client, { points: 5, interval: 1000, localFloorOnStorageFailure: true });
			await lim.consume(mockWs({ ip: '203.0.113.9' }));
			const record = registeredRecord(warnSpy.mock.calls[0][0], EXTENSIONS_ERROR_IDS.RATELIMIT_STORE_FLOOR);
			expect(record.attributes.error.message).toBe("backend refused '<redacted>'");
			expect(warnSpy.mock.calls[0][0]).not.toContain('203.0.113.9');
		});

		it('covers the breaker-open fast path, not only the eval rejection', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
			const lim = createRateLimit(downClient(), { points: 5, interval: 1000, breaker, localFloorOnStorageFailure: true });
			const ws = mockWs({ ip: '1.2.3.4' });
			// First call fails through eval and trips the breaker; the second
			// is rejected synchronously by the open breaker. Both degrade.
			expect((await lim.consume(ws)).allowed).toBe(true);
			expect(breaker.isHealthy).toBe(false);
			expect((await lim.consume(ws)).allowed).toBe(true);
		});

		it('still surfaces a tenant-id validation error, never floors it', async () => {
			const lim = createRateLimit(downClient(), {
				points: 5, interval: 1000,
				tenant: () => 'a\0b',
				localFloorOnStorageFailure: true
			});
			await expect(lim.consume(mockWs({ ip: '1.2.3.4' }))).rejects.toThrow('NUL');
		});

		it('leaves admin ops rejecting while the store is down', async () => {
			const lim = createRateLimit(downClient(), { points: 5, interval: 1000, localFloorOnStorageFailure: true });
			await expect(lim.ban('1.2.3.4')).rejects.toThrow('redis down');
		});
	});

	describe('peek (read-only)', () => {
		it('does not create the bucket hash when absent', async () => {
			const ws = mockWs({ ip: '1.2.3.4' });
			const r = await limiter.peek(ws);
			expect(r.allowed).toBe(true);
			expect(r.remaining).toBe(4); // what a consume would leave
			expect([...client._hashes.keys()].filter((k) => k.includes('ratelimit'))).toEqual([]);
		});

		it('does not mutate an existing bucket', async () => {
			const ws = mockWs({ ip: '1.2.3.4' });
			await limiter.consume(ws, 2); // remaining 3
			const key = 'test:v2:ratelimit:5/1000/0:[null,"1.2.3.4"]';
			const before = new Map(client._hashes.get(key));
			const r = await limiter.peek(ws);
			expect(r.remaining).toBe(2); // 3 - 1, without spending
			const after = client._hashes.get(key);
			expect(after.get('points')).toBe(before.get('points'));
			expect(after.get('resetAt')).toBe(before.get('resetAt'));
			expect(after.get('bannedUntil')).toBe(before.get('bannedUntil'));
		});

		it('verdict equals what the next consume returns', async () => {
			// Freeze the clock so peek and the following consume compute resetMs
			// against the same now (a real tick between them differs by ~1ms).
			vi.spyOn(Date, 'now').mockReturnValue(1_000_000);
			const ws = mockWs({ ip: '9.9.9.9' });
			await limiter.consume(ws, 4); // remaining 1
			const peeked = await limiter.peek(ws);
			const consumed = await limiter.consume(ws);
			expect(peeked).toEqual(consumed);
		});

		it('reflects an active ban', async () => {
			const ws = mockWs({ ip: '3.3.3.3' });
			await limiter.ban('3.3.3.3', 5000);
			const r = await limiter.peek(ws);
			expect(r.allowed).toBe(false);
			expect(r.resetMs).toBeGreaterThan(0);
		});

		it('is tenant-scoped', async () => {
			const lim = createRateLimit(client, { points: 1, interval: 60000, tenant: (ws) => ws.getUserData().org });
			await lim.consume(mockWs({ ip: '1.1.1.1', org: 'a' })); // a exhausted
			expect((await lim.peek(mockWs({ ip: '1.1.1.1', org: 'a' }))).allowed).toBe(false);
			expect((await lim.peek(mockWs({ ip: '1.1.1.1', org: 'b' }))).allowed).toBe(true);
		});

		it('respects cost', async () => {
			const ws = mockWs({ ip: '4.4.4.4' });
			await limiter.consume(ws, 4); // remaining 1
			expect((await limiter.peek(ws, 1)).allowed).toBe(true);
			expect((await limiter.peek(ws, 2)).allowed).toBe(false);
		});

		it('does not move the allowed/denied counters', async () => {
			const metrics = createMetrics();
			const lim = createRateLimit(client, { points: 1, interval: 60000, metrics });
			const ws = mockWs({ ip: '2.2.2.2' });
			await lim.consume(ws); // allowed -> allowed_total 1
			await lim.consume(ws); // denied  -> denied_total 1
			// Peeks (one that would allow, one that would deny) must move neither.
			await lim.peek(mockWs({ ip: '5.5.5.5' }));
			await lim.peek(ws);
			const out = metrics.serialize();
			expect(out).toContain('ratelimit_allowed_total 1');
			expect(out).toContain('ratelimit_denied_total 1');
		});

		it('throws on invalid cost', async () => {
			await expect(limiter.peek(mockWs({ ip: '1.2.3.4' }), 0)).rejects.toThrow('positive integer');
		});
	});

	describe('failure-limiter recipe (peek to gate, consume to spend on failure)', () => {
		it('successes never spend; N failures exhaust the budget and then the gate blocks', async () => {
			const lim = createRateLimit(client, { points: 3, interval: 60000 });
			const ws = mockWs({ ip: '7.7.7.7' });
			async function attempt(fails) {
				const gate = await lim.peek(ws);
				if (!gate.allowed) return 'blocked';
				if (fails) await lim.consume(ws); // charge a point only on failure
				return fails ? 'failed' : 'ok';
			}
			for (let i = 0; i < 10; i++) expect(await attempt(false)).toBe('ok');
			expect(await attempt(true)).toBe('failed');
			expect(await attempt(true)).toBe('failed');
			expect(await attempt(true)).toBe('failed');
			// Budget spent by the three failures: the gate now blocks even a success.
			expect(await attempt(false)).toBe('blocked');
		});
	});

	describe("refill: 'window' is the default", () => {
		it('shares the byte-identical key space with the default (no refill option)', async () => {
			const def = createRateLimit(client, { points: 3, interval: 60000 });
			const win = createRateLimit(client, { points: 3, interval: 60000, refill: 'window' });
			await def.consume(mockWs({ ip: '1.2.3.4' }));
			expect([...client._hashes.keys()]).toContain('test:v2:ratelimit:3/60000/0:[null,"1.2.3.4"]');
			// A window-mode consume on the SAME ip shares that bucket.
			const r = await win.consume(mockWs({ ip: '1.2.3.4' }));
			expect(r.remaining).toBe(1); // 3 - 1(def) - 1(win)
		});

		it('rejects an unknown refill mode', () => {
			expect(() => createRateLimit(client, { points: 3, interval: 1000, refill: 'bogus' })).toThrow('refill');
		});
	});
});
