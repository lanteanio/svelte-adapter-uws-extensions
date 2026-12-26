// Composite limiter peek(): a read-only, all-dimension check that reports the
// verdict a consume would return without writing to any dimension bucket and
// without moving any counter. (The composite consume behavior itself is covered
// in ratelimit-emergency.test.js; this file focuses on peek.)

import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { inspect } from 'node:util';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createCompositeRateLimit } from '../../src/redis/ratelimit.js';
import { createMetrics } from '../../src/prometheus/index.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { EXTENSIONS_ERROR_IDS } from '../../src/error-registry.js';
import { registeredRecord } from '../helpers/diagnostic-line.js';

function mockWs(userData = {}) {
	return { getUserData: () => userData };
}

const DIMS = {
	account: { points: 2, interval: 60000, keyBy: (ws) => ws.getUserData().user },
	ip: { points: 3, interval: 60000, keyBy: 'ip' }
};

describe('composite ratelimit peek', () => {
	let client;
	let wallMs;

	beforeEach(() => {
		vi.restoreAllMocks();
		client = mockRedisClient('test:');
		// Freeze the clock so `peek` and the following `consume` compute resetMs
		// against the same `now` (a real-clock tick between them would differ by 1ms).
		wallMs = 1_000_000;
		setRuntimeEnv({ clock: { now: () => wallMs, monotonic: () => wallMs, wallEpoch: () => wallMs } });
	});

	afterEach(() => {
		resetRuntimeEnv();
	});

	it('refuses a clear tenant id it cannot scope, like the single-dimension limiter', async () => {
		const composite = createCompositeRateLimit(client, {
			dimensions: DIMS,
			tenant: (ws) => ws.getUserData().org
		});
		await composite.consume(mockWs({ user: 'a', ip: '1.1.1.1', org: 'acme' }));
		await composite.consume(mockWs({ user: 'b', ip: '2.2.2.2', org: 'globex' }));
		const keysNow = () => [...client._hashes.keys()].filter((k) => k.includes('ratelimitc')).length;
		const before = keysNow();
		expect(before).toBeGreaterThan(0);

		// The `{tenant}` hash tag is not a barrier: braces are literal in a
		// Redis glob, so `...:{t:*}:*` spans every tenant. Each of these
		// reached the global branch and unlinked every tenant's buckets.
		for (const bad of ['*', '?', 'a[b']) {
			await expect(composite.clear(bad)).rejects.toThrow(/composite ratelimit: clear/);
		}
		expect(keysNow()).toBe(before);
	});

	it('reports the same shape as consume without writing anything', async () => {
		const composite = createCompositeRateLimit(client, { dimensions: DIMS });
		const ws = mockWs({ user: 'alice', ip: '9.9.9.9' });
		const peeked = await composite.peek(ws);
		expect(peeked).toMatchObject({ allowed: true, tripped: null, remaining: { account: 1, ip: 2 } });
		// No dimension bucket was created.
		expect([...client._hashes.keys()].filter((k) => k.includes('ratelimitc'))).toEqual([]);
	});

	it('verdict equals what the next consume returns', async () => {
		const composite = createCompositeRateLimit(client, { dimensions: DIMS });
		const ws = mockWs({ user: 'bob', ip: '8.8.8.8' });
		await composite.consume(ws); // account 1, ip 2 left
		const peeked = await composite.peek(ws);
		const consumed = await composite.consume(ws);
		expect(peeked).toEqual(consumed);
	});

	it('does not mutate existing dimension buckets', async () => {
		const composite = createCompositeRateLimit(client, { dimensions: DIMS });
		const ws = mockWs({ user: 'carol', ip: '7.7.7.7' });
		await composite.consume(ws);
		const snapshot = [...client._hashes.entries()]
			.filter(([k]) => k.includes('ratelimitc'))
			.map(([k, v]) => [k, new Map(v)]);
		await composite.peek(ws);
		for (const [k, before] of snapshot) {
			const after = client._hashes.get(k);
			expect(after.get('points')).toBe(before.get('points'));
			expect(after.get('bannedUntil')).toBe(before.get('bannedUntil'));
		}
	});

	it('names the tripped dimension without consuming from any bucket', async () => {
		const composite = createCompositeRateLimit(client, { dimensions: DIMS });
		const ws = mockWs({ user: 'dave', ip: '6.6.6.6' });
		await composite.consume(ws);
		await composite.consume(ws); // account (2) now exhausted
		const peeked = await composite.peek(ws);
		expect(peeked.allowed).toBe(false);
		expect(peeked.tripped).toBe('account');
		// ip still holds what the two consumes left; the peek spent nothing.
		expect(peeked.remaining.ip).toBe(1);
		// A follow-up consume still finds ip at 1 (peek consumed nothing).
		const consumed = await composite.consume(ws);
		expect(consumed.remaining.ip).toBe(1);
	});

	it('reports a dimension ban without lifting or writing it', async () => {
		const composite = createCompositeRateLimit(client, {
			dimensions: {
				account: { points: 1, interval: 1000, blockDuration: 60000, keyBy: (ws) => ws.getUserData().user },
				ip: { points: 100, interval: 1000, keyBy: 'ip' }
			}
		});
		const ws = mockWs({ user: 'mallory', ip: '5.5.5.5' });
		await composite.consume(ws);
		await composite.consume(ws); // trips account -> auto-ban
		const peeked = await composite.peek(ws);
		expect(peeked).toMatchObject({ allowed: false, tripped: 'account' });
		expect(peeked.resetMs).toBeGreaterThan(0);
	});

	it('is tenant-scoped', async () => {
		const composite = createCompositeRateLimit(client, { dimensions: DIMS, tenant: (ws) => ws.getUserData().org });
		await composite.consume(mockWs({ user: 'u', ip: '1.2.3.4', org: 'acme' }));
		await composite.consume(mockWs({ user: 'u', ip: '1.2.3.4', org: 'acme' })); // acme account exhausted
		expect((await composite.peek(mockWs({ user: 'u', ip: '1.2.3.4', org: 'acme' }))).tripped).toBe('account');
		// A different tenant on the same keys is untouched.
		expect((await composite.peek(mockWs({ user: 'u', ip: '1.2.3.4', org: 'other' }))).allowed).toBe(true);
	});

	it('does not move the composite counters', async () => {
		const metrics = createMetrics();
		const composite = createCompositeRateLimit(client, { dimensions: DIMS, metrics });
		const ws = mockWs({ user: 'frank', ip: '2.2.2.2' });
		await composite.consume(ws); // allowed_total 1
		await composite.peek(ws);    // must not move allowed/denied
		const out = metrics.serialize();
		expect(out).toContain('ratelimit_composite_allowed_total 1');
		expect(out).not.toContain('ratelimit_composite_allowed_total 2');
	});

	it('throws on an invalid cost', async () => {
		const composite = createCompositeRateLimit(client, { dimensions: DIMS });
		await expect(composite.peek(mockWs({ user: 'u', ip: '1.1.1.1' }), 0)).rejects.toThrow('positive integer');
	});

	describe('floor peek while the store is down', () => {
		it('holds the account limit across wall-clock jumps until the interval elapses', async () => {
			let elapsed = 0;
			setRuntimeEnv({ clock: { now: () => wallMs, wallEpoch: () => wallMs, monotonic: () => elapsed } });
			const composite = createCompositeRateLimit(client, { dimensions: DIMS, localFloorOnStorageFailure: true });
			vi.spyOn(client.redis, 'eval').mockRejectedValue(new Error('down'));
			vi.spyOn(console, 'warn').mockImplementation(() => {});
			const ws = mockWs({ user: 'erin', ip: '4.4.4.4' });
			expect((await composite.consume(ws, 2)).allowed).toBe(true);
			wallMs += 120000;
			expect((await composite.peek(ws)).tripped).toBe('account');
			expect((await composite.consume(ws)).tripped).toBe('account');
			wallMs -= 240000;
			elapsed += 60001;
			expect((await composite.consume(ws)).allowed).toBe(true);
		});

		it('decides read-only on the in-process floor without mutating it', async () => {
			const composite = createCompositeRateLimit(client, { dimensions: DIMS, localFloorOnStorageFailure: true });
			vi.spyOn(client.redis, 'eval').mockRejectedValue(new Error('down'));
			vi.spyOn(console, 'warn').mockImplementation(() => {});
			const ws = mockWs({ user: 'erin', ip: '4.4.4.4' });
			// Consume twice on the floor to exhaust the account budget (2).
			expect((await composite.consume(ws)).allowed).toBe(true);
			expect((await composite.consume(ws)).allowed).toBe(true);
			// A read-only peek reports the tripped account WITHOUT spending.
			const peeked = await composite.peek(ws);
			expect(peeked.allowed).toBe(false);
			expect(peeked.tripped).toBe('account');
			// Peeking again yields the same verdict (no mutation happened).
			const again = await composite.peek(ws);
			expect(again.allowed).toBe(false);
			expect(again.tripped).toBe('account');
		});

		it('rejects to the caller without a floor', async () => {
			const composite = createCompositeRateLimit(client, { dimensions: DIMS });
			vi.spyOn(client.redis, 'eval').mockRejectedValue(new Error('down'));
			await expect(composite.peek(mockWs({ user: 'x', ip: '3.3.3.3' }))).rejects.toThrow('down');
		});
	});
});

describe('composite ratelimit floor report', () => {
	it('reports the degraded floor once, as its registered diagnostic', async () => {
		const client = mockRedisClient('test-floor:');
		const composite = createCompositeRateLimit(client, { dimensions: DIMS, localFloorOnStorageFailure: true });
		vi.spyOn(client.redis, 'eval').mockRejectedValue(new Error('down'));
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		try {
			const ws = mockWs({ user: 'frank', ip: '5.5.5.5' });
			await composite.consume(ws);
			await composite.consume(ws);
			await composite.consume(ws);
			expect(warn).toHaveBeenCalledOnce();
			const record = registeredRecord(warn.mock.calls[0][0], EXTENSIONS_ERROR_IDS.COMPOSITE_RATELIMIT_STORE_FLOOR);
			expect(record.attributes).toEqual({ error: { name: 'Error', code: null, message: 'down' } });
		} finally {
			vi.restoreAllMocks();
		}
	});

	it('cuts the bucket keys out of an error that repeats them', async () => {
		const client = mockRedisClient('test-floor-acl:');
		const composite = createCompositeRateLimit(client, { dimensions: DIMS, localFloorOnStorageFailure: true });
		// A backend or proxy that repeats the keys it refused; each embeds a client identity.
		vi.spyOn(client.redis, 'eval').mockImplementation(async (_script, _numKeys, ...keys) => {
			throw new Error("backend refused '" + keys[0] + "' and '" + keys[1] + "'");
		});
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		try {
			await composite.consume(mockWs({ user: 'frank', ip: '5.5.5.5' }));
			const record = registeredRecord(warn.mock.calls[0][0], EXTENSIONS_ERROR_IDS.COMPOSITE_RATELIMIT_STORE_FLOOR);
			expect(record.attributes.error.message).toBe("backend refused '<redacted>' and '<redacted>'");
			expect(warn.mock.calls[0][0]).not.toMatch(/frank|5\.5\.5\.5/);
		} finally {
			vi.restoreAllMocks();
		}
	});
});

describe('composite ratelimit connection keys', () => {
	const CONN_DIMS = {
		conn: { points: 3, interval: 60000, blockDuration: 30000, keyBy: 'connection' },
		wide: { points: 1000, interval: 60000, keyBy: () => 'shared' }
	};

	it('two limiters on one store never share a connection bucket or its ban', async () => {
		// Each limiter numbers its connections from 1, as two instances, two
		// workers or two limiters of one process do.
		const client = mockRedisClient('test-conn:');
		const first = createCompositeRateLimit(client, { dimensions: CONN_DIMS });
		const second = createCompositeRateLimit(client, { dimensions: CONN_DIMS });
		const exhausted = mockWs();
		const unrelated = mockWs();

		for (let i = 0; i < 3; i++) expect((await first.consume(exhausted)).allowed).toBe(true);
		expect(await first.consume(exhausted)).toMatchObject({ allowed: false, tripped: 'conn', resetMs: 30000 });

		// The first connection of the other limiter has spent nothing on its
		// own dimension and must not inherit the ban; the shared dimension
		// still counts every admitted call.
		expect((await second.peek(unrelated)).allowed).toBe(true);
		expect(await second.consume(unrelated)).toMatchObject({
			allowed: true, tripped: null, remaining: { conn: 2, wide: 996 }
		});
		expect((await first.peek(exhausted)).tripped).toBe('conn');

		const buckets = [...client._hashes.keys()].filter((k) => k.includes('__conn:'));
		expect(buckets).toHaveLength(2);
		for (const bucket of buckets) {
			expect(bucket).toMatch(/^test-conn:v1:ratelimitc:\{t:\}:conn:3\/60000\/30000:"\\u0000\\u0000__conn:[0-9a-f]{16}:1"$/);
		}
	});

	it('one connection keeps one key across every connection-keyed dimension', async () => {
		const client = mockRedisClient('test-conn:');
		const composite = createCompositeRateLimit(client, {
			dimensions: {
				burst: { points: 5, interval: 1000, keyBy: 'connection' },
				sustained: { points: 50, interval: 60000, keyBy: 'connection' }
			}
		});
		await composite.consume(mockWs());
		await composite.consume(mockWs());
		const suffixes = [...client._hashes.keys()].map((k) => JSON.parse(k.slice(k.indexOf(':"') + 1)));
		expect(new Set(suffixes).size).toBe(2);
		expect(suffixes.filter((s) => s.endsWith(':1'))).toHaveLength(2);
		expect(suffixes.filter((s) => s.endsWith(':2'))).toHaveLength(2);
	});
});

describe('composite ratelimit keyBy results', () => {
	const dims = (keyBy) => ({
		account: { points: 2, interval: 60000, keyBy },
		ip: { points: 100, interval: 60000, keyBy: 'ip' }
	});
	/** The key part of every bucket of one dimension, as stored. */
	const stored = (client, dimension) => {
		const prefix = ':' + dimension + (dimension === 'account' ? ':2/60000/0' : ':100/60000/0');
		return [...client._hashes.keys()]
			.map((k) => k.slice(k.indexOf('}:') + 1))
			.filter((k) => k.startsWith(prefix + '\0') || k.startsWith(prefix + ':'))
			.map((k) => k[prefix.length] === ':' ? JSON.parse(k.slice(prefix.length + 1)) : k.slice(prefix.length + 1));
	};

	it('keys a number by its string form, so 42 and the string share a bucket', async () => {
		const client = mockRedisClient('test-key:');
		const composite = createCompositeRateLimit(client, { dimensions: dims((ws) => ws.getUserData().user) });
		expect((await composite.consume(mockWs({ user: 42, ip: '1.1.1.1' }))).remaining.account).toBe(1);
		expect((await composite.consume(mockWs({ user: '42', ip: '1.1.1.2' }))).remaining.account).toBe(0);
		expect(stored(client, 'account')).toEqual(['42']);
	});

	it('puts undefined and null in one injective no-key bucket, apart from every string including NUL sentinels', async () => {
		const client = mockRedisClient('test-key:');
		const composite = createCompositeRateLimit(client, { dimensions: dims((ws) => ws.getUserData().user) });
		expect((await composite.consume(mockWs({ user: undefined, ip: '1.1.1.1' }))).remaining.account).toBe(1);
		expect((await composite.consume(mockWs({ user: null, ip: '1.1.1.2' }))).remaining.account).toBe(0);
		// The allowance of callers without a key is spent; peek sees the same bucket.
		expect(await composite.consume(mockWs({ ip: '1.1.1.3' }))).toMatchObject({ allowed: false, tripped: 'account' });
		expect(await composite.peek(mockWs({ user: null, ip: '1.1.1.3' }))).toMatchObject({ allowed: false, tripped: 'account' });
		// A caller keyed by ordinary or NUL-leading strings has an allowance of its own.
		expect((await composite.consume(mockWs({ user: 'undefined', ip: '1.1.1.4' }))).remaining.account).toBe(1);
		expect((await composite.consume(mockWs({ user: 'null', ip: '1.1.1.5' }))).remaining.account).toBe(1);
		expect((await composite.consume(mockWs({ user: '\0no-key', ip: '1.1.1.6' }))).remaining.account).toBe(1);
		expect((await composite.consume(mockWs({ user: '\0', ip: '1.1.1.7' }))).remaining.account).toBe(1);
		expect(stored(client, 'account').sort()).toEqual(['\0', '\0\0\0', '\0\0\0no-key', 'null', 'undefined']);
	});

	it('admin reset/ban/unban address null, NUL-leading strings, numbers, and refuse undefined and non-primitives', async () => {
		const client = mockRedisClient('test-key:');
		const composite = createCompositeRateLimit(client, {
			dimensions: dims(ws => ws.getUserData().user),
			tenant: ws => ws.getUserData().org
		});
		const missing = mockWs({ ip: '1.1.1.1' });
		const named = mockWs({ user: 'undefined', ip: '1.1.1.2' });
		const sentinel = mockWs({ user: '\0no-key', ip: '1.1.1.3' });
		const loneNul = mockWs({ user: '\0', ip: '1.1.1.4' });
		await composite.consume(missing, 2);
		await composite.consume(sentinel);
		await composite.consume(loneNul);
		await composite.ban('account', 'undefined', 60000);
		await composite.ban('account', '\0no-key', 60000);
		await composite.ban('account', '\0', 60000);
		expect((await composite.peek(named)).allowed).toBe(false);
		expect((await composite.peek(sentinel)).allowed).toBe(false);
		expect((await composite.peek(loneNul)).allowed).toBe(false);
		await composite.unban('account', 'undefined');
		await composite.reset('account', 'undefined');
		await composite.unban('account', '\0no-key');
		await composite.unban('account', '\0');
		expect((await composite.peek(named)).allowed).toBe(true);
		expect((await composite.peek(sentinel)).allowed).toBe(true);
		expect((await composite.peek(loneNul)).allowed).toBe(true);
		expect((await composite.peek(missing)).allowed).toBe(false);

		// null addresses the dimension's no-key bucket across reset/ban/unban and tenants.
		await composite.reset('account', null);
		expect((await composite.peek(missing)).allowed).toBe(true);
		await composite.consume(missing);
		await composite.ban('account', null, 60000);
		expect((await composite.peek(missing)).allowed).toBe(false);
		expect((await composite.peek(sentinel)).allowed).toBe(true);
		expect((await composite.peek(loneNul)).allowed).toBe(true);
		await composite.unban('account', null);
		expect((await composite.peek(missing)).allowed).toBe(true);

		await composite.consume(mockWs({ ip: '1.1.1.1', org: 'acme' }));
		await composite.ban('account', null, 60000, 'acme');
		expect((await composite.peek(mockWs({ ip: '1.1.1.1', org: 'acme' }))).allowed).toBe(false);
		expect((await composite.peek(mockWs({ ip: '1.1.1.1', org: 'other' }))).allowed).toBe(true);
		await composite.unban('account', null, 'acme');
		expect((await composite.peek(mockWs({ ip: '1.1.1.1', org: 'acme' }))).allowed).toBe(true);

		// Numeric keys match their string form across consume and admin ops.
		await composite.consume(mockWs({ user: 42, ip: '1.1.1.5' }), 2);
		expect((await composite.peek(mockWs({ user: '42', ip: '1.1.1.5' }))).allowed).toBe(false);
		await composite.reset('account', 42n);
		expect((await composite.peek(mockWs({ user: '42', ip: '1.1.1.5' }))).allowed).toBe(true);

		// undefined throws TypeError; objects/arrays/functions/symbols throw Error without echoing data.
		const breaker = { guard: vi.fn(), failure: vi.fn(), success: vi.fn() };
		const guarded = createCompositeRateLimit(client, { dimensions: dims(ws => ws.getUserData().user), breaker });
		for (const [op, call] of [
			['reset', () => guarded.reset('account', undefined)],
			['reset', () => guarded.reset('account')],
			['ban', () => guarded.ban('account', undefined, 1000)],
			['ban', () => guarded.ban('account')],
			['unban', () => guarded.unban('account', undefined)],
			['unban', () => guarded.unban('account')]
		]) {
			const err = await call().catch((e) => e);
			expect(err).toBeInstanceOf(TypeError);
			expect(err.message).toContain(`redis composite ratelimit: ${op} got no key (undefined)`);
		}
		for (const [key, kind] of [
			[{ userId: 'u1', secret: 'canary-999' }, 'an object'],
			[['u1'], 'an object'],
			[() => 'u1', 'a function'],
			[Symbol('canary-999'), 'a symbol']
		]) {
			for (const [op, call] of [
				['reset', () => guarded.reset('account', key)],
				['ban', () => guarded.ban('account', key, 1000)],
				['unban', () => guarded.unban('account', key)]
			]) {
				const err = await call().catch((e) => e);
				expect(err).toBeInstanceOf(Error);
				expect(err.message).toBe(
					`redis composite ratelimit: ${op} takes a key that is a string (or a number) - got ${kind}. ` +
					'Join the parts into one string yourself, e.g. `${user}:${ip}`.'
				);
				expect(inspect(err, { depth: 4 })).not.toContain('canary-999');
			}
		}
		expect(breaker.guard).not.toHaveBeenCalled();
	});

	it('keeps the no-key bucket of one tenant apart from another tenant\'s', async () => {
		const client = mockRedisClient('test-key:');
		const composite = createCompositeRateLimit(client, {
			dimensions: dims((ws) => ws.getUserData().user),
			tenant: (ws) => ws.getUserData().org
		});
		await composite.consume(mockWs({ org: 'acme', ip: '1.1.1.1' }), 2);
		expect((await composite.peek(mockWs({ org: 'acme', ip: '1.1.1.1' }))).allowed).toBe(false);
		expect((await composite.peek(mockWs({ org: 'globex', ip: '1.1.1.1' }))).allowed).toBe(true);
	});

	it.each([
		['an object', { id: 'u1' }, 'an object'],
		['an array', ['u1'], 'an object'],
		['a function', () => 'u1', 'a function'],
		['a symbol', Symbol('u1'), 'a symbol']
	])('refuses %s on consume and peek, naming the dimension and the kind of result', async (_label, key, kind) => {
		const client = mockRedisClient('test-key:');
		const composite = createCompositeRateLimit(client, { dimensions: dims(() => key) });
		const message = "redis composite ratelimit: dimension 'account' keyBy must return a string (or a number) - got " + kind +
			'. Join the parts into one string yourself, e.g. `${user}:${ip}`.';
		await expect(composite.consume(mockWs({ ip: '1.1.1.1' }))).rejects.toThrow(message);
		await expect(composite.peek(mockWs({ ip: '1.1.1.1' }))).rejects.toThrow(message);
		// The refusal comes before the store: no dimension counted the call.
		expect([...client._hashes.keys()]).toHaveLength(0);
	});

	it('names a refused result by its kind, so user data never reaches the error', async () => {
		const client = mockRedisClient('test-key:');
		const composite = createCompositeRateLimit(client, { dimensions: dims((ws) => ws.getUserData()) });
		const error = await composite.consume(mockWs({ userId: 'user-7', sessionToken: 'canary-session-0451' })).catch((e) => e);
		expect(error).toBeInstanceOf(Error);
		expect(error.message).toContain('- got an object.');
		expect(inspect(error, { depth: 6 })).not.toMatch(/canary-session-0451|user-7/);
	});

	it('a refused result rejects with the local floor on and is not reported as a store failure', async () => {
		const client = mockRedisClient('test-key:');
		const composite = createCompositeRateLimit(client, { dimensions: dims(() => ({})), localFloorOnStorageFailure: true });
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		try {
			await expect(composite.consume(mockWs({ ip: '1.1.1.1' }))).rejects.toThrow("dimension 'account' keyBy must return a string (or a number)");
			await expect(composite.peek(mockWs({ ip: '1.1.1.1' }))).rejects.toThrow("dimension 'account' keyBy must return a string (or a number)");
			expect(warn).not.toHaveBeenCalled();
		} finally {
			warn.mockRestore();
		}
	});

	it('ban validates duration as a finite positive number within safe timestamp range before touching Redis or breaker', async () => {
		const client = mockRedisClient('test-ban:');
		const breaker = { guard: vi.fn(), failure: vi.fn(), success: vi.fn() };
		const composite = createCompositeRateLimit(client, {
			dimensions: {
				account: { points: 2, interval: 60000, blockDuration: 5000, keyBy: (ws) => ws.getUserData().user },
				ip: { points: 10, interval: 60000, keyBy: 'ip' }
			},
			tenant: (ws) => ws.getUserData().org,
			breaker
		});

		for (const bad of [null, 'tenant-secret', '5000', true, false, {}, [], 5000n, Symbol('dur')]) {
			const err = await composite.ban('account', 'alice', bad).catch((e) => e);
			expect(err).toBeInstanceOf(TypeError);
			expect(err.message).toMatch(/redis composite ratelimit: ban duration must be a positive finite number/);
			expect(err.message).not.toContain('tenant-secret');
			expect(err.message).not.toContain('5000');
		}
		for (const bad of [0, -1, -0, NaN, Infinity, -Infinity]) {
			const err = await composite.ban('account', 'alice', bad).catch((e) => e);
			expect(err).toBeInstanceOf(RangeError);
			expect(err.message).toBe('redis composite ratelimit: ban duration must be a positive finite number');
		}
		for (const huge of [Number.MAX_SAFE_INTEGER, Number.MAX_VALUE, Number.MAX_SAFE_INTEGER - 1]) {
			const err = await composite.ban('account', 'alice', huge).catch((e) => e);
			expect(err).toBeInstanceOf(RangeError);
			expect(err.message).toBe('redis composite ratelimit: ban duration exceeds the safe timestamp range');
		}
		expect(breaker.guard).not.toHaveBeenCalled();

		// Passing undefined before tenantId uses the dimension's default duration.
		const unguarded = createCompositeRateLimit(client, {
			dimensions: {
				account: { points: 2, interval: 60000, blockDuration: 5000, keyBy: (ws) => ws.getUserData().user },
				ip: { points: 10, interval: 60000, keyBy: 'ip' }
			},
			tenant: (ws) => ws.getUserData().org
		});
		await unguarded.ban('account', 'alice', undefined, 'acme');
		expect((await unguarded.peek(mockWs({ user: 'alice', ip: '1.1.1.1', org: 'acme' }))).allowed).toBe(false);
		expect((await unguarded.peek(mockWs({ user: 'alice', ip: '1.1.1.1', org: 'other' }))).allowed).toBe(true);

		// Extra positional arguments are refused with TypeError.
		await expect(unguarded.reset('account', 'alice', 'acme', 'extra')).rejects.toThrow(TypeError);
		await expect(unguarded.ban('account', 'alice', 1000, 'acme', 'extra')).rejects.toThrow(TypeError);
		await expect(unguarded.unban('account', 'alice', 'acme', 'extra')).rejects.toThrow(TypeError);
		await expect(unguarded.clear('acme', 'extra')).rejects.toThrow(TypeError);
	});

	it('reports zero remaining for the tripped dimension on a ban-triggering deny in Redis and floor modes', async () => {
		const dims = {
			account: { points: 5, interval: 60000, blockDuration: 30000, keyBy: (ws) => ws.getUserData().user },
			ip: { points: 10, interval: 60000, keyBy: 'ip' }
		};
		const ws = mockWs({ user: 'alice', ip: '1.2.3.4' });

		// Redis path: spend 3 of 5 points, then trip with cost 3 so 2 points remain unspent.
		const client = mockRedisClient('test-ban-rem:');
		const composite = createCompositeRateLimit(client, { dimensions: dims });
		expect(await composite.consume(ws, 3)).toMatchObject({
			allowed: true, tripped: null, remaining: { account: 2, ip: 7 }
		});
		const peeked = await composite.peek(ws, 3);
		expect(peeked).toEqual({
			allowed: false, tripped: 'account', remaining: { account: 0, ip: 7 }, resetMs: 30000
		});
		// Peek must not have written the ban; a cost-1 peek still succeeds.
		expect((await composite.peek(ws, 1)).allowed).toBe(true);

		const denied = await composite.consume(ws, 3);
		expect(denied).toEqual({
			allowed: false, tripped: 'account', remaining: { account: 0, ip: 7 }, resetMs: 30000
		});

		// In-process floor path: exact parity on peek and consume.
		const downClient = mockRedisClient('test-ban-floor:');
		vi.spyOn(downClient.redis, 'eval').mockRejectedValue(new Error('down'));
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		try {
			const floored = createCompositeRateLimit(downClient, { dimensions: dims, localFloorOnStorageFailure: true });
			expect(await floored.consume(ws, 3)).toMatchObject({
				allowed: true, tripped: null, remaining: { account: 2, ip: 7 }
			});
			expect(await floored.peek(ws, 3)).toEqual({
				allowed: false, tripped: 'account', remaining: { account: 0, ip: 7 }, resetMs: 30000
			});
			expect((await floored.peek(ws, 1)).allowed).toBe(true);
			expect(await floored.consume(ws, 3)).toEqual({
				allowed: false, tripped: 'account', remaining: { account: 0, ip: 7 }, resetMs: 30000
			});
		} finally {
			warn.mockRestore();
		}
	});
});
