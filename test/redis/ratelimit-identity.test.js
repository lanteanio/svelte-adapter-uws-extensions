import { beforeEach, describe, expect, it, vi } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { createRateLimit, createCompositeRateLimit } from '../../src/redis/ratelimit.js';
import { ratelimitIdentityContract } from '../helpers/ratelimit-identity-contract.js';

let client;
beforeEach(() => { client = mockRedisClient('identity:'); });
// Redis receives UTF-8 bytes. A Map keyed by the original UTF-16 strings
// would hide collisions between lone surrogates and the replacement character.
ratelimitIdentityContract(() => ({ ...client, key: k => client.key(Buffer.from(k).toString()) }));

it('validates an erasure tenant before consulting the backend breaker', async () => {
	const breaker = createCircuitBreaker({ failureThreshold: 1 });
	const limiter = createRateLimit(client, { points: 2, interval: 60000, breaker });
	await expect(limiter.purgeUser('bad\0tenant', 'user')).rejects.toThrow('NUL byte');
	await expect(limiter.purgeUser(42, 'user')).rejects.toThrow(TypeError);
	await expect(limiter.purgeUser(['a'], 'user')).rejects.toThrow(TypeError);
	await expect(limiter.purgeUser(NaN, 'user')).rejects.toThrow(TypeError);
	expect(breaker.stateOf()).toBe('healthy');
	breaker.failure(new Error('store unavailable'));
	expect(breaker.stateOf()).toBe('broken');
	await expect(limiter.purgeUser('bad\0tenant', 'user')).rejects.toThrow('NUL byte');
	await expect(limiter.purgeUser(42, 'user')).rejects.toThrow(TypeError);
});

it('composite rate limiter maps empty tenant to unscoped and refuses non-string tenant ids before the breaker', async () => {
	const breaker = createCircuitBreaker({ failureThreshold: 1 });
	const limiter = createCompositeRateLimit(client, {
		breaker,
		tenant: ws => ws.getUserData().tenantId,
		dimensions: {
			account: { points: 2, interval: 60000, keyBy: ws => ws.getUserData().key },
			ip: { points: 5, interval: 60000, keyBy: () => '127.0.0.1' }
		}
	});
	const unscoped = socket(null, 'user');
	const empty = socket('', 'user');
	const scopedA = socket('a', 'user');
	expect((await limiter.consume(unscoped, 2)).allowed).toBe(true);
	expect((await limiter.peek(empty)).allowed).toBe(false);
	expect((await limiter.peek(scopedA)).allowed).toBe(true);
	await limiter.reset('account', 'user', '');
	expect((await limiter.peek(unscoped)).allowed).toBe(true);
	await limiter.consume(unscoped);
	await limiter.ban('account', 'user', 60000, '');
	expect((await limiter.peek(unscoped)).allowed).toBe(false);
	await limiter.unban('account', 'user', '');
	expect((await limiter.peek(unscoped)).allowed).toBe(true);

	// Exhaust tenant 'a' and ensure ['a'] does not collide with 'a' and throws TypeError without tripping the breaker.
	await limiter.consume(scopedA, 2);
	for (const bad of [NaN, 0, 42, false, true, ['a'], { tenant: 'secret-val' }]) {
		const expectedType = typeof bad;
		for (const call of [
			() => limiter.consume(socket(bad, 'user')),
			() => limiter.peek(socket(bad, 'user')),
			() => limiter.reset('account', 'user', bad),
			() => limiter.ban('account', 'user', 60000, bad),
			() => limiter.unban('account', 'user', bad)
		]) {
			const err = await call().then(() => null, e => e);
			expect(err).toBeInstanceOf(TypeError);
			expect(err.message).toContain(`type ${expectedType}`);
			expect(err.message).not.toContain('secret-val');
		}
	}
	expect(breaker.stateOf()).toBe('healthy');
	expect((await limiter.peek(scopedA)).allowed).toBe(false);
});

const socket = (tenantId, key) => ({ getUserData: () => ({ tenantId, key }) });
for (const refill of ['window', 'sliding', 'gcra']) {
	describe(`${refill} degraded principal identity`, () => {
		it('keeps the local floor isolated and rejects storage admin calls without mutating it', async () => {
			const down = async () => { throw new Error('storage unavailable'); };
			const redis = { get: async () => null, del: down, hset: down,
				defineCommand(name) { this[name] = down; } };
			const limiter = createRateLimit({ redis, key: value => 'identity:' + value }, {
				points: 1, interval: 60000, refill, localFloorOnStorageFailure: true,
				keyBy: ws => ws.getUserData().key, tenant: ws => ws.getUserData().tenantId
			});
			const warning = vi.spyOn(console, 'warn').mockImplementation(() => {});
			try {
				const unscoped = socket(null, 'tenant-a\0user');
				const empty = socket('', 'tenant-a\0user');
				const victim = socket('tenant-a', 'user');
				await expect(limiter.consume(socket(NaN, 'user'))).rejects.toThrow(TypeError);
				await expect(limiter.peek(socket(['a'], 'user'))).rejects.toThrow(TypeError);
				await expect(limiter.consume(socket('bad\0t', 'user'))).rejects.toThrow('NUL byte');
				expect((await limiter.consume(unscoped)).allowed).toBe(true);
				expect((await limiter.peek(unscoped)).allowed).toBe(false);
				expect((await limiter.peek(empty)).allowed).toBe(false);
				expect((await limiter.peek(victim)).allowed).toBe(true);
				await expect(limiter.reset('tenant-a\0user', null)).rejects.toThrow('storage unavailable');
				await expect(limiter.ban('tenant-a\0user', 60000, null)).rejects.toThrow('storage unavailable');
				await expect(limiter.unban('tenant-a\0user', null)).rejects.toThrow('storage unavailable');
				await expect(limiter.purgeUser(null, 'tenant-a\0user')).rejects.toThrow('storage unavailable');
				expect((await limiter.peek(unscoped)).allowed).toBe(false);
				expect((await limiter.consume(victim)).allowed).toBe(true);
				expect((await limiter.peek(victim)).allowed).toBe(false);
				expect((await limiter.peek(socket('tenant-b', 'user'))).allowed).toBe(true);
			} finally { warning.mockRestore(); }
		});
	});
}
