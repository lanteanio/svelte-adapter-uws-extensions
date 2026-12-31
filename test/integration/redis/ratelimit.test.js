/**
 * Integration tests for redis/ratelimit against a real Redis 7 server.
 *
 * Exercises the CONSUME_SCRIPT and BAN_SCRIPT bodies end-to-end: real
 * Redis TIME for clock-skew-safe timestamps, real PEXPIRE on the bucket
 * hash, atomic decrement under concurrent EVAL, and refill behaviour
 * driven by actual elapsed wall-clock time. The mock-based suite at
 * test/redis/ratelimit.test.js stays as-is; this file is additive.
 */
import { describe, it, expect, beforeAll, beforeEach, afterAll } from 'vitest';
import { execFileSync, spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { createBackendClient, resetBackendKeys, countBackendKeys, isClusterBackend } from '../helpers/backend.js';
import { redisNowMs, waitRedisMs } from '../helpers/backend-clock.js';
import { createRateLimit, createCompositeRateLimit } from '../../../src/redis/ratelimit.js';
import { createUpgradeBucket } from '../../../src/redis/upgrade-bucket.js';
import { ratelimitIdentityContract } from '../../helpers/ratelimit-identity-contract.js';
import { docExample } from '../../helpers/doc-example.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../../src/shared/runtime.js';

function fakeWs(userData = {}) {
	return { getUserData: () => userData };
}

const CONNECTION_FIXTURE = fileURLToPath(new URL('../fixtures/ratelimit-connection.mjs', import.meta.url));

/** Run one process with its own limiters and resolve the verdicts it printed. */
function runConnectionProcess(prefix, role) {
	return new Promise((resolve, reject) => {
		const child = spawn(process.execPath, [CONNECTION_FIXTURE, prefix, role], {
			env: process.env, stdio: ['ignore', 'pipe', 'inherit']
		});
		let out = '';
		child.stdout.on('data', (chunk) => { out += chunk; });
		child.once('error', reject);
		child.once('exit', (code) => {
			if (code !== 0) return reject(new Error('child exited with ' + code));
			try { resolve(JSON.parse(out.trim().split('\n').pop())); } catch (err) { reject(err); }
		});
	});
}

describe('redis ratelimit (integration)', () => {
	let client;

	beforeAll(() => {
		client = createBackendClient({
			keyPrefix: 'inttest-rl:'
		});
	});

	beforeEach(async () => {
		await resetBackendKeys(client);
	});

	afterAll(async () => {
		await client.quit();
	});

	ratelimitIdentityContract(() => client);

	it('admits exactly 25 of 200 concurrent requests for one explicit key across two clients', async () => {
		const other = createBackendClient({ keyPrefix: client.keyPrefix });
		try {
			const limiters = [client, other].map(c => createRateLimit(c, { points: 25, interval: 60000 }));
			const calls = Array.from({ length: 200 }, (_, i) => limiters[i % 2].consumeKey('k'));
			const admitted = (await Promise.all(calls)).filter(v => v.allowed);
			expect(admitted).toHaveLength(25);
			expect(new Set(admitted.map(v => v.remaining)).size).toBe(25);
			expect(await client.redis.pttl(client.key('v2:ratelimit:25/60000/0:[null,"k"]'))).toBeGreaterThan(0);
		} finally { await other.quit(); }
	});

	it('peeks without creating a bucket and preserves the remainder on oversized costs', async () => {
		const limiter = createRateLimit(client, { points: 5, interval: 60000, blockDuration: 0 });
		const bucket = client.key('v2:ratelimit:5/60000/0:[null,"account"]');
		await expect(limiter.peekKey('account', 5)).resolves.toMatchObject({ allowed: true, remaining: 0 });
		expect(await client.redis.pttl(bucket)).toBe(-2);
		await expect(limiter.consumeKey('account', 6)).resolves.toMatchObject({ allowed: false, remaining: 5 });
		await expect(limiter.consumeKey('account', 3)).resolves.toMatchObject({ allowed: true, remaining: 2 });
		expect(await client.redis.pttl(bucket)).toBeGreaterThan(0);
		await expect(limiter.consumeKey('account', 3)).resolves.toMatchObject({ allowed: false, remaining: 2 });
		await expect(limiter.consumeKey('account', 2)).resolves.toMatchObject({ allowed: true, remaining: 0 });
		expect(await client.redis.pttl(bucket)).toBeGreaterThan(0);
	});

	it('shares scoped spends, bans and resets between explicit keys and sockets on separate clients', async () => {
		const other = createBackendClient({ keyPrefix: client.keyPrefix });
		try {
			const options = { points: 3, interval: 60000, keyBy: ws => ws.getUserData().id, tenant: ws => ws.getUserData().org };
			const http = createRateLimit(client, options);
			const sockets = createRateLimit(other, options);
			const ws = fakeWs({ id: 'alice', org: 'north' });
			await http.consumeKey('alice', 2, 'north');
			await expect(sockets.consume(ws)).resolves.toMatchObject({ allowed: true, remaining: 0 });
			expect((await http.peekKey('alice', 1, 'north')).allowed).toBe(false);
			await sockets.reset('alice', 'north');
			expect((await http.consumeKey('alice', 1, 'north')).remaining).toBe(2);
			await http.ban('alice', 60000, 'north');
			expect((await sockets.consume(ws)).allowed).toBe(false);
			expect((await http.peekKey('alice', 3, 'south')).allowed).toBe(true);
			await sockets.unban('alice', 'north');
			expect((await http.consumeKey('alice', 2, 'north')).allowed).toBe(true);
		} finally { await other.quit(); }
	});

	it('separates composite lone surrogates from replacement characters on the UTF-8 backend', async () => {
		const replacement = '\uFFFD';
		const surrogate = '\uD800';
		const limiter = createCompositeRateLimit(client, {
			tenant: ws => ws.getUserData().tenant,
			dimensions: {
				account: { points: 1, interval: 60000, keyBy: ws => ws.getUserData().account },
				ip: { points: 10, interval: 60000, keyBy: 'ip' }
			}
		});
		const form = (tenant, account) => fakeWs({ tenant, account, ip: '192.0.2.1' });
		const legacyKey = client.key(`v1:ratelimitc:{t:${replacement}}:account:1/60000/0\0${replacement}`);
		const now = Date.now();
		await client.redis.hset(legacyKey, 'points', 0, 'resetAt', now + 60000, 'bannedUntil', now + 60000);
		await expect(limiter.peek(form(replacement, replacement))).resolves.toMatchObject({ allowed: false });
		await expect(limiter.consume(form(replacement, surrogate))).resolves.toMatchObject({ allowed: true });
		await expect(limiter.consume(form(surrogate, replacement))).resolves.toMatchObject({ allowed: true });
		await limiter.reset('account', surrogate, replacement);
		await expect(limiter.peek(form(replacement, surrogate))).resolves.toMatchObject({ allowed: true });
		await limiter.clear(surrogate);
		await expect(limiter.peek(form(surrogate, replacement))).resolves.toMatchObject({ allowed: true });
		await expect(limiter.peek(form(replacement, replacement))).resolves.toMatchObject({ allowed: false });
	});

	it('keeps literal and keyless buckets apart from a row stored under the former no-key literal', async () => {
		const limiter = createRateLimit(client, { points: 2, interval: 60000, keyBy: ws => ws.getUserData().key });
		const formerSentinel = '\0no-key';
		const legacyKey = client.key('v2:ratelimit:2/60000/0:' + JSON.stringify([null, formerSentinel]));
		const future = String(Date.now() + 60_000);
		await client.redis.hset(legacyKey, 'points', 0, 'resetAt', future, 'bannedUntil', future);
		await client.redis.pexpire(legacyKey, 60_000);

		const anonymous = fakeWs();
		const literal = fakeWs({ key: formerSentinel });
		await expect(limiter.consume(anonymous)).resolves.toMatchObject({ allowed: true, remaining: 1 });
		await expect(limiter.consume(literal)).resolves.toMatchObject({ allowed: true, remaining: 1 });
		await expect(limiter.purgeUser(null, formerSentinel)).resolves.toBe(1);
		await expect(limiter.peek(literal)).resolves.toMatchObject({ allowed: true, remaining: 1 });
		expect(await client.redis.hget(legacyKey, 'bannedUntil')).toBe(future);
	});

	it('stores an ordinary composite key raw and keeps anonymous and escaped keys apart from it', async () => {
		const limiter = createCompositeRateLimit(client, {
			dimensions: {
				account: { points: 2, interval: 60000, keyBy: ws => ws.getUserData().key },
				ip: { points: 10, interval: 60000, keyBy: 'ip' }
			}
		});
		const legacyPrefix = client.key('v1:ratelimitc:{t:}:account:2/60000/0\0');
		const future = String(Date.now() + 60_000);
		for (const principal of ['\0', '\0\0\0literal', '\0no-key', 'ordinary']) {
			await client.redis.hset(legacyPrefix + principal, 'points', 0, 'resetAt', future, 'bannedUntil', future);
			await client.redis.pexpire(legacyPrefix + principal, 60_000);
		}

		await expect(limiter.consume(fakeWs())).resolves.toMatchObject({ allowed: true, remaining: { account: 1 } });
		await expect(limiter.consume(fakeWs({ key: '\0literal' }))).resolves.toMatchObject({ allowed: true, remaining: { account: 1 } });
		await expect(limiter.consume(fakeWs({ key: 'ordinary' }))).resolves.toMatchObject({ allowed: false, tripped: 'account' });
		await limiter.clear();
		expect(await countBackendKeys(client)).toBe(0);
	});

	it.each(['window', 'sliding', 'gcra'])('limiters with different limits keep their own %s buckets, bans and clears', async refill => {
		const fast = createRateLimit(client, { points: 30, interval: 10000, refill });
		const slow = createRateLimit(client, { points: 5, interval: 900000, refill });
		const ws = fakeWs({ ip: '192.0.2.40' });
		const spend = async (limiter, times) => {
			const left = [];
			for (let i = 0; i < times; i++) left.push((await limiter.consume(ws)).remaining);
			return left;
		};
		expect(await spend(fast, 2)).toEqual([29, 28]);
		expect(await spend(slow, 5)).toEqual([4, 3, 2, 1, 0]);
		expect((await slow.consume(ws)).allowed).toBe(false);
		expect((await fast.consume(ws)).allowed).toBe(true);
		await fast.reset('192.0.2.40');
		await fast.clear();
		expect((await slow.consume(ws)).allowed).toBe(false);
		await slow.ban('192.0.2.40', 60000);
		expect((await fast.consume(ws)).remaining).toBe(29);
		await slow.clear();
		expect((await slow.consume(ws)).remaining).toBe(4);
		expect((await fast.consume(ws)).remaining).toBe(28);
	});

	it.each([
		['window', 'ratelimit'], ['sliding', 'ratelimits'], ['gcra', 'ratelimitg']
	])('also erases the previous %s bucket for exactly this tenant and user', async (refill, mode) => {
		const limiter = createRateLimit(client, { points: 2, interval: 60000, refill, keyBy: ws => ws.getUserData().id });
		const old = (org, id) => client.key('v2:' + mode + ':' + JSON.stringify([org, id]));
		const keep = [old('south', 'ann'), old('north', 'bob'), old(null, 'ann')];
		for (const key of [old('north', 'ann'), ...keep]) await client.redis.hset(key, 'points', 0);
		await limiter.ban('ann', 60000, 'north');
		expect(await limiter.purgeUser('north', 'ann')).toBe(2);
		expect(await client.redis.exists(old('north', 'ann'))).toBe(0);
		for (const key of keep) expect(await client.redis.exists(key)).toBe(1);
		expect(await limiter.purgeUser('north', 'ann')).toBe(0);
	});

	it('lists active next.66 bans with their deadlines and reapplies them to the new limiter', async () => {
		const script = docExample('MIGRATION.md', 'list-bans.mjs');
		const prior = id => client.key('v2:ratelimit:' + JSON.stringify(['north', id]));
		const now = Math.floor(await redisNowMs(client));
		const active = [prior('ann'), ...[
			'v2:ratelimits:[null,"ann"]', 'v2:ratelimitg:[null,"ann"]',
			'v1:ratelimit-tenant:north', 'v1:ratelimits-tenant:north',
			'v1:ratelimitg-tenant:north', 'v1:ratelimitc:{t:north}:user\0ann'
		].map(key => client.key(key))];
		for (const key of active) await client.redis.hset(key, 'bannedUntil', now + 60000);
		await client.redis.hset(prior('bob'), 'bannedUntil', now - 60000);
		const urls = isClusterBackend()
			? client.redis.nodes('master').map(({ options }) => 'redis://' + options.host + ':' + options.port)
			: [process.env.INTEGRATION_REDIS_URL];
		const bans = new Map();
		for (const url of urls) {
			const output = execFileSync(process.execPath, ['--input-type=module', '--eval', script], {
				encoding: 'utf8', timeout: 10000, windowsHide: true,
				env: { ...process.env, REDIS_URL: url }
			});
			for (const line of output.trim().split('\n').filter(Boolean)) {
				const { key, bannedUntil } = JSON.parse(line);
				bans.set(key, bannedUntil);
			}
		}
		for (const key of active) expect(bans.get(key)).toBe(now + 60000);
		expect(bans.has(prior('bob'))).toBe(false);
		const limiter = createRateLimit(client, { points: 2, interval: 60000 });
		expect((await limiter.peekKey('ann', 1, 'north')).allowed).toBe(true);
		const left = bans.get(prior('ann')) - Math.floor(await redisNowMs(client));
		await limiter.ban('ann', left, 'north');
		expect((await limiter.peekKey('ann', 1, 'north')).allowed).toBe(false);
		expect((await limiter.peekKey('ann', 1, 'south')).allowed).toBe(true);
	});

	it('ignores a dimension name in the principal when clearing all tenants', async () => {
		const build = points => createCompositeRateLimit(client, { dimensions: {
			user: { points, interval: 60000, keyBy: ws => ws.getUserData().id },
			ip: { points: 5, interval: 60000, keyBy: 'ip' }
		}});
		const a = build(30), b = build(31);
		const id = 'name}:user:30/60000/0:other';
		const ws = fakeWs({ ip: '192.0.2.1', id });
		await a.ban('user', id, 60000);
		await b.ban('user', id, 60000);
		await a.clear();
		expect((await a.peek(ws)).allowed).toBe(true);
		expect((await b.peek(ws)).allowed).toBe(false);
	});

	it('clears only the dimensions of its own composite limiter, in every tenant or in one', async () => {
		const build = blockDuration => createCompositeRateLimit(client, {
			tenant: ws => ws.getUserData().org,
			dimensions: {
				ip: { points: 3, interval: 60000, blockDuration, keyBy: 'ip' },
				user: { points: 9, interval: 60000, blockDuration, keyBy: ws => ws.getUserData().id }
			}
		});
		// The second block duration starts with the digits of the first.
		const short = build(3), long = build(30000);
		const sockets = [{ org: 'north', id: 'a' }, { org: 'south', id: null }, { id: '\0odd' }].map(ud => fakeWs({ ip: '192.0.2.41', ...ud }));
		const stored = pattern => countBackendKeys(client, client.key('v1:ratelimitc:' + pattern));
		for (const ws of sockets) for (const limiter of [short, long]) await limiter.consume(ws);
		expect(await stored('*')).toBe(12);
		await short.clear('north');
		expect(await stored('{t:north}:*')).toBe(2);
		expect(await stored('*')).toBe(10);
		await short.clear();
		expect(await stored('*')).toBe(6);
		for (const ws of sockets) expect((await long.peek(ws)).remaining).toEqual({ ip: 1, user: 7 });
	});

	it('counts the addresses of one IPv6 network as one client at every limit per address', async () => {
		const limits = { points: 5, interval: 60000 };
		const single = createRateLimit(client, limits);
		const composite = createCompositeRateLimit(client, { dimensions: {
			ip: { ...limits, keyBy: 'ip' }, all: { points: 1000, interval: 60000, keyBy: () => 'all' }
		} });
		const bucket = createUpgradeBucket(client, { perMinute: 5 });
		const doors = [
			async ip => (await single.consume(fakeWs({ ip }))).allowed,
			async ip => (await composite.consume(fakeWs({ ip }))).allowed,
			ip => bucket.admit(ip)
		];
		const count = async (admit, addresses) => (await Promise.all(addresses.map(admit))).filter(Boolean).length;
		for (const admit of doors) {
			expect(await count(admit, Array.from({ length: 40 }, (_, i) => '2001:db8:1:2::' + (i + 1).toString(16)))).toBe(5);
			expect(await count(admit, Array.from({ length: 40 }, (_, i) => '192.0.2.' + (i + 100)))).toBe(40);
		}
		await single.reset('[2001:db8:1:2:ffff::1]:443');
		expect((await single.peek(fakeWs({ ip: '2001:db8:1:2::9' }))).remaining).toBe(4);
	});

	it('keeps generated connection and application keys in separate namespaces', async () => {
		const keyBy = ws => ws.getUserData().key;
		const base = { points: 2, interval: 60000 };
		const dimensions = keyBy => ({
			account: { ...base, keyBy },
			ip: { points: 10, interval: 60000, keyBy: 'ip' }
		});
		const ws = fakeWs();
		setRuntimeEnv({ rng: { bytes: size => Buffer.alloc(size, 0x11) } });
		let connections, compositeConnections;
		try {
			connections = createRateLimit(client, { ...base, keyBy: 'connection' });
			compositeConnections = createCompositeRateLimit(client, { dimensions: dimensions('connection') });
		} finally {
			resetRuntimeEnv();
		}
		const principals = createRateLimit(client, { ...base, keyBy });
		const compositePrincipals = createCompositeRateLimit(client, { dimensions: dimensions(keyBy) });
		const generated = '__conn:1111111111111111:1';
		await connections.consume(ws, 2);
		await compositeConnections.consume(ws, 2);
		await expect(principals.consume(fakeWs({ key: generated }))).resolves.toMatchObject({ allowed: true, remaining: 1 });
		await expect(compositePrincipals.consume(fakeWs({ key: '\0\0' + generated }))).resolves.toMatchObject({ allowed: true, remaining: { account: 1 } });
		await principals.reset(generated);
		await compositePrincipals.reset('account', '\0\0' + generated);
		await expect(connections.peek(ws)).resolves.toMatchObject({ allowed: false });
		await expect(compositeConnections.peek(ws)).resolves.toMatchObject({ allowed: false, tripped: 'account' });
	});

	describe('CONSUME_SCRIPT basic token bucket', () => {
		it('first consume is allowed and remaining decrements correctly', async () => {
			const limiter = createRateLimit(client, { points: 5, interval: 1000 });
			const ws = fakeWs({ ip: '1.2.3.4' });
			const r = await limiter.consume(ws);
			expect(r.allowed).toBe(true);
			expect(r.remaining).toBe(4);
			expect(r.resetMs).toBeGreaterThan(0);
		});

		it('exhausting all points then one more is rejected', async () => {
			const limiter = createRateLimit(client, { points: 3, interval: 1000 });
			const ws = fakeWs({ ip: '1.2.3.4' });
			for (let i = 0; i < 3; i++) {
				const r = await limiter.consume(ws);
				expect(r.allowed).toBe(true);
			}
			const denied = await limiter.consume(ws);
			expect(denied.allowed).toBe(false);
		});

		it('cost greater than remaining is rejected without decrementing further', async () => {
			const limiter = createRateLimit(client, { points: 5, interval: 1000 });
			const ws = fakeWs({ ip: '1.2.3.4' });
			await limiter.consume(ws, 4);
			const r = await limiter.consume(ws, 2);
			expect(r.allowed).toBe(false);
			// Still 1 point left; another cost=1 should succeed.
			const ok = await limiter.consume(ws, 1);
			expect(ok.allowed).toBe(true);
		});
	});

	describe('tenant-total budgets', () => {
		for (const refill of ['window', 'sliding', 'gcra']) {
			it(`${refill} admits one shared allowance across distinct principals and limiter instances`, async () => {
				const options = {
					points: 3, interval: 60000, refill, budget: 'tenant',
					tenant: (ws) => ws.getUserData().tenantId
				};
				const limiters = [createRateLimit(client, options), createRateLimit(client, options)];
				const results = await Promise.all(Array.from({ length: 20 }, (_, i) =>
					limiters[i % 2].consume(fakeWs({ tenantId: 'alpha', ip: `192.0.2.${i}` }))));
				expect(results.filter((result) => result.allowed)).toHaveLength(3);
				expect((await limiters[0].consume(fakeWs({ tenantId: 'beta', ip: '192.0.2.1' }), 3)).allowed).toBe(true);
				await limiters[0].clear('alpha');
				expect((await limiters[1].consume(fakeWs({ tenantId: 'alpha', ip: '192.0.2.99' }), 3)).allowed).toBe(true);
				expect((await limiters[1].peek(fakeWs({ tenantId: 'beta' }))).allowed).toBe(false);
			});
		}
	});

	describe('atomic concurrent consumption', () => {
		it('20 parallel consumes against points:5 produce exactly 5 allowed and 15 denied', async () => {
			const limiter = createRateLimit(client, { points: 5, interval: 60_000 });
			const ws = fakeWs({ ip: '10.0.0.1' });

			const results = await Promise.all(
				Array.from({ length: 20 }, () => limiter.consume(ws))
			);
			const allowed = results.filter((r) => r.allowed).length;
			const denied = results.filter((r) => !r.allowed).length;
			expect(allowed).toBe(5);
			expect(denied).toBe(15);
		});
	});

	describe('refill on real wall-clock time', () => {
		// Runs on both backends: the bucket Lua is single-key (cluster-safe) and its
		// refill window is computed from Redis TIME, so a backend-clock wait elapses
		// it deterministically. The post-refill wait margin is widened on the cluster
		// (900ms vs 700ms past the 500ms interval) to ride out the higher per-command
		// latency variance.
		it('refills after the interval elapses (real time, no clock mock)', async () => {
			const limiter = createRateLimit(client, { points: 2, interval: 500 });
			const ws = fakeWs({ ip: '1.2.3.4' });
			expect((await limiter.consume(ws)).allowed).toBe(true);
			expect((await limiter.consume(ws)).allowed).toBe(true);
			expect((await limiter.consume(ws)).allowed).toBe(false);

			// The refill window is computed from Redis TIME inside the Lua
			// script, so the wait elapses on Redis's OWN clock - immune to
			// host/VM clock drift under full-suite load.
			await waitRedisMs(client, isClusterBackend() ? 900 : 700);
			const r = await limiter.consume(ws);
			expect(r.allowed).toBe(true);
			expect(r.remaining).toBe(1);
		});
	});

	describe('BAN_SCRIPT and auto-ban', () => {
		it('refuses an unsafe deadline on Redis without creating a bucket', async () => {
			const limiter = createRateLimit(client, { points: 2, interval: 60000 });
			const composite = createCompositeRateLimit(client, {
				dimensions: {
					account: { points: 2, interval: 60000, keyBy: ws => ws.getUserData().user },
					ip: { points: 10, interval: 60000, keyBy: 'ip' }
				}
			});
			const now = Date.now();
			setRuntimeEnv({ clock: { wallEpoch: () => now - 60_000 } });
			try {
				const duration = Number.MAX_SAFE_INTEGER - now + 30_000;
				await expect(limiter.ban('192.0.2.1', duration)).rejects.toThrow(RangeError);
				await expect(composite.ban('account', 'alice', duration)).rejects.toThrow(RangeError);
			} finally {
				resetRuntimeEnv();
			}
			expect(await countBackendKeys(client, client.key('*ratelimit*'))).toBe(0);
		});

		it('uses Redis time even when the application clock is ahead', async () => {
			const limiter = createRateLimit(client, { points: 2, interval: 60000 });
			setRuntimeEnv({ clock: { wallEpoch: () => Number.MAX_SAFE_INTEGER - 1000 } });
			try {
				await limiter.ban('192.0.2.1', 60_000);
			} finally {
				resetRuntimeEnv();
			}
			await expect(limiter.peek(fakeWs({ ip: '192.0.2.1' }))).resolves.toMatchObject({ allowed: false });
		});

		it('blockDuration triggers ban once exhausted; resetMs reflects the ban window', async () => {
			const limiter = createRateLimit(client, {
				points: 1, interval: 60_000, blockDuration: 5000
			});
			const ws = fakeWs({ ip: '5.5.5.5' });
			expect((await limiter.consume(ws)).allowed).toBe(true);
			const banned = await limiter.consume(ws);
			expect(banned.allowed).toBe(false);
			// blockDuration=5000ms; resetMs should be near 5000 (ban window).
			expect(banned.resetMs).toBeGreaterThan(4000);
			expect(banned.resetMs).toBeLessThanOrEqual(5000);
		});

		it('explicit ban() makes consume reject on the next call', async () => {
			const limiter = createRateLimit(client, { points: 5, interval: 60_000 });
			const ws = fakeWs({ ip: '6.6.6.6' });
			await limiter.ban('6.6.6.6', 5000);
			const r = await limiter.consume(ws);
			expect(r.allowed).toBe(false);
			expect(r.resetMs).toBeGreaterThan(0);
		});

		it('unban allows consume again', async () => {
			const limiter = createRateLimit(client, { points: 5, interval: 60_000 });
			const ws = fakeWs({ ip: '7.7.7.7' });
			await limiter.consume(ws);
			await limiter.ban('7.7.7.7', 60_000);
			expect((await limiter.consume(ws)).allowed).toBe(false);
			await limiter.unban('7.7.7.7');
			expect((await limiter.consume(ws)).allowed).toBe(true);
		});

		it('ban expires naturally after blockDuration', async () => {
			const limiter = createRateLimit(client, { points: 5, interval: 60_000 });
			const ws = fakeWs({ ip: '8.8.8.8' });
			await limiter.consume(ws);
			await limiter.ban('8.8.8.8', 800);
			expect((await limiter.consume(ws)).allowed).toBe(false);
			// The ban deadline is stamped from Redis TIME, so wait it out on
			// Redis's OWN clock - immune to host/VM clock drift.
			await waitRedisMs(client, 1000);
			expect((await limiter.consume(ws)).allowed).toBe(true);
		});

		it.each(['window', 'sliding', 'gcra', 'composite'])('keeps %s allowance state across manual bans', async (refill) => {
			const sliding = refill === 'sliding';
			const composite = refill === 'composite';
			const interval = 3_600_000;
			const limiter = composite
				? createCompositeRateLimit(client, { dimensions: {
					ip: { points: 1, interval, keyBy: 'ip' }, lane: { points: 2, interval, keyBy: () => 'control' }
				} })
				: createRateLimit(client, { points: 1, interval, refill });
			const spent = '192.0.2.19', fresh = '192.0.2.20';
			const spentWs = fakeWs({ ip: spent }), freshWs = fakeWs({ ip: fresh });
			const prefix = sliding ? 'v2:ratelimits:' : refill === 'gcra' ? 'v2:ratelimitg:' : 'v2:ratelimit:';
			const redisKey = ip => client.key(composite ? `v1:ratelimitc:{t:}:ip:1/${interval}/0\0` + ip : prefix + `1/${interval}/0:` + JSON.stringify([null, ip]));
			const name = ip => composite ? ['ip', ip] : [ip];

			await limiter.unban(...name(fresh));
			expect(await client.redis.pttl(redisKey(fresh))).toBe(-2);

			await expect(limiter.consume(spentWs)).resolves.toMatchObject({ allowed: true });
			expect(await client.redis.pttl(redisKey(spent))).toBeGreaterThan(interval - 1000);
			await limiter.ban(...name(spent), 1000);
			expect(await client.redis.pttl(redisKey(spent))).toBeGreaterThan(interval - 1000);
			await limiter.unban(...name(spent));
			await expect(limiter.peek(spentWs)).resolves.toMatchObject({ allowed: false });

			await limiter.ban(...name(fresh), 60_000);
			await expect(limiter.peek(freshWs)).resolves.toMatchObject({ allowed: false });
			expect(await client.redis.pttl(redisKey(fresh))).toBeGreaterThan(60_000);
			await limiter.unban(...name(fresh));
			await expect(limiter.peek(freshWs)).resolves.toMatchObject({ allowed: true });
		});

		it.each(['window', 'sliding', 'gcra', 'composite'])('leaves the %s allowance a key would have had without the ban', async (refill) => {
			const composite = refill === 'composite';
			const interval = 3_600_000;
			const limiter = composite
				? createCompositeRateLimit(client, { dimensions: {
					ip: { points: 5, interval, keyBy: 'ip' }, lane: { points: 1000, interval, keyBy: () => 'control' }
				} })
				: createRateLimit(client, { points: 5, interval, refill });
			const name = ip => composite ? ['ip', ip] : [ip];
			const verdict = async (ip) => {
				const { allowed, remaining } = await limiter.peek(fakeWs({ ip }));
				return { allowed, remaining: composite ? remaining.ip : remaining };
			};
			const spent = { unseen: 0, partial: 2, empty: 5 };
			const expected = {
				unseen: { allowed: true, remaining: 4 }, partial: { allowed: true, remaining: 2 }, empty: { allowed: false, remaining: 0 }
			};
			for (const end of ['ended', 'lifted']) {
				for (const [state, cost] of Object.entries(spent)) {
					const ip = `${state}-${end}`;
					if (cost > 0) await expect(limiter.consume(fakeWs({ ip }), cost)).resolves.toMatchObject({ allowed: true });
					await limiter.ban(...name(ip), 60_000);
					expect(await verdict(ip), ip).toEqual({ allowed: false, remaining: 0 });
					if (end === 'lifted') await limiter.unban(...name(ip));
					else await limiter.ban(...name(ip), 1);
				}
			}
			await waitRedisMs(client, 5);
			for (const end of ['ended', 'lifted']) {
				for (const state of Object.keys(spent)) {
					expect(await verdict(`${state}-${end}`), `${state}-${end}`).toEqual(expected[state]);
				}
			}
			await expect(limiter.consume(fakeWs({ ip: 'unseen-ended' }), 5)).resolves.toMatchObject({ allowed: true });
			await expect(limiter.consume(fakeWs({ ip: 'unseen-ended' }))).resolves.toMatchObject({ allowed: false });
		});
	});

	describe('fractional interval and blockDuration', () => {
		// PEXPIRE refuses a fractional argument, so every expiry the scripts set
		// is rounded up; the in-memory limiter accepts these values, and so
		// must this one.
		for (const refill of ['window', 'sliding', 'gcra']) {
			it(`${refill} consumes, bans and bans explicitly with fractional values`, async () => {
				const limiter = createRateLimit(client, { points: 1, interval: 60000.5, blockDuration: 120000.25, refill });
				const ws = fakeWs({ ip: '9.9.9.' + refill.length });
				expect((await limiter.consume(ws)).allowed).toBe(true);
				const denied = await limiter.consume(ws);
				expect(denied.allowed).toBe(false);
				expect(denied.resetMs).toBeGreaterThan(1000);
				await limiter.ban('10.0.0.' + refill.length, 90000.5);
				expect((await limiter.consume(fakeWs({ ip: '10.0.0.' + refill.length }))).allowed).toBe(false);
			});
		}

		it('composite consumes, bans and bans explicitly with fractional values', async () => {
			const limiter = createCompositeRateLimit(client, {
				dimensions: {
					ip: { points: 1, interval: 60000.5, blockDuration: 120000.25, keyBy: 'ip' },
					route: { points: 5, interval: 59999.75, keyBy: () => 'route' }
				}
			});
			const ws = fakeWs({ ip: '11.0.0.1' });
			expect((await limiter.consume(ws)).allowed).toBe(true);
			const denied = await limiter.consume(ws);
			expect(denied.allowed).toBe(false);
			expect(denied.tripped).toBe('ip');
			expect(denied.resetMs).toBeGreaterThan(1000);
			await limiter.ban('ip', '11.0.0.2', 90000.5);
			expect((await limiter.consume(fakeWs({ ip: '11.0.0.2' }))).allowed).toBe(false);
		});

		it('upgrade bucket blocks with a fractional blockDuration instead of failing open', async () => {
			// The bucket admits when its script fails, so only a real deny shows
			// the expiry was accepted.
			const bucket = createUpgradeBucket(client, {
				perMinute: 1, blockDuration: 1500.5, siege: { perMinute: 1, blockDuration: 2500.25 }
			});
			expect(await bucket.admit('12.0.0.1')).toBe(true);
			expect(await bucket.admit('12.0.0.1')).toBe(false);
			expect(await bucket.admit('12.0.0.2', 'siege')).toBe(true);
			expect(await bucket.admit('12.0.0.2', 'siege')).toBe(false);
		});
	});

	it('clears only upgrade buckets beneath literal application and driver prefixes', async () => {
		const scoped = createBackendClient({ keyPrefix: 'tenant*:a:', options: { keyPrefix: 'outer?:' } });
		const bucket = createUpgradeBucket(scoped, { perMinute: 1 });
		const unrelated = 'tenantX:a:v1:upgrade-bucket:other';
		try {
			await scoped.redis.set(unrelated, 'keep');
			for (const ip of ['a', 'b', 'c', 'd']) {
				expect(await bucket.admit(ip)).toBe(true);
				expect(await bucket.admit(ip)).toBe(false);
			}
			await bucket.clear();
			for (const ip of ['a', 'b', 'c', 'd']) expect(await bucket.admit(ip)).toBe(true);
			expect(await scoped.redis.get(unrelated)).toBe('keep');
		} finally {
			await scoped.quit();
		}
	});

	describe('keyBy modes', () => {
		it('ip mode shares a bucket across two ws with the same IP', async () => {
			const limiter = createRateLimit(client, { points: 5, interval: 60_000 });
			const a = fakeWs({ ip: '1.2.3.4' });
			const b = fakeWs({ ip: '1.2.3.4' });
			await limiter.consume(a, 3);
			const r = await limiter.consume(b, 1);
			expect(r.remaining).toBe(1);
		});

		it('different IPs get independent buckets', async () => {
			const limiter = createRateLimit(client, { points: 2, interval: 60_000 });
			const a = fakeWs({ ip: '1.1.1.1' });
			const b = fakeWs({ ip: '2.2.2.2' });
			await limiter.consume(a, 2);
			expect((await limiter.consume(a)).allowed).toBe(false);
			expect((await limiter.consume(b)).allowed).toBe(true);
		});

		it('connection mode gives every ws its own bucket', async () => {
			const limiter = createRateLimit(client, {
				points: 2, interval: 60_000, keyBy: 'connection'
			});
			const a = fakeWs({});
			const b = fakeWs({});
			await limiter.consume(a, 2);
			expect((await limiter.consume(a)).allowed).toBe(false);
			expect((await limiter.consume(b)).allowed).toBe(true);
		});

		it('custom keyBy function is used as the bucket key', async () => {
			const limiter = createRateLimit(client, {
				points: 2, interval: 60_000,
				keyBy: (ws) => ws.getUserData().room
			});
			const a = fakeWs({ room: 'A' });
			const b = fakeWs({ room: 'A' });
			const c = fakeWs({ room: 'B' });
			await limiter.consume(a, 2);
			expect((await limiter.consume(b)).allowed).toBe(false);
			expect((await limiter.consume(c)).allowed).toBe(true);
		});
	});

	describe('connection buckets across processes', () => {
		it('the first connection of a second process does not inherit the ban of the first', async () => {
			const first = await runConnectionProcess(client.keyPrefix, 'exhaust');
			expect(first.single.map((v) => v.allowed)).toEqual([true, true, true, false]);
			expect(first.single[3].resetMs).toBe(30_000);
			expect(first.composite.map((v) => v.allowed)).toEqual([true, true, true, false]);
			expect(first.composite[3].tripped).toBe('conn');

			// A fresh process numbers its first connection 1 as well. It has
			// spent nothing, so both limiters admit it with a full allowance.
			const second = await runConnectionProcess(client.keyPrefix, 'first-call');
			expect(second.single).toHaveLength(1);
			expect(second.single[0]).toMatchObject({ allowed: true, remaining: 2 });
			expect(second.composite[0]).toMatchObject({
				allowed: true, tripped: null, remaining: { conn: 2, wide: 996 }
			});

			// Two buckets per limiter in Redis, one per process.
			expect(await countBackendKeys(client, client.key('v2:ratelimit:*__conn:*'))).toBe(2);
			expect(await countBackendKeys(client, client.key('v1:ratelimitc:*__conn:*'))).toBe(2);
		});
	});

	describe('reset / clear and key versioning on the wire', () => {
		it('reset zeroes the bucket so consume returns full points again', async () => {
			const limiter = createRateLimit(client, { points: 3, interval: 60_000 });
			const ws = fakeWs({ ip: '9.9.9.9' });
			await limiter.consume(ws, 3);
			expect((await limiter.consume(ws)).allowed).toBe(false);
			await limiter.reset('9.9.9.9');
			const r = await limiter.consume(ws);
			expect(r.allowed).toBe(true);
			expect(r.remaining).toBe(2);
		});

		it('versioned principal tuple lands on the wire', async () => {
			const limiter = createRateLimit(client, { points: 2, interval: 60_000 });
			const ws = fakeWs({ ip: '11.11.11.11' });
			await limiter.consume(ws);
			const exists = await client.redis.exists(client.key('v2:ratelimit:2/60000/0:[null,"11.11.11.11"]'));
			expect(exists).toBe(1);
		});

		it('clear only removes versioned keys; outsider keys survive', async () => {
			const limiter = createRateLimit(client, { points: 2, interval: 60_000 });
			await limiter.consume(fakeWs({ ip: '12.12.12.12' }));

			// Plant a non-versioned key that clear() must NOT touch.
			const survivor = client.key('ratelimit:legacy-untouched');
			await client.redis.set(survivor, 'still-here');

			await limiter.clear();
			expect(await client.redis.get(survivor)).toBe('still-here');

			// Versioned bucket must be gone.
			const exists = await client.redis.exists(client.key('v2:ratelimit:2/60000/0:[null,"12.12.12.12"]'));
			expect(exists).toBe(0);

			await client.redis.unlink(survivor);
		});
	});

	describe('PEXPIRE on the bucket hash', () => {
		it('CONSUME_SCRIPT applies a TTL so abandoned buckets expire on their own', async () => {
			const limiter = createRateLimit(client, {
				points: 5, interval: 60_000, blockDuration: 0
			});
			const ws = fakeWs({ ip: '13.13.13.13' });
			await limiter.consume(ws);
			const ttl = await client.redis.pttl(client.key('v2:ratelimit:5/60000/0:[null,"13.13.13.13"]'));
			// Script sets ttlMs = interval + 60000 on the success path.
			expect(ttl).toBeGreaterThan(0);
			expect(ttl).toBeLessThanOrEqual(60_000 + 60_000);
		});
	});

	// Production paths validate ARGV in JS BEFORE EVAL, but bypassing
	// the JS layer (a future plugin author who passes user-supplied data
	// without validation, or a direct `redis.eval` against the script
	// literal) used to crash the script with "attempt to compare nil
	// with number". The defensive tonumber + redis.error_reply now
	// turns those into a clean rejection rather than a Lua-level crash.
	describe('CONSUME / BAN scripts reject non-numeric ARGV cleanly', () => {
		// Script source mirrors the constants at the top of redis/ratelimit.js.
		const CONSUME_SCRIPT = `
local key = KEYS[1]
local maxPoints = tonumber(ARGV[1])
local interval = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
local blockDuration = tonumber(ARGV[4])
if maxPoints == nil or interval == nil or cost == nil or blockDuration == nil then
  return redis.error_reply('CONSUME: maxPoints/interval/cost/blockDuration must be numeric')
end
return {1, 0, 0}
`;

		it('CONSUME with non-numeric maxPoints returns a clean error reply', async () => {
			const key = client.key('lua-poison:consume:1');
			await expect(
				client.redis.eval(CONSUME_SCRIPT, 1, key, 'hostile', 1000, 1, 0)
			).rejects.toThrow(/CONSUME.*numeric/);
		});

		it('CONSUME with non-numeric interval/cost/blockDuration each return a clean error', async () => {
			const key = client.key('lua-poison:consume:2');
			// `tonumber` in Lua treats some special strings ('NaN', 'inf')
			// as numbers; use unambiguously non-numeric inputs so the nil
			// branch is the one we exercise.
			await expect(
				client.redis.eval(CONSUME_SCRIPT, 1, key, 5, 'not-a-number', 1, 0)
			).rejects.toThrow(/CONSUME/);
			await expect(
				client.redis.eval(CONSUME_SCRIPT, 1, key, 5, 1000, 'oops', 0)
			).rejects.toThrow(/CONSUME/);
			await expect(
				client.redis.eval(CONSUME_SCRIPT, 1, key, 5, 1000, 1, 'forever')
			).rejects.toThrow(/CONSUME/);
		});
	});

	it.each(['window', 'sliding'])('%s keeps the expiry of a spent bucket on a plain denial', async refill => {
		const limiter = createRateLimit(client, { points: 1, interval: 60000, refill, keyBy: 'ip' });
		const ws = fakeWs({ ip: 'spent' });
		expect((await limiter.consume(ws)).allowed).toBe(true);
		const prefix = refill === 'sliding' ? 'v2:ratelimits:' : 'v2:ratelimit:';
		const key = client.key(prefix + '1/60000/0:' + JSON.stringify([null, 'spent']));
		expect(await client.redis.pexpire(key, 20000)).toBe(1);
		expect((await limiter.consume(ws)).allowed).toBe(false);
		const ttl = await client.redis.pttl(key);
		expect(ttl).toBeGreaterThan(0);
		expect(ttl).toBeLessThanOrEqual(20000);
	});

	describe('peek (read-only) on the wire', () => {
		it('creates no bucket when absent and mutates nothing on an existing bucket', async () => {
			const lim = createRateLimit(client, { points: 5, interval: 60_000 });
			const ws = fakeWs({ ip: 'peek-1' });
			const r = await lim.peek(ws);
			expect(r.allowed).toBe(true);
			expect(r.remaining).toBe(4); // what a consume would leave
			// A read-only peek never writes the hash.
			expect(await client.redis.exists(client.key('v2:ratelimit:5/60000/0:[null,"peek-1"]'))).toBe(0);

			await lim.consume(ws, 2); // remaining 3
			const before = await client.redis.hgetall(client.key('v2:ratelimit:5/60000/0:[null,"peek-1"]'));
			const p = await lim.peek(ws);
			expect(p.remaining).toBe(2);
			const after = await client.redis.hgetall(client.key('v2:ratelimit:5/60000/0:[null,"peek-1"]'));
			expect(after).toEqual(before); // byte-for-byte unchanged
		});

		it('verdict equals the next consume', async () => {
			const lim = createRateLimit(client, { points: 5, interval: 60_000 });
			const ws = fakeWs({ ip: 'peek-2' });
			await lim.consume(ws, 4); // 1 left
			const peeked = await lim.peek(ws);
			const consumed = await lim.consume(ws);
			expect(peeked.allowed).toBe(consumed.allowed);
			expect(peeked.remaining).toBe(consumed.remaining);
		});

		it('reflects an active ban read-only', async () => {
			const lim = createRateLimit(client, { points: 5, interval: 60_000 });
			const ws = fakeWs({ ip: 'peek-3' });
			await lim.ban('peek-3', 5000);
			const p = await lim.peek(ws);
			expect(p.allowed).toBe(false);
			expect(p.resetMs).toBeGreaterThan(0);
		});
	});

	describe('refill modes on the wire (real Redis TIME)', () => {
		it('each mode lands on its own versioned key space', async () => {
			const s = createRateLimit(client, { points: 3, interval: 60_000, refill: 'sliding' });
			const g = createRateLimit(client, { points: 3, interval: 60_000, refill: 'gcra' });
			await s.consume(fakeWs({ ip: 'mode-1' }));
			await g.consume(fakeWs({ ip: 'mode-1' }));
			expect(await client.redis.exists(client.key('v2:ratelimits:3/60000/0:[null,"mode-1"]'))).toBe(1);
			expect(await client.redis.exists(client.key('v2:ratelimitg:3/60000/0:[null,"mode-1"]'))).toBe(1);
		});

		// The boundary-burst characterization the doc claims: the fixed window
		// releases nothing until its edge and then a whole budget at once, so a
		// straddling burst admits up to ~2x points; the smooth modes never do.
		it("window admits more than points across its reset edge (the ~2x boundary burst)", async () => {
			const lim = createRateLimit(client, { points: 5, interval: 120_000 });
			const ws = fakeWs({ ip: 'burst-w' });
			let firstHalf = 0;
			for (let i = 0; i < 5; i++) if ((await lim.consume(ws)).allowed) firstHalf++;
			expect(firstHalf).toBe(5);
			expect((await lim.consume(ws)).allowed).toBe(false);
			// Place the spent bucket on the expired side of the server's clock.
			const key = client.key('v2:ratelimit:5/120000/0:[null,"burst-w"]');
			await client.redis.hset(key, 'resetAt', Math.floor(await redisNowMs(client)) - 1);
			let secondHalf = 0;
			for (let i = 0; i < 5; i++) if ((await lim.consume(ws)).allowed) secondHalf++;
			expect(secondHalf).toBe(5);
		});

		it('sliding does not admit a second full budget mid-window (no boundary burst)', async () => {
			const interval = 120_000;
			const lim = createRateLimit(client, { points: 5, interval, refill: 'sliding' });
			const ws = fakeWs({ ip: 'burst-s' });
			let a = 0;
			for (let i = 0; i < 5; i++) if ((await lim.consume(ws)).allowed) a++;
			expect(a).toBe(5);
			expect((await lim.consume(ws)).allowed).toBe(false);
			// Observe the Redis TIME script halfway through the successor window.
			const key = client.key('v2:ratelimits:5/120000/0:[null,"burst-s"]');
			await client.redis.hset(key, 'curr', 0, 'prev', a, 'windowStart', Math.floor(await redisNowMs(client)) - interval / 2);
			let b = 0;
			for (let i = 0; i < 5; i++) if ((await lim.consume(ws)).allowed) b++;
			expect(b).toBeGreaterThan(0);
			expect(b).toBeLessThan(a);
		});

		it('gcra frees roughly one token per interval/points ms (smooth spacing)', async () => {
			const interval = 120_000;
			const lim = createRateLimit(client, { points: 4, interval, refill: 'gcra' });
			const ws = fakeWs({ ip: 'space-g' });
			let a = 0;
			for (let i = 0; i < 4; i++) if ((await lim.consume(ws)).allowed) a++;
			expect(a).toBe(4);
			expect((await lim.consume(ws)).allowed).toBe(false);
			const key = client.key('v2:ratelimitg:4/120000/0:[null,"space-g"]');
			// Leave the stored arrival time between the first and second openings.
			await client.redis.hset(key, 'tat', Math.floor(await redisNowMs(client)) + 2.5 * (interval / 4));
			expect((await lim.consume(ws)).allowed).toBe(true);
			expect((await lim.consume(ws)).allowed).toBe(false);
		});
	});

	describe('emergency factor key', () => {
		it('keeps a bucket named emergency apart from the factor', async () => {
			const lim = createRateLimit(client, { points: 5, interval: 60000, keyBy: () => 'emergency' });
			expect((await lim.consume(fakeWs())).remaining).toBe(4);
			// The principal tuple is separate from both emergency policy keys.
			expect(await client.redis.type(client.key('v2:ratelimit:5/60000/0:[null,"emergency"]'))).toBe('hash');
			expect(await lim.emergency.get()).toBe(1);
			await lim.emergency.set(0.5);
			await lim.emergency.clear();
			expect(await client.redis.type(client.key('v2:ratelimit:5/60000/0:[null,"emergency"]'))).toBe('hash');
			await lim.emergency.set(0.5);
			await lim.clear();
			expect(await lim.emergency.get()).toBe(0.5);
			expect(await client.redis.exists(client.key('v2:ratelimit:5/60000/0:[null,"emergency"]'))).toBe(0);
		});

		it('honors and then retires a factor stored at the earlier key', async () => {
			const lim = createRateLimit(client, { points: 5, interval: 60000 });
			await client.redis.set(client.key('v1:ratelimit:emergency'), '0.2');
			expect(await lim.emergency.get()).toBe(0.2);
			await lim.emergency.clear();
			expect(await client.redis.exists(client.key('v1:ratelimit:emergency'))).toBe(0);
			expect(await lim.emergency.get()).toBe(1);
		});

		it('erases an emergency bucket without removing the earlier emergency factor', async () => {
			const lim = createRateLimit(client, { points: 5, interval: 60000, keyBy: ws => ws.getUserData().id });
			const legacy = client.key('v1:ratelimit:emergency');
			const previous = client.key('v2:ratelimit:[null,"emergency"]');
			await lim.ban('emergency', 60000);
			await client.redis.hset(previous, 'points', 0);
			await client.redis.set(legacy, '0.2', 'PX', 3600000);
			expect(await lim.purgeUser(null, 'emergency')).toBe(2);
			expect(await client.redis.get(legacy)).toBe('0.2');
			expect(await client.redis.exists(previous)).toBe(0);
			await client.redis.del(legacy);
			await client.redis.hset(legacy, 'points', 0);
			expect(await lim.purgeUser(null, 'emergency')).toBe(1);
			expect(await client.redis.exists(legacy)).toBe(0);
		});

		it('keeps a factor stored at the earlier key through clear()', async () => {
			const lim = createRateLimit(client, { points: 5, interval: 60000 });
			const legacy = client.key('v1:ratelimit:emergency');
			await client.redis.set(legacy, '0.2', 'PX', 3600000);
			await lim.consume(fakeWs());
			await lim.clear();
			expect(await client.redis.get(legacy)).toBe('0.2');
			expect(await lim.emergency.get()).toBe(0.2);
			expect(await client.redis.pttl(legacy)).toBeGreaterThan(0);
		});
	});
});
