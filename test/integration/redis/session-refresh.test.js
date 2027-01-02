import { once } from 'node:events';
import Redis from 'ioredis';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { createRedisClient } from '../../../src/redis/index.js';
import { createDistributedSession } from '../../../src/redis/session.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../../src/shared/runtime.js';
import { countRedisIO } from '../../helpers/redis-io-counter.js';
import { createBackendClient, isClusterBackend, resetBackendKeys } from '../helpers/backend.js';
import { outageProxy } from '../helpers/outage-proxy.js';

const keyPrefix = '{inttest-session-refresh}:';
const ttl = 32_000;
const options = { ttl, identify: ctx => ctx.token };
const forgetIdentity = data => ({ tenantId: 'site', userId: data.id });
const data = { id: 'alice' };
let client, redis, marker;

beforeEach(async () => {
	client = createBackendClient({ keyPrefix });
	redis = client.redis;
	marker = client.key('sess:identity:v1:legacy-active');
	await resetBackendKeys(client);
});
afterEach(async () => {
	resetRuntimeEnv();
	vi.restoreAllMocks();
	await client.quit();
});

async function load(store, token) {
	const result = await store.withHooks().upgrade({ token });
	return result === false ? false : store.of({ getUserData: () => result });
}

it.each([
	['read-only', { refreshOnGet: false }, ['get']],
	['plain', {}, ['getex']],
	['user index', { forgetUserId: value => value.id }, ['get', 'multi', 'pexpire']],
	['identity index', { forgetIdentity }, ['get', 'multi', 'pexpire']]
])('uses the %s command order on both reads', async (_, extra, commands) => {
	const meter = countRedisIO(client);
	const store = createDistributedSession(meter.client, { ...options, ...extra });
	await store.set('raw', data);
	const token = await store.create(data);
	for (const read of [() => store.get('raw'), () => load(store, token)]) {
		meter.reset();
		expect(await read()).toEqual(data);
		expect(meter.commands()).toEqual(commands);
	}
});

it('leaves the marker alone on misses, even when a check or renewal is due', async () => {
	let elapsed = 0;
	const start = Date.now();
	setRuntimeEnv({ clock: { monotonic: () => elapsed, wallEpoch: () => start + elapsed } });
	const meter = countRedisIO(client);
	const store = createDistributedSession(meter.client, options);
	const eraser = createDistributedSession(meter.client, { forgetIdentity });
	async function miss(covered = false) {
		meter.reset();
		expect(await store.get('absent')).toBeNull();
		expect(await load(store, 'absent')).toBeNull();
		expect(meter.commands()).toEqual(covered ? ['getex', 'getex'] : ['get', 'get']);
	}
	await miss();
	expect(await redis.exists(marker)).toBe(0);
	expect(await eraser.purgeUser('site', 'nobody')).toBe(0);

	await store.set('warm', data);
	await store.delete('warm');
	await redis.pexpire(marker, ttl / 2);
	const initial = await redis.pttl(marker);
	for (const offset of [0, ttl / 8, ttl / 8 + 1, ttl / 4, ttl / 4 + 1]) {
		elapsed = offset;
		await miss(offset <= ttl / 8);
		const left = await redis.pttl(marker);
		expect(left).toBeGreaterThan(0);
		expect(left).toBeLessThanOrEqual(initial);
	}
	await store.set('warm', data);
	await store.delete('warm');
	await redis.del(marker);
	elapsed += 1001;
	await miss(true);
	expect(await redis.exists(marker)).toBe(0);
	expect(await eraser.purgeUser('site', 'nobody')).toBe(0);

	// A covered hit still checks for a marker lost on the server.
	await redis.set(client.key('sess:hit'), JSON.stringify(data), 'PX', ttl / 2);
	expect(await store.get('hit')).toEqual(data);
	await expect.poll(() => redis.pttl(marker)).toBeGreaterThan(ttl);
	await expect(eraser.purgeUser('site', 'nobody')).rejects.toMatchObject({ legacyResidue: true });
});

it.each([
	['background renewal', ttl / 8 + 1, 0],
	['blocking renewal', ttl / 4 + 1, 0],
	['host suspension', 0, ttl / 4 + 1]
])('reads before renewing after %s', async (_, elapsed, suspended) => {
	let mono = 0, wall = Date.now();
	setRuntimeEnv({ clock: { monotonic: () => mono, wallEpoch: () => wall } });
	const meter = countRedisIO(client);
	const store = createDistributedSession(meter.client, options);
	await store.set('raw', data);
	await redis.pexpire(marker, ttl);
	const key = client.key('sess:raw');
	await redis.pexpire(key, ttl / 2);
	mono += elapsed;
	wall += elapsed + suspended;
	meter.reset();
	const read = store.get('raw');
	expect(meter.commands()).toEqual(['get']);
	expect(await read).toEqual(data);
	expect(meter.commands().slice(0, 2)).toEqual(['get', 'set']);
	expect(await redis.pttl(key)).toBeGreaterThan(ttl / 2);
	await expect.poll(() => redis.pttl(marker)).toBeGreaterThan(ttl);
});

it('slides unreadable strings but still rejects and reaps an over-age record', async () => {
	let elapsed = 0;
	setRuntimeEnv({ clock: { monotonic: () => elapsed } });
	const store = createDistributedSession(client, { ...options, maxAgeMs: 60_000 });
	await store.set('warm', data);
	await redis.del(marker);
	for (const [token, raw] of [['bad', '{'], ['shape', '{}'], ['old', '{"d":{},"c":1}']]) {
		const key = client.key('sess:' + token);
		elapsed += 1001;
		await redis.set(key, raw, 'PX', ttl / 2);
		expect(await (token === 'bad' ? store.get(token) : load(store, token))).toBeNull();
		if (token === 'old') expect(await redis.exists(key)).toBe(0);
		else if (token === 'shape') expect(await redis.pttl(key)).toBeLessThanOrEqual(ttl / 2);
		else expect(await redis.pttl(key)).toBeGreaterThan(ttl / 2);
		expect(await redis.exists(marker)).toBe(0);
	}
});

it('keeps GET failures visible to the caller and breaker even if PEXPIRE succeeds', async () => {
	const breaker = createCircuitBreaker({ failureThreshold: 2 });
	try {
		const store = createDistributedSession(client, { ...options, breaker });
		await store.set('warm', data);
		await redis.hset(client.key('sess:wrongtype'), 'x', '1');
		await expect(store.get('wrongtype')).rejects.toThrow(/WRONGTYPE/);
		expect(await load(store, 'wrongtype')).toBe(false);
		expect(breaker.state).toBe('broken');
	} finally { breaker.destroy(); }
});

if (!isClusterBackend()) {
	it('repairs a lost marker after Redis applied a refresh whose reply timed out', async () => {
		// Native ioredis keeps the socket open on a command timeout.
		const reader = new Redis(process.env.INTEGRATION_REDIS_URL, { commandTimeout: 500 });
		try {
			const store = createDistributedSession({ ...client, redis: reader }, options);
			const key = client.key('sess:raw');
			await store.set('raw', data);
			await reader.ping();
			await redis.del(marker);
			await redis.pexpire(key, ttl / 2);
			// Let the periodic marker check come due. Redis holds the write back
			// until after the client stops waiting for it.
			await new Promise(resolve => setTimeout(resolve, 1050));
			const check = vi.spyOn(reader, 'exists');
			await redis.client('pause', 3000, 'write');
			const read = store.get('raw');
			await expect.poll(() => check.mock.calls.length).toBe(1);
			await redis.client('unpause');
			expect(await read).toEqual(data);
			await expect.poll(() => redis.pttl(key)).toBeGreaterThan(ttl / 2);
			await expect.poll(() => redis.pttl(marker)).toBeGreaterThan(ttl);
		} finally {
			await redis.client('unpause');
			await reader.quit();
		}
	});

	it('reads on a new connection while Redis holds back writes', async () => {
		const reader = createRedisClient({ url: process.env.INTEGRATION_REDIS_URL, keyPrefix, autoShutdown: false, options: { commandTimeout: 300 } });
		const key = client.key('sess:raw');
		try {
			const store = createDistributedSession(reader, options);
			await store.set('raw', data);
			await redis.pexpire(key, ttl / 2);
			await redis.client('pause', 20_000, 'write');
			expect(await store.get('raw')).toEqual(data);
			expect(await redis.pttl(key)).toBeLessThanOrEqual(ttl / 2);
		} finally {
			await redis.client('unpause');
			await reader.quit();
		}
	});

	it('reads for a role that may not run GETEX', async () => {
		await redis.acl('setuser', 'reader', 'on', '>secret', '~*', '&*', '+@all', '-getex');
		const url = new URL(process.env.INTEGRATION_REDIS_URL);
		url.username = 'reader';
		url.password = 'secret';
		const reader = createRedisClient({ url: url.href, keyPrefix, autoShutdown: false });
		const breaker = createCircuitBreaker({ failureThreshold: 1 });
		const key = client.key('sess:raw');
		try {
			const store = createDistributedSession(reader, { ...options, breaker });
			await store.set('raw', data);
			for (let i = 0; i < 2; i++) {
				await redis.pexpire(key, ttl / 2);
				expect(await store.get('raw')).toEqual(data);
				expect(await redis.pttl(key)).toBeGreaterThan(ttl / 2);
			}
			expect(breaker.state).toBe('healthy');
		} finally {
			breaker.destroy();
			await reader.quit();
			await redis.acl('deluser', 'reader');
		}
	});

	it('keeps later read failures when a concurrent miss also sent a refresh', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 2 });
		try {
			const store = createDistributedSession(client, { ...options, breaker });
			await store.set('warm', data);
			await redis.hset(client.key('sess:wrongtype'), 'x', '1');
			// Let the replies accumulate in order in the same socket read.
			redis.stream.pause();
			const miss = store.get('absent');
			const failure = expect(store.get('wrongtype')).rejects.toThrow(/WRONGTYPE/);
			await new Promise(resolve => setTimeout(resolve, 50));
			redis.stream.resume();
			await Promise.all([miss, failure]);
			await expect(store.get('wrongtype')).rejects.toThrow(/WRONGTYPE/);
			expect(breaker.state).toBe('broken');
		} finally {
			redis.stream.resume();
			breaker.destroy();
		}
	});

	it('does not extend an expired lifecycle record when cleanup fails', async () => {
		const store = createDistributedSession(client, { ...options, maxAgeMs: 60_000 });
		await store.set('warm', data);
		const key = client.key('sess:old');
		await redis.set(key, '{"d":{},"c":1}', 'PX', ttl / 2);
		vi.spyOn(redis, 'unlink').mockRejectedValue(new Error('refused'));
		expect(await load(store, 'old')).toBeNull();
		const left = await redis.pttl(key);
		expect(left).toBeGreaterThan(0);
		expect(left).toBeLessThanOrEqual(ttl / 2);
	});

	it.each(['get', 'withHooks'])('returns the %s value when a demoted primary refuses PEXPIRE', async kind => {
		const admin = createBackendClient({ keyPrefix });
		const breaker = createCircuitBreaker();
		try {
			const store = createDistributedSession(client, { ...options, breaker });
			await store.set('raw', data);
			const token = await store.create(data);
			const failure = vi.spyOn(breaker, 'failure');
			await admin.redis.replicaof('127.0.0.1', '1');
			const ready = once(redis, 'ready');
			expect(await (kind === 'get' ? store.get('raw') : load(store, token))).toEqual(data);
			expect(failure.mock.calls[0][0].message).toMatch(/READONLY/);
			await ready;
		} finally {
			breaker.destroy();
			await admin.redis.replicaof('NO', 'ONE');
			await admin.quit();
		}
	});

	it('rejects a lost GET and reads the right value after reconnecting', async () => {
		const proxy = await outageProxy(redis.options);
		const reader = createRedisClient({ url: 'redis://' + proxy.host + ':' + proxy.port, keyPrefix, autoShutdown: false });
		try {
			const store = createDistributedSession(reader, options);
			await store.set('raw', data);
			const token = await store.create({ id: 'bob' });
			const ready = once(reader.redis, 'ready');
			proxy.loseRepliesTo('sess:raw');
			await expect(store.get('raw')).rejects.toMatchObject({ code: 'CONNECTION_FAILED' });
			expect(proxy.lost).toBeGreaterThan(0);
			await ready;
			expect(await load(store, token)).toEqual({ id: 'bob' });
		} finally {
			await reader.quit();
			await proxy.down();
		}
	});

	it('does not refresh a replacement on a new socket after losing the reply', async () => {
		const admin = createBackendClient({ keyPrefix });
		const store = createDistributedSession(client, options);
		const key = client.key('sess:raw');
		try {
			await store.set('raw', data);
			const id = await redis.client('id');
			await admin.redis.client('pause', 5000, 'write');
			const read = expect(store.get('raw')).rejects.toMatchObject({ code: 'CONNECTION_FAILED' });
			await expect.poll(async () => /blocked_clients:1/.test(await admin.redis.info('clients'))).toBe(true);
			const ready = once(redis, 'ready');
			expect(await admin.redis.client('kill', 'id', id)).toBe(1);
			await admin.redis.client('unpause');
			await ready;
			expect(await redis.client('id')).not.toBe(id);
			await admin.redis.set(key, '{"id":"bob"}', 'PX', ttl / 2);
			await read;
			expect(await redis.pttl(key)).toBeLessThanOrEqual(ttl / 2);
			expect(await store.get('raw')).toEqual({ id: 'bob' });
			expect(await redis.pttl(key)).toBeGreaterThan(ttl / 2);
		} finally {
			await admin.redis.client('unpause');
			await admin.quit();
		}
	});
}
