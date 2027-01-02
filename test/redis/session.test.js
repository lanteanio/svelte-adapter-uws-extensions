import { once } from 'node:events';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { upgradeResponse } from 'svelte-adapter-uws/upgrade-response';
import { describe, it, expect, beforeEach, vi } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createDistributedSession } from '../../src/redis/session.js';
import { createMetrics } from '../../src/prometheus/index.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { setOperationalEventSink } from '../../src/shared/diagnostic.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';
import { installFakeRuntimeClock, releaseRuntimeClock } from '../helpers/runtime-clock.js';

describe('redis distributed session', () => {
	let client;

	beforeEach(() => {
		client = mockRedisClient('app:');
	});

	describe('construction', () => {
		it('requires a redis client', () => {
			expect(() => createDistributedSession(null)).toThrow(/client/);
			expect(() => createDistributedSession({})).toThrow(/client/);
		});

		it('rejects invalid ttlMs', () => {
			expect(() => createDistributedSession(client, { ttlMs: 0 })).toThrow(/ttlMs/);
			expect(() => createDistributedSession(client, { ttlMs: -1 })).toThrow(/ttlMs/);
			expect(() => createDistributedSession(client, { ttlMs: 'soon' })).toThrow(/ttlMs/);
		});

		it('returns the public API shape', () => {
			const s = createDistributedSession(client);
			expect(typeof s.get).toBe('function');
			expect(typeof s.set).toBe('function');
			expect(typeof s.touch).toBe('function');
			expect(typeof s.delete).toBe('function');
			expect(typeof s.clear).toBe('function');
		});
	});

	describe('set / get round trip', () => {
		it('stores and retrieves session data', async () => {
			const s = createDistributedSession(client);
			await s.set('token-abc', { userId: 42, role: 'admin' });
			expect(await s.get('token-abc')).toEqual({ userId: 42, role: 'admin' });
		});

		it('round-trips arrays, nested objects, and primitives', async () => {
			const s = createDistributedSession(client);
			const data = {
				userId: 42,
				roles: ['admin', 'editor'],
				preferences: { theme: 'dark', timezone: 'Europe/Berlin' },
				active: true,
				balance: 100.5
			};
			await s.set('token', data);
			expect(await s.get('token')).toEqual(data);
		});

		it('returns null for a missing token', async () => {
			const s = createDistributedSession(client);
			expect(await s.get('absent')).toBe(null);
		});

		it('returns null for a corrupt (non-JSON) entry', async () => {
			const s = createDistributedSession(client);
			// Plant a malformed value directly.
			await client.redis.set(client.key('sess:corrupt'), 'not-json');
			expect(await s.get('corrupt')).toBe(null);
		});

		it('uses the configured keyPrefix', async () => {
			const s = createDistributedSession(client, { keyPrefix: 'auth:' });
			await s.set('token', { hello: 'world' });
			expect(await client.redis.get(client.key('auth:token'))).toContain('"hello":"world"');
			expect(await client.redis.get(client.key('sess:token'))).toBe(null);
		});

		it('replaces existing data on set (does not merge)', async () => {
			const s = createDistributedSession(client);
			await s.set('token', { userId: 1, name: 'old' });
			await s.set('token', { userId: 2 });
			expect(await s.get('token')).toEqual({ userId: 2 });
		});
	});

	describe('TTL behavior', () => {
		it('writes via SET PX so the TTL is included in the same round-trip', async () => {
			let setCall = null;
			const realSet = client.redis.set.bind(client.redis);
			client.redis.set = async (...args) => {
				setCall = args;
				return realSet(...args);
			};
			const s = createDistributedSession(client, { ttlMs: 60000 });
			await s.set('token', { hi: true });
			expect(setCall[0]).toBe(client.key('sess:token'));
			expect(setCall.slice(2)).toContain('PX');
			expect(setCall[setCall.indexOf('PX') + 1]).toBe(60000);
		});

		it('refreshes the TTL on get when refreshOnGet is true (default)', async () => {
			const s = createDistributedSession(client, { ttlMs: 60000 });
			const key = client.key('sess:token');
			await s.set('token', { x: 1 });
			await client.redis.pexpire(key, 1000);
			expect(await s.get('token')).toEqual({ x: 1 });
			expect(await client.redis.pttl(key)).toBeGreaterThan(50000);
		});

		it('does not refresh on get when refreshOnGet is false', async () => {
			let pexpireCalls = 0;
			const realPex = client.redis.pexpire.bind(client.redis);
			client.redis.pexpire = async (...args) => { pexpireCalls++; return realPex(...args); };

			const s = createDistributedSession(client, { ttlMs: 60000, refreshOnGet: false });
			await s.set('token', { x: 1 });
			pexpireCalls = 0;
			await s.get('token');
			expect(pexpireCalls).toBe(0);
		});

		it('does not call pexpire on a get miss', async () => {
			let pexpireCalls = 0;
			const realPex = client.redis.pexpire.bind(client.redis);
			client.redis.pexpire = async (...args) => { pexpireCalls++; return realPex(...args); };

			const s = createDistributedSession(client);
			await s.get('absent');
			expect(pexpireCalls).toBe(0);
		});
	});

	describe.each(['get', 'withHooks'])('%s sliding refresh', kind => {
		const data = { userId: 'owner' };

		async function setup(options = {}) {
			const store = createDistributedSession(client, { identify: ctx => ctx.token, ...options });
			if (kind === 'get') {
				await store.set('tok', data);
				return () => store.get('tok');
			}
			const token = await store.create(data);
			const { upgrade } = store.withHooks();
			return async () => {
				const result = await upgrade({ token });
				return result === false ? false : store.of({ getUserData: () => result });
			};
		}

		const refusal = text => Object.assign(new Error(text), { name: 'ReplyError' });
		const refusingGetex = text => vi.spyOn(client.redis, 'getex').mockRejectedValue(refusal(text));

		it('reads and extends with one command', async () => {
			const read = await setup();
			const sent = [];
			for (const name of ['get', 'getex', 'pexpire', 'set', 'multi']) {
				const run = client.redis[name].bind(client.redis);
				client.redis[name] = (...args) => { sent.push([name, ...args.slice(1)]); return run(...args); };
			}
			expect(await read()).toEqual(data);
			// The mock reads through its own get.
			expect(sent).toEqual([['getex', 'PX', 86400000], ['get']]);
		});

		it.each([
			'READONLY You can\'t write against a read only replica.',
			'MISCONF Redis is configured to save RDB snapshots, but it\'s currently unable to persist to disk.',
			'NOREPLICAS Not enough good replicas to write.',
			'NOPERM User reader has no permissions to run the \'getex\' command',
			'ERR unknown command \'getex\', with args beginning with: '
		])('reads with GET where GETEX is refused, and asks again after a minute: %s', async text => {
			vi.useFakeTimers();
			installFakeRuntimeClock();
			try {
				const read = await setup({ ttl: 3_600_000 });
				const getex = refusingGetex(text);
				for (let i = 0; i < 3; i++) expect(await read()).toEqual(data);
				expect(getex).toHaveBeenCalledTimes(1);
				vi.advanceTimersByTime(60_000);
				getex.mockRestore();
				const get = vi.spyOn(client.redis, 'get'), back = vi.spyOn(client.redis, 'getex');
				expect(await read()).toEqual(data);
				expect([get.mock.calls.length, back.mock.calls.length]).toEqual([1, 1]);
			} finally {
				releaseRuntimeClock();
				vi.useRealTimers();
			}
		});

		it('reads without extending while Redis holds back writes', async () => {
			const breaker = { guard: () => () => {}, success: vi.fn(), failure: vi.fn() };
			const read = await setup({ breaker });
			breaker.success.mockClear();
			const pexpire = vi.spyOn(client.redis, 'pexpire');
			vi.spyOn(client.redis, 'getex').mockRejectedValueOnce(Object.assign(new Error('redis: command timed out'), { code: 'OPERATION_TIMEOUT' }));
			expect(await read()).toEqual(data);
			expect(pexpire).not.toHaveBeenCalled();
			expect([breaker.failure.mock.calls.length, breaker.success.mock.calls.length]).toEqual([1, 1]);
		});

		it('sends GET first, sends PEXPIRE before the reply and waits for both', async () => {
			const read = await setup();
			refusingGetex('NOPERM');
			await read();
			const reply = Promise.withResolvers();
			const expiry = Promise.withResolvers();
			const get = client.redis.get.bind(client.redis);
			const calls = [];
			client.redis.get = async key => {
				calls.push('get');
				await reply.promise;
				return get(key);
			};
			client.redis.pexpire = () => { calls.push('pexpire'); return expiry.promise; };
			let done = false;
			const result = read().finally(() => { done = true; });
			const sent = calls.slice();
			reply.resolve();
			await new Promise(resolve => setImmediate(resolve));
			const waiting = !done;
			expiry.resolve(1);
			expect(await result).toEqual(data);
			expect(sent).toEqual(['get', 'pexpire']);
			expect(waiting).toBe(true);
			expect(calls).toEqual(sent);
		});

		it.each(['READONLY', 'MISCONF'])('handles an early %s while GET is pending', async code => {
			const read = await setup();
			refusingGetex(code);
			const get = client.redis.get.bind(client.redis);
			client.redis.get = async key => {
				await new Promise(resolve => setImmediate(resolve));
				return get(key);
			};
			client.redis.pexpire = () => Promise.reject(new Error(code));
			expect(await read()).toEqual(data);
			client.redis.pexpire = () => { throw new Error(code); };
			expect(await read()).toEqual(data);
		});

		it('gives the single half-open probe to GET, whatever becomes of PEXPIRE', async () => {
			vi.useFakeTimers();
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 100 });
			try {
				const read = await setup({ breaker });
				breaker.failure();
				vi.advanceTimersByTime(100);
				expect(breaker.state).toBe('probing');
				refusingGetex('READONLY');
				client.redis.pexpire = () => Promise.reject(new Error('READONLY'));
				expect(await read()).toEqual(data);
				expect(breaker.state).toBe('healthy');
			} finally {
				breaker.destroy();
				vi.useRealTimers();
			}
		});

		it('reports a refused PEXPIRE after a good read, and an outage once per read', async () => {
			const breaker = { guard: () => () => {}, success: vi.fn(), failure: vi.fn() };
			const read = await setup({ breaker });
			breaker.success.mockClear();
			refusingGetex('READONLY');
			client.redis.pexpire = () => Promise.reject(new Error('READONLY'));
			expect(await read()).toEqual(data);
			expect(breaker.success).toHaveBeenCalledTimes(1);
			expect(breaker.failure).toHaveBeenCalledTimes(1);

			breaker.success.mockClear();
			breaker.failure.mockClear();
			client.redis.get = () => Promise.reject(new Error('gone'));
			await read().catch(() => {});
			// GET fails while PEXPIRE is still on its way: no unhandled rejection.
			client.redis.pexpire = () => new Promise(resolve => setImmediate(resolve, 1));
			await read().catch(() => {});
			await new Promise(resolve => setImmediate(resolve));
			expect(breaker.failure).toHaveBeenCalledTimes(2);
			expect(breaker.success).not.toHaveBeenCalled();
		});
	});

	describe('touch', () => {
		it('returns true when the session is present', async () => {
			const s = createDistributedSession(client);
			await s.set('token', { x: 1 });
			expect(await s.touch('token')).toBe(true);
		});

		it('returns false when the session is missing', async () => {
			const s = createDistributedSession(client);
			expect(await s.touch('absent')).toBe(false);
		});

		it('does not read or modify the session data', async () => {
			const s = createDistributedSession(client);
			await s.set('token', { x: 1 });
			await s.touch('token');
			expect(await s.get('token')).toEqual({ x: 1 });
		});
	});

	describe('delete', () => {
		it('returns true when the session existed', async () => {
			const s = createDistributedSession(client);
			await s.set('token', { x: 1 });
			expect(await s.delete('token')).toBe(true);
			expect(await s.get('token')).toBe(null);
		});

		it('returns false when the session did not exist', async () => {
			const s = createDistributedSession(client);
			expect(await s.delete('absent')).toBe(false);
		});
	});

	describe('clear', () => {
		it('removes every session under the keyPrefix', async () => {
			const s = createDistributedSession(client);
			await s.set('a', { x: 1 });
			await s.set('b', { x: 2 });
			await s.set('c', { x: 3 });
			await s.clear();
			expect(await s.get('a')).toBe(null);
			expect(await s.get('b')).toBe(null);
			expect(await s.get('c')).toBe(null);
		});

		it('does not touch keys outside the prefix', async () => {
			const s = createDistributedSession(client, { keyPrefix: 'sess:' });
			await s.set('a', { x: 1 });
			await client.redis.set(client.key('cache:other'), 'preserved');

			await s.clear();
			expect(await client.redis.get(client.key('cache:other'))).toBe('preserved');
		});

		it('is a no-op when the store is empty', async () => {
			const s = createDistributedSession(client);
			await expect(s.clear()).resolves.toBeUndefined();
		});
	});

	describe('validation', () => {
		it('rejects empty / non-string tokens', async () => {
			const s = createDistributedSession(client);
			await expect(s.get('')).rejects.toThrow(/token/);
			await expect(s.set('', {})).rejects.toThrow(/token/);
			await expect(s.touch(null)).rejects.toThrow(/token/);
			await expect(s.delete(undefined)).rejects.toThrow(/token/);
		});
	});

	describe('metrics', () => {
		it('counts session_get_total{result="hit|miss"}', async () => {
			const metrics = createMetrics();
			const s = createDistributedSession(client, { metrics });
			await s.set('token', { x: 1 });
			await s.get('token');
			await s.get('token');
			await s.get('absent');

			const out = await metrics.serialize();
			expect(out).toMatch(/session_get_total\{result="hit"\}\s+2/);
			expect(out).toMatch(/session_get_total\{result="miss"\}\s+1/);
		});

		it('counts session_set_total per set call', async () => {
			const metrics = createMetrics();
			const s = createDistributedSession(client, { metrics });
			await s.set('a', { x: 1 });
			await s.set('b', { x: 2 });
			await s.set('a', { x: 3 });

			const out = await metrics.serialize();
			expect(out).toMatch(/session_set_total\s+3/);
		});

		it('counts session_delete_total{result="present|absent"}', async () => {
			const metrics = createMetrics();
			const s = createDistributedSession(client, { metrics });
			await s.set('token', { x: 1 });
			await s.delete('token');
			await s.delete('token');

			const out = await metrics.serialize();
			expect(out).toMatch(/session_delete_total\{result="present"\}\s+1/);
			expect(out).toMatch(/session_delete_total\{result="absent"\}\s+1/);
		});

		it('counts session_touch_total{result="present|absent"}', async () => {
			const metrics = createMetrics();
			const s = createDistributedSession(client, { metrics });
			await s.set('token', { x: 1 });
			await s.touch('token');
			await s.touch('absent');

			const out = await metrics.serialize();
			expect(out).toMatch(/session_touch_total\{result="present"\}\s+1/);
			expect(out).toMatch(/session_touch_total\{result="absent"\}\s+1/);
		});
	});

	describe('breaker integration', () => {
		it('marks failures on Redis errors and trips the breaker', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 2 });
			const s = createDistributedSession(client, { breaker });

			const realSet = client.redis.set.bind(client.redis);
			client.redis.set = async () => { throw new Error('redis down'); };
			await expect(s.set('token', {})).rejects.toThrow(/redis down/);
			await expect(s.set('token', {})).rejects.toThrow(/redis down/);
			expect(breaker.state).toBe('broken');

			client.redis.set = realSet;
		});

		it('marks success on round-trip set then get', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 2 });
			const s = createDistributedSession(client, { breaker });
			await s.set('token', { x: 1 });
			await s.get('token');
			expect(breaker.state).toBe('healthy');
		});
	});

	describe('lifecycle (create / withHooks / of)', () => {
		const idOpts = { identify: (ctx) => ctx.cookies.sid };
		function ctxWith(token) {
			return { cookies: token == null ? {} : { sid: token }, headers: {}, url: '/ws' };
		}
		function wsWith(userData) {
			return { getUserData: () => userData };
		}

		it('exposes create / withHooks / of', () => {
			const s = createDistributedSession(client, idOpts);
			expect(typeof s.create).toBe('function');
			expect(typeof s.withHooks).toBe('function');
			expect(typeof s.of).toBe('function');
		});

		it('rejects invalid lifecycle options', () => {
			expect(() => createDistributedSession(client, { identify: 'nope' })).toThrow(/identify/);
			expect(() => createDistributedSession(client, { maxAgeMs: 0 })).toThrow(/maxAgeMs/);
			expect(() => createDistributedSession(client, { onLoadError: 'maybe' })).toThrow(/onLoadError/);
		});

		it('create() mints a distinct 256-bit hex token and round-trips via the lifecycle', async () => {
			const s = createDistributedSession(client, idOpts);
			const t1 = await s.create({ userId: 1 });
			const t2 = await s.create({ userId: 2 });
			expect(t1).toMatch(/^[0-9a-f]{64}$/);
			expect(t1).not.toBe(t2);

			const { upgrade } = s.withHooks();
			const ud = await upgrade(ctxWith(t1));
			expect(s.of(wsWith(ud))).toEqual({ userId: 1 });
		});

		it('withHooks composes: app upgrade runs first, session attaches, of(ws) reads it, app close runs', async () => {
			const s = createDistributedSession(client, idOpts);
			const token = await s.create({ userId: 7 });
			let closed = false;
			const { upgrade, close } = s.withHooks({
				upgrade: () => ({ role: 'admin' }),
				close: () => { closed = true; }
			});
			const ud = await upgrade(ctxWith(token));
			expect(ud.role).toBe('admin');            // app userData preserved
			const ws = wsWith(ud);
			expect(s.of(ws)).toEqual({ userId: 7 });   // session attached alongside
			await close(ws, {});
			expect(closed).toBe(true);                 // app close still ran
		});

		it('a false from the app upgrade rejects and skips the session load entirely', async () => {
			const s = createDistributedSession(client, idOpts);
			const token = await s.create({ userId: 1 });
			let getCalls = 0;
			const realGet = client.redis.get.bind(client.redis);
			client.redis.get = async (k) => { getCalls++; return realGet(k); };
			const { upgrade } = s.withHooks({ upgrade: () => false });
			const result = await upgrade(ctxWith(token));
			expect(result).toBe(false);
			expect(getCalls).toBe(0);                  // never even read the session
			client.redis.get = realGet;
		});

		it.each([
			['null', () => null], ['undefined', () => undefined], ['nothing', () => {}], ['0', () => 0], ['NaN', () => NaN], ['an empty string', () => ''],
			['a promise of null', async () => null], ['null inside upgradeResponse()', () => upgradeResponse(null, { 'x-session-view': 'none' })]
		])('%s from the app upgrade rejects like false and skips the session load', async (_name, appUpgrade) => {
			const s = createDistributedSession(client, idOpts);
			const token = await s.create({ userId: 1 });
			let getCalls = 0;
			const realGet = client.redis.get.bind(client.redis);
			client.redis.get = async (k) => { getCalls++; return realGet(k); };
			const { upgrade } = s.withHooks({ upgrade: appUpgrade });
			expect(await upgrade(ctxWith(token))).toBe(false);
			expect(getCalls).toBe(0);
			client.redis.get = realGet;
		});

		it('names an empty answer of the app upgrade once a minute and stays quiet for false', async () => {
			const records = [];
			const restore = setOperationalEventSink(record => records.push(record));
			let now = 0;
			setRuntimeEnv({ clock: { monotonic: () => now } });
			try {
				let answer = false;
				const { upgrade } = createDistributedSession(client, idOpts).withHooks({ upgrade: () => answer });
				await upgrade(ctxWith('t'));
				expect(records).toEqual([]);
				for (answer of [undefined, null, 0]) await upgrade(ctxWith('t'));
				expect(records).toHaveLength(1);
				expect(records[0]).toMatchObject({ event: 'redis.session.upgrade-answer.empty', severity: 'error' });
				expect(records[0].message).toContain('It returned undefined');
				expect(records[0].message).toContain('{} for a visitor without user data');
				now = 60_000;
				await upgrade(ctxWith('t'));
				expect(records).toHaveLength(2);
				expect(records[1].message).toContain('It returned the number 0');
			} finally {
				resetRuntimeEnv();
				restore();
			}
		});

		it.each([['true', true], ['a number', 1], ['text', 'text']])('%s from the app upgrade reaches the adapter as it is', async (_name, answer) => {
			const s = createDistributedSession(client, idOpts);
			const token = await s.create({ userId: 1 });
			const { upgrade } = s.withHooks({ upgrade: () => answer });
			expect(await upgrade(ctxWith(token))).toBe(answer);
		});

		it('persists mutations on close; a later connection sees them', async () => {
			const s = createDistributedSession(client, idOpts);
			const token = await s.create({ count: 0 });
			const { upgrade, close } = s.withHooks();

			const ud1 = await upgrade(ctxWith(token));
			s.of(wsWith(ud1)).count = 5;   // mutate the live session
			await close(wsWith(ud1), {});  // flush on disconnect

			const ud2 = await upgrade(ctxWith(token));
			expect(s.of(wsWith(ud2))).toEqual({ count: 5 });
		});

		it('a close after delete(token) does not recreate the session', async () => {
			const s = createDistributedSession(client, idOpts);
			const token = await s.create({ count: 0 });
			const { upgrade, close } = s.withHooks();
			const ud = await upgrade(ctxWith(token));
			s.of(wsWith(ud)).count = 5;
			await s.delete(token);
			await close(wsWith(ud), {});
			expect(await s.get(token)).toBe(null);
			expect(client._store.has(client.key('sess:' + token))).toBe(false);
		});

		it.each([false, true])('removes the index field again when the record vanishes during the close write (mutated: %s)', async (mutated) => {
			const s = createDistributedSession(client, { ...idOpts, forgetUserId: (data) => data?.userId });
			const token = await s.create({ userId: 'u-race', count: 0 });
			const { upgrade, close } = s.withHooks();
			const ud = await upgrade(ctxWith(token));
			if (mutated) s.of(wsWith(ud)).count = 1;
			await s.purgeUser(null, 'u-race');
			const key = client.key('sess:' + token);
			const realGet = client.redis.get.bind(client.redis);
			// The record is present at the close read and erased before the write/slide.
			await client.redis.set(key, '{"d":{"userId":"u-race","count":0},"c":1}');
			let dropped = false;
			client.redis.get = async (k) => {
				const v = await realGet(k);
				if (k === key && !dropped) { dropped = true; await client.redis.del(k); }
				return v;
			};
			try { await close(wsWith(ud), {}); } finally { client.redis.get = realGet; }
			expect(client._store.has(key)).toBe(false);
			expect(await client.redis.hkeys(client.key('sess:byuser:u-race'))).toEqual([]);
		});

		it('still persists an existing session on close with an owner index', async () => {
			const s = createDistributedSession(client, { ...idOpts, forgetUserId: (data) => data?.userId });
			const token = await s.create({ userId: 'u-live', count: 0 });
			const { upgrade, close } = s.withHooks();
			const ud = await upgrade(ctxWith(token));
			s.of(wsWith(ud)).count = 3;
			await close(wsWith(ud), {});
			expect(await s.purgeUser(null, 'u-live')).toBe(1);
		});

		it('merges disjoint top-level edits and deletions across two closing tabs in either order and concurrently', async () => {
			for (const order of ['ab', 'ba', 'parallel']) {
				const s = createDistributedSession(client, idOpts);
				const token = await s.create({ userId: 'u1', cart: ['pen'], theme: 'light', temp: 'drop-me', keep: 1 });
				const { upgrade, close } = s.withHooks();
				const wsA = wsWith(await upgrade(ctxWith(token)));
				const wsB = wsWith(await upgrade(ctxWith(token)));

				s.of(wsA).cart.push('book');
				delete s.of(wsA).temp;
				s.of(wsB).theme = 'dark';

				if (order === 'ab') {
					await close(wsA, {});
					await close(wsB, {});
				} else if (order === 'ba') {
					await close(wsB, {});
					await close(wsA, {});
				} else {
					await Promise.all([close(wsA, {}), close(wsB, {})]);
				}

				const wsC = wsWith(await upgrade(ctxWith(token)));
				expect(s.of(wsC)).toEqual({ userId: 'u1', cart: ['pen', 'book'], theme: 'dark', keep: 1 });
			}
		});

		it.each([
			['a plain store', {}],
			['forgetUserId', { forgetUserId: data => data.userId }],
			['forgetIdentity', { forgetIdentity: data => ({ tenantId: null, userId: data.userId }) }]
		])('keeps what every tab changed when 200 close at once, in a few writes (%s)', async (_, extractor) => {
			const s = createDistributedSession(client, { ...idOpts, ...extractor });
			const token = await s.create({ userId: 'u1' });
			const { upgrade, close } = s.withHooks();
			const tabs = [];
			for (let i = 0; i < 200; i++) tabs.push(wsWith(await upgrade(ctxWith(token))));
			tabs.forEach((ws, i) => { s.of(ws)['k' + i] = i; });
			// One tab whose data names no valid owner loses only its own change.
			if ('forgetUserId' in extractor) s.of(tabs[7]).userId = true;
			const evals = vi.spyOn(client.redis, 'eval');
			await Promise.all(tabs.map(ws => close(ws, {})));
			expect(evals.mock.calls.filter(([script]) => script.includes('SESSION_SWAP_RECORD')).length).toBeLessThan(5);
			evals.mockRestore();
			const kept = s.of(wsWith(await upgrade(ctxWith(token))));
			const lost = 'forgetUserId' in extractor ? 1 : 0;
			expect(kept.userId).toBe('u1');
			expect(Object.keys(kept)).toHaveLength(201 - lost);
		});

		it('does not extend a key that is no session when the store has no prefix', async () => {
			const s = createDistributedSession(client, { ...idOpts, keyPrefix: '' });
			await s.create({});
			await client.redis.set(client.key('counter'), '5');
			expect(await s.withHooks().upgrade(ctxWith('counter'))).toEqual({});
			expect(await client.redis.pttl(client.key('counter'))).toBe(-1);
		});

		it.each([
			['lands', { a: 1, b: 2 }, 2],
			['fails', { b: 2 }, 2]
		])('writes once more for a tab that closes while a write is under way that %s', async (outcome, kept, writes) => {
			const s = createDistributedSession(client, idOpts);
			const token = await s.create({});
			const { upgrade, close } = s.withHooks();
			const [a, b] = [wsWith(await upgrade(ctxWith(token))), wsWith(await upgrade(ctxWith(token)))];
			const swap = client.redis.eval.bind(client.redis);
			let second, sent = 0;
			client.redis.eval = async (...args) => {
				if (!String(args[0]).includes('SESSION_SWAP_RECORD')) return swap(...args);
				if (++sent === 1) {
					second = close(b, {});
					await new Promise(resolve => setImmediate(resolve));
					if (outcome === 'fails') throw new Error('gone');
				}
				return swap(...args);
			};
			s.of(a).a = 1;
			s.of(b).b = 2;
			await close(a, {});
			await second;
			client.redis.eval = swap;
			expect(sent).toBe(writes);
			expect(s.of(wsWith(await upgrade(ctxWith(token))))).toEqual(kept);
		});

		it('sends the changes of every tab at once when the client quits right after the sockets end', async () => {
			const s = createDistributedSession(client, idOpts);
			const token = await s.create({});
			const { upgrade, close } = s.withHooks();
			const open = async () => wsWith(await upgrade(ctxWith(token)));
			const early = await open();
			const tabs = [await open()];
			s.of(early).early = true;
			await close(early, {});
			tabs.push(await open(), await open());
			tabs.forEach((ws, i) => { s.of(ws)['k' + i] = i; s.of(ws).last = i; });

			// Whatever would need a reply first comes after QUIT.
			const get = client.redis.get;
			client.redis.get = () => Promise.reject(new Error('Connection is closed.'));
			await Promise.all(tabs.map(ws => close(ws, {})));
			client.redis.get = get;
			expect(s.of(await open())).toEqual({ early: true, k0: 0, k1: 1, k2: 2, last: 2 });
		});

		it.each([
			['a plain store', {}],
			['forgetUserId', { forgetUserId: data => data.userId }]
		])('keeps the data of a session that a forgetIdentity store adopted while the tab was open (%s)', async (_, extractor) => {
			const before = createDistributedSession(client, { ...idOpts, ...extractor });
			const after = createDistributedSession(client, { ...idOpts, forgetIdentity: data => ({ tenantId: data.tenant, userId: data.userId }) });
			const token = await before.create({ tenant: 't1', userId: 'alice', cart: [1] });
			const old = wsWith(await before.withHooks().upgrade(ctxWith(token)));
			await after.withHooks().upgrade(ctxWith(token));
			before.of(old).theme = 'dark';
			await before.withHooks().close(old, {});
			const next = await after.withHooks().upgrade(ctxWith(token));
			expect(after.of(wsWith(next))).toEqual({ tenant: 't1', userId: 'alice', cart: [1], theme: 'dark' });
		});

		it.each([
			['no creation time', { d: { x: 1 } }],
			['another field', { d: { x: 1 }, c: 5, v: 2 }]
		])('keeps a loaded record with %s in its layout on close', async (_, record) => {
			const s = createDistributedSession(client, idOpts);
			await client.redis.set(client.key('sess:shape'), JSON.stringify(record), 'PX', 60_000);
			const { upgrade, close } = s.withHooks();
			const ws = wsWith(await upgrade(ctxWith('shape')));
			s.of(ws).y = 2;
			await close(ws, {});
			expect(JSON.parse(await client.redis.get(client.key('sess:shape')))).toEqual({ d: { x: 1, y: 2 }, c: record.c ?? 0 });
		});

		it('does not write data when an untouched tab closes last and still refreshes TTL', async () => {
			const s = createDistributedSession(client, { ...idOpts, ttlMs: 30_000 });
			const token = await s.create({ userId: 'u1', cart: [] });
			const { upgrade, close } = s.withHooks();
			const wsA = wsWith(await upgrade(ctxWith(token)));
			const wsB = wsWith(await upgrade(ctxWith(token)));

			s.of(wsA).cart = ['hat'];
			await close(wsA, {});

			const key = client.key('sess:' + token);
			await client.redis.pexpire(key, 5_000);
			const evalSpy = vi.spyOn(client.redis, 'eval');
			const setSpy = vi.spyOn(client.redis, 'set');
			await close(wsB, {});
			// No record write on unchanged close (only PEXPIRE; set may only be called for coverage key, never sess key).
			expect(evalSpy).not.toHaveBeenCalled();
			expect(setSpy.mock.calls.filter(([k]) => k === key)).toEqual([]);
			evalSpy.mockRestore();
			setSpy.mockRestore();

			expect(await client.redis.pttl(key)).toBeGreaterThan(5_000);
			const wsC = wsWith(await upgrade(ctxWith(token)));
			expect(s.of(wsC)).toEqual({ userId: 'u1', cart: ['hat'] });
		});

		it('derives forgetIdentity and forgetUserId owner index from merged data on close', async () => {
			for (const mode of ['forgetUserId', 'forgetIdentity']) {
				const isolated = mockRedisClient(`app-${mode}:`);
				const opts = mode === 'forgetIdentity'
					? { ...idOpts, forgetIdentity: (d) => d?.userId ? { tenantId: d.tenantId ?? null, userId: d.userId } : null }
					: { ...idOpts, forgetUserId: (d) => d?.userId };
				const s = createDistributedSession(isolated, opts);
				const token = await s.create({ tenantId: 't1', userId: 'u1', theme: 'light' });
				const { upgrade, close } = s.withHooks();
				const wsA = wsWith(await upgrade(ctxWith(token)));
				const wsB = wsWith(await upgrade(ctxWith(token)));
				const wsC = wsWith(await upgrade(ctxWith(token)));

				// Tab A re-assigns ownership to u2 and closes first.
				s.of(wsA).userId = 'u2';
				await close(wsA, {});
				// Tab B modifies only theme (its local copy still has userId u1) and closes second.
				s.of(wsB).theme = 'dark';
				await close(wsB, {});
				// Tab C changed nothing (its local copy still has userId u1) and closes last.
				await close(wsC, {});

				const wsCheck = wsWith(await upgrade(ctxWith(token)));
				expect(s.of(wsCheck)).toEqual({ tenantId: 't1', userId: 'u2', theme: 'dark' });
				// u1 must NOT own the session; u2 MUST own it.
				expect(await s.purgeUser(mode === 'forgetIdentity' ? 't1' : null, 'u1')).toBe(0);
				expect(await s.purgeUser(mode === 'forgetIdentity' ? 't1' : null, 'u2')).toBe(1);
				expect(await upgrade(ctxWith(token))).toEqual({});
			}
		});

		it('uses one Redis GET at upgrade and zero Redis calls in of(ws), keeping maxAgeMs stamp and bypassing open breaker', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60_000 });
			const s = createDistributedSession(client, { ...idOpts, breaker, maxAgeMs: 60_000, refreshOnGet: false });
			const token = await s.create({ count: 0 });
			const { upgrade, close } = s.withHooks();

			const getSpy = vi.spyOn(client.redis, 'get');
			const ud = await upgrade(ctxWith(token));
			expect(getSpy).toHaveBeenCalledTimes(1);
			const ws = wsWith(ud);
			const beforeRaw = JSON.parse(await client.redis.get(client.key('sess:' + token)));
			getSpy.mockClear();

			expect(s.of(ws)).toEqual({ count: 0 });
			expect(getSpy).not.toHaveBeenCalled();

			// Trip breaker; both unchanged and changed closes must still run without touching breaker.
			breaker.failure(new Error('down'));
			expect(breaker.state).toBe('broken');
			const verdicts = ['guard', 'success', 'failure'].map((m) => vi.spyOn(breaker, m));
			await close(ws, {});
			s.of(ws).count = 1;
			await close(ws, {});
			for (const spy of verdicts) expect(spy).not.toHaveBeenCalled();

			const afterRaw = JSON.parse(await client.redis.get(client.key('sess:' + token)));
			expect(afterRaw.d).toEqual({ count: 1 });
			expect(afterRaw.c).toBe(beforeRaw.c);
			breaker.destroy();
		});

		it('writes non-object session data only when changed and lets the later close win on same-key conflicts', async () => {
			const s = createDistributedSession(client, idOpts);
			const arrToken = await s.create([1, 2]);
			const { upgrade, close } = s.withHooks();
			const a1 = wsWith(await upgrade(ctxWith(arrToken)));
			const a2 = wsWith(await upgrade(ctxWith(arrToken)));
			s.of(a1).push(3);
			await close(a1, {});
			await close(a2, {}); // unchanged array does not revert [1, 2, 3]
			expect(s.of(wsWith(await upgrade(ctxWith(arrToken))))).toEqual([1, 2, 3]);

			const conflictToken = await s.create({ theme: 'light', keep: true });
			const c1 = wsWith(await upgrade(ctxWith(conflictToken)));
			const c2 = wsWith(await upgrade(ctxWith(conflictToken)));
			s.of(c1).theme = 'dark';
			s.of(c2).theme = 'solarized';
			await close(c1, {});
			await close(c2, {});
			expect(s.of(wsWith(await upgrade(ctxWith(conflictToken))))).toEqual({ theme: 'solarized', keep: true });
		});

		it.each([
			['forgetUserId', data => data.userId, 'hexists'],
			['forgetIdentity', data => ({ tenantId: 't1', userId: data.userId }), 'multi']
		])('removes the record on close when its %s index cannot be confirmed', async (option, extract, method) => {
			const s = createDistributedSession(client, { ...idOpts, [option]: extract });
			const token = await s.create({ userId: 'u-rb', count: 0 });
			const { upgrade, close } = s.withHooks();
			const ws = wsWith(await upgrade(ctxWith(token)));
			s.of(ws).count = 1;
			const swap = client.redis.eval.bind(client.redis);
			const real = client.redis[method];
			// The index goes away right after the record was replaced.
			client.redis.eval = async (script, ...args) => {
				const reply = await swap(script, ...args);
				if (script.includes('SESSION_SWAP_RECORD')) client.redis[method] = () => { throw new Error('index gone'); };
				return reply;
			};
			try { await close(ws, {}); } finally { client.redis.eval = swap; client.redis[method] = real; }
			expect(await client.redis.get(client.key('sess:' + token))).toBeNull();
		});

		it('saves the change of a single connection without reading the record again', async () => {
			const s = createDistributedSession(client, idOpts);
			const token = await s.create({ count: 0 });
			const { upgrade, close } = s.withHooks();
			const ws = wsWith(await upgrade(ctxWith(token)));
			s.of(ws).count = 1;
			const get = vi.spyOn(client.redis, 'get');
			await close(ws, {});
			expect(get).not.toHaveBeenCalled();
			get.mockRestore();
			expect(s.of(wsWith(await upgrade(ctxWith(token))))).toEqual({ count: 1 });
		});

		it('keeps the change of every tab when many close at once', async () => {
			const s = createDistributedSession(client, idOpts);
			const token = await s.create({ keep: 1 });
			const { upgrade, close } = s.withHooks();
			const tabs = [];
			for (let i = 0; i < 40; i++) tabs.push(wsWith(await upgrade(ctxWith(token))));
			tabs.forEach((ws, i) => { s.of(ws)['tab' + i] = i; });
			await Promise.all(tabs.map(ws => close(ws, {})));
			const data = s.of(wsWith(await upgrade(ctxWith(token))));
			expect(Object.keys(data)).toHaveLength(41);
		});

		it('merges a key named __proto__ as data', async () => {
			const s = createDistributedSession(client, idOpts);
			const token = await s.create(JSON.parse('{"__proto__":{"admin":true},"a":1}'));
			const { upgrade, close } = s.withHooks();
			const ws = wsWith(await upgrade(ctxWith(token)));
			s.of(ws).a = 2;
			await close(ws, {});
			const raw = await client.redis.get(client.key('sess:' + token));
			expect(raw).toContain('"d":{"__proto__":{"admin":true},"a":2}');
		});

		it('handles malformed prior owner on close without skipping new-owner confirmation or extending coverage early', async () => {
			const isolated = mockRedisClient('malformed-owner:');
			const s = createDistributedSession(isolated, { ...idOpts, refreshOnGet: false, forgetUserId: (d) => d?.userId });
			const key = isolated.key('sess:tok-bad');
			await isolated.redis.set(key, JSON.stringify({ d: { userId: true, note: 'a' }, c: 100 }), 'PX', 60_000);
			const { upgrade, close } = s.withHooks();
			const wBad = wsWith(await upgrade(ctxWith('tok-bad')));
			// Mutating note while userId stays invalid (true) throws in extractOwner before coverage is extended.
			s.of(wBad).note = 'b';
			await close(wBad, {});
			expect(await isolated.redis.exists(isolated.key('sess:identity:v1:legacy-active'))).toBe(0);

			// Fixing userId to a valid string succeeds and confirms the new owner's index even though prior owner was invalid.
			const wFix = wsWith(await upgrade(ctxWith('tok-bad')));
			s.of(wFix).userId = 'u-fixed';
			await close(wFix, {});
			expect(await isolated.redis.hkeys(isolated.key('sess:byuser:u-fixed'))).toEqual(['tok-bad']);
			expect(await s.purgeUser(null, 'u-fixed')).toBe(1);
		});

		it('LOAD-ONLY: an unknown client token never creates a session (anti-fixation)', async () => {
			const s = createDistributedSession(client, idOpts);
			const { upgrade } = s.withHooks();
			const ud = await upgrade(ctxWith('attacker-planted-token'));
			expect(s.of(wsWith(ud))).toBe(null);                       // anonymous
			expect(await s.get('attacker-planted-token')).toBe(null);  // nothing was created
			expect(client._store.has(client.key('sess:attacker-planted-token'))).toBe(false);
		});

		it('no identify configured -> anonymous', async () => {
			const s = createDistributedSession(client);
			const { upgrade } = s.withHooks();
			const ud = await upgrade(ctxWith('whatever'));
			expect(s.of(wsWith(ud))).toBe(null);
		});

		it('no token in the ctx -> anonymous', async () => {
			const s = createDistributedSession(client, idOpts);
			const { upgrade } = s.withHooks();
			const ud = await upgrade(ctxWith(null));
			expect(s.of(wsWith(ud))).toBe(null);
		});

		it('an oversized token is treated as anonymous (DoS guard)', async () => {
			const s = createDistributedSession(client, idOpts);
			const { upgrade } = s.withHooks();
			const ud = await upgrade(ctxWith('x'.repeat(5000)));
			expect(s.of(wsWith(ud))).toBe(null);
		});

		it('maxAgeMs: a session past the absolute cap loads as anonymous and is reaped', async () => {
			const s = createDistributedSession(client, { ...idOpts, maxAgeMs: 1000 });
			const token = await s.create({ userId: 1 });
			// Backdate the stored creation time beyond the cap.
			const key = client.key('sess:' + token);
			const rec = JSON.parse(client._store.get(key));
			rec.c = rec.c - 5000;
			client._store.set(key, JSON.stringify(rec));

			const { upgrade } = s.withHooks();
			const ud = await upgrade(ctxWith(token));
			expect(s.of(wsWith(ud))).toBe(null);          // expired -> anonymous
			expect(client._store.has(key)).toBe(false);    // stale key reaped
		});

		it('maxAgeMs: a record with a non-positive creation stamp loads as anonymous (fail-safe) and is reaped', async () => {
			const s = createDistributedSession(client, { ...idOpts, maxAgeMs: 1000 });
			const token = await s.create({ userId: 1 });
			const key = client.key('sess:' + token);
			const rec = JSON.parse(client._store.get(key));
			rec.c = 0; // corrupt / un-stampable creation time
			client._store.set(key, JSON.stringify(rec));

			const { upgrade } = s.withHooks();
			const ud = await upgrade(ctxWith(token));
			expect(s.of(wsWith(ud))).toBe(null);          // cannot prove fresh -> expired
			expect(client._store.has(key)).toBe(false);    // reaped
		});

		it('without maxAgeMs, a zero creation stamp still loads (no absolute cap to enforce)', async () => {
			const s = createDistributedSession(client, idOpts); // no maxAgeMs
			const token = await s.create({ userId: 1 });
			const key = client.key('sess:' + token);
			const rec = JSON.parse(client._store.get(key));
			rec.c = 0;
			client._store.set(key, JSON.stringify(rec));

			const { upgrade } = s.withHooks();
			const ud = await upgrade(ctxWith(token));
			expect(s.of(wsWith(ud))).toEqual({ userId: 1 });
		});

		it('emits lifecycle metrics (create / loaded / anonymous)', async () => {
			const metrics = createMetrics();
			const s = createDistributedSession(client, { ...idOpts, metrics });
			const token = await s.create({ userId: 1 });
			const { upgrade } = s.withHooks();
			await upgrade(ctxWith(token));        // loaded
			await upgrade(ctxWith('unknown'));    // anonymous (load-only, nothing created)

			const out = metrics.serialize();
			expect(out).toMatch(/session_create_total 1/);
			expect(out).toMatch(/session_lifecycle_total\{result="loaded"\} 1/);
			expect(out).toMatch(/session_lifecycle_total\{result="anonymous"\} 1/);
		});

		it('onLoadError default rejects the upgrade when the store is unreachable (fail-closed)', async () => {
			const s = createDistributedSession(client, idOpts);
			const token = await s.create({ userId: 1 });
			const realGet = client.redis.get.bind(client.redis);
			client.redis.get = async () => { throw new Error('redis down'); };
			const { upgrade } = s.withHooks();
			expect(await upgrade(ctxWith(token))).toBe(false);
			client.redis.get = realGet;
		});

		it('onLoadError: anonymous proceeds with no session when the store is unreachable (fail-open)', async () => {
			const s = createDistributedSession(client, { ...idOpts, onLoadError: 'anonymous' });
			const token = await s.create({ userId: 1 });
			const realGet = client.redis.get.bind(client.redis);
			client.redis.get = async () => { throw new Error('redis down'); };
			const { upgrade } = s.withHooks();
			const ud = await upgrade(ctxWith(token));
			expect(ud).not.toBe(false);
			expect(s.of(wsWith(ud))).toBe(null);
			client.redis.get = realGet;
		});

		it('of(ws) and close tolerate a closed socket (getUserData throws)', async () => {
			const s = createDistributedSession(client, idOpts);
			const { close } = s.withHooks();
			const deadWs = { getUserData: () => { throw new Error('socket closed'); } };
			expect(s.of(deadWs)).toBe(null);
			await expect(close(deadWs, {})).resolves.toBeUndefined();
		});

		it('delete(token) revokes: the next connection is anonymous', async () => {
			const s = createDistributedSession(client, idOpts);
			const token = await s.create({ userId: 1 });
			await s.delete(token);
			const { upgrade } = s.withHooks();
			const ud = await upgrade(ctxWith(token));
			expect(s.of(wsWith(ud))).toBe(null);
		});

		it('preserves an upgradeResponse() wrapper from the app upgrade', async () => {
			const s = createDistributedSession(client, idOpts);
			const token = await s.create({ userId: 1 });
			const wrapper = upgradeResponse({ view: 'account' }, { 'x-session-view': 'account' });
			const { upgrade } = s.withHooks({ upgrade: () => wrapper });
			const out = await upgrade(ctxWith(token));
			expect(out).toBe(wrapper);
			expect(out.headers).toEqual({ 'x-session-view': 'account' });
			expect(out.userData.view).toBe('account');
			expect(s.of(wsWith(out.userData))).toEqual({ userId: 1 });
		});

		it.each([
			['untrusted JSON in application data', () => ({
				...JSON.parse('{"__upgradeResponse":true,"userData":{"view":"nested"},"headers":{"x-session-view":"nested"}}'),
				view: 'account'
			}), undefined],
			['an upgradeResponse wrapper', () => upgradeResponse({ view: 'account' }, { 'x-session-view': 'account' }), 'account']
		])('attaches the session during the adapter handshake with %s', async (_name, upgrade, header) => {
			const s = createDistributedSession(client, idOpts);
			const token = await s.create({ userId: 1 });
			const opened = Promise.withResolvers();
			const server = await createTestServer({ handler: {
				...s.withHooks({ upgrade }),
				open(ws) { opened.resolve({ session: s.of(ws), view: ws.getUserData().view }); }
			} });
			let socket;
			try {
				socket = new WebSocket(server.wsUrl, { headers: { cookie: `sid=${token}` } });
				let headers;
				socket.once('upgrade', (res) => { headers = res.headers; });
				await once(socket, 'open');
				expect(await opened.promise).toEqual({ session: { userId: 1 }, view: 'account' });
				expect(headers['x-session-view']).toBe(header);
			} finally {
				socket?.terminate();
				await server.close();
			}
		});
	});
});
