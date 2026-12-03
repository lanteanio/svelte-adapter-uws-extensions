// createDistributedSession and the options of the adapter's in-memory
// createSession: `ttl` with its unit and meaning, `ttlMs` as the same option
// under this store's earlier name, and `maxEntries`, which a store that keeps
// nothing in the process names as not applied. The comparisons run one
// configuration through both stores on one scripted clock.

import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { createSession } from 'svelte-adapter-uws/plugins/session';
import { setRuntimeEnv as setAdapterRuntimeEnv, resetRuntimeEnv as resetAdapterRuntimeEnv } from 'svelte-adapter-uws/sim';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { createDistributedSession } from '../../src/redis/session.js';

const START = 5_000_000;
const clock = { t: START };
let client;

beforeEach(() => {
	clock.t = START;
	client = mockRedisClient('app:');
	setRuntimeEnv({ clock: { now: () => clock.t, wallEpoch: () => clock.t, monotonic: () => clock.t } });
	setAdapterRuntimeEnv({ clock: { now: () => clock.t } });
});
afterEach(() => {
	resetRuntimeEnv();
	resetAdapterRuntimeEnv();
	vi.restoreAllMocks();
});

/** What a factory answers for an options bag: `'ok'`, or the message it throws. */
function construction(build) {
	try { build(); return 'ok'; }
	catch (error) { return error.message; }
}

describe('createDistributedSession and the adapter session options', () => {
	it('accepts and refuses the ttl and maxEntries values the adapter does', () => {
		vi.spyOn(console, 'warn').mockImplementation(() => {});
		const bags = [
			...[30 * 60 * 1000, 1, 0.5, 1500.5, Number.MAX_VALUE, 0, -1, NaN, Infinity, '1000', true].map((ttl) => ({ ttl })),
			...[10000, 1, 0, -1, 1.5, NaN, Infinity, '5'].map((maxEntries) => ({ ttl: 1000, maxEntries }))
		];
		const expected = {};
		const actual = {};
		for (const bag of bags) {
			const label = JSON.stringify(bag, (key, value) => (typeof value === 'number' && !Number.isFinite(value) ? String(value) : value));
			expected[label] = construction(() => createSession(bag));
			actual[label] = construction(() => createDistributedSession(client, bag));
		}
		expect(actual).toEqual(expected);
		expect(Object.values(expected)).toContain('ok');
		expect(Object.values(expected)).toContain('session: ttl must be a positive finite number');
		expect(Object.values(expected)).toContain('session: maxEntries must be a positive integer');
	});

	/** Scripted steps on either store: a number lets that many ms pass, a pair calls a method on a token. */
	async function run(store, steps) {
		clock.t = START;
		const seen = [];
		for (const step of steps) {
			if (typeof step === 'number') clock.t += step;
			else seen.push(await store[step[0]](...step.slice(1)));
		}
		return seen;
	}

	it.each([
		['a sliding lifetime', { ttl: 1000 }, [
			['set', 'a', { n: 1 }], 999, ['get', 'a'], 999, ['touch', 'a'], 999, ['get', 'a'], 1001, ['get', 'a'], ['touch', 'a'], ['delete', 'a'],
			['set', 'b', { n: 2 }], ['delete', 'b'], ['get', 'b']
		]],
		['a fractional lifetime', { ttl: 1500.5 }, [['set', 'a', 'x'], 1500, ['touch', 'a'], 1500, ['get', 'a'], 1502, ['get', 'a'], ['touch', 'a']]],
		['a lifetime below one millisecond', { ttl: 0.5 }, [['set', 'a', 'x'], ['get', 'a'], 2, ['get', 'a']]]
	])('keeps a session as long as the adapter store does: %s', async (_case, options, steps) => {
		const expected = await run(createSession(options), steps);
		expect(await run(createDistributedSession(client, options), steps)).toEqual(expected);
		expect(expected).toContain(null);
		expect(expected.some((value) => value !== null && value !== false && value !== undefined)).toBe(true);
	});

	it.each([
		[30 * 60 * 1000, 30 * 60 * 1000],
		[1500.5, 1501],
		[0.5, 1]
	])('hands ttl %s to Redis as an expiry of %s ms', async (ttl, expiry) => {
		const sessions = createDistributedSession(client, { ttl });
		await sessions.set('tok', { userId: 1 });
		expect(await client.redis.pttl(client.key('sess:tok'))).toBe(expiry);
	});

	it('holds a ttl past a century to one instead of failing every write', async () => {
		const sessions = createDistributedSession(client, { ttl: Number.MAX_VALUE });
		await sessions.set('tok', { userId: 1 });
		expect(await sessions.get('tok')).toEqual({ userId: 1 });
		expect(await client.redis.pttl(client.key('sess:tok'))).toBe(100 * 365 * 24 * 60 * 60 * 1000);
	});

	it('keeps ttlMs working, with its own rule for a fraction', async () => {
		const sessions = createDistributedSession(client, { ttlMs: 2000 });
		await sessions.set('tok', 1);
		expect(await client.redis.pttl(client.key('sess:tok'))).toBe(2000);
		expect(() => createDistributedSession(client, { ttlMs: 1500.5 })).toThrow('session: ttlMs must be a whole number of milliseconds');
	});

	it('holds a ttlMs past a century to one instead of failing every write', async () => {
		const sessions = createDistributedSession(client, { ttlMs: 1e300 });
		await sessions.set('tok', { userId: 1 });
		expect(await sessions.get('tok')).toEqual({ userId: 1 });
		expect(await client.redis.pttl(client.key('sess:tok'))).toBe(100 * 365 * 24 * 60 * 60 * 1000);
	});

	it('refuses ttl and ttlMs that give different lifetimes, and reads a null one as not set', async () => {
		expect(() => createDistributedSession(client, { ttl: 1000, ttlMs: 2000 }))
			.toThrow('session: ttl and ttlMs are one option under two names and give different lifetimes - set only one of them');
		expect(() => createDistributedSession(client, { ttl: 1500.5, ttlMs: 1500 })).toThrow(/give different lifetimes/);
		expect(() => createDistributedSession(client, { ttl: Number.MAX_VALUE, ttlMs: 1e300 })).toThrow(/give different lifetimes/);
		expect(() => createDistributedSession(client, { ttl: 0, ttlMs: 1000 })).toThrow('session: ttl must be a positive finite number');
		const sessions = createDistributedSession(client, { ttl: 1000, ttlMs: null });
		await sessions.set('tok', 1);
		expect(await client.redis.pttl(client.key('sess:tok'))).toBe(1000);
		const other = createDistributedSession(client, { ttl: null, ttlMs: 3000 });
		await other.set('tok2', 1);
		expect(await client.redis.pttl(client.key('sess:tok2'))).toBe(3000);
	});

	it.each([
		[{ ttl: 1000, ttlMs: 1000 }, 1000],
		[{ ttl: 1500.5, ttlMs: 1501 }, 1501],
		[{ ttl: 1e300, ttlMs: 1e300 }, 100 * 365 * 24 * 60 * 60 * 1000]
	])('accepts ttl and ttlMs together when they give the same lifetime: %o', async (options, expiry) => {
		const sessions = createDistributedSession(client, options);
		await sessions.set('tok', 1);
		expect(await client.redis.pttl(client.key('sess:tok'))).toBe(expiry);
	});

	it('defaults to 24 hours without either', async () => {
		const sessions = createDistributedSession(client);
		await sessions.set('tok', 1);
		expect(await client.redis.pttl(client.key('sess:tok'))).toBe(24 * 60 * 60 * 1000);
	});

	it('names maxEntries as an in-memory option once, and evicts nothing', async () => {
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		// A module instance that has not printed the advisory yet.
		vi.resetModules();
		const fresh = await import('../../src/redis/session.js');
		const sessions = fresh.createDistributedSession(client, { ttl: 60000, maxEntries: 1 });
		fresh.createDistributedSession(client, { ttl: 60000, maxEntries: 2 });
		expect(warn.mock.calls.map((call) => call[0])).toEqual([
			'[extensions] createDistributedSession: maxEntries is an option of the in-memory session store ' +
			'(createSession in svelte-adapter-uws/plugins/session), where it bounds the map of one process, and ' +
			'has no effect on this store. Sessions stay in Redis until they expire: bound them with ttl and ' +
			'maxAgeMs, and bound Redis memory with its maxmemory policy.'
		]);
		// The in-memory store would have evicted two of these three.
		const inMemory = createSession({ ttl: 60000, maxEntries: 1 });
		for (const token of ['a', 'b', 'c']) {
			await sessions.set(token, token);
			inMemory.set(token, token);
		}
		expect([inMemory.get('a'), inMemory.get('b'), inMemory.get('c')]).toEqual([null, null, 'c']);
		expect([await sessions.get('a'), await sessions.get('b'), await sessions.get('c')]).toEqual(['a', 'b', 'c']);
	});

	it('does not report ttl, maxEntries or forgetIdentity as unknown options', () => {
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		createDistributedSession(client, { ttl: 1000, maxEntries: 5, forgetIdentity: () => null, maxEntrys: 5 });
		const unknown = warn.mock.calls.map((call) => String(call[0])).filter((line) => line.includes('unknown createDistributedSession option(s)'));
		expect(unknown).toEqual([
			"[extensions] unknown createDistributedSession option(s): maxEntrys (did you mean 'maxEntries'?) - not recognized by " +
			'createDistributedSession and ignored. Check the spelling against the documented options (DistributedSessionOptions in redis/session.d.ts).'
		]);
	});
});
