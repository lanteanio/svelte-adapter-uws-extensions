import { beforeEach, describe, it, expect } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { sessionIdentityContract } from '../helpers/session-identity-contract.js';
import { createDistributedSession } from '../../src/redis/session.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { identityKey } from '../../src/shared/forget-identity.js';
let client;
beforeEach(() => { client = mockRedisClient('session-identity:'); });
sessionIdentityContract(() => client);

const coverageKey = () => client.key('sess:identity:v1:legacy-active');

// Count, and optionally delay or fail, the SETs that renew the coverage key.
function watchRenewals({ delayMs = 0, fail = false } = {}) {
	const set = client.redis.set;
	const state = { renewals: 0 };
	client.redis.set = async function (key, ...args) {
		if (key !== coverageKey()) return set.call(this, key, ...args);
		state.renewals++;
		if (delayMs) await new Promise((resolve) => setTimeout(resolve, delayMs));
		if (fail) throw new Error('READONLY');
		return set.call(this, key, ...args);
	};
	state.restore = () => { client.redis.set = set; };
	return state;
}

it('times the coverage estimate from before the renewal was sent', async () => {
	const legacy = createDistributedSession(client, { ttlMs: 400 });
	// The renewal takes 200 ms to reach the server.
	const watch = watchRenewals({ delayMs: 200 });
	try {
		await legacy.set('a', { v: 1 });
		expect(watch.renewals).toBe(1);
		// Counted from the send, the 1.5 * ttlMs the server granted 200 ms
		// later leaves under 1.25 * ttlMs by the time the reply arrives, so
		// the next write waits for a renewal. Counted from the reply it would
		// not.
		await legacy.set('b', { v: 1 });
		expect(watch.renewals).toBe(2);
	} finally {
		watch.restore();
	}
});

it('renews the coverage in the background before a write has to wait for it', async () => {
	const legacy = createDistributedSession(client, { ttlMs: 400 });
	const watch = watchRenewals();
	try {
		await legacy.set('a', { v: 1 });
		// Between 1.25 and 1.375 * ttlMs of coverage is left.
		await new Promise((resolve) => setTimeout(resolve, 75));
		await legacy.set('b', { v: 1 });
		expect(watch.renewals).toBe(2);
	} finally {
		watch.restore();
	}
});

it('reports one failed renewal to the breaker once and retries nothing while idle', async () => {
	const breaker = createCircuitBreaker({ failureThreshold: 2, resetTimeout: 30_000 });
	const legacy = createDistributedSession(client, { breaker, ttlMs: 400 });
	const watch = watchRenewals({ fail: true });
	try {
		await expect(legacy.set('k', { v: 1 })).rejects.toThrow('READONLY');
		await new Promise((resolve) => setTimeout(resolve, 700));
	} finally {
		watch.restore();
	}
	expect(watch.renewals).toBe(1);
	expect(breaker.state).not.toBe('broken');
	expect(await client.redis.get(client.key('sess:k'))).toBeNull();
});

it('recovers from a coverage renewal that throws synchronously', async () => {
	const legacy = createDistributedSession(client, {});
	const set = client.redis.set;
	let fail = true;
	client.redis.set = function (key, ...args) {
		if (key === coverageKey() && fail) throw new Error('SYNC');
		return set.call(this, key, ...args);
	};
	try {
		await expect(legacy.set('a', { v: 1 })).rejects.toThrow('SYNC');
		fail = false;
		await legacy.set('b', { v: 1 });
	} finally {
		client.redis.set = set;
	}
	expect(await client.redis.get(client.key('sess:b'))).not.toBeNull();
});

it('counts a failed coverage renewal on the breaker', async () => {
	const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 30_000 });
	const legacy = createDistributedSession(client, { breaker });
	const watch = watchRenewals({ fail: true });
	try {
		await expect(legacy.set('k', { v: 1 })).rejects.toThrow('READONLY');
	} finally {
		watch.restore();
	}
	expect(breaker.state).toBe('broken');
});

it('creates coverage without repeating SET on a server without PEXPIRE GT', async () => {
	const legacy = createDistributedSession(client, { ttlMs: 400 });
	const pexpire = client.redis.pexpire;
	const renewals = watchRenewals();
	let calls = 0;
	client.redis.pexpire = async function (key, ...args) {
		if (key !== coverageKey()) return pexpire.call(this, key, ...args);
		calls++;
		throw new Error("ERR wrong number of arguments for 'pexpire' command");
	};
	try {
		await legacy.set('a', { v: 1 });
		expect(await client.redis.pttl(coverageKey())).toBeGreaterThan(500);
		expect(renewals.renewals).toBe(1);
		await client.redis.del(coverageKey());
		await new Promise((resolve) => setTimeout(resolve, 60));
		await legacy.set('b', { v: 1 });
		await legacy.set('c', { v: 1 });
	} finally {
		client.redis.pexpire = pexpire;
		renewals.restore();
	}
	expect(calls).toBe(1);
	expect(await client.redis.exists(coverageKey())).toBe(1);
});

it('extends existing coverage on a bounded watched connection when a pre-7 server refuses the script', async () => {
	await client.redis.set(coverageKey(), '{"legacyActive":true}', 'PX', 100);
	const pexpire = client.redis.pexpire;
	client.redis.pexpire = async function (key, ...args) {
		if (key === coverageKey() && args.includes('GT')) throw new Error("ERR wrong number of arguments for 'pexpire' command");
		return pexpire.call(this, key, ...args);
	};
	const evaluate = client.redis.eval;
	let scripts = 0;
	client.redis.eval = async function (lua, ...args) {
		if (String(lua).includes('SESSION_EXTEND_COVERAGE')) {
			scripts++;
			throw new Error("NOPERM User has no permissions to run the 'evalsha' command");
		}
		return evaluate.call(this, lua, ...args);
	};
	const connections = [];
	client.duplicate = (options) => {
		const connection = {
			options,
			on() { return connection; },
			connect: async () => {},
			disconnect() { connection.closed = true; },
			watch: async () => 'OK',
			pttl: (key) => client.redis.pttl(key),
			multi: () => {
				const queued = [];
				return {
					pexpire(key, ttl) { queued.push(() => client.redis.pexpire(key, ttl)); },
					set(...args) { queued.push(() => client.redis.set(...args)); },
					exec: async () => Promise.all(queued.map(async (run) => [null, await run()]))
				};
			}
		};
		connections.push(connection);
		return connection;
	};
	const legacy = createDistributedSession(client, { ttlMs: 400 });
	try {
		await legacy.set('a', { v: 1 });
		expect(await client.redis.pttl(coverageKey())).toBeGreaterThan(500);
		expect(scripts).toBe(1);
		expect(connections).toHaveLength(1);
		expect(connections[0].options).toMatchObject({
			enableOfflineQueue: false, retryStrategy: null, autoResendUnfulfilledCommands: false,
			connectTimeout: 1_000, commandTimeout: 1_000
		});
		expect(connections[0].closed).toBe(true);
		// The next renewal goes to the watched connection without the script,
		// and leaves a longer lifetime another store set in place.
		await client.redis.pexpire(coverageKey(), 1_000);
		await new Promise((resolve) => setTimeout(resolve, 120));
		await legacy.set('b', { v: 1 });
		expect(connections).toHaveLength(2);
		expect(scripts).toBe(1);
		expect(await client.redis.pttl(coverageKey())).toBeGreaterThan(700);
	} finally {
		client.redis.pexpire = pexpire;
		client.redis.eval = evaluate;
	}
});

describe('purgeUser on Redis 6 (perField === false)', () => {
	// Configure the mock client to advertise Redis 6.2 and reject Redis 7+
	// PEXPIRE NX/GT/XX/LT flags on both direct calls and MULTI transactions.
	function makeRedis6Client() {
		const c = mockRedisClient('session-redis6:');
		c.redis._info = '# Server\nredis_version:6.2.14\n';

		const pexpireFlags = [];
		const rejectFlags = (args) => {
			if (args.length > 2) {
				pexpireFlags.push(args);
				throw new Error("ERR wrong number of arguments for 'pexpire' command");
			}
		};

		const origPexpire = c.redis.pexpire;
		c.redis.pexpire = async function (...args) {
			rejectFlags(args);
			return origPexpire.apply(this, args);
		};

		const origMulti = c.redis.multi;
		c.redis.multi = function (...mArgs) {
			const tx = origMulti.apply(this, mArgs);
			const proxy = new Proxy(tx, {
				get(target, prop) {
					const value = Reflect.get(target, prop);
					if (typeof value !== 'function') return value;
					if (prop === 'pexpire') {
						return (...args) => {
							rejectFlags(args);
							const result = value.apply(target, args);
							return result === target ? proxy : result;
						};
					}
					return (...args) => {
						const result = value.apply(target, args);
						return result === target ? proxy : result;
					};
				}
			});
			return proxy;
		};

		const origEval = c.redis.eval;
		c.redis.eval = async function (lua, ...rest) {
			if (/redis\.p?call\s*\(\s*['"]pexpire['"][^)]*['"](?:NX|GT|XX|LT)['"]/i.test(String(lua))) {
				pexpireFlags.push([lua]);
				throw new Error("ERR wrong number of arguments for 'pexpire' command");
			}
			return origEval.call(this, lua, ...rest);
		};

		return { client: c, pexpireFlags };
	}

	const owner = (tenantId, userId) => ({ owner: { tenantId, userId } });
	const idxKeyFor = (c, tenantId, userId) =>
		c.key('sess:identity:v1:byuser:' + identityKey({ tenantId, userId }));

	it('deletes only the logged-out token from each owner index without field expiry', async () => {
		const { client: c } = makeRedis6Client();
		for (const [options, index] of [
			[{ forgetUserId: data => data.owner.userId }, c.key('sess:byuser:u1')],
			[{ forgetIdentity: data => data.owner }, idxKeyFor(c, 'ta', 'u1')]
		]) {
			const sessions = createDistributedSession(c, options);
			await sessions.set('keep', owner('ta', 'u1'));
			await sessions.set('logout', owner('ta', 'u1'));
			expect(await sessions.delete('logout')).toBe(true);
			expect(await sessions.delete('logout')).toBe(false);
			expect(await c.redis.hkeys(index)).toEqual(['keep']);
			await sessions.delete('keep');
			expect(await c.redis.exists(index)).toBe(0);
		}
	});

	it('restores a replacement index when logout lands between its index and record writes', async () => {
		const { client: c } = makeRedis6Client();
		const sessions = createDistributedSession(c, { forgetUserId: data => data.owner.userId });
		const index = c.key('sess:byuser:u1');
		const key = c.key('sess:shared');
		await sessions.set('shared', owner('ta', 'u1'));
		const started = Promise.withResolvers();
		const resume = Promise.withResolvers();
		const set = c.redis.set.bind(c.redis);
		c.redis.set = async (...args) => {
			if (args[0] === key) {
				started.resolve();
				await resume.promise;
			}
			return set(...args);
		};
		const replacement = sessions.set('shared', { ...owner('ta', 'u1'), revision: 2 });
		try {
			await started.promise;
			expect(await sessions.delete('shared')).toBe(true);
			expect(await c.redis.hexists(index, 'shared')).toBe(0);
		} finally { resume.resolve(); }
		await replacement;
		expect(await c.redis.hexists(index, 'shared')).toBe(1);
		expect((await sessions.get('shared')).revision).toBe(2);
	});

	it('purges indexed sessions without PEXPIRE NX/GT flags and increments the erasure fence', async () => {
		const { client: c, pexpireFlags } = makeRedis6Client();
		const s = createDistributedSession(c, {
			forgetIdentity: (data) => data?.owner,
			refreshOnGet: false,
			ttlMs: 30_000
		});
		// Mark legacy check clean so purgeUser completes without residue.
		await c.redis.set(c.key('sess:identity:v1:legacy'), JSON.stringify({ since: 0, state: 'clean' }));

		await s.set('tok-a', owner('ta', 'u1'));
		await s.set('tok-b', owner('ta', 'u1'));
		await s.set('tok-other', owner('tb', 'u1'));

		const removed = await s.purgeUser('ta', 'u1');
		expect(removed).toBe(2);
		expect(pexpireFlags).toEqual([]);
		expect(await s.get('tok-a')).toBeNull();
		expect(await s.get('tok-b')).toBeNull();
		expect(await s.get('tok-other')).toEqual(owner('tb', 'u1'));

		const idxKey = idxKeyFor(c, 'ta', 'u1');
		expect(await c.redis.hget(idxKey, 'identity:erasure')).toBe('1');
		expect(await c.redis.hkeys(idxKey)).toEqual(['identity:erasure']);

		// A second purge increments the fence again and lists no tokens.
		expect(await s.purgeUser('ta', 'u1')).toBe(0);
		expect(await c.redis.hget(idxKey, 'identity:erasure')).toBe('2');
	});

	it('sets TTL to ERASURE_FENCE_MS when index key has no expiry', async () => {
		const { client: c, pexpireFlags } = makeRedis6Client();
		const s = createDistributedSession(c, {
			forgetIdentity: (data) => data?.owner,
			refreshOnGet: false,
			ttlMs: 30_000
		});
		await c.redis.set(c.key('sess:identity:v1:legacy'), JSON.stringify({ since: 0, state: 'clean' }));

		// Case 1: missing index key (user has never had a session).
		const missingIdx = idxKeyFor(c, 'ta', 'fresh');
		expect(await s.purgeUser('ta', 'fresh')).toBe(0);
		expect(await c.redis.hget(missingIdx, 'identity:erasure')).toBe('1');
		const freshPttl = await c.redis.pttl(missingIdx);
		expect(freshPttl).toBeGreaterThan(50_000);
		expect(freshPttl).toBeLessThanOrEqual(60_000);

		// Case 2: existing persistent index key (pttl == -1).
		await s.set('tok-persist', owner('ta', 'u-persist'));
		const persistIdx = idxKeyFor(c, 'ta', 'u-persist');
		await c.redis.persist(persistIdx);
		expect(await c.redis.pttl(persistIdx)).toBe(-1);

		expect(await s.purgeUser('ta', 'u-persist')).toBe(1);
		const afterPttl = await c.redis.pttl(persistIdx);
		expect(afterPttl).toBeGreaterThan(50_000);
		expect(afterPttl).toBeLessThanOrEqual(60_000);
		expect(pexpireFlags).toEqual([]);
	});

	it('extends a shorter TTL to ERASURE_FENCE_MS', async () => {
		const { client: c, pexpireFlags } = makeRedis6Client();
		const s = createDistributedSession(c, {
			forgetIdentity: (data) => data?.owner,
			refreshOnGet: false,
			ttlMs: 30_000
		});
		await c.redis.set(c.key('sess:identity:v1:legacy'), JSON.stringify({ since: 0, state: 'clean' }));

		await s.set('tok-short', owner('ta', 'u-short'));
		const idxKey = idxKeyFor(c, 'ta', 'u-short');
		await c.redis.pexpire(idxKey, 5_000);
		expect(await c.redis.pttl(idxKey)).toBeLessThanOrEqual(5_000);

		expect(await s.purgeUser('ta', 'u-short')).toBe(1);
		const afterPttl = await c.redis.pttl(idxKey);
		expect(afterPttl).toBeGreaterThan(50_000);
		expect(afterPttl).toBeLessThanOrEqual(60_000);
		expect(pexpireFlags).toEqual([]);
	});

	it('preserves a longer TTL on the index key without shortening it', async () => {
		const { client: c, pexpireFlags } = makeRedis6Client();
		const s = createDistributedSession(c, {
			forgetIdentity: (data) => data?.owner,
			refreshOnGet: false,
			ttlMs: 300_000
		});
		await c.redis.set(c.key('sess:identity:v1:legacy'), JSON.stringify({ since: 0, state: 'clean' }));

		await s.set('tok-long', owner('ta', 'u-long'));
		const idxKey = idxKeyFor(c, 'ta', 'u-long');
		const beforePttl = await c.redis.pttl(idxKey);
		expect(beforePttl).toBeGreaterThan(300_000);

		expect(await s.purgeUser('ta', 'u-long')).toBe(1);
		const afterPttl = await c.redis.pttl(idxKey);
		expect(afterPttl).toBeGreaterThan(300_000);
		expect(pexpireFlags).toEqual([]);
	});

	it('fences a concurrent write that races purgeUser on Redis 6', async () => {
		const { client: c, pexpireFlags } = makeRedis6Client();
		const s = createDistributedSession(c, {
			forgetIdentity: (data) => data?.owner,
			refreshOnGet: false,
			ttlMs: 30_000
		});
		const eraser = createDistributedSession(c, {
			forgetIdentity: (data) => data?.owner,
			refreshOnGet: false,
			ttlMs: 30_000
		});
		await c.redis.set(c.key('sess:identity:v1:legacy'), JSON.stringify({ since: 0, state: 'clean' }));

		// Intercept the first MULTI (indexOwner in s.set) and run purgeUser
		// before s.set stores the session key: confirmIndexed must observe the
		// incremented fence and delete the raced record.
		const origMulti = c.redis.multi;
		let intercepted = false;
		c.redis.multi = function (...args) {
			const tx = origMulti.apply(this, args);
			if (intercepted) return tx;
			intercepted = true;
			const proxy = new Proxy(tx, {
				get(target, prop) {
					const value = Reflect.get(target, prop);
					if (typeof value !== 'function') return value;
					if (prop !== 'exec') {
						return (...callArgs) => {
							const result = value.apply(target, callArgs);
							return result === target ? proxy : result;
						};
					}
					return async (...execArgs) => {
						const res = await value.apply(target, execArgs);
						expect(await eraser.purgeUser('ta', 'raced')).toBe(0);
						return res;
					};
				}
			});
			return proxy;
		};

		try {
			await expect(s.set('tok-raced', owner('ta', 'raced'))).rejects.toMatchObject({
				code: 'ERASURE_INDEX_INCOMPLETE'
			});
		} finally {
			c.redis.multi = origMulti;
		}
		expect(await c.redis.get(c.key('sess:tok-raced'))).toBeNull();
		expect(pexpireFlags).toEqual([]);
	});

	it('clears a field expiry left on the erasure counter and keeps its full value', async () => {
		const { client: c, pexpireFlags } = makeRedis6Client();
		const s = createDistributedSession(c, {
			forgetIdentity: (data) => data?.owner,
			refreshOnGet: false
		});
		await c.redis.set(c.key('sess:identity:v1:legacy'), JSON.stringify({ since: 0, state: 'clean' }));
		// A writer that saw per-field expiry left a short TTL on the counter.
		const idxKey = idxKeyFor(c, 'ta', 'u1');
		await c.redis.hset(idxKey, 'identity:erasure', '9007199254740992');
		await c.redis.hpexpire(idxKey, 10_000, 'FIELDS', 1, 'identity:erasure');
		await c.redis.pexpire(idxKey, 3_600_000);

		expect(await s.purgeUser('ta', 'u1')).toBe(0);
		expect(await c.redis.hget(idxKey, 'identity:erasure')).toBe('9007199254740993');
		expect(await c.redis.hpttl(idxKey, 'FIELDS', 1, 'identity:erasure')).toEqual([-1]);
		expect(await c.redis.pttl(idxKey)).toBeGreaterThan(3_500_000);
		expect(pexpireFlags).toEqual([]);
	});
});

it('purges a qualified identity without conditional expiration on older Redis', async () => {
	client.redis.info = async () => 'redis_version:6.2.24\r\n';
	const expire = client.redis.pexpire.bind(client.redis);
	client.redis.pexpire = (key, ttl, flag) => {
		if (flag !== undefined) throw new Error('ERR unsupported conditional expiration');
		return expire(key, ttl);
	};
	const store = createDistributedSession(client, {
		forgetIdentity: (value) => ({ tenantId: value.tenant, userId: value.user })
	});
	await store.set('one', { tenant: 'acme', user: 'u1' });
	await store.set('two', { tenant: 'globex', user: 'u1' });
	expect(await store.purgeUser('acme', 'u1')).toBe(1);
	expect(await store.get('one')).toBeNull();
	expect(await store.get('two')).toEqual({ tenant: 'globex', user: 'u1' });
	expect(await store.purgeUser('acme', 'u1')).toBe(0);
});
