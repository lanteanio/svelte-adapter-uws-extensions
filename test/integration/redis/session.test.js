import { hashFieldTtl } from '../helpers/capabilities.js';
/**
 * Integration tests for redis/session against a real Redis 7 server.
 *
 * The mock-based suite at test/redis/session.test.js exhaustively covers
 * the surface; this file pins the wire-level invariants only a real
 * server can prove: actual `SET key json PX ttl` round-trip with PTTL
 * inspection, sliding TTL keeping a session alive past `ttlMs`, real
 * PEXPIRE returning 0 once the key has elapsed, `clear()` SCAN reaching
 * every entry without touching keys outside the prefix, cross-instance
 * read-after-write across two physically separate ioredis connections,
 * and last-writer-wins on concurrent `set` calls.
 */
import { describe, it, expect, beforeAll, beforeEach, afterAll, vi } from 'vitest';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { waitRedisMs } from '../helpers/backend-clock.js';
import { nativeTestServer } from '../helpers/capabilities.js';
import { createDistributedSession } from '../../../src/redis/session.js';

describe('redis distributed session (integration)', () => {
	let client;

	beforeAll(() => {
		client = createBackendClient({
			keyPrefix: 'inttest-session:'
		});
	});

	beforeEach(async () => {
		await resetBackendKeys(client);
	});

	afterAll(async () => {
		await client.quit();
	});

	describe('set / get round trip', () => {
		it('writes JSON under the prefixed key with a real PX TTL', async () => {
			const sessions = createDistributedSession(client, { ttlMs: 30_000 });
			await sessions.set('tok-a', { userId: 42, role: 'admin' });

			const raw = await client.redis.get(client.key('sess:tok-a'));
			expect(JSON.parse(raw)).toEqual({ userId: 42, role: 'admin' });

			const pttl = await client.redis.pttl(client.key('sess:tok-a'));
			expect(pttl).toBeGreaterThan(0);
			expect(pttl).toBeLessThanOrEqual(30_000);
		});

		it('reads back the data round-tripped through JSON', async () => {
			const sessions = createDistributedSession(client);
			const payload = { user: { id: 7, name: 'Alice' }, perms: ['read', 'write'] };
			await sessions.set('tok-b', payload);
			expect(await sessions.get('tok-b')).toEqual(payload);
		});

		it('returns null for a missing token', async () => {
			const sessions = createDistributedSession(client);
			expect(await sessions.get('not-set')).toBe(null);
		});

		it('treats a corrupt JSON entry as a miss without throwing', async () => {
			// Plant garbage directly under the session key.
			await client.redis.set(client.key('sess:corrupt'), 'not-json{{{', 'PX', 10_000);
			const sessions = createDistributedSession(client);
			expect(await sessions.get('corrupt')).toBe(null);
			// Subsequent set cleanly overwrites.
			await sessions.set('corrupt', { ok: true });
			expect(await sessions.get('corrupt')).toEqual({ ok: true });
		});
	});

	describe('ttl, the adapter option', () => {
		it('sends a fractional ttl as the next whole millisecond', async () => {
			const sessions = createDistributedSession(client, { ttl: 20_000.5 });
			await sessions.set('tok-ttl', { userId: 1 });
			const pttl = await client.redis.pttl(client.key('sess:tok-ttl'));
			expect(pttl).toBeGreaterThan(0);
			expect(pttl).toBeLessThanOrEqual(20_001);
			expect(await sessions.touch('tok-ttl')).toBe(true);
			expect(await sessions.get('tok-ttl')).toEqual({ userId: 1 });
		});

		it.each([
			['a plain store', {}],
			['a store with an erasure index', { forgetUserId: (data) => data.userId }]
		])('writes, slides and indexes a session whose ttl is the largest number: %s', async (_name, options) => {
			const century = 100 * 365 * 24 * 60 * 60 * 1000;
			const sessions = createDistributedSession(client, { ttl: Number.MAX_VALUE, ...options });
			await sessions.set('tok-max', { userId: 'u-max' });
			expect(await sessions.get('tok-max')).toEqual({ userId: 'u-max' });
			expect(await sessions.touch('tok-max')).toBe(true);
			const pttl = await client.redis.pttl(client.key('sess:tok-max'));
			expect(pttl).toBeGreaterThan(century - 60_000);
			expect(pttl).toBeLessThanOrEqual(century);
		});

		// PX refuses 1e300, which ioredis sends as "1e+300". The erasure
		// index's HPEXPIRE refuses an absolute expiry past 2^46 - 1 ms, and
		// Number.MAX_SAFE_INTEGER ms from now is past it.
		it.each([
			['a plain store', 1e300, {}],
			['a plain store', Number.MAX_SAFE_INTEGER, {}],
			['a store with an erasure index', 1e300, { forgetUserId: (data) => data.userId }],
			['a store with an erasure index', Number.MAX_SAFE_INTEGER, { forgetUserId: (data) => data.userId }]
		])('writes, slides and indexes a session whose ttlMs is past a century: %s, ttlMs %s', async (_name, ttlMs, options) => {
			const century = 100 * 365 * 24 * 60 * 60 * 1000;
			const sessions = createDistributedSession(client, { ttlMs, ...options });
			await sessions.set('tok-max-ms', { userId: 'u-max-ms' });
			expect(await sessions.get('tok-max-ms')).toEqual({ userId: 'u-max-ms' });
			expect(await sessions.touch('tok-max-ms')).toBe(true);
			const pttl = await client.redis.pttl(client.key('sess:tok-max-ms'));
			expect(pttl).toBeGreaterThan(century - 60_000);
			expect(pttl).toBeLessThanOrEqual(century);
		});
	});

	describe('sliding TTL', () => {
		it('get refreshes the PEXPIRE while the entry is alive (default)', async () => {
			const sessions = createDistributedSession(client, { ttlMs: 30_000 });
			const key = client.key('sess:tok');
			await sessions.set('tok', { v: 1 });

			// Shorten the live TTL on the primary. Every read must extend it
			// again, even if a busy worker paused between round trips.
			for (let i = 0; i < 6; i++) {
				expect(await client.redis.pexpire(key, 10_000)).toBe(1);
				expect(await sessions.get('tok')).toEqual({ v: 1 });
				const pttl = await client.redis.pttl(key);
				expect(pttl).toBeGreaterThan(10_000);
				expect(pttl).toBeLessThanOrEqual(30_000);
			}
		});

		it('get does not refresh when refreshOnGet: false', async () => {
			const sessions = createDistributedSession(client, {
				ttlMs: 30_000,
				refreshOnGet: false
			});
			await sessions.set('tok', { v: 1 });

			// Burn some of the original TTL on Redis's OWN clock, where the
			// PTTL decays, so a refresh would visibly push it back up.
			await waitRedisMs(client, 120);
			const before = await client.redis.pttl(client.key('sess:tok'));
			await sessions.get('tok');
			const after = await client.redis.pttl(client.key('sess:tok'));

			// With refreshOnGet=true the TTL would be back near 30_000. The two
			// reads can land in the same millisecond, so equal is allowed; slack
			// for clock granularity.
			expect(after).toBeLessThanOrEqual(before + 5);
			expect(after).toBeLessThan(30_000 - 100);
			expect(after).toBeGreaterThan(0);
		});

		it('touch returns true and refreshes PEXPIRE while the entry exists', async () => {
			const sessions = createDistributedSession(client, { ttlMs: 30_000 });
			await sessions.set('tok', { v: 1 });
			// Burn TTL on Redis's OWN clock so `after > before` below cannot
			// flake when the host clock outruns a stalled Docker VM clock.
			await waitRedisMs(client, 80);
			const before = await client.redis.pttl(client.key('sess:tok'));

			expect(await sessions.touch('tok')).toBe(true);
			const after = await client.redis.pttl(client.key('sess:tok'));
			expect(after).toBeGreaterThan(before);
		});

		it('touch returns false once the key has truly elapsed', async () => {
			// Real PEXPIRE returns 0 when the key is absent. A short PX lets
			// us observe the natural-elapsed transition without sleeping
			// long enough to slow the suite.
			const sessions = createDistributedSession(client, { ttlMs: 100 });
			await sessions.set('short', { v: 1 });

			// Wait past the PX on Redis's OWN clock (TIME), where the expiry
			// deadline lives - immune to host/VM clock drift.
			await waitRedisMs(client, 250);
			expect(await client.redis.exists(client.key('sess:short'))).toBe(0);
			expect(await sessions.touch('short')).toBe(false);
		});
	});

	describe('delete', () => {
		it('returns true and removes the key when present', async () => {
			const sessions = createDistributedSession(client);
			await sessions.set('tok', { v: 1 });
			expect(await sessions.delete('tok')).toBe(true);
			expect(await client.redis.exists(client.key('sess:tok'))).toBe(0);
			expect(await sessions.get('tok')).toBe(null);
		});

		it('returns false when the token was never set', async () => {
			const sessions = createDistributedSession(client);
			expect(await sessions.delete('never')).toBe(false);
		});
	});

	// clear() routes through the shared cluster-aware scanAndUnlink helper
	// (per-master SCAN + per-key UNLINK on a cluster, batched on standalone),
	// so this block runs against both the standalone and cluster backends.
	// The hot CRUD path (get/set/touch/delete) is single-key and was always
	// cluster-safe.
	describe('clear (SCAN + UNLINK)', () => {
		it('removes every entry under the session keyPrefix', async () => {
			const sessions = createDistributedSession(client);
			for (let i = 0; i < 25; i++) {
				await sessions.set(`tok-${i}`, { i });
			}
			await sessions.clear();
			for (let i = 0; i < 25; i++) {
				expect(await sessions.get(`tok-${i}`)).toBe(null);
			}
		});

		it('does not touch keys outside the session prefix', async () => {
			const sessions = createDistributedSession(client, { keyPrefix: 'sess?:' });
			await sessions.set('tok-1', { v: 1 });
			// Plant unrelated keys under the same client prefix but a
			// different sub-prefix. clear() must not touch these.
			await client.redis.set(client.key('sessX:keep-1'), 'k1');
			await client.redis.set(client.key('lock:keep-2'), 'k2');

			await sessions.clear();

			expect(await sessions.get('tok-1')).toBe(null);
			expect(await client.redis.get(client.key('sessX:keep-1'))).toBe('k1');
			expect(await client.redis.get(client.key('lock:keep-2'))).toBe('k2');
		});

		it('honors a custom keyPrefix on the wire', async () => {
			const sessions = createDistributedSession(client, { keyPrefix: 'usess:' });
			await sessions.set('tok', { v: 1 });

			expect(await client.redis.exists(client.key('usess:tok'))).toBe(1);
			expect(await client.redis.exists(client.key('sess:tok'))).toBe(0);
		});
	});

	describe('cross-instance', () => {
		it('write on instance A is readable on instance B', async () => {
			const clientA = createBackendClient({ keyPrefix: 'inttest-session:' });
			const clientB = createBackendClient({ keyPrefix: 'inttest-session:' });
			try {
				const sessionsA = createDistributedSession(clientA);
				const sessionsB = createDistributedSession(clientB);

				await sessionsA.set('shared-tok', { from: 'A', payload: [1, 2, 3] });
				expect(await sessionsB.get('shared-tok')).toEqual({ from: 'A', payload: [1, 2, 3] });

				// B's delete is visible to A.
				await sessionsB.delete('shared-tok');
				expect(await sessionsA.get('shared-tok')).toBe(null);
			} finally {
				await Promise.all([clientA.quit(), clientB.quit()]);
			}
		});

		it('concurrent set on two instances resolves to last-writer-wins', async () => {
			const clientA = createBackendClient({ keyPrefix: 'inttest-session:' });
			const clientB = createBackendClient({ keyPrefix: 'inttest-session:' });
			try {
				const sessionsA = createDistributedSession(clientA);
				const sessionsB = createDistributedSession(clientB);

				// Order the two sets so B's lands strictly after A's.
				await sessionsA.set('race', { writer: 'A' });
				await sessionsB.set('race', { writer: 'B' });

				// Both readers see B's write.
				expect(await sessionsA.get('race')).toEqual({ writer: 'B' });
				expect(await sessionsB.get('race')).toEqual({ writer: 'B' });
			} finally {
				await Promise.all([clientA.quit(), clientB.quit()]);
			}
		});
	});

	describe.skipIf(!hashFieldTtl)('byuser index field TTL', () => {
		// Proves the HPEXPIRE call shape against the real server (the mock
		// cannot catch an argument-order mistake the server would reject).
		// The Valkey tiers re-run this on a real Valkey 9.0+.
		it('the index field carries its own real per-field TTL and slides with touch', async () => {
			const sessions = createDistributedSession(client, {
				forgetUserId: (d) => d && d.userId,
				ttlMs: 30_000
			});
			await sessions.set('tok-idx', { userId: 'u-idx' });

			const idxKey = client.key('sess:byuser:u-idx');
			// The field is written before the record and outlives it by a
			// fixed minute, so it never lapses while the record lives.
			const [ttl1] = await client.redis.hpttl(idxKey, 'FIELDS', 1, 'tok-idx');
			expect(ttl1).toBeGreaterThan(await client.redis.pttl(client.key('sess:tok-idx')));
			expect(ttl1).toBeLessThanOrEqual(30_000 + 60_000);

			// Let the field TTL decay on the server's clock, then touch: the
			// field must re-arm alongside the record or a touch-kept session
			// escapes purgeUser once the field lapses.
			await waitRedisMs(client, 600);
			expect(await sessions.touch('tok-idx')).toBe(true);
			const [ttl2] = await client.redis.hpttl(idxKey, 'FIELDS', 1, 'tok-idx');
			expect(ttl2).toBeGreaterThan(30_000 + 60_000 - 500);

			expect(await sessions.purgeUser(null, 'u-idx')).toBe(1);
			expect(await sessions.get('tok-idx')).toBe(null);
		});
	});

	it('saves what the tabs changed when the client quits right after they close', async () => {
		const leaving = createBackendClient({ keyPrefix: 'inttest-session:' });
		const store = createDistributedSession(leaving, { identify: ctx => ctx.token });
		const reader = createDistributedSession(client, { identify: ctx => ctx.token });
		const token = await store.create({});
		const { upgrade, close } = store.withHooks();
		const open = async () => { const userData = await upgrade({ token }); return { getUserData: () => userData }; };
		const early = await open();
		store.of(early).early = true;
		await close(early, {});
		const tabs = [await open(), await open(), await open()];
		tabs.forEach((ws, i) => { store.of(ws)['k' + i] = i; });
		// A server that restarted since the last write no longer has the script.
		for (const node of client.redis.nodes?.('master') ?? [client.redis]) await node.script('FLUSH');

		const closing = tabs.map(ws => close(ws, {}));
		// No reply can arrive in between.
		await new Promise(resolve => process.nextTick(resolve));
		await leaving.quit();
		await Promise.all(closing);
		const userData = await reader.withHooks().upgrade({ token });
		expect(reader.of({ getUserData: () => userData })).toEqual({ early: true, k0: 0, k1: 1, k2: 2 });
	});

	describe.each([
		['a plain store', {}],
		['forgetUserId', { forgetUserId: data => data.userId }],
		['forgetIdentity', { forgetIdentity: data => ({ tenantId: 't', userId: data.userId }) }]
	])('shutdown with open connections (%s)', (_, extractor) => {
		const indexed = Object.keys(extractor).length > 0;
		const tenant = extractor.forgetIdentity ? 't' : null;
		const options = { keyPrefix: 'leaving' + Object.keys(extractor) + ':', identify: ctx => ctx.token, ...extractor };
		async function shutdown(count, connections, between = async () => {}, enableAutoPipelining = false) {
			const leaving = createBackendClient({ keyPrefix: 'inttest-session:', options: { enableAutoPipelining } });
			const store = createDistributedSession(leaving, options);
			const { upgrade, close } = store.withHooks();
			const sessions = await Promise.all(Array.from({ length: count }, async (_, n) => {
				const token = await store.create({ userId: 'u' + n });
				const tabs = await Promise.all(Array.from({ length: connections }, async (_, i) => {
					const userData = await upgrade({ token });
					const ws = { getUserData: () => userData };
					store.of(ws)['k' + i] = i;
					return ws;
				}));
				return { token, tabs };
			}));
			await between(sessions, store);
			// As the adapter does: start every close hook, wait for none.
			for (const { tabs } of sessions) for (const ws of tabs) close(ws, {});
			await leaving.quit();
			return sessions;
		}

		it.each([[1, false], [3, false], [10, false], [3, true]])('saves every change of %i connection(s) per session (automatic pipelines: %s)', async (connections, pipelines) => {
			const reader = createDistributedSession(client, options);
			for (const { token } of await shutdown(30, connections, undefined, pipelines)) {
				const userData = await reader.withHooks().upgrade({ token });
				const data = reader.of({ getUserData: () => userData });
				expect(Object.keys(data)).toHaveLength(connections + 1);
			}
		});

		it('does not bring back a deleted or an erased session', async () => {
			const reader = createDistributedSession(client, options);
			const sessions = await shutdown(4, 3, async sessions => {
				await reader.delete(sessions[0].token);
				if (indexed) expect(await reader.purgeUser(tenant, 'u1')).toBe(1);
			});
			expect(await reader.get(sessions[0].token)).toBeNull();
			if (indexed) expect(await reader.get(sessions[1].token)).toBeNull();
			expect((await reader.get(sessions[2].token)).d).toMatchObject({ k0: 0, k1: 1, k2: 2 });
		});

		it.runIf(indexed)('leaves nothing of a user erased while the writes run', async () => {
			const reader = createDistributedSession(client, options);
			// The first purge scans for sessions without a tenant. Have that done.
			await reader.purgeUser(tenant, 'nobody');
			let purging;
			const sessions = await shutdown(20, 3, async () => {
				purging = Promise.all(Array.from({ length: 20 }, (_, n) =>
					reader.purgeUser(tenant, 'u' + n)));
			});
			await purging;
			for (const { token } of sessions) expect(await reader.get(token)).toBeNull();
		});
	});

	it.each([
		['a plain store', {}],
		['forgetUserId', { forgetUserId: data => data.userId }]
	])('keeps every change of 300 tabs on two instances without a command storm (%s)', async (_, extractor) => {
		const clients = [client, createBackendClient({ keyPrefix: 'inttest-session:' })];
		const stores = clients.map(c => createDistributedSession(c, { identify: ctx => ctx.token, ...extractor }));
		try {
			const token = await stores[0].create({ userId: 'carol' });
			const open = async store => {
				const userData = await store.withHooks().upgrade({ token });
				return { store, ws: { getUserData: () => userData } };
			};
			const tabs = await Promise.all(Array.from({ length: 300 }, (_, i) => open(stores[i % 2])));
			tabs.forEach(({ store, ws }, i) => { store.of(ws)['k' + i] = i; });
			const evals = vi.spyOn(client.redis, 'sendCommand');
			await Promise.all(tabs.map(({ store, ws }) => store.withHooks().close(ws, {})));
			expect(evals.mock.calls.length).toBeLessThan(100);
			evals.mockRestore();
			const { ws } = await open(stores[0]);
			expect(Object.keys(stores[0].of(ws))).toHaveLength(301);
		} finally { await clients[1].quit(); }
	});

	describe.runIf(nativeTestServer)('multi-connection lifecycle merge across two real servers', () => {
		async function startSessionServer(sessions, onMessage) {
			return createTestServer({
				handler: {
					...sessions.withHooks(),
					message(ws, ctx) {
						onMessage(ws, ctx, sessions);
					}
				}
			});
		}

		async function openSocket(server, cookie) {
			const ws = server.track(new WebSocket(server.wsUrl, { headers: { cookie } }));
			await vi.waitFor(() => expect(ws.readyState).toBe(WebSocket.OPEN), { timeout: 5000 });
			return ws;
		}

		async function closeSocket(ws) {
			if (ws.readyState === WebSocket.CLOSED) return;
			const closed = new Promise((resolve) => ws.once('close', resolve));
			ws.close();
			await closed;
		}

		it('preserves disjoint key changes from two sockets on two servers in both close orders and under simultaneous close', async () => {
			const clientA = createBackendClient({ keyPrefix: 'inttest-session:' });
			const clientB = createBackendClient({ keyPrefix: 'inttest-session:' });
			const opts = { identify: (ctx) => ctx.cookies?.sid, ttlMs: 30_000 };
			const sessionsA = createDistributedSession(clientA, opts);
			const sessionsB = createDistributedSession(clientB, opts);
			let doneA, doneB;
			const srvA = await startSessionServer(sessionsA, (ws, { msg }, s) => {
				const sess = s.of(ws);
				if (sess && msg?.key) sess[msg.key] = msg.value;
				doneA?.();
			});
			const srvB = await startSessionServer(sessionsB, (ws, { msg }, s) => {
				const sess = s.of(ws);
				if (sess && msg?.key) sess[msg.key] = msg.value;
				doneB?.();
			});
			try {
				for (const order of ['ab', 'ba', 'parallel']) {
					const token = await sessionsA.create({ userId: 'u1', base: true });
					const cookie = 'sid=' + token;
					const wsA = await openSocket(srvA, cookie);
					const wsB = await openSocket(srvB, cookie);

					const pA = new Promise((r) => { doneA = r; });
					const pB = new Promise((r) => { doneB = r; });
					wsA.send(JSON.stringify({ type: 'set', key: 'cart', value: ['book'] }));
					wsB.send(JSON.stringify({ type: 'set', key: 'theme', value: 'dark' }));
					await Promise.all([pA, pB]);

					if (order === 'ab') {
						await closeSocket(wsA);
						await vi.waitFor(async () => expect(JSON.parse(await clientA.redis.get(clientA.key('sess:' + token))).d.cart).toEqual(['book']), { timeout: 5000 });
						await closeSocket(wsB);
					} else if (order === 'ba') {
						await closeSocket(wsB);
						await vi.waitFor(async () => expect(JSON.parse(await clientA.redis.get(clientA.key('sess:' + token))).d.theme).toBe('dark'), { timeout: 5000 });
						await closeSocket(wsA);
					} else {
						await Promise.all([closeSocket(wsA), closeSocket(wsB)]);
					}

					await vi.waitFor(async () => {
						const stored = JSON.parse(await clientA.redis.get(clientA.key('sess:' + token)));
						expect(stored.d).toEqual({ userId: 'u1', base: true, cart: ['book'], theme: 'dark' });
					}, { timeout: 5000 });
				}
			} finally {
				await srvA.close();
				await srvB.close();
				await Promise.all([clientA.quit(), clientB.quit()]);
			}
		});

		it('keeps changes when an untouched second socket closes last and still refreshes TTL, and never recreates deleted or erased sessions', async () => {
			const clientA = createBackendClient({ keyPrefix: 'inttest-session:' });
			const clientB = createBackendClient({ keyPrefix: 'inttest-session:' });
			const opts = {
				identify: (ctx) => ctx.cookies?.sid,
				ttlMs: 30_000,
				forgetIdentity: (d) => d?.userId ? { tenantId: 't1', userId: d.userId } : null
			};
			const sessionsA = createDistributedSession(clientA, opts);
			const sessionsB = createDistributedSession(clientB, opts);
			let mutated;
			const srvA = await startSessionServer(sessionsA, (ws, { msg }, s) => {
				const sess = s.of(ws);
				if (sess && msg?.key) sess[msg.key] = msg.value;
				mutated?.();
			});
			const srvB = await startSessionServer(sessionsB, () => {});
			try {
				// Untouched socket H closing after mutating socket G preserves G's change and slides TTL.
				const token = await sessionsA.create({ userId: 'u1', cart: [] });
				const cookie = 'sid=' + token;
				const wsG = await openSocket(srvA, cookie);
				const wsH = await openSocket(srvB, cookie);
				const doneG = new Promise((r) => { mutated = r; });
				wsG.send(JSON.stringify({ type: 'set', key: 'cart', value: ['shoes'] }));
				await doneG;
				await closeSocket(wsG);

				const key = clientA.key('sess:' + token);
				await vi.waitFor(async () => {
					expect(JSON.parse(await clientA.redis.get(key)).r.d.cart).toEqual(['shoes']);
				}, { timeout: 5000 });

				// Decay TTL on Redis clock, then close untouched socket H.
				expect(await clientA.redis.pexpire(key, 10_000)).toBe(1);
				await closeSocket(wsH);
				await vi.waitFor(async () => {
					expect(await clientA.redis.pttl(key)).toBeGreaterThan(10_000);
				}, { timeout: 5000 });
				expect(JSON.parse(await clientA.redis.get(key)).r.d).toEqual({ userId: 'u1', cart: ['shoes'] });

				// Deleting or erasing a session while two sockets are open prevents either close from recreating it.
				for (const revoke of ['delete', 'purgeUser']) {
					const tok2 = await sessionsA.create({ userId: 'u-del', count: 0 });
					const c2 = 'sid=' + tok2;
					const s1 = await openSocket(srvA, c2);
					const s2 = await openSocket(srvB, c2);
					const done1 = new Promise((r) => { mutated = r; });
					s1.send(JSON.stringify({ type: 'set', key: 'count', value: 9 }));
					await done1;
					if (revoke === 'delete') expect(await sessionsA.delete(tok2)).toBe(true);
					else expect(await sessionsA.purgeUser('t1', 'u-del')).toBe(1);
					await Promise.all([closeSocket(s1), closeSocket(s2)]);
					await waitRedisMs(clientA, 150);
					expect(await clientA.redis.get(clientA.key('sess:' + tok2))).toBeNull();
				}
			} finally {
				await srvA.close();
				await srvB.close();
				await Promise.all([clientA.quit(), clientB.quit()]);
			}
		});
	});
});
