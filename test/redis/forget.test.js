// live.forget durable layer: the createForgetStore composer plus the per-store
// purgeUser implementations (connection registry + redis idempotency) exercised
// against the in-memory redis mock.

import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';
import { WS_SESSION_ID } from 'svelte-adapter-uws/testing';
import { createForgetStore } from '../../src/shared/forget-store.js';
import { createConnectionRegistry } from '../../src/redis/registry.js';
import { createIdempotencyStore } from '../../src/redis/idempotency.js';
import { createRateLimit } from '../../src/redis/ratelimit.js';
import { createPresence } from '../../src/redis/presence.js';
import { createCursor } from '../../src/redis/cursor.js';
import { createDistributedSession } from '../../src/redis/session.js';
import { createDeadLetter } from '../../src/redis/dead-letter.js';
import { createReplay } from '../../src/redis/replay.js';

function wsWithSession(userData, sessionId) {
	const ws = mockWs(userData);
	ws.getUserData()[WS_SESSION_ID] = sessionId;
	return ws;
}

describe('createForgetStore (composer)', () => {
	it('fans out to every wired store and returns a per-store breakdown', async () => {
		const seen = [];
		const a = { async purgeUser(t, u, c) { seen.push(['a', t, u, c]); return 2; } };
		const b = { async purgeUser(t, u, c) { seen.push(['b', t, u, c]); return 3; } };
		const store = createForgetStore({ registry: a, idempotency: b });

		const counts = await store.purgeUser('t1', 'u-1', true);
		expect(counts).toEqual({ registry: 2, idempotency: 3 });
		expect(seen).toEqual([['a', 't1', 'u-1', true], ['b', 't1', 'u-1', true]]);
	});

	it('flattens a nested per-store breakdown into a total', async () => {
		const a = { async purgeUser() { return { conns: 1, maps: 4 }; } };
		const store = createForgetStore({ registry: a });
		expect(await store.purgeUser('t', 'u')).toEqual({ registry: 5 });
	});

	it('attempts every store even when one fails, then rejects (incomplete erasure)', async () => {
		const good = { purged: false, async purgeUser() { this.purged = true; return 1; } };
		const bad = { async purgeUser() { throw new Error('redis down'); } };
		const store = createForgetStore({ good, bad });

		await expect(store.purgeUser('t', 'u')).rejects.toThrow(/incomplete/);
		expect(good.purged).toBe(true); // not short-circuited by bad's failure
	});

	it('skips stores without a purgeUser, and validates the argument', async () => {
		const a = { async purgeUser() { return 1; } };
		const store = createForgetStore({ a, legacy: {}, missing: null });
		expect(await store.purgeUser('t', 'u')).toEqual({ a: 1 });
		expect(await store.purgeUser('t', '')).toEqual({}); // empty userId is a no-op
		expect(() => createForgetStore(null)).toThrow();
	});

	it('accepts an array of stores (index-labelled)', async () => {
		const a = { async purgeUser() { return 1; } };
		const b = { async purgeUser() { return 2; } };
		const store = createForgetStore([a, b]);
		expect(await store.purgeUser('t', 'u')).toEqual({ store0: 1, store1: 2 });
	});
});

describe('createForgetStore cluster owner eviction (owner-succession envelope)', () => {
	// The realtime layer keeps cluster room state in Redis via platform.redis:
	// __live-room-owner:<topic> hashes (o / q / j:<key> / n:<key>) and
	// __live-presence:<topic> rosters (c:<key> / d:<key>). A forget must erase
	// the user from BOTH cluster-wide - the forgetting instance may hold no
	// local ref at all - and report each ownership change so the realtime layer
	// can announce the successor on the room's :owner stream. These hashes are
	// seeded directly, standing in for rooms whose members joined through OTHER
	// instances.
	let client; let redis;

	beforeEach(() => {
		client = mockRedisClient('app:');
		redis = client.redis;
	});

	async function seedOwnerRoom(topic, fields) {
		for (const [f, v] of Object.entries(fields)) {
			await redis.hset('__live-room-owner:' + topic, f, String(v));
		}
	}

	it('resolves the envelope and evicts a remotely-owned room with the leave-rule successor', async () => {
		await seedOwnerRoom('room1', { o: 'u1', q: 3, 'j:u1': 1, 'j:u2': 2, 'j:u3': 3, 'n:u1': 1, 'n:u2': 1, 'n:u3': 1 });
		const composed = { async purgeUser() { return 4; } };
		const store = createForgetStore({ registry: composed }, { redis });

		const res = await store.purgeUser(null, 'u1');
		expect(res.rowsAffected).toEqual({ registry: 4, roomOwners: 1, presenceRoster: 0 });
		expect(res.ownerSuccessions).toEqual([{ topic: 'room1', owner: 'u2', reason: 'succeeded' }]);

		const h = await redis.hgetall('__live-room-owner:room1');
		expect(h.o).toBe('u2');
		expect(h['j:u1']).toBeUndefined();
		expect(h['n:u1']).toBeUndefined();
		expect(h['j:u2']).toBe('2');
	});

	it('erases an untenanted id that reads like a tenant member under its own key in a shared room', async () => {
		// In '@s/hall' tenant b's user 'ann' is '@t/b/ann', and the untenanted
		// user who chose the id '@t/b/ann' is '__auth_@t/b/ann'.
		const ann = '@t/b/ann';
		const named = '__auth_@t/b/ann';
		await seedOwnerRoom('@s/hall', { o: ann, q: 2, ['j:' + ann]: 1, ['n:' + ann]: 1, ['j:' + named]: 2, ['n:' + named]: 1 });
		for (const topic of ['@s/hall', '\0cursors:@s/hall']) {
			await redis.hset('__live-presence:' + topic, 'c:' + ann, '1', 'd:' + ann, '{}', 'c:' + named, '1', 'd:' + named, '{}');
		}
		// Outside shared rooms an untenanted id is stored as it is.
		await seedOwnerRoom('lobby', { o: 'u2', q: 2, 'j:u2': 1, 'n:u2': 1, ['j:' + ann]: 2, ['n:' + ann]: 1 });
		const store = createForgetStore({}, { redis });

		const res = await store.purgeUser(null, '@t/b/ann');
		expect(res.ownerSuccessions).toEqual([]);
		expect(res.rowsAffected).toEqual({ roomOwners: 2, presenceRoster: 4 });
		const hall = await redis.hgetall('__live-room-owner:@s/hall');
		expect(hall.o).toBe(ann);
		expect(hall['j:' + ann]).toBe('1');
		expect(hall['j:' + named]).toBeUndefined();
		for (const topic of ['@s/hall', '\0cursors:@s/hall']) {
			expect(Object.keys(await redis.hgetall('__live-presence:' + topic)).sort()).toEqual(['c:' + ann, 'd:' + ann]);
		}
		expect((await redis.hgetall('__live-room-owner:lobby'))['j:' + ann]).toBeUndefined();
	});

	it('erases an ordinary untenanted id from a shared room under the id itself', async () => {
		await seedOwnerRoom('@s/hall', { o: 'bob', q: 2, 'j:bob': 1, 'n:bob': 1, 'j:@t/b/ann': 2, 'n:@t/b/ann': 1 });
		await redis.hset('__live-presence:@s/hall', 'c:bob', '1', 'd:bob', '{}', 'c:@t/b/ann', '1', 'd:@t/b/ann', '{}');
		const store = createForgetStore({}, { redis });

		const res = await store.purgeUser(null, 'bob');
		expect(res.ownerSuccessions).toEqual([{ topic: '@s/hall', owner: '@t/b/ann', reason: 'succeeded' }]);
		expect(Object.keys(await redis.hgetall('__live-presence:@s/hall')).sort()).toEqual(['c:@t/b/ann', 'd:@t/b/ann']);
	});

	it('breaks a join-seq tie lexicographically, mirroring the realtime leave script', async () => {
		await seedOwnerRoom('room1', { o: 'u1', q: 2, 'j:u1': 1, 'j:b': 2, 'j:a': 2, 'n:u1': 1, 'n:b': 1, 'n:a': 1 });
		const store = createForgetStore({}, { redis });

		const res = await store.purgeUser(null, 'u1');
		expect(res.ownerSuccessions).toEqual([{ topic: 'room1', owner: 'a', reason: 'succeeded' }]);
	});

	it('vacates an emptied room: owner null, role and allocator cleared', async () => {
		await seedOwnerRoom('solo', { o: 'u1', q: 1, 'j:u1': 1, 'n:u1': 1 });
		const store = createForgetStore({}, { redis });

		const res = await store.purgeUser(null, 'u1');
		expect(res.ownerSuccessions).toEqual([{ topic: 'solo', owner: null, reason: 'vacated' }]);
		// o and q removed with the last membership: the hash is gone entirely,
		// so a future room starts fresh (same as the realtime leave script).
		expect(await redis.exists('__live-room-owner:solo')).toBe(0);
	});

	it('removes a NON-owner membership so a later succession cannot elect the erased user', async () => {
		await seedOwnerRoom('room1', { o: 'u2', q: 3, 'j:u1': 1, 'j:u2': 2, 'j:u3': 3, 'n:u1': 1, 'n:u2': 1, 'n:u3': 1 });
		const store = createForgetStore({}, { redis });

		const res = await store.purgeUser(null, 'u1');
		// No ownership change to announce, but the membership is gone: u1 held
		// the LOWEST join seq, so without the eviction u2's later leave would
		// have handed the room to the erased user.
		expect(res.ownerSuccessions).toEqual([]);
		expect(res.rowsAffected.roomOwners).toBe(1);
		const h = await redis.hgetall('__live-room-owner:room1');
		expect(h['j:u1']).toBeUndefined();
		expect(h['n:u1']).toBeUndefined();
		expect(h.o).toBe('u2');
	});

	it('scopes the eviction to the purged tenant in both directions', async () => {
		await seedOwnerRoom('@t/acme/roomA', { o: 'u1', q: 2, 'j:u1': 1, 'j:u2': 2, 'n:u1': 1, 'n:u2': 1 });
		await seedOwnerRoom('roomB', { o: 'u1', q: 2, 'j:u1': 1, 'j:u2': 2, 'n:u1': 1, 'n:u2': 1 });
		const store = createForgetStore({}, { redis });

		const scoped = await store.purgeUser('acme', 'u1');
		expect(scoped.ownerSuccessions).toEqual([{ topic: '@t/acme/roomA', owner: 'u2', reason: 'succeeded' }]);
		expect((await redis.hgetall('__live-room-owner:roomB')).o).toBe('u1'); // untouched

		const unscoped = await store.purgeUser(null, 'u1');
		expect(unscoped.ownerSuccessions).toEqual([{ topic: 'roomB', owner: 'u2', reason: 'succeeded' }]);
	});

	it('erases the presence roster fields cluster-wide, leaving other members intact', async () => {
		await redis.hset('__live-presence:room1', 'c:u1', '2');
		await redis.hset('__live-presence:room1', 'd:u1', '{"name":"x"}');
		await redis.hset('__live-presence:room1', 'c:u2', '1');
		await redis.hset('__live-presence:room1', 'd:u2', '{}');
		await redis.hset('__live-presence:@t/acme/roomA', 'c:u1', '1');
		await redis.hset('__live-presence:@t/acme/roomA', 'd:u1', '{}');
		const store = createForgetStore({}, { redis });

		const res = await store.purgeUser(null, 'u1');
		expect(res.rowsAffected.presenceRoster).toBe(2); // c:u1 + d:u1, room1 only (tenant scope)
		expect(res.presenceTopics).toEqual(['room1']);
		expect(res.cursorTopics).toEqual([]);
		const h = await redis.hgetall('__live-presence:room1');
		expect(h['c:u1']).toBeUndefined();
		expect(h['d:u1']).toBeUndefined();
		expect(h['c:u2']).toBe('1');
		expect((await redis.hgetall('__live-presence:@t/acme/roomA'))['c:u1']).toBe('1');
	});

	it('skips a room whose owner already changed (the in-script ownership check)', async () => {
		// The dual-resolution race: a local leave on another instance handed the
		// room off between our SCAN and the eviction script. The script sees
		// o != userId and must not produce a second, conflicting succession.
		await seedOwnerRoom('room1', { o: 'winner', q: 2, 'j:winner': 2, 'n:winner': 1 });
		const store = createForgetStore({}, { redis });

		const res = await store.purgeUser(null, 'u1');
		expect(res.ownerSuccessions).toEqual([]);
		expect(res.rowsAffected.roomOwners).toBe(0); // no fields of u1 existed either
		expect((await redis.hgetall('__live-room-owner:room1')).o).toBe('winner');
	});

	it('keeps the legacy breakdown shape byte-identical without options.redis', async () => {
		await seedOwnerRoom('room1', { o: 'u1', q: 1, 'j:u1': 1, 'n:u1': 1 });
		const composed = { async purgeUser() { return 2; } };
		const store = createForgetStore({ registry: composed });

		const res = await store.purgeUser(null, 'u1');
		expect(res).toEqual({ registry: 2 });
		expect(res.ownerSuccessions).toBeUndefined();
		expect((await redis.hgetall('__live-room-owner:room1')).o).toBe('u1'); // untouched
	});

	it('derives erased topics from the roster sweep only, and keeps the numeric shape without options.redis', async () => {
		const platform = mockPlatform();
		const presence = createPresence(client, {
			key: 'id', select: (u) => ({ id: u.id }), heartbeat: 60000, ttlSeconds: 180
		});
		const cursor = createCursor(client, {
			throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, select: (u) => ({ id: u.id })
		});
		try {
			// The trackers' own keys hold u1 in roomA and on board; only the
			// realtime roster keys below are what the envelope topics describe.
			await presence.join(mockWs({ id: 'u1' }), 'roomA', platform);
			cursor.update(mockWs({ id: 'u1' }), 'board', { x: 1 }, platform);
			await new Promise((resolve) => setTimeout(resolve, 0));
			await redis.hset('__live-presence:live-room', 'c:u1', '1', 'd:u1', '{}');
			await redis.hset('__live-presence:\0cursors:canvas', 'c:u1', '1', 'd:u1', 'null');

			const result = await createForgetStore({ presence, cursor }, { redis }).purgeUser(null, 'u1');
			expect(result.rowsAffected).toMatchObject({ presence: 1, cursor: 1, presenceRoster: 4 });
			expect(result.presenceTopics).toEqual(['live-room']);
			expect(result.cursorTopics).toEqual(['canvas']);

			await presence.join(mockWs({ id: 'u2' }), 'roomB', platform);
			expect(await createForgetStore({ presence }).purgeUser(null, 'u2')).toEqual({ presence: 1 });
			expect(await createForgetStore({ presence, cursor }).purgeUser(null, 'u2')).toEqual({ presence: 0, cursor: 0 });
		} finally {
			presence.destroy();
			cursor.destroy();
		}
	});

	it('reports a cursor-publisher roster under cursorTopics with the control prefix stripped', async () => {
		await redis.hset('__live-presence:\0cursors:board', 'c:u1', '1', 'd:u1', 'null');
		await redis.hset('__live-presence:room', 'c:u1', '1', 'd:u1', '{}');
		const res = await createForgetStore({}, { redis }).purgeUser(null, 'u1');
		expect(res.presenceTopics).toEqual(['room']);
		expect(res.cursorTopics).toEqual(['board']);
		expect(await redis.hgetall('__live-presence:\0cursors:board')).toEqual({});
	});

	it('scopes a cursor-publisher roster by the wire topic behind the control prefix', async () => {
		const key = '__live-presence:\0cursors:@t/acme/board';
		await redis.hset(key, 'c:u1', '1', 'd:u1', 'null');
		const store = createForgetStore({}, { redis });

		const untenanted = await store.purgeUser(null, 'u1');
		expect(untenanted.cursorTopics).toEqual([]);
		expect(untenanted.presenceTopics).toEqual([]);
		expect(untenanted.rowsAffected.presenceRoster).toBe(0);
		expect((await redis.hgetall(key))['c:u1']).toBe('1');

		const otherTenant = await store.purgeUser('other', 'u1');
		expect(otherTenant.cursorTopics).toEqual([]);
		expect((await redis.hgetall(key))['c:u1']).toBe('1');

		const scoped = await store.purgeUser('acme', 'u1');
		expect(scoped.cursorTopics).toEqual(['@t/acme/board']);
		expect(scoped.presenceTopics).toEqual([]);
		expect(scoped.rowsAffected.presenceRoster).toBe(2);
		expect(await redis.hgetall(key)).toEqual({});
	});

	it('does not report a roster that held no fields for the user', async () => {
		await redis.hset('__live-presence:room', 'c:u2', '1', 'd:u2', '{}');
		await redis.hset('__live-presence:\0cursors:board', 'c:u2', '1', 'd:u2', 'null');
		const res = await createForgetStore({}, { redis }).purgeUser(null, 'u1');
		expect(res.rowsAffected.presenceRoster).toBe(0);
		expect(res.presenceTopics).toEqual([]);
		expect(res.cursorTopics).toEqual([]);
	});

	it('reports only the rosters whose HDEL succeeded when a sibling roster fails', async () => {
		await redis.hset('__live-presence:okRoom', 'c:u1', '1', 'd:u1', '{}');
		await redis.hset('__live-presence:badRoom', 'c:u1', '1', 'd:u1', '{}');
		await redis.hset('__live-presence:\0cursors:okBoard', 'c:u1', '1', 'd:u1', 'null');
		await redis.hset('__live-presence:\0cursors:badBoard', 'c:u1', '1', 'd:u1', 'null');
		const raw = redis;
		const failing = new Set(['__live-presence:badRoom', '__live-presence:\0cursors:badBoard']);
		const wrap = {
			options: raw.options,
			scan: (...a) => raw.scan(...a),
			hdel: (key, ...fields) => failing.has(key)
				? Promise.reject(new Error('Connection is closed'))
				: raw.hdel(key, ...fields),
			hgetall: (...a) => raw.hgetall(...a),
			defineCommand(name, def) {
				raw.defineCommand(name, def);
				wrap[name] = (...args) => raw[name](...args);
			}
		};
		const err = await createForgetStore({}, { redis: wrap }).purgeUser(null, 'u1').then(
			() => { throw new Error('expected rejection'); },
			(e) => e
		);
		expect(err.message).toMatch(/incomplete/);
		expect(err.failures).toHaveLength(2);
		expect(err.presenceTopics).toEqual(['okRoom']);
		expect(err.cursorTopics).toEqual(['okBoard']);
		expect(err.partialCounts.presenceRoster).toBe(4);
		expect((await raw.hgetall('__live-presence:badRoom'))['c:u1']).toBe('1');
	});

	it('still runs the cluster legs when a composed store fails, then rejects', async () => {
		await seedOwnerRoom('room1', { o: 'u1', q: 2, 'j:u1': 1, 'j:u2': 2, 'n:u1': 1, 'n:u2': 1 });
		const bad = { async purgeUser() { throw new Error('redis down'); } };
		const store = createForgetStore({ bad }, { redis });

		await expect(store.purgeUser(null, 'u1')).rejects.toThrow(/incomplete/);
		// The eviction committed regardless: a retry finds the room already
		// handed off (in-script o check) and simply re-reports nothing for it.
		expect((await redis.hgetall('__live-room-owner:room1')).o).toBe('u2');
	});

	it('carries an already-committed succession on the error when a SIBLING room fails', async () => {
		// The partial-failure trap: roomA's eviction commits durably while
		// roomB's script hits a transient error (the class a cluster retries).
		// The whole erasure is signalled incomplete so the caller retries - but
		// the retry finds roomA already handed off and reports nothing for it, so
		// roomA's succession would never reach the wire unless the error itself
		// carries it. The realtime layer announces `err.ownerSuccessions`.
		await seedOwnerRoom('roomA', { o: 'u1', q: 2, 'j:u1': 1, 'j:u2': 2, 'n:u1': 1, 'n:u2': 1 });
		await seedOwnerRoom('roomB', { o: 'u1', q: 2, 'j:u1': 1, 'j:u3': 2, 'n:u1': 1, 'n:u3': 1 });
		await redis.hset('__live-presence:roomA', 'c:u1', '1', 'd:u1', '{}');
		await redis.hset('__live-presence:roomB', 'c:u1', '1', 'd:u1', '{}');
		const raw = redis;
		const failKey = '__live-room-owner:roomB';
		// Pass every command through to the mock EXCEPT the owner-eviction script
		// targeting roomB, which rejects with a transient connection error.
		const wrap = {
			options: raw.options,
			scan: (...a) => raw.scan(...a),
			hdel: (...a) => raw.hdel(...a),
			hgetall: (...a) => raw.hgetall(...a),
			defineCommand(name, def) {
				raw.defineCommand(name, def);
				wrap[name] = (numKeys, ...args) =>
					args[0] === failKey
						? Promise.reject(new Error('Connection is closed'))
						: raw[name](numKeys, ...args);
			}
		};
		const store = createForgetStore({}, { redis: wrap });

		const err = await store.purgeUser(null, 'u1').then(
			() => { throw new Error('expected rejection'); },
			(e) => e
		);
		expect(err.message).toMatch(/incomplete/);
		// The committed room's succession rides on the error for announcement...
		expect(err.ownerSuccessions).toEqual([{ topic: 'roomA', owner: 'u2', reason: 'succeeded' }]);
		expect(err.presenceTopics).toEqual(['roomA', 'roomB']);
		expect(err.cursorTopics).toEqual([]);
		expect(err.failures).toHaveLength(1); // roomB's transient error surfaced
		// ...roomA committed durably, roomB is untouched (a retry re-drives it).
		expect((await raw.hgetall('__live-room-owner:roomA')).o).toBe('u2');
		expect((await raw.hgetall('__live-room-owner:roomB')).o).toBe('u1');
	});

	it('sums a composed store sharing a built-in leg name instead of overwriting it', async () => {
		await seedOwnerRoom('room1', { o: 'u1', q: 1, 'j:u1': 1, 'n:u1': 1 });
		const composed = { async purgeUser() { return 5; } };
		const store = createForgetStore({ roomOwners: composed }, { redis });

		const res = await store.purgeUser(null, 'u1');
		expect(res.rowsAffected.roomOwners).toBe(6); // 5 composed + 1 evicted room
	});

	it.each([
		['a prefixed client wrapper', () => client],
		['a wrapper without a key builder', () => ({ redis })]
	])('erases rooms written through the raw client when given %s', async (_, given) => {
		await seedOwnerRoom('room1', { o: 'u1', q: 1, 'j:u1': 1, 'n:u1': 1 });
		await redis.hset('__live-presence:room1', 'c:u1', '1', 'd:u1', '{}');
		const store = createForgetStore({}, { redis: given() });
		const res = await store.purgeUser(null, 'u1');
		expect(res.ownerSuccessions).toEqual([{ topic: 'room1', owner: null, reason: 'vacated' }]);
		expect(res.presenceTopics).toEqual(['room1']);
		expect(await redis.exists('__live-presence:room1')).toBe(0);
	});

	it('rejects a non-redis option', () => {
		expect(() => createForgetStore({}, { redis: { not: 'redis' } })).toThrow(/ioredis/);
	});

	const families = ['__live-room-owner:', '__live-presence:', '__live-presence:\0cursors:'];
	async function seedNamespace(db, ns, topic) {
		await db.hset(ns + families[0] + topic, 'o', 'u1', 'j:u1', '1', 'j:u2', '2');
		for (const family of families.slice(1)) await db.hset(ns + family + topic, 'c:u1', '1', 'd:u1', '{}');
	}
	async function remains(db, ns, topic) {
		const owner = (await db.hget(ns + families[0] + topic, 'o')) === 'u1';
		const rosters = await Promise.all(families.slice(1).map((family) => db.hget(ns + family + topic, 'c:u1')));
		return [owner, ...rosters.map((count) => count === '1')];
	}
	const KEPT = [true, true, true], ERASED = [false, false, false];

	it.each(['app:', 'app*:', 'app[1]?\\:'])('erases the wrapper namespace %s and the unprefixed one, each owner change once', async (prefix) => {
		const wrapper = mockRedisClient(prefix);
		const db = wrapper.redis;
		const topic = '@t/team/board';
		for (const ns of [prefix, '', 'app2:']) await seedNamespace(db, ns, topic);
		// Only the unprefixed room can be live. It names another successor.
		await db.hset(families[0] + topic, 'j:u0', '0');
		const other = wrapper.key(families[1] + '@t/team2/board');
		await db.hset(other, 'c:u1', '1');
		const result = await createForgetStore({}, { redis: wrapper }).purgeUser('team', 'u1');
		expect(result).toEqual({
			rowsAffected: { roomOwners: 2, presenceRoster: 8 },
			ownerSuccessions: [{ topic, owner: 'u0', reason: 'succeeded' }],
			presenceTopics: [topic], cursorTopics: [topic]
		});
		expect(await db.hget(wrapper.key(families[0] + topic), 'o')).toBe('u2');
		expect(await db.hget(other, 'c:u1')).toBe('1');
		expect(await remains(db, prefix, topic)).toEqual(ERASED);
		expect(await remains(db, '', topic)).toEqual(ERASED);
		expect(await remains(db, 'app2:', topic)).toEqual(KEPT);
	});

	it('erases only the rooms of the writer handed over with the purge', async () => {
		const topic = 'board';
		const raw = (name) => name;
		// [client given to the store, writer handed over, namespace the writer uses]
		const layouts = [
			[client, client, 'app:'],
			[client, { redis, key: raw }, ''],
			[redis, client, 'app:'],
			[redis, { redis, key: raw }, '']
		];
		for (const [given, roomStore, written] of layouts) {
			for (const ns of ['app:', '', 'app2:']) await seedNamespace(redis, ns, topic);
			const received = [];
			const context = { signal: new AbortController().signal, roomStore };
			const store = createForgetStore({ own: { purgeUser(...args) { received.push(args); return 1; } } }, { redis: given });
			expect(await store.purgeUser(null, 'u1', { hard: true }, context)).toEqual({
				rowsAffected: { own: 1, roomOwners: 1, presenceRoster: 4 },
				ownerSuccessions: [{ topic, owner: 'u2', reason: 'succeeded' }],
				presenceTopics: [topic], cursorTopics: [topic]
			});
			expect(received).toEqual([[null, 'u1', { hard: true }, context]]);
			for (const ns of ['app:', '', 'app2:']) {
				expect(await remains(redis, ns, topic)).toEqual(ns === written ? ERASED : KEPT);
			}
		}
	});

	it('never announces the leftover room of another namespace, also when only a retry reaches it', async () => {
		await seedNamespace(redis, 'app:', 'board');
		await seedNamespace(redis, '', 'board');
		await redis.hset(families[0] + 'board', 'j:u0', '0');
		const scan = redis.scan.bind(redis);
		redis.scan = (cursor, match, pattern, ...rest) => pattern.startsWith('app:')
			? Promise.reject(new Error('LOADING')) : scan(cursor, match, pattern, ...rest);
		const store = createForgetStore({}, { redis: client });
		const error = await store.purgeUser(null, 'u1').catch((e) => e);
		expect(error.ownerSuccessions).toEqual([{ topic: 'board', owner: 'u0', reason: 'succeeded' }]);
		redis.scan = scan;
		const retried = await store.purgeUser(null, 'u1');
		expect(retried.rowsAffected).toEqual({ roomOwners: 1, presenceRoster: 4 });
		expect(retried.ownerSuccessions).toEqual([]);
		expect(await remains(redis, 'app:', 'board')).toEqual(ERASED);
	});

	it('never announces a leftover room when the unprefixed scan fails first', async () => {
		await seedNamespace(redis, 'app:', 'board');
		await seedNamespace(redis, '', 'board');
		await redis.hset(families[0] + 'board', 'j:u0', '0');
		const scan = redis.scan.bind(redis);
		redis.scan = (cursor, match, pattern, ...rest) => !pattern.startsWith('app:')
			? Promise.reject(new Error('LOADING')) : scan(cursor, match, pattern, ...rest);
		const store = createForgetStore({}, { redis: client });
		const error = await store.purgeUser(null, 'u1').catch((e) => e);
		expect(error.code).toBe('ERASURE_INCOMPLETE');
		expect(error.ownerSuccessions).toEqual([]);
		redis.scan = scan;
		const retried = await store.purgeUser(null, 'u1');
		expect(retried.ownerSuccessions).toEqual([{ topic: 'board', owner: 'u0', reason: 'succeeded' }]);
		expect(await remains(redis, '', 'board')).toEqual(ERASED);
		expect(await remains(redis, 'app:', 'board')).toEqual(ERASED);
	});

	it('never resurrects a leftover owner on retry after a live room was vacated', async () => {
		await seedNamespace(redis, 'app:', 'board');
		await redis.hset(families[0] + 'board', 'o', 'u1', 'j:u1', '1');
		const scan = redis.scan.bind(redis);
		redis.scan = (cursor, match, pattern, ...rest) => pattern.startsWith('app:')
			? Promise.reject(new Error('LOADING')) : scan(cursor, match, pattern, ...rest);
		const store = createForgetStore({}, { redis: client });
		const error = await store.purgeUser(null, 'u1').catch((e) => e);
		expect(error.code).toBe('ERASURE_INCOMPLETE');
		expect(error.ownerSuccessions).toEqual([{ topic: 'board', owner: null, reason: 'vacated' }]);
		redis.scan = scan;
		const retried = await store.purgeUser(null, 'u1');
		expect(retried.ownerSuccessions).toEqual([]);
		expect(await remains(redis, 'app:', 'board')).toEqual(ERASED);

		// NUL bytes in user ids or topic names must never collide in primary tracking.
		await seedNamespace(redis, 'app:', 'a\0b');
		await redis.hset(families[0] + 'a\0b', 'o', 'u1', 'j:u1', '1');
		await redis.hset('app:' + families[0] + 'b', 'o', 'u1\0a', 'j:u1\0a', '1', 'j:u2', '2');
		await redis.hset(families[0] + 'b', 'o', 'u1\0a', 'j:u1\0a', '1');
		redis.scan = (cursor, match, pattern, ...rest) => pattern.startsWith('app:')
			? Promise.reject(new Error('LOADING')) : scan(cursor, match, pattern, ...rest);
		await store.purgeUser(null, 'u1\0a').catch(() => {});
		await store.purgeUser(null, 'u1').catch(() => {});
		redis.scan = scan;
		// Clean retry for u1 must not disturb u1\0a's tracked vacated room.
		const nulU1 = await store.purgeUser(null, 'u1');
		expect(nulU1.ownerSuccessions).toEqual([]);
		const nulU1a = await store.purgeUser(null, 'u1\0a');
		expect(nulU1a.ownerSuccessions).toEqual([]);

		// Untouched primary rooms must not crowd out a vacated room from the LRU bound.
		await seedNamespace(redis, 'app:', 'crowded');
		await redis.hset(families[0] + 'crowded', 'o', 'u1', 'j:u1', '1');
		for (let i = 0; i < 4100; i++) {
			await redis.hset(families[0] + 'other-' + i, 'o', 'u2', 'j:u2', '1');
		}
		redis.scan = (cursor, match, pattern, ...rest) => pattern.startsWith('app:')
			? Promise.reject(new Error('LOADING')) : scan(cursor, match, pattern, ...rest);
		await store.purgeUser(null, 'u1').catch(() => {});
		redis.scan = scan;
		const afterCrowd = await store.purgeUser(null, 'u1');
		expect(afterCrowd.ownerSuccessions).toEqual([]);
	});

	it('isolates primary eviction tracking per user and clears stale entries on clean retry', async () => {
		// An interleaved purge for u2 must not clear u1's vacated primary suppression.
		await seedNamespace(redis, 'app:', 'board');
		await redis.hset(families[0] + 'board', 'o', 'u1', 'j:u1', '1');
		const scan = redis.scan.bind(redis);
		redis.scan = (cursor, match, pattern, ...rest) => pattern.startsWith('app:')
			? Promise.reject(new Error('LOADING')) : scan(cursor, match, pattern, ...rest);
		const store = createForgetStore({}, { redis: client });
		const err = await store.purgeUser(null, 'u1').catch((e) => e);
		expect(err.ownerSuccessions).toEqual([{ topic: 'board', owner: null, reason: 'vacated' }]);
		redis.scan = scan;
		// Unrelated user purge succeeds cleanly across both namespaces.
		await store.purgeUser(null, 'u2');
		// Retry for u1 still suppresses the leftover app: owner.
		const retried = await store.purgeUser(null, 'u1');
		expect(retried.ownerSuccessions).toEqual([]);
		expect(await remains(redis, 'app:', 'board')).toEqual(ERASED);

		// A primary room absent from secondary must not leave stale suppression after a clean retry.
		await redis.hset(families[0] + 'only-primary', 'o', 'u1', 'j:u1', '1');
		redis.scan = (cursor, match, pattern, ...rest) => pattern.startsWith('app:')
			? Promise.reject(new Error('LOADING')) : scan(cursor, match, pattern, ...rest);
		await store.purgeUser(null, 'u1').catch(() => {});
		redis.scan = scan;
		await store.purgeUser(null, 'u1');
		// Later legitimate secondary-only room for u1 (or u3) on the same topic still announces.
		await redis.hset('app:' + families[0] + 'only-primary', 'o', 'u1', 'j:u1', '1', 'j:u3', '2');
		const later = await store.purgeUser(null, 'u1');
		expect(later.ownerSuccessions).toEqual([{ topic: 'only-primary', owner: 'u3', reason: 'succeeded' }]);
	});

	it.each([
		['throws', () => { throw new Error('no prefix yet'); }],
		['does not prepend', (name) => '{' + name + '}'],
		['returns no string', () => undefined]
	])('reports the rooms as failed and still erases the stores when the writer key builder %s', async (_, key) => {
		const store = createForgetStore({ own: { purgeUser: () => 3 } }, { redis });
		const error = await store.purgeUser(null, 'u1', undefined, { roomStore: { redis, key } }).catch((e) => e);
		expect(error).toMatchObject({ code: 'ERASURE_INCOMPLETE', failedStores: ['roomOwners', 'presenceRoster'], partialCounts: { own: 3 } });
	});

	it('falls back to its own client when the writer handed over cannot be scanned', async () => {
		await seedNamespace(redis, '', 'board');
		const store = createForgetStore({}, { redis });
		const result = await store.purgeUser(null, 'u1', undefined, { roomStore: { redis: {}, key: (name) => name } });
		expect(result.rowsAffected).toEqual({ roomOwners: 1, presenceRoster: 4 });
		expect(await remains(redis, '', 'board')).toEqual(ERASED);
	});

	it('leaves the plain breakdown alone when the store has no Redis client', async () => {
		await seedNamespace(redis, 'app:', 'board');
		const store = createForgetStore({ own: { purgeUser: () => 2 } });
		expect(await store.purgeUser(null, 'u1', undefined, { roomStore: client })).toEqual({ own: 2 });
		expect(await remains(redis, 'app:', 'board')).toEqual(KEPT);
	});

	it('reports a failed namespace and keeps what the other one erased', async () => {
		await seedNamespace(redis, 'app:', 'board');
		await seedNamespace(redis, '', 'board');
		const scan = redis.scan.bind(redis);
		redis.scan = (cursor, match, pattern, ...rest) => pattern.startsWith('app:')
			? Promise.reject(new Error('LOADING')) : scan(cursor, match, pattern, ...rest);
		const error = await createForgetStore({}, { redis: client }).purgeUser(null, 'u1').catch((e) => e);
		expect(error).toMatchObject({
			code: 'ERASURE_INCOMPLETE', failedStores: ['roomOwners', 'presenceRoster'],
			partialCounts: { roomOwners: 1, presenceRoster: 4 },
			ownerSuccessions: [{ topic: 'board', owner: 'u2', reason: 'succeeded' }], presenceTopics: ['board']
		});
		expect(await remains(redis, '', 'board')).toEqual(ERASED);
	});

	it.each(['', 'app:'])('combines ioredis keyPrefix with wrapper prefix "%s" exactly once', async (appPrefix) => {
		// An app ioredis constructed with { keyPrefix } prepends it to command
		// keys transparently but NOT to SCAN patterns, and SCAN returns raw
		// (prefixed) keys. This stand-in reproduces exactly that contract over
		// the mock so the store's prefix handling is pinned.
		const prefix = 'p*:';
		const raw = redis;
		const wrap = {
			options: { keyPrefix: prefix },
			scan: (...a) => raw.scan(...a),
			hdel: (k, ...f) => raw.hdel(prefix + k, ...f),
			defineCommand(name, def) {
				raw.defineCommand('kp' + name, def);
				wrap[name] = (numKeys, ...args) => {
					const keys = args.slice(0, numKeys).map((k) => prefix + k);
					return raw['kp' + name](numKeys, ...keys, ...args.slice(numKeys));
				};
			}
		};
		const owner = prefix + appPrefix + '__live-room-owner:room1';
		await raw.hset(owner, 'o', 'u1', 'q', '2', 'j:u1', '1', 'j:u2', '2', 'n:u1', '1', 'n:u2', '1');
		await raw.hset(prefix + appPrefix + '__live-presence:room1', 'c:u1', '1', 'd:u1', '{}');
		await raw.hset('px:' + appPrefix + '__live-presence:room1', 'c:u1', '1');

		const store = createForgetStore({}, { redis: appPrefix ? { redis: wrap, key: client.key } : wrap });
		const res = await store.purgeUser(null, 'u1');
		expect(res.ownerSuccessions).toEqual([{ topic: 'room1', owner: 'u2', reason: 'succeeded' }]);
		expect(res.rowsAffected.presenceRoster).toBe(2);
		expect((await raw.hgetall(owner)).o).toBe('u2');
	});

	it('returns an empty erasure envelope for an empty userId with Redis configured', async () => {
		await seedOwnerRoom('room1', { o: 'u1', q: 1, 'j:u1': 1, 'n:u1': 1 });
		const store = createForgetStore({}, { redis });
		expect(await store.purgeUser(null, '')).toEqual({
			rowsAffected: {}, ownerSuccessions: [], presenceTopics: [], cursorTopics: []
		});
		expect((await redis.hgetall('__live-room-owner:room1')).o).toBe('u1');
	});
});

describe('connection registry purgeUser', () => {
	let client; let platform; let registry;

	beforeEach(() => {
		client = mockRedisClient('app:');
		platform = mockPlatform();
		registry = createConnectionRegistry(client, {
			identify: (ws) => ws.getUserData()?.userId,
			heartbeat: 60000,
			ttlSeconds: 90
		});
	});

	afterEach(async () => { await registry.destroy(); });

	it('deletes the durable row + clears the in-memory maps, unconditionally', async () => {
		const ws = wsWithSession({ userId: 'u-1' }, 'sess-1');
		await registry.hooks.open(ws, { platform });
		expect(registry.size()).toBe(1);
		expect(await registry.lookup('u-1')).not.toBeNull();

		const n = await registry.purgeUser(null, 'u-1');
		expect(n).toBe(1); // conns:{u-1} removed
		expect(registry.size()).toBe(0);
		expect(await registry.lookup('u-1')).toBeNull();
	});

	it('is a no-op count for a user that was never registered', async () => {
		expect(await registry.purgeUser(null, 'ghost')).toBe(0);
		expect(await registry.purgeUser(null, '')).toBe(0);
	});

	it('purges a user this instance does not own (unconditional, not ownership-gated)', async () => {
		// Simulate a row owned by another instance: write conns:{u-2} directly.
		const otherKey = client.key('conns:u-2');
		await client.redis.hset(otherKey, 'instanceId', 'other-instance', 'sessionId', 's', 'ts', 1);
		const n = await registry.purgeUser(null, 'u-2');
		expect(n).toBe(1); // deleted despite not being ours
	});
});

describe('redis idempotency purgeUser', () => {
	let client; let store;

	beforeEach(() => {
		client = mockRedisClient('test:');
		store = createIdempotencyStore(client);
	});

	it('erases a user cached results via the byuser index so a re-acquire is fresh', async () => {
		const slot = await store.acquire('key-1', undefined, { user: 'u-1', tenant: 't1' });
		await slot.commit({ ok: 1 });
		const hit = await store.acquire('key-1');
		expect(hit.result).toEqual({ ok: 1 }); // cached

		const n = await store.purgeUser('t1', 'u-1');
		expect(n).toBe(1);

		const fresh = await store.acquire('key-1');
		expect(fresh.acquired).toBe(true); // erased -> re-runs
	});

	it('does not erase another user/tenant entries', async () => {
		const a = await store.acquire('ka', undefined, { user: 'u-1', tenant: 't1' });
		await a.commit({ v: 'a' });
		const b = await store.acquire('kb', undefined, { user: 'u-2', tenant: 't1' });
		await b.commit({ v: 'b' });

		await store.purgeUser('t1', 'u-1');
		const stillCached = await store.acquire('kb');
		expect(stillCached.result).toEqual({ v: 'b' });
	});

	it('is a no-op for an unindexed / anonymous user', async () => {
		const a = await store.acquire('k-anon'); // no meta -> not indexed
		await a.commit({ v: 1 });
		expect(await store.purgeUser('t1', 'nobody')).toBe(0);
		const stillCached = await store.acquire('k-anon');
		expect(stillCached.result).toEqual({ v: 1 });
	});

	it('purging one tenant leaves the same user in another tenant intact', async () => {
		const a = await store.acquire('ka', undefined, { user: 'u-1', tenant: 't1' });
		await a.commit({ v: 'a' });
		const b = await store.acquire('kb', undefined, { user: 'u-1', tenant: 't2' });
		await b.commit({ v: 'b' });

		expect(await store.purgeUser('t1', 'u-1')).toBe(1);
		expect((await store.acquire('kb')).result).toEqual({ v: 'b' }); // t2 untouched
		expect((await store.acquire('ka')).acquired).toBe(true); // t1 erased -> re-runs
	});
});

describe('redis idempotency byuser index field TTL', () => {
	it('bounds each index field to the pending plus cache lifetime (per-field TTL, Redis 7.4+)', async () => {
		const client = mockRedisClient('test:');
		const store = createIdempotencyStore(client, { ttlSeconds: 100 });
		const slot = await store.acquire('k1', undefined, { user: 'u-1', tenant: 't1' });
		await slot.commit({ ok: 1 });

		const idxKey = client.key('idem:byuser:v2\0t1\0u-1');
		const owner = (await client.redis.hkeys(idxKey)).find(field => field.startsWith('__idem_pending__:'));
		const [ttlMs] = await client.redis.hpttl(idxKey, 'FIELDS', 1, owner);
		expect(ttlMs).toBeGreaterThan(0);
		expect(ttlMs).toBeLessThanOrEqual(160 * 1000);
	});

	it('falls back to a whole-key TTL on a pre-7.4 server, and purge still works', async () => {
		const client = mockRedisClient('test:');
		client.redis._info = '# Server\nredis_version:6.2.0\n';
		const store = createIdempotencyStore(client, { ttlSeconds: 100 });
		const slot = await store.acquire('k1', undefined, { user: 'u-1', tenant: 't1' });
		await slot.commit({ ok: 1 });

		const idxKey = client.key('idem:byuser:v2\0t1\0u-1');
		const owner = (await client.redis.hkeys(idxKey)).find(field => field.startsWith('__idem_pending__:'));
		const [ttlMs] = await client.redis.hpttl(idxKey, 'FIELDS', 1, owner);
		expect(ttlMs).toBe(-1); // field present, no per-field TTL (whole-key EXPIRE path)
		expect(await store.purgeUser('t1', 'u-1')).toBe(1);
	});

	it('uses per-field TTL on Valkey 9.0+ and the whole-key fallback below Valkey 9', async () => {
		const modern = mockRedisClient('test:');
		modern.redis._info = '# Server\nredis_version:7.2.4\nserver_name:valkey\nvalkey_version:9.0.0\n';
		const storeModern = createIdempotencyStore(modern, { ttlSeconds: 100 });
		const s1 = await storeModern.acquire('k', undefined, { user: 'u', tenant: 't' });
		await s1.commit(1);
		const modernIndex = modern.key('idem:byuser:v2\0t\0u');
		const modernOwner = (await modern.redis.hkeys(modernIndex)).find(field => field.startsWith('__idem_pending__:'));
		const [modernTtl] = await modern.redis.hpttl(modernIndex, 'FIELDS', 1, modernOwner);
		expect(modernTtl).toBeGreaterThan(0);

		const old = mockRedisClient('test:');
		old.redis._info = '# Server\nredis_version:7.2.4\nserver_name:valkey\nvalkey_version:8.1.0\n';
		const storeOld = createIdempotencyStore(old, { ttlSeconds: 100 });
		const s2 = await storeOld.acquire('k', undefined, { user: 'u', tenant: 't' });
		await s2.commit(1);
		const oldIndex = old.key('idem:byuser:v2\0t\0u');
		const oldOwner = (await old.redis.hkeys(oldIndex)).find(field => field.startsWith('__idem_pending__:'));
		const [oldTtl] = await old.redis.hpttl(oldIndex, 'FIELDS', 1, oldOwner);
		expect(oldTtl).toBe(-1);
		expect(await storeOld.purgeUser('t', 'u')).toBe(1); // fallback path still purgeable
	});
});

describe('redis presence purgeUser', () => {
	it('removes a user from every topic across the cluster, leaving others intact', async () => {
		const client = mockRedisClient('test:');
		const platform = mockPlatform();
		const presence = createPresence(client, { key: 'id', select: (u) => ({ id: u.id, name: u.name }), heartbeat: 60000, ttlSeconds: 180 });
		await presence.join(mockWs({ id: 'u1', name: 'A' }), 'room', platform);
		await presence.join(mockWs({ id: 'u1', name: 'A' }), 'room2', platform);
		await presence.join(mockWs({ id: 'u2', name: 'B' }), 'room', platform);

		const n = await presence.purgeUser(null, 'u1');
		expect(n).toBe(2); // room + room2

		expect((await presence.list('room')).map((d) => d.id)).toEqual(['u2']);
		expect(await presence.list('room2')).toEqual([]);
		presence.destroy();
	});

	it('is a no-op for an absent user', async () => {
		const client = mockRedisClient('test:');
		const presence = createPresence(client, { key: 'id', select: (u) => ({ id: u.id }), heartbeat: 60000, ttlSeconds: 180 });
		expect(await presence.purgeUser(null, 'ghost')).toBe(0);
		presence.destroy();
	});

	it('erases literal glob characters in the user id without widening the scan', async () => {
		const client = mockRedisClient('test:');
		const platform = mockPlatform();
		const presence = createPresence(client, { key: 'id', select: (u) => ({ id: u.id }), heartbeat: 60000, ttlSeconds: 180 });
		await presence.join(mockWs({ id: 'u1' }), 'room', platform);
		await presence.join(mockWs({ id: 'u2' }), 'room2', platform);

		for (const id of ['*', 'u?', 'u[1]', 'u]', 'u\\x']) {
			await presence.join(mockWs({ id }), 'room', platform);
			expect(await presence.purgeUser(null, id)).toBe(1);
		}
		await expect(presence.purgeUser(null, 'u\0x')).rejects.toThrow(/NUL/);
		expect((await presence.list('room')).map((d) => d.id)).toEqual(['u1']);
		expect((await presence.list('room2')).map((d) => d.id)).toEqual(['u2']);
		presence.destroy();
	});

	it('removes all local tabs from the index without disturbing other roles', async () => {
		const tracker = createPresence(mockRedisClient('purge:'));
		const p = mockPlatform();
		const first = mockWs({ id: 'alice' }), second = mockWs({ id: 'alice' });
		try {
			await tracker.join(first, 'room', p);
			await tracker.join(second, 'room', p);
			await tracker.sync(second, 'room', p);
			await tracker.join(first, '@t/other/room', p);
			await tracker.join(mockWs({ id: 'bob' }), 'room', p);
			expect(await tracker.purgeUser(null, 'alice')).toBe(1);
			expect(tracker._consistencyAuditor.runOnce()).toEqual([]);
			expect(first.isSubscribed('__presence:room')).toBe(false);
			expect(second.isSubscribed('__presence:room')).toBe(true);
			expect(first.isSubscribed('__presence:@t/other/room')).toBe(true);
			expect(tracker.metrics().totalOnline).toBe(2);
			await tracker.join(mockWs({ id: 'alice' }), 'room', p);
			await tracker.hooks.close(first, { platform: p });
			await tracker.hooks.close(second, { platform: p });
			expect((await tracker.list('room')).map(user => user.id).sort()).toEqual(['alice', 'bob']);
			expect(tracker._consistencyAuditor.runOnce()).toEqual([]);
		} finally { tracker.destroy(); }
	});

	it('purges a user whose topic has a live sync observer (observer refcount is topic->number, not per-user)', async () => {
		const client = mockRedisClient('test:');
		const platform = mockPlatform();
		const presence = createPresence(client, { key: 'id', select: (u) => ({ id: u.id }), heartbeat: 60000, ttlSeconds: 180 });
		await presence.join(mockWs({ id: 'u1' }), 'room', platform);
		await presence.sync(mockWs({ id: 'watcher' }), 'room', platform);

		const n = await presence.purgeUser(null, 'u1');
		expect(n).toBe(1);
		expect(await presence.list('room')).toEqual([]);

		// The observer's cross-instance subscription survives the purge: a
		// fresh join on the same topic must still reach the tap channel.
		await presence.join(mockWs({ id: 'u2' }), 'room', platform);
		expect((await presence.list('room')).map((d) => d.id)).toEqual(['u2']);
		presence.destroy();
	});
});

describe('redis cursor purgeUser', () => {
	it('removes a user cursors across topics, matching value.user.id', async () => {
		const client = mockRedisClient('test:');
		const platform = mockPlatform();
		const c = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, select: (u) => ({ id: u.id, name: u.name }) });
		c.update(mockWs({ id: 'u1', name: 'A' }), 'canvas', { x: 1 }, platform);
		c.update(mockWs({ id: 'u1', name: 'A' }), 'board', { x: 2 }, platform);
		c.update(mockWs({ id: 'u2', name: 'B' }), 'canvas', { x: 3 }, platform);
		await new Promise((r) => setTimeout(r, 0)); // let the immediate snapshot writes land

		const n = await c.purgeUser(null, 'u1');
		expect(n).toBe(2); // canvas + board

		expect((await c.list('canvas')).map((e) => e.user.id)).toEqual(['u2']);
		expect(await c.list('board')).toEqual([]);
		c.destroy();
	});

	it('is a no-op for an absent user', async () => {
		const client = mockRedisClient('test:');
		const c = createCursor(client, { snapshotIntervalMs: 0, select: (u) => ({ id: u.id }) });
		expect(await c.purgeUser(null, 'ghost')).toBe(0);
		c.destroy();
	});
});

describe('redis session purgeUser', () => {
	it('revokes every session a user holds via the forgetUserId extractor', async () => {
		const client = mockRedisClient('app:');
		const session = createDistributedSession(client, { forgetUserId: (d) => d && d.userId });
		await session.set('tok-1', { userId: 'u1', n: 1 });
		await session.set('tok-2', { userId: 'u1', n: 2 });
		await session.set('tok-3', { userId: 'u2' });

		const n = await session.purgeUser(null, 'u1');
		expect(n).toBe(2);
		expect(await session.get('tok-1')).toBeNull();
		expect(await session.get('tok-2')).toBeNull();
		expect(await session.get('tok-3')).toEqual({ userId: 'u2' });
	});

	it('is a no-op when no forgetUserId extractor is configured', async () => {
		const client = mockRedisClient('app:');
		const session = createDistributedSession(client);
		await session.set('tok', { userId: 'u1' });
		expect(await session.purgeUser(null, 'u1')).toBe(0);
		expect(await session.get('tok')).toEqual({ userId: 'u1' });
	});
});

describe('redis session byuser index field TTL', () => {
	const extractor = (d) => d && d.userId;
	const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

	it('bounds each index field to its own session lifetime (per-field TTL, Redis 7.4+)', async () => {
		const client = mockRedisClient('app:');
		const session = createDistributedSession(client, { forgetUserId: extractor, ttlMs: 10000 });
		await session.set('tok-1', { userId: 'u1' });

		// The field outlives its record by a fixed minute: it is written first,
		// so it must not lapse before a record written moments later.
		const [ttlMs] = await client.redis.hpttl(client.key('sess:byuser:u1'), 'FIELDS', 1, 'tok-1');
		expect(ttlMs).toBeGreaterThan(10000);
		expect(ttlMs).toBeLessThanOrEqual(10000 + 60000);
	});

	it('falls back to a whole-key TTL on a pre-7.4 server, and purge still works', async () => {
		const client = mockRedisClient('app:');
		client.redis._info = '# Server\nredis_version:6.2.0\n';
		const session = createDistributedSession(client, { forgetUserId: extractor, ttlMs: 10000 });
		await session.set('tok', { userId: 'u1' });

		const [ttlMs] = await client.redis.hpttl(client.key('sess:byuser:u1'), 'FIELDS', 1, 'tok');
		expect(ttlMs).toBe(-1); // field present, no per-field TTL (whole-key PEXPIRE path)
		expect(await session.purgeUser(null, 'u1')).toBe(1);
	});

	it('uses per-field TTL on Valkey 9.0+ and the whole-key fallback below Valkey 9', async () => {
		const modern = mockRedisClient('app:');
		modern.redis._info = '# Server\nredis_version:7.2.4\nserver_name:valkey\nvalkey_version:9.0.0\n';
		const sessModern = createDistributedSession(modern, { forgetUserId: extractor, ttlMs: 10000 });
		await sessModern.set('tok', { userId: 'u1' });
		const [modernTtl] = await modern.redis.hpttl(modern.key('sess:byuser:u1'), 'FIELDS', 1, 'tok');
		expect(modernTtl).toBeGreaterThan(0);

		const old = mockRedisClient('app:');
		old.redis._info = '# Server\nredis_version:7.2.4\nserver_name:valkey\nvalkey_version:8.1.0\n';
		const sessOld = createDistributedSession(old, { forgetUserId: extractor, ttlMs: 10000 });
		await sessOld.set('tok', { userId: 'u1' });
		const [oldTtl] = await old.redis.hpttl(old.key('sess:byuser:u1'), 'FIELDS', 1, 'tok');
		expect(oldTtl).toBe(-1);
		expect(await sessOld.purgeUser(null, 'u1')).toBe(1);
	});

	it('touch slides the index field with the record, so a touch-kept session stays purgeable', async () => {
		const client = mockRedisClient('app:');
		const session = createDistributedSession(client, { forgetUserId: extractor, ttlMs: 10000 });
		await session.set('tok', { userId: 'u1' });
		await sleep(150);

		expect(await session.touch('tok')).toBe(true);
		const [ttlMs] = await client.redis.hpttl(client.key('sess:byuser:u1'), 'FIELDS', 1, 'tok');
		expect(ttlMs).toBeGreaterThan(69900); // re-armed by touch, not decayed since set
		expect(await session.purgeUser(null, 'u1')).toBe(1);
	});

	it('touch derives the user through a lifecycle record wrapper', async () => {
		const client = mockRedisClient('app:');
		const session = createDistributedSession(client, { forgetUserId: extractor, ttlMs: 10000 });
		const token = await session.create({ userId: 'u1' });
		await sleep(150);

		expect(await session.touch(token)).toBe(true);
		const [ttlMs] = await client.redis.hpttl(client.key('sess:byuser:u1'), 'FIELDS', 1, token);
		expect(ttlMs).toBeGreaterThan(69900);
	});

	it('touch slides the index for raw data that collides with the lifecycle {d,c} shape', async () => {
		const client = mockRedisClient('app:');
		const session = createDistributedSession(client, { forgetUserId: extractor, ttlMs: 10000 });
		// Raw-layer data that happens to carry top-level `d` and `c` keys. A shape
		// guess misreads it as a lifecycle wrapper, indexes the wrong payload, and
		// lets the record outlive its index field - a purgeUser escape.
		await session.set('tok', { d: 'last-seen', c: 7, userId: 'u1' });
		await sleep(150);

		expect(await session.touch('tok')).toBe(true);
		const [ttlMs] = await client.redis.hpttl(client.key('sess:byuser:u1'), 'FIELDS', 1, 'tok');
		expect(ttlMs).toBeGreaterThan(69900); // re-armed by touch despite the {d,c} collision
		expect(await session.purgeUser(null, 'u1')).toBe(1);
	});

	it('a sliding get refreshes the index field along with the record', async () => {
		const client = mockRedisClient('app:');
		const session = createDistributedSession(client, { forgetUserId: extractor, ttlMs: 10000 });
		await session.set('tok', { userId: 'u1' });
		await sleep(150);

		expect(await session.get('tok')).toEqual({ userId: 'u1' });
		const [ttlMs] = await client.redis.hpttl(client.key('sess:byuser:u1'), 'FIELDS', 1, 'tok');
		expect(ttlMs).toBeGreaterThan(69900);
	});

	it('refreshOnGet: false leaves the index field decaying on reads', async () => {
		const client = mockRedisClient('app:');
		const session = createDistributedSession(client, { forgetUserId: extractor, ttlMs: 10000, refreshOnGet: false });
		await session.set('tok', { userId: 'u1' });
		await sleep(150);

		expect(await session.get('tok')).toEqual({ userId: 'u1' });
		const [ttlMs] = await client.redis.hpttl(client.key('sess:byuser:u1'), 'FIELDS', 1, 'tok');
		expect(ttlMs).toBeLessThanOrEqual(69900); // read did not re-arm the field
	});

	it('a lifecycle load (withHooks upgrade) refreshes the index field', async () => {
		const client = mockRedisClient('app:');
		const session = createDistributedSession(client, {
			forgetUserId: extractor,
			identify: (ctx) => ctx.token,
			ttlMs: 10000
		});
		const token = await session.create({ userId: 'u1' });
		await sleep(150);

		const hooks = session.withHooks();
		const userData = await hooks.upgrade({ token });
		expect(userData).toBeTruthy();
		const [ttlMs] = await client.redis.hpttl(client.key('sess:byuser:u1'), 'FIELDS', 1, token);
		expect(ttlMs).toBeGreaterThan(69900);
	});
});

describe('redis dead-letter purgeUser', () => {
	it('drops a user records via the forgetUserId extractor (scan at purge)', async () => {
		const client = mockRedisClient('test:');
		const dlq = createDeadLetter(client, { forgetUserId: (rec) => rec.data && rec.data.userId });
		await dlq.add({ webhookId: 'w1', topic: 't', event: 'e', data: { userId: 'u1' }, attempts: 1, error: 'x', failedAt: 100 });
		await dlq.add({ webhookId: 'w2', topic: 't', event: 'e', data: { userId: 'u2' }, attempts: 1, error: 'x', failedAt: 101 });
		expect(await dlq.count()).toBe(2);

		expect(await dlq.purgeUser(null, 'u1')).toBe(1);
		expect(await dlq.count()).toBe(1);
		expect((await dlq.list())[0].data.userId).toBe('u2');
	});

	it('is a no-op without a forgetUserId extractor', async () => {
		const client = mockRedisClient('test:');
		const dlq = createDeadLetter(client);
		await dlq.add({ webhookId: 'w', topic: 't', event: 'e', data: { userId: 'u1' }, attempts: 1, error: 'x', failedAt: 1 });
		expect(await dlq.purgeUser(null, 'u1')).toBe(0);
		expect(await dlq.count()).toBe(1);
	});
});

describe('redis replay purgeUser (sorted-set)', () => {
	it('drops a user buffered events across topics', async () => {
		const client = mockRedisClient('test:');
		const platform = mockPlatform();
		const replay = createReplay(client, { forgetUserId: ({ data }) => data && data.userId });
		await replay.publish(platform, 'room', 'msg', { userId: 'u1', x: 1 });
		await replay.publish(platform, 'room', 'msg', { userId: 'u2', x: 2 });
		await replay.publish(platform, 'board', 'msg', { userId: 'u1', x: 3 });

		expect(await replay.purgeUser(null, 'u1')).toBe(2);
		expect((await replay.since('room', 0)).map((e) => e.data.userId)).toEqual(['u2']);
		expect(await replay.since('board', 0)).toEqual([]);
	});

	it('erases only the named tenant, not every tenant with that user id', async () => {
		const client = mockRedisClient('test:');
		const platform = mockPlatform();
		const replay = createReplay(client, { forgetUserId: ({ data }) => data && data.userId });
		// Tenancy rides the wire topic as `@t/<tenantId>/<topic>` - the scope the
		// room-owner and presence-roster legs of the SAME purge already apply.
		// Matching on user id alone honoured the tenant argument nowhere.
		await replay.publish(platform, '@t/acme/room', 'msg', { userId: 'u1', x: 1 });
		await replay.publish(platform, '@t/globex/room', 'msg', { userId: 'u1', x: 2 });
		await replay.publish(platform, 'room', 'msg', { userId: 'u1', x: 3 });

		expect(await replay.purgeUser('acme', 'u1')).toBe(1);
		expect(await replay.since('@t/acme/room', 0)).toEqual([]);
		expect((await replay.since('@t/globex/room', 0)).map((e) => e.data.x)).toEqual([2]);
		expect((await replay.since('room', 0)).map((e) => e.data.x)).toEqual([3]);

		// The untenanted scope reaches the unprefixed topic only.
		expect(await replay.purgeUser(null, 'u1')).toBe(1);
		expect(await replay.since('room', 0)).toEqual([]);
		expect((await replay.since('@t/globex/room', 0)).map((e) => e.data.x)).toEqual([2]);
	});
});

describe('redis ratelimit purgeUser', () => {
	it('clears a user-keyed bucket; a no-op when keyBy is not the userId', async () => {
		const client = mockRedisClient('test:');
		const byUser = createRateLimit(client, { points: 5, interval: 1000, keyBy: (ws) => ws.getUserData().userId });
		const ws = { getUserData: () => ({ userId: 'u-1' }) };
		await byUser.consume(ws); // seeds the 'u-1' bucket
		expect(await byUser.purgeUser(null, 'u-1')).toBe(1);
		expect(await byUser.purgeUser(null, 'u-1')).toBe(0); // already gone

		// ip-keyed limiter: a per-user purge cannot address the bucket -> no-op.
		const byIp = createRateLimit(client, { points: 5, interval: 1000 });
		expect(await byIp.purgeUser(null, 'u-1')).toBe(0);
	});
});
