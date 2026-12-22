/**
 * Integration test for createForgetStore's cluster-wide room-owner force-evict
 * and presence-roster erasure against a real Redis 7 server.
 *
 * The realtime layer writes `__live-room-owner:<topic>` and
 * `__live-presence:<topic>` hashes through a raw or wrapped `platform.redis`
 * client. This suite seeds them the same way - standing in for rooms whose
 * members joined through OTHER instances - and proves the real SCAN
 * enumeration, the real Lua eviction (atomic HDEL + in-script ownership check
 * + successor pick), and the real EXPIRE refresh that the in-memory mock can
 * only approximate. Runs against standalone and, via the mirror config, a real
 * Redis Cluster (the eviction script is single-key, so no hash tag is needed).
 */
import { describe, it, expect, vi, beforeAll, beforeEach, afterAll } from 'vitest';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { createForgetStore } from '../../../src/shared/forget-store.js';

describe('createForgetStore cluster owner eviction (integration)', () => {
	let client;
	let redis;
	let store;

	beforeAll(() => {
		client = createBackendClient({ keyPrefix: 'inttest-forget-owner:' });
		redis = client.redis;
		store = createForgetStore({}, { redis });
	});

	beforeEach(async () => {
		// Raw platform clients write outside the wrapper's key prefix.
		await resetBackendKeys(client);
		await resetBackendKeys(client, '__live-room-owner:*');
		await resetBackendKeys(client, '__live-presence:*');
	});

	afterAll(async () => { if (client) await client.quit?.(); });

	async function seedOwnerRoom(topic, fields) {
		for (const [f, v] of Object.entries(fields)) {
			await redis.hset('__live-room-owner:' + topic, f, String(v));
		}
	}

	// Two applications share one backend, and each layout puts a raw or wrapped
	// client on platform.redis. `written` is the namespace that client writes.
	const families = ['__live-room-owner:', '__live-presence:', '__live-presence:\0cursors:'];
	const other = 'inttest-forget-other:';
	const namespaces = () => [client.key(''), '', other];
	async function seedEverywhere(topic) {
		for (const ns of namespaces()) {
			await redis.hset(ns + families[0] + topic, 'o', 'u1', 'j:u1', '1', 'j:u2', '2');
			for (const family of families.slice(1)) await redis.hset(ns + family + topic, 'c:u1', '1', 'd:u1', '{}');
		}
	}
	async function kept(ns, topic) {
		return (await redis.hget(ns + families[0] + topic, 'o')) === 'u1'
			&& (await redis.exists(ns + families[1] + topic)) === 1
			&& (await redis.exists(ns + families[2] + topic)) === 1;
	}

	it('sweeps the wrapped and the unprefixed rooms when the writer is unknown', async () => {
		const topic = '@t/team/board';
		await resetBackendKeys(client, other + '*');
		await seedEverywhere(topic);
		const result = await createForgetStore({}, { redis: client }).purgeUser('team', 'u1');
		expect(result).toEqual({
			rowsAffected: { roomOwners: 2, presenceRoster: 8 },
			ownerSuccessions: [{ topic, owner: 'u2', reason: 'succeeded' }],
			presenceTopics: [topic], cursorTopics: [topic]
		});
		for (const ns of [client.key(''), '']) {
			expect(await redis.hget(ns + families[0] + topic, 'o')).toBe('u2');
			expect(await redis.exists(ns + families[1] + topic)).toBe(0);
			expect(await redis.exists(ns + families[2] + topic)).toBe(0);
		}
		expect(await kept(other, topic)).toBe(true);
	});

	it('erases only the rooms of the writer handed over, whatever client the store was given', async () => {
		const topic = '@t/team/board';
		const raw = { redis, key: (name) => name };
		for (const [given, roomStore, written] of [
			[client, client, client.key('')], [client, raw, ''], [redis, client, client.key('')], [redis, raw, '']
		]) {
			await seedEverywhere(topic);
			const result = await createForgetStore({}, { redis: given }).purgeUser('team', 'u1', undefined, { roomStore });
			expect(result.rowsAffected).toEqual({ roomOwners: 1, presenceRoster: 4 });
			expect(result.ownerSuccessions).toEqual([{ topic, owner: 'u2', reason: 'succeeded' }]);
			for (const ns of namespaces()) expect(await kept(ns, topic)).toBe(ns !== written);
		}
		await resetBackendKeys(client, other + '*');
	});

	it('evicts a remotely-owned room via the real Lua: successor, membership removal, TTL refresh', async () => {
		await seedOwnerRoom('room1', { o: 'u1', q: 3, 'j:u1': 1, 'j:u2': 2, 'j:u3': 3, 'n:u1': 1, 'n:u2': 1, 'n:u3': 1 });
		// A room the user never joined: must come back untouched, TTL included.
		await seedOwnerRoom('other', { o: 'x', q: 1, 'j:x': 1, 'n:x': 1 });

		const res = await store.purgeUser(null, 'u1');
		expect(res.ownerSuccessions).toEqual([{ topic: 'room1', owner: 'u2', reason: 'succeeded' }]);
		expect(res.rowsAffected.roomOwners).toBe(1);

		const h = await redis.hgetall('__live-room-owner:room1');
		expect(h.o).toBe('u2');
		expect(h['j:u1']).toBeUndefined();
		expect(h['n:u1']).toBeUndefined();
		expect(h['j:u3']).toBe('3');

		// The eviction script refreshes the same idle TTL the realtime join/leave
		// transitions apply on the touched hash; an untouched room keeps its
		// (absent) expiry exactly as it was.
		expect(await redis.ttl('__live-room-owner:room1')).toBeGreaterThan(0);
		expect(await redis.ttl('__live-room-owner:other')).toBe(-1);
	});

	it('finds an untenanted id that starts with @ under its escaped name in a shared room', async () => {
		// Tenant b's user 'ann', and the untenanted user who chose that name.
		const ann = '@t/b/ann', named = '__auth_@t/b/ann';
		await seedOwnerRoom('@s/hall', { o: named, q: 3, ['j:' + named]: 1, ['j:' + ann]: 2, 'j:bob': 3 });
		for (const family of families.slice(1)) {
			for (const member of [ann, named, 'bob']) await redis.hset(family + '@s/hall', 'c:' + member, '1', 'd:' + member, '{}');
		}
		const members = async (family) => (await redis.hkeys(family + '@s/hall')).filter((f) => /^[jc]:/.test(f)).map((f) => f.slice(2)).sort();

		const res = await store.purgeUser(null, '@t/b/ann');
		expect(res.ownerSuccessions).toEqual([{ topic: '@s/hall', owner: ann, reason: 'succeeded' }]);
		for (const family of families) expect(await members(family)).toEqual([ann, 'bob']);
		await store.purgeUser(null, 'bob');
		for (const family of families) expect(await members(family)).toEqual([ann]);
	});

	it('ignores corrupt sequence values and preserves similarly named tenant scopes', async () => {
		const topic = '@t/acme.com:eu/room';
		const sibling = '@t/acme.com:eu2/room';
		const fields = {
			o: 'u1', q: 7, 'j:u1': 1, 'n:u1': 1, 'j:u2': 7, 'n:u2': 1,
			'j:a': 'NaN', 'j:b': '1e309', 'j:c': '-1e309', 'j:d': 'corrupt'
		};
		await seedOwnerRoom(topic, fields);
		await seedOwnerRoom(sibling, fields);
		expect(await store.purgeUser('acme.com:eu', '')).toEqual({
			rowsAffected: {}, ownerSuccessions: [], presenceTopics: [], cursorTopics: []
		});
		const result = await store.purgeUser('acme.com:eu', 'u1');
		expect(result.ownerSuccessions).toEqual([{ topic, owner: 'u2', reason: 'succeeded' }]);
		expect(await redis.hget('__live-room-owner:' + topic, 'o')).toBe('u2');
		expect(await redis.hget('__live-room-owner:' + sibling, 'o')).toBe('u1');
	});

	it('vacates an emptied room: role and allocator cleared, key gone', async () => {
		await seedOwnerRoom('solo', { o: 'u1', q: 1, 'j:u1': 1, 'n:u1': 1 });

		const res = await store.purgeUser(null, 'u1');
		expect(res.ownerSuccessions).toEqual([{ topic: 'solo', owner: null, reason: 'vacated' }]);
		expect(await redis.exists('__live-room-owner:solo')).toBe(0);
	});

	it('scopes the real SCAN to the purged tenant', async () => {
		await seedOwnerRoom('@t/acme/roomA', { o: 'u1', q: 2, 'j:u1': 1, 'j:u2': 2, 'n:u1': 1, 'n:u2': 1 });
		await seedOwnerRoom('roomB', { o: 'u1', q: 2, 'j:u1': 1, 'j:u2': 2, 'n:u1': 1, 'n:u2': 1 });

		const scoped = await store.purgeUser('acme', 'u1');
		expect(scoped.ownerSuccessions).toEqual([{ topic: '@t/acme/roomA', owner: 'u2', reason: 'succeeded' }]);
		expect((await redis.hgetall('__live-room-owner:roomB')).o).toBe('u1');
	});

	it('erases a tenant user from shared rooms, one command for each room and roster', async () => {
		const member = '@t/acme/u1';
		for (const topic of ['@s/hall', '@s/lobby', '@t/acme/hall', '@t/other/hall', 'hall']) {
			const own = topic.startsWith('@s/') ? member : 'u1';
			await seedOwnerRoom(topic, { o: own, q: 2, ['j:' + own]: 1, 'j:@t/other/u1': 2, ['n:' + own]: 1, 'n:@t/other/u1': 1 });
			await redis.hset('__live-presence:' + topic, 'c:' + own, '1', 'd:' + own, '{"name":"x"}', 'c:@t/other/u1', '1', 'd:@t/other/u1', '{}');
		}
		await redis.hset('__live-presence:\0cursors:@s/hall', 'c:' + member, '1', 'd:' + member, 'null');

		await store.purgeUser('acme', 'nobody'); // so the server knows the script
		const send = vi.spyOn(redis, 'sendCommand');
		const result = await store.purgeUser('acme', 'u1');
		const sent = send.mock.calls.map(([command]) => command.name).filter(name => name !== 'scan');
		send.mockRestore();
		expect(sent.sort()).toEqual([...Array(3).fill('evalsha'), ...Array(4).fill('hdel')]);
		const topics = ['@s/hall', '@s/lobby', '@t/acme/hall'];
		expect(result.rowsAffected).toEqual({ roomOwners: 3, presenceRoster: 8 });
		expect(result.ownerSuccessions.toSorted((a, b) => a.topic < b.topic ? -1 : 1))
			.toEqual(topics.map(topic => ({ topic, owner: '@t/other/u1', reason: 'succeeded' })));
		expect([result.presenceTopics, result.cursorTopics]).toEqual([topics, ['@s/hall']]);
		for (const topic of topics) {
			expect(await redis.hgetall('__live-room-owner:' + topic)).toEqual({ o: '@t/other/u1', q: '2', 'j:@t/other/u1': '2', 'n:@t/other/u1': '1' });
			expect(await redis.hgetall('__live-presence:' + topic)).toEqual({ 'c:@t/other/u1': '1', 'd:@t/other/u1': '{}' });
		}
		expect(await redis.exists('__live-presence:\0cursors:@s/hall')).toBe(0);
		for (const topic of ['@t/other/hall', 'hall']) {
			expect(await redis.hget('__live-room-owner:' + topic, 'o')).toBe('u1');
			expect(await redis.hget('__live-presence:' + topic, 'd:u1')).toBe('{"name":"x"}');
		}
	});

	it('erases the presence roster fields, leaving other members intact', async () => {
		await redis.hset('__live-presence:room1', 'c:u1', '2');
		await redis.hset('__live-presence:room1', 'd:u1', '{"name":"x"}');
		await redis.hset('__live-presence:room1', 'c:u2', '1');
		await redis.hset('__live-presence:room1', 'd:u2', '{}');

		const res = await store.purgeUser(null, 'u1');
		expect(res.rowsAffected.presenceRoster).toBe(2);
		expect(res.presenceTopics).toEqual(['room1']);
		expect(res.cursorTopics).toEqual([]);
		const h = await redis.hgetall('__live-presence:room1');
		expect(h['c:u1']).toBeUndefined();
		expect(h['d:u1']).toBeUndefined();
		expect(h['c:u2']).toBe('1');
	});

	it('reports cursor-publisher rosters as cursor topics, scoped by the wire topic', async () => {
		await redis.hset('__live-presence:\0cursors:@t/acme/board', 'c:u1', '1', 'd:u1', 'null');
		await redis.hset('__live-presence:\0cursors:canvas', 'c:u1', '1', 'd:u1', 'null');

		const untenanted = await store.purgeUser(null, 'u1');
		expect(untenanted.cursorTopics).toEqual(['canvas']);
		expect(untenanted.presenceTopics).toEqual([]);
		expect((await redis.hgetall('__live-presence:\0cursors:@t/acme/board'))['c:u1']).toBe('1');

		const scoped = await store.purgeUser('acme', 'u1');
		expect(scoped.cursorTopics).toEqual(['@t/acme/board']);
		expect(await redis.hgetall('__live-presence:\0cursors:@t/acme/board')).toEqual({});
	});

	it('keeps native cluster erasure and partial results after a synchronous component failure', async () => {
		const topic = '@t/team/room';
		await seedOwnerRoom(topic, { o: 'member', 'j:member': 1, 'n:member': 1, 'j:other': 2, 'n:other': 1 });
		await redis.hset('__live-presence:' + topic, 'c:member', '1', 'd:member', '{}', 'c:other', '1');
		let finalCalls = 0;
		const failure = Object.assign(new Error('component unavailable'), { removed: 3 });
		const combined = createForgetStore({
			broken: { purgeUser() { throw failure; } },
			final: { purgeUser() { finalCalls++; return 2; } }
		}, { redis });
		const error = await combined.purgeUser('team', 'member').catch(error => error);
		expect(error).toMatchObject({ code: 'ERASURE_INCOMPLETE', failures: [failure], partialCounts: { broken: 3, final: 2, roomOwners: 1, presenceRoster: 2 },
			ownerSuccessions: [{ topic, owner: 'other', reason: 'succeeded' }], presenceTopics: [topic] });
		expect(finalCalls).toBe(1);
		expect(await redis.hget('__live-room-owner:' + topic, 'o')).toBe('other');
		expect(await redis.hmget('__live-room-owner:' + topic, 'j:member', 'n:member')).toEqual([null, null]);
		expect(await redis.hmget('__live-presence:' + topic, 'c:member', 'd:member')).toEqual([null, null]);
		expect(await redis.hget('__live-presence:' + topic, 'c:other')).toBe('1');
	});

	it('is idempotent: a second purge finds nothing and reports no successions', async () => {
		await seedOwnerRoom('room1', { o: 'u1', q: 2, 'j:u1': 1, 'j:u2': 2, 'n:u1': 1, 'n:u2': 1 });

		const first = await store.purgeUser(null, 'u1');
		expect(first.ownerSuccessions).toHaveLength(1);

		const second = await store.purgeUser(null, 'u1');
		expect(second.ownerSuccessions).toEqual([]);
		expect(second.rowsAffected.roomOwners).toBe(0);
		expect((await redis.hgetall('__live-room-owner:room1')).o).toBe('u2');
	});
});
