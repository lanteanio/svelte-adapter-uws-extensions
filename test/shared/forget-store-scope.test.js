import { describe, it, expect } from 'vitest';
import { mockRedisClient } from '../../src/testing/mock-redis.js';
import { createForgetStore } from '../../src/shared/forget-store.js';
import { topicInTenant } from '../../src/shared/tenant-topic.js';

describe('forget-store tenant scoping', () => {
	it('refuses a tenant id that would change the erasure scope', async () => {
		const forget = createForgetStore([], { redis: mockRedisClient('').redis });
		// Topic scoping is a raw prefix match, so a hierarchical id would let
		// tenant 'a' reach '@t/a/b/...'; '' and non-strings would silently
		// select the untenanted scope instead of erroring.
		for (const bad of ['a/b', '', 'a\0b', 'a*b', 42, 'x'.repeat(65)]) {
			await expect(forget.purgeUser(bad, 'u1')).rejects.toThrow('tenant id');
		}
	});

	it('accepts the tenant-id shapes real deployments use', async () => {
		const client = mockRedisClient('');
		const redis = client.redis;
		// A domain and a namespaced id are ordinary tenant ids, and a thrown
		// erasure is a poor answer to one. Neither can break the `@t/<id>/`
		// prefix match the scope is decided by.
		for (const ok of ['acme.com', 'acme:eu', 'acme-eu_1', '12345', 'a'.repeat(64)]) {
			await redis.hset(`__live-room-owner:@t/${ok}/room1`, 'o', 'user-1', 'j:user-1', '1', 'n:user-1', '1');
			const forget = createForgetStore([], { redis });
			const res = await forget.purgeUser(ok, 'user-1');
			expect(res.rowsAffected.roomOwners, ok).toBe(1);
		}
	});

	it('keeps the prefix match unambiguous for the widened charset', async () => {
		// The reason `/` stays banned: with it, tenant 'a' and tenant 'a/b'
		// would both match '@t/a/b/x'. The characters that were added cannot
		// produce that, because none of them is the separator.
		expect(topicInTenant('a', '@t/ab/x')).toBe(false);
		expect(topicInTenant('a', '@t/a/b/x')).toBe(true);   // genuinely a's subtopic
		expect(topicInTenant('acme.com', '@t/acme.com/x')).toBe(true);
		expect(topicInTenant('acme.com', '@t/acme.community/x')).toBe(false);
		expect(topicInTenant('acme', '@t/acme.com/x')).toBe(false);
		expect(topicInTenant('acme:eu', '@t/acme:eu/x')).toBe(true);
		expect(topicInTenant('acme:eu', '@t/acme:eu2/x')).toBe(false);
	});

	it('erases within the validated tenant', async () => {
		const client = mockRedisClient('');
		const redis = client.redis;
		await redis.hset('__live-room-owner:@t/a/room1', 'o', 'user-1', 'j:user-1', '1', 'n:user-1', '1');
		const forget = createForgetStore([], { redis });

		const res = await forget.purgeUser('a', 'user-1');
		expect(res.rowsAffected.roomOwners).toBe(1);
		expect((await redis.hgetall('__live-room-owner:@t/a/room1')).o).toBeUndefined();
	});

	it('erases a tenant user from the rooms all tenants share', async () => {
		const redis = mockRedisClient('').redis;
		const rooms = ['__live-room-owner:@s/hall', '__live-presence:@s/hall', '__live-presence:\0cursors:@s/hall'];
		const forget = createForgetStore([], { redis });
		// A visitor and an id that looks like one or like another tenant's user are different members.
		for (const [id, member] of [
			['ann', '@t/a/ann'], ['anon', '@t/a/__auth_anon'], ['__guest_1', '@t/a/__auth___guest_1'],
			['__auth_ann', '@t/a/__auth___auth_ann'], ['@t/b/ann', '@t/a/@t/b/ann']
		]) {
			const others = ['ann', 'anon', '@t/b/ann', '@t/a/x', '@t/a/anon', '@t/a/__guest_1', '@t/ab/ann'];
			await redis.hset(rooms[0], 'o', member, 'q', '9', 'j:' + member, '1', 'n:' + member, '1');
			for (const [i, other] of others.entries()) await redis.hset(rooms[0], 'j:' + other, String(i + 2), 'n:' + other, '1');
			for (const room of rooms.slice(1)) {
				await redis.hset(room, 'c:' + member, '1', 'd:' + member, '{}');
				for (const other of others) await redis.hset(room, 'c:' + other, '1', 'd:' + other, '{}');
			}
			const before = await Promise.all(rooms.map(room => redis.hgetall(room)));

			expect(await forget.purgeUser('a', id), id).toEqual({
				rowsAffected: { roomOwners: 1, presenceRoster: 4 },
				ownerSuccessions: [{ topic: '@s/hall', owner: 'ann', reason: 'succeeded' }],
				presenceTopics: ['@s/hall'], cursorTopics: ['@s/hall']
			});
			before[0].o = 'ann';
			for (const hash of before) for (const kind of ['j:', 'n:', 'c:', 'd:']) delete hash[kind + member];
			expect(await Promise.all(rooms.map(room => redis.hgetall(room))), id).toEqual(before);

			// A retry has nothing left to report.
			expect(await forget.purgeUser('a', id), id).toEqual({
				rowsAffected: { roomOwners: 0, presenceRoster: 0 }, ownerSuccessions: [], presenceTopics: [], cursorTopics: []
			});
			for (const room of rooms) await redis.del(room);
		}
	});

	it('accepts the explicit untenanted scope', async () => {
		const client = mockRedisClient('');
		const redis = client.redis;
		await redis.hset('__live-room-owner:room1', 'o', 'user-1', 'j:user-1', '1', 'n:user-1', '1');
		const forget = createForgetStore([], { redis });
		const res = await forget.purgeUser(null, 'user-1');
		expect(res.rowsAffected.roomOwners).toBe(1);
	});

	it('skips corrupt non-numeric and non-finite join sequence entries in OWNER_FORGET_EVICT_SCRIPT without crashing mid-mutation', async () => {
		const client = mockRedisClient('');
		const redis = client.redis;
		await redis.hset(
			'__live-room-owner:@t/acme.com/room1',
			'o', 'user-1',
			'j:user-1', '1',
			'n:user-1', '1',
			'j:aaa-neg-inf', '-1e309',
			'j:aaa-pos-inf', '1e309',
			'j:aaa-nan', 'NaN',
			'j:corrupt', 'not-a-number',
			'j:user-2', '5',
			'n:user-2', '1'
		);
		await redis.hset(
			'__live-room-owner:@t/acme.com/room2',
			'o', 'user-1',
			'j:user-1', '1',
			'n:user-1', '1',
			'j:corrupt-only', 'NaN',
			'j:inf-only', '-1e309'
		);
		const forget = createForgetStore([], { redis });
		const res = await forget.purgeUser('acme.com', 'user-1');
		expect(res.rowsAffected.roomOwners).toBe(2);
		expect((await redis.hgetall('__live-room-owner:@t/acme.com/room1')).o).toBe('user-2');
		expect((await redis.hgetall('__live-room-owner:@t/acme.com/room2')).o).toBeUndefined();
		expect(res.ownerSuccessions).toEqual(expect.arrayContaining([
			expect.objectContaining({ topic: '@t/acme.com/room1', owner: 'user-2', reason: 'succeeded' }),
			expect.objectContaining({ topic: '@t/acme.com/room2', owner: null, reason: 'vacated' })
		]));
	});

	it('returns the full empty envelope for empty or non-string userId when redis is configured', async () => {
		const redis = mockRedisClient('').redis;
		const withRedis = createForgetStore([], { redis });
		const withoutRedis = createForgetStore([]);
		for (const empty of ['', null, undefined, 123]) {
			expect(await withRedis.purgeUser('acme.com', empty)).toEqual({
				rowsAffected: {},
				ownerSuccessions: [],
				presenceTopics: [],
				cursorTopics: []
			});
			expect(await withoutRedis.purgeUser('acme.com', empty)).toEqual({});
		}
	});
});

describe('forget-store purge fan-out', () => {
	it('bounds in-flight Redis commands while still covering every room', async () => {
		const client = mockRedisClient('');
		const redis = client.redis;
		const ROOMS = 200;
		for (let i = 0; i < ROOMS; i++) {
			await redis.hset(`__live-room-owner:@t/a/room${i}`, 'o', 'user-1', 'j:user-1', '1', 'n:user-1', '1');
		}

		// Count commands actually in flight. Asserting only that the purge
		// completes would pass with an unbounded Promise.allSettled and with
		// no worker pool at all, so it would not test the bound.
		let inFlight = 0;
		let peak = 0;
		const realEval = redis.eval.bind(redis);
		redis.eval = async (...args) => {
			inFlight++;
			peak = Math.max(peak, inFlight);
			try {
				await new Promise((r) => setTimeout(r, 1));
				return await realEval(...args);
			} finally {
				inFlight--;
			}
		};

		const forget = createForgetStore([], { redis });
		const res = await forget.purgeUser('a', 'user-1');

		expect(res.rowsAffected.roomOwners).toBe(ROOMS);
		expect(res.ownerSuccessions).toHaveLength(ROOMS);
		expect(peak).toBeGreaterThan(1);      // still concurrent
		expect(peak).toBeLessThanOrEqual(16); // but bulkheaded
		for (let i = 0; i < ROOMS; i++) {
			expect((await redis.hgetall(`__live-room-owner:@t/a/room${i}`)).o).toBeUndefined();
		}
		redis.eval = realEval;
	});

	it('keeps per-room failure isolation', async () => {
		const client = mockRedisClient('');
		const redis = client.redis;
		for (let i = 0; i < 5; i++) {
			await redis.hset(`__live-room-owner:@t/a/room${i}`, 'o', 'user-1', 'j:user-1', '1', 'n:user-1', '1');
		}
		const realEval = redis.eval.bind(redis);
		redis.eval = async (...args) => {
			if (String(args[2]).includes('room3')) throw new Error('room3 exploded');
			return realEval(...args);
		};

		const forget = createForgetStore([], { redis });
		// An incomplete erasure must be reported, not quietly partial: the
		// caller has to retry to satisfy the request.
		await expect(forget.purgeUser('a', 'user-1')).rejects.toThrow(/incomplete/);
		// But the worker pool still processed the other rooms rather than
		// abandoning the batch at the first rejection.
		redis.eval = realEval;
		for (const i of [0, 1, 2, 4]) {
			expect((await redis.hgetall(`__live-room-owner:@t/a/room${i}`)).o).toBeUndefined();
		}
	});
});
