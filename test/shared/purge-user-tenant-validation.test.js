import { describe, it, expect, afterEach, vi } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPgClient } from '../helpers/mock-pg.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';
import { createPresence } from '../../src/redis/presence.js';
import { createCursor } from '../../src/redis/cursor.js';
import { createReplay as createRedisReplay } from '../../src/redis/replay.js';
import { createReplay as createPgReplay } from '../../src/postgres/replay.js';

const INVALID_TENANTS = [
	['empty string', ''],
	['undefined', undefined],
	['number', 5],
	['slash traversal', 'a/b'],
	['65-char string', 'a'.repeat(65)],
	['whitespace', 'acme corp'],
	['object', { id: 'acme' }],
	['boolean', false]
];

const TOPICS = [
	'lobby',
	'@t/a/b/x',
	'@t/5/room',
	'@t/acme/room',
	'@t/acme.com/room',
	'@t/acme:eu/room'
];

describe('direct purgeUser tenantId validation across stores', () => {
	const cleanup = [];
	afterEach(() => {
		for (const fn of cleanup.splice(0)) fn();
	});

	it('redis presence rejects invalid tenantIds without erasing any topic and honors valid scopes', async () => {
		const client = mockRedisClient('pv:');
		const platform = mockPlatform();
		const presence = createPresence(client, { heartbeat: 60_000, topicThrottle: 0 });
		cleanup.push(() => presence.destroy());

		const alice = mockWs({ id: 'alice' });
		const bob = mockWs({ id: 'bob' });
		for (const topic of TOPICS) {
			await presence.join(alice, topic, platform);
		}
		await presence.join(bob, 'lobby', platform);
		await presence.join(bob, '@t/acme/room', platform);

		for (const [, bad] of INVALID_TENANTS) {
			await expect(presence.purgeUser(bad, 'alice')).rejects.toThrow(TypeError);
			await expect(presence.purgeUser(bad, '')).rejects.toThrow(TypeError);
		}
		expect(presence.metrics().totalOnline).toBe(TOPICS.length + 2);
		for (const topic of TOPICS) {
			const ids = (await presence.list(topic)).map((u) => u.id);
			expect(ids, `alice survived in ${topic}`).toContain('alice');
		}

		expect(await presence.purgeUser(null, 'alice')).toBe(1);
		expect((await presence.list('lobby')).map((u) => u.id)).toEqual(['bob']);
		for (const topic of TOPICS.slice(1)) {
			expect((await presence.list(topic)).map((u) => u.id)).toContain('alice');
		}

		expect(await presence.purgeUser('acme', 'alice')).toBe(1);
		expect((await presence.list('@t/acme/room')).map((u) => u.id)).toEqual(['bob']);

		expect(await presence.purgeUser('acme.com', 'alice')).toBe(1);
		expect(await presence.list('@t/acme.com/room')).toEqual([]);

		expect(await presence.purgeUser('acme:eu', 'alice')).toBe(1);
		expect(await presence.list('@t/acme:eu/room')).toEqual([]);

		expect((await presence.list('@t/a/b/x')).map((u) => u.id)).toEqual(['alice']);
		expect((await presence.list('@t/5/room')).map((u) => u.id)).toEqual(['alice']);
	});

	it('redis cursor rejects invalid tenantIds without erasing any topic and honors valid scopes', async () => {
		const client = mockRedisClient('cv:');
		const platform = mockPlatform();
		const cursor = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, binary: false });
		cleanup.push(() => cursor.destroy());

		const alice = mockWs({ id: 'alice' });
		const bob = mockWs({ id: 'bob' });
		for (const topic of TOPICS) {
			await cursor.attach(alice, topic, platform);
			cursor.update(alice, topic, { x: 1, y: 2 }, platform);
		}
		await cursor.attach(bob, 'lobby', platform);
		cursor.update(bob, 'lobby', { x: 3, y: 4 }, platform);
		await cursor.attach(bob, '@t/acme/room', platform);
		cursor.update(bob, '@t/acme/room', { x: 5, y: 6 }, platform);

		// Flush snapshot microtasks/timers into mock Redis.
		await new Promise((r) => setTimeout(r, 20));

		for (const [, bad] of INVALID_TENANTS) {
			await expect(cursor.purgeUser(bad, 'alice')).rejects.toThrow(TypeError);
			await expect(cursor.purgeUser(bad, '')).rejects.toThrow(TypeError);
		}
		expect(cursor.stats().activeTopicsTotal).toBe(TOPICS.length);
		for (const topic of TOPICS) {
			const ids = (await cursor.list(topic)).map((e) => e.user.id);
			expect(ids, `alice survived in ${topic}`).toContain('alice');
		}

		expect(await cursor.purgeUser(null, 'alice')).toBe(1);
		expect((await cursor.list('lobby')).map((e) => e.user.id)).toEqual(['bob']);
		for (const topic of TOPICS.slice(1)) {
			expect((await cursor.list(topic)).map((e) => e.user.id)).toContain('alice');
		}

		expect(await cursor.purgeUser('acme', 'alice')).toBe(1);
		expect((await cursor.list('@t/acme/room')).map((e) => e.user.id)).toEqual(['bob']);

		expect(await cursor.purgeUser('acme.com', 'alice')).toBe(1);
		expect(await cursor.list('@t/acme.com/room')).toEqual([]);

		expect(await cursor.purgeUser('acme:eu', 'alice')).toBe(1);
		expect(await cursor.list('@t/acme:eu/room')).toEqual([]);

		expect((await cursor.list('@t/a/b/x')).map((e) => e.user.id)).toEqual(['alice']);
		expect((await cursor.list('@t/5/room')).map((e) => e.user.id)).toEqual(['alice']);
	});

	for (const storage of ['sortedset', 'stream']) {
		it(`redis replay (${storage}) rejects invalid tenantIds without erasing any topic and honors valid scopes`, async () => {
			const client = mockRedisClient(`rv-${storage}:`);
			const platform = mockPlatform();
			const replay = createRedisReplay(client, {
				storage,
				forgetUserId: ({ data }) => data && data.user
			});
			const noExtractor = createRedisReplay(client, { storage, ttlSeconds: 60 });
			cleanup.push(() => { replay.destroy(); noExtractor.destroy(); });

			for (const topic of TOPICS) {
				await replay.publish(platform, topic, 'msg', { user: 'alice' });
			}
			await replay.publish(platform, 'lobby', 'msg', { user: 'bob' });
			await replay.publish(platform, '@t/acme/room', 'msg', { user: 'bob' });

			for (const [, bad] of INVALID_TENANTS) {
				await expect(replay.purgeUser(bad, 'alice')).rejects.toThrow(TypeError);
				await expect(replay.purgeUser(bad, '')).rejects.toThrow(TypeError);
				await expect(noExtractor.purgeUser(bad, 'alice')).rejects.toThrow(TypeError);
			}
			for (const topic of TOPICS) {
				const users = (await replay.since(topic, 0)).map((m) => m.data.user);
				expect(users, `alice survived in ${topic}`).toContain('alice');
			}

			expect(await replay.purgeUser(null, 'alice')).toBe(1);
			expect((await replay.since('lobby', 0)).map((m) => m.data.user)).toEqual(['bob']);
			for (const topic of TOPICS.slice(1)) {
				expect((await replay.since(topic, 0)).map((m) => m.data.user)).toContain('alice');
			}

			expect(await replay.purgeUser('acme', 'alice')).toBe(1);
			expect((await replay.since('@t/acme/room', 0)).map((m) => m.data.user)).toEqual(['bob']);

			expect(await replay.purgeUser('acme.com', 'alice')).toBe(1);
			expect(await replay.since('@t/acme.com/room', 0)).toEqual([]);

			expect(await replay.purgeUser('acme:eu', 'alice')).toBe(1);
			expect(await replay.since('@t/acme:eu/room', 0)).toEqual([]);

			expect((await replay.since('@t/a/b/x', 0)).map((m) => m.data.user)).toEqual(['alice']);
			expect((await replay.since('@t/5/room', 0)).map((m) => m.data.user)).toEqual(['alice']);
		});
	}

	it('postgres replay rejects invalid tenantIds before touching SQL and honors valid scopes', async () => {
		const client = mockPgClient();
		const platform = mockPlatform();
		const replay = createPgReplay(client, {
			cleanupInterval: 0,
			forgetUserId: ({ data }) => data && data.user
		});
		const noExtractor = createPgReplay(client, { cleanupInterval: 0, ttlSeconds: 60 });
		cleanup.push(() => { replay.destroy(); noExtractor.destroy(); });

		for (const topic of TOPICS) {
			await replay.publish(platform, topic, 'msg', { user: 'alice' });
		}
		await replay.publish(platform, 'lobby', 'msg', { user: 'bob' });
		await replay.publish(platform, '@t/acme/room', 'msg', { user: 'bob' });

		const querySpy = vi.spyOn(client, 'query');
		try {
			for (const [, bad] of INVALID_TENANTS) {
				await expect(replay.purgeUser(bad, 'alice')).rejects.toThrow(TypeError);
				await expect(replay.purgeUser(bad, '')).rejects.toThrow(TypeError);
				await expect(noExtractor.purgeUser(bad, 'alice')).rejects.toThrow(TypeError);
			}
			expect(querySpy).not.toHaveBeenCalled();
		} finally {
			querySpy.mockRestore();
		}
		for (const topic of TOPICS) {
			const users = (await replay.since(topic, 0)).map((m) => m.data.user);
			expect(users, `alice survived in ${topic}`).toContain('alice');
		}

		expect(await replay.purgeUser(null, 'alice')).toBe(1);
		expect((await replay.since('lobby', 0)).map((m) => m.data.user)).toEqual(['bob']);
		for (const topic of TOPICS.slice(1)) {
			expect((await replay.since(topic, 0)).map((m) => m.data.user)).toContain('alice');
		}

		expect(await replay.purgeUser('acme', 'alice')).toBe(1);
		expect((await replay.since('@t/acme/room', 0)).map((m) => m.data.user)).toEqual(['bob']);

		expect(await replay.purgeUser('acme.com', 'alice')).toBe(1);
		expect(await replay.since('@t/acme.com/room', 0)).toEqual([]);

		expect(await replay.purgeUser('acme:eu', 'alice')).toBe(1);
		expect(await replay.since('@t/acme:eu/room', 0)).toEqual([]);

		expect((await replay.since('@t/a/b/x', 0)).map((m) => m.data.user)).toEqual(['alice']);
		expect((await replay.since('@t/5/room', 0)).map((m) => m.data.user)).toEqual(['alice']);
	});
});
