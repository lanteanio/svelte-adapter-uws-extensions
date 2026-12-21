/**
 * Live Redis/Valkey/Cluster integration tests pinning direct `purgeUser(tenantId, userId)`
 * tenant validation on Redis presence, Redis cursor, and both Redis replay backends
 * (sorted-set and stream).
 */
import { randomUUID } from 'node:crypto';
import { describe, it, expect, afterEach } from 'vitest';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl } from '../helpers/capabilities.js';
import { createPresence } from '../../../src/redis/presence.js';
import { createCursor } from '../../../src/redis/cursor.js';
import { createReplay } from '../../../src/redis/replay.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { mockWs } from '../../helpers/mock-ws.js';

const INVALID_TENANTS = ['', undefined, 5, 'a/b', 'a'.repeat(65)];
const TOPICS = [
	'lobby',
	'@t/a/b/x',
	'@t/5/room',
	'@t/acme/room',
	'@t/acme.com/room',
	'@t/acme:eu/room'
];

async function waitFor(check, label, timeoutMs = 5000) {
	const deadline = Date.now() + timeoutMs;
	while (Date.now() < deadline) {
		if (await check()) return;
		await new Promise((r) => setTimeout(r, 15));
	}
	throw new Error(`Timed out waiting for ${label}`);
}

describe('direct purgeUser tenant validation against live Redis', () => {
	const clients = [];
	const destroyables = [];

	function makeClient(label) {
		const client = createBackendClient({ keyPrefix: `inttest-purge-tenant:${label}:${randomUUID()}:` });
		clients.push(client);
		return client;
	}

	afterEach(async () => {
		for (const item of destroyables.splice(0)) {
			try { item.destroy(); } catch { /* ignore */ }
		}
		for (const client of clients.splice(0)) {
			try {
				await resetBackendKeys(client);
			} finally {
				await client.quit();
			}
		}
	});

	describe.skipIf(!hashFieldTtl)('redis presence', () => {
		it('refuses invalid tenantIds without erasing any topic and erases exact valid scopes', async () => {
			const client = makeClient('presence');
			const platform = mockPlatform();
			const presence = createPresence(client, {
				heartbeat: 60_000,
				topicThrottle: 0,
				consistencyAuditIntervalMs: 60_000
			});
			destroyables.push(presence);

			const alice = mockWs({ id: 'alice' });
			const bob = mockWs({ id: 'bob' });
			for (const topic of TOPICS) {
				await presence.join(alice, topic, platform);
			}
			await presence.join(bob, 'lobby', platform);
			await presence.join(bob, '@t/acme/room', platform);

			for (const bad of INVALID_TENANTS) {
				await expect(presence.purgeUser(bad, 'alice')).rejects.toThrow(TypeError);
			}
			expect(presence.metrics().totalOnline).toBe(TOPICS.length + 2);
			for (const topic of TOPICS) {
				const ids = (await presence.list(topic)).map((u) => u.id);
				expect(ids, `alice must remain in ${topic} after rejected purgeUser`).toContain('alice');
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
	});

	describe('redis cursor', () => {
		it('refuses invalid tenantIds without erasing any topic and erases exact valid scopes', async () => {
			const client = makeClient('cursor');
			const platform = mockPlatform();
			const cursor = createCursor(client, {
				throttle: 0,
				topicThrottle: 0,
				snapshotIntervalMs: 0,
				binary: false
			});
			destroyables.push(cursor);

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

			for (const topic of TOPICS) {
				await waitFor(
					async () => (await cursor.list(topic)).some((e) => e.user?.id === 'alice'),
					`persisted alice cursor in ${topic}`
				);
			}
			await waitFor(
				async () => (await cursor.list('lobby')).some((e) => e.user?.id === 'bob')
					&& (await cursor.list('@t/acme/room')).some((e) => e.user?.id === 'bob'),
				'persisted bob cursors'
			);

			for (const bad of INVALID_TENANTS) {
				await expect(cursor.purgeUser(bad, 'alice')).rejects.toThrow(TypeError);
			}
			expect(cursor.stats().activeTopicsTotal).toBe(TOPICS.length);
			for (const topic of TOPICS) {
				const ids = (await cursor.list(topic)).map((e) => e.user?.id);
				expect(ids, `alice must remain in ${topic} after rejected purgeUser`).toContain('alice');
			}

			expect(await cursor.purgeUser(null, 'alice')).toBe(1);
			expect((await cursor.list('lobby')).map((e) => e.user?.id)).toEqual(['bob']);
			for (const topic of TOPICS.slice(1)) {
				expect((await cursor.list(topic)).map((e) => e.user?.id)).toContain('alice');
			}

			expect(await cursor.purgeUser('acme', 'alice')).toBe(1);
			expect((await cursor.list('@t/acme/room')).map((e) => e.user?.id)).toEqual(['bob']);

			expect(await cursor.purgeUser('acme.com', 'alice')).toBe(1);
			expect(await cursor.list('@t/acme.com/room')).toEqual([]);

			expect(await cursor.purgeUser('acme:eu', 'alice')).toBe(1);
			expect(await cursor.list('@t/acme:eu/room')).toEqual([]);

			expect((await cursor.list('@t/a/b/x')).map((e) => e.user?.id)).toEqual(['alice']);
			expect((await cursor.list('@t/5/room')).map((e) => e.user?.id)).toEqual(['alice']);
		});
	});

	for (const storage of ['sortedset', 'stream']) {
		describe(`redis replay (${storage})`, () => {
			it('refuses invalid tenantIds without erasing any topic and erases exact valid scopes', async () => {
				const client = makeClient(`replay-${storage}`);
				const platform = { publish() {} };
				const replay = createReplay(client, {
					storage,
					forgetUserId: ({ data }) => data && data.user
				});
				const withoutExtractor = createReplay(client, { storage, ttlSeconds: 60 });
				destroyables.push(replay, withoutExtractor);

				for (const topic of TOPICS) {
					await replay.publish(platform, topic, 'msg', { user: 'alice', topic });
				}
				await replay.publish(platform, 'lobby', 'msg', { user: 'bob' });
				await replay.publish(platform, '@t/acme/room', 'msg', { user: 'bob' });

				for (const bad of INVALID_TENANTS) {
					await expect(replay.purgeUser(bad, 'alice')).rejects.toThrow(TypeError);
					await expect(withoutExtractor.purgeUser(bad, 'alice')).rejects.toThrow(TypeError);
				}
				for (const topic of TOPICS) {
					const users = (await replay.since(topic, 0)).map((m) => m.data.user);
					expect(users, `alice must remain in ${topic} after rejected purgeUser`).toContain('alice');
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
	}
});
