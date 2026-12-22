/**
 * Live Redis/Valkey integration tests pinning numeric and bigint `forgetUserId`
 * and `forgetIdentity` erasure across Redis dead-letter, Redis replay (sorted-set
 * and stream), and Redis distributed session stores.
 */
import { randomUUID } from 'node:crypto';
import { describe, it, expect, afterEach, vi } from 'vitest';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { createDeadLetter } from '../../../src/redis/dead-letter.js';
import { createReplay } from '../../../src/redis/replay.js';
import { createDistributedSession } from '../../../src/redis/session.js';
import { monotonicNow } from '../../../src/shared/runtime.js';
import { EXTENSIONS_ERROR_IDS } from '../../../src/error-registry.js';
import { registeredRecord } from '../../helpers/diagnostic-line.js';

const SECRET = 'SECRET_LIVE_VALUE_UNSUPPORTED';
const platform = { publish() {} };

describe('numeric and bigint forgetUserId against live Redis', () => {
	const clients = [];
	const destroyables = [];

	function makeClient(label) {
		const client = createBackendClient({ keyPrefix: `inttest-forget-num:${label}:${randomUUID()}:` });
		clients.push(client);
		return client;
	}

	afterEach(async () => {
		vi.restoreAllMocks();
		for (const item of destroyables.splice(0)) {
			try { item.destroy(); } catch { /* ignore */ }
		}
		for (const client of clients.splice(0)) {
			try { await resetBackendKeys(client); } finally { await client.quit(); }
		}
	});

	it('redis dead-letter erases 42 and 42n, fences in-flight captures, and warns once on invalid values', async () => {
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		const client = makeClient('dlq');
		const store = createDeadLetter(client, {
			forgetUserId: (r) => r.data?.user === 'bigint-42' ? 42n : r.data?.user
		});
		destroyables.push(store);
		const rec = (user, extra = {}) => ({
			webhookId: 'w', topic: 'hooks', event: 'e', data: { user }, attempts: 1, error: 'boom', failedAt: 1000, ...extra
		});

		const startedBefore = monotonicNow();
		await store.add(rec(42));
		await store.add(rec('bigint-42'));
		await store.add(rec('42'));
		await store.add(rec(99));
		await store.add(rec(''));
		expect(await store.purgeUser(null, '42')).toBe(3);
		expect(await store.count()).toBe(2);

		// In-flight capture started before purgeUser(null, '42') is fenced for numeric 42 and bigint 42n.
		expect(await store.add(rec(42, { startedAt: startedBefore }))).toBeNull();
		expect(await store.add(rec('bigint-42', { startedAt: startedBefore }))).toBeNull();
		expect(warn).not.toHaveBeenCalled();

		// Invalid extractor output warns once without leaking value.
		await store.add(rec({ secret: SECRET }));
		await store.add(rec(false));
		expect(await store.purgeUser(null, '42')).toBe(0);
		expect(warn).toHaveBeenCalledTimes(1);
		expect(warn.mock.calls[0][0]).not.toContain(SECRET);
		expect(registeredRecord(warn.mock.calls[0][0], EXTENSIONS_ERROR_IDS.FORGET_USER_ID_INVALID).attributes)
			.toEqual({ store: 'redis dead-letter' });
	});

	for (const storage of ['sortedset', 'stream']) {
		it(`redis replay (${storage}) erases 42 and 42n and warns once on invalid values`, async () => {
			const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
			const client = makeClient(`replay-${storage}`);
			const replay = createReplay(client, {
				storage,
				forgetUserId: ({ data }) => data?.user === 'bigint-42' ? 42n : data?.user
			});
			destroyables.push(replay);

			await replay.publish(platform, 'room', 'msg', { user: 42 });
			await replay.publish(platform, 'room', 'msg', { user: 'bigint-42' });
			await replay.publish(platform, 'room', 'msg', { user: '42' });
			await replay.publish(platform, 'room', 'msg', { user: 99 });
			await replay.publish(platform, 'room', 'msg', { user: '' });

			expect(await replay.purgeUser(null, '42')).toBe(3);
			expect((await replay.since('room', 0)).map((m) => m.data.user)).toEqual([99, '']);
			expect(warn).not.toHaveBeenCalled();

			await replay.publish(platform, 'room', 'msg', { user: { secret: SECRET } });
			expect(await replay.purgeUser(null, '42')).toBe(0);
			expect(await replay.purgeUser(null, '42')).toBe(0);
			expect(warn).toHaveBeenCalledTimes(1);
			expect(warn.mock.calls[0][0]).not.toContain(SECRET);
			expect(registeredRecord(warn.mock.calls[0][0], EXTENSIONS_ERROR_IDS.FORGET_USER_ID_INVALID).attributes)
				.toEqual({ store: storage === 'stream' ? 'redis stream replay' : 'redis replay' });
		});
	}

	it('redis session erases 42 and 42n via forgetUserId and forgetIdentity and warns once on invalid values', async () => {
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		const client = makeClient('session');
		const sessions = createDistributedSession(client, {
			refreshOnGet: false,
			forgetUserId: (data) => data?.user === 'bigint-42' ? 42n : data?.user
		});
		await sessions.set('tok-num', { user: 42 });
		await sessions.set('tok-big', { user: 'bigint-42' });
		await sessions.set('tok-str', { user: '42' });
		await sessions.set('tok-other', { user: 99 });
		expect(await sessions.purgeUser(null, '42')).toBe(3);
		expect(await sessions.get('tok-num')).toBeNull();
		expect(await sessions.get('tok-big')).toBeNull();
		expect(await sessions.get('tok-other')).toEqual({ user: 99 });
		expect(warn).not.toHaveBeenCalled();

		await expect(sessions.set('tok-bad', { user: { secret: SECRET } })).rejects.toMatchObject({ erasureIndexIncomplete: true });
		await expect(sessions.set('tok-bad2', { user: true })).rejects.toMatchObject({ erasureIndexIncomplete: true });
		expect(warn).toHaveBeenCalledTimes(1);
		expect(warn.mock.calls[0][0]).not.toContain(SECRET);
		expect(registeredRecord(warn.mock.calls[0][0], EXTENSIONS_ERROR_IDS.FORGET_USER_ID_INVALID).attributes)
			.toEqual({ store: 'session' });

		const qClient = makeClient('session-q');
		const qualified = createDistributedSession(qClient, {
			refreshOnGet: false,
			forgetIdentity: (data) => ({ tenantId: data.tenant, userId: data.user === 'bigint-42' ? 42n : data.user })
		});
		await qualified.set('q1', { tenant: 'acme', user: 42 });
		await qualified.set('q2', { tenant: 'acme', user: 'bigint-42' });
		await qualified.set('q3', { tenant: 'other', user: 42 });
		expect(await qualified.purgeUser('acme', '42')).toBe(2);
		expect(await qualified.get('q3')).toEqual({ tenant: 'other', user: 42 });
	});
});
