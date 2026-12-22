import { describe, it, expect, afterEach, vi } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPgClient } from '../helpers/mock-pg.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { createDeadLetter as createRedisDeadLetter } from '../../src/redis/dead-letter.js';
import { createReplay as createRedisReplay } from '../../src/redis/replay.js';
import { createReplay as createPgReplay } from '../../src/postgres/replay.js';
import { createTaskRunner } from '../../src/postgres/tasks.js';
import { createDistributedSession } from '../../src/redis/session.js';
import { createConnectionRegistry } from '../../src/redis/registry.js';
import { mockWs } from '../helpers/mock-ws.js';
import { EXTENSIONS_ERROR_IDS } from '../../src/error-registry.js';
import { registeredRecord } from '../helpers/diagnostic-line.js';

const SECRET = 'SECRET_PAYLOAD_DO_NOT_LEAK';

const rec = (user, topic = 'hooks') => ({
	webhookId: 'wh',
	topic,
	event: 'ev',
	data: { user },
	attempts: 1,
	error: 'boom',
	failedAt: 1000
});

const invalidWarnings = (spy) => spy.mock.calls
	.map(([line]) => line)
	.filter((line) => typeof line === 'string' && line.includes('erasure.forget-user-id.invalid'));

describe('forgetUserId and forgetIdentity numeric/bigint normalization and invalid-value warning', () => {
	const cleanups = [];
	afterEach(async () => {
		for (const fn of cleanups.splice(0)) await fn();
		vi.restoreAllMocks();
	});

	it('redis dead-letter erases 42, 42n, and string ids, keeps empty/null/throwing behavior, and warns once on invalid values', async () => {
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		const client = mockRedisClient('dlq-num:');
		const store = createRedisDeadLetter(client, {
			forgetUserId: (r) => r.data.user === 'bigint-42' ? 42n : r.data.user === 'bigint-0' ? 0n : r.data.user === 'neg-0' ? -0 : r.data.user
		});
		cleanups.push(() => store.destroy());

		await store.add(rec(42));
		await store.add(rec('bigint-42'));
		await store.add(rec('42'));
		await store.add(rec(0));
		await store.add(rec('neg-0'));
		await store.add(rec('bigint-0'));
		await store.add(rec(99));
		await store.add(rec(''));
		await store.add(rec(null));
		await store.add(rec(undefined));
		expect(warn).not.toHaveBeenCalled();

		expect(await store.purgeUser(null, '42')).toBe(3);
		expect(await store.purgeUser(null, '0')).toBe(3);
		expect(await store.count()).toBe(4);
		expect(new Set((await store.list()).map((r) => r.data.user))).toEqual(new Set([99, '', null, undefined]));

		// Unsupported return values warn once per store without leaking the value.
		const invalidStore = createRedisDeadLetter(mockRedisClient('dlq-inv:'), {
			forgetUserId: (r) => r.data.user === 'nan' ? NaN : r.data.user
		});
		cleanups.push(() => invalidStore.destroy());
		await invalidStore.add(rec({ secret: SECRET }));
		await invalidStore.add(rec('nan'));
		await invalidStore.add(rec(true));
		expect(await invalidStore.purgeUser(null, '42')).toBe(0);
		expect(invalidWarnings(warn)).toHaveLength(1);
		expect(invalidWarnings(warn)[0]).not.toContain(SECRET);
		expect(registeredRecord(invalidWarnings(warn)[0], EXTENSIONS_ERROR_IDS.FORGET_USER_ID_INVALID).attributes)
			.toEqual({ store: 'redis dead-letter' });

		// Throwing extractor keeps existing behavior (best-effort add, incomplete purge, no invalid-value warning).
		const throwing = createRedisDeadLetter(mockRedisClient('dlq-throw:'), {
			forgetUserId: () => { throw new Error('extractor boom'); }
		});
		cleanups.push(() => throwing.destroy());
		await throwing.add(rec(42));
		await expect(throwing.purgeUser(null, '42')).rejects.toMatchObject({ erasureIncomplete: true });
		expect(invalidWarnings(warn)).toHaveLength(1);
	});

	for (const storage of ['sortedset', 'stream']) {
		it(`redis replay (${storage}) erases 42, 42n, and string ids, keeps empty/null/throwing behavior, and warns once on invalid values`, async () => {
			const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
			const client = mockRedisClient(`rp-num-${storage}:`);
			const platform = mockPlatform();
			const replay = createRedisReplay(client, {
				storage,
				forgetUserId: ({ data }) => data.user === 'bigint-42' ? 42n : data.user
			});
			cleanups.push(() => replay.destroy());

			await replay.publish(platform, 'room', 'msg', { user: 42 });
			await replay.publish(platform, 'room', 'msg', { user: 'bigint-42' });
			await replay.publish(platform, 'room', 'msg', { user: '42' });
			await replay.publish(platform, 'room', 'msg', { user: 99 });
			await replay.publish(platform, 'room', 'msg', { user: '' });
			await replay.publish(platform, 'room', 'msg', { user: null });

			expect(await replay.purgeUser(null, '42')).toBe(3);
			expect((await replay.since('room', 0)).map((m) => m.data.user)).toEqual([99, '', null]);
			expect(invalidWarnings(warn)).toHaveLength(0);

			// Unsupported values warn once per store across repeated purges and never leak the value.
			await replay.publish(platform, 'room', 'msg', { user: { secret: SECRET } });
			await replay.publish(platform, 'room', 'msg', { user: false });
			expect(await replay.purgeUser(null, '42')).toBe(0);
			expect(await replay.purgeUser(null, '99')).toBe(1);
			expect(invalidWarnings(warn)).toHaveLength(1);
			expect(invalidWarnings(warn)[0]).not.toContain(SECRET);
			expect(registeredRecord(invalidWarnings(warn)[0], EXTENSIONS_ERROR_IDS.FORGET_USER_ID_INVALID).attributes)
				.toEqual({ store: storage === 'stream' ? 'redis stream replay' : 'redis replay' });

			// Throwing extractor keeps existing incomplete erasure behavior and emits no invalid-value warning.
			const throwing = createRedisReplay(mockRedisClient(`rp-throw-${storage}:`), {
				storage,
				forgetUserId: () => { throw new Error('boom'); }
			});
			cleanups.push(() => throwing.destroy());
			await throwing.publish(platform, 'room', 'msg', { user: 42 });
			await expect(throwing.purgeUser(null, '42')).rejects.toMatchObject({ erasureIncomplete: true });
			expect(invalidWarnings(warn)).toHaveLength(1);
		});
	}

	it('postgres replay erases 42, 42n, and string ids via publish and publishBatch, and warns once on invalid values', async () => {
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		const client = mockPgClient();
		const platform = mockPlatform();
		const replay = createPgReplay(client, {
			cleanupInterval: 0,
			forgetUserId: ({ data }) => data.user === 'bigint-42' ? 42n : data.user
		});
		cleanups.push(() => replay.destroy());

		await replay.publish(platform, 'room', 'msg', { user: 42 });
		await replay.publish(platform, 'room', 'msg', { user: 'bigint-42' });
		await replay.publishBatch(platform, [
			{ topic: 'room', event: 'msg', data: { user: 42 } },
			{ topic: 'room', event: 'msg', data: { user: 'bigint-42' } },
			{ topic: 'room', event: 'msg', data: { user: '42' } },
			{ topic: 'room', event: 'msg', data: { user: 99 } },
			{ topic: 'room', event: 'msg', data: { user: '' } },
			{ topic: 'room', event: 'msg', data: { user: null } }
		]);
		expect(warn).not.toHaveBeenCalled();

		expect(await replay.purgeUser(null, '42')).toBe(5);
		expect((await replay.since('room', 0)).map((m) => m.data.user)).toEqual([99, '', null]);

		// Invalid values in publish + publishBatch warn once per store without leaking value.
		await replay.publish(platform, 'room', 'msg', { user: { secret: SECRET } });
		await replay.publishBatch(platform, [
			{ topic: 'room', event: 'msg', data: { user: { secret: SECRET } } }
		]);
		expect(warn).toHaveBeenCalledTimes(1);
		expect(warn.mock.calls[0][0]).not.toContain(SECRET);
		expect(registeredRecord(warn.mock.calls[0][0], EXTENSIONS_ERROR_IDS.FORGET_USER_ID_INVALID).attributes)
			.toEqual({ store: 'postgres replay' });

		// Throwing extractor keeps best-effort publish without invalid-value warning.
		const throwing = createPgReplay(mockPgClient(), {
			cleanupInterval: 0,
			forgetUserId: () => { throw new Error('boom'); }
		});
		cleanups.push(() => throwing.destroy());
		await throwing.publish(platform, 'room', 'msg', { user: 42 });
		expect(await throwing.purgeUser(null, '42')).toBe(0);
		expect(warn).toHaveBeenCalledTimes(1);
	});

	it('postgres tasks erases 42 and 42n via forgetUserId and forgetIdentity, and warns once on invalid forgetUserId', async () => {
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		const client = mockPgClient();
		const runner = createTaskRunner(client, {
			cleanupInterval: 0,
			forgetUserId: (input) => input.user === 'bigint-42' ? 42n : input.user
		});
		cleanups.push(() => runner.destroy());

		await runner.enqueue('job', { input: { user: 42 } });
		await runner.enqueue('job', { input: { user: 'bigint-42' } });
		await runner.enqueue('job', { input: { user: '42' } });
		await runner.enqueue('job', { input: { user: 99 } });
		await runner.enqueue('job', { input: { user: '' } });
		await runner.enqueue('job', { input: { user: null } });
		expect(warn).not.toHaveBeenCalled();

		expect(await runner.purgeUser(null, '42')).toBe(3);

		// Invalid forgetUserId values warn once per store without leaking value.
		await runner.enqueue('job', { input: { user: { secret: SECRET } } });
		await runner.enqueue('job', { input: { user: true } });
		expect(invalidWarnings(warn)).toHaveLength(1);
		expect(invalidWarnings(warn)[0]).not.toContain(SECRET);
		expect(registeredRecord(invalidWarnings(warn)[0], EXTENSIONS_ERROR_IDS.FORGET_USER_ID_INVALID).attributes)
			.toEqual({ store: 'postgres tasks' });

		// Throwing forgetUserId remains best-effort without emitting invalid-value warning.
		const throwing = createTaskRunner(mockPgClient(), {
			cleanupInterval: 0,
			forgetUserId: () => { throw new Error('boom'); }
		});
		cleanups.push(() => throwing.destroy());
		await throwing.enqueue('job', { input: { user: 42 } });
		expect(await throwing.purgeUser(null, '42')).toBe(0);
		expect(invalidWarnings(warn)).toHaveLength(1);

		// Qualified forgetIdentity also accepts finite numbers and bigints.
		const qualified = createTaskRunner(mockPgClient(), {
			cleanupInterval: 0,
			forgetIdentity: (input) => input.owner === null
				? null
				: { tenantId: input.tenant, userId: input.owner === 'bigint-42' ? 42n : input.owner }
		});
		cleanups.push(() => qualified.destroy());
		await qualified.enqueue('job', { input: { tenant: 'acme', owner: 42 } });
		await qualified.enqueue('job', { input: { tenant: 'acme', owner: 'bigint-42' } });
		await qualified.enqueue('job', { input: { tenant: 'other', owner: 42 } });
		expect(await qualified.purgeUser('acme', '42')).toBe(2);
		expect(await qualified.purgeUser('other', '42')).toBe(1);
	});

	it('redis session erases 42 and 42n via forgetUserId and forgetIdentity, and warns once while rejecting invalid values', async () => {
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		const client = mockRedisClient('sess-num:');
		const sessions = createDistributedSession(client, {
			refreshOnGet: false,
			forgetUserId: (data) => data.user === 'bigint-42' ? 42n : data.user === 'nan' ? NaN : data.user
		});
		await sessions.set('tok-num', { user: 42 });
		await sessions.set('tok-big', { user: 'bigint-42' });
		await sessions.set('tok-str', { user: '42' });
		await sessions.set('tok-other', { user: 99 });
		await sessions.set('tok-empty', { user: '' });
		await sessions.set('tok-null', { user: null });
		expect(warn).not.toHaveBeenCalled();

		expect(await sessions.purgeUser(null, '42')).toBe(3);
		expect(await sessions.get('tok-num')).toBeNull();
		expect(await sessions.get('tok-big')).toBeNull();
		expect(await sessions.get('tok-str')).toBeNull();
		expect(await sessions.get('tok-other')).toEqual({ user: 99 });
		expect(await sessions.get('tok-empty')).toEqual({ user: '' });
		expect(await sessions.get('tok-null')).toEqual({ user: null });

		// Unsupported return values emit one warning per store without leaking value and reject the write.
		await expect(sessions.set('tok-bad-1', { user: { secret: SECRET } })).rejects.toMatchObject({ erasureIndexIncomplete: true });
		await expect(sessions.set('tok-bad-2', { user: 'nan' })).rejects.toMatchObject({ erasureIndexIncomplete: true });
		expect(await sessions.get('tok-bad-1')).toBeNull();
		expect(invalidWarnings(warn)).toHaveLength(1);
		expect(invalidWarnings(warn)[0]).not.toContain(SECRET);
		expect(registeredRecord(invalidWarnings(warn)[0], EXTENSIONS_ERROR_IDS.FORGET_USER_ID_INVALID).attributes)
			.toEqual({ store: 'session' });

		// Throwing forgetUserId still rejects without emitting an invalid-value warning.
		const throwing = createDistributedSession(mockRedisClient('sess-throw:'), {
			refreshOnGet: false,
			forgetUserId: () => { throw new Error('boom'); }
		});
		await expect(throwing.set('tok-throw', { user: 42 })).rejects.toMatchObject({ erasureIndexIncomplete: true });
		expect(invalidWarnings(warn)).toHaveLength(1);

		// Qualified forgetIdentity also accepts finite numbers and bigints.
		const qClient = mockRedisClient('sess-qnum:');
		const qualified = createDistributedSession(qClient, {
			refreshOnGet: false,
			forgetIdentity: (data) => ({ tenantId: data.tenant, userId: data.user === 'bigint-42' ? 42n : data.user })
		});
		await qualified.set('q-num', { tenant: 'acme', user: 42 });
		await qualified.set('q-big', { tenant: 'acme', user: 'bigint-42' });
		await qualified.set('q-other', { tenant: 'other', user: 42 });
		expect(await qualified.purgeUser('acme', '42')).toBe(2);
		expect(await qualified.get('q-num')).toBeNull();
		expect(await qualified.get('q-big')).toBeNull();
		expect(await qualified.get('q-other')).toEqual({ tenant: 'other', user: 42 });
	});

	it('redis connection registry identifyIdentity normalizes numeric and bigint userIds', async () => {
		const client = mockRedisClient('reg-num:');
		const registry = createConnectionRegistry(client, {
			heartbeat: 60_000,
			identifyIdentity: (ws) => ws.getUserData()?.owner ?? null
		});
		cleanups.push(() => registry.destroy());

		const platform = mockPlatform();
		const wsNum = mockWs({ owner: { tenantId: 'acme', userId: 42 }, sessionId: 's-1' });
		const wsBig = mockWs({ owner: { tenantId: 'acme', userId: 7n }, sessionId: 's-2' });
		const wsZero = mockWs({ owner: { tenantId: null, userId: 0 }, sessionId: 's-3' });
		await registry.hooks.open(wsNum, { platform, sessionId: 's-1' });
		await registry.hooks.open(wsBig, { platform, sessionId: 's-2' });
		await registry.hooks.open(wsZero, { platform, sessionId: 's-3' });

		expect(await registry.lookup({ tenantId: 'acme', userId: '42' })).not.toBeNull();
		expect(await registry.lookup({ tenantId: 'acme', userId: 42 })).not.toBeNull();
		expect(await registry.lookup({ tenantId: 'acme', userId: '7' })).not.toBeNull();
		expect(await registry.lookup({ tenantId: null, userId: '0' })).not.toBeNull();

		expect(await registry.purgeUser('acme', '42')).toBe(1);
		expect(await registry.purgeUser('acme', '7')).toBe(1);
		expect(await registry.purgeUser(null, '0')).toBe(1);
		expect(await registry.lookup({ tenantId: 'acme', userId: '42' })).toBeNull();
		expect(await registry.lookup({ tenantId: 'acme', userId: '7' })).toBeNull();
		expect(await registry.lookup({ tenantId: null, userId: '0' })).toBeNull();
	});
});
