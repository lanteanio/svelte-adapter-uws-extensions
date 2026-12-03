import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createDeadLetter } from '../../src/redis/dead-letter.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { installFakeRuntimeClock, releaseRuntimeClock } from '../helpers/runtime-clock.js';
import { monotonicNow } from '../../src/shared/runtime.js';

const clients = [];
const byAuthor = rec => rec.data.author;
// Every capture in these tests is of a delivery that started before the
// purge, so a tombstone that applies to it must drop it.
const rec = (topic, author, startedAt) => ({ webhookId: 'hook', topic, event: 'created', data: { author }, attempts: 1, error: 'failed', startedAt });
const make = () => { const client = mockRedisClient(); clients.push(client); return { client, store: createDeadLetter(client, { forgetUserId: byAuthor }) }; };
const fence = (client, scope, user) => client.key('dlq:tombstone:v2:{dlq}:' + JSON.stringify([scope, user]));
beforeEach(() => { vi.useFakeTimers(); installFakeRuntimeClock(); });
afterEach(async () => { for (const client of clients.splice(0)) await client.quit(); releaseRuntimeClock(); vi.useRealTimers(); });

describe('dead-letter erasure tombstone identity', () => {
	it('keeps a tenant purge apart from an untenanted user whose id starts with the tenant', async () => {
		const { store } = make();
		const startedAt = monotonicNow();
		await store.purgeUser('one', 'user');
		expect(await store.add(rec('@t/one/orders', 'user', startedAt))).toBeNull();
		for (const kept of [rec('orders', 'one/user', startedAt), rec('@t/two/orders', 'user', startedAt), rec('@t/one/orders', 'other', startedAt)]) {
			expect(await store.add(kept)).not.toBeNull();
		}
		expect(await store.count()).toBe(3);
	});

	it('keeps an untenanted purge of a slash-bearing id apart from tenant users', async () => {
		const { store } = make();
		const startedAt = monotonicNow();
		await store.purgeUser(null, 'one/user');
		expect(await store.add(rec('orders', 'one/user', startedAt))).toBeNull();
		for (const kept of [rec('@t/one/orders', 'user', startedAt), rec('@t/two/orders', 'one/user', startedAt), rec('orders', 'user', startedAt)]) {
			expect(await store.add(kept)).not.toBeNull();
		}
		expect(await store.count()).toBe(3);
	});

	it('keeps an untenanted purge apart from a tenant literally named ~', async () => {
		const { store } = make();
		const startedAt = monotonicNow();
		await store.purgeUser(null, 'user');
		expect(await store.add(rec('orders', 'user', startedAt))).toBeNull();
		expect(await store.add(rec('@t/~/orders', 'user', startedAt))).not.toBeNull();
		expect(await store.count()).toBe(1);
	});

	it.each([['\ud800', '\ufffd'], ['\ufffd', '\ud800'], ['\ud800', '\ud801'], ['\ud800', '\udc00']])('keeps distinct UTF-16 user ids apart: %j', async (erased, kept) => {
		const { store } = make();
		const startedAt = monotonicNow();
		await store.purgeUser('one', erased);
		expect(await store.add(rec('@t/one/orders', erased, startedAt))).toBeNull();
		expect(await store.add(rec('@t/one/orders', kept, startedAt))).not.toBeNull();
		expect(await store.add(rec('@t/two/orders', erased, startedAt))).not.toBeNull();
		expect(await store.count()).toBe(2);
	});

	it('writes one tombstone in the collection slot and no key of the earlier layout', async () => {
		const { client, store } = make();
		const startedAt = monotonicNow();
		await store.purgeUser('one', 'user');
		expect(await client.redis.exists(fence(client, 'one', 'user'))).toBe(1);
		expect(await client.redis.pttl(fence(client, 'one', 'user'))).toBeGreaterThan(0);
		for (const legacy of ['dlq:purged:one/user', 'dlq:purged:user']) expect(await client.redis.exists(client.key(legacy))).toBe(0);
		// A user id that spells the key's own text is just another user.
		expect(await store.add(rec('orders', '{dlq}:' + JSON.stringify(['one', 'user']), startedAt))).not.toBeNull();
	});

	it('ignores tombstones of the earlier layout and keeps the records stored before', async () => {
		const { client, store } = make();
		const startedAt = monotonicNow();
		const existing = await store.add(rec('orders', 'retained', startedAt));
		const time = await client.redis.time();
		const stamp = Number(time[0]) * 1000 + Math.floor(Number(time[1]) / 1000);
		for (const legacy of ['dlq:purged:one/user', 'dlq:purged:user']) await client.redis.set(client.key(legacy), String(stamp), 'PX', 600000);
		expect(await store.add(rec('@t/one/orders', 'user', startedAt))).not.toBeNull();
		expect(await store.add(rec('orders', 'one/user', startedAt))).not.toBeNull();
		expect((await store.get(existing)).data.author).toBe('retained');
	});

	it('refuses an older capture whose write reaches Redis after a completed purge', async () => {
		const { client, store } = make();
		const reached = Promise.withResolvers();
		const resume = Promise.withResolvers();
		const redis = {
			...client.redis,
			defineCommand(name, { lua }) {
				this[name] = async (numKeys, ...args) => {
					if (lua.startsWith('-- DLQ_ADD')) {
						reached.resolve();
						await resume.promise;
					}
					return client.redis.eval(lua, numKeys, ...args);
				};
			}
		};
		const delayed = createDeadLetter({ ...client, redis }, { forgetUserId: byAuthor });
		const startedAt = monotonicNow();
		const previous = await store.add(rec('@t/one/orders', 'user', startedAt));
		const pending = delayed.add(rec('@t/one/orders', 'user', startedAt));
		try {
			await reached.promise;
			expect(await store.purgeUser('one', 'user')).toBe(1);
			expect(await store.get(previous)).toBeNull();
		} finally { resume.resolve(); }
		expect(await pending).toBeNull();
		expect(await store.count()).toBe(0);
	});

	it.each([false, true])('refuses a concurrent purge after a clock rollback (existing purge at that millisecond: %s)', async seeded => {
		const { client, store } = make();
		const reached = Promise.withResolvers();
		const resume = Promise.withResolvers();
		let now = 9000;
		const redis = {
			...client.redis,
			defineCommand(name, { lua }) {
				this[name] = async (numKeys, ...args) => {
					if (lua.startsWith('-- DLQ_ADD')) {
						reached.resolve();
						await resume.promise;
					}
					const script = lua.startsWith('-- DLQ_FENCE_CLOCK')
						? lua.replace("redis.call('TIME')", '{ ' + Math.floor(now / 1000) + ', ' + (now % 1000) * 1000 + ' }')
						: lua;
					return client.redis.eval(script, numKeys, ...args);
				};
			}
		};
		const controlled = createDeadLetter({ ...client, redis }, { forgetUserId: byAuthor });
		if (seeded) await controlled.purgeUser('one', 'user');
		now = 10000;
		const pending = controlled.add(rec('@t/one/orders', 'user'));
		try {
			await reached.promise;
			now = 9000;
			expect(await controlled.purgeUser('one', 'user')).toBe(0);
		} finally { resume.resolve(); }
		expect(await pending).toBeNull();
		expect(await store.count()).toBe(0);
	});
});
