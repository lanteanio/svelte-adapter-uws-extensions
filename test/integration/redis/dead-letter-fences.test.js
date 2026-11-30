import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { redisNowMs } from '../helpers/backend-clock.js';
import { createDeadLetter } from '../../../src/redis/dead-letter.js';
import { monotonicNow } from '../../../src/shared/runtime.js';
import { keySlot } from '../../../src/shared/cluster.js';

const byAuthor = rec => rec.data.author;
// Every capture in these tests is of a delivery that started before the
// purge, so a tombstone that applies to it must drop it.
const rec = (topic, author, startedAt) => ({ webhookId: 'hook', topic, event: 'created', data: { author }, attempts: 1, error: 'failed', startedAt });

describe('dead-letter erasure tombstone identity on a real server', () => {
	let client, store;
	const fence = (scope, user) => client.key('dlq:tombstone:v2:{dlq}:' + JSON.stringify([scope, user]));
	beforeAll(() => { client = createBackendClient({ keyPrefix: 'inttest-dlq-fences:' }); });
	beforeEach(async () => { await resetBackendKeys(client); store = createDeadLetter(client, { forgetUserId: byAuthor }); });
	afterAll(async () => { await resetBackendKeys(client); await client.quit(); });

	it('refuses an older capture whose write reaches Redis after a completed purge', async () => {
		const reached = Promise.withResolvers();
		const resume = Promise.withResolvers();
		const redis = {
			time: () => client.redis.time(),
			get: key => client.redis.get(key),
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
		const reached = Promise.withResolvers();
		const resume = Promise.withResolvers();
		let now = 9000;
		const redis = {
			hgetall: key => client.redis.hgetall(key),
			defineCommand(name, { lua }) {
				this[name] = async (numKeys, ...args) => {
					if (lua.startsWith('-- DLQ_ADD')) {
						reached.resolve();
						await resume.promise;
					}
					// Control only the node's TIME reading. The fence, expiry and
					// delayed add all execute atomically on the actual Redis slot.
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

	it('keeps tenant users and slash-bearing untenanted users apart in both directions', async () => {
		const startedAt = monotonicNow();
		await store.purgeUser('one', 'user');
		expect(await store.add(rec('@t/one/orders', 'user', startedAt))).toBeNull();
		for (const kept of [rec('orders', 'one/user', startedAt), rec('@t/two/orders', 'user', startedAt), rec('@t/one/orders', 'other', startedAt)]) {
			expect(await store.add(kept)).not.toBeNull();
		}
		expect(await store.count()).toBe(3);
		await resetBackendKeys(client);
		await store.purgeUser(null, 'one/user');
		expect(await store.add(rec('orders', 'one/user', startedAt))).toBeNull();
		for (const kept of [rec('@t/one/orders', 'user', startedAt), rec('@t/two/orders', 'one/user', startedAt), rec('orders', 'user', startedAt)]) {
			expect(await store.add(kept)).not.toBeNull();
		}
		expect(await store.count()).toBe(3);
	});

	it('keeps an untenanted purge apart from a tenant literally named ~', async () => {
		const startedAt = monotonicNow();
		await store.purgeUser(null, 'user');
		expect(await store.add(rec('orders', 'user', startedAt))).toBeNull();
		expect(await store.add(rec('@t/~/orders', 'user', startedAt))).not.toBeNull();
		expect(await store.count()).toBe(1);
	});

	// Redis keys are bytes: a lone surrogate written raw reaches the server as
	// the UTF-8 of U+FFFD, so two different user ids would share a tombstone.
	it.each([['\ud800', '\ufffd'], ['\ufffd', '\ud800'], ['\ud800', '\ud801'], ['\ud800', '\udc00']])('keeps distinct UTF-16 user ids apart: %j', async (erased, kept) => {
		const startedAt = monotonicNow();
		await store.purgeUser('one', erased);
		expect(await store.add(rec('@t/one/orders', erased, startedAt))).toBeNull();
		expect(await store.add(rec('@t/one/orders', kept, startedAt))).not.toBeNull();
		expect(await store.add(rec('@t/two/orders', erased, startedAt))).not.toBeNull();
		expect(await store.count()).toBe(2);
	});

	it('ignores keys of the earlier layout, keeps stored records, and puts the tombstone in the collection slot', async () => {
		const startedAt = monotonicNow();
		const stamp = Math.floor(await redisNowMs(client));
		const existing = await store.add(rec('orders', 'retained', startedAt));
		for (const legacy of ['dlq:purged:one/user', 'dlq:purged:user', 'dlq:purged:~/one/user']) {
			await client.redis.set(client.key(legacy), String(stamp), 'PX', 600000);
		}
		expect(await store.add(rec('@t/one/orders', 'user', startedAt))).not.toBeNull();
		expect(await store.add(rec('orders', 'one/user', startedAt))).not.toBeNull();
		await store.purgeUser('one', 'user');
		expect((await store.get(existing)).data.author).toBe('retained');
		expect(await store.add(rec('orders', '{dlq}:' + JSON.stringify(['one', 'user']), startedAt))).not.toBeNull();
		expect(keySlot(fence('one', 'user'))).toBe(keySlot(client.key('dlq:recs:{dlq}')));
		const pttl = await client.redis.pttl(fence('one', 'user'));
		expect(pttl).toBeGreaterThan(0);
		expect(pttl).toBeLessThanOrEqual(600000);
	});
});
