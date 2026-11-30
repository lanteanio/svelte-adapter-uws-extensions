import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createDeadLetter } from '../../src/redis/dead-letter.js';
import { monotonicNow, resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';

const byAuthor = rec => rec.data?.author;
const rec = (over = {}) => ({ webhookId: 'hook', topic: 'orders', event: 'created', data: { author: 'u1', n: 1 }, attempts: 1, error: 'failed', ...over });

describe('redis dead-letter keyed captures', () => {
	let client, clockMs;
	const k = name => client.key('dlq:' + name + ':{dlq}');
	const hashSize = async name => Object.keys(await client.redis.hgetall(k(name))).length;
	beforeEach(() => {
		clockMs = 1_000_000;
		setRuntimeEnv({ clock: { now: () => clockMs, monotonic: () => clockMs, wallEpoch: () => clockMs } });
		client = mockRedisClient('test:');
	});
	afterEach(() => { resetRuntimeEnv(); });

	it('declares keyedAdd and exposes key on every record', async () => {
		const store = createDeadLetter(client);
		expect(store.keyedAdd).toBe(true);
		const keyed = await store.add(rec({ key: 'k1' }));
		const plain = await store.add(rec());
		expect((await store.get(keyed)).key).toBe('k1');
		expect((await store.get(plain)).key).toBeNull();
		expect((await store.list()).map(r => r.key).sort()).toEqual([null, 'k1'].sort());
	});

	it('returns the retained receipt for a repeat of the same webhook, tenant and key without writing', async () => {
		const store = createDeadLetter(client);
		const first = await store.add(rec({ key: 'k1', data: { n: 1 } }));
		expect(await store.add(rec({ key: 'k1', data: { n: 2 }, event: 'other' }))).toBe(first);
		expect(await store.count()).toBe(1);
		expect((await store.get(first)).data).toEqual({ n: 1 });
		expect(await hashSize('bytes')).toBe(1);
	});

	it('keeps keys apart by webhook and by tenant, untenanted and malformed topics included', async () => {
		const store = createDeadLetter(client);
		const ids = new Set();
		for (const over of [{}, { webhookId: 'other' }, { topic: '@t/a/orders' }, { topic: '@t/b/orders' }, { topic: '@t/~/orders' }, { topic: '@t//orders' }]) {
			ids.add(await store.add(rec({ key: 'shared', ...over })));
		}
		expect(ids.size).toBe(6);
		// Same tenant, another topic: the scope matches, so the receipt does.
		expect(await store.add(rec({ key: 'shared', topic: '@t/a/invoices' }))).toBe(await store.add(rec({ key: 'shared', topic: '@t/a/orders' })));
	});

	it('refuses an invalid key at once, before any write', () => {
		const store = createDeadLetter(client);
		for (const key of ['', 'x'.repeat(257), 7, {}]) expect(() => store.add(rec({ key }))).toThrow(TypeError);
	});

	it('records the byte length of the data JSON it writes', async () => {
		const store = createDeadLetter(client);
		const cases = [[{ a: 'x' }, 9], ['\u00e9\u20ac', 7], [null, 4], [undefined, 0]];
		for (const [data, bytes] of cases) {
			const id = await store.add(rec({ data }));
			expect(Number(await client.redis.hget(k('bytes'), id))).toBe(bytes);
			const stored = JSON.parse(await client.redis.hget(k('recs'), id));
			expect('data' in stored).toBe(data !== undefined);
		}
	});

	it('returns the receipt for an unserializable repeat and rejects an unserializable first capture', async () => {
		const store = createDeadLetter(client);
		await expect(store.add(rec({ key: 'k1', data: { n: 1n } }))).rejects.toThrow(TypeError);
		await expect(store.add(rec({ data: { n: 1n } }))).rejects.toThrow(TypeError);
		expect(await store.count()).toBe(0);
		const id = await store.add(rec({ key: 'k1' }));
		expect(await store.add(rec({ key: 'k1', data: { n: 1n } }))).toBe(id);
	});

	it('checks the tombstone before the receipt of another user holding the same key', async () => {
		const store = createDeadLetter(client, { forgetUserId: byAuthor });
		const keeper = await store.add(rec({ key: 'shared', data: { author: 'keeper' } }));
		const startedAt = monotonicNow();
		clockMs += 1000;
		await store.purgeUser(null, 'u1');
		expect(await store.add(rec({ key: 'shared', startedAt }))).toBeNull();
		expect((await store.get(keeper)).data.author).toBe('keeper');
		expect(await hashSize('bytes')).toBe(1);
	});

	describe('a key and its byte length are held exactly as long as the record', () => {
		const settled = async (store, id) => {
			expect(await client.redis.hget(k('bytes'), id)).toBeNull();
			expect(await client.redis.hget(k('capture-owner'), id)).toBeNull();
			expect(await hashSize('capture')).toBe(await store.count());
			expect(await hashSize('bytes')).toBe(await store.count());
		};
		it('remove', async () => {
			const store = createDeadLetter(client);
			const id = await store.add(rec({ key: 'k1' }));
			expect(await store.remove(id)).toBe(true);
			await settled(store, id);
			expect(await store.add(rec({ key: 'k1' }))).not.toBe(id);
		});
		it('purgeUser', async () => {
			const store = createDeadLetter(client, { forgetUserId: byAuthor });
			const id = await store.add(rec({ key: 'k1' }));
			await store.add(rec({ key: 'k2', data: { author: 'u2' } }));
			expect(await store.purgeUser(null, 'u1')).toBe(1);
			await settled(store, id);
		});
		it('eviction by count', async () => {
			const store = createDeadLetter(client, { max: 1 });
			const id = await store.add(rec({ key: 'k1' }));
			await store.add(rec({ key: 'k2' }));
			await settled(store, id);
			expect(await store.add(rec({ key: 'k1' }))).not.toBe(id);
		});
		it('expiry', async () => {
			const store = createDeadLetter(client, { ttlMs: 60_000 });
			const id = await store.add(rec({ key: 'k1', failedAt: clockMs }));
			clockMs += 60_000;
			const next = await store.add(rec({ key: 'k1', failedAt: clockMs }));
			expect(next).not.toBe(id);
			await settled(store, id);
		});
		it('clear', async () => {
			const store = createDeadLetter(client);
			const id = await store.add(rec({ key: 'k1' }));
			await store.clear();
			await settled(store, id);
			for (const name of ['capture', 'capture-owner', 'bytes']) expect(await client.redis.exists(k(name))).toBe(0);
		});
		it('a tombstoned capture writes none of them', async () => {
			const store = createDeadLetter(client, { forgetUserId: byAuthor });
			const startedAt = monotonicNow();
			clockMs += 1000;
			await store.purgeUser(null, 'u1');
			expect(await store.add(rec({ key: 'k1', startedAt }))).toBeNull();
			for (const name of ['capture', 'capture-owner', 'bytes']) expect(await client.redis.exists(k(name))).toBe(0);
		});
		it('repair of entries left without a record', async () => {
			const store = createDeadLetter(client);
			const id = await store.add(rec({ key: 'k1' }));
			await client.redis.hset(k('bytes'), '900', '5');
			await client.redis.hset(k('capture-owner'), '901', '["hook",null,"gone"]');
			await client.redis.hset(k('capture'), '["hook",null,"gone"]', '901');
			await store.add(rec({ key: 'k2' }));
			await settled(store, '900');
			await settled(store, '901');
			expect(await client.redis.hget(k('capture'), '["hook",null,"gone"]')).toBeNull();
			expect(await store.add(rec({ key: 'k1' }))).toBe(id);
		});
	});

	it('settles within five seconds when Redis does not answer', async () => {
		let fire;
		setRuntimeEnv({
			clock: { now: () => clockMs, monotonic: () => clockMs, wallEpoch: () => clockMs },
			timers: { set: (cb, ms) => { if (ms === 5000) fire = cb; return 1; }, clear: () => {} }
		});
		const store = createDeadLetter(client, { forgetUserId: byAuthor });
		const reached = Promise.withResolvers();
		const clockReply = Promise.withResolvers();
		const define = client.redis.defineCommand.bind(client.redis);
		client.redis.defineCommand = (name, spec) => {
			if (!spec.lua.startsWith('-- DLQ_FENCE_CLOCK')) return define(name, spec);
			client.redis[name] = () => { reached.resolve(); return clockReply.promise; };
		};
		const pending = store.add(rec({ key: 'k1' }));
		await reached.promise;
		clockMs += 5000;
		expect(typeof fire).toBe('function');
		fire();
		await expect(pending).rejects.toMatchObject({ name: 'TimeoutError', code: 'OPERATION_TIMEOUT' });
		clockReply.resolve([clockMs, null, null]);
		await new Promise(resolve => setImmediate(resolve));
		expect(await store.count()).toBe(0);
	});
});
