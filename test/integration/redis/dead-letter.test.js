/**
 * Integration tests for redis/dead-letter against a real Redis/Valkey server.
 *
 * The mock-based suite at test/redis/dead-letter.test.js covers the surface;
 * this file pins what only a real server can prove: the MULTI-paired hash+zset
 * mutations stay in agreement after every operation (ZCARD is the authoritative
 * count), retention clocks off the server's TIME command - a skewed producer
 * stamp can neither mass-evict healthy records nor pin its own - and the
 * PEXPIRE backstop actually lands, so an idle queue self-cleans within ttlMs.
 * The Valkey tiers re-run this file on a real Valkey server.
 */
import { describe, it, expect, beforeAll, beforeEach, afterAll } from 'vitest';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { redisNowMs, waitRedisMs } from '../helpers/backend-clock.js';
import { monotonicNow } from '../../../src/shared/runtime.js';
import { createDeadLetter } from '../../../src/redis/dead-letter.js';
import { createMetrics } from '../../../src/prometheus/index.js';

const byAuthor = (record) => (record && record.data && record.data.author) || null;

const rec = (over = {}) => ({
	webhookId: 'w1',
	topic: 'orders',
	event: 'created',
	data: { n: 1 },
	attempts: 3,
	error: 'boom',
	...over
});

describe('redis dead-letter (integration)', () => {
	let client;

	beforeAll(() => {
		client = createBackendClient({ keyPrefix: 'inttest-dlq:' });
	});

	beforeEach(async () => {
		await resetBackendKeys(client);
	});

	afterAll(async () => {
		await client.quit();
	});

	it('add/remove keep the hash and the order set in agreement', async () => {
		const dlq = createDeadLetter(client);
		const now = await redisNowMs(client);
		const id1 = await dlq.add(rec({ failedAt: now - 1_000 }));
		const id2 = await dlq.add(rec({ failedAt: now - 500 }));

		expect(await client.redis.hlen(client.key('dlq:recs:{dlq}'))).toBe(2);
		expect(await client.redis.zcard(client.key('dlq:order:{dlq}'))).toBe(2);

		expect(await dlq.remove(id1)).toBe(true);
		expect(await dlq.remove(id1)).toBe(false); // already gone
		expect(await client.redis.hlen(client.key('dlq:recs:{dlq}'))).toBe(1);
		expect(await client.redis.zcard(client.key('dlq:order:{dlq}'))).toBe(1);
		expect((await dlq.list()).map((r) => r.id)).toEqual([id2]);
	});

	it('clamps an implausible failedAt to the server clock', async () => {
		const dlq = createDeadLetter(client);
		const before = await redisNowMs(client);
		const id = await dlq.add(rec({ failedAt: before + 3_600_000 }));
		const after = await redisNowMs(client);

		const got = await dlq.get(id);
		expect(got.failedAt).toBeGreaterThanOrEqual(Math.floor(before));
		expect(got.failedAt).toBeLessThanOrEqual(Math.ceil(after));
	});

	it('evicts on the server clock: stale records swept, a future stamp cannot mass-evict', async () => {
		const metrics = createMetrics();
		const dlq = createDeadLetter(client, { ttlMs: 60_000, metrics });
		try {
			const now = await redisNowMs(client);
			expect(await dlq.add(rec({ webhookId: 'stale', failedAt: now - 120_000 }))).toBeNull();
			expect(await dlq.add(rec({ webhookId: 'stale-keyed', key: 'k-stale', failedAt: now - 120_000 }))).toBeNull();
			expect(await dlq.add(rec({ webhookId: 'stale-keyed', key: 'k-stale', failedAt: now - 120_000 }))).toBeNull();

			const healthyId = await dlq.add(rec({ webhookId: 'healthy', key: 'k-live', failedAt: now - 1_000 }));
			expect(healthyId).toBeTruthy();
			expect(await dlq.add(rec({ webhookId: 'healthy', key: 'k-live', failedAt: now - 120_000 }))).toBe(healthyId);

			// A producer stamping an hour ahead: under a stamp-clocked cutoff this
			// would sweep everything older than future-ttl, i.e. the healthy record.
			const skewedId = await dlq.add(rec({ webhookId: 'skewed', failedAt: now + 3_600_000 }));
			expect(skewedId).toBeTruthy();

			const kept = (await dlq.list()).map((r) => r.webhookId).sort();
			expect(kept).toEqual(['healthy', 'skewed']);
			expect(await dlq.count()).toBe(2);
			expect(await metrics.serialize()).toMatch(/dead_letter_added_total\{topic="all"\}\s+2\b/);
		} finally {
			dlq.destroy();
		}
	});

	it('arms a PEXPIRE backstop so an idle queue self-cleans within ttlMs', async () => {
		const dlq = createDeadLetter(client, { ttlMs: 600, max: 2 });
		const keys = ['recs', 'order', 'seq', 'tenant', 'tenant-order', 'tenant-size', 'tenant-rank'].map((k) => client.key(`dlq:${k}:{dlq}`));
		const now = await redisNowMs(client);
		// With one tenant, an eviction and a remove each empty the rank key and
		// create it again; it keeps a backstop too.
		for (let n = 0; n < 2; n++) await dlq.add(rec({ topic: '@t/t0/orders', failedAt: now }));
		const removable = await dlq.add(rec({ topic: '@t/t0/orders', failedAt: now }));
		expect(await dlq.remove(removable)).toBe(true);

		for (const key of keys) {
			const pttl = await client.redis.pttl(key);
			expect(pttl, key).toBeGreaterThan(0);
			expect(pttl, key).toBeLessThanOrEqual(600);
		}

		// No further writes: the keys must expire on their own (server clock).
		await waitRedisMs(client, 800);
		expect(await client.redis.exists(...keys)).toBe(0);
		expect(await dlq.count()).toBe(0);
	});

	it('ttlMs: 0 keeps the keys persistent (no backstop TTL)', async () => {
		const dlq = createDeadLetter(client);
		await dlq.add(rec({ failedAt: await redisNowMs(client) }));
		expect(await client.redis.pttl(client.key('dlq:recs:{dlq}'))).toBe(-1);
		expect(await client.redis.pttl(client.key('dlq:order:{dlq}'))).toBe(-1);
	});

	it('keeps records, ids and open cursors past the old expiry once ttlMs is turned off', async () => {
		const collection = ['seq', 'recs', 'order', 'tenant', 'tenant-order', 'tenant-size', 'tenant-rank', 'capture',
			'capture-owner', 'bytes', 'page', 'topic-page', 'page-member', 'page-generation', 'page-seq'];
		const now = await redisNowMs(client);
		expect(await createDeadLetter(client, { ttlMs: 1500 }).add(rec({ key: 'k1', failedAt: now }))).toBe('1');
		for (const name of collection) expect(await client.redis.pttl(client.key(`dlq:${name}:{dlq}`)), name).toBeGreaterThan(0);
		const dlq = createDeadLetter(client);
		expect(await dlq.add(rec({ topic: '@t/b/orders', failedAt: now }))).toBe('2');
		for (const name of collection) expect(await client.redis.pttl(client.key(`dlq:${name}:{dlq}`)), name).toBe(-1);
		const first = await dlq.page({ limit: 1 });
		await waitRedisMs(client, 1700);
		expect(await dlq.count()).toBe(2);
		expect((await dlq.page({ limit: 1, after: first.next })).records.map((r) => r.id)).toEqual(['1']);
		expect(await dlq.add(rec({ failedAt: now }))).toBe('3');
	});

	it('forget tombstone drops a delivery that raced the purge (real PX, within the window)', async () => {
		const dlq = createDeadLetter(client, { forgetUserId: byAuthor, forgetTombstoneMs: 60_000 });
		const startedAt = monotonicNow();               // delivery already in flight
		expect(await dlq.purgeUser(null, 'u1')).toBe(0); // empty store; tombstone armed
		// The in-flight delivery finally exhausts retries and is captured after the
		// purge; its server-clock start precedes the purge, so it is dropped.
		const dropped = await dlq.add(rec({ data: { author: 'u1', body: 'PII' }, failedAt: await redisNowMs(client), startedAt }));
		expect(dropped).toBeNull();
		expect(await dlq.count()).toBe(0);
		// The tombstone key carries a real PX countdown.
		const pttl = await client.redis.pttl(client.key('dlq:tombstone:v2:{dlq}:' + JSON.stringify([null, 'u1'])));
		expect(pttl).toBeGreaterThan(0);
		expect(pttl).toBeLessThanOrEqual(60_000);
	});

	it('the tombstone PX-expires: a delivery past forgetTombstoneMs resurrects (documented residual)', async () => {
		const dlq = createDeadLetter(client, { forgetUserId: byAuthor, forgetTombstoneMs: 200 });
		const startedAt = monotonicNow();
		await dlq.purgeUser(null, 'u1');
		// Wait past the 200ms tombstone on Redis's own clock: the key expires, so
		// the drop-check finds nothing and the raced delivery is re-inserted. This
		// is the parity residual - a delivery outliving the window resurrects.
		await waitRedisMs(client, 400);
		expect(await client.redis.pttl(client.key('dlq:tombstone:v2:{dlq}:' + JSON.stringify([null, 'u1'])))).toBe(-2); // gone
		const resurrected = await dlq.add(rec({ data: { author: 'u1', body: 'PII' }, failedAt: await redisNowMs(client), startedAt }));
		expect(resurrected).not.toBeNull();
		expect(await dlq.count()).toBe(1);
	});

	it('scopes the tombstone by tenant on a real server', async () => {
		const dlq = createDeadLetter(client, { forgetUserId: byAuthor, forgetTombstoneMs: 60_000 });
		const startedAt = monotonicNow();
		await dlq.purgeUser('acme', 'u1');
		expect(await client.redis.pttl(client.key('dlq:tombstone:v2:{dlq}:' + JSON.stringify(['acme', 'u1'])))).toBeGreaterThan(0);
		const failedAt = await redisNowMs(client);
		expect(await dlq.add(rec({ topic: '@t/acme/orders', data: { author: 'u1', body: 'PII' }, failedAt, startedAt }))).toBeNull();
		expect(await dlq.add(rec({ topic: '@t/globex/orders', data: { author: 'u1', body: 'kept' }, failedAt, startedAt }))).not.toBeNull();
		expect((await dlq.list()).map(r => r.topic)).toEqual(['@t/globex/orders']);
	});

	it('evicts from the tenant holding the most records, never from one under its share', async () => {
		const metrics = createMetrics();
		const dlq = createDeadLetter(client, { max: 10, metrics });
		const failedAt = await redisNowMs(client);
		for (let n = 0; n < 5; n++) await dlq.add(rec({ topic: '@t/victim/orders', data: { n }, failedAt }));
		for (let n = 0; n < 30; n++) await dlq.add(rec({ topic: '@t/noisy/orders', data: { n }, failedAt }));

		expect((await dlq.list({ topic: '@t/victim/orders' })).map((r) => r.data.n)).toEqual([4, 3, 2, 1, 0]);
		expect((await dlq.list({ topic: '@t/noisy/orders' })).map((r) => r.data.n)).toEqual([29, 28, 27, 26, 25]);
		expect(metrics.serialize()).toContain('dead_letter_evicted_total 25');
		// Every structure agrees after the script's evictions.
		expect(await client.redis.hlen(client.key('dlq:recs:{dlq}'))).toBe(10);
		expect(await client.redis.zcard(client.key('dlq:order:{dlq}'))).toBe(10);
		expect(await client.redis.hlen(client.key('dlq:tenant:{dlq}'))).toBe(10);
		expect(await client.redis.zcard(client.key('dlq:tenant-order:{dlq}'))).toBe(10);
		expect(await client.redis.zrange(client.key('dlq:tenant-size:{dlq}'), 0, -1, 'WITHSCORES')).toEqual(['noisy', '5', 'victim', '5']);
	});

	it('keeps the tenant accounting in step with remove, purgeUser and clear', async () => {
		const dlq = createDeadLetter(client, { max: 4, forgetUserId: byAuthor });
		const failedAt = await redisNowMs(client);
		const first = await dlq.add(rec({ topic: '@t/a/orders', data: { author: 'u1' }, failedAt }));
		await dlq.add(rec({ topic: '@t/a/orders', data: { author: 'u2' }, failedAt }));
		await dlq.add(rec({ topic: '@t/b/orders', data: { author: 'u2' }, failedAt }));
		expect(await dlq.remove(first)).toBe(true);
		expect(await dlq.purgeUser('b', 'u2')).toBe(1);
		expect(await client.redis.zrange(client.key('dlq:tenant-size:{dlq}'), 0, -1, 'WITHSCORES')).toEqual(['a', '1']);
		expect(await client.redis.zcard(client.key('dlq:tenant-order:{dlq}'))).toBe(1);
		for (let n = 0; n < 4; n++) await dlq.add(rec({ topic: '@t/b/orders', data: { n }, failedAt }));
		expect(await dlq.count({ topic: '@t/a/orders' })).toBe(1);
		await dlq.clear();
		for (const key of ['seq', 'recs', 'order', 'tenant', 'tenant-order', 'tenant-size', 'tenant-rank']) {
			expect(await client.redis.exists(client.key(`dlq:${key}:{dlq}`))).toBe(0);
		}
	});

	it('breaks a tie between equally large scopes on the oldest record, whatever the tenant names', async () => {
		for (const order of [['a', 'b', 'z'], ['z', 'b', 'a']]) {
			const dlq = createDeadLetter(client, { max: 2 });
			await dlq.clear();
			const failedAt = await redisNowMs(client);
			const ids = [];
			for (const tenant of order) ids.push(await dlq.add(rec({ topic: `@t/${tenant}/x`, failedAt })));
			// The capture just made survives; the oldest record's tenant pays.
			expect(await dlq.get(ids[2])).not.toBeNull();
			expect((await dlq.list()).map((r) => r.topic).sort()).toEqual(order.slice(1).map((t) => `@t/${t}/x`).sort());
			expect(await client.redis.zcard(client.key('dlq:tenant-rank:{dlq}'))).toBe(2);
		}
	});

	it('gives records stored before tenant accounting the scope of their stored topic', async () => {
		const now = await redisNowMs(client);
		// Records an earlier version wrote: hash and order set, no tenant entries.
		const topics = ['@t/victim/orders', '@t/victim/orders', '@t/victim/orders', 'orders', 'orders', '@t/x'];
		for (const [index, topic] of topics.entries()) {
			const id = String(index + 1);
			await client.redis.hset(client.key('dlq:recs:{dlq}'), id, JSON.stringify({ ...rec({ topic, data: { n: id } }), failedAt: now - 1000 + index }));
			await client.redis.zadd(client.key('dlq:order:{dlq}'), now - 1000 + index, id);
		}
		await client.redis.set(client.key('dlq:seq:{dlq}'), '6');
		const dlq = createDeadLetter(client, { max: 6 });
		for (let n = 0; n < 3; n++) await dlq.add(rec({ topic: '@t/fresh/orders', data: { n }, failedAt: now }));
		// victim is largest, then ties with ~ and fresh at two and holds the
		// oldest record; then fresh is largest.
		expect((await dlq.list({ limit: 10 })).map((r) => r.id).sort()).toEqual(['3', '4', '5', '6', '8', '9']);
		expect(await client.redis.zrange(client.key('dlq:tenant-size:{dlq}'), 0, -1, 'WITHSCORES')).toEqual(['', '1', 'victim', '1', 'fresh', '2', '~', '2']);
		expect(await client.redis.hlen(client.key('dlq:tenant:{dlq}'))).toBe(6);
		expect(await client.redis.zcard(client.key('dlq:tenant-rank:{dlq}'))).toBe(4);
	});

	it('repairs and trims a large legacy queue in bounded writes and respects removals between scan and apply', async () => {
		const key = name => client.key(`dlq:${name}:{dlq}`);
		const now = await redisNowMs(client);
		const seeded = client.redis.pipeline();
		const live = [];
		// 130 expired, 220 live. A lower cap then forces a second maintenance round.
		for (let n = 1; n <= 350; n++) {
			const id = String(n);
			const scope = n % 3 === 0 ? 'b' : 'a';
			const failedAt = n <= 130 ? now - 240_000 : now;
			seeded.hset(key('recs'), id, JSON.stringify(rec({ topic: `@t/${scope}/orders`, failedAt })));
			seeded.zadd(key('order'), failedAt, id);
			seeded.hset(key('bytes'), id, '3');
			if (n > 130) live.push({ n, scope });
		}
		seeded.hset(key('bytes'), '888', '7');
		seeded.set(key('seq'), '350');
		expect((await seeded.exec()).every(([error]) => error === null)).toBe(true);
		const store = createDeadLetter(client, { max: 6, ttlMs: 120_000 });
		const repairs = [], maintenance = [];
		let removed;
		const redis = {
			hscan: (...args) => client.redis.hscan(...args),
			zscan: async (...args) => {
				const page = await client.redis.zscan(...args);
				if (!removed) {
					removed = page[1][0];
					expect(await store.remove(removed)).toBe(true);
				}
				return page;
			},
			defineCommand(name, { lua }) {
				this[name] = async (count, ...args) => {
					const result = await client.redis.eval(lua, count, ...args);
					if (lua.startsWith('-- DLQ_REPAIR') && args[count + 1] === 'order') {
						repairs.push(args.length - count - 3);
						if (repairs.length === 1) throw new Error('lost repair response');
					}
					if (lua.startsWith('-- DLQ_ADD') && Number(result[2]) === -3) maintenance.push(Number(result[1]));
					return result;
				};
			}
		};
		const capture = createDeadLetter({ ...client, redis }, { max: 6, ttlMs: 120_000 });
		const incoming = rec({ key: 'operation1', topic: '@t/b/orders' });
		await expect(capture.add(incoming)).rejects.toThrow('lost repair response');
		expect(await client.redis.get(key('seq'))).toBe('350');
		expect(await client.redis.exists(key('repair'))).toBe(1);
		expect(await capture.add(incoming)).toBe('351');
		expect(await capture.add(incoming)).toBe('351');
		expect(repairs.length).toBeGreaterThan(1);
		expect(Math.max(...repairs)).toBeLessThanOrEqual(100);
		expect(maintenance).toContain(0);
		expect(maintenance.length).toBeGreaterThanOrEqual(3);
		expect(Math.max(...maintenance)).toBeLessThanOrEqual(100);
		expect(await client.redis.hget(key('bytes'), '888')).toBeNull();
		expect(await client.redis.exists(key('repair'))).toBe(0);
		const retained = live.filter(row => row.n !== Number(removed)).concat({ n: 351, scope: 'b' });
		while (retained.length > 6) {
			const a = retained.filter(row => row.scope === 'a').length;
			const b = retained.length - a;
			const scope = a === b ? retained[0].scope : (a > b ? 'a' : 'b');
			retained.splice(retained.findIndex(row => row.scope === scope), 1);
		}
		const stored = (await store.list()).map(row => Number(row.id)).sort((a, b) => a - b);
		expect(stored).toEqual(retained.map(row => row.n));
		expect(await client.redis.zcard(key('tenant-order'))).toBe(6);
		expect(await client.redis.hlen(key('bytes'))).toBe(6);
	});

	it.each([30_000, null])('expires rebuilt tenant indexes when a new capture is already past its retention window (previous TTL: %s)', async (previousTtl) => {
		const now = await redisNowMs(client);
		const ttlMs = 120_000;
		const key = (name) => client.key(`dlq:${name}:{dlq}`);
		const retained = rec({ topic: '@t/a/orders', failedAt: now });
		await client.redis.hset(key('recs'), '1', JSON.stringify(retained));
		await client.redis.zadd(key('order'), now, '1');
		await client.redis.set(key('seq'), '1');
		if (previousTtl !== null) {
			for (const name of ['recs', 'seq', 'order']) await client.redis.pexpire(key(name), previousTtl);
		}
		const dlq = createDeadLetter(client, { ttlMs });
		await expect(dlq.add(rec({ failedAt: now - ttlMs - 1 }))).resolves.toBeNull();
		expect((await dlq.list()).map(row => row.id)).toEqual(['1']);
		expect(await client.redis.hget(key('tenant'), '1')).toBe('a');
		for (const name of ['tenant', 'tenant-order', 'tenant-size', 'tenant-rank']) {
			const remaining = await client.redis.pttl(key(name));
			const expected = previousTtl ?? ttlMs;
			expect(remaining).toBeGreaterThan(expected - 5000);
			expect(remaining).toBeLessThanOrEqual(expected);
		}
	});

	it('hides records past ttlMs from reads before any later add evicts them', async () => {
		const writer = createDeadLetter(client, { ttlMs: 600_000 });
		const dlq = createDeadLetter(client, { ttlMs: 60_000 });
		const now = await redisNowMs(client);
		const id = await writer.add(rec({ topic: 'old', failedAt: now - 120_000 }));
		const fresh = await writer.add(rec({ topic: 'fresh', failedAt: now }));
		// Both records remain stored. Only the reader's cutoff hides the old one.
		expect(await writer.count()).toBe(2);
		expect(await dlq.get(id)).toBeNull();
		expect(await dlq.get(fresh)).not.toBeNull();
		expect(await dlq.count()).toBe(1);
		expect((await dlq.list()).map(r => r.id)).toEqual([fresh]);
		expect((await dlq.summary()).byTopic).toEqual({ fresh: 1 });
	});

	it('persists and returns validated traceContext via get(), list() and page(), with null for legacy records', async () => {
		const valid = { traceparent: '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01', tracestate: 'vendor=1' };
		const other = { traceparent: '00-11111111111111111111111111111111-2222222222222222-01' };
		const dlq = createDeadLetter(client);
		try {
			const now = await redisNowMs(client);
			const id1 = await dlq.add(rec({ key: 'k1', failedAt: now - 20, traceContext: valid }));
			expect(await dlq.add(rec({ key: 'k1', failedAt: now - 10, traceContext: other }))).toBe(id1);
			const id2 = await dlq.add(rec({ failedAt: now - 5, traceContext: other }));
			const id3 = await dlq.add(rec({ failedAt: now }));
			await client.redis.hset(client.key('dlq:recs:{dlq}'), '99', JSON.stringify({ ...rec({ event: 'legacy' }), failedAt: now - 100 }));
			await client.redis.zadd(client.key('dlq:order:{dlq}'), now - 100, '99');
			await dlq.ready();

			expect((await dlq.get(id1)).traceContext).toEqual(valid);
			expect((await dlq.get(id2)).traceContext).toEqual(other);
			expect((await dlq.get(id3)).traceContext).toBeNull();
			expect((await dlq.get('99')).traceContext).toBeNull();

			const listed = new Map((await dlq.list({ limit: 10 })).map(r => [r.id, r.traceContext]));
			expect(listed.get(id1)).toEqual(valid);
			expect(listed.get(id2)).toEqual(other);
			expect(listed.get(id3)).toBeNull();
			expect(listed.get('99')).toBeNull();

			const paged = new Map();
			for (let after = null; ;) {
				const page = await dlq.page({ limit: 10, after });
				for (const r of page.records) paged.set(r.id, r.traceContext);
				if (!page.next) break;
				after = page.next;
			}
			expect(paged.get(id1)).toEqual(valid);
			expect(paged.get(id2)).toEqual(other);
			expect(paged.get(id3)).toBeNull();
			expect(paged.get('99')).toBeNull();
		} finally {
			dlq.destroy();
		}
	});
});
