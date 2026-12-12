import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { ReplyError } from 'ioredis';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { createDeadLetter } from '../../../src/redis/dead-letter.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { capture, redisPageCases } from '../../helpers/redis-dead-letter-page.js';

describe('real Redis dead-letter paging', () => {
	let a, b;
	beforeAll(() => {
		a = createBackendClient({ keyPrefix: 'inttest-dlq-page:' });
		b = createBackendClient({ keyPrefix: 'inttest-dlq-page:' });
	});
	beforeEach(async () => { await resetBackendKeys(a); });
	afterAll(async () => { await resetBackendKeys(a); await a.quit(); await b.quit(); });
	redisPageCases(() => [a, b]);

	it('rejects page() with the Redis error itself, which counts against the breaker', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 1 });
		const store = createDeadLetter(a, { breaker });
		try {
			await store.add(capture('t', 10, 'one'));
			for (const options of [{ limit: 0 }, { maxBytes: 0 }, { after: 'bad' }]) {
				await expect(store.page(options)).rejects.toMatchObject({ name: 'TypeError', code: 'INVALID_REQUEST' });
			}
			expect(breaker.failures).toBe(0);
			// The index holds the record; reading its payload meets a string.
			const recs = a.key('dlq:recs:{dlq}');
			await a.redis.del(recs);
			await a.redis.set(recs, 'not a hash');
			const error = await store.page().then(() => null, failure => failure);
			expect(error).toBeInstanceOf(ReplyError);
			expect(error.message).toMatch(/WRONGTYPE/);
			expect(error.code).not.toBe('INVALID_REQUEST');
			expect(error.cause).toBeUndefined();
			expect(breaker.state).toBe('broken');
		} finally {
			breaker.destroy();
		}
	});

	it('expires the cursor generation with an idle queue and rejects its cursor after sequence reuse', async () => {
		// Leave room for the first page read on a busy cluster, then inspect
		// all same-slot deadlines together before waiting for idle expiry.
		const ttlMs = 2000;
		const store = createDeadLetter(a, { ttlMs });
		const id = await store.add(capture('t', 0, 'old'));
		const first = await store.page({ limit: 1 });
		expect(typeof first.next).toBe('string');
		const names = ['seq', 'page', 'topic-page', 'page-member', 'page-generation', 'page-seq'];
		const keys = names.map(name => a.key('dlq:' + name + ':{dlq}'));
		const deadlines = await Promise.all(keys.map(key => a.redis.pttl(key)));
		for (const remaining of deadlines) {
			expect(remaining).toBeGreaterThan(0);
			expect(remaining).toBeLessThanOrEqual(ttlMs);
		}
		await expect.poll(() => a.redis.exists(...keys), { timeout: ttlMs + 3000, interval: 100 }).toBe(0);
		expect(await store.add(capture('t', 0, 'new'))).toBe(id);
		await expect(store.page({ after: first.next })).rejects.toMatchObject({ code: 'INVALID_REQUEST' });
	});

	it('performs one topic seek and reads only budgeted data amid hundreds of tied unrelated rows', async () => {
		const store = createDeadLetter(a);
		for (let start = 0; start < 400; start += 20) {
			await Promise.all(Array.from({ length: 20 }, (_, i) => store.add(capture('busy', 20, i + start))));
		}
		await store.add(capture('rare', 20, 'oversize'));
		const id = await store.add(capture('rare', 20, 1));
		const stats = async () => {
			const nodes = typeof a.redis.nodes === 'function' ? a.redis.nodes('master') : [a.redis];
			const result = { hget: 0, zlexcount: 0, zrevrangebylex: 0, hvals: 0 };
			for (const node of nodes) {
				const info = await node.info('commandstats');
				for (const command of Object.keys(result)) {
					result[command] += Number(info.match(new RegExp('cmdstat_' + command + ':calls=(\\d+)'))?.[1] ?? 0);
				}
			}
			return result;
		};
		const before = await stats();
		expect(await store.count({ topic: 'rare' })).toBe(2);
		expect((await store.page({ topic: 'rare', maxBytes: 1 })).records.map(row => row.id)).toEqual([id]);
		const after = await stats();
		expect(after.hget - before.hget).toBe(3);
		expect(after.zlexcount - before.zlexcount).toBe(1);
		expect(after.zrevrangebylex - before.zrevrangebylex).toBe(1);
		expect(after.hvals).toBe(before.hvals);
	});
});
