import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { redisNowMs } from '../helpers/backend-clock.js';
import { createDeadLetter } from '../../../src/redis/dead-letter.js';
import { createMetrics } from '../../../src/prometheus/index.js';

function gauge(m, suffix) {
	const prefix = `svelte_realtime_background_${suffix}{kind="dlq"} `;
	const line = m.serialize().split('\n').find(line => line.startsWith(prefix));
	return line ? Number(line.slice(prefix.length)) : 0;
}
async function until(predicate) {
	const deadline = Date.now() + 8000;
	while (!(await predicate())) {
		if (Date.now() >= deadline) throw new Error('background queue gauge did not converge');
		await new Promise(resolve => setTimeout(resolve, 25));
	}
}

describe('Redis background queue metrics', () => {
	let client;
	const stores = [];
	beforeAll(() => { client = createBackendClient({ keyPrefix: 'inttest-background-metrics:' }); });
	afterEach(async () => {
		for (const store of stores.splice(0)) store.destroy();
		await resetBackendKeys(client);
	});
	afterAll(async () => { await client.quit(); });

	it('samples one shared DLQ depth and server-clock age and hands ownership over', async () => {
		const ma = createMetrics(), mb = createMetrics();
		const a = createDeadLetter(client, { metrics: ma, ttlMs: 60000 });
		const b = createDeadLetter(client, { metrics: mb, ttlMs: 60000 });
		stores.push(a, b);
		const failedAt = (await redisNowMs(client)) - 20000;
		await a.add({ webhookId: 'hook', topic: 'orders', event: 'created', data: { text: 'x'.repeat(256000) }, attempts: 3, error: 'delivery failed', failedAt });
		await until(() => gauge(ma, 'queued') + gauge(mb, 'queued') === 1);
		const [owner, oldMetrics, nextMetrics] = gauge(ma, 'queued') ? [a, ma, mb] : [b, mb, ma];
		// A correction between add and sample can move server time backwards.
		// Compare a fresh sample with the same clock that stamped the queue.
		await until(async () => {
			const age = (await redisNowMs(client) - failedAt) / 1000;
			return Math.abs(gauge(oldMetrics, 'oldest_age_seconds') - age) < 0.25;
		});
		expect(oldMetrics.serialize()).not.toContain('svelte_realtime_background_total{kind="dlq"');
		expect(oldMetrics.serialize()).not.toContain('svelte_realtime_background_inflight{kind="dlq"');
		owner.destroy();
		expect(gauge(oldMetrics, 'queued')).toBe(0);
		expect(gauge(oldMetrics, 'oldest_age_seconds')).toBe(0);
		await until(() => gauge(nextMetrics, 'queued') === 1);
		await b.clear();
		await until(() => gauge(nextMetrics, 'queued') === 0);
		expect(gauge(nextMetrics, 'oldest_age_seconds')).toBe(0);
	});

	it('clears a live process after its Redis lease is lost and preserves the successor lease on shutdown', async () => {
		const metrics = createMetrics();
		const store = createDeadLetter(client, { metrics, ttlMs: 60000 });
		stores.push(store);
		const failedAt = (await redisNowMs(client)) - 2000;
		await store.add({ webhookId: 'hook', topic: 'orders', event: 'created', data: 1, attempts: 1, error: 'failed', failedAt });
		await until(() => gauge(metrics, 'queued') === 1);
		const lease = client.key('dlq:metrics-owner:{dlq}');
		await client.redis.set(lease, 'successor', 'PX', 15000);
		await until(() => gauge(metrics, 'queued') === 0);
		expect(gauge(metrics, 'oldest_age_seconds')).toBe(0);
		store.destroy();
		expect(await client.redis.get(lease)).toBe('successor');
	});

	it('excludes expired records using the server clock without reading their payloads', async () => {
		const m = createMetrics();
		const dlq = createDeadLetter(client, { metrics: m, ttlMs: 3500 });
		stores.push(dlq);
		await dlq.add({ webhookId: 'hook', topic: 'orders', event: 'created', data: 1, attempts: 1, error: 'delivery failed' });
		await until(() => gauge(m, 'queued') === 1);
		await until(() => gauge(m, 'queued') === 0);
		expect(gauge(m, 'oldest_age_seconds')).toBe(0);
		expect(await dlq.count()).toBe(0);
	});
});
