/**
 * `durability: 'replicated'` against a real server: each publish runs its
 * script and a WAIT in one pipeline on the store's own connection, and an
 * idempotent publish that answers from its dedup cache is confirmed the same
 * way. The standalone tier has no replica, so every confirmation fails while
 * every write lands; the cluster-mirror tier runs one replica per master, so
 * every confirmation succeeds.
 */
import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { createBackendClient, resetBackendKeys, isClusterBackend } from '../helpers/backend.js';
import { createReplay, ReplicationTimeoutError } from '../../../src/redis/replay.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import Redis from 'ioredis';

const OPTIONS = { durability: 'replicated', minReplicas: 1, replicationTimeoutMs: 100 };

/** INCRBY calls on every master, scripts included. */
async function incrbyCalls(client) {
	const nodes = isClusterBackend() ? client.redis.nodes('master') : [client.redis];
	let calls = 0;
	for (const node of nodes) calls += Number((await node.info('commandstats')).match(/cmdstat_incrby:calls=(\d+)/)?.[1] ?? 0);
	return calls;
}

if (!isClusterBackend()) it('replaces a writer connection after its WAIT deadline', async () => {
	const base = createBackendClient({ keyPrefix: 'inttest-wait-deadline:' });
	const owned = [];
	const client = {
		...base,
		duplicate(options) {
			// Use a raw connection so a preemptive socket timeout cannot end WAIT.
			const conn = new Redis({ ...base.redis.options, ...options, enableOfflineQueue: true, socketTimeout: undefined });
			owned.push(conn);
			return conn;
		}
	};
	const replay = createReplay(client, { ...OPTIONS, replicationTimeoutMs: 0, ttlSeconds: 30 });
	const platform = mockPlatform();
	const publish = n => replay.publish(platform, 'board', 'event', { n });
	try {
		await resetBackendKeys(base);
		// Establish the topic separately so the first replicated pipeline
		// contains an append, without a generation-creation probe beforehand.
		await createReplay(base, { ttlSeconds: 30 }).publish(mockPlatform(), 'board', 'event', { warm: true });
		let firstError;
		const first = publish(1).then(result => { firstError = result.error; return result; });
		await expect.poll(() => {
			if (firstError) throw firstError;
			return replay.seq('board');
		}, { timeout: 3000 }).toBe(2);
		const second = publish(2);
		expect(await first).toMatchObject({ outcome: 'indeterminate', persisted: true, broadcasted: false, error: { message: 'Command timed out' } });
		await expect.poll(() => replay.seq('board'), { timeout: 3000 }).toBe(3);
		expect(owned).toHaveLength(2);
		await expect.poll(() => owned[0].status).toBe('end');
		expect(await second).toMatchObject({ outcome: 'indeterminate', persisted: true, broadcasted: false, error: { message: 'Command timed out' } });
		expect((await replay.since('board', 1)).map(event => event.data)).toEqual([{ n: 1 }, { n: 2 }]);
		// Neither went out live, so the pages are told to load again.
		expect(new Set(platform.published.map(({ event }) => event))).toEqual(new Set(['__realtime.gap']));
	} finally {
		for (const conn of owned) conn.disconnect();
		await resetBackendKeys(base).catch(() => {});
		await base.quit();
	}
}, 20000);

describe.each([
	['sorted-set', {}],
	['stream', { storage: 'stream' }]
])('replicated replay publish (%s)', (name, storage) => {
	let client;
	let platform;

	beforeEach(async () => {
		client = createBackendClient({ keyPrefix: 'inttest-replicated:' });
		await resetBackendKeys(client);
		platform = mockPlatform();
	});

	afterEach(async () => {
		await resetBackendKeys(client).catch(() => {});
		await client.quit();
	});

	it('stores every write and confirms it only when a replica acknowledged it', async () => {
		const replay = createReplay(client, { ...storage, ...OPTIONS });
		const topic = name + '-room';
		const outcomes = await Promise.all([1, 2, 3].map((n) =>
			replay.publish(platform, topic, 'created', { n })
		));
		if (isClusterBackend()) {
			expect(outcomes.map(result => result.outcome)).toEqual(['committed', 'committed', 'committed']);
			expect(platform.published).toHaveLength(3);
		} else {
			for (const result of outcomes) {
				expect(result).toMatchObject({ outcome: 'indeterminate', persisted: true, broadcasted: false, error: expect.any(ReplicationTimeoutError) });
				expect(result.error.ack).toBe(0);
			}
			expect(platform.published).toHaveLength(0);
		}
		expect(await replay.seq(topic)).toBe(3);
		expect((await replay.since(topic, 0)).map((e) => e.data.n).sort()).toEqual([1, 2, 3]);
	});

	if (name === 'stream') {
		it('confirms an idempotent retry the dedup cache answers, without a second entry', async () => {
			const replay = createReplay(client, { ...storage, ...OPTIONS, ttlSeconds: 600 });
			const ids = { producerId: 'producer-a', requestId: 'request-1' };
			const first = await replay.publishIdempotent(platform, 'orders', 'created', { n: 1 }, ids).then((r) => r, (err) => err);
			const retry = await replay.publishIdempotent(platform, 'orders', 'created', { n: 1 }, ids).then((r) => r, (err) => err);
			if (isClusterBackend()) {
				expect(first).toEqual({ seq: 1, isDuplicate: false });
				expect(retry).toEqual({ seq: 1, isDuplicate: true });
			} else {
				// The retry writes the topic's seq counter back unchanged so the
				// WAIT behind it covers the stored entry: with no replica it is
				// refused again instead of reported as published.
				expect(first).toBeInstanceOf(ReplicationTimeoutError);
				expect(retry).toBeInstanceOf(ReplicationTimeoutError);
			}
			expect(await replay.seq('orders')).toBe(1);
			expect(await replay.since('orders', 0)).toHaveLength(1);

			// Only a store that confirms writes the counter back on a retry.
			const plain = createReplay(client, { ...storage, ttlSeconds: 600 });
			const plainIds = { producerId: 'producer-b', requestId: 'request-2' };
			await plain.publishIdempotent(platform, 'orders', 'created', { n: 2 }, plainIds);
			let calls = await incrbyCalls(client);
			await plain.publishIdempotent(platform, 'orders', 'created', { n: 2 }, plainIds);
			expect(await incrbyCalls(client) - calls).toBe(0);
			calls = await incrbyCalls(client);
			await replay.publishIdempotent(platform, 'orders', 'created', { n: 1 }, ids).catch(() => {});
			expect(await incrbyCalls(client) - calls).toBe(1);
			expect(await replay.seq('orders')).toBe(2);

			const seqKey = client.key('replay:seq:{orders}');
			const ttl = await client.redis.ttl(seqKey);
			expect(ttl).toBeGreaterThan(86_400);
			expect(ttl).toBeLessThanOrEqual(600 + 86_400);
		});
	}
});
