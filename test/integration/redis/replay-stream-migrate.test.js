/**
 * Integration tests for the sorted-set -> stream replay migration and the
 * stream backend's per-entry topic-field trim, against a real Redis 7 server.
 *
 * What only a real server can verify here:
 *
 * - The cross-encoding round-trip: a sorted-set member (a JSON object string)
 *   re-emitted as a stream entry (discrete field/value pairs) reads back through
 *   the real XRANGE / JSON path identically.
 * - Real `MAXLEN ~` listpack-approximate trim when the source is larger than the
 *   target cap (the mock trims to an exact count).
 * - Cluster-aware SCAN discovery across master nodes (the mirror tier).
 * - The measurement gate for the topic-field trim: real `MEMORY USAGE`
 *   before/after on a topic/event/data stream vs an event/data stream. The
 *   in-memory mock cannot measure listpack bytes.
 *
 * The mock suites (test/redis/replay-stream-migrate.test.js +
 * test/redis/replay-stream.test.js) stay the exhaustive behavior surface; this
 * file pins what only a real server can verify.
 */
import { describe, it, expect, beforeAll, beforeEach, afterAll } from 'vitest';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { createReplay, migrateReplayToStream } from '../../../src/redis/replay.js';
import { mockPlatform } from '../../helpers/mock-platform.js';

// Runs on standalone and Redis Cluster: every replay key carries a {topic}
// hash-tag, and the discovery SCAN enumerates masters, so nothing CROSSSLOTs.
const describeIntegration = describe;

describeIntegration('replay migration (sorted-set -> stream, integration)', () => {
	let client;
	let platform;

	beforeAll(() => {
		client = createBackendClient({ keyPrefix: 'inttest-replay-migrate:' });
	});

	beforeEach(async () => {
		await resetBackendKeys(client);
		platform = mockPlatform();
	});

	afterAll(async () => {
		await client.quit();
	});

	async function seedSortedSet(topic, count, size = 1000) {
		const ss = createReplay(client, { size });
		for (let i = 1; i <= count; i++) {
			await ss.publish(platform, topic, 'created', { id: i, body: `m${i}` });
		}
		return ss;
	}

	it('pages prefixed replay migration and owner erasure across trimmed caller-numbered history', async () => {
		const scoped = createBackendClient({ keyPrefix: 'bounded[*]:', options: { keyPrefix: 'replay-driver?:' } });
		const topic = '@t/acme/large', tag = '{' + topic + '}';
		const source = scoped.key('replay:buf:' + tag), target = scoped.key('replay:streambuf:' + tag);
		const floor = scoped.key('replay:vacant:' + tag), sequence = scoped.key('replay:seq:' + tag);
		const keys = [source, target, floor, sequence];
		try {
			const members = [];
			for (let seq = 1; seq <= 720; seq++) members.push(seq, JSON.stringify({ seq, event: 'change', data: { user: seq % 2 ? 'keep' : 'erase' } }));
			await scoped.redis.zadd(source, ...members);
			await scoped.redis.set(sequence, '720');
			await scoped.redis.set(floor, 'f:0');
			const result = await migrateReplayToStream(scoped, { size: 530 });
			expect(result).toEqual({ migrated: [{ topic, entries: 720, highWaterSeq: 720 }], skipped: [] });
			expect(await scoped.redis.get(floor)).toBe('f:190');
			expect(await scoped.redis.xlen(target)).toBe(530);
			for (const [storage, expected] of [['stream', 265], ['sortedset', 360]]) {
				const options = { forgetUserId: entry => entry.data.user };
				if (storage === 'stream') options.storage = 'stream';
				const replay = createReplay(scoped, options);
				expect(await replay.purgeUser('acme', 'erase')).toBe(expected);
				expect(await replay.purgeUser('acme', 'erase')).toBe(0);
			}
			expect(await scoped.redis.get(floor)).toBe('f:720');
			expect(await scoped.redis.zcard(source)).toBe(360);
			expect(await scoped.redis.xlen(target)).toBe(265);
			await createReplay(scoped).clear();
			expect(await scoped.redis.exists(source, target, floor, sequence)).toBe(0);
		} finally {
			await scoped.redis.del(...keys);
			await scoped.quit();
		}
	});

	describe('cross-encoding round-trip', () => {
		it('a migrated stream returns the identical since() result as the sorted set', async () => {
			const ss = await seedSortedSet('chat', 5);
			const before = await ss.since('chat', 0);

			const result = await migrateReplayToStream(client, { topics: ['chat'], size: 1000 });
			expect(result.migrated).toEqual([{ topic: 'chat', entries: 5, highWaterSeq: 5 }]);

			const st = createReplay(client, { storage: 'stream', size: 1000 });
			const after = await st.since('chat', 0);
			expect(after).toEqual(before);
		});

		it('preserves the shared seq + epoch so the stream backend resumes', async () => {
			await seedSortedSet('chat', 4);
			const epoch = await createReplay(client).currentEpoch('chat');
			expect(epoch).toBeGreaterThan(0);
			await migrateReplayToStream(client, { topics: ['chat'] });
			const st = createReplay(client, { storage: 'stream' });
			expect(await st.seq('chat')).toBe(4);
			expect(await st.currentEpoch('chat')).toBe(epoch);
		});

		it('expires the migrated stream with its sequence without writing during a dry run', async () => {
			const sorted = createReplay(client, { ttlSeconds: 60 });
			for (let i = 1; i <= 3; i++) await sorted.publish(platform, 'chat', 'created', { id: i });
			const sequence = client.key('replay:seq:{chat}'), target = client.key('replay:streambuf:{chat}');
			const remaining = await client.redis.pttl(sequence);
			expect(remaining).toBeGreaterThan(0);
			await migrateReplayToStream(client, { topics: ['chat'], dryRun: true });
			expect(await client.redis.exists(target)).toBe(0);
			expect(await migrateReplayToStream(client, { topics: ['chat'] })).toEqual({
				migrated: [{ topic: 'chat', entries: 3, highWaterSeq: 3 }], skipped: []
			});
			const migratedTtl = await client.redis.pttl(target);
			expect(migratedTtl).toBeGreaterThan(0);
			expect(migratedTtl).toBeLessThanOrEqual(remaining);
		});

		it('leaves no permanent stream when the topic expires during the copy', async () => {
			const sorted = createReplay(client, { ttlSeconds: 60 });
			for (let i = 1; i <= 300; i++) await sorted.publish(platform, 'chat', 'created', { id: i });
			const target = client.key('replay:streambuf:{chat}');
			const zrange = client.redis.zrange.bind(client.redis);
			let pages = 0;
			client.redis.zrange = async (...args) => {
				if (++pages === 2) await client.redis.del(client.key('replay:seq:{chat}'), client.key('replay:buf:{chat}'));
				return zrange(...args);
			};
			try {
				const { migrated, skipped } = await migrateReplayToStream(client, { topics: ['chat'] });
				expect(migrated).toEqual([]);
				expect(skipped).toMatchObject([{ topic: 'chat', reason: 'error' }]);
			} finally { delete client.redis.zrange; }
			expect(await client.redis.xlen(target)).toBe(256);
			expect(await client.redis.pttl(target)).toBeGreaterThan(0);
		});

		it('round-trips a null payload', async () => {
			const ss = createReplay(client, { size: 50 });
			await ss.publish(platform, 'chat', 'ping', null);
			await migrateReplayToStream(client, { topics: ['chat'] });
			const st = createReplay(client, { storage: 'stream' });
			expect(await st.since('chat', 0)).toEqual([
				{ seq: 1, topic: 'chat', event: 'ping', data: null }
			]);
		});
	});

	describe('real MAXLEN ~ trim when source exceeds the target cap', () => {
		it('keeps roughly the newest `size` entries (>= size, < total) with the latest seq present', async () => {
			const total = 250;
			await seedSortedSet('chat', total, total); // sorted set keeps all 250

			const result = await migrateReplayToStream(client, { topics: ['chat'], size: 5 });
			expect(result.entries).toBeUndefined(); // result is { migrated, skipped }
			expect(result.migrated[0].entries).toBe(total); // all were written...

			const st = createReplay(client, { storage: 'stream', size: 5 });
			const all = await st.since('chat', 0);
			// ...but MAXLEN ~ trimmed the stream to roughly the newest few.
			expect(all.length).toBeGreaterThanOrEqual(5);
			expect(all.length).toBeLessThan(total);
			expect(all[all.length - 1].seq).toBe(total);
		});
	});

	describe('cluster-aware SCAN discovery', () => {
		it('discovers and migrates every sorted-set topic when topics is omitted', async () => {
			await seedSortedSet('chat', 2);
			await seedSortedSet('todos', 3);

			const result = await migrateReplayToStream(client);
			const byTopic = Object.fromEntries(result.migrated.map((m) => [m.topic, m.entries]));
			expect(byTopic).toEqual({ chat: 2, todos: 3 });

			// Re-running discovers the same sources but skips them (targets exist),
			// and never re-finds the streambuf keys it just wrote.
			const again = await migrateReplayToStream(client);
			expect(again.migrated).toEqual([]);
			expect(again.skipped.map((s) => s.reason).sort()).toEqual(['target-exists', 'target-exists']);
		});
	});

	describe('topic-field trim: MEMORY USAGE before/after', () => {
		// Each pair shares one Cluster slot. Bound setup round trips and check
		// every XADD before comparing the allocation of the two complete streams.
		async function seedPair(oldKey, newKey, topic, event, count, payload) {
			for (let start = 1; start <= count; start += 32) {
				const pipe = client.redis.pipeline();
				const end = Math.min(start + 32, count + 1);
				for (let i = start; i < end; i++) {
					const data = JSON.stringify(payload(i));
					pipe.xadd(oldKey, `${i}-0`, 'topic', topic, 'event', event, 'data', data);
					pipe.xadd(newKey, `${i}-0`, 'event', event, 'data', data);
				}
				const replies = await pipe.exec();
				expect(replies).toHaveLength(2 * (end - start));
				for (const [err] of replies) if (err) throw err;
			}
		}

		async function memUsage(key) {
			const v = await client.redis.call('MEMORY', 'USAGE', key);
			return v == null ? null : Number(v);
		}

		it('the event/data format is never larger than topic/event/data (small events)', async () => {
			const N = 200;
			const oldKey = client.key('memcmp:old:{cursors}');
			const newKey = client.key('memcmp:new:{cursors}');
			await seedPair(oldKey, newKey, 'cursors', 'move', N, i => ({ x: i, y: i }));
			const oldMem = await memUsage(oldKey);
			const newMem = await memUsage(newKey);
			if (oldMem == null || newMem == null) return; // MEMORY USAGE unavailable
			expect(newMem).toBeLessThanOrEqual(oldMem);
			const pct = (100 * (oldMem - newMem) / oldMem).toFixed(1);
			// Surface the measured delta so a CI run can fill the CHANGELOG number.
			console.log(`topic-field trim,small-event (N=${N}): old=${oldMem}B new=${newMem}B saved=${pct}%`);
		});

		it('the saving is negligible for large payloads (the topic string is a small fraction)', async () => {
			const N = 100;
			const big = 'x'.repeat(2000);
			const oldKey = client.key('memcmp:old:{big}');
			const newKey = client.key('memcmp:new:{big}');
			await seedPair(oldKey, newKey, 'big', 'm', N, i => ({ i, blob: big }));
			const oldMem = await memUsage(oldKey);
			const newMem = await memUsage(newKey);
			if (oldMem == null || newMem == null) return;
			expect(newMem).toBeLessThanOrEqual(oldMem);
			const pct = (100 * (oldMem - newMem) / oldMem).toFixed(1);
			console.log(`topic-field trim,large-payload (N=${N}, 2KB): old=${oldMem}B new=${newMem}B saved=${pct}%`);
		});
	});
});
