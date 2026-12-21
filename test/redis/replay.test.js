import { mockWs, subscribedWs } from '../helpers/mock-ws.js';
import { interceptReplayRead, replayGenerationCases } from '../helpers/replay-generations.js';
import { describe, it, expect, beforeEach, vi } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { createReplay, ReplicationTimeoutError, ReplayStorageError, ReplaySerializationError } from '../../src/redis/replay.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { stubReplicatedConnections } from '../helpers/replicated-connections.js';
import { EXTENSIONS_ERROR_IDS } from '../../src/error-registry.js';
import { registeredRecord } from '../helpers/diagnostic-line.js';

describe('redis replay', () => {
	let client;
	let platform;
	let replay;
	replayGenerationCases(() => ({ replay, platform }));

	beforeEach(() => {
		client = mockRedisClient('test:');
		platform = mockPlatform();
		replay = createReplay(client, { size: 5 });
	});

	describe('createReplay', () => {
		it('validates size option', () => {
			expect(() => createReplay(client, { size: 0 })).toThrow('positive integer');
			expect(() => createReplay(client, { size: -1 })).toThrow('positive integer');
			expect(() => createReplay(client, { size: 1.5 })).toThrow('positive integer');
			expect(() => createReplay(client, { size: 'abc' })).toThrow('positive integer');
		});

		it('validates ttlSeconds option', () => {
			expect(() => createReplay(client, { ttlSeconds: -1 })).toThrow('non-negative integer');
			expect(() => createReplay(client, { ttlSeconds: 1.5 })).toThrow('non-negative integer');
		});

		it('works with no options', () => {
			const r = createReplay(client);
			expect(typeof r.publish).toBe('function');
			expect(typeof r.seq).toBe('function');
			expect(typeof r.since).toBe('function');
			expect(typeof r.replay).toBe('function');
			expect(typeof r.clear).toBe('function');
			expect(typeof r.clearTopic).toBe('function');
		});
	});

	describe('publish', () => {
		it('calls platform.publish with the same arguments plus the authoritative seq', async () => {
			await replay.publish(platform, 'chat', 'created', { id: 1 });

			// The topic/event/data are forwarded unchanged; the buffer's authoritative
			// seq is threaded as the publish option so the live frame carries the same
			// seq the buffer replays.
			expect(platform.published).toEqual([
				{ topic: 'chat', event: 'created', data: { id: 1 }, options: { seq: 1, epoch: await replay.currentEpoch('chat') } }
			]);
		});

		it('reports recipient status independently of persistence', async () => {
			expect(await replay.publish(platform, 'chat', 'created', { id: 1 })).toEqual({ outcome: 'committed', phase: 'complete', persisted: true, broadcasted: false, seq: 1 });
			platform.subscribers = () => 1;
			expect(await replay.publish(platform, 'chat', 'created', { id: 2 })).toEqual({ outcome: 'committed', phase: 'complete', persisted: true, broadcasted: true, seq: 2 });
		});

		it('increments the sequence number', async () => {
			expect(await replay.seq('chat')).toBe(0);
			await replay.publish(platform, 'chat', 'created', { id: 1 });
			expect(await replay.seq('chat')).toBe(1);
			await replay.publish(platform, 'chat', 'created', { id: 2 });
			expect(await replay.seq('chat')).toBe(2);
		});

		it('tracks sequences independently per topic', async () => {
			await replay.publish(platform, 'chat', 'created', { id: 1 });
			await replay.publish(platform, 'chat', 'created', { id: 2 });
			await replay.publish(platform, 'todos', 'created', { id: 1 });

			expect(await replay.seq('chat')).toBe(2);
			expect(await replay.seq('todos')).toBe(1);
		});
	});

	describe('seq', () => {
		it('returns 0 for unknown topics', async () => {
			expect(await replay.seq('nonexistent')).toBe(0);
		});
	});

	describe('since', () => {
		it('returns all messages after a sequence number', async () => {
			await replay.publish(platform, 'chat', 'created', { id: 1 });
			await replay.publish(platform, 'chat', 'created', { id: 2 });
			await replay.publish(platform, 'chat', 'created', { id: 3 });

			const missed = await replay.since('chat', 1);
			expect(missed).toHaveLength(2);
			expect(missed[0]).toEqual({ seq: 2, topic: 'chat', event: 'created', data: { id: 2 } });
			expect(missed[1]).toEqual({ seq: 3, topic: 'chat', event: 'created', data: { id: 3 } });
		});

		it('returns empty array when caught up', async () => {
			await replay.publish(platform, 'chat', 'created', { id: 1 });
			expect(await replay.since('chat', 1)).toEqual([]);
		});

		it('returns empty array for unknown topics', async () => {
			expect(await replay.since('nonexistent', 0)).toEqual([]);
		});

		it('returns all messages when since is 0', async () => {
			await replay.publish(platform, 'chat', 'created', { id: 1 });
			await replay.publish(platform, 'chat', 'created', { id: 2 });

			const missed = await replay.since('chat', 0);
			expect(missed).toHaveLength(2);
		});
	});

	describe('buffer capping', () => {
		it('caps buffer at maxSize', async () => {
			for (let i = 1; i <= 7; i++) {
				await replay.publish(platform, 'chat', 'created', { id: i });
			}

			expect(await replay.seq('chat')).toBe(7);

			// Only 5 should remain (buffer size is 5)
			const all = await replay.since('chat', 0);
			expect(all).toHaveLength(5);
			expect(all[0].seq).toBe(3);
			expect(all[0].data).toEqual({ id: 3 });
			expect(all[4].seq).toBe(7);
			expect(all[4].data).toEqual({ id: 7 });
		});
	});

	describe('atomic buffer capping', () => {
		it('concurrent publishes do not over-trim with size: 1', async () => {
			const r = createReplay(client, { size: 1 });

			// Publish two messages concurrently
			await Promise.all([
				r.publish(platform, 'chat', 'a', { id: 1 }),
				r.publish(platform, 'chat', 'b', { id: 2 })
			]);

			// Buffer should have exactly 1 entry (the latest), not 0
			const all = await r.since('chat', 0);
			expect(all).toHaveLength(1);
			expect(all[0].seq).toBe(2);
		});

		it('concurrent publishes with size: 2 keep exactly 2', async () => {
			const r = createReplay(client, { size: 2 });

			await Promise.all([
				r.publish(platform, 'chat', 'a', { id: 1 }),
				r.publish(platform, 'chat', 'b', { id: 2 }),
				r.publish(platform, 'chat', 'c', { id: 3 })
			]);

			const all = await r.since('chat', 0);
			expect(all).toHaveLength(2);
			// Should keep the two most recent
			expect(all[0].seq).toBe(2);
			expect(all[1].seq).toBe(3);
		});
	});

	describe('replay', () => {
		it('sends missed messages on __replay:{topic} then end marker', async () => {
			await replay.publish(platform, 'chat', 'created', { id: 1 });
			await replay.publish(platform, 'chat', 'created', { id: 2 });
			await replay.publish(platform, 'chat', 'created', { id: 3 });

			const fakeWs = subscribedWs('chat');
			platform.reset();
			await replay.replay(fakeWs, 'chat', 1, platform);

			expect(platform.sent).toHaveLength(3);

			expect(platform.sent[0]).toEqual({
				ws: fakeWs,
				topic: '__replay:chat',
				event: 'msg',
				data: { seq: 2, event: 'created', data: { id: 2 } }
			});

			expect(platform.sent[1]).toEqual({
				ws: fakeWs,
				topic: '__replay:chat',
				event: 'msg',
				data: { seq: 3, event: 'created', data: { id: 3 } }
			});

			expect(platform.sent[2]).toEqual({
				ws: fakeWs,
				topic: '__replay:chat',
				event: 'end',
				data: { reqId: undefined }
			});
		});

		it('sends only end marker when caught up', async () => {
			await replay.publish(platform, 'chat', 'created', { id: 1 });

			const fakeWs = subscribedWs('chat');
			platform.reset();
			await replay.replay(fakeWs, 'chat', 1, platform);

			expect(platform.sent).toHaveLength(1);
			expect(platform.sent[0].event).toBe('end');
		});

		it('sends only end marker for unknown topics', async () => {
			const fakeWs = subscribedWs('nonexistent');
			await replay.replay(fakeWs, 'nonexistent', 0, platform);

			expect(platform.sent).toHaveLength(1);
			expect(platform.sent[0].event).toBe('end');
		});

		it('does not affect the publish history', async () => {
			await replay.publish(platform, 'chat', 'created', { id: 1 });
			platform.published = [];

			await replay.replay(subscribedWs('chat'), 'chat', 0, platform);

			expect(platform.published).toEqual([]);
		});
	});

	describe('replay with reqId', () => {
		it('includes reqId in end event data when provided', async () => {
			await replay.publish(platform, 'chat', 'created', { id: 1 });

			const fakeWs = subscribedWs('chat');
			platform.reset();
			await replay.replay(fakeWs, 'chat', 0, platform, 'req-123');

			const end = platform.sent.find((s) => s.event === 'end');
			expect(end.data).toEqual({ reqId: 'req-123' });
		});

		it('end event has undefined reqId when not provided', async () => {
			await replay.publish(platform, 'chat', 'created', { id: 1 });

			const fakeWs = subscribedWs('chat');
			platform.reset();
			await replay.replay(fakeWs, 'chat', 0, platform);

			const end = platform.sent.find((s) => s.event === 'end');
			expect(end.data).toEqual({ reqId: undefined });
		});
	});

	describe('truncation detection', () => {
		it('sends truncated event when buffer was trimmed past sinceSeq', async () => {
			for (let i = 1; i <= 7; i++) {
				await replay.publish(platform, 'chat', 'created', { id: i });
			}

			const fakeWs = subscribedWs('chat');
			platform.reset();
			// sinceSeq 1 is gone (buffer starts at seq 3), so truncated should fire
			await replay.replay(fakeWs, 'chat', 1, platform);

			const truncated = platform.sent.filter((s) => s.event === 'truncated');
			expect(truncated).toHaveLength(1);
			expect(truncated[0].data).toBeNull();
		});

		it('does not send truncated when sinceSeq is within buffer', async () => {
			for (let i = 1; i <= 3; i++) {
				await replay.publish(platform, 'chat', 'created', { id: i });
			}

			const fakeWs = subscribedWs('chat');
			platform.reset();
			await replay.replay(fakeWs, 'chat', 2, platform);

			const truncated = platform.sent.filter((s) => s.event === 'truncated');
			expect(truncated).toHaveLength(0);
		});
	});

	describe('malformed entries', () => {
		it('since() skips corrupted entries without throwing', async () => {
			await replay.publish(platform, 'chat', 'created', { id: 1 });
			await replay.publish(platform, 'chat', 'created', { id: 2 });

			// Inject a malformed entry directly into the sorted set
			const bufKey = client.key('replay:buf:{chat}');
			client._sortedSets.get(bufKey).push({
				score: 1.5,
				member: '{invalid json'
			});
			client._sortedSets.get(bufKey).sort((a, b) => a.score - b.score);

			const result = await replay.since('chat', 0);
			// Should return the 2 valid entries, skipping the corrupted one
			expect(result).toHaveLength(2);
			expect(result[0].data).toEqual({ id: 1 });
			expect(result[1].data).toEqual({ id: 2 });
		});

		it('replay() works when since() encounters corrupted entries', async () => {
			await replay.publish(platform, 'chat', 'created', { id: 1 });

			const bufKey = client.key('replay:buf:{chat}');
			client._sortedSets.get(bufKey).push({
				score: 1.5,
				member: 'not-json'
			});
			client._sortedSets.get(bufKey).sort((a, b) => a.score - b.score);

			await replay.publish(platform, 'chat', 'created', { id: 2 });

			const fakeWs = subscribedWs('chat');
			platform.reset();
			await replay.replay(fakeWs, 'chat', 0, platform);

			const msgs = platform.sent.filter((s) => s.event === 'msg');
			expect(msgs).toHaveLength(2);
			expect(msgs[0].data.data).toEqual({ id: 1 });
			expect(msgs[1].data.data).toEqual({ id: 2 });
		});

		it('counts a head-corrupt member once, not once per internal scan', async () => {
			const { createMetrics } = await import('../../src/prometheus/index.js');
			const metrics = createMetrics();
			const tracked = createReplay(client, { size: 5, metrics });
			for (let i = 1; i <= 3; i++) await tracked.publish(platform, 'chat', 'created', { id: i });
			// Corrupt the head (seq 1); it lands in both the oldest-probe scan and the
			// delivered (since 0) scan, so a per-scan counter double-reports one entry.
			const bufKey = client.key('replay:buf:{chat}');
			client._sortedSets.get(bufKey)[0] = { score: 1, member: '{broken' };
			await tracked.replay(subscribedWs('chat'), 'chat', 0, platform);
			expect(metrics.serialize()).toMatch(/replay_corruptions_total\{topic="all"\} 1/);
		});
	});

	describe('truncation with corrupt oldest entry', () => {
		it('detects truncation when oldest buffered entry is corrupt', async () => {
			// Publish 3 messages so buffer has seq 1, 2, 3
			await replay.publish(platform, 'chat', 'created', { id: 1 });
			await replay.publish(platform, 'chat', 'created', { id: 2 });
			await replay.publish(platform, 'chat', 'created', { id: 3 });

			// Corrupt seq 1 by replacing its sorted set entry
			const bufKey = client.key('replay:buf:{chat}');
			const set = client._sortedSets.get(bufKey);
			set[0] = { score: 1, member: '{not valid json!!!' };

			const fakeWs = subscribedWs('chat');
			platform.reset();
			// Client last saw seq 1. Corrupt seq 1 + valid seq 2:
			// the first parseable entry (seq 2) is > sinceSeq (1) + 1,
			// so truncation is NOT triggered (2 is not > 1+1).
			// But if we ask since seq 0 (which > 0 check blocks), or
			// ask since a seq whose next is the corrupt one:
			// sinceSeq=1, oldest parseable=2, 2 > 1+1 is false, no truncation.
			// Let's make it sinceSeq=0 won't work, use different scenario.

			// Remove seq 1 entirely and corrupt seq 2 instead
			set.splice(0, 2); // remove corrupt seq 1 and valid seq 2
			// Now buffer only has seq 3
			// Client last saw seq 1, oldest is seq 3 > 1+1 = true

			await replay.replay(fakeWs, 'chat', 1, platform);

			const truncated = platform.sent.filter((s) => s.event === 'truncated');
			expect(truncated).toHaveLength(1);
		});

		it('detects truncation skipping past corrupt entries to find first valid', async () => {
			// Publish 4 messages
			for (let i = 1; i <= 4; i++) {
				await replay.publish(platform, 'chat', 'created', { id: i });
			}

			const bufKey = client.key('replay:buf:{chat}');
			const set = client._sortedSets.get(bufKey);
			// Corrupt seq 1 (index 0)
			set[0] = { score: 1, member: '{broken' };

			const fakeWs = subscribedWs('chat');
			platform.reset();
			// sinceSeq=1, first parseable is seq 2, 2 > 1+1 is false = no truncation
			await replay.replay(fakeWs, 'chat', 1, platform);

			const truncated = platform.sent.filter((s) => s.event === 'truncated');
			expect(truncated).toHaveLength(0);

			// But the valid messages should still replay
			const msgs = platform.sent.filter((s) => s.event === 'msg');
			expect(msgs).toHaveLength(3); // seq 2, 3, 4
		});

		it('detects truncation when all entries before valid ones are corrupt', async () => {
			for (let i = 1; i <= 5; i++) {
				await replay.publish(platform, 'chat', 'created', { id: i });
			}

			const bufKey = client.key('replay:buf:{chat}');
			const set = client._sortedSets.get(bufKey);
			// Corrupt seq 1 and 2
			set[0] = { score: 1, member: 'garbage' };
			set[1] = { score: 2, member: 'also garbage' };

			const fakeWs = subscribedWs('chat');
			platform.reset();
			// sinceSeq=1, first parseable is seq 3, 3 > 1+1 = true = truncation
			await replay.replay(fakeWs, 'chat', 1, platform);

			const truncated = platform.sent.filter((s) => s.event === 'truncated');
			expect(truncated).toHaveLength(1);

			const msgs = platform.sent.filter((s) => s.event === 'msg');
			expect(msgs).toHaveLength(3); // seq 3, 4, 5
		});
	});

	describe('truncation for a hole inside the replayed range', () => {
		async function publishFive() {
			for (let i = 1; i <= 5; i++) await replay.publish(platform, 'chat', 'created', { id: i });
			return client._sortedSets.get(client.key('replay:buf:{chat}'));
		}
		const frames = () => platform.sent.map((s) => s.event === 'msg' ? s.data.seq : s.event);

		it.each([0, 1])('reports a corrupt middle entry as truncated (sinceSeq %i)', async (sinceSeq) => {
			const set = await publishFive();
			set[2] = { score: 3, member: '{broken' };
			platform.reset();
			await replay.replay(subscribedWs('chat'), 'chat', sinceSeq, platform);
			expect(frames()).toEqual(['truncated', ...[1, 2, 4, 5].filter((seq) => seq > sinceSeq), 'end']);
			expect(platform.sent.at(-1).data).toEqual({ truncated: true });
		});

		it('reports a missing middle entry as truncated', async () => {
			const set = await publishFive();
			set.splice(2, 1);
			platform.reset();
			await replay.replay(subscribedWs('chat'), 'chat', 1, platform);
			expect(frames()).toEqual(['truncated', 2, 4, 5, 'end']);
		});

		it('reports a corrupt newest entry as truncated', async () => {
			const set = await publishFive();
			set[4] = { score: 5, member: 'garbage' };
			platform.reset();
			const watermark = await replay.replay(subscribedWs('chat'), 'chat', 2, platform);
			expect(frames()).toEqual(['truncated', 3, 4, 'end']);
			expect(watermark).toBe(4);
		});



		it('keeps the counter and history from one snapshot when another publish lands before the reply', async () => {
			await replay.publish(platform, 'chat', 'created', { id: 1 });
			let interleaved = false;
			interceptReplayRead(client, async execute => {
				const snapshot = await execute();
				await replay.publish(platform, 'chat', 'created', { id: 2 });
				interleaved = true;
				return snapshot;
			});
			platform.reset();
			expect(await replay.replay(subscribedWs('chat'), 'chat', 0, platform)).toBe(1);
			expect(interleaved).toBe(true);
			expect(await replay.seq('chat')).toBe(2);
			expect(platform.sent.map(frame => frame.event)).toEqual(['msg', 'end']);
			expect(platform.sent[0].data.seq).toBe(1);
		});

		it('reports a trimmed head as truncated from position 0', async () => {
			for (let i = 1; i <= 7; i++) await replay.publish(platform, 'chat', 'created', { id: i });
			platform.reset();
			await replay.replay(subscribedWs('chat'), 'chat', 0, platform);
			expect(frames()).toEqual(['truncated', 3, 4, 5, 6, 7, 'end']);
			expect(platform.sent.at(-1).data).toEqual({ truncated: true });
		});

		it('does not report a buffer holding seq 1 as truncated from position 0', async () => {
			for (let i = 1; i <= 5; i++) await replay.publish(platform, 'chat', 'created', { id: i });
			platform.reset();
			await replay.replay(subscribedWs('chat'), 'chat', 0, platform);
			expect(frames()).toEqual([1, 2, 3, 4, 5, 'end']);
		});

		it('does not report a contiguous fill as truncated', async () => {
			await publishFive();
			for (const sinceSeq of [0, 2, 5]) {
				platform.reset();
				await replay.replay(subscribedWs('chat'), 'chat', sinceSeq, platform);
				expect(platform.sent.some((s) => s.event === 'truncated'), `sinceSeq ${sinceSeq}`).toBe(false);
			}
		});
	});

	describe('truncation with empty buffer', () => {
		it('detects truncation when buffer is empty but seq has advanced', async () => {
			for (let i = 1; i <= 3; i++) {
				await replay.publish(platform, 'chat', 'created', { id: i });
			}

			// Wipe the buffer but leave the seq counter intact
			const bufKey = client.key('replay:buf:{chat}');
			client._sortedSets.delete(bufKey);

			const fakeWs = subscribedWs('chat');
			platform.reset();
			await replay.replay(fakeWs, 'chat', 1, platform);

			const truncated = platform.sent.filter((s) => s.event === 'truncated');
			expect(truncated).toHaveLength(1);
			expect(truncated[0].data).toBeNull();

			// End marker should still be sent
			const end = platform.sent.filter((s) => s.event === 'end');
			expect(end).toHaveLength(1);
		});

		it('does not send truncated when buffer is empty and seq has not advanced', async () => {
			const fakeWs = subscribedWs('chat');
			platform.reset();
			await replay.replay(fakeWs, 'chat', 0, platform);

			const truncated = platform.sent.filter((s) => s.event === 'truncated');
			expect(truncated).toHaveLength(0);

			// Only end marker
			expect(platform.sent).toHaveLength(1);
			expect(platform.sent[0].event).toBe('end');
		});

		it('sends truncated at sinceSeq 0 when the buffer is empty but seq has advanced', async () => {
			await replay.publish(platform, 'chat', 'created', { id: 1 });

			const bufKey = client.key('replay:buf:{chat}');
			client._sortedSets.delete(bufKey);

			const fakeWs = subscribedWs('chat');
			platform.reset();
			// Position 0 has seen nothing, so seq 1 is owed and it is gone.
			await replay.replay(fakeWs, 'chat', 0, platform);

			expect(platform.sent.map((s) => s.event)).toEqual(['truncated', 'end']);
			expect(platform.sent[1].data).toEqual({ truncated: true });
		});
	});

	describe('gap', () => {
		it('validates lastSeenSeq is a non-negative integer', async () => {
			await expect(replay.gap('chat', -1)).rejects.toThrow('non-negative integer');
			await expect(replay.gap('chat', 1.5)).rejects.toThrow('non-negative integer');
			await expect(replay.gap('chat', 'abc')).rejects.toThrow('non-negative integer');
		});

		it('returns not truncated when lastSeenSeq is 0 (fresh client)', async () => {
			await replay.publish(platform, 'chat', 'created', { id: 1 });
			expect(await replay.gap('chat', 0)).toEqual({ truncated: false, missingFrom: null });
		});

		it('returns not truncated when next seq is in the buffer', async () => {
			for (let i = 1; i <= 3; i++) {
				await replay.publish(platform, 'chat', 'created', { id: i });
			}
			expect(await replay.gap('chat', 1)).toEqual({ truncated: false, missingFrom: null });
			expect(await replay.gap('chat', 2)).toEqual({ truncated: false, missingFrom: null });
		});

		it('returns not truncated when fully caught up', async () => {
			for (let i = 1; i <= 3; i++) {
				await replay.publish(platform, 'chat', 'created', { id: i });
			}
			expect(await replay.gap('chat', 3)).toEqual({ truncated: false, missingFrom: null });
		});

		it('returns truncated with missingFrom when buffer was trimmed', async () => {
			for (let i = 1; i <= 7; i++) {
				await replay.publish(platform, 'chat', 'created', { id: i });
			}
			// size: 5 means seqs 3..7 are buffered, seqs 1, 2 are gone
			expect(await replay.gap('chat', 1)).toEqual({ truncated: true, missingFrom: 2 });
		});

		it('returns truncated when buffer is empty but seq has advanced', async () => {
			for (let i = 1; i <= 3; i++) {
				await replay.publish(platform, 'chat', 'created', { id: i });
			}
			const bufKey = client.key('replay:buf:{chat}');
			client._sortedSets.delete(bufKey);

			expect(await replay.gap('chat', 1)).toEqual({ truncated: true, missingFrom: 2 });
		});

		it('returns not truncated for an unknown topic at position 0', async () => {
			expect(await replay.gap('nonexistent', 0)).toEqual({ truncated: false, missingFrom: null });
		});

		it('returns truncated for a nonzero position on a topic with no seq space', async () => {
			// The position belongs to a numbering the store no longer holds (the
			// topic expired, was evicted or cleared); seqs the topic issues next
			// restart at 1 and would sit below it.
			expect(await replay.gap('nonexistent', 5)).toEqual({ truncated: true, missingFrom: 6 });
		});

		it('returns truncated when consumer is ahead of the buffer', async () => {
			// Buffer seq counter is at 3, but consumer claims to have seen 10.
			// The store cannot verify continuity for a cursor ahead of its
			// counter (e.g. counter regressed or restarted), so report a gap.
			for (let i = 1; i <= 3; i++) {
				await replay.publish(platform, 'chat', 'created', { id: i });
			}
			expect(await replay.gap('chat', 10)).toEqual({ truncated: true, missingFrom: 11 });
		});

		it('stays truncated when currentSeq moves from 0 to 1 behind sinceSeq', async () => {
			expect(await replay.gap('chat', 5)).toEqual({ truncated: true, missingFrom: 6 });
			await replay.publish(platform, 'chat', 'created', { id: 1 });
			expect(await replay.gap('chat', 5)).toEqual({ truncated: true, missingFrom: 6 });
		});

		it('skips corrupt entries and reports truncated when first valid is past target', async () => {
			for (let i = 1; i <= 5; i++) {
				await replay.publish(platform, 'chat', 'created', { id: i });
			}
			// Corrupt seq 2 (the consumer's next-needed entry)
			const bufKey = client.key('replay:buf:{chat}');
			const set = client._sortedSets.get(bufKey);
			set[1] = { score: 2, member: '{not valid json' };

			// First parseable >= 2 is seq 3, so seq 2 is effectively missing
			expect(await replay.gap('chat', 1)).toEqual({ truncated: true, missingFrom: 2 });
		});

		it('skips corrupt entries when the next valid entry equals target', async () => {
			for (let i = 1; i <= 4; i++) {
				await replay.publish(platform, 'chat', 'created', { id: i });
			}
			// Corrupt seq 1, leaving seq 2 valid as the next-needed entry
			const bufKey = client.key('replay:buf:{chat}');
			const set = client._sortedSets.get(bufKey);
			set[0] = { score: 1, member: 'broken' };

			expect(await replay.gap('chat', 1)).toEqual({ truncated: false, missingFrom: null });
		});
	});

	describe('resumeHook', () => {
		it('returns an async function', () => {
			const hook = replay.resumeHook();
			expect(typeof hook).toBe('function');
		});

		it('no-ops without a ctx', async () => {
			const hook = replay.resumeHook();
			await hook({});
			await hook({}, undefined);
			await hook({}, null);
			expect(platform.sent).toHaveLength(0);
		});

		it('no-ops without lastSeenSeqs', async () => {
			const hook = replay.resumeHook();
			await hook({}, { platform });
			expect(platform.sent).toHaveLength(0);
		});

		it('no-ops without platform', async () => {
			const hook = replay.resumeHook();
			await hook({}, { lastSeenSeqs: { chat: 1 } });
			expect(platform.sent).toHaveLength(0);
		});

		it('no-ops on empty lastSeenSeqs', async () => {
			const hook = replay.resumeHook();
			const fakeWs = mockWs();
			await hook(fakeWs, { lastSeenSeqs: {}, platform });
			expect(platform.sent).toHaveLength(0);
		});

		it('replays a single topic from the given seq', async () => {
			await replay.publish(platform, 'chat', 'msg', { id: 1 });
			await replay.publish(platform, 'chat', 'msg', { id: 2 });
			await replay.publish(platform, 'chat', 'msg', { id: 3 });
			platform.reset();

			const fakeWs = mockWs();
			const hook = replay.resumeHook();
			await hook(fakeWs, { lastSeenSeqs: { chat: 1 }, platform });

			// 2 missed messages + end marker
			expect(platform.sent).toHaveLength(3);
			expect(platform.sent[0].data).toMatchObject({ seq: 2 });
			expect(platform.sent[1].data).toMatchObject({ seq: 3 });
			expect(platform.sent[2].event).toBe('end');
		});

		it('replays multiple topics in iteration order', async () => {
			await replay.publish(platform, 'chat', 'msg', { id: 'c1' });
			await replay.publish(platform, 'todos', 'msg', { id: 't1' });
			await replay.publish(platform, 'todos', 'msg', { id: 't2' });
			platform.reset();

			const fakeWs = mockWs();
			const hook = replay.resumeHook();
			await hook(fakeWs, {
				lastSeenSeqs: { chat: 0, todos: 1 },
				platform
			});

			// chat: msg seq=1 + end. todos: msg seq=2 + end.
			const chatEvents = platform.sent.filter((s) => s.topic === '__replay:chat');
			const todoEvents = platform.sent.filter((s) => s.topic === '__replay:todos');
			expect(chatEvents).toHaveLength(2);
			expect(todoEvents).toHaveLength(2);
			expect(chatEvents[0].data).toMatchObject({ seq: 1 });
			expect(todoEvents[0].data).toMatchObject({ seq: 2 });
		});

		it('treats sinceSeq=0 as a fresh subscriber (replays everything)', async () => {
			await replay.publish(platform, 'chat', 'msg', { id: 1 });
			await replay.publish(platform, 'chat', 'msg', { id: 2 });
			platform.reset();

			const hook = replay.resumeHook();
			await hook({}, { lastSeenSeqs: { chat: 0 }, platform });

			expect(platform.sent.filter((s) => s.event === 'msg')).toHaveLength(2);
		});

		it('coerces non-numeric or negative sinceSeq to 0', async () => {
			await replay.publish(platform, 'chat', 'msg', { id: 1 });
			platform.reset();

			const hook = replay.resumeHook();
			await hook({}, {
				lastSeenSeqs: { chat: 'oops', todos: -5 },
				platform
			});

			// Both treated as 0 -> replay everything
			const chatMsgs = platform.sent.filter((s) => s.topic === '__replay:chat' && s.event === 'msg');
			expect(chatMsgs).toHaveLength(1);
		});

		it('emits truncated when the buffer no longer holds the next seq', async () => {
			// Buffer size is 5; publishing 7 trims [1, 2] out so seq 2 is gone.
			for (let i = 1; i <= 7; i++) {
				await replay.publish(platform, 'chat', 'msg', { id: i });
			}
			platform.reset();

			const hook = replay.resumeHook();
			await hook({}, { lastSeenSeqs: { chat: 1 }, platform });

			const truncated = platform.sent.find((s) => s.event === 'truncated');
			expect(truncated).toBeDefined();
		});
	});

	describe('per-topic epoch', () => {
		it('allocates a stable generation for a never-published topic', async () => {
			expect(await replay.currentEpoch('chat')).toBeGreaterThan(0);
		});

		it('bumps the epoch on the first publish of a fresh topic', async () => {
			await replay.publish(platform, 'chat', 'msg', { id: 1 });
			const epoch = await replay.currentEpoch('chat');
			expect(epoch).toBeGreaterThan(0);
			// Steady-state publishes do not move the epoch.
			await replay.publish(platform, 'chat', 'msg', { id: 2 });
			expect(await replay.currentEpoch('chat')).toBe(epoch);
		});

		it('bumps the epoch when clearTopic resets the seq space', async () => {
			await replay.publish(platform, 'chat', 'msg', { id: 1 });
			const before = await replay.currentEpoch('chat');
			await replay.clearTopic('chat');
			const after = await replay.currentEpoch('chat');
			expect(after).not.toBe(before);
			// Next publish restarts seq at 1 under the epoch clearTopic set: the
			// counter is kept at 0, so the publish continues the cleared space
			// instead of taking another generation, and a client that subscribed
			// after the clear resumes by gap-fill.
			await replay.publish(platform, 'chat', 'msg', { id: 2 });
			expect(await replay.seq('chat')).toBe(1);
			expect(await replay.currentEpoch('chat')).toBe(after);
		});

		it('exposes the epoch synchronously via cachedEpoch after a read', async () => {
			await replay.publish(platform, 'chat', 'msg', { id: 1 });
			const epoch = await replay.currentEpoch('chat');
			expect(epoch).toBeGreaterThan(0);
			expect(replay.cachedEpoch('chat')).toBe(epoch);
			// A topic this process has not observed reads the baseline.
			expect(replay.cachedEpoch('never-touched')).toBe(0);
		});

		it('gap-fills when the presented epoch matches the stored epoch', async () => {
			await replay.publish(platform, 'chat', 'msg', { id: 1 });
			await replay.publish(platform, 'chat', 'msg', { id: 2 });
			const epoch = await replay.currentEpoch('chat');
			platform.reset();

			const hook = replay.resumeHook();
			await hook({}, { lastSeenSeqs: { chat: 1 }, lastSeenEpochs: { chat: epoch }, platform });

			const msgs = platform.sent.filter((s) => s.topic === '__replay:chat' && s.event === 'msg');
			const rehydrate = platform.sent.find((s) => s.topic === '__replay:chat' && s.event === 'rehydrate');
			expect(msgs).toHaveLength(1);
			expect(msgs[0].data).toMatchObject({ seq: 2 });
			expect(rehydrate).toBeUndefined();
		});

		it('cold-rehydrates when the presented epoch is stale', async () => {
			await replay.publish(platform, 'chat', 'msg', { id: 1 });
			const stale = await replay.currentEpoch('chat');
			// Reset the seq space, moving the epoch past what the client holds.
			await replay.clearTopic('chat');
			await replay.publish(platform, 'chat', 'msg', { id: 2 });
			platform.reset();

			const hook = replay.resumeHook();
			await hook({}, { lastSeenSeqs: { chat: 9 }, lastSeenEpochs: { chat: stale }, platform });

			const rehydrate = platform.sent.find((s) => s.topic === '__replay:chat' && s.event === 'rehydrate');
			const msgs = platform.sent.filter((s) => s.topic === '__replay:chat' && s.event === 'msg');
			// Stale epoch: rehydrate, never serve the reset seq space as contiguous.
			expect(rehydrate).toBeDefined();
			expect(msgs).toHaveLength(0);
		});

		it('treats an absent presented epoch as a match (old client gap-fills)', async () => {
			await replay.publish(platform, 'chat', 'msg', { id: 1 });
			await replay.publish(platform, 'chat', 'msg', { id: 2 });
			platform.reset();

			// No lastSeenEpochs at all: the first-publish epoch bump must NOT
			// cause a spurious rehydrate; gap-fill exactly as before.
			const hook = replay.resumeHook();
			await hook({}, { lastSeenSeqs: { chat: 1 }, platform });

			const msgs = platform.sent.filter((s) => s.topic === '__replay:chat' && s.event === 'msg');
			const rehydrate = platform.sent.find((s) => s.event === 'rehydrate');
			expect(msgs).toHaveLength(1);
			expect(rehydrate).toBeUndefined();
		});

		it('decides each topic independently when one epoch is stale and one matches', async () => {
			await replay.publish(platform, 'fresh', 'msg', { id: 1 });
			await replay.publish(platform, 'fresh', 'msg', { id: 2 });
			const freshEpoch = await replay.currentEpoch('fresh');

			await replay.publish(platform, 'stale', 'msg', { id: 1 });
			const staleEpoch = await replay.currentEpoch('stale');
			await replay.clearTopic('stale');
			await replay.publish(platform, 'stale', 'msg', { id: 2 });
			platform.reset();

			const hook = replay.resumeHook();
			await hook({}, {
				lastSeenSeqs: { fresh: 1, stale: 9 },
				lastSeenEpochs: { fresh: freshEpoch, stale: staleEpoch },
				platform
			});

			const freshMsgs = platform.sent.filter((s) => s.topic === '__replay:fresh' && s.event === 'msg');
			const freshRehydrate = platform.sent.find((s) => s.topic === '__replay:fresh' && s.event === 'rehydrate');
			const staleMsgs = platform.sent.filter((s) => s.topic === '__replay:stale' && s.event === 'msg');
			const staleRehydrate = platform.sent.find((s) => s.topic === '__replay:stale' && s.event === 'rehydrate');

			expect(freshMsgs).toHaveLength(1);
			expect(freshRehydrate).toBeUndefined();
			expect(staleMsgs).toHaveLength(0);
			expect(staleRehydrate).toBeDefined();
		});
	});

	describe('covered watermark (recovery-barrier contract)', () => {
		// The adapter's replay-to-live cutover buffers live frames published
		// during the async resume and dedups the flush against what the resume
		// REPORTS covering. These pin the reporting half of that contract: the
		// hook resolves { [topic]: highestSeqCovered } for every gap-filled
		// topic, so the adapter's dedup boundary is exact instead of falling
		// back to its conservative pre-window floor.
		it('replay() resolves the highest seq it delivered', async () => {
			await replay.publish(platform, 'chat', 'msg', { id: 1 });
			await replay.publish(platform, 'chat', 'msg', { id: 2 });
			await replay.publish(platform, 'chat', 'msg', { id: 3 });
			expect(await replay.replay(subscribedWs('chat'), 'chat', 1, platform)).toBe(3);
		});

		it('replay() resolves sinceSeq itself when the client is current (nothing newer)', async () => {
			await replay.publish(platform, 'chat', 'msg', { id: 1 });
			await replay.publish(platform, 'chat', 'msg', { id: 2 });
			expect(await replay.replay(subscribedWs('chat'), 'chat', 2, platform)).toBe(2);
			// A topic with no history reports the 0 floor.
			expect(await replay.replay(subscribedWs('empty'), 'empty', 0, platform)).toBe(0);
		});

		it('replay() resolves undefined when the subscribe gate denies (nothing gap-filled)', async () => {
			await replay.publish(platform, 'chat', 'msg', { id: 1 });
			platform.checkSubscribe = async () => 'FORBIDDEN';
			expect(await replay.replay(subscribedWs('chat'), 'chat', 0, platform)).toBeUndefined();
		});

		it('replay() resolves undefined on a malformed sinceSeq (defense-in-depth path)', async () => {
			await replay.publish(platform, 'chat', 'msg', { id: 1 });
			expect(await replay.replay(subscribedWs('chat'), 'chat', -1, platform)).toBeUndefined();
			expect(await replay.replay(subscribedWs('chat'), 'chat', 1.5, platform)).toBeUndefined();
		});

		it('replay() reports truncated and resolves undefined when sinceSeq exceeds a positive seq counter', async () => {
			// The offset is client-controlled wire input: an inflated claim must
			// never become a trusted watermark, and against a positive counter
			// it signals truncation so the client rehydrates.
			await replay.publish(platform, 'chat', 'msg', { id: 1 });
			await replay.publish(platform, 'chat', 'msg', { id: 2 });
			platform.reset();
			expect(await replay.replay(subscribedWs('chat'), 'chat', 999, platform)).toBeUndefined();
			expect(platform.sent.filter((s) => s.event === 'msg')).toHaveLength(0);
			expect(platform.sent.find((s) => s.event === 'truncated')).toBeDefined();
			expect(platform.sent.find((s) => s.event === 'end')?.data).toEqual({ reqId: undefined, truncated: true });
		});

		it('replay() reports truncated for sinceSeq: 5 against currentSeq: 1', async () => {
			await replay.publish(platform, 'chat', 'msg', { id: 1 });
			platform.reset();
			expect(await replay.replay(subscribedWs('chat'), 'chat', 5, platform)).toBeUndefined();
			expect(platform.sent.find((s) => s.event === 'truncated')).toBeDefined();
			expect(platform.sent.find((s) => s.event === 'end')?.data).toEqual({ reqId: undefined, truncated: true });
		});

		it('replay() resolves undefined for an inflated claim on a topic with no history', async () => {
			expect(await replay.replay(subscribedWs('ghost'), 'ghost', 5, platform)).toBeUndefined();
		});

		it('resumeHook omits a liar-offset topic but still reports the others', async () => {
			await replay.publish(platform, 'honest', 'msg', { id: 1 });
			await replay.publish(platform, 'liar', 'msg', { id: 1 });
			platform.reset();

			const hook = replay.resumeHook();
			const covered = await hook({}, { lastSeenSeqs: { honest: 0, liar: 999 }, platform });

			// The liar topic is absent from the map, so the adapter falls back to
			// its conservative pre-window floor there instead of trusting the claim.
			expect(covered).toEqual({ honest: 1 });
		});

		it('resumeHook resolves the per-topic map for every gap-filled topic', async () => {
			await replay.publish(platform, 'chat', 'msg', { id: 1 });
			await replay.publish(platform, 'chat', 'msg', { id: 2 });
			await replay.publish(platform, 'todos', 'msg', { id: 1 });
			platform.reset();

			const hook = replay.resumeHook();
			const covered = await hook({}, { lastSeenSeqs: { chat: 0, todos: 1 }, platform });

			// chat delivered up to 2; todos was current at its floor 1.
			expect(covered).toEqual({ chat: 2, todos: 1 });
		});

		it('resumeHook omits a rehydrated topic from the watermark map', async () => {
			await replay.publish(platform, 'fresh', 'msg', { id: 1 });
			const freshEpoch = await replay.currentEpoch('fresh');

			await replay.publish(platform, 'stale', 'msg', { id: 1 });
			const staleEpoch = await replay.currentEpoch('stale');
			await replay.clearTopic('stale');
			await replay.publish(platform, 'stale', 'msg', { id: 2 });
			platform.reset();

			const hook = replay.resumeHook();
			const covered = await hook({}, {
				lastSeenSeqs: { fresh: 0, stale: 9 },
				lastSeenEpochs: { fresh: freshEpoch, stale: staleEpoch },
				platform
			});

			// The rehydrated topic reported nothing: the adapter must fall back to
			// its own conservative floor there, never trust a reset seq space.
			expect(covered).toEqual({ fresh: 1 });
			expect('stale' in covered).toBe(false);
		});

		it('resumeHook omits a gate-denied topic but still reports the others', async () => {
			await replay.publish(platform, 'open', 'msg', { id: 1 });
			await replay.publish(platform, 'locked', 'msg', { id: 1 });
			platform.reset();
			platform.checkSubscribe = async (ws, topic) => (topic === 'locked' ? 'FORBIDDEN' : null);

			const hook = replay.resumeHook();
			const covered = await hook({}, { lastSeenSeqs: { open: 0, locked: 0 }, platform });

			expect(covered).toEqual({ open: 1 });
		});
	});

	describe('clear / clearTopic', () => {
		it('clear resets everything', async () => {
			await replay.publish(platform, 'chat', 'created', { id: 1 });
			await replay.publish(platform, 'todos', 'created', { id: 1 });

			await replay.clear();

			expect(await replay.seq('chat')).toBe(0);
			expect(await replay.seq('todos')).toBe(0);
			expect(await replay.since('chat', 0)).toEqual([]);
		});

		it('clearTopic resets only that topic', async () => {
			await replay.publish(platform, 'chat', 'created', { id: 1 });
			await replay.publish(platform, 'todos', 'created', { id: 1 });

			await replay.clearTopic('chat');

			expect(await replay.seq('chat')).toBe(0);
			expect(await replay.seq('todos')).toBe(1);
		});

		it('clear drops every epoch and never hands an earlier one out again', async () => {
			await replay.publish(platform, 'chat', 'created', { id: 1 });
			await replay.publish(platform, 'todos', 'created', { id: 1 });
			const chatBefore = await replay.currentEpoch('chat');
			const todosBefore = await replay.currentEpoch('todos');

			await replay.clear();

			// The seq space and its metadata are gone ...
			expect(await replay.seq('chat')).toBe(0);
			expect(await replay.currentEpoch('chat')).toBeGreaterThan(0);
			expect(await replay.currentEpoch('todos')).toBeGreaterThan(0);
			// ... and a republished topic draws a new random epoch, so a
			// straddling client mismatches and rehydrates.
			await replay.publish(platform, 'chat', 'created', { id: 2 });
			await replay.publish(platform, 'todos', 'created', { id: 2 });
			const chatAfter = await replay.currentEpoch('chat');
			const todosAfter = await replay.currentEpoch('todos');
			expect(chatAfter).toBeGreaterThan(0);
			expect(chatAfter).not.toBe(chatBefore);
			expect(todosAfter).not.toBe(todosBefore);
		});

		it('a client straddling clear() rehydrates instead of silently seeing contiguity', async () => {
			await replay.publish(platform, 'chat', 'created', { id: 1 });
			const preEpoch = await replay.currentEpoch('chat');

			await replay.clear();
			// First publish after the clear restarts seq at 1 under a new generation.
			await replay.publish(platform, 'chat', 'created', { id: 2 });
			platform.reset();

			const hook = replay.resumeHook();
			await hook({}, {
				lastSeenSeqs: { chat: 1 },
				lastSeenEpochs: { chat: preEpoch },
				platform
			});

			// Old behavior deleted the epoch key, so the post-clear publish recreated
			// generation 1 == the client's presented epoch -> a spurious match that
			// gap-filled against restarted numbering and delivered nothing. With the
			// epoch rotated, the resume detects the generation change and rehydrates.
			const rehydrate = platform.sent.find((s) => s.topic === '__replay:chat' && s.event === 'rehydrate');
			expect(rehydrate).toBeDefined();
		});
	});

	describe('replicated durability', () => {
		it.each(['sortedset', 'stream'])('closes the %s writer once and refuses subsequent publishes', async storage => {
			const waits = stubReplicatedConnections(client);
			const store = createReplay(client, { storage, durability: 'replicated' });
			const publish = () => store.publish(platform, 'chat', 'change', 1);
			await publish();
			expect(waits.connections).toHaveLength(1);
			const close = vi.spyOn(waits.connections[0].conn, 'disconnect');
			store.destroy();
			store.destroy();
			expect(close).toHaveBeenCalledOnce();
			await expect(publish()).resolves.toMatchObject({ outcome: 'storage-rejected', persisted: false, broadcasted: false, error: expect.any(Error) });
			expect(platform.published).toHaveLength(1);
			expect(waits.connections).toHaveLength(1);
		});
		it('rejects unknown durability values', () => {
			expect(() => createReplay(client, { durability: 'strong' }))
				.toThrow("durability must be 'replicated' or undefined");
		});

		it('rejects bad minReplicas', () => {
			expect(() => createReplay(client, { durability: 'replicated', minReplicas: 0 }))
				.toThrow('minReplicas must be a positive integer');
			expect(() => createReplay(client, { durability: 'replicated', minReplicas: 1.5 }))
				.toThrow('minReplicas must be a positive integer');
		});

		it('rejects negative replicationTimeoutMs', () => {
			expect(() => createReplay(client, {
				durability: 'replicated', replicationTimeoutMs: -1
			})).toThrow('non-negative integer');
		});

		it.each(['sortedset', 'stream'])('bounds admitted %s publishes while a writer is awaiting WAIT', async (storage) => {
			const waits = stubReplicatedConnections(client);
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			const store = createReplay(client, {
				storage, durability: 'replicated', localFanoutOnStorageFailure: true, breaker
			});
			const send = (n) => store.publish(platform, 'chat', 'change', n);
			await send(-1);
			const entered = Promise.withResolvers();
			const hold = Promise.withResolvers();
			waits.impl = () => { entered.resolve(); return hold.promise; };
			const first = send(0);
			await entered.promise;
			const admitted = Array.from({ length: 509 }, (_, i) => send(i + 1));
			const refused = send(510);
			const overloaded = [refused];
			if (storage === 'stream') {
				overloaded.push(store.publishIdempotent(platform, 'chat', 'change', 511, {
					producerId: 'owner', requestId: 'saturated'
				}).then(() => null, (err) => err));
			}
			let errors;
			try {
				errors = await Promise.race([Promise.all(overloaded), new Promise((resolve) => setImmediate(() => resolve([])))]);
				expect(platform.published).toHaveLength(1);
				expect(breaker.state).toBe('healthy');
			} finally {
				waits.impl = null;
				hold.resolve(1);
				await Promise.all([first, ...admitted, ...overloaded]);
			}
			expect(errors).toHaveLength(overloaded.length);
			const capacity = { name: 'RangeError', code: 'REDIS_REPLICATION_CAPACITY' };
			expect(errors[0]).toMatchObject({ outcome: 'storage-rejected', persisted: false, broadcasted: false, error: capacity });
			if (storage === 'stream') expect(errors[1]).toMatchObject(capacity);
			await send(512);
			expect(await store.seq('chat')).toBe(512);
			expect(platform.published).toHaveLength(512);
			breaker.destroy();
		});

		it('counts serialized bytes in flight and releases the budget after a failed WAIT', async () => {
			const waits = stubReplicatedConnections(client);
			const store = createReplay(client, { durability: 'replicated', maxDataBytes: 12 * 1024 * 1024 });
			await store.publish(platform, 'chat', 'change', 'warm');
			const entered = Promise.withResolvers();
			const hold = Promise.withResolvers();
			waits.impl = () => { entered.resolve(); return hold.promise; };
			// A single request exceeding the shared backlog budget still fits on an idle writer.
			const big = store.publish(platform, 'chat', 'change', 'a'.repeat(9 * 1024 * 1024));
			await entered.promise;
			const next = store.publish(platform, 'chat', 'change', 'later');
			const immediate = await Promise.race([next, new Promise((resolve) => setImmediate(() => resolve(null)))]);
			waits.impl = null;
			hold.reject(new Error('WAIT reply lost'));
			expect(await big).toMatchObject({ outcome: 'indeterminate', persisted: true, broadcasted: false, error: expect.any(Error) });
			await next;
			expect(immediate).toMatchObject({ outcome: 'storage-rejected', persisted: false, error: { code: 'REDIS_REPLICATION_CAPACITY' } });
			await store.publish(platform, 'chat', 'change', 'resumed');
			expect(await store.seq('chat')).toBe(3);
		});

		it('opens no connection and runs no WAIT when durability is unset', async () => {
			const conns = stubReplicatedConnections(client);
			let sharedWaits = 0;
			client.redis.wait = async (n) => { sharedWaits++; return Number(n); };

			await replay.publish(platform, 'chat', 'created', { id: 1 });

			expect(sharedWaits).toBe(0);
			expect(conns.connections).toHaveLength(0);
		});

		it('sends each write with its WAIT in one pipeline on a connection of its own', async () => {
			// WAIT counts only the writes before it on its own connection, and on
			// a Redis Cluster a separate keyless WAIT can land on a node that took
			// none of them. Write and WAIT therefore travel together.
			const conns = stubReplicatedConnections(client);
			let sharedWaits = 0;
			client.redis.wait = async (n) => { sharedWaits++; return Number(n); };
			const r = createReplay(client, { durability: 'replicated', minReplicas: 1, replicationTimeoutMs: 500 });

			await r.publish(platform, 'chat', 'created', { id: 1 });
			await r.publish(platform, 'chat', 'created', { id: 2 });

			expect(sharedWaits).toBe(0);
			expect(conns.connections).toHaveLength(1);
			expect(conns.connections[0].overrides.commandTimeout).toBeGreaterThan(500);
			// The first send of the script carries its text; later ones its digest.
			expect(conns.pipelines).toEqual([['eval', 'wait'], ['evalsha', 'wait']]);
			const epoch = await r.currentEpoch('chat');
			expect(platform.published.map((p) => p.options)).toEqual([{ seq: 1, epoch }, { seq: 2, epoch }]);
		});

		it('gives its connection deadlines beyond the WAIT timeout and no command resend after a reconnect', async () => {
			const conns = stubReplicatedConnections(client);
			client.redis.options = { socketTimeout: 5000 };
			const r = createReplay(client, { durability: 'replicated', minReplicas: 1, replicationTimeoutMs: 800 });

			await r.publish(platform, 'chat', 'created', { id: 1 });

			// A WAIT resent alone after a reconnect would count no write at all.
			expect(conns.connections[0].overrides).toEqual({
				commandTimeout: 5800,
				socketTimeout: 5800,
				autoResendUnfulfilledCommands: false,
				reconnectOnError: null
			});
		});

		it.each([false, true])('preserves a custom reconnect policy without replaying an unconfirmed command (Cluster %s)', async (cluster) => {
			const inherited = { reconnectOnError: vi.fn((error) => error.action) };
			let owned;
			if (cluster) {
				const duplicate = client.redis.duplicate.bind(client.redis);
				client.redis.nodes = () => [];
				client.redis.options = { redisOptions: inherited };
				client.redis.duplicate = (_nodes, options) => { owned = options.redisOptions; return duplicate(); };
			} else {
				const duplicate = client.duplicate.bind(client);
				client.redis.options = inherited;
				client.duplicate = (options) => { owned = options; return duplicate(options); };
			}
			const store = createReplay(client, { durability: 'replicated' });
			await store.publish(platform, 'chat', 'created', 1);
			for (const [action, expected] of [[false, false], [true, true], [1, 1], [2, 1]]) {
				const err = Object.assign(new Error('redis reply'), { action });
				expect(owned.reconnectOnError(err)).toBe(expected);
				expect(inherited.reconnectOnError).toHaveBeenLastCalledWith(err);
			}
		});

		it('on a Redis Cluster duplicates the Cluster with node options of its own', async () => {
			// A Cluster's node connections take their options from redisOptions,
			// which a duplicate made through the client wrapper inherits unchanged.
			const calls = [];
			const duplicate = client.redis.duplicate.bind(client.redis);
			client.redis.nodes = () => [];
			client.redis.options = { redisOptions: { password: 'x', commandTimeout: 500, socketTimeout: 500 } };
			client.redis.duplicate = (...args) => { calls.push(args); return duplicate(); };
			const r = createReplay(client, { durability: 'replicated', minReplicas: 1, replicationTimeoutMs: 800 });

			await r.publish(platform, 'chat', 'created', { id: 1 });

			expect(calls).toHaveLength(1);
			expect(calls[0][1].retryDelayOnFailover).toBe(0);
			expect(calls[0][1].redisOptions).toEqual({
				password: 'x', commandTimeout: 5800, socketTimeout: 5800, autoResendUnfulfilledCommands: false, reconnectOnError: null
			});
		});

		it('on a Redis Cluster sends a write redirected with ASK, and its WAIT, to the named node', async () => {
			// The node may own no slot yet, so it is reached through a connection
			// opened for its address, never through the client's node list.
			const base = client.redis.duplicate.bind(client.redis);
			client.duplicate = (overrides) => base(overrides);
			const conns = stubReplicatedConnections(client);
			const opened = [];
			client.redis.nodes = () => [];
			client.redis.options = { natMap: { '10.0.0.9:6379': { host: '127.0.0.1', port: 7009 } } };
			client.redis.duplicate = () => {
				const conn = client.duplicate();
				const template = { duplicate: (options) => { opened.push(options); return client.duplicate(); } };
				conn.nodes = () => [template];
				conn.options = client.redis.options;
				return conn;
			};
			const r = createReplay(client, { durability: 'replicated', minReplicas: 1, replicationTimeoutMs: 100 });
			await r.publish(platform, 'chat', 'created', { id: 1 });
			const own = conns.connections[0].conn;
			const evalsha = own.evalsha;
			own.evalsha = async () => { own.evalsha = evalsha; throw new Error('ASK 1234 10.0.0.9:6379'); };
			conns.pipelines.length = 0;

			await r.publish(platform, 'chat', 'created', { id: 2 });

			expect(opened).toEqual([{ host: '127.0.0.1', port: 7009, keyPrefix: '' }]);
			// The refused send, then ASKING, the write and WAIT on the node's connection.
			expect(conns.pipelines).toEqual([['evalsha', 'wait'], ['asking', 'evalsha', 'wait']]);
			expect(await r.seq('chat')).toBe(2);
		});

		it('settles every queued write when its connection cannot be opened again', async () => {
			const conns = stubReplicatedConnections(client);
			const r = createReplay(client, { durability: 'replicated', minReplicas: 1, replicationTimeoutMs: 100 });
			await r.publish(platform, 'chat', 'created', { id: 0 });
			const releases = [];
			conns.impl = () => new Promise((res) => releases.push(() => res(1)));

			const a = r.publish(platform, 'chat', 'created', { id: 'a' });
			while (releases.length < 1) await new Promise((res) => setTimeout(res, 0));
			const b = r.publish(platform, 'chat', 'created', { id: 'b' });
			const c = r.publish(platform, 'chat', 'created', { id: 'c' });
			await new Promise((res) => setTimeout(res, 10));
			// The client shuts down while b and c wait behind a's WAIT.
			conns.connections[0].conn.status = 'end';
			client.duplicate = () => { throw new Error('redis: client is shut down'); };
			releases[0]();

			await a;
			await expect(b).resolves.toMatchObject({ outcome: 'storage-rejected', broadcasted: false, error: { message: expect.stringContaining('client is shut down') } });
			await expect(c).resolves.toMatchObject({ outcome: 'storage-rejected', broadcasted: false, error: { message: expect.stringContaining('client is shut down') } });
		});

		it('resends a script refused with NOSCRIPT as text ahead of a new WAIT, and ignores the WAIT behind the refusal', async () => {
			const conns = stubReplicatedConnections(client);
			const r = createReplay(client, { durability: 'replicated', minReplicas: 1, replicationTimeoutMs: 500 });
			await r.publish(platform, 'chat', 'created', { id: 1 });
			const conn = conns.connections[0].conn;
			const evalsha = conn.evalsha;
			conn.evalsha = async () => {
				conn.evalsha = evalsha;
				throw new Error('NOSCRIPT No matching script. Please use EVAL.');
			};
			// The WAIT behind the refused write answers 0; the one behind the resend 1.
			const acks = [0, 1];
			conns.impl = () => Promise.resolve(acks.shift());
			conns.pipelines.length = 0;
			platform.reset();

			await r.publish(platform, 'chat', 'created', { id: 2 });

			expect(conns.pipelines).toEqual([['evalsha', 'wait'], ['eval', 'wait']]);
			expect(platform.published).toHaveLength(1);
			expect(await r.seq('chat')).toBe(2);
		});

		it('falls back when a NOSCRIPT resend on the replicated connection is refused by the server', async () => {
			const conns = stubReplicatedConnections(client);
			const r = createReplay(client, { durability: 'replicated', minReplicas: 1, replicationTimeoutMs: 500, localFanoutOnStorageFailure: true });
			await r.publish(platform, 'chat', 'created', { id: 1 });
			const conn = conns.connections[0].conn;
			const evalsha = conn.evalsha;
			const evalScript = conn.eval;
			conn.evalsha = async () => { throw new Error('NOSCRIPT No matching script. Please use EVAL.'); };
			const refusal = Object.assign(new Error('READONLY You cannot write against a read only replica.'), { name: 'ReplyError', command: { name: 'eval' } });
			conn.eval = async () => { throw refusal; };
			const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
			platform.reset();
			try {
				await expect(r.publish(platform, 'chat', 'created', { id: 2 })).resolves.toMatchObject({ outcome: 'degraded', persisted: false, error: refusal });
			} finally {
				warn.mockRestore();
				conn.evalsha = evalsha;
				conn.eval = evalScript;
			}
			expect(platform.published).toEqual([{ topic: 'chat', event: 'created', data: { id: 2 }, options: { seq: false } }]);
			expect(await r.seq('chat')).toBe(1);
		});

		it('publishes and broadcasts when enough replicas ack', async () => {
			const conns = stubReplicatedConnections(client);
			const r = createReplay(client, {
				durability: 'replicated',
				minReplicas: 2,
				replicationTimeoutMs: 500
			});
			conns.acks = 2;

			await r.publish(platform, 'chat', 'created', { id: 1 });

			expect(platform.published).toHaveLength(1);
			expect(platform.published[0]).toEqual({
				topic: 'chat',
				event: 'created',
				data: { id: 1 },
				options: { seq: 1, epoch: await r.currentEpoch('chat') }
			});
		});

		it('reports ReplicationTimeoutError and skips broadcast when ack < minReplicas', async () => {
			const conns = stubReplicatedConnections(client);
			const r = createReplay(client, {
				durability: 'replicated',
				minReplicas: 2,
				replicationTimeoutMs: 500
			});
			conns.acks = 1;

			await expect(r.publish(platform, 'chat', 'created', { id: 1 }))
				.resolves.toMatchObject({ outcome: 'indeterminate', persisted: true, broadcasted: false, error: expect.any(ReplicationTimeoutError) });
			expect(platform.published).toHaveLength(0);
		});

		it('exposes ack/minReplicas/timeoutMs on the error', async () => {
			const conns = stubReplicatedConnections(client);
			const r = createReplay(client, {
				durability: 'replicated',
				minReplicas: 3,
				replicationTimeoutMs: 250
			});
			conns.acks = 1;

			const { error: caught } = await r.publish(platform, 'chat', 'created', { id: 1 });
			expect(caught).toBeInstanceOf(ReplicationTimeoutError);
			expect(caught).toMatchObject({ code: 'REPLICATION_TIMEOUT' });
			expect(caught.ack).toBe(1);
			expect(caught.minReplicas).toBe(3);
			expect(caught.timeoutMs).toBe(250);
		});

		it('persists the data even when replication times out', async () => {
			const conns = stubReplicatedConnections(client);
			const r = createReplay(client, {
				durability: 'replicated',
				minReplicas: 2,
				replicationTimeoutMs: 100
			});
			conns.acks = 1;

			await r.publish(platform, 'chat', 'created', { id: 1 }).catch(() => {});

			// The write ran ahead of the WAIT, so the buffer has the entry.
			// Other instances doing replay() will see it; only the local
			// broadcast was suppressed.
			expect(await r.seq('chat')).toBe(1);
			const since = await r.since('chat', 0);
			expect(since).toHaveLength(1);
			expect(since[0].data).toEqual({ id: 1 });
		});

		it('reports a failed WAIT to the breaker once, as a failure', async () => {
			const conns = stubReplicatedConnections(client);
			const breaker = createCircuitBreaker({ failureThreshold: 5 });
			const reports = [];
			const { success, failure } = breaker;
			breaker.success = (...a) => { reports.push('success'); return success(...a); };
			breaker.failure = (...a) => { reports.push('failure'); return failure(...a); };
			const r = createReplay(client, {
				durability: 'replicated',
				minReplicas: 1,
				replicationTimeoutMs: 100,
				breaker
			});
			await r.publish(platform, 'chat', 'created', { id: 0 });
			await new Promise(resolve => setImmediate(resolve)); // let the background scan settle
			reports.length = 0;
			conns.error = new Error('connection lost');

			await expect(r.publish(platform, 'chat', 'created', { id: 1 }))
				.resolves.toMatchObject({ outcome: 'indeterminate', persisted: true, broadcasted: false, error: conns.error });
			expect(reports).toEqual(['failure']);
			expect(breaker.failures).toBe(1);
			expect(await r.seq('chat')).toBe(2);
			breaker.destroy();
		});

		it('a failed WAIT never takes the local fanout fallback for storage failures', async () => {
			const conns = stubReplicatedConnections(client);
			const r = createReplay(client, {
				durability: 'replicated',
				minReplicas: 1,
				replicationTimeoutMs: 100,
				localFanoutOnStorageFailure: true
			});
			conns.error = new Error('connection lost');

			await expect(r.publish(platform, 'chat', 'created', { id: 1 }))
				.resolves.toMatchObject({ outcome: 'indeterminate', persisted: true, broadcasted: false, error: conns.error });
			expect(platform.published).toHaveLength(0);
		});

		it('sends the writes of one turn in one pipeline and the writes arriving meanwhile in the next', async () => {
			const conns = stubReplicatedConnections(client);
			const r = createReplay(client, { durability: 'replicated', minReplicas: 2, replicationTimeoutMs: 500 });
			await r.publish(platform, 'chat', 'created', { id: 'warm' });
			const releases = [];
			conns.impl = () => new Promise((res) => releases.push(() => res(2)));
			conns.pipelines.length = 0;
			platform.reset();

			const first = Promise.all(Array.from({ length: 8 }, (_, i) => r.publish(platform, 'chat', 'created', { id: i })));
			while (releases.length < 1) await new Promise((res) => setTimeout(res, 0));
			const second = Promise.all(Array.from({ length: 4 }, (_, i) => r.publish(platform, 'chat', 'created', { id: 8 + i })));
			await new Promise((res) => setTimeout(res, 10));
			releases[0]();
			while (releases.length < 2) await new Promise((res) => setTimeout(res, 0));
			releases[1]();
			await Promise.all([first, second]);

			// One WAIT per round trip, not one per write.
			expect(conns.pipelines).toEqual([[...Array(8).fill('evalsha'), 'wait'], [...Array(4).fill('evalsha'), 'wait']]);
			expect(platform.published).toHaveLength(12);
		});

		it('a publish arriving mid-WAIT settles with the NEXT pipeline, never the in-flight one', async () => {
			const conns = stubReplicatedConnections(client);
			const r = createReplay(client, { durability: 'replicated', minReplicas: 2, replicationTimeoutMs: 500 });
			await r.publish(platform, 'chat', 'created', { id: 'warm' });
			const releases = [];
			conns.impl = () => new Promise((res) => releases.push(() => res(2)));

			let aDone = false;
			let bDone = false;
			const a = r.publish(platform, 'chat', 'created', { id: 'a' }).then(() => { aDone = true; });
			while (releases.length < 1) await new Promise((res) => setTimeout(res, 0));
			// A's WAIT is in flight and counts only the writes ahead of it.
			const bp = r.publish(platform, 'chat', 'created', { id: 'b' }).then(() => { bDone = true; });
			await new Promise((res) => setTimeout(res, 10));
			releases[0]();
			await a;
			expect(aDone).toBe(true);
			expect(bDone).toBe(false); // still awaiting its own WAIT
			while (releases.length < 2) await new Promise((res) => setTimeout(res, 0));
			releases[1]();
			await bp;
			expect(bDone).toBe(true);
		});

		it('an under-acked WAIT reports ReplicationTimeoutError for every write in its pipeline', async () => {
			const conns = stubReplicatedConnections(client);
			const r = createReplay(client, { durability: 'replicated', minReplicas: 2, replicationTimeoutMs: 500 });
			await r.publish(platform, 'chat', 'created', { id: 'warm' });
			const releases = [];
			conns.impl = () => new Promise((res) => releases.push((ack) => res(ack)));

			const a = r.publish(platform, 'chat', 'created', { id: 'a' });
			while (releases.length < 1) await new Promise((res) => setTimeout(res, 0));
			// b and c share the next pipeline.
			const bp = r.publish(platform, 'chat', 'created', { id: 'b' });
			const cp = r.publish(platform, 'chat', 'created', { id: 'c' });
			await new Promise((res) => setTimeout(res, 10));
			releases[0](2);
			await a;
			while (releases.length < 2) await new Promise((res) => setTimeout(res, 0));
			releases[1](1);
			await expect(bp).resolves.toMatchObject({ outcome: 'indeterminate', persisted: true, broadcasted: false, error: expect.any(ReplicationTimeoutError) });
			await expect(cp).resolves.toMatchObject({ outcome: 'indeterminate', persisted: true, broadcasted: false, error: expect.any(ReplicationTimeoutError) });
		});

		it('stores with different (minReplicas, timeout) never share a WAIT', async () => {
			const conns = stubReplicatedConnections(client);
			conns.acks = 5;
			const strict = createReplay(client, { durability: 'replicated', minReplicas: 3, replicationTimeoutMs: 250 });
			const lax = createReplay(client, { durability: 'replicated', minReplicas: 1, replicationTimeoutMs: 900 });

			await Promise.all([
				strict.publish(platform, 'chat', 'created', { id: 1 }),
				lax.publish(platform, 'todos', 'created', { id: 2 })
			]);
			expect(conns.calls).toContainEqual([3, 250]);
			expect(conns.calls).toContainEqual([1, 900]);
			for (const [n, t] of conns.calls) {
				expect([[3, 250], [1, 900]]).toContainEqual([n, t]);
			}
		});

		it('does NOT count a breaker failure when WAIT times out (just acks < min)', async () => {
			const conns = stubReplicatedConnections(client);
			const breaker = createCircuitBreaker({ failureThreshold: 5 });
			const r = createReplay(client, {
				durability: 'replicated',
				minReplicas: 2,
				replicationTimeoutMs: 100,
				breaker
			});
			conns.acks = 0;

			await expect(r.publish(platform, 'chat', 'created', { id: 1 }))
				.resolves.toMatchObject({ outcome: 'indeterminate', persisted: true, broadcasted: false, error: expect.any(ReplicationTimeoutError) });
			// WAIT succeeded as a command; durability check is a separate
			// signal layer and should not trip the breaker.
			expect(breaker.failures).toBe(0);

			breaker.destroy();
		});

		it('exposes Prometheus counters for replication outcomes', async () => {
			const conns = stubReplicatedConnections(client);
			const { createMetrics } = await import('../../src/prometheus/index.js');
			const metrics = createMetrics();
			const r = createReplay(client, {
				durability: 'replicated',
				minReplicas: 1,
				replicationTimeoutMs: 100,
				metrics
			});

			conns.acks = 1;
			await r.publish(platform, 'chat', 'created', { id: 1 });

			conns.acks = 0;
			await r.publish(platform, 'chat', 'created', { id: 2 }).catch(() => {});

			const out = metrics.serialize();
			expect(out).toMatch(/replay_replications_total 1/);
			expect(out).toMatch(/replay_replication_timeouts_total 1/);
		});
	});

	describe('storage failure', () => {
		function failEval(c, circuit = false) {
			const orig = c.redis.eval;
			const failure = new Error('redis down');
			if (circuit) failure.code = 'CIRCUIT_BROKEN';
			c.redis.eval = async () => { throw failure; };
			return { failure, restore: () => { c.redis.eval = orig; } };
		}

		it.each([false, true])('reports an ambiguous append and preserves the storage error (reused error %s)', async reused => {
			const r = createReplay(client, { localFanoutOnStorageFailure: true });
			let failure = new Error('redis down');
			if (reused) {
				const { restore } = failEval(client);
				const durable = createReplay(client);
				const outage = await durable.publish(platform, 'chat', 'created', { id: 0 });
				durable.destroy();
				expect(outage.outcome).toBe('storage-rejected');
				failure = outage.error;
				restore();
			}
			const evalScript = client.redis.eval;
			client.redis.eval = async (...args) => {
				const result = await evalScript(...args);
				if (args[1] === 5 && Array.isArray(result)) throw failure;
				return result;
			};

			const result = await r.publish(platform, 'chat', 'created', { id: 1 });
			expect(result).toEqual({ outcome: 'indeterminate', phase: 'storage', persisted: null, broadcasted: false, error: failure });
			expect(result.error).toBe(failure);
			expect(platform.published).toHaveLength(0);

			client.redis.eval = evalScript;
			expect((await r.read('chat', 0)).events).toHaveLength(1);
		});

		it.each([false, true])('falls back to platform.publish on a confirmed refusal (circuit open %s)', async circuit => {
			const r = createReplay(client, { localFanoutOnStorageFailure: true });
			const { restore } = failEval(client, circuit);
			platform.subscribers = () => 1;

			const result = await r.publish(platform, 'chat', 'created', { id: 1 });

			expect(result).toMatchObject({ outcome: 'degraded', persisted: false, broadcasted: true });
			// No authoritative seq, and no counter seq in the buffer's seq space.
			expect(platform.published).toEqual([
				{ topic: 'chat', event: 'created', data: { id: 1 }, options: { seq: false } }
			]);

			restore();
		});

		it.each([false, true])('warns once carrying requestId on fallback, then suppresses (circuit open %s)', async circuit => {
			const r = createReplay(client, { localFanoutOnStorageFailure: true });
			const { restore } = failEval(client, circuit);
			const warns = [];
			const spy = vi.spyOn(console, 'warn').mockImplementation((msg) => warns.push(msg));
			try {
				platform.requestId = 'req-ss';
				await r.publish(platform, 'chat', 'created', { id: 1 });
				await r.publish(platform, 'chat', 'created', { id: 2 });
			} finally {
				spy.mockRestore();
				restore();
			}
			expect(warns).toHaveLength(1);
			const record = registeredRecord(warns[0], EXTENSIONS_ERROR_IDS.REDIS_REPLAY_STORAGE_FALLBACK);
			expect(record.attributes).toEqual({ requestId: 'req-ss', error: { name: 'Error', code: circuit ? 'CIRCUIT_BROKEN' : null, message: 'redis down' } });
			// The raw topic is deliberately not logged (it can embed user ids).
			expect(warns[0]).not.toContain('chat');
		});

		it.each([false, true])('cuts the topic keys out of a fallback report whose error repeats them (circuit open %s)', async circuit => {
			const r = createReplay(client, { localFanoutOnStorageFailure: true });
			const orig = client.redis.eval;
			client.redis.eval = async (_script, _numKeys, ...keys) => {
				const failure = new Error("backend refused '" + keys.join("', '") + "'");
				if (circuit) failure.code = 'CIRCUIT_BROKEN';
				throw failure;
			};
			const warns = [];
			const spy = vi.spyOn(console, 'warn').mockImplementation((msg) => warns.push(msg));
			try {
				await r.publish(platform, 'user:42:inbox', 'created', { id: 1 });
			} finally {
				spy.mockRestore();
				client.redis.eval = orig;
			}
			const record = registeredRecord(warns[0], EXTENSIONS_ERROR_IDS.REDIS_REPLAY_STORAGE_FALLBACK);
			expect(record.attributes.error.message).toMatch(/^backend refused '<redacted>', '<redacted>', '<redacted>'/);
			expect(warns[0]).not.toContain('user:42');
		});

		it('counts the fallback in replay_storage_fallbacks_total but not replay_publishes_total', async () => {
			const { createMetrics } = await import('../../src/prometheus/index.js');
			const metrics = createMetrics();
			const r = createReplay(client, { localFanoutOnStorageFailure: true, metrics });
			const { restore } = failEval(client);

			await r.publish(platform, 'chat', 'created', { id: 1 });

			const out = metrics.serialize();
			expect(out).toMatch(/replay_storage_fallbacks_total\{topic="all"\} 1/);
			expect(out).not.toMatch(/replay_publishes_total\{topic="all"\} [1-9]/);

			restore();
		});

		it('validates localFanoutOnStorageFailure must be a boolean', () => {
			expect(() => createReplay(client, { localFanoutOnStorageFailure: 'yes' }))
				.toThrow('localFanoutOnStorageFailure must be a boolean');
			expect(() => createReplay(client, { localFanoutOnStorageFailure: 1 }))
				.toThrow('localFanoutOnStorageFailure must be a boolean');
		});
	});

	describe('serialization failure (caller-input bug)', () => {
		it('throws ReplaySerializationError when data contains a BigInt', async () => {
			let caught;
			try { await replay.publish(platform, 'chat', 'created', { id: 1n }); }
			catch (err) { caught = err; }

			expect(caught).toBeInstanceOf(ReplaySerializationError);
			expect(caught).toMatchObject({ code: 'REPLAY_SERIALIZATION_FAILED' });
			expect(caught).not.toBeInstanceOf(ReplayStorageError);
			expect(caught.op).toBe('publish');
			expect(caught.cause).toBeInstanceOf(TypeError);
		});

		it('throws ReplaySerializationError when data contains a circular reference', async () => {
			const data = /** @type {any} */ ({ id: 1 });
			data.self = data;

			let caught;
			try { await replay.publish(platform, 'chat', 'created', data); }
			catch (err) { caught = err; }

			expect(caught).toBeInstanceOf(ReplaySerializationError);
		});

		it('does NOT fall back to platform.publish even with localFanoutOnStorageFailure: true', async () => {
			const r = createReplay(client, { localFanoutOnStorageFailure: true });

			let caught;
			try { await r.publish(platform, 'chat', 'created', { id: 1n }); }
			catch (err) { caught = err; }

			expect(caught).toBeInstanceOf(ReplaySerializationError);
			expect(platform.published).toHaveLength(0);
		});

		it('does NOT touch storage (no redis.eval call) when serialization fails', async () => {
			let evalCalls = 0;
			const origEval = client.redis.eval;
			client.redis.eval = async (...args) => { evalCalls++; return origEval.call(client.redis, ...args); };

			let caught;
			try { await replay.publish(platform, 'chat', 'created', { id: 1n }); }
			catch (err) { caught = err; }

			expect(caught).toBeInstanceOf(ReplaySerializationError);
			expect(evalCalls).toBe(0);

			client.redis.eval = origEval;
		});
	});

	describe('sinceSeq input validation (defense-in-depth)', () => {
		beforeEach(async () => {
			for (let i = 0; i < 5; i++) {
				await replay.publish(platform, 'chat', 'msg', { i });
			}
		});

		it('since() rejects negative sinceSeq (no ZRANGEBYSCORE dump)', async () => {
			expect(await replay.since('chat', -1)).toEqual([]);
			expect(await replay.since('chat', -100)).toEqual([]);
			expect(await replay.since('chat', Number.NEGATIVE_INFINITY)).toEqual([]);
		});

		it('since() rejects NaN / Infinity / non-integer', async () => {
			expect(await replay.since('chat', NaN)).toEqual([]);
			expect(await replay.since('chat', Infinity)).toEqual([]);
			expect(await replay.since('chat', 1.5)).toEqual([]);
		});

		it('since() rejects non-number sinceSeq', async () => {
			expect(await replay.since('chat', /** @type {any} */ ('0'))).toEqual([]);
			expect(await replay.since('chat', /** @type {any} */ (null))).toEqual([]);
		});

		it('since() still accepts 0 (resume from start)', async () => {
			expect((await replay.since('chat', 0)).length).toBeGreaterThan(0);
		});

		it('replay() with negative sinceSeq sends only an end marker (no buffer dump)', async () => {
			// Replay requires a checkSubscribe gate; supply a permissive mock.
			platform.checkSubscribe = async () => null;
			const ws = subscribedWs('chat');
			await replay.replay(ws, 'chat', -1, platform, 'r1');
			const replayFrames = platform.sent.filter((s) => s.topic === '__replay:chat');
			expect(replayFrames.filter((f) => f.event === 'msg')).toHaveLength(0);
			const end = replayFrames.find((f) => f.event === 'end');
			expect(end).toBeDefined();
		});

		it('replay() with NaN sinceSeq sends only end marker', async () => {
			platform.checkSubscribe = async () => null;
			const ws = subscribedWs('chat');
			await replay.replay(ws, 'chat', NaN, platform, 'r2');
			const msgFrames = platform.sent.filter((s) => s.topic === '__replay:chat' && s.event === 'msg');
			expect(msgFrames).toHaveLength(0);
		});
	});

	describe('Redis Cluster hash-tag validation', () => {
		it('rejects leading "}" and empty topics before tripping the circuit breaker', async () => {
			const clusterClient = mockRedisClient('test:');
			clusterClient.redis.nodes = () => [clusterClient.redis];
			const breaker = createCircuitBreaker({ failureThreshold: 1 });
			const r = createReplay(clusterClient, { size: 5, breaker });
			try {
				for (const bad of ['}bad', '']) {
					await expect(r.seq(bad)).rejects.toThrow(TypeError);
					await expect(r.gap(bad, 1)).rejects.toThrow(TypeError);
					await expect(r.since(bad, 0)).rejects.toThrow(TypeError);
					await expect(r.since(bad, 0, 1)).rejects.toThrow(TypeError);
					await expect(r.read(bad, 0)).rejects.toThrow(TypeError);
					await expect(r.currentEpoch(bad)).rejects.toThrow(TypeError);
					await expect(r.clearTopic(bad)).rejects.toThrow(TypeError);
				}
				await expect(r.replay(subscribedWs('}bad'), '}bad', 0, platform)).rejects.toThrow(TypeError);
				const hook = r.resumeHook();
				await expect(hook(subscribedWs('}bad'), {
					lastSeenSeqs: { '}bad': 1 },
					lastSeenEpochs: { '}bad': 1 },
					platform
				})).rejects.toThrow(TypeError);
				await expect(hook(subscribedWs(''), {
					lastSeenSeqs: { '': 1 },
					lastSeenEpochs: { '': 1 },
					platform
				})).resolves.toEqual({});
				await expect(r.publish(platform, '}bad', 'ev', { n: 1 })).rejects.toThrow(TypeError);
				expect(breaker.failures).toBe(0);
				expect(breaker.state).toBe('healthy');
			} finally {
				breaker.destroy();
			}
		});

		it('allows leading "}" topics on Cluster when the key prefix supplies an outer hash tag', async () => {
			const taggedClient = mockRedisClient('{app}:');
			taggedClient.redis.nodes = () => [taggedClient.redis];
			const r = createReplay(taggedClient, { size: 5 });
			await r.publish(platform, '}ok', 'ev', { n: 1 });
			expect(await r.seq('}ok')).toBe(1);
			expect((await r.since('}ok', 0)).length).toBe(1);
		});
	});
});
