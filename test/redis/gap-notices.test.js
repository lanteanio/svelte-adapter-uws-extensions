import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { TEST_PLATFORM_CONTRACT } from 'svelte-adapter-uws/platform-contract';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';
import { captureRegistered } from '../helpers/diagnostic-line.js';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { createReplay } from '../../src/redis/replay.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import {
	createGapNotices,
	GAP_EVENT,
	GAP_HOLD_MS,
	GAP_MIN_SPACING_MS,
	GAP_MAX_JITTER_MS,
	GAP_MAX_LOST_TOPICS,
	GAP_SLICE
} from '../../src/redis/_gap-notices.js';
import { DEACTIVATE_DRAIN_DEADLINE_MS } from '../../src/redis/_relay-queue.js';
import { SUBSCRIBER_RESTORING, SUBSCRIBER_RESTORED } from '../../src/shared/redis-subscriber.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { WS_SUBSCRIPTIONS } from '../../src/shared/ws-subscriptions.js';

let uWS;
try { uWS = (await import('svelte-adapter-uws/internal/native')).default; } catch { uWS = null; }
if (!uWS && process.env.REQUIRE_UWS === '1') throw new Error('uWebSockets.js is required');
const describeUWS = uWS ? describe : describe.skip;

const gaps = (platform) => platform.published.filter((f) => f.event === GAP_EVENT);
const reconnected = (source) => ({ source, reason: 'reconnected' });
const dropped = (source) => ({ source, reason: 'relay-dropped' });

function fakeTime() {
	beforeEach(() => {
		vi.useFakeTimers();
		// The waits are measured on the monotonic clock; run it on the fake one.
		setRuntimeEnv({ clock: { monotonic: () => Date.now() } });
	});
	afterEach(() => {
		resetRuntimeEnv();
		vi.useRealTimers();
	});
}

describe('gap notices', () => {
	fakeTime();

	/** The notices of one bus over a platform double that counts what it is offered. */
	function rig(topics = new Map([['room', 3]])) {
		const published = [];
		const relayed = [];
		const listings = [];
		const offered = new Map();
		const refuse = new Set();
		const platform = {
			subscribers: (topic) => topics.get(topic) ?? 0,
			publish(topic, event, data, options) {
				offered.set(topic, (offered.get(topic) || 0) + 1);
				if (refuse.has(topic)) return false;
				published.push({ topic, event, data, options });
				return true;
			}
		};
		const notices = createGapNotices({
			source: 'test-bus',
			platform: () => platform,
			// The topics with subscribers, as a bus lists them.
			localTopics: (target, everything) => {
				listings.push(everything);
				return [...topics].filter(([, subscribers]) => subscribers > 0);
			},
			relay: (topic, data, jitterMs) => { relayed.push({ topic, data, jitterMs }); }
		});
		return { notices, platform, published, relayed, listings, offered, refuse, topics };
	}

	it('spreads small topics over the worker connection count, up to two seconds', async () => {
		const r = rig(new Map([['small', 1], ['large', 1500]]));
		r.platform.connections = 1000;
		r.notices.lostInbound();
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);
		expect(r.published.map(f => f.options.jitterMs)).toEqual([1000, 1500]);
		r.platform.connections = 3000;
		r.notices.peerLost('small');
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		expect(r.published.at(-1).options.jitterMs).toBe(GAP_MAX_JITTER_MS);
	});

	it('notifies each local topic once delivery is back, on this instance only', async () => {
		const r = rig(new Map([['room', 3], ['board', 5000]]));
		r.notices.lostInbound();
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS - 1);
		expect(r.published).toHaveLength(0);
		await vi.advanceTimersByTimeAsync(1);
		expect(r.published).toEqual([
			{ topic: 'room', event: '__realtime.gap', data: reconnected('test-bus'), options: { relay: false, seq: false, jitterMs: 3 } },
			{ topic: 'board', event: '__realtime.gap', data: reconnected('test-bus'), options: { relay: false, seq: false, jitterMs: GAP_MAX_JITTER_MS } }
		]);
		expect(r.relayed).toHaveLength(0);
		expect(vi.getTimerCount()).toBe(0);
	});

	it('waits for a restore to end, and ignores an end without a start', async () => {
		const r = rig();
		r.notices.restoreEnded();
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		expect(r.published).toHaveLength(0);
		r.notices.restoreStarted();
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		expect(r.published).toHaveLength(0);
		r.notices.restoreEnded();
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);
		expect(r.published).toHaveLength(1);
	});

	it('tells only the named topics of a late activation, whoever else reports them', async () => {
		const r = rig(new Map([['early', 2], ['later', 1], ['peer', 1], ['left', 0]]));
		r.notices.peerLost('early');
		r.notices.startedLate(['early', 'left'], new Set());
		r.notices.peerLost('early');
		r.notices.peerLost('peer');
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);
		expect(r.published.map((f) => [f.topic, f.data])).toEqual([['early', reconnected('test-bus')], ['peer', dropped('test-bus')]]);
		expect(r.listings).toHaveLength(0);
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		expect(r.published).toHaveLength(2);
	});

	it('merges losses into one round and keeps two rounds apart under a reconnect storm', async () => {
		const r = rig();
		r.notices.lostInbound();
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS / 2);
		r.notices.restoreStarted();
		r.notices.restoreEnded();
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS / 2);
		expect(r.published).toHaveLength(1);
		// A subscriber that reconnects twice a second for ten seconds.
		for (let t = 0; t < GAP_MIN_SPACING_MS; t += 500) {
			r.notices.restoreStarted();
			r.notices.restoreEnded();
			await vi.advanceTimersByTimeAsync(500);
		}
		expect(r.published).toHaveLength(2);
		r.notices.lostInbound();
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS - 1);
		expect(r.published).toHaveLength(2);
		await vi.advanceTimersByTimeAsync(1);
		expect(r.published).toHaveLength(3);
	});

	it('does not start a round while a restore that began during the wait is running', async () => {
		const r = rig();
		r.notices.lostInbound();
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS / 2);
		r.notices.restoreStarted();
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		expect(r.published).toHaveLength(0);
		r.notices.restoreEnded();
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);
		expect(r.published).toHaveLength(1);
	});

	it('publishes a large round in slices across timer turns', async () => {
		const topics = new Map();
		for (let i = 0; i < 600; i++) topics.set('room-' + i, 1);
		const r = rig(topics);
		r.notices.lostInbound();
		await vi.advanceTimersToNextTimerAsync();
		expect(r.published).toHaveLength(256);
		await vi.advanceTimersToNextTimerAsync();
		expect(r.published).toHaveLength(512);
		await vi.advanceTimersToNextTimerAsync();
		expect(r.published).toHaveLength(600);
		expect(vi.getTimerCount()).toBe(0);
	});

	it('offers a refused notice again after a backoff', async () => {
		const r = rig(new Map([['room', 2], ['board', 1]]));
		r.refuse.add('room');
		r.notices.lostInbound();
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);
		expect(r.published.map((f) => f.topic)).toEqual(['board']);
		r.refuse.delete('room');
		await vi.advanceTimersByTimeAsync(999);
		expect(r.published).toHaveLength(1);
		await vi.advanceTimersByTimeAsync(1);
		expect(r.published.map((f) => f.topic)).toEqual(['board', 'room']);
		expect(r.offered.get('board')).toBe(1);
		expect(vi.getTimerCount()).toBe(0);
	});

	it('gives a refused notice up after five attempts', async () => {
		const r = rig();
		r.refuse.add('room');
		r.notices.lostInbound();
		// The round, then 1, 2, 4 and 8 seconds after each refusal.
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS + 15000 - 1);
		expect(r.offered.get('room')).toBe(4);
		await vi.advanceTimersByTimeAsync(1);
		expect(r.offered.get('room')).toBe(5);
		expect(vi.getTimerCount()).toBe(0);
		await vi.advanceTimersByTimeAsync(120000);
		expect(r.offered.get('room')).toBe(5);
	});

	it('does not retry a topic whose subscribers left', async () => {
		const r = rig();
		r.refuse.add('room');
		r.notices.lostInbound();
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);
		r.topics.set('room', 0);
		await vi.advanceTimersByTimeAsync(60000);
		expect(r.offered.get('room')).toBe(1);
		expect(vi.getTimerCount()).toBe(0);
	});

	it('replaces the retries of a round with the next round when another loss arrives', async () => {
		const r = rig(new Map([['room', 2], ['board', 1]]));
		r.refuse.add('room');
		r.notices.lostInbound();
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);
		expect(r.published.map((f) => f.topic)).toEqual(['board']);
		r.notices.lostInbound();
		// The retry due after one second yields to a round one spacing after the first.
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS - 1);
		expect(r.offered.get('room')).toBe(1);
		await vi.advanceTimersByTimeAsync(1);
		expect(r.offered.get('room')).toBe(2);
		expect(r.published.map((f) => f.topic)).toEqual(['board', 'board']);
	});

	it.each(['during delivery', 'during the retry delay'])('retains a refused topic when a different peer loss arrives %s', async timing => {
		const r = rig(new Map([['room', 2], ['board', 1]]));
		r.refuse.add('room');
		const publish = r.platform.publish;
		r.platform.publish = (...args) => {
			const result = publish(...args);
			if (timing === 'during delivery' && args[0] === 'room' && result === false) r.notices.peerLost('board');
			return result;
		};
		r.notices.peerLost('room');
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);
		if (timing === 'during the retry delay') r.notices.peerLost('board');
		r.refuse.delete('room');
		r.topics.set('room', 4);
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		expect(r.published.map(f => [f.topic, f.options.jitterMs]).sort()).toEqual([['board', 1], ['room', 4]]);
		expect(r.offered.get('room')).toBe(2);
		expect(vi.getTimerCount()).toBe(0);
	});

	it('preserves the attempt limit for a refused topic through replacement rounds', async () => {
		const r = rig(new Map([['room', 2], ['board', 1]]));
		r.refuse.add('room');
		r.notices.peerLost('room');
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);
		for (let i = 0; i < 6; i++) {
			r.notices.peerLost('board');
			await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		}
		expect(r.offered.get('room')).toBe(5);
		expect(r.published.map(f => f.topic)).toEqual(Array(6).fill('board'));
		expect(vi.getTimerCount()).toBe(0);
	});

	it('publishes nothing while the bus has no platform', async () => {
		let listed = 0;
		const notices = createGapNotices({ source: 'test-bus', platform: () => null, localTopics: () => { listed++; return []; }, relay: () => {} });
		notices.lostInbound();
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		expect(listed).toBe(0);
		expect(vi.getTimerCount()).toBe(0);
	});

	it('does not re-arm outbound retry timers when flushOutbound() re-enters lostOutbound()', () => {
		let flushed = 0;
		const notices = createGapNotices({
			source: 'test-bus',
			platform: () => null,
			localTopics: () => [],
			relay: (topic) => {
				flushed++;
				notices.lostOutbound(topic);
			}
		});
		notices.lostOutbound('chat');
		expect(vi.getTimerCount()).toBe(1);
		notices.flushOutbound();
		expect(flushed).toBe(1);
		expect(vi.getTimerCount()).toBe(0);
	});

	it('owes a topic a peer named one notice, however many peers named it', async () => {
		const r = rig(new Map([['room', 3], ['quiet', 0]]));
		for (let i = 0; i < 5; i++) r.notices.peerLost('room');
		r.notices.peerLost('quiet');
		r.notices.peerLost('__realtime');
		r.notices.peerLost(undefined);
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS - 1);
		expect(r.published).toHaveLength(0);
		r.notices.peerLost('room');
		await vi.advanceTimersByTimeAsync(1);
		// Only the subscribers the topic has here are told, and nothing is listed.
		expect(r.published).toEqual([
			{ topic: 'room', event: '__realtime.gap', data: dropped('test-bus'), options: { relay: false, seq: false, jitterMs: 3 } }
		]);
		expect(r.listings).toEqual([]);
		expect(r.relayed).toHaveLength(0);
		expect(vi.getTimerCount()).toBe(0);
		// A report inside the spacing waits for it.
		r.notices.peerLost('room');
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS - 1);
		expect(r.published).toHaveLength(1);
		await vi.advanceTimersByTimeAsync(1);
		expect(r.published).toHaveLength(2);
	});

	it('gives a topic one notice when it missed frames here and a peer named it', async () => {
		const r = rig(new Map([['room', 3], ['board', 1]]));
		r.notices.peerLost('room');
		r.notices.lostInbound();
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);
		expect(r.published.map((f) => [f.topic, f.data.reason])).toEqual([['room', 'reconnected'], ['board', 'reconnected']]);
		expect(r.listings).toHaveLength(1);
	});

	it('ignores excess peer-named topics past GAP_MAX_LOST_TOPICS instead of sweeping all local topics', async () => {
		const r = rig(new Map([['room', 3], ['board', 1], ['elsewhere-0', 2]]));
		for (let i = 0; i <= GAP_MAX_LOST_TOPICS + 10; i++) r.notices.peerLost('elsewhere-' + i);
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS + 1000);
		// Excess peer names must never trigger a localTopics sweep of unrelated local rooms.
		expect(r.listings).toEqual([]);
		expect(r.published.map((f) => [f.topic, f.data.reason])).toEqual([['elsewhere-0', 'relay-dropped']]);
	});

	it('delivers peer-named notices even while an inbound restore stays unfinished', async () => {
		const r = rig(new Map([['room', 3], ['board', 1]]));
		r.notices.restoreStarted();
		r.notices.peerLost('room');
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);
		expect(r.published).toEqual([
			{ topic: 'room', event: '__realtime.gap', data: dropped('test-bus'), options: { relay: false, seq: false, jitterMs: 3 } }
		]);
		expect(r.listings).toEqual([]);
		// Once the restore finally finishes, the pending inbound sweep still runs after spacing.
		r.notices.restoreEnded();
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		expect(r.listings).toHaveLength(1);
		expect(r.published.slice(1).map((f) => [f.topic, f.data.reason])).toEqual([['room', 'reconnected'], ['board', 'reconnected']]);
	});

	it('gives a named topic the whole window on a platform that cannot count subscribers', async () => {
		const r = rig();
		delete r.platform.subscribers;
		r.notices.peerLost('anywhere');
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);
		expect(r.published).toEqual([
			{ topic: 'anywhere', event: '__realtime.gap', data: dropped('test-bus'), options: { relay: false, seq: false, jitterMs: GAP_MAX_JITTER_MS } }
		]);
	});

	it('remembers the topics whose relay was lost and relays one notice each', async () => {
		const r = rig();
		r.notices.lostOutbound('room');
		r.notices.lostOutbound(['board', 'room']);
		r.notices.lostOutbound([{ topic: 'chat' }, { topic: '__signal:1' }, null, 7]);
		r.notices.lostOutbound('__realtime');
		r.notices.lostOutbound(undefined);
		await vi.advanceTimersByTimeAsync(999);
		expect(r.relayed).toHaveLength(0);
		await vi.advanceTimersByTimeAsync(1);
		expect(r.relayed).toEqual([
			{ topic: 'room', data: dropped('test-bus'), jitterMs: GAP_MAX_JITTER_MS },
			{ topic: 'board', data: dropped('test-bus'), jitterMs: GAP_MAX_JITTER_MS },
			{ topic: 'chat', data: dropped('test-bus'), jitterMs: GAP_MAX_JITTER_MS }
		]);
		// Nothing is delivered on the instance that lost the relay.
		expect(r.published).toHaveLength(0);
		expect(vi.getTimerCount()).toBe(0);
	});

	it('sets no timer for a loss on system topics only', () => {
		const r = rig();
		r.notices.lostOutbound(['__realtime', '__presence:room']);
		expect(vi.getTimerCount()).toBe(0);
	});

	it('retries a notice the relay refused, waiting twice as long each time up to 30 seconds', async () => {
		const attempts = [];
		let refuse = true;
		const notices = createGapNotices({
			source: 'test-bus',
			platform: () => null,
			localTopics: () => [],
			relay: (topic) => {
				attempts.push(Date.now());
				if (refuse) notices.lostOutbound(topic);
			}
		});
		const start = Date.now();
		notices.lostOutbound('room');
		await vi.advanceTimersByTimeAsync(120000);
		expect(attempts.map((at) => at - start)).toEqual([1000, 3000, 7000, 15000, 31000, 61000, 91000]);
		// A relay that succeeds while a notice still waits does not shorten the wait.
		refuse = false;
		notices.relayed();
		await vi.advanceTimersByTimeAsync(1000);
		expect(attempts).toHaveLength(8);
		expect(vi.getTimerCount()).toBe(0);
		// With nothing left to send, a relay that succeeds re-arms the first delay.
		notices.relayed();
		const again = Date.now();
		notices.lostOutbound('room');
		await vi.advanceTimersByTimeAsync(1000);
		expect(attempts).toHaveLength(9);
		expect(attempts[8] - again).toBe(1000);
	});

	it('remembers a bounded number of topics', async () => {
		const r = rig();
		for (let i = 0; i < GAP_MAX_LOST_TOPICS + 100; i++) r.notices.lostOutbound('room-' + i);
		await vi.advanceTimersByTimeAsync(1000);
		expect(r.relayed).toHaveLength(GAP_MAX_LOST_TOPICS);
	});

	it('a relay that throws for one topic does not stop the others', async () => {
		const relayed = [];
		const notices = createGapNotices({
			source: 'test-bus',
			platform: () => null,
			localTopics: () => [],
			relay: (topic) => {
				if (topic === 'bad') throw new Error('no channel');
				relayed.push(topic);
			}
		});
		notices.lostOutbound(['bad', 'room']);
		await vi.advanceTimersByTimeAsync(1000);
		expect(relayed).toEqual(['room']);
	});

	it('stop() drops what is pending and leaves no timer', async () => {
		const r = rig();
		r.notices.lostInbound();
		r.notices.lostOutbound('room');
		expect(vi.getTimerCount()).toBe(2);
		r.notices.stop();
		expect(vi.getTimerCount()).toBe(0);
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS * 3);
		expect(r.published).toHaveLength(0);
		expect(r.relayed).toHaveLength(0);
	});

	it('stop() ends a round between two of its slices', async () => {
		const topics = new Map();
		for (let i = 0; i < 600; i++) topics.set('room-' + i, 1);
		const r = rig(topics);
		r.notices.lostInbound();
		await vi.advanceTimersToNextTimerAsync();
		expect(r.published).toHaveLength(256);
		r.notices.stop();
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		expect(r.published).toHaveLength(256);
	});
});

describe('gap relay lifecycle', () => {
	fakeTime();
	it.each([['pubsub', createPubSubBus, 'publish'], ['sharded', createShardedBus, 'spublish']])(
		'%s ignores a late relay failure after deactivation and reactivation', async (_name, factory, command) => {
			const client = mockRedisClient(), platform = mockPlatform();
			const bus = factory(client);
			await bus.activate(platform);
			const pending = Promise.withResolvers();
			const send = vi.spyOn(client.redis, command).mockImplementationOnce(() => pending.promise);
			try {
				bus.wrap(platform).publish('old-topic', 'changed', 1);
				await vi.advanceTimersByTimeAsync(5);
				expect(send).toHaveBeenCalledTimes(1);
				const deactivating = bus.deactivate();
				await vi.advanceTimersByTimeAsync(DEACTIVATE_DRAIN_DEADLINE_MS);
				await deactivating;
				await bus.activate(platform);
				const callsAfterReactivate = send.mock.calls.length;
				pending.reject(new Error('old checkout lost'));
				await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
				expect(send).toHaveBeenCalledTimes(callsAfterReactivate);
			} finally {
				send.mockRestore();
				await bus.deactivate();
			}
		}
	);
});

describe('relayed events named like a gap notice', () => {
	fakeTime();
	it.each([['pubsub', createPubSubBus, 'redis-pubsub'], ['sharded', createShardedBus, 'redis-sharded-pubsub']])(
		'%s merges only a valid unnumbered notice of its own source', async (_name, factory, source) => {
			const client = mockRedisClient();
			const [a, b] = [mockPlatform(), mockPlatform()];
			const [peer, bus] = [factory(client), factory(client)];
			await peer.activate(a);
			await bus.activate(b);
			await bus.follow?.('orders');
			b.subscribe(mockWs({}), 'orders');
			const orders = peer.wrap(a);
			const event = GAP_EVENT;
			try {
				orders.publish('orders', event, { source, amt: 43 }, { seq: 43 });
				orders.publishBatched([{ topic: 'orders', event, data: { source, amt: 44 }, options: { seq: 44 } }]);
				orders.publish('orders', event, { source, amt: 45 });
				orders.publish('orders', event, { source, reason: 7 }, { seq: false });
				await vi.advanceTimersByTimeAsync(5);
				const seen = () => b.published.map(({ data, options }) => [data, options.seq]);
				const delivered = [[{ source, amt: 43 }, 43], [{ source, amt: 44 }, 44], [{ source, amt: 45 }, undefined], [{ source, reason: 7 }, false]];
				expect(seen()).toEqual(delivered);
				await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
				expect(seen()).toEqual(delivered);
				orders.publish('orders', event, { source, amt: 46 }, { seq: false });
				await vi.advanceTimersByTimeAsync(5);
				expect(seen()).toEqual(delivered);
				await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);
				expect(seen()).toEqual([...delivered, [{ source, reason: 'relay-dropped' }, false]]);
			} finally {
				await peer.deactivate();
				await bus.deactivate();
			}
		}
	);
});

describe('notices of the replay stores of other servers', () => {
	fakeTime();
	it.each([['pubsub', createPubSubBus], ['sharded', createShardedBus]])('%s has a page load once for the losses of four servers', async (_name, factory) => {
		const client = mockRedisClient(), viewer = mockPlatform(), bus = factory(client), servers = [];
		await bus.activate(viewer);
		await bus.follow?.('orders');
		viewer.subscribe(mockWs({}), 'orders');
		for (let i = 0; i < 4; i++) {
			const platform = mockPlatform(), peer = factory(client), replay = createReplay(client);
			await peer.activate(platform);
			servers.push({ peer, replay, platform: peer.wrap(platform) });
		}
		try {
			for (const { replay, platform } of servers) {
				await expect(replay.publish(platform, 'orders', 'add', 1n)).rejects.toMatchObject({ code: 'REPLAY_SERIALIZATION_FAILED' });
				await vi.advanceTimersByTimeAsync(200);
			}
			await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS - 1000);
			expect(viewer.published).toEqual([expect.objectContaining({ topic: 'orders', event: GAP_EVENT,
				data: { source: 'replay', reason: 'publish-incomplete' }, options: expect.objectContaining({ relay: false, seq: false }) })]);
		} finally {
			for (const { peer, replay } of servers) { replay.destroy(); await peer.deactivate(); }
			await bus.deactivate();
		}
	});
});

describe('pubsub bus gap notices', () => {
	fakeTime();
	let client;
	const cleanups = [];
	beforeEach(() => { client = mockRedisClient(); });
	afterEach(async () => { while (cleanups.length) await cleanups.pop()(); });
	const tick = () => vi.advanceTimersByTimeAsync(5);

	/** A mock platform with local connections: sendTo walks them and subscribers counts them, as the adapter's do. */
	function connectedPlatform() {
		const p = mockPlatform();
		const sockets = [];
		p.sendTo = (filter) => {
			let matched = 0;
			for (const ws of sockets) if (filter(ws.getUserData())) matched++;
			return matched;
		};
		p.subscribers = (topic) => sockets.filter((ws) => ws.isSubscribed(topic)).length;
		p.connect = (...topics) => {
			const ws = mockWs({});
			sockets.push(ws);
			for (const topic of topics) p.subscribe(ws, topic);
			return ws;
		};
		return p;
	}

	async function instance(options = {}, source = client) {
		const p = connectedPlatform();
		const subs = [];
		const opened = { ...source, duplicate: (o) => { const dup = source.duplicate(o); subs.push(dup); return dup; } };
		const bus = createPubSubBus(opened, options);
		await bus.activate(p);
		cleanups.push(() => bus.deactivate());
		return { platform: p, bus, wrapped: bus.wrap(p), subscriber: () => subs[subs.length - 1] };
	}

	/** Every envelope published on the bus channel from now on. */
	function captureEnvelopes() {
		const envelopes = [];
		const publish = client.redis.publish;
		client.redis.publish = async function (channel, message) {
			envelopes.push(JSON.parse(message));
			return publish.call(this, channel, message);
		};
		cleanups.push(() => { client.redis.publish = publish; });
		return envelopes;
	}

	it('notifies every application topic its connections hold once the subscriber restored its channel', async () => {
		const a = await instance();
		const b = await instance();
		a.platform.connect('room', 'board', '__realtime');
		a.platform.connect('room');
		a.platform.connect();
		b.platform.connect('room');
		const envelopes = captureEnvelopes();
		a.subscriber()._listeners.get(SUBSCRIBER_RESTORING)();
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		expect(gaps(a.platform)).toHaveLength(0);
		a.subscriber()._listeners.get(SUBSCRIBER_RESTORED)();
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS - 1);
		expect(gaps(a.platform)).toHaveLength(0);
		await vi.advanceTimersByTimeAsync(1);
		expect(gaps(a.platform)).toEqual([
			{ topic: 'room', event: '__realtime.gap', data: reconnected('redis-pubsub'), options: { relay: false, seq: false, jitterMs: 2 } },
			{ topic: 'board', event: '__realtime.gap', data: reconnected('redis-pubsub'), options: { relay: false, seq: false, jitterMs: 1 } }
		]);
		// This instance's loss only: nothing goes to Redis, and the peer is not told.
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		expect(envelopes).toHaveLength(0);
		expect(gaps(b.platform)).toHaveLength(0);
	});

	it('notifies after an activation that failed and then succeeded', async () => {
		const sink = captureRegistered();
		cleanups.push(() => sink.stop());
		const failing = mockRedisClient();
		const original = failing.duplicate.bind(failing);
		let refusals = 1;
		failing.duplicate = (o) => {
			const dup = original(o);
			const subscribe = dup.subscribe.bind(dup);
			dup.subscribe = async (...channels) => {
				if (refusals > 0) { refusals--; throw new Error('connection lost'); }
				return subscribe(...channels);
			};
			return dup;
		};
		const p = connectedPlatform();
		p.connect('room');
		const bus = createPubSubBus(failing);
		cleanups.push(() => bus.deactivate());
		await expect(bus.activate(p)).rejects.toThrow('connection lost');
		await bus.activate(p);
		expect(gaps(p)).toHaveLength(0);
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);
		expect(gaps(p).map((f) => f.topic)).toEqual(['room']);
	});

	/** Activate a fresh bus over `p`. */
	async function activateLate(p, options) {
		const bus = createPubSubBus(client, options);
		cleanups.push(() => bus.deactivate());
		await bus.activate(p);
		return bus;
	}

	it('notifies the topics connections held when a first activation came late, once', async () => {
		const p = connectedPlatform();
		p.connect('room', 'board', '__realtime');
		p.connect('room');
		p.connect('left').unsubscribe('left');
		await activateLate(p);
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS / 2);
		p.connect('later');
		expect(gaps(p)).toHaveLength(0);
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS / 2);
		expect(gaps(p)).toEqual([
			{ topic: 'room', event: '__realtime.gap', data: reconnected('redis-pubsub'), options: { relay: false, seq: false, jitterMs: 2 } },
			{ topic: 'board', event: '__realtime.gap', data: reconnected('redis-pubsub'), options: { relay: false, seq: false, jitterMs: 1 } }
		]);
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS * 2);
		expect(gaps(p)).toHaveLength(2);
	});

	it('notifies once when a bus is closed and activated again while another one runs', async () => {
		const p = connectedPlatform();
		await activateLate(p);
		const bus = await activateLate(p, { channel: 'second' });
		p.connect('room');
		for (let runs = 1; runs < 4; runs++) {
			await bus.deactivate();
			await bus.activate(Object.create(p));
			await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
			expect(gaps(p).map((f) => f.topic)).toEqual(Array(runs).fill('room'));
		}
	});

	it('raises nothing for connections that subscribe after the first activation', async () => {
		const p = connectedPlatform();
		p.connect();
		p.connect('__realtime');
		const bus = await activateLate(p);
		p.connect('room');
		await bus.activate(p);
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		expect(p.published).toEqual([]);
	});

	it('notifies the connections that stayed while the bus was deactivated', async () => {
		const p = connectedPlatform();
		const bus = await activateLate(p);
		p.connect('room');
		await bus.deactivate();
		await bus.activate(p);
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);
		expect(gaps(p).map((f) => f.topic)).toEqual(['room']);
	});

	it('waits for the channel when it is lost within the second after a late first activation', async () => {
		const p = connectedPlatform();
		p.connect('room');
		const opened = vi.spyOn(client, 'duplicate');
		await activateLate(p);
		const subscriber = opened.mock.results[0].value;
		subscriber._listeners.get(SUBSCRIBER_RESTORING)();
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS * 2);
		expect(gaps(p)).toHaveLength(0);
		subscriber._listeners.get(SUBSCRIBER_RESTORED)();
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);
		expect(gaps(p).map((f) => f.topic)).toEqual(['room']);
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS * 2);
		expect(gaps(p)).toHaveLength(1);
	});

	it.each([['a held topic', ['room'], 1], ['only the system channel', ['__realtime'], 0]])('asks for a refetch after a late first activation with %s', async (_name, topics, count) => {
		const breaker = createCircuitBreaker();
		cleanups.push(() => breaker.destroy());
		const p = connectedPlatform();
		p.connect(...topics);
		await activateLate(p, { breaker });
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		expect(p.published.filter((f) => f.event === 'recovered').map((f) => f.data.recovery)).toEqual(Array(count).fill({ refetch: true }));
		expect(gaps(p)).toHaveLength(count);
	});

	it('leaves everybody alone when a bus is added while another one runs', async () => {
		const p = connectedPlatform();
		for (let i = 0; i < 5; i++) {
			// As in a message hook: each connection has its own copy, some wrapped.
			p.connect('tenant-' + i);
			const bus = createPubSubBus(client, { channel: 'tenant-' + i });
			cleanups.push(() => bus.deactivate());
			await bus.activate(i % 2 ? Object.create(p) : bus.wrap(Object.create(p)));
			await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		}
		expect(gaps(p).map((f) => f.topic)).toEqual(['tenant-0']);
	});

	it.each([['together', 0], ['one after the other', GAP_HOLD_MS * 3]])('notifies for two buses that start %s during init', async (_name, betweenMs) => {
		const p = connectedPlatform();
		p.ready = false;
		p.connect('room');
		const a = createPubSubBus(client), b = createPubSubBus(client, { channel: 'second' });
		cleanups.push(() => a.deactivate(), () => b.deactivate());
		const first = a.activate(p);
		if (betweenMs) await vi.advanceTimersByTimeAsync(betweenMs);
		await Promise.all([first, b.activate(p)]);
		p.ready = true;
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		// Started together, one notice comes after both and covers both.
		expect(gaps(p).map((f) => f.topic)).toEqual(betweenMs ? ['room', 'room'] : ['room']);
	});

	it.each([[0, 1], [1, 0]])('still notifies when one of two buses that start together is closed at once (%i)', async (closed, stays) => {
		const p = connectedPlatform();
		p.ready = false;
		p.connect('room');
		const buses = [createPubSubBus(client), createPubSubBus(client, { channel: 'second' })];
		cleanups.push(() => buses[stays].deactivate());
		await Promise.all(buses.map((bus) => bus.activate(p)));
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS / 2);
		await buses[closed].deactivate();
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		expect(gaps(p).map((f) => f.topic)).toEqual(['room']);
	});

	it('notifies when a bus takes the place of one that was closed', async () => {
		const p = connectedPlatform();
		const first = await activateLate(p);
		p.connect('room');
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		expect(gaps(p)).toEqual([]);
		await first.deactivate();
		await activateLate(p);
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		expect(gaps(p).map((f) => f.topic)).toEqual(['room']);
	});

	it('keeps the notice of a peer when the late start names as many topics as it can', async () => {
		const p = connectedPlatform();
		p.connect(...Array.from({ length: GAP_MAX_LOST_TOPICS }, (_, i) => 'room-' + i));
		await activateLate(p);
		// Listed in slices, with the event loop free in between.
		await vi.advanceTimersByTimeAsync(100);
		p.connect('later');
		await client.redis.publish('uws:pubsub', JSON.stringify({ instanceId: 'peer', topic: 'later', event: '__realtime.gap', data: { source: 'redis-pubsub', reason: 'relay-dropped' }, s: false }));
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		expect(gaps(p)).toHaveLength(GAP_MAX_LOST_TOPICS + 1);
		expect(gaps(p).filter((f) => f.topic === 'later').map((f) => f.data.reason)).toEqual(['relay-dropped']);
	});

	it('lists the topics of a late start in slices, and stops when the bus is closed', async () => {
		const p = connectedPlatform();
		p.connect(...Array.from({ length: GAP_SLICE * 4 }, (_, i) => 'room-' + i));
		const count = vi.spyOn(p, 'subscribers');
		const bus = await activateLate(p);
		expect(count.mock.calls.length).toBeLessThanOrEqual(GAP_SLICE);
		await bus.deactivate();
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		expect(count.mock.calls.length).toBeLessThanOrEqual(GAP_SLICE);
		expect(gaps(p)).toEqual([]);
	});

	it('tells every topic when connections hold more than a round can name', async () => {
		const p = connectedPlatform();
		p.connect(...Array.from({ length: GAP_MAX_LOST_TOPICS + 1 }, (_, i) => 'room-' + i));
		await activateLate(p);
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		expect(gaps(p)).toHaveLength(GAP_MAX_LOST_TOPICS + 1);
	});

	it('activates although the platform refuses to list its connections', async () => {
		const p = connectedPlatform();
		p.sendTo = () => { throw new Error('refused'); };
		const bus = await activateLate(p);
		await client.redis.publish('uws:pubsub', JSON.stringify({ instanceId: 'peer', topic: 'chat', event: 'msg', data: 1 }));
		expect(p.published.map((f) => f.topic)).toEqual(['chat']);
		await bus.deactivate();
	});

	it('raises nothing on a first activation or for a platform that cannot list its connections', async () => {
		const p = mockPlatform();
		const subs = [];
		const bus = createPubSubBus({ ...client, duplicate: (o) => { const dup = client.duplicate(o); subs.push(dup); return dup; } });
		await bus.activate(p);
		cleanups.push(() => bus.deactivate());
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		subs.at(-1)._listeners.get(SUBSCRIBER_RESTORING)();
		subs.at(-1)._listeners.get(SUBSCRIBER_RESTORED)();
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		expect(p.published).toEqual([]);
	});

	it('leaves no timer behind on deactivate', async () => {
		const a = await instance();
		a.platform.connect('room');
		a.subscriber()._listeners.get(SUBSCRIBER_RESTORING)();
		a.subscriber()._listeners.get(SUBSCRIBER_RESTORED)();
		await a.bus.deactivate();
		expect(vi.getTimerCount()).toBe(0);
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		expect(gaps(a.platform)).toHaveLength(0);
	});

	it('relays a notice for a topic whose relay Redis did not take, and delivers none of it locally', async () => {
		const a = await instance();
		const b = await instance();
		const c = await instance();
		a.platform.connect('chat');
		b.platform.connect('chat');
		b.platform.connect('chat');
		c.platform.connect('other');
		const publish = client.redis.publish;
		client.redis.publish = async () => { throw new Error('connection lost'); };
		a.wrapped.publish('chat', 'msg', { n: 1 });
		await tick();
		client.redis.publish = publish;
		const envelopes = captureEnvelopes();
		await vi.advanceTimersByTimeAsync(1000);
		expect(envelopes).toEqual([
			{ instanceId: expect.any(String), topic: 'chat', event: '__realtime.gap', data: dropped('redis-pubsub'), s: false, j: 2000 }
		]);
		// The receiving instance holds it for its own round of notices.
		expect(gaps(b.platform)).toHaveLength(0);
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);
		expect(gaps(b.platform)).toEqual([
			{ topic: 'chat', event: '__realtime.gap', data: dropped('redis-pubsub'), options: { relay: false, seq: false, jitterMs: 2 } }
		]);
		// Not where the relay was lost, and not where the topic has no subscriber.
		expect(gaps(a.platform)).toHaveLength(0);
		expect(gaps(c.platform)).toHaveLength(0);
		// The peers relayed nothing in turn.
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS * 4);
		expect(envelopes).toHaveLength(1);
	});

	it('gives the subscribers of a topic one notice when several instances could not relay it', async () => {
		const senders = [await instance(), await instance(), await instance()];
		const b = await instance();
		b.platform.connect('chat');
		const publish = client.redis.publish;
		client.redis.publish = async () => { throw new Error('connection lost'); };
		for (const sender of senders) sender.wrapped.publish('chat', 'msg', 1);
		await tick();
		client.redis.publish = publish;
		const envelopes = captureEnvelopes();
		await vi.advanceTimersByTimeAsync(1000 + GAP_HOLD_MS);
		expect(envelopes).toHaveLength(3);
		expect(gaps(b.platform)).toHaveLength(1);
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS * 2);
		expect(gaps(b.platform)).toHaveLength(1);
	});

	it('delivers a gap notice of another source as it came', async () => {
		const b = await instance();
		b.platform.connect('chat');
		await client.redis.publish('uws:pubsub', JSON.stringify({
			instanceId: 'peer', topic: 'chat', event: '__realtime.gap', data: { source: 'database-notify', reason: 'reconnected' }, s: false, j: 500
		}));
		expect(gaps(b.platform)).toEqual([
			{ topic: 'chat', event: '__realtime.gap', data: { source: 'database-notify', reason: 'reconnected' }, options: { relay: false, seq: false, jitterMs: 500 } }
		]);
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		expect(gaps(b.platform)).toHaveLength(1);
	});

	it('names every topic of a batch whose relay failed', async () => {
		const a = await instance();
		const b = await instance();
		b.platform.connect('room', 'board', 'local');
		const publish = client.redis.publish;
		client.redis.publish = async () => { throw new Error('connection lost'); };
		a.wrapped.publishBatched([
			{ topic: 'room', event: 'msg', data: 1 },
			{ topic: 'board', event: 'msg', data: 2 },
			{ topic: 'local', event: 'msg', data: 3, options: { relay: false } }
		]);
		await tick();
		client.redis.publish = publish;
		await vi.advanceTimersByTimeAsync(1000 + GAP_HOLD_MS);
		expect(gaps(b.platform).map((f) => f.topic)).toEqual(['room', 'board']);
	});

	it('keeps a notice until the open breaker lets a relay through', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 1 });
		cleanups.push(() => breaker.destroy());
		const a = await instance({ breaker });
		const b = await instance();
		b.platform.connect('chat');
		breaker.failure();
		a.wrapped.publish('chat', 'msg', 1);
		await tick();
		// Still open at the first attempt: the notice waits twice as long.
		await vi.advanceTimersByTimeAsync(1000 + GAP_HOLD_MS);
		expect(gaps(b.platform)).toHaveLength(0);
		breaker.reset();
		await vi.advanceTimersByTimeAsync(1000 + GAP_HOLD_MS);
		expect(gaps(b.platform).map((f) => f.topic)).toEqual(['chat']);
	});

	it('raises a notice for an envelope over the size bound, and none for a batch refused whole', async () => {
		const sink = captureRegistered();
		cleanups.push(() => sink.stop());
		const a = await instance({ maxEnvelopeBytes: 512 });
		const b = await instance({ maxEnvelopeBytes: 512 });
		b.platform.connect('chat', 'room');
		a.wrapped.publish('chat', 'msg', 'x'.repeat(2048));
		expect(() => a.wrapped.publishBatched([{ topic: 'room', event: 'msg', data: 'x'.repeat(2048) }])).toThrow(RangeError);
		await vi.advanceTimersByTimeAsync(1005 + GAP_HOLD_MS);
		expect(gaps(b.platform).map((f) => f.topic)).toEqual(['chat']);
	});

	it('flushes pending outbound losses best-effort on deactivate()', async () => {
		const a = await instance();
		const b = await instance();
		b.platform.connect('chat');
		const publish = client.redis.publish;
		client.redis.publish = async () => { throw new Error('connection lost'); };
		a.wrapped.publish('chat', 'msg', 1);
		await tick();
		client.redis.publish = publish;
		await a.bus.deactivate();
		// Deactivate flushed the pending outbound notice immediately before stopping.
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);
		expect(gaps(b.platform).map((f) => [f.topic, f.data])).toEqual([['chat', dropped('redis-pubsub')]]);
	});

	it('bounds both subscription iteration and delivery in each timer turn', async () => {
		const a = await instance();
		const ws = a.platform.connect(...Array.from({ length: 600 }, (_, i) => 'room-' + i));
		const subscriptions = ws.getUserData()[WS_SUBSCRIPTIONS];
		let visited = 0;
		vi.spyOn(subscriptions, Symbol.iterator).mockImplementation(function* () {
			for (const topic of this.values()) {
				visited++;
				yield topic;
			}
		});
		a.subscriber()._listeners.get(SUBSCRIBER_RESTORING)();
		a.subscriber()._listeners.get(SUBSCRIBER_RESTORED)();
		await vi.advanceTimersToNextTimerAsync();
		expect(visited).toBe(256);
		expect(gaps(a.platform)).toHaveLength(256);
		await vi.advanceTimersToNextTimerAsync();
		expect(visited).toBe(512);
		expect(gaps(a.platform)).toHaveLength(512);
		await vi.advanceTimersToNextTimerAsync();
		expect(visited).toBe(600);
		expect(gaps(a.platform)).toHaveLength(600);
		expect(vi.getTimerCount()).toBe(0);
	});
});

describe('sharded bus gap notices', () => {
	fakeTime();
	let client;
	const cleanups = [];
	beforeEach(() => { client = mockRedisClient(); });
	afterEach(async () => { while (cleanups.length) await cleanups.pop()(); });
	const tick = () => vi.advanceTimersByTimeAsync(5);

	async function instance(options = {}) {
		const p = mockPlatform();
		const counts = new Map();
		p.subscribers = (topic) => counts.get(topic) || 0;
		const subs = [];
		const opened = { ...client, duplicate: (o) => { const dup = client.duplicate(o); subs.push(dup); return dup; } };
		const bus = createShardedBus(opened, options);
		await bus.activate(p);
		await tick();
		cleanups.push(() => bus.deactivate());
		return { platform: p, counts, bus, wrapped: bus.wrap(p), subscriber: () => subs[subs.length - 1] };
	}

	it('notifies the followed topics that have subscribers once the subscriber restored its channels', async () => {
		const a = await instance();
		await a.bus.follow('room');
		await a.bus.follow('board');
		await a.bus.follow('quiet');
		a.counts.set('room', 4);
		a.counts.set('board', 1);
		// Subscribed to, but not followed: this bus carries nothing for it.
		a.counts.set('other', 9);
		a.subscriber()._listeners.get(SUBSCRIBER_RESTORING)();
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		expect(gaps(a.platform)).toHaveLength(0);
		a.subscriber()._listeners.get(SUBSCRIBER_RESTORED)();
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);
		expect(gaps(a.platform)).toEqual([
			{ topic: 'room', event: '__realtime.gap', data: reconnected('redis-sharded-pubsub'), options: { relay: false, seq: false, jitterMs: 4 } },
			{ topic: 'board', event: '__realtime.gap', data: reconnected('redis-sharded-pubsub'), options: { relay: false, seq: false, jitterMs: 1 } }
		]);
	});

	it('notifies the topics on the channels a cluster reconciliation subscribed again', async () => {
		const source = mockRedisClient();
		const node = source.redis.duplicate();
		const slots = [[0, 16383, ['127.0.0.1', 6379, 'master']]];
		node.cluster = async (cmd) => (cmd === 'MYID' ? 'master' : slots);
		source.redis.nodes = () => [node];
		source.redis.cluster = node.cluster;
		source.redis.refreshSlotsCache = (cb) => cb?.();
		const subscribers = [];
		const duplicate = node.duplicate.bind(node);
		node.duplicate = (...args) => {
			const sub = duplicate(...args);
			sub.status = 'ready';
			sub.condition = { subscriber: { channels: () => [...sub._shardedChannels] } };
			subscribers.push(sub);
			return sub;
		};
		const p = mockPlatform();
		p.subscribers = (topic) => (topic === 'room' ? 3 : 0);
		const bus = createShardedBus(source);
		cleanups.push(() => bus.deactivate());
		await bus.activate(p);
		await tick();
		await bus.follow('room');
		await bus.follow('quiet');
		expect(subscribers).toHaveLength(1);
		subscribers[0].status = 'end';
		subscribers[0]._shardedChannels.clear();
		subscribers[0]._listeners.get('end')();
		for (let i = 0; i < 10; i++) await tick();
		expect(subscribers.at(-1)._shardedChannels.has('uws:sharded:room')).toBe(true);
		expect(gaps(p)).toHaveLength(0);
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);
		expect(gaps(p)).toEqual([
			{ topic: 'room', event: '__realtime.gap', data: reconnected('redis-sharded-pubsub'), options: { relay: false, seq: false, jitterMs: 3 } }
		]);
	});

	it('relays a notice on the shard channel of a topic whose relay failed', async () => {
		const a = await instance();
		const b = await instance();
		const c = await instance();
		await b.bus.follow('chat');
		await c.bus.follow('other');
		a.counts.set('chat', 1);
		b.counts.set('chat', 5);
		c.counts.set('other', 1);
		const spublish = client.redis.spublish;
		client.redis.spublish = async () => { throw new Error('connection lost'); };
		a.wrapped.publish('chat', 'msg', 1);
		await tick();
		client.redis.spublish = spublish;
		await vi.advanceTimersByTimeAsync(1000);
		// The receiving instance holds it for its own round of notices.
		expect(gaps(b.platform)).toHaveLength(0);
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);
		expect(gaps(b.platform)).toEqual([
			{ topic: 'chat', event: '__realtime.gap', data: dropped('redis-sharded-pubsub'), options: { relay: false, seq: false, jitterMs: 5 } }
		]);
		expect(gaps(c.platform)).toHaveLength(0);
		expect(gaps(a.platform)).toHaveLength(0);
	});

	it('leaves no timer behind on deactivate', async () => {
		const a = await instance();
		await a.bus.follow('room');
		a.counts.set('room', 1);
		a.subscriber()._listeners.get(SUBSCRIBER_RESTORING)();
		a.subscriber()._listeners.get(SUBSCRIBER_RESTORED)();
		const spublish = client.redis.spublish;
		client.redis.spublish = async () => { throw new Error('connection lost'); };
		cleanups.push(() => { client.redis.spublish = spublish; });
		a.wrapped.publish('room', 'msg', 1);
		await tick();
		await a.bus.deactivate();
		expect(vi.getTimerCount()).toBe(0);
	});

	it('flushes pending outbound losses best-effort on deactivate()', async () => {
		const a = await instance();
		const b = await instance();
		await b.bus.follow('chat');
		b.counts.set('chat', 2);
		const spublish = client.redis.spublish;
		client.redis.spublish = async () => { throw new Error('connection lost'); };
		a.wrapped.publish('chat', 'msg', 1);
		await tick();
		client.redis.spublish = spublish;
		await a.bus.deactivate();
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);
		expect(gaps(b.platform).map((f) => [f.topic, f.data])).toEqual([['chat', dropped('redis-sharded-pubsub')]]);
	});

	it('notifies restored channels even when another cluster channel resubscribe is permanently refused', async () => {
		const sink = captureRegistered();
		cleanups.push(() => sink.stop());
		const source = mockRedisClient();
		const node = source.redis.duplicate();
		const slots = [[0, 16383, ['127.0.0.1', 6379, 'master']]];
		node.cluster = async (cmd) => (cmd === 'MYID' ? 'master' : slots);
		source.redis.nodes = () => [node];
		source.redis.cluster = node.cluster;
		source.redis.refreshSlotsCache = (cb) => cb?.();
		let refuseDenied = false;
		const subscribers = [];
		const duplicate = node.duplicate.bind(node);
		node.duplicate = (...args) => {
			const sub = duplicate(...args);
			sub.status = 'ready';
			sub.condition = { subscriber: { channels: () => [...sub._shardedChannels] } };
			const origSsub = sub.ssubscribe.bind(sub);
			sub.ssubscribe = async (...channels) => {
				if (refuseDenied && channels.includes('uws:sharded:denied')) throw new Error('NOPERM');
				return origSsub(...channels);
			};
			subscribers.push(sub);
			return sub;
		};
		const p = mockPlatform();
		let subscriberChecks = 0;
		p.subscribers = (topic) => {
			subscriberChecks++;
			return topic === 'good' || topic === 'denied' ? 2 : 0;
		};
		const bus = createShardedBus(source);
		cleanups.push(() => bus.deactivate());
		await bus.activate(p);
		await tick();
		await bus.follow('good');
		await bus.follow('denied');

		refuseDenied = true;
		subscribers[0].status = 'end';
		subscribers[0]._shardedChannels.clear();
		subscribers[0]._listeners.get('end')();
		for (let i = 0; i < 10; i++) await tick();
		// Even though `denied` failed permanently, `good` restored and gets notified.
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);
		expect(gaps(p).map((f) => [f.topic, f.data])).toEqual([['good', reconnected('redis-sharded-pubsub')]]);
		// Subsequent reconcile retries that restore zero channels must not sweep
		// local subscribers repeatedly.
		const checksAfterRestore = subscriberChecks;
		await vi.advanceTimersByTimeAsync(15000);
		expect(subscriberChecks).toBe(checksAfterRestore);
	});
});

describeUWS('gap notices on the adapter test server', () => {
	const cleanups = [];
	afterEach(async () => {
		try {
			for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
		} finally {
			resetRuntimeEnv();
		}
	});

	async function connect(url, topic) {
		const { WebSocket } = await import('ws');
		const ws = new WebSocket(url);
		const frames = [];
		ws.on('message', (raw, isBinary) => {
			if (isBinary) return;
			try { frames.push(JSON.parse(raw.toString())); } catch { /* not JSON */ }
		});
		await new Promise((resolve, reject) => {
			ws.once('open', resolve);
			ws.once('error', reject);
		});
		cleanups.push(() => ws.terminate());
		if (topic) {
			ws.send(JSON.stringify({ type: 'subscribe', topic, ref: 1 }));
			await expect.poll(() => frames.find((m) => m.ref === 1), { timeout: 3000 }).toMatchObject({ type: 'subscribed' });
		}
		return frames;
	}

	it('gives each subscribed client the notice the realtime client reads, on its own topic', async () => {
		// The hold before a round, shortened; every other timer keeps its delay.
		setRuntimeEnv({ timers: { set: (cb, ms, ...args) => setTimeout(cb, Math.abs(ms - GAP_HOLD_MS) < 1 ? 10 : ms, ...args) } });
		const redis = mockRedisClient('gap-server:');
		const subs = [];
		const bus = createPubSubBus({ ...redis, duplicate: (o) => { const dup = redis.duplicate(o); subs.push(dup); return dup; } }, { platformContract: TEST_PLATFORM_CONTRACT });
		const server = await createTestServer({ handler: {} });
		cleanups.push(async () => {
			await bus.deactivate();
			await server.close();
		});
		// Activated without bus.hooks.open: no connection is on the system channel.
		await bus.activate(server.platform);
		const room = await connect(server.wsUrl, 'room');
		const chat = await connect(server.wsUrl, 'chat');
		const idle = await connect(server.wsUrl, null);

		subs.at(-1)._listeners.get(SUBSCRIBER_RESTORING)();
		subs.at(-1)._listeners.get(SUBSCRIBER_RESTORED)();

		const notice = (frames) => frames.find((m) => m.event === '__realtime.gap');
		await expect.poll(() => notice(room), { timeout: 5000 }).toBeDefined();
		await expect.poll(() => notice(chat), { timeout: 5000 }).toBeDefined();
		// An application event on the topic: no type, no seq, no id, and a de-herd window.
		expect(notice(room)).toEqual({ topic: 'room', event: '__realtime.gap', data: { source: 'redis-pubsub', reason: 'reconnected' }, j: 3 });
		expect(notice(chat)).toEqual({ topic: 'chat', event: '__realtime.gap', data: { source: 'redis-pubsub', reason: 'reconnected' }, j: 3 });
		expect(room.filter((m) => m.event === '__realtime.gap')).toHaveLength(1);
		expect(idle.filter((m) => m.event === '__realtime.gap')).toHaveLength(0);
	});
});
