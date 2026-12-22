import { describe, expect, it, vi } from 'vitest';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { TEST_PLATFORM_CONTRACT } from 'svelte-adapter-uws/platform-contract';
import { connect, on } from 'svelte-adapter-uws/client';
import { createReplay } from '../../src/redis/replay.js';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { subscribedWs } from '../helpers/mock-ws.js';
import { replayEdgeCases, replayReconnectCases } from '../helpers/replay-reconnect.js';

const WAIT = { timeout: 10000 };

for (const storage of ['sortedset', 'stream']) {
	describe(`replay (${storage})`, () => {
		replayReconnectCases(() => {
			const redis = mockRedisClient();
			return { redis, store: (options) => createReplay(redis, { size: 10, storage, ...options }) };
		});
		replayEdgeCases(() => {
			const redis = mockRedisClient();
			return { store: (options) => createReplay(redis, { size: 10, storage, ...options }) };
		});
	});
}

describe('subscribe resilience under replay outages, scale storms, and concurrent closes', { timeout: 30000 }, () => {
	it.each([
		['pub/sub bus', createPubSubBus],
		['sharded bus', createShardedBus]
	])('subscribes and delivers live events on %s while the replay store circuit breaker is open', async (_, createBus) => {
		const busRedis = mockRedisClient();
		const storeRedis = mockRedisClient();
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60_000 });
		breaker.failure(new Error('replay redis unreachable'));
		expect(breaker.state).toBe('broken');

		const replay = createReplay(storeRedis, {
			size: 10,
			breaker,
			localFanoutOnStorageFailure: true
		});
		const bus = createBus(busRedis, { platformContract: TEST_PLATFORM_CONTRACT });
		const frames = [];
		const seen = [];
		let server, client, release;
		try {
			vi.stubGlobal('WebSocket', class extends WebSocket {
				constructor(url) {
					super(url);
					this.on('message', (raw, binary) => { if (!binary) frames.push(JSON.parse(raw.toString())); });
				}
			});
			const { open, subscribe, subscribeBatch, unsubscribe, close } = bus.hooks;
			server = await createTestServer({ handler: {
				...(open ? { open } : {}),
				...(subscribe ? { subscribe, subscribeBatch, unsubscribe, close } : {}),
				resume: replay.resumeHook()
			} });
			server.platform.replay = replay;
			const wrapped = bus.wrap(server.platform);
			await bus.activate(server.platform);

			const evalSpy = vi.spyOn(storeRedis.redis, 'eval');
			client = connect({ url: server.wsUrl });
			release = on('alerts').subscribe(event => { if (event) seen.push(event.data); });
			await expect.poll(() => frames.some(m => m.type === 'subscribed' && m.topic === 'alerts'), WAIT).toBe(true);
			expect(frames.filter(m => m.type === 'subscribe-denied')).toEqual([]);
			expect(evalSpy).not.toHaveBeenCalled();

			// Live publish works both directly on the bus and through replay fallback.
			wrapped.publish('alerts', 'ping', 'from-bus');
			await expect.poll(() => seen.at(-1), WAIT).toBe('from-bus');
			const outcome = await replay.publish(wrapped, 'alerts', 'ping', 'from-fallback');
			expect(outcome.outcome).toBe('degraded');
			await expect.poll(() => seen.at(-1), WAIT).toBe('from-fallback');
		} finally {
			release?.();
			client?.close();
			await server?.close();
			await bus.deactivate();
			replay.destroy?.();
			breaker.destroy();
			vi.unstubAllGlobals();
		}
	});

	it('handles 12,000 sockets across distinct topics and one shared topic without stack overflow or hangs', async () => {
		const client = mockRedisClient();
		const bus = createShardedBus(client);
		const platform = mockPlatform();
		const hungStore = {
			currentEpoch: vi.fn(() => new Promise(() => {})),
			cachedEpoch: () => 0
		};
		platform.replay = hungStore;
		const COUNT = 12_000;
		try {
			await bus.activate(platform);
			const channels = client._pubsubHandlers.at(-1).shardedChannels;

			// 12,000 sockets on 12,000 distinct topics.
			const distinctSockets = new Array(COUNT);
			const distinctSubscribes = new Array(COUNT);
			for (let i = 0; i < COUNT; i++) {
				const ws = { id: i };
				distinctSockets[i] = ws;
				distinctSubscribes[i] = bus.hooks.subscribe(ws, 'room:' + i, { platform });
			}
			await Promise.all(distinctSubscribes);
			expect(channels.size).toBe(COUNT);
			expect(hungStore.currentEpoch).not.toHaveBeenCalled();

			const distinctCloses = new Array(COUNT);
			for (let i = 0; i < COUNT; i++) distinctCloses[i] = bus.hooks.close(distinctSockets[i]);
			await Promise.all(distinctCloses);
			expect(channels.size).toBe(0);

			// 12,000 sockets on a single shared topic, followed by an epoched publish and close.
			const sharedSockets = new Array(COUNT);
			const sharedSubscribes = new Array(COUNT);
			for (let i = 0; i < COUNT; i++) {
				const ws = { id: COUNT + i };
				sharedSockets[i] = ws;
				sharedSubscribes[i] = bus.hooks.subscribe(ws, 'shared', { platform });
			}
			await Promise.all(sharedSubscribes);
			expect(channels.size).toBe(1);

			const wrapped = bus.wrap(platform);
			wrapped.publish('shared', 'tick', 1, { seq: 1, epoch: 77 });
			expect(platform.published).toHaveLength(1);
			expect(hungStore.currentEpoch).not.toHaveBeenCalled();

			const sharedCloses = new Array(COUNT);
			for (let i = 0; i < COUNT; i++) sharedCloses[i] = bus.hooks.close(sharedSockets[i]);
			await Promise.all(sharedCloses);
			expect(channels.size).toBe(0);
		} finally {
			await bus.deactivate();
		}
	});

	it('does not double-unfollow a sharded channel when socket A closes or unsubscribes during an in-flight failing subscribe', async () => {
		const client = mockRedisClient();
		const bus = createShardedBus(client);
		const peerBus = createShardedBus(client);
		const platform = mockPlatform();
		const peerPlatform = mockPlatform();

		let gateA;
		let interceptNext = false;
		let sunsubs = 0;
		const origDup = client.redis.duplicate.bind(client.redis);
		client.redis.duplicate = (...args) => {
			const sub = origDup(...args);
			const origSsub = sub.ssubscribe.bind(sub);
			const origSunsub = sub.sunsubscribe.bind(sub);
			sub.ssubscribe = async (...chs) => {
				if (interceptNext) {
					interceptNext = false;
					gateA = Promise.withResolvers();
					await gateA.promise;
					throw Object.assign(new Error('NOPERM'), { name: 'ReplyError' });
				}
				return origSsub(...chs);
			};
			sub.sunsubscribe = async (...chs) => {
				sunsubs++;
				return origSunsub(...chs);
			};
			return sub;
		};

		try {
			await bus.activate(platform);
			await peerBus.activate(peerPlatform);
			const subChannels = client._pubsubHandlers[0].shardedChannels;
			const peerWrapped = peerBus.wrap(peerPlatform);

			// Case 1: Three sockets share an in-flight failing SSUBSCRIBE; wsA closes
			// and wsB unsubscribes before it rejects. Only wsC releases on failure,
			// and a subsequent subscriber wsD keeps its shard channel live.
			const wsA = { id: 'a' };
			const wsB = { id: 'b' };
			const wsC = { id: 'c' };
			const wsD = { id: 'd' };
			interceptNext = true;
			const subA = bus.hooks.subscribe(wsA, 'shared-room', { platform });
			const subB = bus.hooks.subscribe(wsB, 'shared-room', { platform });
			const subC = bus.hooks.subscribe(wsC, 'shared-room', { platform });
			await bus.hooks.close(wsA);
			await bus.hooks.unsubscribe(wsB, 'shared-room');
			gateA.resolve();
			await expect(subA).rejects.toThrow('NOPERM');
			await expect(subB).rejects.toThrow('NOPERM');
			await expect(subC).rejects.toThrow('NOPERM');
			expect(subChannels.size).toBe(0);

			// Now wsD subscribes and succeeds; cross-instance publish reaches platform.
			await bus.hooks.subscribe(wsD, 'shared-room', { platform });
			expect(subChannels.has('uws:sharded:shared-room')).toBe(true);
			platform.reset();
			peerWrapped.publish('shared-room', 'msg', 'for-d');
			await expect.poll(() => platform.published.some(m => m.topic === 'shared-room' && m.data === 'for-d'), WAIT).toBe(true);

			// Case 2: wsE closes during a failing subscribeBatch; wsF subscribes cleanly afterward.
			const wsE = { id: 'e' };
			const wsF = { id: 'f' };
			interceptNext = true;
			const batchE = bus.hooks.subscribeBatch(wsE, ['batch-room'], { platform });
			await bus.hooks.close(wsE);
			gateA.resolve();
			await expect(batchE).rejects.toThrow('NOPERM');
			await bus.hooks.subscribe(wsF, 'batch-room', { platform });
			expect(subChannels.has('uws:sharded:batch-room')).toBe(true);

			const beforeCloseSunsubs = sunsubs;
			await bus.hooks.close(wsD);
			await bus.hooks.close(wsF);
			expect(subChannels.size).toBe(0);
			expect(sunsubs).toBe(beforeCloseSunsubs + 2);
		} finally {
			gateA?.resolve();
			await bus.deactivate();
			await peerBus.deactivate();
		}
	});

	it('leaves no leaked follow counts if shardKey throws in hooks.subscribe', async () => {
		const client = mockRedisClient();
		const bus = createShardedBus(client, {
			shardKey: (topic) => {
				if (topic === 'bad') throw new Error('invalid shard');
				return topic;
			}
		});
		const platform = mockPlatform();
		try {
			await bus.activate(platform);
			const ws = { id: 's' };
			await expect(bus.hooks.subscribe(ws, 'bad', { platform })).rejects.toThrow('invalid shard');
			await bus.hooks.subscribe(ws, 'good', { platform });
			await bus.hooks.close(ws);
			expect(client._pubsubHandlers.at(-1).shardedChannels.size).toBe(0);
		} finally {
			await bus.deactivate();
		}
	});

	it.each([['pub/sub', createPubSubBus], ['sharded', createShardedBus]])('%s keeps cache reads separate from pending acknowledgements', async (_, create) => {
		const { noteResumeGeneration } = await import('../../src/shared/topic-generation.js?copy');
		const bus = create(mockRedisClient());
		const worker = mockPlatform();
		worker.replay = { cachedEpoch: topic => topic === 'warm' ? 7 : 0 };
		const first = Object.create(worker), second = Object.create(worker);
		const wrapped = Object.freeze(bus.wrap(first));
		const read = wrapped.topicEpoch;
		try {
			await bus.activate(worker);
			// A reader created on one connection can be installed on the worker.
			worker.topicEpoch = read;
			Object.freeze(first);
			noteResumeGeneration(first, 'warm', 456);
			noteResumeGeneration(second, 'warm', 789);
			noteResumeGeneration(first, 'cold', 42);
			const readers = { read };
			expect(wrapped.topicEpoch('warm')).toBe(7);
			expect(read('cold')).toBe(0);
			expect(readers.read('warm')).toBe(7);
			expect(wrapped.topicEpoch('cold')).toBe(0);
			expect(worker.topicEpoch('warm')).toBeUndefined();
			expect(second.topicEpoch('warm')).toBe(789);
			expect(first.topicEpoch('warm')).toBe(456);
			expect(first.topicEpoch('cold')).toBe(42);
			expect(first.topicEpoch('warm')).toBeUndefined();
			expect(second.topicEpoch('warm')).toBeUndefined();
		} finally { await bus.deactivate(); }
	});

	it.each([['pub/sub', createPubSubBus], ['sharded', createShardedBus]])('%s isolates workers inheriting delivery methods', async (_, create) => {
		const client = mockRedisClient();
		const first = create(client), second = create(mockRedisClient());
		const replay = createReplay(client, { size: 10, ttlSeconds: 60 });
		const { publish, send } = mockPlatform();
		const delivery = { publish, send };
		function worker(requestId, epoch) {
			const platform = mockPlatform();
			delete platform.publish;
			delete platform.send;
			Object.setPrototypeOf(platform, delivery);
			platform.requestId = requestId;
			platform.topicEpoch = () => epoch;
			return platform;
		}
		const a = worker('one', 73), b = worker('two', 91);
		try {
			await first.activate(a);
			await second.activate(b);
			const wrapped = second.wrap(b);
			await replay.publish(first.wrap(a), 'room', 'change', 1);
			expect(a.topicEpoch('room')).toBeUndefined();
			expect([b.topicEpoch('other'), wrapped.topicEpoch('other')]).toEqual([91, 91]);
			expect(Object.hasOwn(delivery, 'topicEpoch')).toBe(false);
		} finally {
			await first.deactivate();
			await second.deactivate();
			replay.destroy();
		}
	});

	it.each([['pub/sub', createPubSubBus], ['sharded', createShardedBus]])('%s follows an inherited epoch getter after activation', async (_, create) => {
		const bus = create(mockRedisClient());
		const worker = mockPlatform();
		delete worker.topicEpoch;
		const parent = { get topicEpoch() { return this.reader; } };
		Object.setPrototypeOf(worker, parent);
		worker.reader = () => 73;
		const wrapped = bus.wrap(worker);
		try {
			await bus.activate(worker);
			worker.reader = () => 91;
			expect([worker.topicEpoch('room'), wrapped.topicEpoch('room')]).toEqual([91, 91]);
			const connection = Object.create(worker);
			connection.reader = () => 42;
			expect(connection.topicEpoch('room')).toBe(42);
			worker.replay = { cachedEpoch: () => 37 };
			expect(connection.topicEpoch('room')).toBeUndefined();
			expect(wrapped.topicEpoch('room')).toBe(37);
		} finally { await bus.deactivate(); }
	});

	it.each([false, true])('isolates workers sharing an inherited epoch reader (frozen=%s)', async frozen => {
		const client = mockRedisClient(), platform = mockPlatform();
		const replay = createReplay(client, { size: 10, ttlSeconds: 60 });
		class Worker {
			generation = 73;
			topicEpoch() { return this.generation; }
			publish = platform.publish;
			send = platform.send;
			checkSubscribe = platform.checkSubscribe;
		}
		if (frozen) Object.freeze(Worker.prototype);
		const native = Worker.prototype.topicEpoch;
		const worker = new Worker(), peer = new Worker();
		peer.generation = 91;
		try {
			await replay.publish(worker, 'room', 'change', 1);
			const epoch = await replay.currentEpoch('room');
			const connection = Object.create(worker);
			await replay.resumeHook()(subscribedWs('room'), {
				platform: connection, lastSeenSeqs: { room: 1 }, lastSeenEpochs: { room: epoch }
			});
			expect(connection.topicEpoch('room')).toBe(epoch);
			expect(connection.topicEpoch('room')).toBeUndefined();
			expect(worker.topicEpoch('room')).toBeUndefined();
			expect(peer.topicEpoch('room')).toBe(91);
			expect(Worker.prototype.topicEpoch).toBe(native);
		} finally { replay.destroy(); }
	});

	it.each(['worker', 'connection'])('coordinates a late bound sharded %s reader on subscribe', async target => {
		const bus = createShardedBus(mockRedisClient());
		const worker = mockPlatform();
		worker.replay = { cachedEpoch: () => 8 };
		const wrapped = bus.wrap(worker);
		try {
			await bus.activate(worker);
			for (const batch of [false, true]) {
				const connection = Object.create(worker);
				const receiver = target === 'worker' ? worker : connection;
				receiver.topicEpoch = wrapped.topicEpoch.bind(wrapped);
				const ctx = { platform: connection };
				if (batch) await bus.hooks.subscribeBatch({}, ['room'], ctx);
				else await bus.hooks.subscribe({}, 'room', ctx);
				expect(connection.topicEpoch('room')).toBeUndefined();
				expect(wrapped.topicEpoch('room')).toBe(8);
			}
			const broken = Object.create(worker, { topicEpoch: { get() { throw new Error('unavailable'); } } });
			await expect(bus.hooks.subscribe({}, 'other', { platform: broken })).resolves.toBeUndefined();
		} finally { await bus.deactivate(); }
	});

	it('expires unconsumed resume epochs, isolates sibling sockets, and respects per-connection overrides', async () => {
		const { answerAcks, markReplayPlatform, noteResumeGeneration, wrapTopicEpoch } = await import('../../src/shared/topic-generation.js');
		const workerPlatform = {
			replay: { cachedEpoch: (t) => (t === 'warm' ? 77 : 0) },
			topicEpoch: () => 11
		};
		answerAcks(workerPlatform);

		// Unconsumed resume epochs expire on the next turn so standalone resume / denied subscribe never poisons cold subscribes.
		const ws1 = Object.create(workerPlatform);
		noteResumeGeneration(ws1, 'room', 11111);
		await new Promise((resolve) => setImmediate(resolve));
		expect(ws1.topicEpoch('room')).toBeUndefined();

		// Sibling sockets never steal each other's or the worker platform's resume epoch.
		const ws2 = Object.create(workerPlatform);
		noteResumeGeneration(workerPlatform, 'room', 12345);
		expect(ws2.topicEpoch('room')).toBeUndefined();
		expect(workerPlatform.topicEpoch('room')).toBe(12345);

		// Per-connection topicEpoch override and post-mark reassignment still echo resume generations.
		const wsOverride = Object.create(workerPlatform);
		wsOverride.topicEpoch = () => undefined;
		noteResumeGeneration(wsOverride, 'room', 55555);
		expect(wsOverride.topicEpoch('room')).toBe(55555);

		const plain = { topicEpoch: () => 1 };
		markReplayPlatform(plain);
		plain.topicEpoch = () => undefined;
		noteResumeGeneration(plain, 'room', 66666);
		expect(plain.topicEpoch('room')).toBe(66666);

		// wrapTopicEpoch(ws1) installed on sibling ws2 handles both cold subscribe and resume cleanly.
		const wrappedFn = wrapTopicEpoch(ws1);
		ws2.topicEpoch = wrappedFn;
		expect(ws2.topicEpoch('warm')).toBeUndefined();
		noteResumeGeneration(ws2, 'warm', 88888);
		expect(ws2.topicEpoch('warm')).toBe(88888);
	});

	it('leaves no leaked follow counts if shardKey throws inside hooks.subscribeBatch', async () => {
		const client = mockRedisClient();
		const bus = createShardedBus(client, {
			shardKey: (topic) => {
				if (topic === 'bad') throw new Error('invalid shard');
				return topic;
			}
		});
		const platform = mockPlatform();
		try {
			await bus.activate(platform);
			const ws = { id: 'batch-s' };
			await expect(bus.hooks.subscribeBatch(ws, ['ok-first', 'bad'], { platform })).rejects.toThrow('invalid shard');
			// ok-first must not have been leaked in followCounts or channelRefcounts.
			await bus.hooks.subscribe(ws, 'ok-first', { platform });
			await bus.hooks.close(ws);
			expect(client._pubsubHandlers.at(-1).shardedChannels.size).toBe(0);
		} finally {
			await bus.deactivate();
		}
	});
});
