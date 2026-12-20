// A subscriber connection that ends for good: ioredis emits 'end' once its
// retryStrategy gives up, or when the connection is closed, and never
// reconnects it. The buses replace it with a fresh connection on a backoff,
// report the end once per streak, and on a bus with a breaker ask their
// clients to refetch once the channels are held again.
import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';
import { captureRegistered } from '../helpers/diagnostic-line.js';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { HINT_HOLD_MS } from '../../src/shared/delivery-hints.js';
import { GAP_EVENT, GAP_MIN_SPACING_MS } from '../../src/redis/_gap-notices.js';
import { SUBSCRIBER_RESTORING } from '../../src/shared/redis-subscriber.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { EXTENSIONS_ERROR_IDS } from '../../src/error-registry.js';

/** @type {Array<() => unknown>} */
const cleanups = [];
let sink;
beforeEach(() => {
	vi.useFakeTimers();
	setRuntimeEnv({ clock: { monotonic: () => Date.now() } });
	sink = captureRegistered();
});
afterEach(async () => {
	while (cleanups.length) await cleanups.pop()();
	sink.stop();
	resetRuntimeEnv();
	vi.useRealTimers();
});

const tick = () => vi.advanceTimersByTimeAsync(5);

/** A client that records the subscriber connections it opens. */
function recordingClient(prefix) {
	const client = mockRedisClient(prefix);
	const subscribers = [];
	const duplicate = client.duplicate.bind(client);
	client.duplicate = (overrides) => {
		const sub = duplicate(overrides);
		sub.status = 'ready';
		subscribers.push(sub);
		return sub;
	};
	return { client, subscribers };
}

/** End `sub` for good, as ioredis does once its retryStrategy gives up. */
function end(sub) {
	sub.status = 'end';
	sub._subscribedChannels.clear();
	sub._shardedChannels.clear();
	sub._listeners.get('end')();
}

const ended = (id) => sink.ids().filter((x) => x === id);
const refetches = (p, topic) => p.published.filter((f) => f.topic === topic && f.event === 'recovered' && f.data.recovery?.refetch === true);
const remote = (topic) => JSON.stringify({ instanceId: 'peer', topic, event: 'remote', data: 1 });
const delivered = (p) => p.published.filter((f) => f.event === 'remote');
const gaps = (p) => p.published.filter((f) => f.event === GAP_EVENT);

/** A mock platform whose subscribers are connections it holds, as the adapter's are. */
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

describe('pub/sub bus subscriber that ends for good', () => {
	async function activeBus(options = {}) {
		const { client, subscribers } = recordingClient('ended-pubsub:');
		const breaker = createCircuitBreaker({ failureThreshold: 5 });
		const bus = createPubSubBus(client, { breaker, ...options });
		const platform = mockPlatform();
		cleanups.push(async () => { await bus.deactivate(); breaker.destroy(); });
		await bus.activate(platform);
		return { client, subscribers, bus, platform, breaker };
	}

	it('opens a fresh subscriber on the retry backoff and delivers again', async () => {
		const { client, subscribers, platform } = await activeBus();
		end(subscribers[0]);
		await client.redis.publish('uws:pubsub', remote('chat'));
		expect(delivered(platform)).toHaveLength(0);
		expect(ended(EXTENSIONS_ERROR_IDS.PUBSUB_SUBSCRIBER_ENDED)).toHaveLength(1);

		await vi.advanceTimersByTimeAsync(999);
		expect(subscribers).toHaveLength(1);
		await vi.advanceTimersByTimeAsync(1);
		expect(subscribers).toHaveLength(2);
		await tick();
		await client.redis.publish('uws:pubsub', remote('chat'));
		expect(delivered(platform)).toHaveLength(1);
	});

	it.each(['end', 'reconnecting'])('retries when the subscriber is %s after SUBSCRIBE replies before activation completes', async (status) => {
		const { client, subscribers } = recordingClient('ended-during-activation:');
		const push = subscribers.push.bind(subscribers);
		subscribers.push = (sub) => {
			if (subscribers.length === 0) {
				const subscribe = sub.subscribe.bind(sub);
				sub.subscribe = async (...args) => {
					const result = await subscribe(...args);
					if (status === 'end') end(sub);
					else sub.status = status;
					return result;
				};
			}
			return push(sub);
		};
		const bus = createPubSubBus(client);
		const platform = mockPlatform();
		cleanups.push(() => bus.deactivate());
		await expect(bus.activate(platform)).rejects.toThrow('subscriber disconnected during activation');
		await vi.advanceTimersByTimeAsync(1000);
		expect(subscribers).toHaveLength(2);
		await client.redis.publish('uws:pubsub', remote('chat'));
		expect(delivered(platform)).toHaveLength(1);
	});

	it('asks its clients to refetch once the channel is held again, not before', async () => {
		const { subscribers, platform } = await activeBus();
		end(subscribers[0]);
		await vi.advanceTimersByTimeAsync(HINT_HOLD_MS * 0.9);
		expect(refetches(platform, '__realtime')).toHaveLength(0);
		await vi.advanceTimersByTimeAsync(HINT_HOLD_MS + 200);
		expect(refetches(platform, '__realtime')).toHaveLength(1);
	});

	it('reports one end per streak, and a failed reactivation in it not as a subscribe failure', async () => {
		const { client, subscribers, platform } = await activeBus();
		end(subscribers[0]);
		// The next connection is refused, the one after it holds the channel.
		const push = subscribers.push.bind(subscribers);
		subscribers.push = (sub) => {
			if (subscribers.length === 1) sub.subscribe = () => Promise.reject(new Error('Connection is closed.'));
			return push(sub);
		};
		await vi.advanceTimersByTimeAsync(1000);
		expect(subscribers).toHaveLength(2);
		// The failed activation doubled the delay.
		await vi.advanceTimersByTimeAsync(1990);
		expect(subscribers).toHaveLength(2);
		await vi.advanceTimersByTimeAsync(10);
		expect(subscribers).toHaveLength(3);
		await tick();
		await client.redis.publish('uws:pubsub', remote('chat'));
		expect(delivered(platform)).toHaveLength(1);
		expect(ended(EXTENSIONS_ERROR_IDS.PUBSUB_SUBSCRIBER_ENDED)).toHaveLength(1);
		expect(ended(EXTENSIONS_ERROR_IDS.PUBSUB_SUBSCRIBE)).toHaveLength(0);

		// The activation that succeeded ended the streak.
		end(subscribers[2]);
		expect(ended(EXTENSIONS_ERROR_IDS.PUBSUB_SUBSCRIBER_ENDED)).toHaveLength(2);
	});

	it('backs off while subscribers keep ending, and starts over after one held', async () => {
		const { subscribers } = await activeBus();
		end(subscribers[0]);
		await vi.advanceTimersByTimeAsync(1000);
		expect(subscribers).toHaveLength(2);
		await tick();
		end(subscribers[1]);
		// The activation that succeeded reset the backoff.
		await vi.advanceTimersByTimeAsync(1000);
		expect(subscribers).toHaveLength(3);
	});

	it('sends gap notices once a fresh subscriber holds the channel, also after an end during a restore', async () => {
		const { client, subscribers } = recordingClient('ended-pubsub-gap:');
		const bus = createPubSubBus(client);
		const platform = connectedPlatform();
		platform.connect('room');
		cleanups.push(() => bus.deactivate());
		await bus.activate(platform);
		// The connection lost its channel and ends before restoring it.
		subscribers[0]._listeners.get(SUBSCRIBER_RESTORING)();
		end(subscribers[0]);
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		expect(subscribers).toHaveLength(2);
		expect(gaps(platform).map((f) => f.topic)).toEqual(['room']);
		expect(gaps(platform)[0].data).toEqual({ source: 'redis-pubsub', reason: 'reconnected' });
	});

	it('sends no gap notice while no subscriber holds the channel', async () => {
		const { client, subscribers } = recordingClient('ended-pubsub-nogap:');
		const bus = createPubSubBus(client);
		const platform = connectedPlatform();
		platform.connect('room');
		cleanups.push(() => bus.deactivate());
		await bus.activate(platform);
		end(subscribers[0]);
		const push = subscribers.push.bind(subscribers);
		subscribers.push = (sub) => {
			sub.subscribe = () => Promise.reject(new Error('Connection is closed.'));
			return push(sub);
		};
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS * 3);
		expect(subscribers.length).toBeGreaterThan(2);
		expect(gaps(platform)).toHaveLength(0);
	});

	it('ignores the end of a subscriber that deactivate() closed', async () => {
		const { subscribers, bus } = await activeBus();
		await bus.deactivate();
		end(subscribers[0]);
		await vi.advanceTimersByTimeAsync(60000);
		expect(subscribers).toHaveLength(1);
		expect(ended(EXTENSIONS_ERROR_IDS.PUBSUB_SUBSCRIBER_ENDED)).toHaveLength(0);
	});

	it('stops replacing it after deactivate()', async () => {
		const { subscribers, bus } = await activeBus();
		end(subscribers[0]);
		await bus.deactivate();
		await vi.advanceTimersByTimeAsync(60000);
		expect(subscribers).toHaveLength(1);
	});
});

describe('sharded bus subscriber that ends for good', () => {
	async function activeBus() {
		const { client, subscribers } = recordingClient('ended-sharded:');
		const breaker = createCircuitBreaker({ failureThreshold: 5 });
		const bus = createShardedBus(client, { breaker });
		const platform = mockPlatform();
		cleanups.push(async () => { await bus.deactivate(); breaker.destroy(); });
		await bus.activate(platform);
		await tick();
		await bus.follow('chat');
		return { client, subscribers, bus, platform, breaker };
	}

	it('opens a fresh subscriber on a backoff, subscribes every channel it held, and delivers again', async () => {
		const { client, subscribers, platform } = await activeBus();
		expect(subscribers).toHaveLength(1);
		end(subscribers[0]);
		await client.redis.spublish('uws:sharded:chat', remote('chat'));
		expect(delivered(platform)).toHaveLength(0);
		expect(ended(EXTENSIONS_ERROR_IDS.SHARDED_SUBSCRIBER_ENDED)).toHaveLength(1);

		await vi.advanceTimersByTimeAsync(999);
		expect(subscribers).toHaveLength(1);
		await vi.advanceTimersByTimeAsync(1);
		expect(subscribers).toHaveLength(2);
		await tick();
		expect([...subscribers[1]._shardedChannels].sort()).toEqual(['uws:sharded:__realtime', 'uws:sharded:chat']);
		await client.redis.spublish('uws:sharded:chat', remote('chat'));
		expect(delivered(platform)).toHaveLength(1);
	});

	it.each(['duplicate', 'ssubscribe'])('retries a synchronous %s failure while replacing the subscriber', async (failure) => {
		const { client, subscribers, platform } = await activeBus();
		end(subscribers[0]);
		if (failure === 'duplicate') {
			const duplicate = client.duplicate;
			client.duplicate = (...args) => {
				client.duplicate = duplicate;
				throw new Error('duplicate failed');
			};
		} else {
			const push = subscribers.push.bind(subscribers);
			subscribers.push = (sub) => {
				subscribers.push = push;
				const subscribe = sub.ssubscribe.bind(sub);
				let failures = 2;
				sub.ssubscribe = (...args) => {
					if (failures-- > 0) throw new Error('subscribe failed');
					return subscribe(...args);
				};
				return push(sub);
			};
		}
		await vi.advanceTimersByTimeAsync(1000);
		await vi.advanceTimersByTimeAsync(2000);
		if (failure === 'ssubscribe') await vi.advanceTimersByTimeAsync(4000);
		await client.redis.spublish('uws:sharded:chat', remote('chat'));
		expect(delivered(platform)).toHaveLength(1);
		expect(ended(EXTENSIONS_ERROR_IDS.SHARDED_SUBSCRIBER_ENDED)).toHaveLength(1);
	});

	it('asks its clients to refetch once the channels are held again, not before', async () => {
		const { subscribers, platform } = await activeBus();
		end(subscribers[0]);
		await vi.advanceTimersByTimeAsync(HINT_HOLD_MS * 0.9);
		expect(refetches(platform, '__realtime')).toHaveLength(0);
		await vi.advanceTimersByTimeAsync(HINT_HOLD_MS + 200);
		expect(refetches(platform, '__realtime')).toHaveLength(1);
	});

	it('keeps a replacement that refuses channels and retries them, reporting once', async () => {
		const { subscribers } = await activeBus();
		end(subscribers[0]);
		const duplicate = subscribers.push.bind(subscribers);
		subscribers.push = (sub) => {
			sub.ssubscribe = () => Promise.reject(Object.assign(new Error('NOPERM'), { name: 'ReplyError' }));
			sub.disconnect = () => end(sub);
			return duplicate(sub);
		};
		await vi.advanceTimersByTimeAsync(1000);
		await tick();
		expect(subscribers).toHaveLength(2);
		expect(subscribers[1].status).toBe('ready');
		// The delay doubled.
		await vi.advanceTimersByTimeAsync(1990);
		expect(subscribers).toHaveLength(2);
		await vi.advanceTimersByTimeAsync(10);
		expect(subscribers).toHaveLength(2);
		expect(ended(EXTENSIONS_ERROR_IDS.SHARDED_SUBSCRIBER_ENDED)).toHaveLength(1);
	});

	it('waits for a replacement that reconnects before its restore replies settle', async () => {
		const { client, subscribers, platform } = await activeBus();
		end(subscribers[0]);
		const push = subscribers.push.bind(subscribers);
		subscribers.push = (sub) => {
			const subscribe = sub.ssubscribe.bind(sub);
			sub.ssubscribe = async (...channels) => {
				const result = await subscribe(...channels);
				sub.status = 'reconnecting';
				sub._shardedChannels.clear();
				return result;
			};
			sub.restoreSubscribe = subscribe;
			return push(sub);
		};
		await vi.advanceTimersByTimeAsync(2000);
		expect(refetches(platform, '__realtime')).toHaveLength(0);
		subscribers[1].status = 'ready';
		subscribers[1].ssubscribe = subscribers[1].restoreSubscribe;
		await vi.advanceTimersByTimeAsync(2000);
		await client.redis.spublish('uws:sharded:chat', remote('chat'));
		expect(delivered(platform)).toHaveLength(1);
		expect(refetches(platform, '__realtime')).toHaveLength(1);
	});

	it('accepts a new follow without sending to the ended connection and restores it', async () => {
		const { client, subscribers, bus, platform } = await activeBus();
		end(subscribers[0]);
		subscribers[0].ssubscribe = vi.fn();
		await bus.follow('news');
		expect(subscribers[0].ssubscribe).not.toHaveBeenCalled();
		await vi.advanceTimersByTimeAsync(1000);
		expect(subscribers[1]._shardedChannels.has('uws:sharded:news')).toBe(true);
		await client.redis.spublish('uws:sharded:news', remote('news'));
		expect(delivered(platform)).toHaveLength(1);
	});

	it.each(['grant', 'unfollow'])('keeps accepted channels live while one is refused until %s', async (resolution) => {
		const { client, subscribers, bus, platform } = await activeBus();
		await bus.follow('private');
		end(subscribers[0]);
		let denied = true;
		const push = subscribers.push.bind(subscribers);
		subscribers.push = (sub) => {
			const subscribe = sub.ssubscribe.bind(sub);
			sub.ssubscribe = (...channels) => denied && channels.includes('uws:sharded:private')
				? Promise.reject(Object.assign(new Error('NOPERM'), { name: 'ReplyError' })) : subscribe(...channels);
			return push(sub);
		};
		await vi.advanceTimersByTimeAsync(1000);
		await client.redis.spublish('uws:sharded:chat', remote('chat'));
		expect(delivered(platform)).toHaveLength(1);
		expect(refetches(platform, '__realtime')).toHaveLength(0);
		expect(subscribers).toHaveLength(2);
		if (resolution === 'grant') denied = false;
		else await bus.unfollow('private');
		await vi.advanceTimersByTimeAsync(2000);
		expect(subscribers[1]._shardedChannels.has('uws:sharded:private')).toBe(resolution === 'grant');
		await vi.advanceTimersByTimeAsync(HINT_HOLD_MS);
		expect(refetches(platform, '__realtime')).toHaveLength(1);
		expect(subscribers).toHaveLength(2);
	});

	it('returns a pending replacement probe immediately on deactivate and ignores its late rejection', async () => {
		const { client, subscribers } = recordingClient('ended-probe:');
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 500 });
		// Health notifications are optional; isolate the replacement admission.
		breaker.subscribe = undefined;
		const bus = createShardedBus(client, { breaker });
		cleanups.push(async () => { await bus.deactivate(); breaker.destroy(); });
		await bus.activate(mockPlatform());
		await bus.follow('chat');
		let reject;
		const push = subscribers.push.bind(subscribers);
		subscribers.push = (sub) => {
			sub.ssubscribe = () => new Promise((_, no) => { reject = no; });
			return push(sub);
		};
		end(subscribers[0]);
		breaker.failure(new Error('offline'));
		await vi.advanceTimersByTimeAsync(1000);
		expect(breaker.state).toBe('probing');
		expect(() => breaker.guard()).toThrow();
		await bus.deactivate();
		expect(() => breaker.guard()).not.toThrow();
		reject(new Error('late closed connection'));
		await tick();
		expect(breaker.state).toBe('probing');
	});

	it('sends gap notices for the followed topics once the replacement holds their channels, also after an end during a restore', async () => {
		const { client, subscribers } = recordingClient('ended-sharded-gap:');
		const bus = createShardedBus(client);
		const platform = mockPlatform();
		platform.subscribers = (topic) => (topic === 'room' ? 2 : 0);
		cleanups.push(() => bus.deactivate());
		await bus.activate(platform);
		await tick();
		await bus.follow('room');
		await bus.follow('quiet');
		// The connection lost its channels and ends before restoring them.
		subscribers[0]._listeners.get(SUBSCRIBER_RESTORING)();
		end(subscribers[0]);
		await vi.advanceTimersByTimeAsync(999);
		expect(gaps(platform)).toHaveLength(0);
		await vi.advanceTimersByTimeAsync(1);
		expect(subscribers).toHaveLength(2);
		await vi.advanceTimersByTimeAsync(GAP_MIN_SPACING_MS);
		expect(gaps(platform).map((f) => f.topic)).toEqual(['room']);
		expect(gaps(platform)[0].data).toEqual({ source: 'redis-sharded-pubsub', reason: 'reconnected' });
	});

	it('subscribes the held channels on the replacement in bounded batches', async () => {
		const { client, subscribers } = recordingClient('ended-sharded-batches:');
		const bus = createShardedBus(client);
		cleanups.push(() => bus.deactivate());
		await bus.activate(mockPlatform());
		await tick();
		const topics = Array.from({ length: 1100 }, (_, i) => 't' + i);
		for (const topic of topics) await bus.follow(topic);
		end(subscribers[0]);
		const sizes = [];
		const push = subscribers.push.bind(subscribers);
		subscribers.push = (sub) => {
			const subscribe = sub.ssubscribe.bind(sub);
			sub.ssubscribe = (...channels) => {
				sizes.push(channels.length);
				return subscribe(...channels);
			};
			return push(sub);
		};
		await vi.advanceTimersByTimeAsync(1000);
		await tick();
		expect(subscribers).toHaveLength(2);
		expect(sizes).toEqual([512, 512, 76]);
		expect(subscribers[1]._shardedChannels.size).toBe(1100);
		expect(ended(EXTENSIONS_ERROR_IDS.SHARDED_SUBSCRIBER_ENDED)).toHaveLength(1);
	});

	it('ignores the end of a subscriber that deactivate() closed', async () => {
		const { subscribers, bus } = await activeBus();
		await bus.deactivate();
		end(subscribers[0]);
		await vi.advanceTimersByTimeAsync(60000);
		expect(subscribers).toHaveLength(1);
		expect(ended(EXTENSIONS_ERROR_IDS.SHARDED_SUBSCRIBER_ENDED)).toHaveLength(0);
	});

	it('stops replacing it after deactivate()', async () => {
		const { subscribers, bus } = await activeBus();
		end(subscribers[0]);
		await bus.deactivate();
		await vi.advanceTimersByTimeAsync(60000);
		expect(subscribers).toHaveLength(1);
	});

	it('reports the end of a cluster master connection that held channels, naming the master', async () => {
		const client = mockRedisClient('ended-sharded-cluster:');
		const node = client.redis.duplicate();
		const slots = [[0, 16383, ['127.0.0.1', 6379, 'master-a']]];
		node.cluster = async (cmd) => (cmd === 'MYID' ? 'master-a' : slots);
		client.redis.nodes = () => [node];
		client.redis.cluster = node.cluster;
		client.redis.refreshSlotsCache = (cb) => cb?.();
		const subscribers = [];
		const duplicate = node.duplicate.bind(node);
		node.duplicate = (...args) => {
			const sub = duplicate(...args);
			sub.status = 'ready';
			sub.condition = { subscriber: { channels: () => [...sub._shardedChannels] } };
			subscribers.push(sub);
			return sub;
		};
		const platform = mockPlatform();
		const bus = createShardedBus(client);
		cleanups.push(() => bus.deactivate());
		await bus.activate(platform);
		await bus.follow('room');
		expect(subscribers).toHaveLength(1);
		end(subscribers[0]);
		for (let i = 0; i < 10; i++) await tick();
		const records = sink.records.filter((r) => r.event === 'redis.sharded-pubsub.subscriber.ended');
		expect(records).toHaveLength(1);
		expect(records[0].attributes).toEqual({ master: 'master-a' });
		expect(subscribers.at(-1)._shardedChannels.has('uws:sharded:room')).toBe(true);

		// The restore completed, so the next end is a new streak.
		end(subscribers.at(-1));
		for (let i = 0; i < 10; i++) await tick();
		expect(sink.records.filter((r) => r.event === 'redis.sharded-pubsub.subscriber.ended')).toHaveLength(2);
	});
});
