import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { DEACTIVATE_DRAIN_DEADLINE_MS } from '../../src/redis/_relay-queue.js';
import { GAP_EVENT, GAP_HOLD_MS } from '../../src/redis/_gap-notices.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';

describe('sharded pubsub bus deactivate() relay queue drain and gap notices', () => {
	let client;
	let buses;

	beforeEach(() => {
		vi.useFakeTimers();
		setRuntimeEnv({ clock: { monotonic: () => Date.now() } });
		client = mockRedisClient();
		buses = [];
	});

	afterEach(async () => {
		for (const b of buses.splice(0)) await b.deactivate();
		vi.restoreAllMocks();
		resetRuntimeEnv();
		vi.useRealTimers();
	});

	async function openBus(source = client, options = {}) {
		const platform = mockPlatform();
		const counts = new Map();
		platform.subscribers = (topic) => counts.get(topic) || 0;
		const subs = [];
		const tracked = {
			...source,
			duplicate(overrides) {
				const dup = source.duplicate(overrides);
				subs.push(dup);
				return dup;
			}
		};
		const bus = createShardedBus(tracked, options);
		buses.push(bus);
		await bus.activate(platform);
		return { bus, platform, counts, wrapped: bus.wrap(platform), subs };
	}

	it('drains queued single and multi-shard batched publishes on deactivate() when Redis is healthy', async () => {
		const sender = await openBus();
		const receiver = await openBus();
		for (const topic of ['room', 'board', 'chat']) {
			await receiver.bus.follow(topic);
			receiver.counts.set(topic, 2);
		}

		// Queue single and multi-shard batched publishes without advancing the setImmediate relay tick.
		sender.wrapped.publish('room', 'msg', { n: 1 });
		sender.wrapped.publishBatched([
			{ topic: 'board', event: 'msg', data: { n: 2 } },
			{ topic: 'chat', event: 'msg', data: { n: 3 } }
		]);

		expect(receiver.platform.published).toHaveLength(0);

		const sub = sender.subs[sender.subs.length - 1];
		const disconnect = vi.spyOn(sub, 'disconnect');

		await sender.bus.deactivate();

		expect(disconnect).toHaveBeenCalledTimes(1);
		expect(receiver.platform.published.filter(f => f.topic === 'room' && f.event === 'msg').map(f => f.data.n)).toEqual([1]);
		expect(receiver.platform.published.filter(f => f.topic === 'board' && f.event === 'msg').map(f => f.data.n)).toEqual([2]);
		expect(receiver.platform.published.filter(f => f.topic === 'chat' && f.event === 'msg').map(f => f.data.n)).toEqual([3]);
		expect(receiver.platform.published.filter(f => f.event === GAP_EVENT)).toHaveLength(0);
	});

	it('emits __realtime.gap on every affected shard channel when drain fails before closing sockets', async () => {
		const sender = await openBus();
		const receiver = await openBus();
		for (const topic of ['room', 'board', 'chat']) {
			await receiver.bus.follow(topic);
			receiver.counts.set(topic, 2);
		}

		const order = [];
		const sub = sender.subs[sender.subs.length - 1];
		const origDisconnect = sub.disconnect.bind(sub);
		sub.disconnect = () => { order.push('disconnect'); return origDisconnect(); };

		sender.wrapped.publish('room', 'msg', { n: 1 });
		sender.wrapped.publishBatched([
			{ topic: 'board', event: 'msg', data: { n: 2 } },
			{ topic: 'chat', event: 'msg', data: { n: 3 } }
		]);

		const origPipeline = client.redis.pipeline.bind(client.redis);
		let failedOnce = false;
		vi.spyOn(client.redis, 'pipeline').mockImplementation(() => {
			if (!failedOnce) {
				failedOnce = true;
				return {
					spublish() { return this; },
					exec: async () => { throw new Error('redis write error'); }
				};
			}
			const pipe = origPipeline();
			const origExec = pipe.exec.bind(pipe);
			return new Proxy(pipe, {
				get(target, key) {
					if (key === 'exec') {
						return async () => {
							order.push('gap-flush');
							return origExec();
						};
					}
					return target[key];
				}
			});
		});

		await sender.bus.deactivate();
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);

		expect(order).toEqual(['gap-flush', 'disconnect']);
		const gapTopics = receiver.platform.published
			.filter(f => f.event === GAP_EVENT)
			.map(f => f.topic)
			.sort();
		expect(gapTopics).toEqual(['board', 'chat', 'room']);
	});

	it('bounds drain wait on stalled Redis, emits __realtime.gap, and closes sockets cleanly', async () => {
		const sender = await openBus();
		const receiver = await openBus();
		await receiver.bus.follow('stalled-room');
		receiver.counts.set('stalled-room', 1);

		const origSpublish = client.redis.spublish.bind(client.redis);
		vi.spyOn(client.redis, 'spublish').mockImplementation((ch, raw) => {
			const env = JSON.parse(raw);
			if (env.event !== GAP_EVENT) return new Promise(() => {});
			return origSpublish(ch, raw);
		});

		sender.wrapped.publish('stalled-room', 'msg', { n: 1 });
		const deactivating = sender.bus.deactivate();

		await vi.advanceTimersByTimeAsync(DEACTIVATE_DRAIN_DEADLINE_MS);
		await deactivating;
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);

		expect(receiver.platform.published.filter(f => f.event === GAP_EVENT).map(f => f.topic)).toEqual(['stalled-room']);
		expect(vi.getTimerCount()).toBe(0);
	});

	it('starts from a clean slate on synchronous back-to-back deactivate() and activate() without leaking draining publishes', async () => {
		const sender = await openBus();
		const receiver = await openBus();
		for (const topic of ['old-room', 'new-room']) {
			await receiver.bus.follow(topic);
			receiver.counts.set(topic, 1);
		}
		await sender.bus.follow('old-room');

		const drainGate = Promise.withResolvers();
		const origSpublish = client.redis.spublish.bind(client.redis);
		vi.spyOn(client.redis, 'spublish').mockImplementation((ch, raw) => {
			const env = JSON.parse(raw);
			if (env.topic === 'old-room') {
				return drainGate.promise.then(() => origSpublish(ch, raw));
			}
			return origSpublish(ch, raw);
		});

		sender.wrapped.publish('old-room', 'msg', { from: 'old' });
		const oldSub = sender.subs[sender.subs.length - 1];

		// Back-to-back deactivate() and activate(platform2) without awaiting deactivate() first.
		const platform2 = mockPlatform();
		platform2.subscribers = () => 1;
		const deactivating = sender.bus.deactivate();
		await sender.bus.activate(platform2);
		await sender.bus.follow('new-room');

		// A stray message on the detached old subscriber must not leak into platform2.
		oldSub._listeners.get('smessage')('uws:sharded:old-room', JSON.stringify({
			instanceId: 'other-peer',
			topic: 'old-room',
			event: 'msg',
			data: { from: 'detached' }
		}));
		expect(platform2.published).toHaveLength(0);

		// New publishes on platform2 use a clean queue independent of the draining snapshot.
		const wrapped2 = sender.bus.wrap(platform2);
		wrapped2.publish('new-room', 'msg', { from: 'new' });
		await vi.advanceTimersByTimeAsync(1);
		expect(receiver.platform.published.filter(f => f.topic === 'new-room').map(f => f.data)).toEqual([{ from: 'new' }]);

		// Finish the old drain.
		drainGate.resolve();
		await deactivating;

		expect(receiver.platform.published.filter(f => f.topic === 'old-room').map(f => f.data)).toEqual([{ from: 'old' }]);
		// The new activation's subscriber is still live and receives remote publishes.
		await origSpublish('uws:sharded:new-room', JSON.stringify({
			instanceId: 'remote-peer',
			topic: 'new-room',
			event: 'msg',
			data: { from: 'remote' }
		}));
		expect(platform2.published.filter(f => f.topic === 'new-room' && f.data?.from === 'remote')).toHaveLength(1);
	});

	it('waits for an already in-flight chunk when stolen queue is empty and emits __realtime.gap if it fails', async () => {
		const sender = await openBus();
		const receiver = await openBus();
		await receiver.bus.follow('inflight-fail');
		receiver.counts.set('inflight-fail', 1);

		const failGate = Promise.withResolvers();
		const origSpublish = client.redis.spublish.bind(client.redis);
		vi.spyOn(client.redis, 'spublish').mockImplementation((ch, raw) => {
			const env = JSON.parse(raw);
			if (env.topic === 'inflight-fail' && env.event !== GAP_EVENT) return failGate.promise;
			return origSpublish(ch, raw);
		});

		sender.wrapped.publish('inflight-fail', 'msg', { n: 1 });
		await vi.advanceTimersByTimeAsync(0);
		const deactivating = sender.bus.deactivate();
		let done = false;
		deactivating.then(() => { done = true; });
		await Promise.resolve();
		expect(done).toBe(false);

		failGate.reject(new Error('write failed mid-flight'));
		await deactivating;
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);
		expect(receiver.platform.published.filter(f => f.event === GAP_EVENT).map(f => f.topic)).toEqual(['inflight-fail']);
	});

	it('emits __realtime.gap when an already in-flight chunk times out during deactivate() and unblocks re-activation', async () => {
		const sender = await openBus();
		const receiver = await openBus();
		for (const topic of ['inflight-timeout', 'after-reopen']) {
			await receiver.bus.follow(topic);
			receiver.counts.set(topic, 1);
		}

		const origSpublish = client.redis.spublish.bind(client.redis);
		vi.spyOn(client.redis, 'spublish').mockImplementation((ch, raw) => {
			const env = JSON.parse(raw);
			if (env.topic === 'inflight-timeout' && env.event !== GAP_EVENT) return new Promise(() => {});
			return origSpublish(ch, raw);
		});

		sender.wrapped.publish('inflight-timeout', 'msg', { n: 1 });
		await vi.advanceTimersByTimeAsync(0);
		const deactivating = sender.bus.deactivate();
		await vi.advanceTimersByTimeAsync(DEACTIVATE_DRAIN_DEADLINE_MS);
		await deactivating;
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);
		expect(receiver.platform.published.filter(f => f.event === GAP_EVENT).map(f => f.topic)).toEqual(['inflight-timeout']);

		// Re-activating must not be blocked by the previous stalled flight.
		const platform2 = mockPlatform();
		platform2.subscribers = () => 1;
		await sender.bus.activate(platform2);
		sender.bus.wrap(platform2).publish('after-reopen', 'msg', { n: 2 });
		await vi.advanceTimersByTimeAsync(1);
		expect(receiver.platform.published.filter(f => f.topic === 'after-reopen').map(f => f.data)).toEqual([{ n: 2 }]);
	});
});
