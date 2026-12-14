import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { DEACTIVATE_DRAIN_DEADLINE_MS } from '../../src/redis/_relay-queue.js';
import { GAP_EVENT, GAP_HOLD_MS } from '../../src/redis/_gap-notices.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';

function connectedPlatform() {
	const p = mockPlatform();
	const sockets = [];
	p.sendTo = (filter) => {
		let matched = 0;
		for (const ws of sockets) if (filter(ws.getUserData())) matched++;
		return matched;
	};
	p.subscribers = (topic) => sockets.filter(ws => ws.isSubscribed(topic)).length;
	p.connect = (...topics) => {
		const ws = mockWs({});
		sockets.push(ws);
		for (const topic of topics) p.subscribe(ws, topic);
		return ws;
	};
	return p;
}

describe('pubsub bus deactivate() relay queue drain and gap notices', () => {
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
		const platform = connectedPlatform();
		const subs = [];
		const tracked = {
			...source,
			duplicate(overrides) {
				const dup = source.duplicate(overrides);
				subs.push(dup);
				return dup;
			}
		};
		const bus = createPubSubBus(tracked, options);
		buses.push(bus);
		await bus.activate(platform);
		return { bus, platform, wrapped: bus.wrap(platform), subs };
	}

	it('drains queued single and batched publishes on deactivate() when Redis is healthy', async () => {
		const sender = await openBus();
		const receiver = await openBus();
		receiver.platform.connect('room', 'board', 'chat');

		// Queue single, batch, and publishBatched envelopes without advancing the setImmediate relay tick.
		sender.wrapped.publish('room', 'msg', { n: 1 });
		sender.wrapped.batch([{ topic: 'chat', event: 'msg', data: { n: 2 } }]);
		sender.wrapped.publishBatched([
			{ topic: 'room', event: 'msg', data: { n: 3 } },
			{ topic: 'board', event: 'msg', data: { n: 4 } }
		]);

		expect(receiver.platform.published).toHaveLength(0);

		const sub = sender.subs[sender.subs.length - 1];
		const disconnect = vi.spyOn(sub, 'disconnect');

		await sender.bus.deactivate();

		expect(disconnect).toHaveBeenCalledTimes(1);
		expect(receiver.platform.published.filter(f => f.topic === 'room' && f.event === 'msg').map(f => f.data.n)).toEqual([1, 3]);
		expect(receiver.platform.published.filter(f => f.topic === 'chat' && f.event === 'msg').map(f => f.data.n)).toEqual([2]);
		expect(receiver.platform.published.filter(f => f.topic === 'board' && f.event === 'msg').map(f => f.data.n)).toEqual([4]);
		expect(receiver.platform.published.filter(f => f.event === GAP_EVENT)).toHaveLength(0);
	});

	it('emits __realtime.gap for every queued topic (including batched topics) when drain fails before closing sockets', async () => {
		const sender = await openBus();
		const receiver = await openBus();
		receiver.platform.connect('room', 'board', 'chat');

		const order = [];
		const sub = sender.subs[sender.subs.length - 1];
		const origDisconnect = sub.disconnect.bind(sub);
		sub.disconnect = () => { order.push('disconnect'); return origDisconnect(); };

		sender.wrapped.publish('room', 'msg', { n: 1 });
		sender.wrapped.publishBatched([
			{ topic: 'board', event: 'msg', data: { n: 2 } },
			{ topic: 'chat', event: 'msg', data: { n: 3 } }
		]);

		// Fail the queued drain pipeline once, then let the final gap notice publish succeed.
		const origPipeline = client.redis.pipeline.bind(client.redis);
		let failedOnce = false;
		vi.spyOn(client.redis, 'pipeline').mockImplementation(() => {
			if (!failedOnce) {
				failedOnce = true;
				return {
					publish() { return this; },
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
		receiver.platform.connect('stalled-room');

		const origPublish = client.redis.publish.bind(client.redis);
		vi.spyOn(client.redis, 'publish').mockImplementation((ch, raw) => {
			const env = JSON.parse(raw);
			// Regular publish hangs forever; gap notice succeeds immediately.
			if (env.event !== GAP_EVENT) return new Promise(() => {});
			return origPublish(ch, raw);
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
		receiver.platform.connect('old-room', 'new-room');

		const drainGate = Promise.withResolvers();
		const origPublish = client.redis.publish.bind(client.redis);
		vi.spyOn(client.redis, 'publish').mockImplementation((ch, raw) => {
			const env = JSON.parse(raw);
			if (env.topic === 'old-room') {
				return drainGate.promise.then(() => origPublish(ch, raw));
			}
			return origPublish(ch, raw);
		});

		sender.wrapped.publish('old-room', 'msg', { from: 'old' });
		const oldSub = sender.subs[sender.subs.length - 1];

		// Back-to-back deactivate() and activate(platform2) without awaiting deactivate() first.
		const platform2 = connectedPlatform();
		platform2.connect('old-room', 'new-room');
		const deactivating = sender.bus.deactivate();
		await sender.bus.activate(platform2);

		// A stray message on the detached old subscriber must not leak into platform2.
		oldSub._listeners.get('message')('uws:pubsub', JSON.stringify({
			instanceId: 'other-peer',
			topic: 'old-room',
			event: 'msg',
			data: { from: 'detached' }
		}));
		expect(platform2.published).toHaveLength(0);

		// New publishes on platform2 use a fresh clean queue independent of the draining snapshot.
		const wrapped2 = sender.bus.wrap(platform2);
		wrapped2.publish('new-room', 'msg', { from: 'new' });
		await vi.advanceTimersByTimeAsync(1);
		expect(receiver.platform.published.filter(f => f.topic === 'new-room').map(f => f.data)).toEqual([{ from: 'new' }]);

		// Finish the old drain.
		drainGate.resolve();
		await deactivating;

		expect(receiver.platform.published.filter(f => f.topic === 'old-room').map(f => f.data)).toEqual([{ from: 'old' }]);
		// The new activation's subscriber is still live and receives remote publishes.
		await client.redis.publish('uws:pubsub', JSON.stringify({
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
		receiver.platform.connect('inflight-fail');

		const failGate = Promise.withResolvers();
		const origPublish = client.redis.publish.bind(client.redis);
		vi.spyOn(client.redis, 'publish').mockImplementation((ch, raw) => {
			const env = JSON.parse(raw);
			if (env.topic === 'inflight-fail' && env.event !== GAP_EVENT) return failGate.promise;
			return origPublish(ch, raw);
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
		receiver.platform.connect('inflight-timeout', 'after-reopen');

		const origPublish = client.redis.publish.bind(client.redis);
		vi.spyOn(client.redis, 'publish').mockImplementation((ch, raw) => {
			const env = JSON.parse(raw);
			if (env.topic === 'inflight-timeout' && env.event !== GAP_EVENT) return new Promise(() => {});
			return origPublish(ch, raw);
		});

		sender.wrapped.publish('inflight-timeout', 'msg', { n: 1 });
		await vi.advanceTimersByTimeAsync(0);
		const deactivating = sender.bus.deactivate();
		await vi.advanceTimersByTimeAsync(DEACTIVATE_DRAIN_DEADLINE_MS);
		await deactivating;
		await vi.advanceTimersByTimeAsync(GAP_HOLD_MS);
		expect(receiver.platform.published.filter(f => f.event === GAP_EVENT).map(f => f.topic)).toEqual(['inflight-timeout']);

		// Re-activating must not be blocked by the previous stalled flight.
		const platform2 = connectedPlatform();
		await sender.bus.activate(platform2);
		sender.bus.wrap(platform2).publish('after-reopen', 'msg', { n: 2 });
		await vi.advanceTimersByTimeAsync(1);
		expect(receiver.platform.published.filter(f => f.topic === 'after-reopen').map(f => f.data)).toEqual([{ n: 2 }]);
	});
});
