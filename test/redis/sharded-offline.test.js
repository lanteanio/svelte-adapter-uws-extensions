import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { SUBSCRIBER_RESTORING, SUBSCRIBER_RESTORED } from '../../src/shared/redis-subscriber.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { captureRegistered } from '../helpers/diagnostic-line.js';
import { EXTENSIONS_ERROR_IDS } from '../../src/error-registry.js';

const channel = topic => 'uws:sharded:' + topic;
const reply = message => Object.assign(new Error(message), { name: 'ReplyError' });

describe('unavailable shard subscriptions', () => {
	let client, sub, bus, platform, breaker;
	beforeEach(() => {
		bus = breaker = undefined;
		vi.useFakeTimers();
		setRuntimeEnv({ clock: { monotonic: () => Date.now() } });
		client = mockRedisClient();
		const duplicate = client.duplicate.bind(client);
		client.duplicate = options => {
			sub = duplicate(options);
			sub.status = 'ready';
			return sub;
		};
		platform = mockPlatform();
		platform.subscribers = () => 1;
	});

	afterEach(async () => {
		await bus?.deactivate();
		breaker?.destroy();
		resetRuntimeEnv();
		vi.useRealTimers();
	});

	const gaps = () => platform.published.filter(f => f.event === '__realtime.gap').map(f => f.topic);
	const wanted = () => bus.localSubjects(platform).map(entry => entry.topic);
	const ready = () => {
		sub.status = 'ready';
		sub._listeners.get('ready')();
	};

	it.each(['subscribe', 'subscribeBatch'])('shares a failed command across %s waiters and keeps only live sockets', async hook => {
		bus = createShardedBus(client, { shardKey: () => 'shared' });
		await bus.activate(platform);
		const pending = Promise.withResolvers();
		const subscribe = vi.spyOn(sub, 'ssubscribe').mockReturnValueOnce(pending.promise);
		const a = {}, b = {}, c = {};
		const first = bus.hooks[hook](a, hook === 'subscribe' ? 'a' : ['a']);
		const both = Promise.all([first, bus.hooks.subscribeBatch(b, ['a', 'b'])]);
		await bus.hooks.close(a);
		pending.reject(new Error('connection lost'));
		await both;
		await bus.hooks.subscribe(c, 'a');
		await bus.hooks.close(b);
		expect(wanted()).toEqual(['a']);
		expect(subscribe).toHaveBeenCalledTimes(1);
		await vi.advanceTimersByTimeAsync(2000);
		expect(gaps()).toEqual(['a']);
		expect(sub._shardedChannels).toEqual(new Set([channel('shared')]));
		await bus.hooks.close(c);
		expect(sub._shardedChannels.size).toBe(0);
	});

	it('counts only admitted failures, sends nothing while disconnected and repairs under an open circuit', async () => {
		breaker = createCircuitBreaker({ failureThreshold: 2, resetTimeout: 30000 });
		bus = createShardedBus(client, { breaker });
		await bus.activate(platform);
		await bus.follow('healthy');
		const subscribe = vi.spyOn(sub, 'ssubscribe');
		const unsubscribe = vi.spyOn(sub, 'sunsubscribe');
		const failure = vi.spyOn(breaker, 'failure');
		sub.status = 'reconnecting';
		await bus.follow('a');
		await bus.followBatch(['a', 'b', 'gone']);
		await bus.hooks.subscribe({}, 'c');
		await bus.hooks.subscribeBatch({}, ['d']);
		await bus.unfollow('a');
		await bus.unfollow('gone');
		expect(breaker.state).toBe('broken');
		await vi.advanceTimersByTimeAsync(7000);
		expect(subscribe).not.toHaveBeenCalled();
		expect(unsubscribe).not.toHaveBeenCalled();
		ready();
		await vi.advanceTimersByTimeAsync(1001);
		expect(subscribe.mock.calls).toEqual([['a', 'b', 'c', 'd'].map(channel)]);
		expect(gaps()).toEqual(['a', 'b', 'c', 'd']);
		// The repair is not the breaker's probe and gives it no verdict.
		expect(failure).toHaveBeenCalledTimes(2);
		expect(breaker.state).toBe('broken');
		await bus.unfollow('a');
		expect(sub._shardedChannels.has(channel('a'))).toBe(false);
	});

	it.each([true, false])('keeps only acknowledged chunks on a partial batch unless Redis refused it (refused=%s)', async refused => {
		bus = createShardedBus(client);
		await bus.activate(platform);
		const topics = Array.from({ length: 1025 }, (_, i) => 't' + i);
		const send = sub.ssubscribe.bind(sub);
		const subscribe = vi.spyOn(sub, 'ssubscribe').mockImplementationOnce(send)
			.mockRejectedValueOnce(reply(refused ? 'NOPERM' : 'LOADING data'));
		const batch = bus.followBatch(topics);
		if (refused) {
			await expect(batch).rejects.toThrow('NOPERM');
			expect(wanted()).toEqual([]);
			await vi.advanceTimersByTimeAsync(4000);
			expect(sub._shardedChannels.size).toBe(0);
			expect(gaps()).toEqual([]);
			return;
		}
		await batch;
		expect(sub._shardedChannels.size).toBe(512);
		await vi.advanceTimersByTimeAsync(2100);
		expect(subscribe.mock.calls.slice(2).flat()).toEqual(topics.slice(512).map(channel));
		expect(gaps()).toEqual(topics.slice(512));
	});

	it.each(['followBatch', 'subscribeBatch'])('cancels repair when an earlier refusal rolls back an offline %s', async method => {
		bus = createShardedBus(client);
		await bus.activate(platform);
		const socket = {};
		const follow = topics => method === 'followBatch' ? bus.followBatch(topics) : bus.hooks.subscribeBatch(socket, topics);
		const pending = Promise.withResolvers();
		const subscribe = vi.spyOn(sub, 'ssubscribe').mockReturnValueOnce(pending.promise);
		const undo = vi.spyOn(sub, 'sunsubscribe');
		const first = follow(['denied']);
		sub.status = 'reconnecting';
		const topics = Array.from({ length: 1100 }, (_, i) => 'lost' + i);
		const later = follow(['denied', ...topics]);
		const outcomes = Promise.allSettled([first, later]);
		await vi.advanceTimersByTimeAsync(1);
		await bus.follow(topics[300]);
		pending.reject(reply('NOPERM'));
		expect((await outcomes).map(r => r.reason.message)).toEqual(['NOPERM', 'NOPERM']);
		expect(wanted()).toEqual([topics[300]]);
		expect(undo).not.toHaveBeenCalled();
		ready();
		await vi.advanceTimersByTimeAsync(3000);
		expect(subscribe.mock.calls.slice(1)).toEqual([[channel(topics[300])]]);
		expect(gaps()).toEqual([topics[300]]);
		await bus.unfollow(topics[300]);
		expect(sub._shardedChannels.size).toBe(0);
		await follow(topics);
		expect(sub._shardedChannels.size).toBe(topics.length);
	});

	it('drops a timed-out prefix without retrying released channels or undoing a new follower', async () => {
		bus = createShardedBus(client);
		await bus.activate(platform);
		const socket = {};
		const topics = Array.from({ length: 1400 }, (_, i) => 't' + i);
		const send = sub.ssubscribe.bind(sub);
		const subscribe = vi.spyOn(sub, 'ssubscribe').mockImplementationOnce(send).mockImplementationOnce(async (...names) => {
			await send(...names);
			throw new Error('Command timed out');
		});
		await bus.hooks.subscribeBatch(socket, topics);
		const gate = Promise.withResolvers();
		const release = sub.sunsubscribe.bind(sub);
		const undo = vi.spyOn(sub, 'sunsubscribe').mockImplementationOnce(async (...names) => {
			await gate.promise;
			return release(...names);
		});
		const closing = bus.hooks.close(socket);
		expect(undo).toHaveBeenCalledTimes(1);
		await bus.follow(topics[800]);
		await vi.advanceTimersByTimeAsync(2200);
		expect(subscribe.mock.calls.slice(2)).toEqual([[channel(topics[800])]]);
		gate.resolve();
		await closing;
		expect(undo.mock.calls.map(names => names.length)).toEqual([512, 511]);
		expect(gaps()).toEqual([topics[800]]);
		expect(sub._shardedChannels).toEqual(new Set([channel(topics[800])]));
		await bus.unfollow(topics[800]);
		expect(sub._shardedChannels.size).toBe(0);
	});

	it('cancels unsent channels before a slow cleanup and respects a new refusal', async () => {
		bus = createShardedBus(client);
		await bus.activate(platform);
		const socket = {};
		const topics = Array.from({ length: 1025 }, (_, i) => 't' + i);
		const send = sub.ssubscribe.bind(sub);
		const subscribe = vi.spyOn(sub, 'ssubscribe').mockImplementationOnce(send).mockRejectedValueOnce(reply('LOADING'));
		await bus.hooks.subscribeBatch(socket, topics);
		const gate = Promise.withResolvers();
		const release = sub.sunsubscribe.bind(sub);
		const undo = vi.spyOn(sub, 'sunsubscribe').mockImplementationOnce(async (...names) => {
			await gate.promise;
			return release(...names);
		});
		const closing = bus.hooks.close(socket);
		try {
			subscribe.mockRejectedValueOnce(reply('NOPERM'));
			await expect(bus.follow(topics[1024])).rejects.toThrow('NOPERM');
			expect(wanted()).toEqual([]);
			await vi.advanceTimersByTimeAsync(2000);
			expect(subscribe).toHaveBeenCalledTimes(3);
		} finally {
			gate.resolve();
			await closing;
		}
		expect(undo.mock.calls.map(names => names.length)).toEqual([512]);
		expect(sub._shardedChannels.size).toBe(0);
		expect(gaps()).toEqual([]);
	});

	it('retains the list across another cut and spaces the two rounds ten seconds apart', async () => {
		bus = createShardedBus(client);
		await bus.activate(platform);
		sub.status = 'reconnecting';
		await bus.followBatch(['first', 'left']);
		await bus.unfollow('left');
		const during = Promise.withResolvers();
		const subscribe = vi.spyOn(sub, 'ssubscribe').mockReturnValueOnce(during.promise);
		ready();
		await vi.advanceTimersByTimeAsync(1);
		sub.status = 'reconnecting';
		during.reject(new Error('disconnected'));
		await vi.advanceTimersByTimeAsync(50);
		expect(gaps()).toEqual([]);
		ready();
		await vi.advanceTimersByTimeAsync(1000);
		expect(subscribe.mock.calls).toEqual([[channel('first')], [channel('first')]]);
		expect(gaps()).toEqual(['first']);
		sub.status = 'reconnecting';
		await bus.follow('second');
		ready();
		await vi.advanceTimersByTimeAsync(9999);
		expect(gaps()).toEqual(['first']);
		await vi.advanceTimersByTimeAsync(1);
		expect(gaps()).toEqual(['first', 'second']);
	});

	it('waits for the new connection if another cut interrupts the gap hold', async () => {
		bus = createShardedBus(client);
		await bus.activate(platform);
		sub.status = 'reconnecting';
		await bus.follow('room');
		ready();
		await vi.advanceTimersByTimeAsync(100);
		expect(sub._shardedChannels.has(channel('room'))).toBe(true);
		sub.status = 'reconnecting';
		await vi.advanceTimersByTimeAsync(1100);
		expect(gaps()).toEqual([]);
		sub._listeners.get(SUBSCRIBER_RESTORING)();
		ready();
		sub._listeners.get(SUBSCRIBER_RESTORED)();
		await vi.advanceTimersByTimeAsync(1001);
		expect(gaps()).toEqual(['room']);
	});

	it('repairs a new follower whose previous unsubscribe lost its reply', async () => {
		bus = createShardedBus(client);
		await bus.activate(platform);
		const pending = Promise.withResolvers();
		const cleanup = Promise.withResolvers();
		const send = sub.ssubscribe.bind(sub);
		vi.spyOn(sub, 'ssubscribe').mockImplementationOnce(async (...names) => {
			await pending.promise;
			return send(...names);
		});
		const undo = sub.sunsubscribe.bind(sub);
		vi.spyOn(sub, 'sunsubscribe').mockImplementationOnce(async name => {
			await undo(name);
			return cleanup.promise;
		});
		const a = {}, b = {};
		const first = bus.hooks.subscribeBatch(a, ['stays', 'left']);
		await bus.hooks.unsubscribe(a, 'left');
		pending.resolve();
		await vi.advanceTimersByTimeAsync(1);
		expect(sub.sunsubscribe).toHaveBeenCalledWith(channel('left'));
		const second = bus.hooks.subscribe(b, 'left');
		sub.status = 'reconnecting';
		cleanup.reject(new Error('disconnected'));
		await Promise.all([first, second]);
		ready();
		await vi.advanceTimersByTimeAsync(1001);
		expect(sub._shardedChannels).toEqual(new Set(['stays', 'left'].map(channel)));
		expect(gaps()).toEqual(['left']);
		await bus.hooks.close(a);
		expect(sub._shardedChannels).toEqual(new Set([channel('left')]));
		await bus.hooks.close(b);
		expect(wanted()).toEqual([]);
	});

	it('keeps temporary refusals in bounded chunks', async () => {
		bus = createShardedBus(client);
		await bus.activate(platform);
		sub.status = 'reconnecting';
		const topics = Array.from({ length: 1000 }, (_, i) => 't' + i);
		await bus.followBatch(topics);
		const send = sub.ssubscribe.bind(sub);
		const subscribe = vi.spyOn(sub, 'ssubscribe').mockRejectedValue(reply('LOADING data'));
		ready();
		await vi.advanceTimersByTimeAsync(100);
		expect(subscribe.mock.calls.length).toBeLessThanOrEqual(2);
		expect(gaps()).toEqual([]);
		subscribe.mockImplementation(send);
		await vi.advanceTimersByTimeAsync(3100);
		expect(sub._shardedChannels.size).toBe(1000);
		expect(gaps()).toEqual(topics);
	});

	it('ignores a late repair verdict while a newer probe owns the breaker', async () => {
		breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 100, probeConcurrency: 1 });
		bus = createShardedBus(client, { breaker });
		await bus.activate(platform);
		await bus.follow('warm');
		const repair = Promise.withResolvers();
		const probe = Promise.withResolvers();
		vi.spyOn(client.redis, 'spublish').mockReturnValue(probe.promise);
		vi.spyOn(sub, 'ssubscribe').mockReturnValueOnce(repair.promise);
		sub.status = 'reconnecting';
		await bus.follow('room');
		ready();
		// Release the waiting repair, then trip the breaker while it runs.
		await vi.advanceTimersByTimeAsync(50);
		breaker.reset();
		await vi.advanceTimersByTimeAsync(1);
		expect(sub.ssubscribe).toHaveBeenCalledOnce();
		breaker.failure(new Error('another outage'));
		await vi.advanceTimersByTimeAsync(101);
		expect(() => breaker.guard()).toThrow();
		repair.resolve(1);
		await vi.advanceTimersByTimeAsync(1);
		expect(breaker.state).toBe('probing');
		probe.reject(new Error('still away'));
		await vi.advanceTimersByTimeAsync(1);
		expect(breaker.state).toBe('broken');
	});

	it('keeps an acknowledged sibling when the last socket leaves during cleanup and the undo loses its reply', async () => {
		bus = createShardedBus(client);
		await bus.activate(platform);
		const pending = Promise.withResolvers();
		const send = sub.ssubscribe.bind(sub);
		vi.spyOn(sub, 'ssubscribe').mockImplementationOnce(async (...names) => {
			await pending.promise;
			return send(...names);
		});
		vi.spyOn(sub, 'sunsubscribe').mockRejectedValueOnce(new Error('connection lost'));
		const socket = {};
		const batch = bus.hooks.subscribeBatch(socket, ['live', 'left']);
		await bus.hooks.unsubscribe(socket, 'left');
		pending.resolve();
		await batch;
		expect(wanted()).toEqual(['live']);
		expect(sub._shardedChannels).toEqual(new Set([channel('live')]));
		await bus.hooks.close(socket);
		expect(sub._shardedChannels.size).toBe(0);
	});

	it('carries a pending follow across an end before its acknowledgement settles', async () => {
		bus = createShardedBus(client);
		await bus.activate(platform);
		const pending = Promise.withResolvers();
		vi.spyOn(sub, 'ssubscribe').mockReturnValueOnce(pending.promise);
		const admission = bus.follow('room');
		sub.status = 'end';
		sub._listeners.get('end')();
		pending.resolve();
		await admission;
		await vi.advanceTimersByTimeAsync(2001);
		expect(sub._shardedChannels).toEqual(new Set([channel('room')]));
		expect(gaps()).toEqual(['room']);
	});

	it('does not clear a new reservation when an old repair settles', async () => {
		bus = createShardedBus(client);
		await bus.activate(platform);
		sub.status = 'reconnecting';
		await bus.follow('room');
		const pending = Promise.withResolvers();
		vi.spyOn(sub, 'ssubscribe').mockReturnValueOnce(pending.promise).mockRejectedValueOnce(new Error('timeout'));
		ready();
		await vi.advanceTimersByTimeAsync(1);
		await bus.unfollow('room');
		await bus.follow('room');
		pending.resolve();
		await vi.advanceTimersByTimeAsync(3500);
		expect(sub._shardedChannels).toEqual(new Set([channel('room')]));
		expect(gaps()).toEqual(['room']);
		await bus.unfollow('room');
		expect(wanted()).toEqual([]);
	});

	it('reports one restore refusal, delivers accepted siblings and retries only the refused channel', async () => {
		const sink = captureRegistered();
		try {
			bus = createShardedBus(client);
			await bus.activate(platform);
			sub.status = 'reconnecting';
			await bus.followBatch(['open', 'private']);
			const send = sub.ssubscribe.bind(sub);
			const subscribe = vi.spyOn(sub, 'ssubscribe').mockImplementation(async (...names) => {
				if (names.includes(channel('private'))) throw reply('NOPERM ' + channel('private'));
				return send(...names);
			});
			ready();
			await vi.advanceTimersByTimeAsync(2500);
			expect(sub._shardedChannels).toEqual(new Set([channel('open')]));
			expect(gaps()).toEqual(['open']);
			expect(sink.ids().filter(id => id === EXTENSIONS_ERROR_IDS.REDIS_RESUBSCRIBE)).toHaveLength(1);
			expect(JSON.stringify(sink.records)).not.toContain('private');
			subscribe.mockImplementation(send);
			await vi.advanceTimersByTimeAsync(10000);
			expect(subscribe.mock.calls.at(-1)).toEqual([channel('private')]);
			expect(gaps()).toEqual(['open', 'private']);
		} finally {
			sink.stop();
		}
	});
});
