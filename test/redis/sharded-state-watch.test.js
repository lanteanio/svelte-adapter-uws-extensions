import { it, expect, vi } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';

it('reconciles silent shard loss and stops old watchdogs across deactivate and restart', async () => {
	const timers = new Set();
	setRuntimeEnv({ timers: {
		set: (cb, ms) => { const h = { cb, ms, unref() {} }; timers.add(h); return h; },
		clear: (h) => timers.delete(h)
	} });
	const client = mockRedisClient();
	const node = client.redis.duplicate();
	const slots = [[0, 16383, ['127.0.0.1', 6379, 'master']]];
	node.cluster = async (cmd) => cmd === 'MYID' ? 'master' : slots;
	client.redis.nodes = () => [node];
	client.redis.cluster = node.cluster;
	client.redis.refreshSlotsCache = (cb) => cb?.();
	let subscriber;
	const duplicate = node.duplicate.bind(node);
	node.duplicate = (...args) => {
		subscriber = duplicate(...args);
		subscriber.status = 'ready';
		subscriber.condition = { subscriber: { channels: () => [...subscriber._shardedChannels] } };
		return subscriber;
	};
	const bus = createShardedBus(client);
	const flush = async () => { for (let n = 0; n < 30; n++) await Promise.resolve(); };
	try {
		await Promise.all([bus.activate(mockPlatform()), bus.activate(mockPlatform())]);
		expect([...timers].filter((h) => h.ms === 1000)).toHaveLength(1);
		await bus.follow('room');
		const oldTick = [...timers].find((h) => h.ms === 1000);
		expect(oldTick).toBeDefined();
		subscriber._shardedChannels.clear();
		timers.delete(oldTick);
		oldTick.cb();
		for (const h of [...timers]) { if (h.ms === 0) { timers.delete(h); h.cb(); } }
		await flush();
		expect(subscriber._shardedChannels.has('uws:sharded:room')).toBe(true);
		await bus.deactivate();
		expect([...timers].filter((h) => h.ms === 1000)).toHaveLength(0);
		await Promise.all([bus.activate(mockPlatform()), bus.activate(mockPlatform())]);
		expect([...timers].filter((h) => h.ms === 1000)).toHaveLength(1);
		await bus.follow('room');
		const count = timers.size;
		oldTick.cb();
		await flush();
		expect(timers.size).toBe(count);
		await bus.deactivate();
		oldTick.cb();
		expect([...timers].filter((h) => h.ms === 1000)).toHaveLength(0);
	} finally {
		await bus.deactivate();
		resetRuntimeEnv();
	}
});

it('checks every followed channel on each one-second tick, a bounded slice per event-loop turn', async () => {
	const ticks = [];
	setRuntimeEnv({ timers: {
		set: (cb, ms, ...a) => {
			if (ms !== 1000) return setTimeout(cb, ms, ...a);
			const h = { cb, unref() {} };
			ticks.push(h);
			return h;
		},
		clear: (h) => {
			const i = ticks.indexOf(h);
			if (i >= 0) ticks.splice(i, 1); else clearTimeout(h);
		}
	} });
	const client = mockRedisClient();
	const node = client.redis.duplicate();
	const sub = node.duplicate();
	const slots = [[0, 16383, ['127.0.0.1', 6379, 'master']]];
	node.cluster = async (cmd) => cmd === 'MYID' ? 'master' : slots;
	client.redis.nodes = () => [node];
	client.redis.cluster = node.cluster;
	client.redis.refreshSlotsCache = (cb) => cb?.();
	node.duplicate = () => sub;
	// The shape ioredis 5 keeps: a server SUNSUBSCRIBE absorbed by another
	// command removes the channel here and emits nothing.
	const set = {};
	let lookups = 0;
	const channels = new Proxy(set, {
		getOwnPropertyDescriptor(target, key) {
			lookups++;
			return Reflect.getOwnPropertyDescriptor(target, key);
		}
	});
	const seen = [];
	sub.status = 'ready';
	sub.condition = { subscriber: { set: { ssubscribe: channels } } };
	sub.ssubscribe = async (...names) => {
		for (const name of names) { seen.push(name); set[name] = true; }
		return names.length;
	};
	const total = 20000;
	const bus = createShardedBus(client);
	try {
		await bus.activate(mockPlatform());
		await bus.followBatch(Array.from({ length: total }, (_, i) => 'room-' + i));
		expect(seen).toHaveLength(total);
		expect(ticks).toHaveLength(1);
		const dropped = ['uws:sharded:room-0', 'uws:sharded:room-10000', 'uws:sharded:room-19999'];
		for (const channel of dropped) delete set[channel];
		seen.length = 0;
		lookups = 0;

		ticks.shift().cb();
		// One turn reads a slice, not all of them.
		expect(lookups).toBeGreaterThan(0);
		expect(lookups).toBeLessThanOrEqual(4096);
		for (let turn = 0; turn < 500 && seen.length < dropped.length; turn++) {
			await new Promise((resolve) => setImmediate(resolve));
		}
		// One-second timers fire only when the test calls them, so the rest of
		// the sweep ran without a second check: every dropped channel is
		// subscribed again after one.
		expect(seen.sort()).toEqual([...dropped].sort());
		expect(lookups).toBe(total);
	} finally {
		await bus.deactivate();
		resetRuntimeEnv();
	}
});

it('moves to a new master nobody announced, delivers from the old one until then and closes it', async () => {
	vi.useFakeTimers();
	setRuntimeEnv({ clock: { monotonic: () => Date.now() } });
	const client = mockRedisClient();
	let owner = 'a', reads = 0, answer;
	const slots = () => [[0, 16383, ['127.0.0.1', 6379, owner]]];
	const subs = {};
	const node = (id) => {
		const conn = client.redis.duplicate();
		conn.cluster = async (cmd) => cmd === 'MYID' ? id : slots();
		const duplicate = conn.duplicate.bind(conn);
		conn.duplicate = (...args) => {
			const sub = duplicate(...args);
			sub.status = 'ready';
			sub.disconnect = vi.fn();
			(subs[id] ??= []).push(sub);
			return sub;
		};
		return conn;
	};
	const nodes = { a: node('a'), b: node('b') };
	client.redis.nodes = () => [nodes.a, nodes.b];
	client.redis.cluster = async () => { reads++; return slots(); };
	client.redis.refreshSlotsCache = (cb) => cb?.();
	const platform = mockPlatform();
	const bus = createShardedBus(client);
	const deliver = (sub, data) => sub._listeners.get('smessage')('uws:sharded:room', JSON.stringify({ instanceId: 'peer', topic: 'room', event: 'e', data }));
	const got = () => platform.published.filter((f) => f.event === 'e').map((f) => f.data);
	try {
		await bus.activate(platform);
		await bus.follow('room');
		await vi.advanceTimersByTimeAsync(9000);
		expect(reads).toBe(0);

		owner = 'b';
		const subscribe = subs.b[0].ssubscribe.bind(subs.b[0]);
		subs.b[0].ssubscribe = async (...channels) => { await new Promise((resolve) => { answer = resolve; }); return subscribe(...channels); };
		await vi.advanceTimersByTimeAsync(2000);
		expect(reads).toBe(1);
		expect(subs.b).toHaveLength(1);
		expect(subs.a[0].disconnect).not.toHaveBeenCalled();
		deliver(subs.a[0], 'before');
		answer();
		await vi.advanceTimersByTimeAsync(0);
		deliver(subs.a[0], 'old connection');
		deliver(subs.b[0], 'after');
		expect(got()).toEqual(['before', 'after']);
		await vi.advanceTimersByTimeAsync(100);
		expect(subs.a[0].disconnect).toHaveBeenCalledTimes(1);
		expect(subs.b[0].disconnect).not.toHaveBeenCalled();
		subs.b[0].ssubscribe = subscribe;
		await bus.follow('later');
		expect(subs.a.concat(subs.b).filter((sub) => sub._shardedChannels.has('uws:sharded:later'))).toEqual([subs.b[0]]);
	} finally {
		await bus.deactivate();
		resetRuntimeEnv();
		vi.useRealTimers();
	}
});
