import { parseSnapshot } from '../../src/redis/cursor/erase.js';
import { snapshotRows } from '../helpers/cursor-erasure.js';
import { afterEach, expect, it, vi } from 'vitest';
import { createRedisIo } from '../../src/redis/cursor/redis-io.js';
import { execMultiSlot, keySlot } from '../../src/shared/cluster.js';
import { MAX_CURSOR_RELAY_SLOT_CACHE_TOPICS, MAX_REDIS_INFLIGHT_BATCHES } from '../../src/shared/caps.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { captureRegistered } from '../helpers/diagnostic-line.js';
import { installFakeRuntimeClock, releaseRuntimeClock } from '../helpers/runtime-clock.js';

const flush = async () => { for (let i = 0; i < 30; i++) await Promise.resolve(); };
let io;
afterEach(() => { io?.dispose(); releaseRuntimeClock(); vi.useRealTimers(); });
function setup(activeTopics, snapshotIntervalMs = 100, extra = {}) {
	vi.useFakeTimers(); installFakeRuntimeClock();
	const client = mockRedisClient('test:');
	const waiting = [], batches = [];
	const pipeline = client.redis.pipeline.bind(client.redis);
	client.redis.pipeline = () => {
		const pipe = pipeline();
		const exec = pipe.exec.bind(pipe);
		return new Proxy(pipe, { get(target, key) {
			if (key === 'exec') return () => { batches.push(pipe); return new Promise(resolve => waiting.push(async () => resolve(await exec()))); };
			return target[key];
		} });
	};
	io = createRedisIo({ client, redis: client.redis, cursorTtl: 1, snapshotIntervalMs, activeTopics, ...extra });
	return { client, waiting, batches };
}

it('routes moves and batched removals from each topic through the same Cluster slot', async () => {
	const client = mockRedisClient('test:');
	const { redis } = client;
	redis.nodes = () => [];
	const channel = client.key('cursor:events');
	redis.options = { ...redis.options, keyPrefix: 'driver:' };
	const seen = [];
	redis.publish = async (target, message) => seen.push({ slot: null, target, ...JSON.parse(message) });
	redis.sendCommand = async command => {
		expect(command.name).toBe('publish');
		expect(command.args).toHaveLength(2);
		const [target, message] = command.args;
		return seen.push({ slot: command.getSlot(), target, ...JSON.parse(message) });
	};
	io = createRedisIo({ client, redis, channel, instanceId: 'publisher', cursorTtl: 1, activeTopics: new Set() });
	const topics = ['left', 'right'];
	for (const topic of topics) io.relay(topic, 'update', { key: 'socket' });
	expect(await io.removeKeysBatch(topics, 'socket')).toBe(true);
	for (const topic of topics) io.relay(topic, 'join', { key: 'socket' });
	for (const topic of topics) {
		const messages = seen.filter(message => message.topic === topic);
		expect(messages.map(message => message.event)).toEqual(['update', 'remove', 'join']);
		expect(messages.every(message => message.slot === keySlot(redis.options.keyPrefix + io.hashKey(topic)) &&
			message.target === channel && message.instanceId === 'publisher')).toBe(true);
	}
});

it('reuses the Cluster route slot for a topic and evicts it when the cache fills', () => {
	const client = mockRedisClient('test:');
	const { redis } = client;
	redis.nodes = () => [];
	const key = vi.spyOn(client, 'key');
	redis.sendCommand = async command => { command.getSlot(); };
	io = createRedisIo({ client, redis, channel: 'moves', instanceId: 'publisher', cursorTtl: 1, activeTopics: new Set() });
	const routeKey = 'cursor:{room}';
	const routeComputations = () => key.mock.calls.filter(([name]) => name === routeKey).length;
	for (let i = 0; i < 3; i++) io.relay('room', 'join', { key: 'socket' });
	expect(routeComputations()).toBe(1);
	for (let i = 0; i < MAX_CURSOR_RELAY_SLOT_CACHE_TOPICS; i++) io.relay('other-' + i, 'join', { key: 'socket' });
	io.relay('room', 'join', { key: 'socket' });
	expect(routeComputations()).toBe(2);
});

it('removes a disconnected cursor on its Cluster master while subscribe is parked and keeps later and unrelated moves', async () => {
	const client = mockRedisClient('test:');
	const { redis } = client;
	redis.nodes = () => [];
	const subscription = Promise.withResolvers();
	const subscriber = client.duplicate();
	subscriber.subscribe = () => subscription.promise;
	client.duplicate = () => subscriber;
	const seen = [];
	redis.sendCommand = async command => { seen.push(JSON.parse(command.args[1])); };
	io = createRedisIo({ client, redis, channel: 'moves', instanceId: 'publisher', cursorTtl: 1,
		activeTopics: new Set(), watchedTopics: () => [], inUse: () => false });
	const ready = io.ensureSubscriber({});
	io.relay('room', 'join', { key: 'gone' });
	io.relay('room', 'update', { key: 'gone', data: 'old' });
	io.relay('room', 'bulk', [{ key: 'same-room' }, { key: 'gone' }, { key: 'another' }]);
	io.relay('room', 'bulk', [{ key: 'gone' }]);
	io.relay('elsewhere', 'update', { key: 'gone', data: 'other room' });
	await redis.hset(io.hashKey('room'), 'gone', 'stored');
	let removed;
	const erase = io.removeEntriesBatch([['room', 'gone']]).then(result => { removed = result; });
	try {
		await flush();
		expect(removed).toBe(true);
		expect(await redis.hget(io.hashKey('room'), 'gone')).toBeNull();
		expect(seen.map(e => e.event)).toEqual(['remove']);
		io.relay('room', 'update', { key: 'gone', data: 'new' });
	} finally { subscription.resolve(1); await ready; await erase; }
	await flush();
	expect(seen.map(e => [e.topic, e.event, e.payload])).toEqual([
		['room', 'remove', { key: 'gone' }],
		['room', 'bulk', [{ key: 'same-room' }, { key: 'another' }]],
		['elsewhere', 'update', { key: 'gone', data: 'other room' }],
		['room', 'update', { key: 'gone', data: 'new' }]
	]);
});

it.each([false, true])('keeps REMOVE ahead of a rejoin with a busy client budget (Cluster: %s)', async clustered => {
	const client = mockRedisClient('test:');
	const { redis } = client;
	if (clustered) {
		redis.nodes = () => [redis];
		redis.slots = Array.from({ length: 16384 }, (_, slot) => ['owner-' + (slot % 16)]);
	}
	const seen = [];
	const blocked = [];
	const origPipeline = redis.pipeline.bind(redis);
	redis.pipeline = () => {
		const pipe = origPipeline();
		const cmds = [];
		const proxy = new Proxy(pipe, { get(target, name) {
			if (name === 'exec') return () => {
				if (cmds.some(c => c[0] === 'get' && String(c[1]).startsWith('blocker:'))) {
					return new Promise(resolve => blocked.push(() => resolve(pipe.exec())));
				}
				return pipe.exec();
			};
			if (typeof target[name] === 'function') return (...args) => {
				cmds.push([name, ...args]);
				target[name](...args);
				return proxy;
			};
			return target[name];
		} });
		return proxy;
	};
	redis.sendCommand = async command => { seen.push(JSON.parse(command.args[1])); };
	redis.publish = async (_channel, message) => { seen.push(JSON.parse(message)); };
	let activation;
	io = createRedisIo({
		client, redis, channel: 'moves', instanceId: 'publisher', cursorTtl: 1,
		activeTopics: new Set(), activationOf: (topic, key) => (topic === 'room' && key === 'socket' ? activation : undefined)
	});
	await redis.hset(io.hashKey('room'), 'socket', 'old-snapshot');
	const fillers = Array.from({ length: MAX_REDIS_INFLIGHT_BATCHES }, (_, i) =>
		execMultiSlot(redis, [['get', `blocker:{slot-${i}}`]])
	);
	await flush();
	expect(blocked).toHaveLength(MAX_REDIS_INFLIGHT_BATCHES);
	let removed;
	const removal = io.removeEntriesBatch([['room', 'socket']]).then(result => { removed = result; });
	// Cursor rejoins immediately while the eviction HDEL is still queued behind the client budget.
	activation = 2;
	await redis.hset(io.hashKey('room'), 'socket', 'rejoined-snapshot');
	io.relay('room', 'join', { key: 'socket' });
	io.relay('room', 'update', { key: 'socket', data: { x: 7 } });
	await flush();
	expect(seen.map(e => e.event)).toEqual(['remove', 'join', 'update']);
	for (const release of blocked.splice(0)) release();
	await Promise.all([...fillers, removal]);
	expect(removed).toBe(true);
	expect(await redis.hget(io.hashKey('room'), 'socket')).toBe('rejoined-snapshot');
});

it('bounds relays while subscribe is pending and rejects oversized outbound frames', async () => {
	const client = mockRedisClient('test:');
	const subscriber = client.duplicate(), gate = Promise.withResolvers();
	subscriber.subscribe = () => gate.promise;
	client.duplicate = () => subscriber;
	const send = vi.spyOn(client.redis, 'publish').mockResolvedValue(1);
	const dropped = vi.fn();
	io = createRedisIo({
		client, redis: client.redis, channel: 'moves', instanceId: 'publisher', cursorTtl: 1,
		activeTopics: new Set(), watchedTopics: () => [], inUse: () => false,
		validator: { maxBytes: 512 }, inputDropped: dropped
	});
	const ready = io.ensureSubscriber({});
	io.relay('room', 'update', { key: 'one', data: 'x'.repeat(513) });
	for (let i = 0; i < 4097; i++) io.relay('room', 'update', { key: String(i) });
	expect(dropped.mock.calls).toEqual([['invalid_raw', 'relay_send'], ['queue_overflow', 'relay_send']]);
	gate.resolve(1);
	await ready;
	expect(send).toHaveBeenCalledTimes(4096);
});

it.each([true, false])('drains parked relays before an earlier readiness callback can overtake them (Cluster: %s)', async clustered => {
	const client = mockRedisClient('test:');
	const { redis } = client;
	if (clustered) redis.nodes = () => [];
	const subscription = Promise.withResolvers();
	const subscriber = client.duplicate();
	subscriber.subscribe = () => subscription.promise;
	client.duplicate = () => subscriber;
	const seen = [];
	redis.sendCommand = async command => { seen.push(JSON.parse(command.args[1])); };
	redis.publish = async (_channel, msg) => { seen.push(JSON.parse(msg)); };
	io = createRedisIo({
		client, redis, channel: 'moves', instanceId: 'publisher', cursorTtl: 1,
		activeTopics: new Set(), watchedTopics: () => [], inUse: () => false
	});
	const ready = io.ensureSubscriber({});
	// Subscribe to readiness before parking the update. A drain implemented as
	// another readiness callback would publish the join first.
	const joinAfterReady = ready.then(() => io.relay('room', 'join', { key: 'a' }));
	io.relay('room', 'update', { key: 'a', data: 'parked' });
	expect(seen).toEqual([]);
	subscription.resolve(1);
	await joinAfterReady;
	await flush();
	expect(seen.map(e => e.event)).toEqual(['update', 'join']);
});

it('keeps draining parked relays and settles readiness when a standalone publish throws synchronously', async () => {
	const client = mockRedisClient('test:');
	const { redis } = client;
	const subscription = Promise.withResolvers();
	const subscriber = client.duplicate();
	subscriber.subscribe = () => subscription.promise;
	client.duplicate = () => subscriber;
	const seen = [];
	const dropped = vi.fn();
	const failure = vi.fn();
	let calls = 0;
	redis.publish = (_channel, msg) => {
		if (++calls === 1) throw new Error('sync publish failure');
		seen.push(JSON.parse(msg));
		return Promise.resolve(1);
	};
	io = createRedisIo({
		client, redis, channel: 'moves', instanceId: 'publisher', cursorTtl: 1,
		activeTopics: new Set(), watchedTopics: () => [], inUse: () => false,
		inputDropped: dropped, b: { guard() {}, success() {}, failure }
	});
	const ready = io.ensureSubscriber({});
	io.relay('room', 'update', { key: 'first', data: 1 });
	io.relay('room', 'update', { key: 'second', data: 2 });
	subscription.resolve(1);
	await expect(ready).resolves.toBeUndefined();
	io.relay('room', 'update', { key: 'third', data: 3 });
	await flush();
	expect(seen.map(e => e.payload.key)).toEqual(['second', 'third']);
	expect(dropped).toHaveBeenCalledWith('redis_failure', 'relay_send');
	expect(failure).toHaveBeenCalledTimes(1);
});

it('discards parked standalone moves for a key when removeEntriesBatch or eraseKey runs while subscribe is pending', async () => {
	const client = mockRedisClient('test:');
	const { redis } = client;
	const peer = client.duplicate();
	const seen = [];
	await peer.subscribe('moves');
	peer.on('message', (_ch, msg) => seen.push(JSON.parse(msg)));
	const subscription = Promise.withResolvers();
	const subscriber = client.duplicate();
	subscriber.subscribe = () => subscription.promise;
	client.duplicate = () => subscriber;
	io = createRedisIo({
		client, redis, channel: 'moves', instanceId: 'publisher', cursorTtl: 30,
		activeTopics: new Set(), watchedTopics: () => [], inUse: () => false,
		erasureApplies: (_topic, key) => key !== 'reactivated', rememberErasure: () => {}, queueRemove: () => {}
	});
	const ready = io.ensureSubscriber({});
	io.relay('room', 'join', { key: 'closed' });
	io.relay('room', 'update', { key: 'closed', data: 'stale-close' });
	io.relay('room', 'bulk', [{ key: 'keep' }, { key: 'closed' }, { key: 'erased' }]);
	io.relay('room', 'update', { key: 'erased', data: 'stale-erase' });
	io.relay('room', 'update', { key: 'reactivated', data: 'fresh' });
	io.relay('other', 'update', { key: 'closed', data: 'other-room' });
	const stored = JSON.stringify({ user: 'u1', data: 'stale-erase', activation: 1, ts: Date.now() });
	await redis.hset(io.hashKey('room'), 'closed', 'stored', 'erased', stored, 'reactivated', stored);
	try {
		expect(await io.removeEntriesBatch([['room', 'closed']])).toBe(true);
		expect(await io.eraseKey('room', 'erased', 'subj:u1', 'u1', { observed: stored, local: true, activation: 1 })).toBe(1);
		expect(await io.eraseKey('room', 'reactivated', 'subj:u1', 'u1', { observed: stored, local: true, activation: 1 })).toBe(1);
		io.relay('room', 'update', { key: 'closed', data: 'rejoined' });
	} finally {
		subscription.resolve(1);
		await ready;
		await flush();
		await peer.quit();
	}
	expect(seen.map(e => [e.topic, e.event, e.payload])).toEqual([
		['room', 'remove', { key: 'closed' }],
		['room', 'remove', { key: 'erased' }],
		['room', 'remove', { key: 'reactivated' }],
		['room', 'bulk', [{ key: 'keep' }]],
		['room', 'update', { key: 'reactivated', data: 'fresh' }],
		['other', 'update', { key: 'closed', data: 'other-room' }],
		['room', 'update', { key: 'closed', data: 'rejoined' }]
	]);
});

it('discards parked relays for one key on dropKeyPending and for all keys on resetPending', async () => {
	const client = mockRedisClient('test:');
	const { redis } = client;
	const seen = [];
	redis.publish = (_channel, msg) => { seen.push(JSON.parse(msg)); return Promise.resolve(1); };
	const firstSub = Promise.withResolvers();
	const sub1 = client.duplicate();
	sub1.subscribe = () => firstSub.promise;
	client.duplicate = () => sub1;
	io = createRedisIo({
		client, redis, channel: 'moves', instanceId: 'publisher', cursorTtl: 30,
		activeTopics: new Set(), watchedTopics: () => [], inUse: () => false
	});
	const ready1 = io.ensureSubscriber({});
	io.relay('room', 'update', { key: 'forgotten', data: 1 });
	io.relay('room', 'update', { key: 'kept', data: 2 });
	io.dropKeyPending('room', 'forgotten');
	firstSub.resolve(1);
	await ready1;
	await flush();
	expect(seen.map(e => [e.topic, e.event, e.payload])).toEqual([
		['room', 'update', { key: 'kept', data: 2 }]
	]);
	io.dispose();

	seen.length = 0;
	const secondSub = Promise.withResolvers();
	const sub2 = client.duplicate();
	sub2.subscribe = () => secondSub.promise;
	client.duplicate = () => sub2;
	io = createRedisIo({
		client, redis, channel: 'moves', instanceId: 'publisher', cursorTtl: 30,
		activeTopics: new Set(), watchedTopics: () => [], inUse: () => false
	});
	const ready2 = io.ensureSubscriber({});
	io.relay('room', 'update', { key: 'before-clear', data: 1 });
	io.resetPending();
	io.relay('room', 'update', { key: 'after-clear', data: 2 });
	secondSub.resolve(1);
	await ready2;
	await flush();
	expect(seen.map(e => [e.topic, e.event, e.payload])).toEqual([
		['room', 'update', { key: 'after-clear', data: 2 }]
	]);
});

it('discards parked standalone moves when broadcastRemove runs while subscribe is pending', async () => {
	const client = mockRedisClient('test:');
	const { redis } = client;
	const seen = [];
	redis.publish = (_channel, msg) => { seen.push(JSON.parse(msg)); return Promise.resolve(1); };
	const subscription = Promise.withResolvers();
	const subscriber = client.duplicate();
	subscriber.subscribe = () => subscription.promise;
	client.duplicate = () => subscriber;
	const queueRemove = vi.fn();
	io = createRedisIo({
		client, redis, channel: 'moves', instanceId: 'publisher', cursorTtl: 30,
		activeTopics: new Set(), watchedTopics: () => [], inUse: () => false,
		queueRemove
	});
	const ready = io.ensureSubscriber({});
	io.relay('room', 'join', { key: 'gone' });
	io.relay('room', 'update', { key: 'gone', data: 1 });
	io.relay('room', 'update', { key: 'stay', data: 2 });
	await redis.hset(io.hashKey('room'), 'gone', 'stored');
	expect(await io.broadcastRemove('room', 'gone', {}, '', () => true)).toBe(true);
	subscription.resolve(1);
	await ready;
	await flush();
	expect(queueRemove).toHaveBeenCalledWith('room', 'gone', {});
	expect(seen.map(e => [e.topic, e.event, e.payload])).toEqual([
		['room', 'update', { key: 'stay', data: 2 }],
		['room', 'remove', { key: 'gone' }]
	]);
});

it('packs consecutive Cluster moves in order and flushes before a different event', async () => {
	const client = mockRedisClient('test:');
	const { redis } = client;
	redis.nodes = () => [];
	const seen = [], success = vi.fn();
	redis.sendCommand = async command => { seen.push(JSON.parse(command.args[1])); };
	io = createRedisIo({ client, redis, channel: 'moves', instanceId: 'publisher', cursorTtl: 1,
		activeTopics: new Set(), b: { guard() {}, success } });
	const payload = { key: 'same', data: { x: 0 } };
	for (let x = 0; x < 67; x++) {
		payload.data.x = x;
		io.relay('room', 'update', payload);
	}
	io.relay('room', 'remove', { key: 'same' });
	io.relay('room', 'update', { key: 'new' });
	await flush();
	expect(seen.map(e => e.event)).toEqual(['bulk', 'bulk', 'remove', 'update']);
	expect(seen[0].payload).toHaveLength(64);
	expect([...seen[0].payload, ...seen[1].payload].map(e => e.data.x)).toEqual(Array.from({ length: 67 }, (_, x) => x));
	expect(success).toHaveBeenCalledTimes(69);
});

it('keeps coalesced Cluster messages within the byte cap and counts each failed logical move', async () => {
	const client = mockRedisClient('test:');
	const { redis } = client;
	redis.nodes = () => [];
	const seen = [], dropped = vi.fn(), failure = vi.fn();
	redis.sendCommand = async command => { seen.push(command.args[1]); throw new Error('offline'); };
	io = createRedisIo({ client, redis, channel: 'moves', instanceId: 'publisher', cursorTtl: 1,
		activeTopics: new Set(), validator: { maxBytes: 1200 }, inputDropped: dropped, b: { guard() {}, failure } });
	for (let i = 0; i < 10; i++) io.relay('room', 'update', { key: 'same', data: '\u754c'.repeat(70) });
	await flush();
	expect(seen.length).toBeGreaterThan(1);
	expect(seen.length).toBeLessThan(10);
	expect(seen.every(s => Buffer.byteLength(s) <= 1200)).toBe(true);
	expect(dropped.mock.calls).toEqual(Array(10).fill(['redis_failure', 'relay_send']));
	expect(failure).toHaveBeenCalledTimes(10);
});

it('bounds cleanup pipelines and coalesces overlapping ticks until a sweep settles', async () => {
	const { waiting, batches } = setup(new Set(Array.from({ length: 600 }, (_, i) => 'topic' + i)));
	io.startCleanupTimer();
	await vi.advanceTimersByTimeAsync(10_000);
	expect(batches).toHaveLength(3);
	await vi.advanceTimersByTimeAsync(60_000);
	expect(batches).toHaveLength(3);
	await Promise.all(waiting.splice(0).map(release => release())); await flush();
	expect(batches).toHaveLength(6);
	io.dispose();
	await Promise.all(waiting.splice(0).map(release => release())); await flush();
	await vi.advanceTimersByTimeAsync(60_000);
	expect(batches).toHaveLength(6);
});

it('keeps the latest pending snapshot while a previous write is stalled', async () => {
	const { client, waiting, batches } = setup(new Set(['topic']));
	io.startSnapshotTimer();
	io.queueSnapshot('topic', 'key', {}, { x: 1 });
	await vi.advanceTimersByTimeAsync(100);
	expect(batches).toHaveLength(1);
	for (let x = 2; x <= 10; x++) { io.queueSnapshot('topic', 'key', {}, { x }); await vi.advanceTimersByTimeAsync(100); }
	expect(batches).toHaveLength(1);
	await waiting.shift()(); await flush();
	expect(batches).toHaveLength(2);
	await waiting.shift()(); await flush();
	const saved = await snapshotRows(client.redis, io.hashKey('topic'));
	expect(parseSnapshot(saved.key).data).toEqual({ x: 10 });
});

// A three-owner Cluster double: pipelines for the stalled owner never answer.
const ownerOfSlot = slot => slot < 5461 ? 'A' : slot < 10922 ? 'B' : 'C';
function stallOwner(redis, stalled) {
	redis.nodes = () => [redis];
	redis.slots = Array.from({ length: 16384 }, (_, slot) => [ownerOfSlot(slot)]);
	const execs = { A: 0, B: 0, C: 0 };
	const pipeline = redis.pipeline.bind(redis);
	redis.pipeline = () => {
		const pipe = pipeline();
		const keys = [];
		const proxy = new Proxy(pipe, { get(target, name) {
			if (name === 'exec') return () => {
				const owners = new Set(keys.map(key => ownerOfSlot(keySlot(key))));
				if (owners.size !== 1) return Promise.reject(new Error('pipeline spans owners'));
				const [owner] = owners;
				execs[owner]++;
				return owner === stalled ? new Promise(() => {}) : pipe.exec();
			};
			if (typeof target[name] === 'function') return (...args) => {
				keys.push(typeof args[0] === 'number' ? args[1] : args[0]);
				target[name](...args);
				return proxy;
			};
			return target[name];
		} });
		return proxy;
	};
	return execs;
}
function topicsOn(owners) {
	return owners.map(owner => {
		for (let i = 0; ; i++) if (ownerOfSlot(keySlot(io.hashKey('t' + i))) === owner) return 't' + i;
	});
}

it('keeps writing snapshots on healthy owners while another owner stalls', async () => {
	vi.useFakeTimers(); installFakeRuntimeClock();
	const client = mockRedisClient('test:');
	io = createRedisIo({ client, redis: client.redis, cursorTtl: 30, snapshotIntervalMs: 100, activeTopics: new Set() });
	const [stalledTopic, healthyTopic] = topicsOn(['A', 'B']);
	const execs = stallOwner(client.redis, 'A');
	io.startSnapshotTimer();
	for (let x = 1; x <= 10; x++) {
		io.queueSnapshot(stalledTopic, 'k', {}, { x });
		io.queueSnapshot(healthyTopic, 'k', {}, { x });
		await vi.advanceTimersByTimeAsync(100);
		const saved = await snapshotRows(client.redis, io.hashKey(healthyTopic));
		expect(parseSnapshot(saved.k).data).toEqual({ x });
	}
	expect(execs).toMatchObject({ A: 1, B: 10 });
	// The stalled owner keeps only its newest value, still readable locally.
	expect(io.getTopicPending(stalledTopic).get('k').data).toEqual({ x: 10 });
	expect(io.getTopicPending(healthyTopic)).toBeUndefined();
});

it('keeps sweeping topics on healthy owners while another owner stalls', async () => {
	vi.useFakeTimers(); installFakeRuntimeClock();
	const client = mockRedisClient('test:');
	const activeTopics = new Set();
	io = createRedisIo({ client, redis: client.redis, cursorTtl: 1, snapshotIntervalMs: 0, activeTopics });
	const [stalledTopic, healthyTopic] = topicsOn(['A', 'B']);
	activeTopics.add(stalledTopic).add(healthyTopic);
	const execs = stallOwner(client.redis, 'A');
	io.startCleanupTimer();
	for (let sweep = 1; sweep <= 5; sweep++) {
		await client.redis.hset(io.hashKey(healthyTopic), 'stale', JSON.stringify({ user: 'u', data: {}, ts: Date.now() - 5000 }));
		await vi.advanceTimersByTimeAsync(10_000);
		expect(await snapshotRows(client.redis, io.hashKey(healthyTopic))).toEqual({});
	}
	expect(execs).toMatchObject({ A: 1, B: 5 });
});

it('holds a snapshot that waited for its owner while the breaker is open', async () => {
	const breaker = { state: 'healthy', isHealthy: true, guard: vi.fn(), success: vi.fn(), failure: vi.fn() };
	const inputDropped = vi.fn();
	const { waiting, batches } = setup(new Set(['topic']), 100, { b: breaker, inputDropped });
	io.startSnapshotTimer();
	io.queueSnapshot('topic', 'key', {}, { x: 1 });
	await vi.advanceTimersByTimeAsync(100);
	io.queueSnapshot('topic', 'key', {}, { x: 2 });
	await vi.advanceTimersByTimeAsync(100);
	expect(batches).toHaveLength(1);
	Object.assign(breaker, { state: 'broken', isHealthy: false });
	breaker.guard.mockImplementation(() => { throw new Error('circuit broken'); });
	await waiting.shift()(); await flush();
	expect(batches).toHaveLength(1);
	expect(io.getTopicPending('topic').get('key').data).toEqual({ x: 2 });
	await vi.advanceTimersByTimeAsync(100);
	expect(io.getTopicPending('topic')).toBeUndefined();
	expect(inputDropped).toHaveBeenCalledWith('breaker_open', 'snapshot_write');
	expect(batches).toHaveLength(1);
});

// A Cluster double whose owners can be told to refuse every command or to
// hold their pipelines until released; a refusal applies at release time too.
function scriptOwners(redis) {
	redis.nodes = () => [redis];
	redis.slots = Array.from({ length: 16384 }, (_, slot) => [ownerOfSlot(slot)]);
	const refuse = new Set(), hold = new Set(), held = [];
	const pipeline = redis.pipeline.bind(redis);
	redis.pipeline = () => {
		const pipe = pipeline();
		const keys = [];
		const proxy = new Proxy(pipe, { get(target, name) {
			if (name === 'exec') return () => {
				const owner = redis.slots[keySlot(keys[0])][0];
				const answer = async () => refuse.has(owner) ? keys.map(() => [new Error('NOPERM refused'), null]) : pipe.exec();
				if (hold.has(owner)) return new Promise(resolve => held.push(async () => resolve(await answer())));
				return answer();
			};
			if (typeof target[name] === 'function') return (...args) => {
				keys.push(typeof args[0] === 'number' ? args[1] : args[0]);
				target[name](...args);
				return proxy;
			};
			return target[name];
		} });
		return proxy;
	};
	return { refuse, hold, held };
}

it('ends a cleanup failure streak only on a sweep that reached every owner', async () => {
	vi.useFakeTimers(); installFakeRuntimeClock();
	const client = mockRedisClient('test:');
	const activeTopics = new Set();
	io = createRedisIo({ client, redis: client.redis, cursorTtl: 1, snapshotIntervalMs: 0, activeTopics });
	const [topicA, topicB] = topicsOn(['A', 'B']);
	activeTopics.add(topicA).add(topicB);
	const owners = scriptOwners(client.redis);
	const sink = captureRegistered();
	const reports = () => sink.records.filter(record => record.event === 'redis.cursor.cleanup.failed');
	const sweep = () => vi.advanceTimersByTimeAsync(10_000);
	try {
		io.startCleanupTimer();
		owners.refuse.add('A');
		await sweep();
		expect(reports()).toHaveLength(1);
		owners.refuse.clear();
		owners.hold.add('B');
		await sweep();
		// Every answer succeeds, but owner B is still busy: the streak goes on.
		await sweep();
		owners.refuse.add('A');
		await sweep();
		expect(reports()).toHaveLength(1);
		// B's held sweep fails, and its waiting rerun finds nothing left to sweep.
		activeTopics.delete(topicB);
		owners.refuse.add('B');
		owners.hold.clear();
		await owners.held.shift()(); await flush();
		await sweep();
		expect(reports()).toHaveLength(1);
		// A sweep that reaches every owner cleanly ends it.
		owners.refuse.clear();
		await sweep();
		owners.refuse.add('A');
		await sweep();
		expect(reports()).toHaveLength(2);
	} finally { sink.stop(); }
});

it('writes a topic again only after its previous write answered, across an owner change', async () => {
	vi.useFakeTimers(); installFakeRuntimeClock();
	const client = mockRedisClient('test:');
	io = createRedisIo({ client, redis: client.redis, cursorTtl: 30, snapshotIntervalMs: 100, activeTopics: new Set() });
	const [topic] = topicsOn(['A']);
	const owners = scriptOwners(client.redis);
	owners.hold.add('A');
	io.queueSnapshot(topic, 'k', {}, { x: 1 });
	io.flushSnapshot(); await flush();
	expect(owners.held).toHaveLength(1);
	// The slot moves to another node while the first write is on its way.
	const moved = ['D'];
	for (let slot = 0; slot < 16384; slot++) if (ownerOfSlot(slot) === 'A') client.redis.slots[slot] = moved;
	io.queueSnapshot(topic, 'k', {}, { x: 2 });
	io.flushSnapshot(); await flush();
	expect(io.getTopicPending(topic).get('k').data).toEqual({ x: 2 });
	await owners.held.shift()(); await flush();
	io.flushSnapshot(); await flush();
	expect(parseSnapshot((await snapshotRows(client.redis, io.hashKey(topic))).k).data).toEqual({ x: 2 });
});

it('leaves a probing breaker its probe when a flush reaches no owner', async () => {
	const client = mockRedisClient('test:');
	const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 0 });
	io = createRedisIo({ client, redis: client.redis, b: breaker, cursorTtl: 30, snapshotIntervalMs: 100, activeTopics: new Set() });
	const [topic] = topicsOn(['A']);
	const owners = scriptOwners(client.redis);
	owners.hold.add('A');
	try {
		io.queueSnapshot(topic, 'k', {}, { x: 1 });
		io.flushSnapshot(); await flush();
		breaker.failure(new Error('unrelated failure'));
		await new Promise(resolve => setTimeout(resolve, 5));
		expect(breaker.state).toBe('probing');
		io.queueSnapshot(topic, 'k', {}, { x: 2 });
		io.flushSnapshot(); await flush();
		expect(owners.held).toHaveLength(1);
		expect(breaker.state).toBe('probing');
		expect(() => breaker.guard()).not.toThrow();
	} finally {
		for (const release of owners.held.splice(0)) await release();
		breaker.destroy();
	}
});
