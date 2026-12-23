import { EventEmitter } from 'node:events';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { WS_SESSION_ID } from 'svelte-adapter-uws/testing';
import { createConnectionRegistry } from '../../src/redis/registry.js';
import { createTopicBroadcast } from '../../src/redis/topic-broadcast.js';
import { followSlotOwners, keySlot } from '../../src/shared/cluster.js';
import { publishOnSlot } from '../../src/shared/topic-publish.js';
import { MAX_REGISTRY_PUSH_SLOT_CACHE_INSTANCES } from '../../src/shared/caps.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';

const cleanup = [];
afterEach(async () => { for (const stop of cleanup.splice(0).reverse()) await stop(); vi.restoreAllMocks(); });

/** A client that records each PUBLISH with the slot it was routed by, or null for none. */
function recording(clustered) {
	const client = mockRedisClient('order:');
	const published = [];
	const publish = client.redis.publish.bind(client.redis);
	if (clustered) Object.assign(client.redis, { nodes: () => [client.redis], cluster: async () => '' });
	client.redis.publish = (channel, raw) => {
		published.push({ channel, slot: null, message: JSON.parse(raw) });
		return publish(channel, raw);
	};
	client.redis.sendCommand = vi.fn((command) => {
		expect(command.name).toBe('publish');
		const [channel, raw] = command.args;
		published.push({ channel, slot: command.getSlot(), message: JSON.parse(raw) });
		return publish(channel, raw);
	});
	return { client, published };
}

async function pair(client, options = {}) {
	const make = () => {
		const registry = createConnectionRegistry(client, {
			identify: ws => ws.getUserData().userId, sessionIdentify: ws => ws.getUserData().app,
			attributes: () => ({ role: 'x' }), heartbeat: 60000, ...options
		});
		cleanup.push(() => registry.destroy());
		return registry;
	};
	const origin = make(), owner = make(), platform = mockPlatform();
	await origin.hooks.open(mockWs({}), { platform: mockPlatform() });
	await owner.hooks.open(mockWs({ userId: 'user', app: 'app', [WS_SESSION_ID]: 's' }), { platform });
	await expect.poll(() => origin.sendTo({ role: 'x' }, 'room', 'warm')).toBe(1);
	return { origin, owner, platform };
}

const calls = r => [
	['request', () => r.request('user', 'ping')],
	['request-session', () => r.requestSession('app', 'ping')],
	['send', () => r.send('user', 'room', 'ping')],
	['coalesced', () => r.sendCoalesced('user', { key: 'k', topic: 'room', event: 'ping' })],
	['sendTo', () => r.sendTo({ role: 'x' }, 'room', 'ping')]
];

it('sends every message for one instance through the slot of its push channel on a Cluster', async () => {
	const { client, published } = recording(true);
	const { origin, owner } = await pair(client);
	const channel = client.key('__push:' + owner.instanceId);
	published.length = 0;
	for (const [, call] of calls(origin)) await call();
	const sent = published.filter(entry => entry.channel === channel);
	expect(sent.map(entry => entry.message.type)).toEqual(calls(origin).map(([type]) => type));
	expect(new Set(sent.map(entry => entry.slot))).toEqual(new Set([keySlot(channel)]));
	// Replies carry a ref and take any master.
	const replies = published.filter(entry => entry.message.type === 'reply');
	expect(replies.map(entry => entry.slot)).toEqual([null, null]);
});

it('sends a plain PUBLISH on a single Redis', async () => {
	const { client, published } = recording(false);
	const { origin, owner } = await pair(client);
	const channel = client.key('__push:' + owner.instanceId);
	published.length = 0;
	for (const [, call] of calls(origin)) await call();
	expect(published.filter(entry => entry.channel === channel).map(entry => entry.message.type)).toEqual(calls(origin).map(([type]) => type));
	const topic = createTopicBroadcast(client);
	cleanup.push(() => topic.destroy());
	await topic.broadcast('room', 'ping', null, { timeoutMs: 20 });
	expect(published.some(entry => entry.message.k === 'treq')).toBe(true);
	expect(client.redis.sendCommand).not.toHaveBeenCalled();
});

it('keeps the routed slots of a bounded number of instances and still routes the ones it dropped', async () => {
	const { client, published } = recording(true);
	const { origin } = await pair(client);
	const target = i => i.toString(16).padStart(16, '0');
	const send = async i => {
		await client.redis.hset(client.key('conns:user'), 'instanceId', target(i));
		published.length = 0;
		await origin.send('user', 'room', 'ping');
		const channel = client.key('__push:' + target(i));
		expect(published).toMatchObject([{ channel, slot: keySlot(channel) }]);
	};
	const set = vi.spyOn(Map.prototype, 'set');
	const stored = () => set.mock.calls.filter(([key, value]) => key === target(0) && typeof value === 'number').length;
	await send(0);
	await send(0);
	expect(stored()).toBe(1);
	for (let i = 1; i <= MAX_REGISTRY_PUSH_SLOT_CACHE_INSTANCES; i++) await send(i);
	await send(0);
	expect(stored()).toBe(2);
});

it('reports a refused PUBLISH on a Cluster like one on a single Redis', async () => {
	const { client } = recording(true);
	const { origin } = await pair(client);
	const refused = Object.assign(new Error('NOPERM'), { command: { name: 'publish', args: ['channel', 'secret'] } });
	client.redis.sendCommand = async () => { throw refused; };
	const error = await origin.request('user', 'ping').catch(err => err);
	expect(error.message).toBe('NOPERM');
	expect(JSON.stringify(error)).not.toContain('secret');
	await expect(origin.send('user', 'room', 'ping')).resolves.toBeUndefined();
});

it('sends topic requests through the slot of the channel on a Cluster and replies through any master', async () => {
	const { client, published } = recording(true);
	const origin = createTopicBroadcast(client), peer = createTopicBroadcast(client);
	cleanup.push(() => origin.destroy(), () => peer.destroy());
	origin.onRequest(async () => []);
	peer.onRequest(async () => ['peer']);
	await expect.poll(() => client.redis.zrange(client.key('{topic-broadcast}:instances'), 0, -1)).toHaveLength(2);
	expect(await origin.broadcast('room', 'ping')).toEqual(['peer']);
	const channel = client.key('topic-broadcast:events');
	expect(published.map(({ channel, slot, message }) => [message.k, channel, slot])).toEqual([
		['treq', channel, keySlot(channel)], ['trep', channel, null]
	]);
});

describe('a Cluster client that loses a node', () => {
	/** A client with a slot map to read, on fake timers. */
	function losing() {
		const master = (port, status) => ({ status, options: { host: '10.0.0.1', port }, connect: vi.fn(async function () { this.status = 'connecting'; }) });
		const masters = [master(1, 'ready'), master(2, 'wait'), master(3, 'wait')];
		const redis = Object.assign(new EventEmitter(), { nodes: () => masters, status: 'ready', isRefreshing: false, sendCommand() {}, refreshSlotsCache: vi.fn() });
		vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] });
		setRuntimeEnv({ clock: { monotonic: () => performance.now() } });
		cleanup.push(() => vi.useRealTimers(), resetRuntimeEnv);
		followSlotOwners(redis);
		// ioredis puts a lost master the map still names back into its pool, unconnected.
		const lose = () => { masters[1].status = 'wait'; redis.emit('-node', master(2, 'end')); };
		return { redis, masters, reads: redis.refreshSlotsCache, lose };
	}

	it('is followed once, however many modules use it', async () => {
		const { client } = recording(true);
		const on = vi.spyOn(client.redis, 'on');
		client.redis.refreshSlotsCache = vi.fn(answer => answer());
		await pair(client);
		const topic = createTopicBroadcast(client);
		cleanup.push(() => topic.destroy());
		expect(on.mock.calls.filter(([event]) => event === '-node')).toHaveLength(1);
	});

	it('reads the slot owners at once, then at most once a second, and after the last loss', async () => {
		const { masters, reads, lose } = losing();
		// Connected again by the time the map is read.
		reads.mockImplementation(answer => { masters[1].status = 'ready'; answer(); });
		lose();
		await vi.advanceTimersByTimeAsync(1);
		expect(reads).toHaveBeenCalledTimes(1);
		for (let ms = 0; ms < 5000; ms += 10) { lose(); await vi.advanceTimersByTimeAsync(10); }
		expect(reads.mock.calls.length).toBeGreaterThanOrEqual(5);
		expect(reads.mock.calls.length).toBeLessThanOrEqual(6);
		await vi.advanceTimersByTimeAsync(1000);
		reads.mockClear();
		lose();
		await vi.advanceTimersByTimeAsync(1000);
		expect(reads).toHaveBeenCalledTimes(1);
		await vi.advanceTimersByTimeAsync(10000);
		expect(reads).toHaveBeenCalledTimes(1);
	});

	it('reads again after a read that was already under way or that failed', async () => {
		const { redis, masters, reads, lose } = losing();
		redis.isRefreshing = true;
		lose();
		await vi.advanceTimersByTimeAsync(500);
		expect(reads).not.toHaveBeenCalled();
		redis.isRefreshing = false;
		await vi.advanceTimersByTimeAsync(1000);
		expect(reads).toHaveBeenCalledTimes(1);
		reads.mock.calls[0][0](new Error('no node answered'));
		await vi.advanceTimersByTimeAsync(0);
		await vi.advanceTimersByTimeAsync(1000);
		expect(reads).toHaveBeenCalledTimes(2);
		masters[1].status = 'ready';
		reads.mock.calls[1][0]();
		await vi.advanceTimersByTimeAsync(0);
		await vi.advanceTimersByTimeAsync(10000);
		expect(reads).toHaveBeenCalledTimes(2);
	});

	it('opens the connection to a lost master the map still names, and reads until it is ready', async () => {
		const { masters, reads, lose } = losing();
		const opened = () => masters.map(node => node.connect.mock.calls.length);
		lose();
		await vi.advanceTimersByTimeAsync(1);
		expect(opened()).toEqual([0, 0, 0]);
		reads.mock.calls[0][0]();
		await vi.advanceTimersByTimeAsync(0);
		expect(opened()).toEqual([0, 1, 0]);
		lose();
		await vi.advanceTimersByTimeAsync(1000);
		reads.mock.calls[1][0]();
		await vi.advanceTimersByTimeAsync(0);
		expect(opened()).toEqual([0, 2, 0]);
		// The host accepts the connection and never answers.
		await vi.advanceTimersByTimeAsync(1000);
		expect(reads).toHaveBeenCalledTimes(3);
		reads.mock.calls[2][0]();
		await vi.advanceTimersByTimeAsync(0);
		expect(opened()).toEqual([0, 2, 0]);
		masters[1].status = 'ready';
		await vi.advanceTimersByTimeAsync(1000);
		reads.mock.calls[3][0]();
		await vi.advanceTimersByTimeAsync(0);
		await vi.advanceTimersByTimeAsync(10000);
		expect(reads).toHaveBeenCalledTimes(4);
	});

	it('stops reading once the map names another master', async () => {
		const { masters, reads, lose } = losing();
		lose();
		await vi.advanceTimersByTimeAsync(1);
		masters.splice(1, 1);
		reads.mock.calls[0][0]();
		await vi.advanceTimersByTimeAsync(0);
		await vi.advanceTimersByTimeAsync(10000);
		expect(reads).toHaveBeenCalledTimes(1);
	});

	it('reads the slot owners again after it lost every connection at once', async () => {
		const { redis, masters, reads, lose } = losing();
		lose();
		redis.status = 'reconnecting';
		await vi.advanceTimersByTimeAsync(5000);
		expect(reads).not.toHaveBeenCalled();
		redis.status = 'ready';
		redis.emit('ready');
		await vi.advanceTimersByTimeAsync(1);
		expect(reads).toHaveBeenCalledTimes(1);
		masters[1].status = 'ready';
		reads.mock.calls[0][0]();
		await vi.advanceTimersByTimeAsync(0);
		redis.emit('ready');
		await vi.advanceTimersByTimeAsync(5000);
		expect(reads).toHaveBeenCalledTimes(1);
	});

	it('leaves no timer behind and does not keep the process running', async () => {
		const { redis, reads, lose } = losing();
		lose();
		await vi.advanceTimersByTimeAsync(1);
		lose();
		expect(vi.getTimerCount()).toBe(1);
		redis.status = 'disconnecting';
		redis.emit('disconnecting');
		expect(vi.getTimerCount()).toBe(0);
		lose();
		expect(vi.getTimerCount()).toBe(0);
		expect(reads).toHaveBeenCalledTimes(1);
	});
});

describe('the master for messages of one slot', () => {
	/** A Cluster of three masters, each with a third of the slots, whose connections the test controls. */
	function cluster(...statuses) {
		const nodes = statuses.map(status => ({ status, connect: vi.fn(async () => {}) }));
		const third = Math.ceil(16384 / 3), ranges = nodes.map((_, i) => ['node' + i]);
		const redis = {
			slots: Array.from({ length: 16384 }, (_, slot) => ranges[Math.floor(slot / third)]),
			connectionPool: { getInstanceByKey: address => nodes[Number(address?.slice(4))] },
			sendCommand: command => Math.floor(command.getSlot() / third)
		};
		return { redis, nodes, send: () => publishOnSlot(redis, 'channel', 'message', 0) };
	}

	it('is the owner, also while its first connection opens', () => {
		const { nodes, send } = cluster('wait', 'ready', 'ready');
		expect(send()).toBe(0);
		nodes[0].status = 'connecting';
		expect(send()).toBe(0);
		nodes[0].status = 'ready';
		expect(send()).toBe(0);
		expect(nodes[0].connect).not.toHaveBeenCalled();
	});

	it.each(['reconnecting', 'connecting', 'close', 'wait'])('is one other master while a lost connection is %s, and the owner again when it is ready', status => {
		const { nodes, send } = cluster('ready', 'connecting', 'ready');
		expect(send()).toBe(0);
		nodes[0].status = status;
		expect([send(), send()]).toEqual([2, 2]);
		expect(nodes[0].connect).toHaveBeenCalledTimes(status === 'wait' ? 2 : 0);
		// The detour ends with its own master.
		nodes[2].status = 'close';
		nodes[1].status = 'ready';
		expect(send()).toBe(1);
		nodes[0].status = 'ready';
		expect(send()).toBe(0);
	});

	it.each([true, false])('is one other master once ioredis has dropped the lost one, used before: %s', used => {
		const { nodes, send } = cluster('ready', 'ready', 'ready');
		if (used) expect(send()).toBe(0);
		const [owner] = nodes;
		nodes[0] = undefined;
		expect([send(), send(), send()]).toEqual([1, 1, 1]);
		nodes[0] = owner;
		expect(send()).toBe(0);
	});

	it('is left to ioredis before the slot map is known', () => {
		const { redis, nodes, send } = cluster('ready', 'ready', 'ready');
		redis.slots = [];
		expect(send()).toBe(0);
		redis.connectionPool = undefined;
		expect(send()).toBe(0);
		expect(nodes.every(node => node.connect.mock.calls.length === 0)).toBe(true);
	});

	it('stays the owner when no other one is ready', () => {
		const { nodes, send } = cluster('ready', 'connecting', 'wait');
		send();
		nodes[0].status = 'reconnecting';
		expect(send()).toBe(0);
	});
});

it.each([
	['no sendCommand()', redis => { redis.sendCommand = undefined; }],
	['no on()', redis => { redis.refreshSlotsCache = () => {}; redis.on = undefined; }]
])('delivers with a client that looks like a Cluster and has %s', async (_label, shape) => {
	const { client } = recording(true);
	const { origin, platform } = await pair(client);
	shape(client.redis);
	const late = createConnectionRegistry(client, { identify: ws => ws.getUserData().userId, heartbeat: 60000 });
	const topic = createTopicBroadcast(client);
	cleanup.push(() => late.destroy(), () => topic.destroy());
	await late.hooks.open(mockWs({}), { platform: mockPlatform() });
	await late.send('user', 'room', 'ping');
	await expect.poll(() => platform.sent.map(({ event }) => event)).toContain('ping');
	expect(await topic.broadcast('room', 'ping', null, { timeoutMs: 20 })).toEqual([]);
	void origin;
});
