import { randomUUID } from 'node:crypto';
import { setTimeout as wait } from 'node:timers/promises';
import { describe, expect, it, vi } from 'vitest';
import { createRedisClient } from '../../../src/redis/index.js';
import { createShardedBus } from '../../../src/redis/sharded-pubsub.js';
import { SUBSCRIBER_RESTORING } from '../../../src/shared/redis-subscriber.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { keySlot } from '../../../src/shared/cluster.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { createBackendClient, isClusterBackend } from '../helpers/backend.js';
import { shardedPubsub } from '../helpers/capabilities.js';
import { outageProxy } from '../helpers/outage-proxy.js';

const cluster = isClusterBackend();
const proxyPort = Number(process.env.INTEGRATION_OUTAGE_PROXY_PORT) || 0;
const until = (fn, timeout = 5000) => vi.waitFor(fn, { interval: 20, timeout });

// Route just the receiving bus through the proxy. The other connection
// publishes directly on the owner, even while the bus cannot reach it.
async function isolate(peer, prefix) {
	if (!cluster) {
		const proxy = await outageProxy(peer.options, proxyPort);
		const client = createRedisClient({ url: 'redis://127.0.0.1:' + proxy.port, autoShutdown: false });
		return { proxy, client, owner: peer };
	}
	const slots = await peer.cluster('SLOTS');
	const slot = keySlot(prefix + '{away}');
	const [, , [host, port]] = slots.find(([a, b]) => a <= slot && slot <= b);
	const natMap = JSON.parse(process.env.INTEGRATION_REDIS_CLUSTER_NAT_MAP);
	const address = host + ':' + port;
	const owner = peer.nodes('master').find(n => n.options.port === natMap[address].port);
	const proxy = await outageProxy(natMap[address], proxyPort);
	natMap[address] = { host: proxy.host, port: proxy.port };
	const client = createBackendClient({ options: { natMap } });
	const other = peer.nodes('master').find(n => n !== owner);
	const id = await other.cluster('MYID');
	const [start, end] = slots.find(range => range[2][2] === id);
	let healthy = 'other';
	while (keySlot(prefix + healthy) < start || keySlot(prefix + healthy) > end) healthy += 'x';
	return { proxy, client, owner, other, healthy };
}

describe.skipIf(!shardedPubsub)('sharded follows during an outage', () => {
	it.skipIf(cluster)('restores a concurrent follower after losing the unsubscribe reply', async () => {
		const peer = createBackendClient();
		const prefix = randomUUID() + ':';
		const { proxy, client } = await isolate(peer.redis, prefix);
		const bus = createShardedBus(client, { channelPrefix: prefix });
		const platform = mockPlatform();
		platform.subscribers = () => 1;
		const a = {}, b = {};
		try {
			await bus.activate(platform);
			await bus.follow('existing');
			proxy.loseRepliesTo('sunsubscribe');
			const first = bus.hooks.subscribeBatch(a, ['stays', 'left']);
			await bus.hooks.unsubscribe(a, 'left');
			await until(() => expect(proxy.lost).toBe(1));
			proxy.restore();
			const second = bus.hooks.subscribe(b, 'left');
			await Promise.all([first, second]);
			await until(() => expect(platform.published.some(f => f.event === '__realtime.gap' && f.topic === 'left')).toBe(true));
			const names = ['existing', 'stays', 'left'].map(topic => prefix + topic);
			expect(await peer.redis.pubsub('SHARDNUMSUB', ...names)).toEqual(names.flatMap(name => [name, 1]));
			await bus.hooks.close(a);
			expect(await peer.redis.spublish(prefix + 'left', JSON.stringify({
				instanceId: 'publisher', topic: 'left', event: 'change', data: 'after'
			}))).toBe(1);
			await until(() => expect(platform.published.some(f => f.data === 'after')).toBe(true));
		} finally {
			await bus.deactivate();
			await client.quit();
			await proxy.down();
			await peer.quit();
		}
	});

	it.skipIf(cluster).each(['refusal', 'second cut', 'cut during the gap hold'])('notifies newly restored topics despite a %s during reconnect', async mode => {
		const admin = createBackendClient();
		const username = 'restore-' + randomUUID();
		const password = randomUUID();
		const prefix = username + ':';
		const proxy = await outageProxy(admin.redis.options, proxyPort);
		const grant = pattern => admin.redis.acl('SETUSER', username, 'on', '>' + password, '+@all', '~*',
			'resetchannels', '&' + prefix + pattern);
		let bus, client, sub;
		try {
			await grant('*');
			client = createRedisClient({ url: 'redis://127.0.0.1:' + proxy.port, autoShutdown: false, options: { username, password } });
			const duplicate = client.duplicate.bind(client);
			client.duplicate = opts => (sub = duplicate(opts));
			bus = createShardedBus(client, { channelPrefix: prefix });
			const platform = mockPlatform();
			platform.subscribers = () => 1;
			await bus.activate(platform);
			await bus.follow('old');
			if (mode === 'refusal') await bus.follow('newHeld');
			proxy.cut();
			await until(() => expect(sub.status).not.toBe('ready'));
			if (mode === 'refusal') {
				await grant('new*');
			} else if (mode === 'second cut') {
				const interrupted = Promise.withResolvers();
				sub.once(SUBSCRIBER_RESTORING, () => {
					proxy.cut();
					sub.once('close', interrupted.resolve);
				});
				proxy.restore();
				await interrupted.promise;
				void bus.unfollow('old');
			}
			await bus.followBatch(['new1', 'new2']);
			proxy.restore();
			const expected = ['new1', 'new2'];
			if (mode === 'refusal') expected.push('newHeld');
			if (mode === 'cut during the gap hold') expected.push('old');
			const names = expected.map(topic => prefix + topic);
			await until(async () => expect(await admin.redis.pubsub('SHARDNUMSUB', ...names)).toEqual(names.flatMap(name => [name, 1])));
			const gaps = () => platform.published.filter(f => f.event === '__realtime.gap').map(f => f.topic).sort();
			if (mode === 'cut during the gap hold') {
				proxy.cut();
				await until(() => expect(sub.status).not.toBe('ready'));
				await wait(1200);
				expect(gaps()).toEqual([]);
				proxy.restore();
			}
			await until(() => expect(gaps()).toEqual(expected));
		} finally {
			proxy.restore();
			await bus?.deactivate();
			await client?.quit();
			await proxy.down();
			await admin.redis.acl('DELUSER', username);
			await admin.quit();
		}
	});

	it.skipIf(cluster)('backs off when each subscribe for a new room loses the connection', async () => {
		const admin = createBackendClient();
		const prefix = randomUUID() + ':';
		const { proxy, client } = await isolate(admin.redis, prefix);
		const bus = createShardedBus(client, { channelPrefix: prefix });
		try {
			await bus.activate(mockPlatform());
			proxy.disconnectOn('ssubscribe');
			await bus.follow('room');
			await wait(2500);
			expect(proxy.lost).toBeGreaterThan(1);
			expect(proxy.lost).toBeLessThan(8);
			proxy.disconnectOn(null);
			await until(async () => expect(await admin.redis.pubsub('SHARDNUMSUB', prefix + 'room')).toEqual([prefix + 'room', 1]));
		} finally {
			proxy.disconnectOn(null);
			await bus.deactivate();
			await client.quit();
			await proxy.down();
			await admin.quit();
		}
	});

	it.skipIf(cluster)('retries a refused room soon after a long outage', async () => {
		const admin = createBackendClient();
		const username = 'retry-' + randomUUID();
		const password = randomUUID();
		const prefix = username + ':';
		const proxy = await outageProxy(admin.redis.options, proxyPort);
		const grant = pattern => admin.redis.acl('SETUSER', username, 'on', '>' + password, '+@all', '~*',
			'resetchannels', '&' + prefix + pattern);
		let bus, client;
		try {
			await grant('*');
			client = createRedisClient({ url: 'redis://127.0.0.1:' + proxy.port, autoShutdown: false, options: { username, password } });
			bus = createShardedBus(client, { channelPrefix: prefix });
			await bus.activate(mockPlatform());
			await bus.follow('held');
			proxy.cut();
			await bus.follow('room');
			await grant('held');
			// Long enough for the retry delay to reach four seconds.
			await wait(3500);
			proxy.restore();
			await until(async () => expect((await admin.redis.acl('LOG')).flat()).toContain(username));
			await grant('*');
			await until(async () => expect(await admin.redis.pubsub('SHARDNUMSUB', prefix + 'room')).toEqual([prefix + 'room', 1]), 3000);
		} finally {
			proxy.restore();
			await bus?.deactivate();
			await client?.quit();
			await proxy.down();
			await admin.redis.acl('DELUSER', username);
			await admin.quit();
		}
	});

	it('rejects confirmed ACL refusals without retaining single or bulk follows', async () => {
		const admin = createBackendClient();
		await admin.redis.ping();
		const nodes = cluster ? admin.redis.nodes('all') : [admin.redis];
		const username = 'sub-' + randomUUID();
		const password = randomUUID();
		const prefix = username + ':';
		const credentials = { username, password };
		const platform = mockPlatform();
		platform.subscribers = () => 1;
		let client, bus;
		try {
			await Promise.all(nodes.map(node => node.acl('SETUSER', username, 'on', '>' + password,
				'+@all', '~*', 'resetchannels', '&' + prefix + 'allowed*')));
			client = createBackendClient({ options: cluster ? { redisOptions: credentials } : credentials });
			bus = createShardedBus(client, { channelPrefix: prefix });
			await bus.activate(platform);
			const ws = {};
			for (const attempt of [
				() => bus.follow('private'),
				() => bus.followBatch(['allowed', 'private']),
				() => bus.hooks.subscribe(ws, 'private'),
				() => bus.hooks.subscribeBatch(ws, ['allowed', 'private'])
			]) {
				await expect(attempt()).rejects.toThrow(/NOPERM/);
				expect(bus.localSubjects(platform)).toEqual([]);
			}
			await bus.hooks.subscribe(ws, 'allowed');
			expect(bus.localSubjects(platform)).toEqual([{ topic: 'allowed', count: 1 }]);
			await bus.hooks.close(ws);
			expect(bus.localSubjects(platform)).toEqual([]);
		} finally {
			await bus?.deactivate();
			await client?.quit();
			await Promise.all(nodes.map(node => node.acl('DELUSER', username)));
			await admin.quit();
		}
	});

	it.each(['open', 'closed'])('restores rooms after a disconnect while Redis refuses the health channel (breaker %s)', async state => {
		const admin = createBackendClient();
		await admin.redis.ping();
		const nodes = cluster ? admin.redis.nodes('all') : [admin.redis];
		const username = 'health-' + randomUUID(), password = randomUUID();
		const prefix = username + ':';
		const credentials = { username, password };
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 200 });
		const platform = mockPlatform();
		platform.subscribers = () => 1;
		const rooms = Array.from({ length: 12 }, (_, i) => 'room' + i);
		const held = rooms.slice(0, 6);
		const masters = () => cluster ? admin.redis.nodes('master') : [admin.redis];
		const listening = async () => (await Promise.all(masters().map(node => node.pubsub('SHARDCHANNELS', prefix + 'room*'))))
			.flat().map(channel => channel.slice(prefix.length)).sort();
		let client, bus;
		try {
			await Promise.all(nodes.map(node => node.acl('SETUSER', username, 'on', '>' + password, '+@all', '~*',
				'resetchannels', '&' + prefix + 'room*')));
			client = createBackendClient({ options: cluster ? { redisOptions: credentials } : credentials });
			bus = createShardedBus(client, { channelPrefix: prefix, breaker });
			await bus.activate(platform);
			await bus.followBatch(held);
			expect(await listening()).toEqual([...held].sort());
			if (state === 'open') breaker.failure(new Error('outage'));
			for (const node of masters()) {
				const list = await node.client('LIST', 'TYPE', 'pubsub');
				for (const line of list.split('\n')) {
					if (line.includes(' user=' + username + ' ')) await node.client('KILL', 'ID', line.match(/^id=(\d+)/)[1]);
				}
			}
			await bus.followBatch(rooms.slice(6));
			await until(async () => expect(await listening()).toEqual([...rooms].sort()), 8000);
			// Every probe publishes on the refused channel.
			if (state === 'open') expect(breaker.state).not.toBe('healthy');
			// A room first followed on the new connection missed nothing.
			await until(() => expect(platform.published.filter(f => f.event === '__realtime.gap').map(f => f.topic))
				.toEqual(expect.arrayContaining(state === 'open' ? rooms : held)), 15000);
		} finally {
			await bus?.deactivate();
			breaker.destroy();
			await client?.quit();
			await Promise.all(nodes.map(node => node.acl('DELUSER', username)));
			await admin.quit();
		}
	}, 40000);

	it('restores 1000 small topics in one round after an early breaker probe', async () => {
		const peer = createBackendClient();
		const prefix = randomUUID() + ':';
		const { proxy, client, owner } = await isolate(peer.redis, prefix);
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 1500, probeTimeout: 1000 });
		const bus = createShardedBus(client, { channelPrefix: prefix, breaker });
		const platform = mockPlatform();
		const topics = Array.from({ length: 1000 }, (_, i) => '{away}small' + i);
		platform.connections = topics.length;
		platform.subscribers = () => 1;
		try {
			await bus.activate(platform);
			await bus.follow('{away}warm');
			await bus.unfollow('{away}warm');
			proxy.cut();
			await wait(60);
			await bus.follow(topics[0]);
			expect(breaker.state).toBe('broken');
			await bus.followBatch(topics.slice(1));
			expect(await owner.spublish(prefix + topics[999], 'missed')).toBe(0);
			proxy.restore();
			await until(() => expect(breaker.state).toBe('healthy'));
			const gaps = () => platform.published.filter(f => f.event === '__realtime.gap');
			await until(() => expect(gaps()).toHaveLength(1000));
			expect(new Set(gaps().map(f => f.topic))).toEqual(new Set(topics));
			expect(new Set(gaps().map(f => f.options.jitterMs))).toEqual(new Set([1000]));
			const counts = await owner.pubsub('SHARDNUMSUB', ...topics.map(t => prefix + t));
			expect(new Set(counts.filter((_, i) => i % 2))).toEqual(new Set([1]));
		} finally {
			proxy.restore();
			await bus.deactivate();
			breaker.destroy();
			await client.quit();
			await proxy.down();
			await peer.quit();
		}
	});

	for (const protectedBus of [false, true]) {
		it.each([300, 1000, 3000, 10000])('keeps new viewers through a %i ms cut (breaker ' + protectedBus + ')', async (ms) => {
			const peer = createBackendClient();
			const prefix = randomUUID() + ':';
			const breaker = protectedBus ? createCircuitBreaker() : undefined;
			const { proxy, client, owner, other, healthy } = await isolate(peer.redis, prefix);
			const bus = createShardedBus(client, { channelPrefix: prefix, breaker });
			const platform = mockPlatform();
			platform.subscribers = () => 1;
			const rooms = Array.from({ length: 40 }, (_, i) => '{away}room' + i);
			const publish = (conn, topic, data) => conn.spublish(prefix + topic,
				JSON.stringify({ instanceId: 'publisher', topic, event: 'change', data }));
			const gaps = () => platform.published.filter(f => f.event === '__realtime.gap').map(f => f.topic);
			try {
				await bus.activate(platform);
				await bus.follow('{away}existing');
				if (other) await bus.follow(healthy);
				proxy.cut();
				const back = wait(ms).then(() => proxy.restore());
				await wait(40);
				const socket = {};
				const start = performance.now();
				await Promise.all(rooms.map((topic, i) => i % 2
					? bus.hooks.subscribe(socket, topic)
					: bus.hooks.subscribeBatch(socket, [topic])));
				expect(performance.now() - start).toBeLessThan(1000);
				expect(bus.localSubjects(platform).map(entry => entry.topic)).toEqual(expect.arrayContaining(rooms));
				if (breaker) expect(breaker.state).toBe('broken');
				const wrapped = bus.wrap(platform);
				for (const room of rooms) wrapped.publish(room, 'local', 1, { relay: false });
				expect(platform.published.filter(f => f.event === 'local')).toHaveLength(40);
				expect(await publish(owner, rooms[0], 'missed')).toBe(0);
				if (other) expect(await publish(other, healthy, 'unaffected')).toBe(1);
				const second = {};
				await bus.hooks.subscribe(second, rooms[0]);
				await bus.hooks.unsubscribe(socket, rooms[0]);
				await bus.hooks.unsubscribe(socket, rooms[1]);
				await back;
				if (breaker) await until(() => expect(breaker.state).toBe('healthy'), 35000);
				const wanted = rooms.filter((_, i) => i !== 1);
				await until(() => expect(gaps()).toEqual(expect.arrayContaining(wanted)));
				expect(gaps()).not.toContain(rooms[1]);
				expect(await publish(owner, rooms[1], 'removed')).toBe(0);
				expect(await publish(owner, rooms[0], 'after')).toBe(1);
				await until(() => expect(platform.published.some(f => f.data === 'after')).toBe(true));
				if (other) {
					expect(gaps()).not.toContain(healthy);
					expect(platform.published.some(f => f.data === 'unaffected')).toBe(true);
				}
				await bus.hooks.close(second);
				expect(await publish(owner, rooms[0], 'last left')).toBe(0);
			} finally {
				proxy.restore();
				await bus.deactivate();
				breaker?.destroy();
				await client.quit();
				await proxy.down();
				await peer.quit();
			}
		}, 50000);
	}
});
