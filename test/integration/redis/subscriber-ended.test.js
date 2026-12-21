/**
 * Integration tests for bus subscriber connections that drop or end, against
 * a real Redis server and, with INTEGRATION_BACKEND=cluster, a real Redis
 * Cluster.
 *
 * For the terminal cases the client's retryStrategy gives up at once, so
 * CLIENT KILL ends the subscriber the way an exhausted strategy does after an
 * outage: ioredis emits 'end' and never reconnects it. A Redis Cluster's
 * per-master connections of the sharded bus never reconnect at all, so
 * CLIENT KILL ends one of them for good with the default options. Each test
 * pins that the outage is reported and that delivery from another instance
 * resumes on a fresh connection.
 */
import { describe, it, expect, beforeAll, afterAll, beforeEach, afterEach } from 'vitest';
import { createBackendClient, isClusterBackend } from '../helpers/backend.js';
import { outageProxy } from '../helpers/outage-proxy.js';
import { openSubscriber } from '../../../src/shared/redis-subscriber.js';
import { createRedisClient } from '../../../src/redis/index.js';
import { createPubSubBus } from '../../../src/redis/pubsub.js';
import { createShardedBus } from '../../../src/redis/sharded-pubsub.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { captureRegistered } from '../../helpers/diagnostic-line.js';

// Redis before 7 has no sharded pub/sub commands. Classic pub/sub still runs.
const supportsShardedPubSub = !(process.env.INTEGRATION_SERVICE === 'redis'
	&& Number((process.env.INTEGRATION_SERVER_LINE ?? '7').split('.')[0]) < 7);

function wait(ms) {
	return new Promise((r) => setTimeout(r, ms));
}

async function waitFor(fn, timeoutMs = 8000) {
	const start = Date.now();
	while (Date.now() - start < timeoutMs) {
		if (await fn()) return;
		await wait(50);
	}
	throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

describe('bus subscribers that end for good (integration)', () => {
	let admin;
	/** @type {Array<() => Promise<unknown>>} */
	const cleanups = [];
	let sink = null;

	/** The server connections: every master of a Cluster, or the one server. */
	const servers = () => (isClusterBackend() ? admin.redis.nodes('master') : [admin.redis]);

	/** Kill every pub/sub connection named `name` that holds a channel; resolves how many. */
	async function killSubscribers(name) {
		let killed = 0;
		for (const server of servers()) {
			const list = String(await server.call('CLIENT', 'LIST', 'TYPE', 'pubsub'));
			for (const line of list.split('\n')) {
				if (!line.includes(' name=' + name + ' ')) continue;
				if (!/ (sub|ssub)=[1-9]/.test(line)) continue;
				const id = /^id=(\d+)/.exec(line)?.[1];
				if (!id) continue;
				killed += Number(await server.call('CLIENT', 'KILL', 'ID', id));
			}
		}
		return killed;
	}

	/** A client whose connections carry `name` and are not redialled once they drop. */
	function endingClient(name) {
		const options = isClusterBackend()
			? { redisOptions: { connectionName: name } }
			: { connectionName: name, retryStrategy: () => null };
		const client = createBackendClient({ keyPrefix: 'inttest-ended:', options });
		cleanups.push(() => client.quit());
		return client;
	}

	const uniqueName = (label) => `inttest-ended-${label}-${Date.now()}-${Math.random().toString(16).slice(2, 8)}`;

	beforeAll(async () => {
		admin = createBackendClient({ keyPrefix: 'inttest-ended:' });
		await admin.redis.ping();
	});

	beforeEach(() => {
		sink = captureRegistered();
	});

	afterEach(async () => {
		sink?.stop();
		sink = null;
		while (cleanups.length > 0) await cleanups.pop()().catch(() => {});
	});

	afterAll(async () => {
		await admin.quit();
	});

	it('backs off when a proxy disconnects a standalone subscriber on every restore', async () => {
		const server = servers()[0];
		const name = uniqueName('restore');
		const channel = 'inttest-restore:' + name;
		const password = uniqueName('password');
		await server.acl('SETUSER', name, 'on', '>' + password, '+@all', '&' + channel);
		cleanups.push(() => server.acl('DELUSER', name));
		const proxy = await outageProxy(server.options);
		cleanups.push(() => proxy.down());
		const client = createRedisClient({
			url: 'redis://' + proxy.host + ':' + proxy.port, autoShutdown: false,
			options: { connectionName: name, username: name, password }
		});
		cleanups.push(() => client.quit());
		const delays = [];
		const duplicate = client.duplicate.bind(client);
		client.duplicate = options => {
			const sub = duplicate(options);
			sub.on('reconnecting', delay => delays.push(delay));
			return sub;
		};
		const platform = mockPlatform();
		const bus = createPubSubBus(client, { channel });
		cleanups.push(() => bus.deactivate());
		await bus.activate(platform);
		const first = client.redis.options.retryStrategy(1);
		proxy.disconnectOn(channel);
		expect(await killSubscribers(name)).toBe(1);
		await wait(6000);
		expect(proxy.lost).toBeGreaterThanOrEqual(3);
		expect(proxy.lost).toBeLessThan(10);
		expect(delays[0]).toBe(first);
		expect(delays.slice(1, 4)).toEqual([100, 200, 400]);
		expect(sink.records.map(r => r.event)).toEqual(['redis.subscriber.interrupted']);
		expect(sink.records[0].attributes).toMatchObject({ owner: 'pubsub' });
		expect(JSON.stringify(sink.records)).not.toContain(channel);

		proxy.disconnectOn(null);
		const delivered = async data => {
			const envelope = JSON.stringify({ instanceId: 'remote', topic: 'chat', event: 'back', data });
			await waitFor(async () => {
				await server.publish(channel, envelope);
				return platform.published.some(p => p.data === data);
			});
		};
		await delivered(1);
		expect(sink.records.map(r => r.event)).toEqual(['redis.subscriber.interrupted', 'redis.pubsub.subscriber.recovered']);

		// An ordinary drop after a complete restore takes the original delay again.
		const before = delays.length;
		expect(await killSubscribers(name)).toBe(1);
		await delivered(2);
		expect(delays.slice(before)).toEqual([first]);
		expect(sink.records).toHaveLength(2);
	});

	it('forgets a partial restore when the owner releases the channels before retry', async () => {
		const server = servers()[0];
		const name = uniqueName('release');
		const password = uniqueName('password');
		const kept = name + ':kept', denied = name + ':denied', next = name + ':next';
		await server.acl('SETUSER', name, 'on', '>' + password, '+@all', '&' + name + ':*');
		cleanups.push(() => server.acl('DELUSER', name));
		const sub = openSubscriber({
			duplicate: options => server.duplicate({
				...options, connectionName: name, username: name, password, retryStrategy: () => 25, enableOfflineQueue: true
			})
		}, 'test');
		cleanups.push(async () => sub.disconnect());
		const delays = [];
		sub.on('reconnecting', delay => delays.push(delay));
		await sub.subscribe(kept, denied);
		// Revoking access disconnects the subscriber, then only one channel
		// can be restored. Drop both before the first refusal retry.
		await server.acl('SETUSER', name, 'resetchannels', '&' + kept, '&' + next);
		await waitFor(() => sink.records.some(r => r.event === 'redis.subscriber.resubscribe.failed'));
		expect(await server.publish(kept, 'ok')).toBe(1);
		await sub.unsubscribe(kept, denied);
		await sub.subscribe(next);
		expect(await killSubscribers(name)).toBe(1);
		await waitFor(() => delays.length === 2);
		expect(delays).toEqual([25, 25]);
		expect(sink.records.some(r => r.event === 'redis.subscriber.interrupted')).toBe(false);
		const received = [];
		sub.on('message', (channel, value) => received.push([channel, value]));
		await waitFor(async () => await server.publish(next, 'ok') === 1);
		await waitFor(() => received.length > 0);
		expect(received).toEqual([[next, 'ok']]);
	});

	it('pub/sub bus: a subscriber killed for good is reported and replaced, and delivery resumes', async () => {
		const name = uniqueName('pubsub');
		const channel = 'inttest-ended:pubsub:' + name;
		const client = endingClient(name);
		const subscribers = [];
		const endedSubscribers = new Set();
		const duplicate = client.duplicate.bind(client);
		client.duplicate = (options) => {
			const sub = duplicate(options);
			subscribers.push(sub);
			sub.on('end', () => endedSubscribers.add(sub));
			return sub;
		};
		const platform = mockPlatform();
		const bus = createPubSubBus(client, { channel });
		cleanups.push(() => bus.deactivate());
		await bus.activate(platform);

		// Killing one node connection makes a Cluster move to another node.
		// Close the whole subscriber Cluster to exercise its terminal end.
		if (isClusterBackend()) subscribers[0].disconnect();
		else expect(await killSubscribers(name)).toBe(1);
		await waitFor(() => sink.records.some((r) => r.event === 'redis.pubsub.subscriber.ended'));

		const envelope = JSON.stringify({ instanceId: 'remote', topic: 'chat', event: 'back', data: 1 });
		await waitFor(async () => {
			await admin.redis.publish(channel, envelope);
			return platform.published.some((p) => p.event === 'back');
		});
		expect(sink.records.filter((r) => r.event === 'redis.pubsub.subscriber.ended')).toHaveLength(1);
		expect(subscribers).toHaveLength(2);
		expect(endedSubscribers.has(subscribers[0])).toBe(true);
	}, 30000);

	it.skipIf(!supportsShardedPubSub)('sharded bus: a subscriber killed for good is reported and replaced, and delivery resumes', async () => {
		const name = uniqueName('sharded');
		const channelPrefix = 'inttest-ended:sharded:' + name + ':';
		const client = endingClient(name);
		const platform = mockPlatform();
		const bus = createShardedBus(client, { channelPrefix });
		cleanups.push(() => bus.deactivate());
		await bus.activate(platform);
		await bus.follow('chat');

		expect(await killSubscribers(name)).toBe(1);
		await waitFor(() => sink.records.some((r) => r.event === 'redis.sharded-pubsub.subscriber.ended'));

		const envelope = JSON.stringify({ instanceId: 'remote', topic: 'chat', event: 'back', data: 1 });
		await waitFor(async () => {
			await admin.redis.spublish(channelPrefix + 'chat', envelope);
			return platform.published.some((p) => p.event === 'back');
		});
		expect(sink.records.filter((r) => r.event === 'redis.sharded-pubsub.subscriber.ended')).toHaveLength(1);
	}, 30000);
	it.skipIf(!supportsShardedPubSub)('sharded bus: a refused channel does not stop another channel recovering', async () => {
		const name = uniqueName('acl');
		const channelPrefix = 'inttest-ended:acl:' + name + ':';
		const password = name + '-secret';
		const grant = (...channels) => Promise.all(servers().map((server) =>
			server.call('ACL', 'SETUSER', name, 'on', '>' + password, '+@all', '~*', 'resetchannels', ...channels.map((channel) => '&' + channel))));
		await grant(channelPrefix + '*');
		cleanups.push(() => Promise.all(servers().map((server) => server.call('ACL', 'DELUSER', name))));
		const connection = { connectionName: name, username: name, password, retryStrategy: () => null };
		const client = createBackendClient({
			keyPrefix: 'inttest-ended:',
			options: isClusterBackend() ? { redisOptions: connection } : connection
		});
		cleanups.push(() => client.quit());
		const platform = mockPlatform();
		const bus = createShardedBus(client, { channelPrefix });
		cleanups.push(() => bus.deactivate());
		await bus.activate(platform);
		await bus.follow('chat');
		await bus.follow('private');
		expect(await killSubscribers(name)).toBeGreaterThan(0);
		await grant(channelPrefix + 'chat');
		await waitFor(() => sink.records.some((r) => r.event === 'redis.sharded-pubsub.subscriber.ended'));
		const envelope = (topic) => JSON.stringify({ instanceId: 'remote', topic, event: 'back', data: topic });
		await waitFor(async () => {
			await admin.redis.spublish(channelPrefix + 'chat', envelope('chat'));
			return platform.published.some((p) => p.data === 'chat');
		});
		await admin.redis.spublish(channelPrefix + 'private', envelope('private'));
		await wait(100);
		expect(platform.published.some((p) => p.data === 'private')).toBe(false);
		await grant(channelPrefix + '*');
		await waitFor(async () => {
			await admin.redis.spublish(channelPrefix + 'private', envelope('private'));
			return platform.published.some((p) => p.data === 'private');
		});
	}, 30000);

});
