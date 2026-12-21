// `localFanoutOnStorageFailure` promises the live event while the store is
// unavailable, and no second copy of an event the store may hold. Both halves
// are checked against a real server that becomes unreachable, refuses the
// write, or runs it without the answer arriving, for each kind of connection
// an application can hand the buffer. The Cluster mirror runs the same table
// through a Cluster client.

import { randomUUID } from 'node:crypto';
import Redis from 'ioredis';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createRedisClient } from '../../../src/redis/index.js';
import { createReplay } from '../../../src/redis/replay.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { keySlot } from '../../../src/shared/cluster.js';
import { closeConnection } from '../../../src/shared/redis-subscriber.js';
import { untilReady } from '../../helpers/redis-ready.js';
import { createBackendClient, isClusterBackend } from '../helpers/backend.js';
import { clusterClient } from '../helpers/cluster-client.js';
import { outageProxy } from '../helpers/outage-proxy.js';

const onCluster = isClusterBackend();
const closers = [];
let prefix, reader, admin;

beforeEach(async () => {
	prefix = 'inttest-replay-outage:' + randomUUID() + ':';
	admin = createBackendClient({ keyPrefix: prefix });
	await admin.redis.ping();
	for (const method of ['warn', 'error']) vi.spyOn(console, method).mockImplementation(() => {});
});
afterEach(async () => {
	for (const close of closers.splice(0).reverse()) await close();
	vi.restoreAllMocks();
	await admin.quit();
});

/** A proxy for each server of the backend, taken down and muted together. */
async function backendProxy() {
	let proxies, connection;
	if (onCluster) {
		const announced = Object.entries(JSON.parse(process.env.INTEGRATION_REDIS_CLUSTER_NAT_MAP));
		proxies = await Promise.all(announced.map(([, target]) => outageProxy(target)));
		connection = {
			nodes: proxies.map(({ host, port }) => ({ host, port })),
			natMap: Object.fromEntries(announced.map(([address], i) => [address, { host: proxies[i].host, port: proxies[i].port }]))
		};
	} else {
		const { host, port } = admin.redis.options;
		proxies = [await outageProxy({ host, port })];
		connection = { host: proxies[0].host, port: proxies[0].port };
	}
	const down = () => Promise.all(proxies.map(proxy => proxy.down()));
	closers.push(down);
	return {
		connection,
		down,
		lost: () => proxies.reduce((sum, proxy) => sum + proxy.lost, 0),
		loseOneReply(text) {
			let dropped = false;
			for (const proxy of proxies) proxy.loseOneReply(text, () => {
				if (dropped) return false;
				dropped = true;
				return true;
			});
		},
		holdNewConnections: () => proxies[0].holdNewConnections(),
		delayFin: () => proxies[0].delayFin(),
		loseRepliesTo: text => { for (const proxy of proxies) proxy.loseRepliesTo(text); }
	};
}

function application(redis, duplicate) {
	const opened = [redis];
	redis.on('error', () => {});
	closers.push(() => { for (const connection of opened) connection.disconnect(); });
	return {
		redis,
		keyPrefix: prefix,
		key: key => prefix + key,
		duplicate(options) {
			const copy = duplicate(options);
			copy.on('error', () => {});
			opened.push(copy);
			return copy;
		}
	};
}

function packageClient(options) {
	return ({ host, port }) => {
		const client = createRedisClient({ url: `redis://${host}:${port}`, keyPrefix: prefix, autoShutdown: false, options });
		closers.push(() => client.quit().catch(() => {}));
		return client;
	};
}

function applicationConnection(options) {
	return ({ host, port }) => {
		const redis = new Redis({ host, port, ...options });
		return application(redis, more => redis.duplicate(more));
	};
}

function applicationCluster(options) {
	return ({ nodes, natMap }) => {
		const open = more => new Redis.Cluster(nodes, {
			natMap,
			maxRedirections: 3,
			slotsRefreshTimeout: 2000,
			clusterRetryStrategy: attempts => attempts >= 3 ? null : 50,
			...options,
			...more,
			redisOptions: { connectTimeout: 2000, ...more?.redisOptions }
		});
		return application(open(), open);
	};
}

const kinds = onCluster ? [
	['a Cluster', applicationCluster()],
	['a Cluster without offline queue', applicationCluster({ enableOfflineQueue: false })]
] : [
	['the default client', packageClient()],
	['a client with offline queue kept', packageClient({ enableOfflineQueue: true, retryStrategy: () => 50 })],
	['a client with autoResendUnfulfilledCommands', packageClient({ autoResendUnfulfilledCommands: true })],
	['a connection of the application', applicationConnection({ maxRetriesPerRequest: 1, retryStrategy: () => 50 })]
];
const replicated = { durability: 'replicated', minReplicas: 1, replicationTimeoutMs: 200 };

function buffer(client, storage, options, topic = 'room') {
	const store = createReplay(client, { storage, localFanoutOnStorageFailure: true, ...options });
	closers.push(() => store.destroy());
	const live = [];
	const platform = { publish(topic, event, data, sent) { live.push({ data, options: sent }); return true; } };
	return { live, publish: (data, options) => store.publish(platform, topic, 'msg', data, options) };
}

// Shutdown must settle even if the driver has no deadline or a long retry.
async function promptly(pending) {
	let timer;
	try {
		return await Promise.race([pending, new Promise((_, reject) => {
			timer = setTimeout(() => reject(new Error('still pending after shutdown')), 1500);
		})]);
	} finally { clearTimeout(timer); }
}

function delayedCluster() {
	const [target] = Object.values(JSON.parse(process.env.INTEGRATION_REDIS_CLUSTER_NAT_MAP));
	const lookups = [];
	const redis = admin.redis.duplicate([{ host: 'startup.test', port: target.port }], {
		lazyConnect: true,
		dnsLookup: (_, done) => lookups.push(done)
	});
	const client = application(redis, () => redis.duplicate());
	return { client, lookups };
}

if (onCluster) {
	it.each([null, 60000])('ignores a stale DNS failure after reconnect (retry %s)', async delay => {
		const { client: { redis }, lookups } = delayedCluster();
		redis.options.clusterRetryStrategy = () => delay;
		const events = [];
		for (const name of ['end', 'close', 'reconnecting', 'ready']) redis.on(name, () => events.push(name));
		const first = redis.connect().catch(error => error);
		closeConnection(redis);
		await vi.waitFor(() => expect(events).toEqual(['end']));
		const next = redis.connect();
		lookups[1](null, '127.0.0.1');
		await next;
		lookups[0](new Error('stale DNS failure'));
		expect(await first).toBeInstanceOf(Error);
		await new Promise(resolve => setImmediate(resolve));
		expect(events).toEqual(['end', 'ready']);
		expect(redis.status).toBe('ready');
		expect(redis.nodes()).toHaveLength(6);
		expect(redis.reconnectTimeout).toBeFalsy();
		await expect(redis.ping()).resolves.toBe('PONG');
	});

	it('keeps new commands and pipelines while the old DNS lookup fails', async () => {
		const { client: { redis }, lookups } = delayedCluster();
		const first = redis.connect().catch(error => error);
		closeConnection(redis);
		await promptly(new Promise(resolve => redis.once('end', resolve)));
		const next = redis.connect();
		const command = redis.get('empty').catch(error => error);
		const pipeline = redis.pipeline().get('empty').exec().catch(error => error);
		lookups[0](new Error('stale DNS failure'));
		expect(await first).toBeInstanceOf(Error);
		expect(redis.status).toBe('connecting');
		lookups[1](null, '127.0.0.1');
		await next;
		await expect(command).resolves.toBeNull();
		await expect(pipeline).resolves.toEqual([[null, null]]);
	});

	it.each(['close', 'quit'])('ends retrying nodes and settles both a command and a pipeline on %s', async method => {
		const redis = clusterClient({ clusterNodeRetryStrategy: () => 60000 });
		const client = application(redis);
		if (method === 'quit') buffer(client, 'sortedset');
		await untilReady(redis);
		const nodes = await interruptNodes(redis);
		const command = redis.get('room').catch(error => error);
		const pipeline = redis.pipeline().get('room').exec();
		expect(nodes.reduce((n, node) => n + node.offlineQueue.length, 0)).toBe(2);
		if (method === 'close') closeConnection(redis);
		else await promptly(redis.quit());
		const [error, [[failure]]] = await promptly(Promise.all([command, pipeline]));
		expect(error).toBeInstanceOf(Error);
		expect(failure).toBeInstanceOf(Error);
		await vi.waitFor(() => expect(redis.status).toBe('end'));
		for (const node of nodes) {
			expect(node.status).toBe('end');
			expect(node.offlineQueue.length).toBe(0);
			expect(node.reconnectTimeout).toBeFalsy();
		}
	});

	it('settles commands after every node of a disconnected Cluster has ended', async () => {
		const redis = clusterClient();
		buffer(application(redis), 'sortedset');
		await untilReady(redis);
		const nodes = redis.nodes();
		await Promise.all(nodes.map(node => node.ping()));
		redis.disconnect();
		await vi.waitFor(() => expect(nodes.every(node => node.status === 'end')).toBe(true));
		expect(redis.status).toBe('end');
		await expect(promptly(redis.get('room'))).rejects.toThrow('Connection is closed');
	});
}

async function interruptNodes(redis) {
	const nodes = redis.nodes();
	expect(nodes).toHaveLength(6);
	await Promise.all(nodes.map(node => node.ping()));
	for (const node of nodes) node.stream.destroy();
	await vi.waitFor(() => expect(nodes.every(node => node.status === 'reconnecting')).toBe(true));
	return nodes;
}

describe.each(['sortedset', 'stream'])('%s', storage => {
	const stored = async () => (await reader.read('room', 0)).events.map(entry => entry.data);
	beforeEach(async () => {
		reader = createReplay(admin, { storage });
		// The topic has a sequence, so each publish below is one write.
		await reader.publish({ publish: () => true }, 'room', 'msg', 'first');
		// Finish the initial scan before changing permissions, memory or the
		// server role. The refusal must apply to the measured append alone.
		const key = admin.key('replay:seed:{replay-topics}');
		await expect.poll(() => admin.redis.hget(key, 'seeded')).toBe('1');
	});

	it('delivers exactly once after quit, before and after the socket closes', async () => {
		const client = createBackendClient({ keyPrefix: prefix });
		const { live, publish } = buffer(client, storage);
		try {
			await expect(publish('warm')).resolves.toMatchObject({ outcome: 'committed' });
		} finally {
			await client.quit();
		}
		live.length = 0;
		await expect(publish('immediate')).resolves.toMatchObject({ outcome: 'degraded' });
		await vi.waitFor(() => expect(client.redis.status).toBe('end'));
		await expect(publish('later')).resolves.toMatchObject({ outcome: 'degraded' });
		expect(live).toEqual(['immediate', 'later'].map(data => ({ data, options: { seq: false } })));
		expect(await stored()).toEqual(['first', 'warm']);
	});

	if (onCluster) it.each(['writer', 'both'])('discards queued publishes before reconnect with %s offline', async offline => {
		const client = createBackendClient({ keyPrefix: prefix, options: { clusterRetryStrategy: () => 60000 } });
		closers.push(() => { if (client.redis.status !== 'end') client.redis.disconnect(); });
		await untilReady(client.redis);
		const duplicate = vi.spyOn(client.redis, 'duplicate');
		const { live, publish } = buffer(client, storage, { ...replicated, localFanoutOnStorageFailure: false });
		await expect(publish('warm')).resolves.toMatchObject({ outcome: 'committed' });
		live.length = 0;
		const writer = duplicate.mock.results[0].value;
		for (const node of writer.nodes()) node.disconnect();
		await vi.waitFor(() => expect(writer.status).toBe('reconnecting'));
		if (offline === 'both') {
			for (const node of client.redis.nodes()) node.disconnect();
			await vi.waitFor(() => expect(client.redis.status).toBe('reconnecting'));
		}
		const pending = publish('queued');
		await vi.waitFor(() => expect(writer.offlineQueue.length).toBe(2));
		const second = publish('next');
		const ended = new Promise(resolve => client.redis.once('end', resolve));
		await promptly(client.quit());
		await promptly(ended);
		await client.redis.connect();
		const results = await promptly(Promise.all([pending, second]));
		for (const result of results) expect(result).toMatchObject({
			outcome: 'storage-rejected', persisted: false, broadcasted: false, phase: 'storage'
		});
		expect(writer.status).toBe('end');
		expect(writer.reconnectTimeout).toBeFalsy();
		expect(writer.offlineQueue.length).toBe(0);
		expect(live).toEqual([]);
		await expect(publish('fresh')).resolves.toMatchObject({ outcome: 'committed', seq: 3 });
		expect(await stored()).toEqual(['first', 'warm', 'fresh']);
	});

	if (onCluster) it('cancels the replicated writer when quit precedes DNS', async () => {
		const { client, lookups } = delayedCluster();
		const { redis } = client;
		const connecting = redis.connect().catch(error => error);
		const duplicate = vi.spyOn(redis, 'duplicate');
		const { live, publish } = buffer(client, storage, replicated);
		const pending = publish('waiting');
		await vi.waitFor(() => expect(lookups).toHaveLength(2));
		const writer = duplicate.mock.results[0].value;
		await promptly(redis.quit());
		for (const done of lookups) done(null, '127.0.0.1');
		await connecting;
		await expect(promptly(pending)).resolves.toMatchObject({ outcome: 'degraded', persisted: false });
		expect(live).toEqual([{ data: 'waiting', options: { seq: false } }]);
		expect(writer.status).toBe('end');
		expect(writer.nodes()).toHaveLength(0);
		expect(writer._readyDelayedCallbacks).toHaveLength(0);
		expect(await stored()).toEqual(['first']);
	});

	if (onCluster) it('rejects a replicated publish queued at a retrying pool node', async () => {
		const client = createBackendClient({ keyPrefix: prefix, options: { clusterNodeRetryStrategy: () => 60000 } });
		closers.push(() => client.redis.disconnect());
		await untilReady(client.redis);
		const duplicate = vi.spyOn(client.redis, 'duplicate');
		const { live, publish } = buffer(client, storage, replicated);
		await expect(publish('warm')).resolves.toMatchObject({ outcome: 'committed' });
		live.length = 0;
		const writer = duplicate.mock.results[0].value;
		const nodes = await interruptNodes(writer);
		const pending = publish('waiting');
		await vi.waitFor(() => expect(nodes.reduce((n, node) => n + node.offlineQueue.length, 0)).toBe(2));
		await promptly(client.quit());
		await expect(promptly(pending)).resolves.toMatchObject({ outcome: 'degraded', persisted: false });
		await vi.waitFor(() => expect(writer.status).toBe('end'));
		expect(nodes.every(node => node.offlineQueue.length === 0)).toBe(true);
		expect(live).toEqual([{ data: 'waiting', options: { seq: false } }]);
		expect(await stored()).toEqual(['first', 'warm']);
	});

	it.each([undefined, 2])('never repeats a write after losing one reply (seq %s)', async seq => {
		const proxy = await backendProxy();
		const client = onCluster
			? applicationCluster({ maxRedirections: 16 })(proxy.connection)
			: packageClient({ autoResendUnfulfilledCommands: true })(proxy.connection);
		await untilReady(client.redis);
		const topic = seq ? 'numbered' : 'room';
		if (seq) await reader.publish({ publish: () => true }, topic, 'msg', 'first', { seq: 1 });
		const { live, publish } = buffer(client, storage, {}, topic);
		proxy.loseOneReply('lost-once');
		const pending = publish('lost-once', seq ? { seq } : undefined);
		const result = await pending.catch(error => error);
		expect(proxy.lost()).toBe(1);
		await untilReady(client.redis);
		expect((await reader.read(topic, 0)).events.map(entry => entry.data)).toEqual(['first', 'lost-once']);
		expect(result).toMatchObject({ outcome: 'indeterminate', persisted: null, broadcasted: false });
		expect(live).toEqual([]);
		const after = await publish('after', seq ? { seq: 3 } : undefined);
		expect(after).toMatchObject({ outcome: 'committed', seq: 3 });
		expect((await reader.read(topic, 0)).events.map(entry => entry.data)).toEqual(['first', 'lost-once', 'after']);
		expect(live.map(entry => entry.data)).toEqual(['after']);
	});

	if (!onCluster) it.each([false, true])('preserves unrelated resends (automatic pipelines %s)', async enableAutoPipelining => {
		const proxy = await backendProxy();
		const client = applicationConnection({ enableAutoPipelining, autoResendUnfulfilledCommands: true })(proxy.connection);
		await untilReady(client.redis);
		const { live, publish } = buffer(client, storage);
		const key = prefix + 'value';
		await admin.redis.set(key, 'retained');
		proxy.loseOneReply('lost-once');
		const lost = publish('lost-once');
		const read = client.redis.get(key);
		await expect(promptly(lost)).resolves.toMatchObject({ outcome: 'indeterminate', persisted: null });
		await expect(promptly(read)).resolves.toBe('retained');
		expect(live).toEqual([]);
		expect(await stored()).toEqual(['first', 'lost-once']);
		expect(client.redis.options.autoResendUnfulfilledCommands).toBe(true);
	});

	if (!onCluster) it('settles a lost write during shutdown in the reconnect handshake', async () => {
		const proxy = await backendProxy();
		const client = packageClient({
			autoResendUnfulfilledCommands: true, retryStrategy: () => 100,
			commandTimeout: undefined, socketTimeout: undefined
		})(proxy.connection);
		await untilReady(client.redis);
		const { live, publish } = buffer(client, storage);
		proxy.holdNewConnections();
		proxy.loseOneReply('unanswered');
		const pending = publish('unanswered');
		const read = client.redis.get('other').catch(error => error);
		await vi.waitFor(() => expect(client.redis.status).toBe('connect'));
		await promptly(client.quit());
		await vi.waitFor(() => expect(client.redis.status).toBe('end'));
		await expect(promptly(pending)).resolves.toMatchObject({ outcome: 'indeterminate', persisted: null, broadcasted: false });
		await expect(promptly(read)).resolves.toBeInstanceOf(Error);
		expect(client.redis.prevCommandQueue?.length ?? 0).toBe(0);
		expect(live).toEqual([]);
		expect(await stored()).toEqual(['first', 'unanswered']);
	});

	if (!onCluster) it.each(['connecting', 'ready'])('dispatches during explicit reconnect at %s before QUIT', async status => {
		const redis = admin.redis.duplicate({ enableOfflineQueue: true });
		const client = application(redis, options => redis.duplicate(options));
		const { live, publish } = buffer(client, storage);
		await untilReady(redis);
		await redis.quit();
		await vi.waitFor(() => expect(redis.status).toBe('end'));
		redis.disconnect();
		const connecting = redis.connect();
		const queued = status === 'connecting' ? publish('reconnecting') : null;
		await connecting;
		if (queued) await expect(queued).resolves.toMatchObject({ outcome: 'committed' });
		const sent = publish('before-quit');
		const quit = redis.quit();
		expect(redis.commandQueue.toArray().map(entry => entry.command.name)).toEqual([queued ? 'evalsha' : 'eval', 'quit']);
		await quit;
		await expect(sent).resolves.toMatchObject({ outcome: 'committed' });
		const expected = queued ? ['reconnecting', 'before-quit'] : ['before-quit'];
		expect(live.map(entry => entry.data)).toEqual(expected);
		expect(await stored()).toEqual(['first', ...expected]);
	});

	if (!onCluster) it.each([{}, replicated])('refuses writes after QUIT without waiting for FIN (%j)', async options => {
		const proxy = await backendProxy();
		const client = applicationConnection()(proxy.connection);
		await untilReady(client.redis);
		const { live, publish } = buffer(client, storage, options);
		proxy.delayFin();
		await client.redis.quit();
		await expect(promptly(publish('after-quit'))).resolves.toMatchObject({ outcome: 'degraded', persisted: false });
		expect(live).toEqual([{ data: 'after-quit', options: { seq: false } }]);
		expect(await stored()).toEqual(['first']);
	});

	it('stores writes after an application reconnects a previously closed client', async () => {
		const redis = admin.redis.duplicate();
		const client = application(redis, options => onCluster ? redis.duplicate([], options) : redis.duplicate(options));
		const { publish } = buffer(client, storage);
		await untilReady(redis);
		await expect(publish('warm')).resolves.toMatchObject({ outcome: 'committed' });
		await redis.quit();
		await expect(publish('immediate')).resolves.toMatchObject({ outcome: 'degraded' });
		await vi.waitFor(() => expect(redis.status).toBe('end'));
		redis.disconnect();
		await redis.connect();
		await expect(redis.ping()).resolves.toBe('PONG');
		await expect(publish('again')).resolves.toMatchObject({ outcome: 'committed' });
		expect(await stored()).toEqual(['first', 'warm', 'again']);
	});

	it.each([
		...kinds.flatMap(([name, connect]) => [[name, 'no breaker', connect, {}], [name, 'a breaker', connect, { guarded: true }]]),
		[kinds[0][0], 'replicated durability', kinds[0][1], replicated]
	])('delivers each event once while the server of %s is unreachable (%s)', async (name, label, connect, { guarded, ...options }) => {
		const proxy = await backendProxy();
		const client = connect(proxy.connection);
		await untilReady(client.redis);
		const breaker = guarded ? createCircuitBreaker({ failureThreshold: 3, resetTimeout: 60000 }) : undefined;
		if (breaker) closers.push(() => breaker.destroy());
		const { live, publish } = buffer(client, storage, { breaker, ...options });
		await publish('warm');
		const before = await stored();
		expect(before).toEqual(['first', 'warm']);
		await proxy.down();
		await vi.waitFor(() => {
			const connections = onCluster ? client.redis.nodes('all') : [client.redis];
			expect(connections.filter(node => node.status === 'ready')).toHaveLength(0);
		}, { timeout: 5000 });
		// A connection of the writer's own can still find its socket half open.
		if (options.durability) await new Promise(resolve => setTimeout(resolve, 100));
		live.length = 0;
		const outcomes = [];
		for (let i = 0; i < 5; i++) outcomes.push((await publish(i)).outcome);
		expect(outcomes).toEqual(Array(5).fill('degraded'));
		expect(live).toEqual([0, 1, 2, 3, 4].map(data => ({ data, options: { seq: false } })));
		expect(await stored()).toEqual(before);
	});

	it.each([
		...kinds.map(([name, connect]) => [name, 'default durability', connect, {}]),
		[kinds[0][0], 'replicated durability', kinds[0][1], replicated]
	])('does not deliver an event of %s whose reply was lost (%s)', async (name, label, connect, options) => {
		const proxy = await backendProxy();
		const client = connect(proxy.connection);
		await untilReady(client.redis);
		const { live, publish } = buffer(client, storage, options);
		await publish('warm');
		live.length = 0;
		proxy.loseRepliesTo('unanswered');
		const pending = publish('unanswered');
		await vi.waitFor(() => expect(proxy.lost()).toBeGreaterThan(0), { timeout: 5000 });
		// A client that resends would otherwise try for as long as it can connect.
		const timer = setTimeout(proxy.down, 300);
		try { await expect(pending).resolves.toMatchObject({ outcome: 'indeterminate', persisted: null, broadcasted: false }); }
		finally { clearTimeout(timer); }
		expect(live).toEqual([]);
		expect((await stored()).filter(data => data === 'unanswered').length).toBeGreaterThan(0);
	});

	/** Run `change` on every master, and `restore` afterwards. */
	async function onMasters(change, restore) {
		const nodes = onCluster ? admin.redis.nodes('master') : [admin.redis];
		closers.push(() => Promise.all(nodes.map(restore)));
		await Promise.all(nodes.map(change));
	}

	const refusals = [
		['OOM', /OOM/, async () => {
			const [node] = onCluster ? admin.redis.nodes('master') : [admin.redis];
			const [, policy] = await node.config('GET', 'maxmemory-policy');
			const [, limit] = await node.config('GET', 'maxmemory');
			await onMasters(
				async master => { await master.config('SET', 'maxmemory-policy', 'noeviction'); await master.config('SET', 'maxmemory', '1'); },
				async master => { await master.config('SET', 'maxmemory', limit); await master.config('SET', 'maxmemory-policy', policy); }
			);
		}],
		['NOPERM', /ACL failure|can't run this command|no permissions/, async redis => {
			const user = 'inttest-outage-' + randomUUID();
			const nodes = onCluster ? admin.redis.nodes('all') : [admin.redis];
			closers.push(() => Promise.all(nodes.map(node => node.acl('DELUSER', user))));
			for (const node of nodes) await node.acl('SETUSER', user, 'on', '>isolated-test', '~*', '+@all', storage === 'stream' ? '-xadd' : '-zadd');
			for (const node of onCluster ? redis.nodes('all') : [redis]) await node.auth(user, 'isolated-test');
		}],
		...(onCluster ? [['CLUSTERDOWN', /CLUSTERDOWN/, async () => {
			const slot = keySlot(prefix + 'replay:seq:{room}');
			const nodes = admin.redis.nodes('all');
			const [, coverage] = await nodes[0].config('GET', 'cluster-require-full-coverage');
			const owner = await (async () => {
				for (const node of admin.redis.nodes('master')) {
					const [[, , [, , id]]] = (await node.cluster('SLOTS')).filter(([from, to]) => from <= slot && slot <= to);
					if (id === await node.cluster('MYID')) return node;
				}
			})();
			closers.push(async () => {
				await owner.cluster('ADDSLOTS', slot);
				await owner.cluster('BUMPEPOCH');
				await vi.waitFor(async () => {
					for (const node of nodes) expect(await node.cluster('INFO')).toContain('cluster_slots_assigned:16384');
				}, { timeout: 15000, interval: 100 });
				await Promise.all(nodes.map(node => node.config('SET', 'cluster-require-full-coverage', coverage)));
			});
			await Promise.all(nodes.map(node => node.config('SET', 'cluster-require-full-coverage', 'no')));
			await owner.cluster('DELSLOTS', slot);
			await Promise.all(nodes.filter(node => node !== owner).map(node => node.cluster('DELSLOTS', slot).catch(() => {})));
		}]] : [['READONLY', /READONLY/, async () => {
			closers.push(() => admin.redis.replicaof('NO', 'ONE'));
			// A replica of nothing: it keeps its data and refuses writes.
			await admin.redis.replicaof('127.0.0.1', '1');
		}]])
	];
	it.each(refusals)('delivers an event the server refuses with %s', async (code, message, refuse) => {
		const client = onCluster
			? application(clusterClient({ maxRedirections: 3, scaleReads: 'master' }), more => clusterClient(more))
			: applicationConnection()({ host: admin.redis.options.host, port: admin.redis.options.port });
		await untilReady(client.redis);
		const { live, publish } = buffer(client, storage);
		await publish('warm');
		live.length = 0;
		await refuse(client.redis);
		const result = await publish('refused');
		expect(result).toMatchObject({ outcome: 'degraded', persisted: false, broadcasted: true, error: { message: expect.stringMatching(message) } });
		expect(live).toEqual([{ data: 'refused', options: { seq: false } }]);
		for (const close of closers.splice(0).reverse()) await close();
		expect(await stored()).toEqual(['first', 'warm']);
	});
});
