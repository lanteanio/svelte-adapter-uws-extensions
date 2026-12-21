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

function buffer(client, storage, options) {
	const store = createReplay(client, { storage, localFanoutOnStorageFailure: true, ...options });
	closers.push(() => store.destroy());
	const live = [];
	const platform = { publish(topic, event, data, sent) { live.push({ data, options: sent }); return true; } };
	return { live, publish: data => store.publish(platform, 'room', 'msg', data) };
}

async function connected(redis) {
	if (redis.status !== 'ready') await new Promise(resolve => redis.once('ready', resolve));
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

	it.each([
		...kinds.flatMap(([name, connect]) => [[name, 'no breaker', connect, {}], [name, 'a breaker', connect, { guarded: true }]]),
		[kinds[0][0], 'replicated durability', kinds[0][1], replicated]
	])('delivers each event once while the server of %s is unreachable (%s)', async (name, label, connect, { guarded, ...options }) => {
		const proxy = await backendProxy();
		const client = connect(proxy.connection);
		await connected(client.redis);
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
		await connected(client.redis);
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
		await connected(client.redis);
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
