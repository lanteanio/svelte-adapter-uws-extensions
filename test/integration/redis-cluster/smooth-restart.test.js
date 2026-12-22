// The cluster is out of reach while an instance starts, or drops every
// connection at once, then comes back.
import Redis from 'ioredis';
import { afterEach, beforeEach, expect, it } from 'vitest';
import { shardedPubsub } from '../helpers/capabilities.js';
import { clusterClient } from '../helpers/cluster-client.js';
import { outageProxy } from '../helpers/outage-proxy.js';
import { createSmoothCluster } from '../../../src/redis/smooth-cluster.js';
import { captureRegistered } from '../../helpers/diagnostic-line.js';

const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const cleanups = [];
let sink;

beforeEach(() => { sink = captureRegistered(); });
afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
	sink.stop();
});

/** The nodes behind proxies, which take the whole cluster away at once. */
async function gate() {
	const nodes = Object.entries(JSON.parse(process.env.INTEGRATION_REDIS_CLUSTER_NAT_MAP));
	const proxies = await Promise.all(nodes.map(([, target]) => outageProxy(target)));
	cleanups.push(() => Promise.all(proxies.map((proxy) => proxy.down())));
	return {
		natMap: Object.fromEntries(nodes.map(([address], i) => [address, { host: '127.0.0.1', port: proxies[i].port }])),
		cut() { for (const proxy of proxies) proxy.cut(); },
		restore() { for (const proxy of proxies) proxy.restore(); }
	};
}

function instance(options, gated, connection = {}) {
	const open = (overrides) => {
		const cluster = gated
			? new Redis.Cluster(Object.values(gated.natMap), { natMap: gated.natMap, ...connection, ...overrides })
			: clusterClient(overrides);
		cluster.on('error', () => {});
		return cluster;
	};
	const connections = [open()];
	const client = {
		redis: connections[0],
		keyPrefix: 'int-restart:',
		key: (k) => 'int-restart:' + k,
		duplicate: (overrides) => {
			const sub = open(overrides);
			connections.push(sub);
			return sub;
		}
	};
	const coordinator = createSmoothCluster(client, options);
	cleanups.push(() => {
		coordinator.destroy();
		for (const connection of connections) connection.disconnect();
	});
	return coordinator;
}

it.each([
	['every room', '__smooth:every', {}],
	...(shardedPubsub ? [['sharded rooms', '__smooth:sharded', { roomTopics: ['__smooth:sharded'], shardedRooms: 'publish' }]] : [])
])('an instance that only watches receives soon after the cluster is back (%s)', async (_label, topic, options) => {
	const gated = await gate();
	gated.cut();
	let attempts = 0;
	const failedTwice = Promise.withResolvers();
	const watcher = instance({ ...options, onError: () => { if (++attempts === 2) failedTwice.resolve(); } }, gated,
		{ clusterRetryStrategy: (times) => times < 3 ? 100 : null });
	const seen = [];
	let gaps = 0;
	watcher.onMessage({
		onBroadcast: (_topic, _event, data) => { seen.push(data); },
		onRelayGap: () => { gaps++; }
	});
	await failedTwice.promise;

	gated.restore();
	const owner = instance(options);
	const { epoch } = await owner.acquireOwner(topic);
	let seq = 0;
	await expect.poll(() => {
		owner.relayBroadcast(topic, 'update', { x: 1 }, '', ++seq, epoch);
		return seen[0];
	}, { timeout: 10000, interval: 100 }).toEqual({ x: 1 });
	expect(gaps).toBe(1);
}, 60000);

it.runIf(shardedPubsub).each([200, 1000, 3000])('calls onRelayGap once after a drop of %s ms, when every sharded room arrives again', async (outage) => {
	const rooms = Array.from({ length: 8 }, (_, i) => '__smooth:drop' + outage + ':' + i);
	const options = { roomTopics: rooms, shardedRooms: 'publish', leaseMs: 60000 };
	const gated = await gate();
	const owner = instance(options);
	const epochs = await Promise.all(rooms.map(async (room) => (await owner.acquireOwner(room)).epoch));
	let seq = 0;
	const send = (event) => {
		seq++;
		rooms.forEach((room, i) => owner.relayBroadcast(room, event, {}, '', seq, epochs[i]));
	};
	const seen = { ready: new Set(), back: new Set() };
	let gaps = 0;
	const watcher = instance(options, gated);
	watcher.onMessage({
		onBroadcast: (room, event) => { seen[event].add(room); },
		// Sent once, so a room that is not subscribed yet misses it for good.
		onRelayGap: () => { if (++gaps === 1) send('back'); }
	});
	await expect.poll(() => { send('ready'); return seen.ready.size; }, { timeout: 10000 }).toBe(rooms.length);
	expect(gaps).toBe(0);

	gated.cut();
	await wait(outage);
	gated.restore();
	await expect.poll(() => seen.back.size, { timeout: 10000 }).toBe(rooms.length);
	await wait(3000);
	expect(gaps).toBe(1);
}, 60000);
