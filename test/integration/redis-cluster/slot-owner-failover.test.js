import { afterEach, expect, it } from 'vitest';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import Redis from 'ioredis';
import { createCrdtCluster } from '../../../src/redis/crdt.js';
import { createGroup } from '../../../src/redis/groups.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { keySlot } from '../../../src/shared/cluster.js';
import { clusterClient } from '../helpers/cluster-client.js';
import { address, promote, replicatedRange, witnesses } from '../helpers/cluster-failover.js';
import { outageProxy } from '../helpers/outage-proxy.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { mockWs } from '../../helpers/mock-ws.js';

const natMap = JSON.parse(process.env.INTEGRATION_REDIS_CLUSTER_NAT_MAP);
const upTo = count => Array.from({ length: count }, (_, i) => i);
const cleanup = [];
afterEach(async () => { for (const stop of cleanup.splice(0).reverse()) await stop(); });

function wrap(prefix, overrides) {
	const connections = [];
	const open = (options) => {
		const redis = clusterClient({ ...overrides, ...options });
		redis.on('error', () => {});
		connections.push(redis);
		return redis;
	};
	cleanup.push(() => { for (const redis of connections) redis.disconnect(); });
	return { redis: open(), keyPrefix: prefix, key: k => prefix + k, duplicate: open, quit: async () => {} };
}

/** A client that loses the master of `slot`, and what is needed to give that slot a new one. */
async function losing(prefix, slot) {
	const admin = clusterClient();
	const [first, last, master, replica] = await replicatedRange(admin, slot);
	admin.disconnect();
	const proxy = await outageProxy(natMap[address(master)]);
	cleanup.push(() => proxy.down());
	const client = wrap(prefix, { natMap: { ...natMap, [address(master)]: { host: proxy.host, port: proxy.port } } });
	return {
		client, master: natMap[address(master)], owns: other => first <= other && other <= last,
		/**
		 * Nothing waits for an answer when the master dies, so ioredis alone never asks for the
		 * new owner. Without `send` the client has nothing to say until it knows the new one.
		 */
		async failOver(send) {
			await Promise.all(client.redis.nodes('master').map(node => node.ping()));
			await Promise.all([once(client.redis, '-node'), proxy.down()]);
			const heir = await promote(replica, slot);
			const deadline = Date.now() + 15000;
			while (client.redis.slots[slot]?.[0] !== heir) {
				if (Date.now() > deadline) throw new Error('the client never learned the new owner of slot ' + slot);
				await send?.();
				await delay(50);
			}
		}
	};
}

const clients = [['a client that sends', false], ['a quiet client', true]];

it.each(clients)('keeps the events of a group in order again after a failover, %s', async (_label, quiet) => {
	const prefix = 'inttest-group-failover:' + randomUUID() + ':';
	const { client, master, failOver } = await losing(prefix, keySlot(prefix + 'group:{room}:members'));
	// An open breaker stops the heartbeat, whose writes would find the new owner after a few seconds.
	const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
	cleanup.push(() => breaker.destroy());
	breaker.failure(new Error('down'));
	const sender = createGroup(client, 'room', { breaker }), receiver = createGroup(wrap(prefix), 'room');
	const near = mockPlatform(), far = mockPlatform();
	cleanup.push(() => sender.destroy(), () => receiver.destroy());
	await receiver.join(mockWs(), far);
	const channel = prefix + 'group:{room}:events';
	const plain = await witnesses(channel, ({ event, data }) => [event, data]);
	cleanup.push(() => plain.stop());
	async function burst(event, through = client.redis.slots[keySlot(channel)][0]) {
		await Promise.all(upTo(200).map(i => sender.publish(near, event, i)));
		await plain.compare(event, 200, through, () => far.published.filter(frame => frame.event === event).map(frame => frame.data));
	}
	await burst('before', master.host + ':' + master.port);
	await failOver(quiet ? undefined : () => sender.publish(near, 'during', 0));
	for (const event of ['after 1', 'after 2', 'after 3']) await burst(event);
}, 90000);

it.each(clients)('sends the state of a document after the request it answers again after a failover, %s', async (_label, quiet) => {
	const prefix = 'inttest-doc-failover:' + randomUUID() + ':';
	const slotOf = topic => keySlot(prefix + 'crdt:persist:' + topic);
	const { client, master, owns, failOver } = await losing(prefix, slotOf('doc'));
	const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
	const documents = createCrdtCluster(client, { breaker, persistLeaseMs: 600 });
	cleanup.push(() => breaker.destroy(), () => documents.destroy());
	documents.onMessage({
		onSyncRequest: (declKey, topic, _sv, from) => { if (from.startsWith('local:')) documents.sendSyncReply(declKey, topic, new Uint8Array(100), from); }
	});
	// Documents of its own for each round, so that nothing late from one counts in the next.
	const topics = [];
	for (let i = 0; topics.length < 400; i++) if (owns(slotOf('doc-' + i))) topics.push('doc-' + i);
	const round = n => topics.slice(n * 100, n * 100 + 100);

	// On every node: only the one the messages are sent through is sure to get them all, and in time.
	const kinds = new Map();
	for (const port of new Set(Object.values(natMap).map(target => target.port))) {
		const listener = new Redis(port, '127.0.0.1'), heard = new Map();
		cleanup.push(() => listener.disconnect());
		kinds.set(port, heard);
		listener.on('message', (_channel, raw) => {
			const { t, k } = JSON.parse(raw);
			heard.get(t)?.push(k);
		});
		await listener.subscribe(prefix + 'crdt:events');
	}

	// An edit the breaker refuses is owed: once it closes, a request and the state go out together.
	async function sync(names) {
		breaker.failure(new Error('down'));
		for (const topic of names) documents.relayUpdate('topic:doc', topic, new Uint8Array(10));
		for (const heard of kinds.values()) for (const topic of names) heard.set(topic, []);
		// The client knows the first master under the address of the proxy.
		const heard = kinds.get(Number(client.redis.slots[slotOf('doc')][0].split(':').at(-1))) ?? kinds.get(master.port);
		breaker.reset();
		await expect.poll(() => names.filter(topic => new Set(heard.get(topic)).size < 2), { timeout: 10000 }).toEqual([]);
		// The next request for a document can come while others still wait, on a slow
		// node even before the first answer. What counts is which of them comes first.
		return names.map(topic => [...new Set(heard.get(topic))]);
	}
	const inOrder = round(0).map(() => ['sreq', 'u']);
	expect(await sync(round(0))).toEqual(inOrder);
	await failOver(quiet ? undefined : () => sync(['doc']));
	for (const n of [1, 2, 3]) expect(await sync(round(n))).toEqual(inOrder);
}, 90000);
