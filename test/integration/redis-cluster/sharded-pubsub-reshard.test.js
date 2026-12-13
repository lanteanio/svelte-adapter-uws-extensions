import { shardedPubsub } from '../helpers/capabilities.js';
/**
 * The sharded bus recovers delivery after a live slot migration.
 *
 * When a hash slot migrates to a new master, Redis drops that slot's shard
 * subscriptions on the old master (ioredis surfaces the server-initiated
 * unsubscribe as a connection error, not a clean event), and a stale slot cache
 * would re-subscribe on the wrong node, where `node.ssubscribe` hangs. This
 * drives a real `CLUSTER SETSLOT` migration of a followed channel's slot and
 * asserts the bus re-resolves the new owner and keeps delivering.
 */
import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { finishSlotMigration, importSlotKeys, slotOwner } from '../helpers/cluster-reshard.js';
import { clusterClient } from '../helpers/cluster-client.js';
import { createShardedBus } from '../../../src/redis/sharded-pubsub.js';
import { keySlot } from '../../../src/shared/cluster.js';
import { mockPlatform } from '../../helpers/mock-platform.js';

const wait = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitFor(fn, timeoutMs = 10000) {
	const start = Date.now();
	while (Date.now() - start < timeoutMs) {
		if (await fn()) return;
		await wait(25);
	}
	throw new Error('waitFor timed out after ' + timeoutMs + 'ms');
}

// Minimal RedisClient-shaped wrapper around a raw cluster client for the bus.
// The cluster path never uses client.duplicate (it duplicates per-master node
// connections itself), and channels are not key-prefixed.
function busClient(cluster) {
	return { redis: cluster, keyPrefix: '', key: (k) => k, duplicate: (o) => clusterClient(o) };
}

describe.skipIf(!shardedPubsub)('sharded bus survives a live slot migration (cluster)', () => {
	/** @type {import('ioredis').Cluster} */
	let ctrl;
	/** @type {Map<string, import('ioredis').Redis>} nodeId -> master node connection */
	let mastersById;

	beforeAll(async () => {
		ctrl = clusterClient();
		await ctrl.cluster('info');
		mastersById = new Map();
		for (const node of ctrl.nodes('master')) {
			mastersById.set(await node.cluster('MYID'), node);
		}
	});

	afterAll(async () => {
		if (ctrl) await ctrl.quit().catch(() => ctrl.disconnect());
	});

	it.each([false, true])('re-subscribes after reshard with an outstanding PING: %s', async (queuedPing) => {
		const channelPrefix = 'inttest-reshard:';
		const topic = 'room';
		const slot = keySlot(channelPrefix + topic);

		const clientA = busClient(clusterClient());
		const clientB = busClient(clusterClient());
		const subscribers = new Map();
		await clientB.redis.cluster('info');
		for (const node of clientB.redis.nodes('master')) {
			const id = await node.cluster('MYID');
			const duplicate = node.duplicate.bind(node);
			node.duplicate = (...args) => {
				const conn = duplicate(...args);
				subscribers.set(id, conn);
				return conn;
			};
		}

		const platA = mockPlatform();
		const platB = mockPlatform();
		const busA = createShardedBus(clientA, { channelPrefix });
		const busB = createShardedBus(clientB, { channelPrefix });

		try {
			await busA.activate(platA);
			await busB.activate(platB);
			await busA.follow(topic);
			await busB.follow(topic);

			// Baseline: A -> B delivery works before the reshard.
			busA.wrap(platA).publish(topic, 'msg', { n: 1 });
			await waitFor(() => platB.published.some((p) => p.data && p.data.n === 1));

			// Migrate the followed channel's slot to a different master.
			const fromId = slotOwner(await ctrl.cluster('SLOTS'), slot);
			const toId = [...mastersById.keys()].find((id) => id !== fromId);
			expect(fromId).toBeTruthy();
			expect(toId).toBeTruthy();
			if (queuedPing) {
				const subscriber = subscribers.get(fromId);
				const write = subscriber.stream.write.bind(subscriber.stream);
				// Keep a real ioredis PING command outstanding by delaying its
				// socket write. The live SUNSUBSCRIBE must update client state while
				// its parser consumes that command instead of emitting an error.
				subscriber.stream.write = (chunk, ...args) => {
					if (chunk.toString().toLowerCase().includes('\r\nping\r\n')) return true;
					return write(chunk, ...args);
				};
				void subscriber.ping().catch(() => {});
				expect(subscriber.commandQueue.length).toBeGreaterThan(0);
			}
			await importSlotKeys(mastersById, slot, fromId, toId);
			await finishSlotMigration(mastersById, slot, fromId, toId);

			// Recovery: once B reconciles onto the new owner, a publish lands.
			// Publishes are one-shot, so re-emit until B receives (or time out) -
			// this asserts eventual recovery without racing the reconcile.
			await waitFor(async () => {
				busA.wrap(platA).publish(topic, 'msg', { n: 2 });
				await wait(150);
				return platB.published.some((p) => p.data && p.data.n === 2);
			}, 10000);
			expect(platB.published.some((p) => p.data && p.data.n === 2)).toBe(true);

			// Subscribe operations still work on the migrated slot: re-follow from
			// scratch (unsubscribe on the new owner, then re-subscribe) and confirm
			// delivery, so a fresh follow after a reshard resolves the new owner.
			await busB.unfollow(topic);
			await busB.follow(topic);
			await waitFor(async () => {
				busA.wrap(platA).publish(topic, 'msg', { n: 3 });
				await wait(150);
				return platB.published.some((p) => p.data && p.data.n === 3);
			}, 10000);
			expect(platB.published.some((p) => p.data && p.data.n === 3)).toBe(true);
		} finally {
			await busA.deactivate().catch(() => {});
			await busB.deactivate().catch(() => {});
			await clientA.redis.quit().catch(() => clientA.redis.disconnect());
			await clientB.redis.quit().catch(() => clientB.redis.disconnect());
		}
	}, 30000);

	it('keeps the existing subscriber when the first follow of another slot gets MOVED', async () => {
		const channelPrefix = 'first-follow:';
		const slots = await ctrl.cluster('SLOTS');
		const stay = 'stay';
		const staySlot = keySlot(channelPrefix + stay);
		const fromId = slotOwner(slots, staySlot);
		const toId = [...mastersById.keys()].find(id => id !== fromId);
		const moved = Array.from({ length: 256 }, (_, i) => 'm' + i).find(topic => {
			const slot = keySlot(channelPrefix + topic);
			return slot !== staySlot && slotOwner(slots, slot) === fromId;
		});
		expect(moved).toBeTruthy();
		const slot = keySlot(channelPrefix + moved);
		const sender = busClient(clusterClient()), receiver = busClient(clusterClient());
		const a = mockPlatform(), b = mockPlatform();
		const busA = createShardedBus(sender, { channelPrefix });
		const busB = createShardedBus(receiver, { channelPrefix });
		const originalOwner = [];
		let redirects = 0;
		try {
			await receiver.redis.cluster('info');
			for (const node of receiver.redis.nodes('master')) {
				if (await node.cluster('MYID') !== fromId) continue;
				const duplicate = node.duplicate.bind(node);
				node.duplicate = (...args) => {
					const subscriber = duplicate(...args);
					subscriber.on('moved', () => { redirects++; });
					originalOwner.push(subscriber);
					return subscriber;
				};
			}
			await busA.activate(a);
			await busB.activate(b);
			await busB.follow(stay);
			const platform = busA.wrap(a);
			platform.publish(stay, 'msg', 1);
			await waitFor(() => b.published.some(p => p.data === 1));

			// Nothing follows the moved slot yet. Its old master will redirect
			// SSUBSCRIBE without dropping any of the receiver's channels.
			await importSlotKeys(mastersById, slot, fromId, toId);
			await finishSlotMigration(mastersById, slot, fromId, toId);
			try {
				const following = busB.follow(moved);
				platform.publish(stay, 'msg', 2);
				await following;
				platform.publish(stay, 'msg', 3);
				platform.publish(moved, 'msg', 4);
				await waitFor(() => b.published.some(p => p.data === 4));
				expect(redirects).toBe(1);
				expect(originalOwner.length).toBe(1);
				expect(originalOwner[0].status).toBe('ready');
				await waitFor(() => b.published.some(p => p.data === 3));
				expect(b.published.filter(p => p.topic === stay).map(p => p.data)).toEqual([1, 2, 3]);
			} finally {
				await busB.unfollow(moved);
				await importSlotKeys(mastersById, slot, toId, fromId);
				await finishSlotMigration(mastersById, slot, toId, fromId);
			}
		} finally {
			await Promise.all([busA.deactivate(), busB.deactivate()]);
			await Promise.all([sender.redis.quit(), receiver.redis.quit()]);
		}
	}, 30000);

	it('gets a followed channel back after its master drops the subscriber connection', async () => {
		const channelPrefix = 'inttest-reconnect:';
		const topic = 'room';
		const slot = keySlot(channelPrefix + topic);

		const clientA = busClient(clusterClient());
		const clientB = busClient(clusterClient());
		const platA = mockPlatform();
		const platB = mockPlatform();
		const busA = createShardedBus(clientA, { channelPrefix });
		const busB = createShardedBus(clientB, { channelPrefix });

		try {
			await busA.activate(platA);
			await busB.activate(platB);
			await busB.follow(topic);

			busA.wrap(platA).publish(topic, 'msg', { n: 1 });
			await waitFor(() => platB.published.some((p) => p.data && p.data.n === 1));

			// The owner closes every pub/sub connection. A cluster node connection
			// never reconnects (ioredis gives it no retry strategy), so the
			// channel only comes back if the bus replaces the connection.
			const ownerId = slotOwner(await ctrl.cluster('SLOTS'), slot);
			await mastersById.get(ownerId).client('KILL', 'TYPE', 'pubsub');

			await waitFor(async () => {
				busA.wrap(platA).publish(topic, 'msg', { n: 2 });
				await wait(150);
				return platB.published.some((p) => p.data && p.data.n === 2);
			}, 10000);
			expect(platB.published.some((p) => p.data && p.data.n === 2)).toBe(true);
		} finally {
			await busA.deactivate().catch(() => {});
			await busB.deactivate().catch(() => {});
			await clientA.redis.quit().catch(() => clientA.redis.disconnect());
			await clientB.redis.quit().catch(() => clientB.redis.disconnect());
		}
	}, 30000);
});
