import { shardedPubsub } from '../helpers/capabilities.js';
/**
 * The sharded bus recovers delivery after a live slot migration.
 *
 * When a hash slot migrates to a new master, Redis drops that slot's shard
 * subscriptions on the old master. A stale slot cache
 * would re-subscribe on the wrong node, where `node.ssubscribe` hangs. This
 * drives a real `CLUSTER SETSLOT` migration of a followed channel's slot and
 * asserts the bus re-resolves the new owner and keeps delivering.
 */
import { describe, it, expect, beforeAll, afterAll, afterEach } from 'vitest';
import { finishSlotMigration, importSlotKeys, slotOwner } from '../helpers/cluster-reshard.js';
import { clusterClient } from '../helpers/cluster-client.js';
import { createShardedBus } from '../../../src/redis/sharded-pubsub.js';
import { keySlot } from '../../../src/shared/cluster.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { mockWs } from '../../helpers/mock-ws.js';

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
			const subscriber = subscribers.get(fromId);
			// Redis pushes SUNSUBSCRIBE before it can read this PING.
			if (queuedPing) subscriber.stream.cork();
			const ping = queuedPing && subscriber.ping();
			try {
				await importSlotKeys(mastersById, slot, fromId, toId);
				await finishSlotMigration(mastersById, slot, fromId, toId);
				if (queuedPing) {
					await waitFor(() => !subscriber.condition.subscriber.channels('ssubscribe').length);
					expect(subscriber.commandQueue.length).toBe(1);
				}
			} finally {
				if (queuedPing) subscriber.stream.uncork();
			}
			if (queuedPing) expect(await ping).toBe('PONG');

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

	// One receiving bus with many topics on one master, and a sender that
	// publishes to all of them in turn without a pause. The ioredis prefix of
	// their clients is part of each slot.
	const keyPrefix = 'drv:';
	async function busyMaster(channelPrefix, redisOptions, count, work) {
		const slots = await ctrl.cluster('SLOTS');
		const fromId = slotOwner(slots, keySlot(keyPrefix + channelPrefix + 't0'));
		const onMaster = (name, n) => {
			const topics = [];
			for (let i = 0; topics.length < n; i++) {
				if (slotOwner(slots, keySlot(keyPrefix + channelPrefix + name + i)) === fromId) topics.push(name + i);
			}
			return topics;
		};
		const topics = onMaster('t', count);
		const sender = busClient(clusterClient({ keyPrefix }));
		const receiver = busClient(clusterClient({ keyPrefix, ...(redisOptions ? { redisOptions } : {}) }));
		const a = mockPlatform(), b = mockPlatform();
		const ws = mockWs({});
		for (const topic of topics) b.subscribe(ws, topic);
		const busA = createShardedBus(sender, { channelPrefix });
		const busB = createShardedBus(receiver, { channelPrefix });
		const subscribers = [];
		const sentByTopic = new Map();
		let timer, sent = 0;
		try {
			await receiver.redis.cluster('info');
			for (const node of receiver.redis.nodes('master')) {
				if (await node.cluster('MYID') !== fromId) continue;
				const duplicate = node.duplicate.bind(node);
				node.duplicate = (...args) => {
					const subscriber = duplicate(...args);
					// ioredis duplicates nodes for its own slot map reads too.
					if (args[0]?.enableReadyCheck === false) subscribers.push(subscriber);
					return subscriber;
				};
			}
			await busA.activate(a);
			await busB.activate(b);
			await busB.followBatch(topics);
			const platform = busA.wrap(a);
			function publishBatch() {
				for (let i = 0; i < 20; i++, sent++) {
					const topic = topics[sent % topics.length];
					sentByTopic.set(topic, (sentByTopic.get(topic) || 0) + 1);
					platform.publish(topic, 'msg', sent);
				}
			}
			const startPublishing = () => { timer = setInterval(publishBatch, 10); };
			await work({ startPublishing, fromId, onMaster, topics, platform, busB, b, subscribers });
			clearInterval(timer);
			const last = sent;
			const received = () => new Set(b.published.filter(p => p.event === 'msg').map(p => p.data));
			const receivedByTopic = () => {
				const counts = new Map();
				for (const p of b.published) {
					if (p.event !== 'msg') continue;
					counts.set(p.topic, (counts.get(p.topic) || 0) + 1);
				}
				return counts;
			};
			const gaps = () => b.published.filter(p => p.event === '__realtime.gap');
			return { last, sentByTopic, received, receivedByTopic, gaps, subscribers };
		} finally {
			clearInterval(timer);
			close.push(async () => {
				await Promise.allSettled([busA.deactivate(), busB.deactivate()]);
				sender.redis.disconnect();
				receiver.redis.disconnect();
			});
		}
	}

	/** @type {Array<() => Promise<void>>} */
	const close = [];
	afterEach(async () => { for (const stop of close.splice(0)) await stop(); });

	it('delivers every message of 3000 busy topics while other slots of their master move away', async () => {
		const toIds = [...mastersById.keys()];
		const channelPrefix = 'busy-reshard:';
		const moves = [];
		const { last, sentByTopic, received, receivedByTopic, gaps, subscribers } = await busyMaster(channelPrefix, null, 3000, async ({ startPublishing, fromId, onMaster, topics, busB }) => {
			startPublishing();
			const held = new Set(topics.map(topic => keySlot(keyPrefix + channelPrefix + topic)));
			const free = onMaster('free', 400).filter(topic => {
				const slot = keySlot(keyPrefix + channelPrefix + topic);
				return !held.has(slot) && held.add(slot);
			}).slice(0, 4);
			expect(free).toHaveLength(4);
			try {
				for (const topic of free) {
					const slot = keySlot(keyPrefix + channelPrefix + topic);
					const toId = toIds.filter(id => id !== fromId)[moves.length % (toIds.length - 1)];
					await importSlotKeys(mastersById, slot, fromId, toId);
					await finishSlotMigration(mastersById, slot, fromId, toId);
					moves.push({ slot, fromId, toId });
					// The bus holds nothing in that slot, so its map is stale here.
					await busB.follow(topic);
					await wait(200);
				}
			} finally {
				for (const { slot, fromId: home, toId } of moves) {
					await importSlotKeys(mastersById, slot, toId, home);
					await finishSlotMigration(mastersById, slot, toId, home);
				}
			}
			await wait(300);
		});
		await waitFor(() => received().size >= last);
		expect(last).toBeGreaterThan(1000);
		expect(received().size).toBe(last);
		const byTopic = receivedByTopic();
		let mismatchedTopics = 0;
		for (const [topic, expected] of sentByTopic) {
			if (byTopic.get(topic) !== expected) mismatchedTopics++;
		}
		expect(mismatchedTopics).toBe(0);
		expect(gaps().length).toBe(0);
		expect(subscribers.map(subscriber => subscriber.status)).toEqual(['ready']);
	}, 60000);

	it('delivers every message through a master that is slower than the client commandTimeout once', async () => {
		const { last, received, gaps, subscribers } = await busyMaster('busy-timeout:', { commandTimeout: 1000 }, 1000, async ({ startPublishing, fromId, onMaster, busB }) => {
			startPublishing();
			await wait(200);
			await mastersById.get(fromId).client('PAUSE', 2500, 'ALL');
			await busB.followBatch(onMaster('late', 20));
			await wait(500);
		});
		await waitFor(() => received().size >= last);
		expect(received().size).toBe(last);
		expect(gaps().length).toBe(0);
		expect(subscribers.map(subscriber => subscriber.status)).toEqual(['ready']);
	}, 60000);

	it('replaces a subscriber on which nothing arrived for the whole subscription deadline', async () => {
		const { gaps, subscribers } = await busyMaster('busy-silent:', null, 1000, async ({ startPublishing, fromId, onMaster, topics, platform, busB, b, subscribers }) => {
			// Pause before publishing. Any older bytes still in transit would
			// correctly keep this subscriber alive during the deadline.
			await mastersById.get(fromId).client('PAUSE', 13000, 'ALL');
			const stream = subscribers[0].stream;
			const before = stream.bytesRead;
			startPublishing();
			await busB.followBatch(onMaster('late', 20)).catch(() => {});
			expect(stream.bytesRead).toBe(before);
			await waitFor(() => {
				platform.publish(topics[0], 'again', 1);
				return b.published.some(p => p.event === 'again');
			}, 25000);
			await waitFor(() => b.published.some(p => p.event === '__realtime.gap' && p.topic === topics[0]), 15000);
		});
		expect(subscribers[0].status).toBe('end');
		expect(subscribers.at(-1).status).toBe('ready');
		expect(gaps().length).toBeGreaterThan(0);
	}, 60000);
});
