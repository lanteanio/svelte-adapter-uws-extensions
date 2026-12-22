import { randomUUID } from 'node:crypto';
import { setTimeout as wait } from 'node:timers/promises';
import { expect, it, vi } from 'vitest';
import Redis from 'ioredis';
import { clusterClient } from '../helpers/cluster-client.js';
import { outageProxy } from '../helpers/outage-proxy.js';
import { shardedPubsub } from '../helpers/capabilities.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { createShardedBus } from '../../../src/redis/sharded-pubsub.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { keySlot } from '../../../src/shared/cluster.js';

const until = (fn, timeout = 5000) => vi.waitFor(fn, { interval: 25, timeout });

async function promote(replica, master, restore = false) {
	await until(async () => expect(await replica.info('replication')).toContain('master_link_status:up'), 15000);
	// Restore the original topology without waiting for a second election
	// immediately after the first. The isolated cluster has no writers.
	expect(await replica.cluster('FAILOVER', ...(restore ? ['TAKEOVER'] : []))).toBe('OK');
	await until(async () => {
		expect((await replica.role())[0]).toBe('master');
		expect((await master.role())[0]).toBe('slave');
		expect(await master.info('replication')).toContain('master_link_status:up');
	}, 15000);
}

// Keep the old master unreachable by the bus throughout promotion. Control
// connections reach the six real nodes directly and restore the old roles.
it.skipIf(!shardedPubsub).each([false, true])('follows new rooms while their slot fails over (breaker %s)', async protectedBus => {
	const admin = clusterClient();
	const prefix = randomUUID() + ':';
	// Use different masters (slots 2546 and 9563) so the second case
	// can elect its replica while the first pair is still cooling down.
	const tag = protectedBus ? '{away}' : '{move}';
	const topics = Array.from({ length: 40 }, (_, i) => tag + 'room' + i);
	const slot = keySlot(prefix + topics[0]);
	const breaker = protectedBus ? createCircuitBreaker({ failureThreshold: 1, resetTimeout: 2000 }) : undefined;
	const direct = [];
	let proxy, redis, bus, master, replica;
	try {
		// After a promotion a node can still omit the new replica from SLOTS
		// while the pair already reports a healthy replication link.
		const slots = await until(async () => {
			const rows = await admin.cluster('SLOTS');
			expect(rows.find(([a, b]) => a <= slot && slot <= b)?.[3]).toBeDefined();
			return rows;
		}, 15000);
		const rangeOf = slot => slots.find(([a, b]) => a <= slot && slot <= b);
		const [, , from, to] = rangeOf(slot);
		// Moved slots split the ranges, down to a single slot. Any room on
		// another master will do, and its name has to stay short.
		let unaffected = 'healthy', other;
		while ((other = rangeOf(keySlot(prefix + unaffected))[2])[2] === from[2]) unaffected += 'x';
		const natMap = JSON.parse(process.env.INTEGRATION_REDIS_CLUSTER_NAT_MAP);
		const address = node => node[0] + ':' + node[1];
		for (const node of [from, to, other]) direct.push(new Redis(natMap[address(node)]));
		[master, replica] = direct;
		const healthy = direct[2];
		proxy = await outageProxy(natMap[address(from)], Number(process.env.INTEGRATION_OUTAGE_PROXY_PORT) || 0);
		natMap[address(from)] = { host: proxy.host, port: proxy.port };
		redis = clusterClient({ natMap });
		bus = createShardedBus({ redis, keyPrefix: '', key: k => k }, { channelPrefix: prefix, breaker });
		const platform = mockPlatform();
		platform.subscribers = () => 1;
		await bus.activate(platform);
		await bus.followBatch([unaffected, tag + 'existing']);
		proxy.cut();
		await wait(60);
		const socket = {};
		const startMs = performance.now();
		await Promise.all(topics.map((topic, i) => i % 2
			? bus.hooks.subscribe(socket, topic)
			: bus.hooks.subscribeBatch(socket, [topic])));
		expect(performance.now() - startMs).toBeLessThan(1000);
		if (breaker) expect(breaker.state).toBe('broken');
		const publish = (node, topic, data) => node.spublish(prefix + topic,
			JSON.stringify({ instanceId: 'peer', topic, event: 'change', data }));
		expect(await publish(master, topics[0], 'missed')).toBe(0);
		expect(await publish(healthy, unaffected, 'during')).toBe(1);
		await promote(replica, master);
		if (breaker) await until(() => expect(breaker.state).toBe('healthy'), 10000);
		const gaps = () => platform.published.filter(f => f.event === '__realtime.gap').map(f => f.topic);
		await until(() => expect(gaps().length).toBe(41));
		expect(new Set(gaps())).toEqual(new Set([...topics, tag + 'existing']));
		expect(await publish(replica, topics[0], 'after')).toBe(1);
		await until(() => expect(platform.published.filter(f => f.event === 'change').map(f => f.data)).toEqual(['during', 'after']));
	} finally {
		proxy?.restore();
		await bus?.deactivate();
		breaker?.destroy();
		redis?.disconnect();
		await proxy?.down();
		try {
			if (replica && (await replica.role())[0] === 'master') await promote(master, replica, true);
		} finally {
			for (const connection of direct) connection.disconnect();
			admin.disconnect();
		}
	}
}, 60000);
