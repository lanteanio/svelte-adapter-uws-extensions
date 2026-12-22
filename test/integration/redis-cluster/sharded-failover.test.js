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
	const ask = async () => expect(await replica.cluster('FAILOVER', ...(restore ? ['TAKEOVER'] : []))).toBe('OK');
	await ask();
	let asked = performance.now();
	await until(async () => {
		// The other masters vote for one node pair only once in a while, and
		// Redis gives up on the request after five seconds.
		if (performance.now() - asked > 6000 && (await replica.role())[0] !== 'master') {
			asked = performance.now();
			await ask();
		}
		expect((await replica.role())[0]).toBe('master');
		expect((await master.role())[0]).toBe('slave');
		expect(await master.info('replication')).toContain('master_link_status:up');
	}, 25000);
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

// A failover without a restart turns the master into a replica, which keeps
// its shard channels and accepts new ones without a redirect.
it.skipIf(!shardedPubsub)('leaves a master that a failover demoted, also the channels followed and released meanwhile', async () => {
	const admin = clusterClient();
	const prefix = randomUUID() + ':';
	const slot = keySlot(prefix + '{switch}');
	const natMap = JSON.parse(process.env.INTEGRATION_REDIS_CLUSTER_NAT_MAP);
	const direct = [], clients = [], buses = [];
	const open = async () => {
		const redis = clusterClient();
		const bus = createShardedBus({ redis, keyPrefix: '', key: k => k }, { channelPrefix: prefix });
		const platform = mockPlatform();
		clients.push(redis);
		buses.push(bus);
		await bus.activate(platform);
		return { bus, platform };
	};
	let master, replica, moving = false, churn;
	try {
		const row = await until(async () => {
			const found = (await admin.cluster('SLOTS')).find(([a, b]) => a <= slot && slot <= b);
			expect(found?.[3]).toBeDefined();
			return found;
		}, 15000);
		for (const node of row.slice(2, 4)) direct.push(new Redis(natMap[node[0] + ':' + node[1]]));
		[master, replica] = direct;
		const busy = await open(), late = await open();
		const topic = name => '{switch}' + name;
		const kept = Array.from({ length: 20 }, (_, i) => topic('kept' + i));
		await busy.bus.followBatch(kept);

		const live = new Set(kept);
		const changes = [];
		let next = 0;
		moving = true;
		churn = (async () => {
			while (moving) {
				const name = topic('churn' + next++ % 40);
				changes.push(live.delete(name) ? busy.bus.unfollow(name) : (live.add(name), busy.bus.follow(name)));
				await new Promise(resolve => setTimeout(resolve, 2));
			}
		})();
		await promote(replica, master);
		// This bus had nothing on the old master, so nobody told it of the change.
		await late.bus.follow(topic('late'));
		moving = false;
		await churn;
		await Promise.all(changes);

		const channels = async node => (await node.call('PUBSUB', 'SHARDCHANNELS', prefix + '*')).sort();
		await until(async () => {
			expect(await channels(master)).toEqual([]);
			expect(await channels(replica)).toEqual([...live, topic('late')].map(name => prefix + name).sort());
		}, 20000);
		for (const name of [...live, topic('late')]) {
			expect(await replica.spublish(prefix + name, JSON.stringify({ instanceId: 'peer', topic: name, event: 'after', data: name }))).toBe(1);
		}
		const after = platform => platform.published.filter(f => f.event === 'after').map(f => f.data).sort();
		await until(() => {
			expect(after(busy.platform)).toEqual([...live].sort());
			expect(after(late.platform)).toEqual([topic('late')]);
		});
	} finally {
		moving = false;
		await churn;
		for (const bus of buses) await bus.deactivate();
		for (const redis of clients) redis.disconnect();
		try {
			if (replica && (await replica.role())[0] === 'master') await promote(master, replica, true);
		} finally {
			for (const connection of direct) connection.disconnect();
			admin.disconnect();
		}
	}
}, 120000);
