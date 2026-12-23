import { afterEach, expect, it } from 'vitest';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { WS_SESSION_ID } from 'svelte-adapter-uws/testing';
import { createConnectionRegistry } from '../../../src/redis/registry.js';
import { keySlot } from '../../../src/shared/cluster.js';
import { clusterClient } from '../helpers/cluster-client.js';
import { address, promote, replicatedRange } from '../helpers/cluster-failover.js';
import { outageProxy } from '../helpers/outage-proxy.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { mockWs } from '../../helpers/mock-ws.js';

const HEARTBEAT = 2000;
const cleanup = [];
afterEach(async () => { for (const stop of cleanup.splice(0).reverse()) await stop(); });

it('sendTo of every server reaches everybody within a heartbeat of a failover, also who opened and closed a tab meanwhile', async () => {
	const prefix = 'inttest-registry-rows-failover:' + randomUUID() + ':';
	const natMap = JSON.parse(process.env.INTEGRATION_REDIS_CLUSTER_NAT_MAP);
	const slotOf = userId => keySlot(prefix + 'conns:' + userId);
	const admin = clusterClient();
	const slot = slotOf('user');
	const [first, last, master, replica] = await replicatedRange(admin, slot);
	admin.disconnect();
	// Only one server loses the master of the rows.
	const proxy = await outageProxy(natMap[address(master)]);
	cleanup.push(() => proxy.down());
	function server(overrides) {
		const connections = [], platform = mockPlatform();
		const open = (options) => {
			const redis = clusterClient({ ...overrides, ...options });
			redis.on('error', () => {});
			connections.push(redis);
			return redis;
		};
		const client = { redis: open(), keyPrefix: prefix, key: k => prefix + k, duplicate: open, quit: async () => {} };
		const registry = createConnectionRegistry(client, {
			identify: ws => ws.getUserData().userId, attributes: () => ({ room: 'r' }), heartbeat: HEARTBEAT
		});
		cleanup.push(async () => { await registry.destroy(); for (const redis of connections) redis.disconnect(); });
		return {
			client, registry, platform,
			async open(userId, sessionId) {
				const ws = mockWs({ userId, [WS_SESSION_ID]: sessionId });
				await registry.hooks.open(ws, { platform });
				return ws;
			},
			close: ws => registry.hooks.close(ws, { platform })
		};
	}
	const near = server({ natMap: { ...natMap, [address(master)]: { host: proxy.host, port: proxy.port } }, maxRedirections: 3 }), far = server();
	const users = [];
	for (let i = 0; users.length < 24; i++) if (first <= slotOf('u' + i) && slotOf('u' + i) <= last) users.push('u' + i);
	// The first half is connected here, the other half to the server that keeps its connection.
	const [here, there] = [users.slice(0, 12), users.slice(12)];
	const tabs = new Map();
	for (const user of here) tabs.set(user, await near.open(user, user + ' 1'));
	for (const user of there) tabs.set(user, await far.open(user, user + ' 1'));

	await proxy.down();
	await Promise.all(users.map(async user => near.close(await near.open(user, user + ' 2'))));
	const heir = await promote(replica, slot);
	await expect.poll(() => near.client.redis.slots[slot]?.[0], { timeout: 15000 }).toBe(heir);
	await delay(HEARTBEAT * 1.5);

	const reached = () => [near, far].flatMap(s => s.platform.sent.map(frame => frame.ws)).sort((a, b) => users.indexOf(a.getUserData().userId) - users.indexOf(b.getUserData().userId));
	for (const from of [near, far]) {
		near.platform.reset();
		far.platform.reset();
		await from.registry.sendTo({ room: 'r' }, 't', 'hello', 1);
		await expect.poll(() => reached().map(ws => ws.getUserData()[WS_SESSION_ID]), { timeout: 2000 }).toEqual(users.map(user => user + ' 1'));
	}
	for (const user of users) await far.registry.request(user, 'ping');
}, 90000);
