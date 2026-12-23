// Members come and go while servers have no connection to a real Redis.
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { afterEach, expect, it } from 'vitest';
import { createGroup } from '../../../src/redis/groups.js';
import { createRedisClient } from '../../../src/redis/index.js';
import { createBackendClient, isClusterBackend, resetBackendKeys } from '../helpers/backend.js';
import { outageProxy } from '../helpers/outage-proxy.js';
import { mockWs } from '../../helpers/mock-ws.js';

const cleanup = [];
afterEach(async () => { for (const stop of cleanup.splice(0).reverse()) await stop(); });

/** One server, whose clients keep the member list as the adapter's group client does. */
function server(client, options) {
	const lists = new Map(), leaves = [], heard = [];
	const apply = (ws, event, data) => {
		if (event === 'members') { lists.set(ws, data.map(({ role }) => role)); return; }
		const roles = lists.get(ws);
		if (event === 'join') roles?.push(data.role);
		else if (event === 'leave' && roles?.includes(data.role)) roles.splice(roles.indexOf(data.role), 1);
	};
	const platform = {
		publish(topic, event, data) {
			heard.push(event);
			if (event === 'leave') leaves.push(data.role);
			for (const ws of lists.keys()) if (ws.isSubscribed(topic)) apply(ws, event, data);
			return true;
		},
		send(ws, _topic, event, data) { apply(ws, event, data); return 1; }
	};
	const group = createGroup(client, 'room', options);
	cleanup.push(() => group.destroy());
	return {
		group, leaves, heard, platform,
		async join(role) { const ws = mockWs(); expect(await group.join(ws, platform, role)).toBe(true); return ws; },
		leave: ws => group.leave(ws, platform).then(() => lists.delete(ws)),
		shown: () => [...lists.values()].map(roles => roles.toSorted())
	};
}

/** Redis, reached directly and through proxies that can fail. */
function backend() {
	const keyPrefix = 'inttest-groups-outage:' + randomUUID() + ':';
	const direct = createBackendClient({ keyPrefix });
	cleanup.push(async () => { await resetBackendKeys(direct); await direct.quit(); });
	const { host, port } = direct.redis.options;
	return {
		direct,
		async behindProxy(options) {
			const proxy = await outageProxy({ host, port });
			cleanup.push(() => proxy.down());
			const client = createRedisClient({ url: 'redis://' + proxy.host + ':' + proxy.port, keyPrefix, autoShutdown: false, options: { commandTimeout: 300, maxRetriesPerRequest: 1 } });
			cleanup.push(() => client.quit());
			return { proxy, ...server(client, options) };
		}
	};
}

it.skipIf(isClusterBackend()).each([
	['the server they leave', ['near']],
	['the other server', ['far']],
	['both servers', ['near', 'far']]
])('shows the right members on every server after %s had no Redis', async (_label, away) => {
	const { direct, behindProxy } = backend();
	const near = await behindProxy(), far = await behindProxy(), online = server(direct);
	const proxies = { near: near.proxy, far: far.proxy };
	const leaving = await near.join('admin'), alsoLeaving = await online.join('admin');
	await near.join('viewer');
	await far.join('member');
	await online.join('member');

	for (const name of away) proxies[name].cut();
	await near.leave(leaving);
	await online.leave(alsoLeaving);
	await online.join('viewer');
	await delay(1000);
	for (const name of away) proxies[name].restore();

	const present = ['member', 'member', 'viewer', 'viewer'];
	// A heartbeat after at most 5 seconds, then 6 until lists in doubt are checked.
	await expect.poll(() => [near, far, online].flatMap(s => s.shown()), { timeout: 20000 }).toEqual([present, present, present, present]);
	await delay(5500);
	expect([near, far, online].flatMap(s => s.shown())).toEqual([present, present, present, present]);
	// Its own leave and the one of the other server, if it heard of it.
	expect(near.leaves.length).toBe(away.includes('near') ? 1 : 2);
	expect(online.leaves).toEqual(['admin', 'admin']);
}, 50000);

it.skipIf(isClusterBackend())('takes out the members of a crashed server although the answer to their removal was lost', async () => {
	const { direct, behindProxy } = backend(), options = { memberTtl: 6 };
	const near = await behindProxy(options), crashed = server(direct, options);
	await near.join('admin');
	await crashed.join('member');
	await expect.poll(() => near.shown()).toEqual([['admin', 'member']]);
	crashed.group.destroy();
	const entries = Object.values(await direct.redis.hgetall(direct.key('group:{room}:members'))).map(raw => JSON.parse(raw));
	const { ts } = entries.find(({ role }) => role === 'member');
	// The first heartbeat after it has expired removes it.
	near.proxy.loseOneReply('pexpire', () => Date.now() > ts + 6000);
	await expect.poll(() => near.shown(), { timeout: 20000 }).toEqual([['admin']]);
	expect(near.proxy.lost).toBe(1);
}, 40000);

it.skipIf(isClusterBackend())('corrects a client that ignored a leave because it did not show the member', async () => {
	const { direct, behindProxy } = backend();
	const near = await behindProxy(), online = server(direct);
	await near.join('member');
	const missed = async (change) => {
		near.proxy.cut();
		const result = await change();
		near.proxy.restore();
		await expect.poll(async () => {
			await online.group.publish(online.platform, 'ping');
			return near.heard.includes('ping');
		}, { timeout: 4000 }).toBe(true);
		near.heard.length = 0;
		return result;
	};
	await online.join('viewer');
	await expect.poll(() => near.shown()).toEqual([['member', 'viewer']]);
	const unseen = await missed(() => online.join('admin'));
	await online.leave(unseen);
	const last = await online.join('admin');
	await expect.poll(() => near.shown()).toEqual([['admin', 'member', 'viewer']]);
	await missed(() => online.leave(last));
	expect(near.shown()).toEqual([['admin', 'member', 'viewer']]);
	await expect.poll(() => near.shown(), { timeout: 15000 }).toEqual([['member', 'viewer']]);
}, 40000);
