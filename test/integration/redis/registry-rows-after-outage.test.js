// People reload pages and open and close tabs while their server has no connection to a real Redis.
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { afterEach, expect, it } from 'vitest';
import { WS_SESSION_ID } from 'svelte-adapter-uws/testing';
import { createRedisClient } from '../../../src/redis/index.js';
import { createConnectionRegistry } from '../../../src/redis/registry.js';
import { createBackendClient, isClusterBackend, resetBackendKeys } from '../helpers/backend.js';
import { outageProxy } from '../helpers/outage-proxy.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { mockWs } from '../../helpers/mock-ws.js';

const cleanup = [];
afterEach(async () => { for (const stop of cleanup.splice(0).reverse()) await stop(); });

it.skipIf(isClusterBackend())('reaches everybody within a heartbeat after an outage, whatever they did meanwhile', async () => {
	const keyPrefix = 'inttest-registry-rows:' + randomUUID() + ':';
	const direct = createBackendClient({ keyPrefix });
	cleanup.push(async () => { await resetBackendKeys(direct); await direct.quit(); });
	const { host, port } = direct.redis.options;
	const proxy = await outageProxy({ host, port });
	cleanup.push(() => proxy.down());
	const client = createRedisClient({ url: 'redis://' + proxy.host + ':' + proxy.port, keyPrefix, autoShutdown: false });
	cleanup.push(() => client.quit());
	client.redis.on('error', () => {});
	function server(client) {
		const platform = mockPlatform();
		const registry = createConnectionRegistry(client, {
			identify: ws => ws.getUserData().userId, attributes: () => ({ room: 'r' }), heartbeat: 1000
		});
		cleanup.push(() => registry.destroy());
		return {
			registry, platform,
			async open(userId, sessionId) {
				const ws = mockWs({ userId, [WS_SESSION_ID]: sessionId });
				await registry.hooks.open(ws, { platform });
				return ws;
			},
			close: ws => registry.hooks.close(ws, { platform })
		};
	}
	const home = server(client), other = server(direct);
	await other.open('elsewhere', 'elsewhere');
	const reload = await home.open('reload', 'reload 1');
	const expected = { kept: await home.open('kept', 'kept 1'), 'second closed': await home.open('second closed', 'closed 1') };
	await home.open('second opened', 'opened 1');
	expected['opened and closed'] = await home.open('opened and closed', 'both 1');
	const second = await home.open('second closed', 'closed 2');

	proxy.cut();
	await expect.poll(() => client.redis.status).not.toBe('ready');
	await home.close(reload);
	expected.reload = await home.open('reload', 'reload 2');
	expected['second opened'] = await home.open('second opened', 'opened 2');
	await home.close(second);
	await home.close(await home.open('opened and closed', 'both 2'));
	await delay(300);
	proxy.restore();

	const users = Object.keys(expected).sort();
	await expect.poll(async () => (await Promise.all(users.map(user => other.registry.lookup(user))))
		.map(row => row?.sessionId), { timeout: 5000 })
		.toEqual(users.map(user => expected[user].getUserData()[WS_SESSION_ID]));
	for (const from of [home, other]) {
		await expect.poll(async () => {
			home.platform.reset();
			await from.registry.sendTo({ room: 'r' }, 't', 'hello', 1);
			await delay(50);
			return home.platform.sent.map(frame => frame.ws.getUserData().userId).sort();
		}, { timeout: 5000 }).toEqual(users);
		expect(home.platform.sent.map(frame => frame.ws)).toEqual(expect.arrayContaining(Object.values(expected)));
	}
	for (const user of users) {
		await other.registry.request(user, 'ping');
		expect(home.platform.requested.at(-1).ws).toBe(expected[user]);
	}
}, 30000);
