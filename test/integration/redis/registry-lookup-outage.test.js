import { randomUUID } from 'node:crypto';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { WS_SESSION_ID } from 'svelte-adapter-uws/testing';
import { createRedisClient } from '../../../src/redis/index.js';
import { createConnectionRegistry } from '../../../src/redis/registry.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { keySlot } from '../../../src/shared/cluster.js';
import { createBackendClient, isClusterBackend, resetBackendKeys } from '../helpers/backend.js';
import { clusterClient } from '../helpers/cluster-client.js';
import { outageProxy } from '../helpers/outage-proxy.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { mockWs } from '../../helpers/mock-ws.js';

const closers = [];
let prefix, far;
beforeEach(() => {
	for (const method of ['warn', 'error']) vi.spyOn(console, method).mockImplementation(() => {});
	prefix = 'inttest-lookup-outage:' + randomUUID() + ':';
	far = createBackendClient({ keyPrefix: prefix });
});
afterEach(async () => {
	for (const close of closers.splice(0).reverse()) await close();
	await resetBackendKeys(far);
	await far.quit();
	vi.restoreAllMocks();
});

/** A client whose connection to the server that holds `key` can be cut. */
async function cuttable(key) {
	if (!isClusterBackend()) {
		const { host, port } = far.redis.options;
		const proxy = await outageProxy({ host, port });
		closers.push(() => proxy.down());
		const client = createRedisClient({ url: 'redis://' + proxy.host + ':' + proxy.port, keyPrefix: prefix, autoShutdown: false });
		closers.push(() => client.quit());
		return { client, proxy };
	}
	const slot = keySlot(key), natMap = JSON.parse(process.env.INTEGRATION_REDIS_CLUSTER_NAT_MAP);
	const [, , [host, port]] = (await far.redis.cluster('SLOTS')).find(([first, last]) => first <= slot && slot <= last);
	const proxy = await outageProxy(natMap[host + ':' + port]);
	closers.push(() => proxy.down());
	const overrides = { natMap: { ...natMap, [host + ':' + port]: { host: proxy.host, port: proxy.port } }, maxRedirections: 3 };
	const opened = [];
	const open = (options) => { const redis = clusterClient({ ...overrides, ...options }); redis.on('error', () => {}); opened.push(redis); return redis; };
	const redis = open();
	closers.push(() => { for (const connection of opened) connection.disconnect(); });
	return { client: { redis, keyPrefix: prefix, key: k => prefix + k, duplicate: open, quit: async () => {} }, proxy };
}

function instance(client, options) {
	const registry = createConnectionRegistry(client, { identify: ws => ws.getUserData().userId, heartbeat: 60000, ...options });
	closers.push(() => registry.destroy());
	return { registry, platform: mockPlatform() };
}

it.each([false, true])('tells connected users from offline ones while their server is unreachable, breaker: %s', async (withBreaker) => {
	// Both rows live on the server that goes away.
	const { client, proxy } = await cuttable(prefix + 'conns:{room}away');
	const breaker = withBreaker ? createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 }) : undefined;
	closers.push(() => breaker?.destroy());
	const near = instance(client, { breaker }), remote = instance(far);
	await near.registry.hooks.open(mockWs({ userId: '{room}here', [WS_SESSION_ID]: 'here' }), { platform: near.platform });
	await remote.registry.hooks.open(mockWs({ userId: '{room}away', [WS_SESSION_ID]: 'away' }), { platform: remote.platform });
	await near.registry.request('{room}away', 'ping', 1);
	expect(remote.platform.requested).toHaveLength(1);
	await expect(near.registry.request('{room}nobody', 'ping')).rejects.toMatchObject({ code: 'REGISTRY_TARGET_OFFLINE' });

	await proxy.down();
	const error = await near.registry.request('{room}away', 'ping', 2).catch(err => err);
	expect(error).toMatchObject({ code: 'REGISTRY_LOOKUP_FAILED' });
	expect(error.cause).toBeInstanceOf(Error);
	if (withBreaker) {
		expect(breaker.state).toBe('broken');
		await expect(near.registry.request('{room}away', 'ping', 3)).rejects.toMatchObject({
			code: 'REGISTRY_LOOKUP_FAILED', cause: { code: 'CIRCUIT_BROKEN' }
		});
	}
	await near.registry.request('{room}here', 'ping', 4);
	await near.registry.send('{room}here', 'room', 'news', 5);
	expect(near.platform.requested).toMatchObject([{ data: 4 }]);
	expect(near.platform.sent).toMatchObject([{ event: 'news', data: 5 }]);
}, 60000);
