import { randomUUID } from 'node:crypto';
import { afterEach, expect, it } from 'vitest';
import { createGroup } from '../../../src/redis/groups.js';
import { createRedisClient } from '../../../src/redis/index.js';
import { createBackendClient, isClusterBackend, resetBackendKeys } from '../helpers/backend.js';
import { outageProxy } from '../helpers/outage-proxy.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { mockWs } from '../../helpers/mock-ws.js';

const cleanup = [];
afterEach(async () => { for (const stop of cleanup.splice(0).reverse()) await stop(); });

it.skipIf(isClusterBackend())('frees the seats of joins that timed out although Redis ran them', async () => {
	const keyPrefix = 'inttest-failed-join:' + randomUUID() + ':';
	const direct = createBackendClient({ keyPrefix });
	cleanup.push(async () => { await resetBackendKeys(direct); await direct.quit(); });
	const { host, port } = direct.redis.options;
	const proxy = await outageProxy({ host, port });
	cleanup.push(() => proxy.down());
	const client = createRedisClient({ url: 'redis://' + proxy.host + ':' + proxy.port, keyPrefix, autoShutdown: false, options: { commandTimeout: 400 } });
	cleanup.push(() => client.quit());
	const platform = mockPlatform(), options = { maxMembers: 5, memberTtl: 30 };
	const near = createGroup(client, 'room', options), far = createGroup(direct, 'room', options);
	cleanup.push(() => near.destroy(), () => far.destroy());

	expect(await near.join(mockWs(), platform)).toBe(true);
	proxy.pauseRepliesTo('"role":"viewer"');
	const waiting = Array.from({ length: 4 }, () => mockWs());
	for (const join of await Promise.allSettled(waiting.map(ws => near.join(ws, platform, 'viewer')))) {
		expect(join.reason).toMatchObject({ code: 'OPERATION_TIMEOUT' });
	}
	for (const ws of waiting) await near.leave(ws, platform);
	await expect.poll(() => far.count()).toBe(5);
	expect(await far.join(mockWs(), platform)).toBe(false);

	// The heartbeat runs every 5 seconds, long before memberTtl ends.
	proxy.resume();
	await expect.poll(() => far.count(), { timeout: 12000 }).toBe(1);
	expect(await far.join(mockWs(), platform)).toBe(true);
}, 30000);
