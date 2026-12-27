import { randomUUID } from 'node:crypto';
import { describe, expect, it, onTestFinished, vi } from 'vitest';
import { createRedisClient } from '../../../src/redis/index.js';
import { createPresence } from '../../../src/redis/presence.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { mockWs } from '../../helpers/mock-ws.js';
import { createBackendClient, isClusterBackend, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl } from '../helpers/capabilities.js';
import { outageProxy } from '../helpers/outage-proxy.js';

const heartbeat = 300;
const poll = read => expect.poll(read, { timeout: 8000, interval: 20 });

describe.runIf(hashFieldTtl)('redis presence while Redis is away', () => {
	function setup() {
		const keyPrefix = 'outage:' + randomUUID() + ':';
		const direct = createBackendClient({ keyPrefix });
		onTestFinished(async () => { try { await resetBackendKeys(direct); } finally { await direct.quit(); } });
		function server(client = direct, options) {
			const tracker = createPresence(client, { binary: false, heartbeat, ttlSeconds: 60, topicThrottle: 0, select: ({ id }) => ({ id }), ...options });
			onTestFinished(() => tracker.destroy());
			const platform = mockPlatform();
			return {
				tracker, platform,
				join: async id => { const ws = mockWs({ id }); await tracker.join(ws, 'room', platform); return ws; },
				close: (ws, code = 1001) => tracker.hooks.close(ws, { platform, code }),
				ids: async () => (await tracker.list('room')).map(user => user.id).sort(),
				left: () => platform.published.filter(f => f.event === 'diff').flatMap(f => Object.keys(f.data.leaves))
			};
		}
		return { keyPrefix, server };
	}

	it('stores the latest durable fields on the first heartbeat back without replacing a newer edit', async () => {
		const { keyPrefix, server } = setup();
		const client = createBackendClient({ keyPrefix, options: isClusterBackend() ? { enableOfflineQueue: false } : undefined });
		onTestFinished(() => client.quit().catch(() => {}));
		await poll(() => client.redis.status).toBe('ready');
		vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
		onTestFinished(() => vi.useRealTimers());
		const a = server(client, { transient: ['typing'] }), b = server();
		const alice = await a.join('alice'), other = await b.join('alice');
		const change = fields => a.tracker.update(alice, 'room', fields, a.platform);
		await change({ color: 'green' });
		client.redis.disconnect();
		await poll(() => client.redis.status).toMatch(/end|close/);
		await Promise.all([
			change({ color: 'red', shade: 'gold', mood: 'away', typing: true }),
			change({ color: 'orange', tab: 1 })
		]);
		await b.tracker.update(other, 'room', { mood: 'here', shade: 'blue' }, b.platform);
		await poll(() => a.platform.published.some(frame => frame.data.updates?.alice?.shade === 'blue')).toBe(true);
		await change({ shade: 'purple' });
		expect(await b.tracker.list('room')).toEqual([{ id: 'alice', color: 'green', mood: 'here', shade: 'blue' }]);

		await client.redis.connect();
		await poll(() => client.redis.status).toBe('ready');
		await change({ tab: 2 });
		vi.advanceTimersByTime(heartbeat);
		const expected = { id: 'alice', color: 'orange', mood: 'here', shade: 'purple', tab: 2 };
		await poll(() => b.tracker.list('room')).toEqual([expected]);
		const viewer = server();
		await viewer.tracker.sync(mockWs({}), 'room', viewer.platform);
		expect(viewer.platform.sent.at(-1).data).toEqual({ alice: expected });
	});

	it.each([0, 200])('repeats a leave after the connection is back, with a grace of %s ms', async grace => {
		const { keyPrefix, server } = setup();
		// Fail during the outage on a Cluster too, as a single server's client does.
		const client = createBackendClient({ keyPrefix, options: isClusterBackend() ? { enableOfflineQueue: false } : undefined });
		onTestFinished(() => client.quit().catch(() => {}));
		await poll(() => client.redis.status).toBe('ready');
		const a = server(client, { grace }), b = server(undefined, { grace }), c = server(undefined, { grace });
		await b.join('bob');
		const [alice, carol, dave] = [await a.join('alice'), await a.join('carol'), await a.join('dave')];

		client.redis.disconnect();
		await poll(() => client.redis.status).toMatch(/end|close/);
		await a.close(alice, 1006);
		await a.close(carol, 1006);
		await a.close(dave, 1006);
		await c.join('carol');
		await new Promise(resolve => setTimeout(resolve, 2 * heartbeat));
		expect(await b.ids()).toEqual(['alice', 'bob', 'carol', 'dave']);
		expect(b.left()).toEqual([]);

		await client.redis.connect();
		await poll(() => client.redis.status).toBe('ready');
		const back = await a.join('dave');
		await poll(b.ids).toEqual(['bob', 'carol', 'dave']);
		await poll(b.left).toEqual(['alice']);
		await new Promise(resolve => setTimeout(resolve, 3 * heartbeat));
		expect(await b.ids()).toEqual(['bob', 'carol', 'dave']);
		expect(b.left()).toEqual(['alice']);
		expect(a.left()).toEqual(['alice']);
		await a.tracker.leave(back, a.platform);
		await poll(b.ids).toEqual(['bob', 'carol']);
	});

	// A proxied Cluster client would follow the addresses its nodes announce.
	it.skipIf(isClusterBackend())('repeats a leave that a silent connection swallowed', async () => {
		const { keyPrefix, server } = setup();
		const target = createBackendClient();
		onTestFinished(() => target.quit());
		const proxy = await outageProxy(target.redis.options);
		onTestFinished(() => proxy.down());
		const client = createRedisClient({ url: 'redis://127.0.0.1:' + proxy.port, keyPrefix, autoShutdown: false, options: { commandTimeout: 500 } });
		onTestFinished(() => client.quit().catch(() => {}));
		const a = server(client), b = server();
		await b.join('bob');
		const ws = await a.join('alice');
		await a.join('carol');

		proxy.swallow();
		await a.close(ws);
		expect(await b.ids()).toEqual(['alice', 'bob', 'carol']);
		proxy.restore();
		await poll(b.ids).toEqual(['bob', 'carol']);
		await poll(b.left).toEqual(['alice']);
		await new Promise(resolve => setTimeout(resolve, 3 * heartbeat));
		expect(b.left()).toEqual(['alice']);
		expect(await b.ids()).toEqual(['bob', 'carol']);
	});
});
