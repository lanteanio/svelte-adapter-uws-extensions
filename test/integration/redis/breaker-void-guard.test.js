// A custom breaker forwards to a shared one, but its guard() returns nothing.
// After an outage it takes the only probe and the operation ends without an
// answer from Redis. The other users of the shared breaker must recover.
import { afterAll, describe, expect, it } from 'vitest';
import { isClusterBackend } from '../helpers/backend.js';
import { hashFieldTtl } from '../helpers/capabilities.js';
import { outageProxy } from '../helpers/outage-proxy.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { mockWs } from '../../helpers/mock-ws.js';
import { createCircuitBreaker, withBreaker } from '../../../src/shared/breaker.js';
import { createRedisClient } from '../../../src/redis/index.js';
import { createGroup } from '../../../src/redis/groups.js';
import { createPresence } from '../../../src/redis/presence.js';
import { createPubSubBus } from '../../../src/redis/pubsub.js';

const cleanup = [];
afterAll(async () => { for (const stop of cleanup.splice(0).reverse()) await stop(); });

// Each prepares its module and returns the operation that takes the probe.
const operations = {
	async presence(client, breaker) {
		const presence = createPresence(client, { breaker, heartbeat: 60_000, ttlSeconds: 180 });
		cleanup.push(() => presence.destroy());
		const ws = mockWs({ id: 'ann' });
		ws.getBufferedAmount = () => { throw new Error('closed'); };
		if (!hashFieldTtl) {
			return () => expect(presence.join(ws, 'room', mockPlatform())).rejects.toThrow(/requires Redis 7.4\+ or Valkey 9.0\+/);
		}
		return () => expect(presence.join(ws, 'room', mockPlatform())).rejects.toMatchObject({ code: 'WS_CLOSED' });
	},
	async groups(client, breaker) {
		const group = createGroup(client, 'room', { breaker });
		cleanup.push(() => group.destroy());
		return async () => {
			const joined = group.join(mockWs({ id: 'ann' }), mockPlatform()).catch(() => {});
			group.destroy();
			await joined;
		};
	},
	async 'the pub/sub bus'(client, breaker) {
		const bus = createPubSubBus(client, { breaker });
		cleanup.push(() => bus.deactivate());
		return async () => {
			const active = bus.activate(mockPlatform()).catch(() => {});
			await bus.deactivate();
			await active;
		};
	}
};

describe.skipIf(isClusterBackend())('a custom guard that returns nothing', () => {
	// Exercise the real one-minute default in parallel on separate clients.
	it.concurrent.each(Object.keys(operations))('leaves the shared breaker its recovery after an outage: %s', { timeout: 80000 }, async name => {
		const target = new URL(process.env.INTEGRATION_REDIS_URL);
		const proxy = await outageProxy({ host: target.hostname, port: Number(target.port) });
		cleanup.push(() => proxy.down());
		const client = createRedisClient({ url: `redis://127.0.0.1:${proxy.port}`, keyPrefix: `inttest-void-guard:${name.length}:`, autoShutdown: false, options: { retryStrategy: () => 20, maxRetriesPerRequest: 0 } });
		cleanup.push(() => client.quit());
		const transitions = [];
		const shared = createCircuitBreaker({
			failureThreshold: 1, resetTimeout: 300,
			onStateChange: (_, to) => transitions.push(to)
		});
		cleanup.push(() => shared.destroy());
		const custom = {
			get state() { return shared.state; },
			get isHealthy() { return shared.isHealthy; },
			stateOf: key => shared.stateOf(key),
			guard(key) { shared.guard(key); },
			success: key => shared.success(key),
			failure: (error, key) => shared.failure(error, key),
			subscribe: handler => shared.subscribe(handler)
		};
		const operation = await operations[name](client, custom);
		const ping = () => withBreaker(shared, () => client.redis.ping());
		await ping();

		proxy.cut();
		await expect(ping()).rejects.toThrow();
		expect(shared.state).toBe('broken');
		proxy.restore();
		await expect.poll(() => client.redis.status, { interval: 5 }).toBe('ready');
		await expect.poll(() => shared.state, { interval: 5 }).toBe('probing');

		await operation();
		if (name === 'presence' && !hashFieldTtl) {
			// The version check fails before the socket check and gives a verdict.
			await expect.poll(() => ping().catch(() => {})).toBe('PONG');
			expect(transitions).toEqual(['broken', 'probing', 'broken', 'probing', 'healthy']);
			return;
		}
		// The operation took the probe and gave no verdict.
		expect(shared.state).toBe('probing');
		expect(() => shared.guard()).toThrow();
		await expect.poll(() => ping().catch(() => {}), { interval: 250, timeout: 70000 }).toBe('PONG');
		expect(shared.state).toBe('healthy');
		expect(transitions).toEqual(['broken', 'probing', 'healthy']);
	});
});
