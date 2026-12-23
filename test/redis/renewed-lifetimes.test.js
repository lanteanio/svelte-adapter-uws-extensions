import { afterEach, describe, expect, it } from 'vitest';
import { WS_SESSION_ID } from 'svelte-adapter-uws/testing';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';
import { renewedLifetime } from '../../src/shared/options.js';
import { createPresence } from '../../src/redis/presence.js';
import { createConnectionRegistry } from '../../src/redis/registry.js';
import { createTopicBroadcast } from '../../src/redis/topic-broadcast.js';
import { createPublishRateAggregator } from '../../src/redis/publish-rate.js';
import { createClusterClock } from '../../src/redis/clock.js';

const cleanup = [];

afterEach(async () => {
	for (const stop of cleanup.splice(0)) await stop();
	resetRuntimeEnv();
});

/** Record the delay of every interval a factory starts. No interval runs. */
function recordIntervals() {
	const delays = [];
	setRuntimeEnv({
		timers: {
			setInterval: (_callback, ms) => { delays.push(ms); return { unref() {}, ref() {} }; },
			clearInterval: () => {}
		}
	});
	return delays;
}

/**
 * Start each store with `options` and read back what it really uses: the
 * delays of its intervals and the lifetime Redis got, in milliseconds.
 */
const stores = {
	async presence(options) {
		const delays = recordIntervals();
		const client = mockRedisClient('lifetime:');
		const tracker = createPresence(client, { key: 'id', consistencyAuditIntervalMs: 0, ...options });
		cleanup.push(() => tracker.destroy());
		await tracker.join(mockWs({ id: 'alice' }), 'room', mockPlatform());
		const [lifetime] = await client.redis.hpttl(client.key('presence:topic:{room}'), 'FIELDS', 1, 'alice');
		return { delays, lifetime };
	},
	async registry(options) {
		const delays = recordIntervals();
		const client = mockRedisClient('lifetime:');
		const registry = createConnectionRegistry(client, { identify: (ws) => ws.getUserData().id, ...options });
		cleanup.push(() => registry.destroy());
		await registry.hooks.open(mockWs({ id: 'alice', [WS_SESSION_ID]: 'tab' }), { platform: mockPlatform() });
		return { delays, lifetime: await client.redis.pttl(client.key('conns:alice')) };
	},
	async topicBroadcast(options) {
		const delays = recordIntervals();
		const client = mockRedisClient('lifetime:');
		const broadcast = createTopicBroadcast(client, options);
		cleanup.push(() => broadcast.destroy());
		broadcast.onRequest(async () => []);
		await broadcast.ready();
		return { delays, lifetime: await client.redis.pttl(client.key('{topic-broadcast}:instances')) };
	}
};

describe('the lifetime and the heartbeat a store runs with', () => {
	it.each([
		// Whatever keeps people listed stays as it is.
		['presence', {}, 30_000, 90_000],
		['presence', { ttlSeconds: null, heartbeat: undefined }, 30_000, 90_000],
		['presence', { ttlSeconds: 60 }, 30_000, 60_000],
		['presence', { ttlSeconds: 31 }, 30_000, 31_000],
		['presence', { ttlSeconds: 600 }, 30_000, 600_000],
		['presence', { heartbeat: 60_000 }, 60_000, 90_000],
		['presence', { heartbeat: 1000 }, 1000, 90_000],
		['presence', { heartbeat: 19_000, ttlSeconds: 20 }, 19_000, 20_000],
		// The value that is missing comes from the one that is given.
		['presence', { ttlSeconds: 30 }, 10_000, 30_000],
		['presence', { ttlSeconds: 20 }, 6666, 20_000],
		['presence', { ttlSeconds: 1 }, 333, 1000],
		['presence', { heartbeat: 90_000 }, 90_000, 270_000],
		['presence', { heartbeat: 120_000 }, 120_000, 360_000],
		['presence', { heartbeat: 100_100 }, 100_100, 301_000],
		['registry', {}, 30_000, 90_000],
		['registry', { ttlSeconds: 60 }, 30_000, 60_000],
		['registry', { heartbeat: 60_000 }, 60_000, 90_000],
		['registry', { heartbeat: 1000, ttlSeconds: 2 }, 1000, 2000],
		['registry', { ttlSeconds: 20 }, 6666, 20_000],
		['registry', { heartbeat: 120_000 }, 120_000, 360_000],
		['topicBroadcast', {}, 10_000, 30_000],
		['topicBroadcast', { heartbeat: 60_000 }, 60_000, 180_000],
		['topicBroadcast', { heartbeat: 500 }, 500, 1500],
		['topicBroadcast', { presenceTtlMs: 15_000 }, 10_000, 15_000],
		['topicBroadcast', { heartbeat: 1000, presenceTtlMs: 1500 }, 1000, 1500],
		['topicBroadcast', { presenceTtlMs: 10_000 }, 3333, 10_000],
		['topicBroadcast', { presenceTtlMs: 4000 }, 1333, 4000]
	])('%s %o', async (store, options, heartbeat, expectedLifetime) => {
		const { delays, lifetime } = await stores[store](options);
		expect(delays).toContain(heartbeat);
		// Some of it may have passed since the write.
		expect(lifetime).toBeGreaterThan(expectedLifetime - 500);
		expect(lifetime).toBeLessThanOrEqual(expectedLifetime);
	});

	it.each([
		[{}, 5000, 12_000],
		[{ staleAfter: 6000 }, 5000, 6000],
		[{ publishInterval: 10_000 }, 10_000, 12_000],
		[{ publishInterval: 1000, staleAfter: 3000 }, 1000, 3000],
		[{ staleAfter: 5000 }, 1666, 5000],
		[{ staleAfter: 50 }, 16, 50],
		[{ publishInterval: 12_000 }, 12_000, 36_000]
	])('publish rate %o', async (options, publishInterval, staleAfter) => {
		let received = 1000;
		const delays = [];
		setRuntimeEnv({
			clock: { monotonic: () => received },
			timers: { setInterval: (_callback, ms) => { delays.push(ms); return { unref() {} }; }, clearInterval: () => {} }
		});
		const client = mockRedisClient('lifetime:');
		const platform = mockPlatform();
		platform.pressure = { topPublishers: [] };
		const aggregator = createPublishRateAggregator(client, options);
		cleanup.push(() => aggregator.deactivate());
		await aggregator.activate(platform);
		await client.redis.publish('uws:pressure:rates', JSON.stringify({
			instanceId: 'peer', ts: Date.now(), slice: [{ topic: 'chat', messagesPerSec: 7, bytesPerSec: 70 }]
		}));
		await expect.poll(() => aggregator.rateOf('chat')).toBe(7);
		expect(delays).toContain(publishInterval);
		received += staleAfter;
		expect(aggregator.rateOf('chat')).toBe(7);
		received += 1;
		expect(aggregator.rateOf('chat')).toBe(0);
	});
});

describe('two given values that contradict each other', () => {
	const leader = { isLeader: () => false };
	it.each([
		['presence', (client) => createPresence(client, { heartbeat: 30_000, ttlSeconds: 20 }), ['heartbeat (30000 ms)', 'ttlSeconds (20 s)']],
		['presence, equal', (client) => createPresence(client, { heartbeat: 20_000, ttlSeconds: 20 }), ['heartbeat (20000 ms)', 'ttlSeconds (20 s)']],
		['registry', (client) => createConnectionRegistry(client, { identify: () => null, heartbeat: 30_000, ttlSeconds: 20 }), ['heartbeat (30000 ms)', 'ttlSeconds (20 s)']],
		['topic broadcast', (client) => createTopicBroadcast(client, { heartbeat: 10_000, presenceTtlMs: 4000 }), ['heartbeat (10000 ms)', 'presenceTtlMs (4000 ms)']],
		['publish rate', (client) => createPublishRateAggregator(client, { publishInterval: 5000, staleAfter: 5000 }), ['publishInterval (5000 ms)', 'staleAfter (5000 ms)']],
		['clock', (client) => createClusterClock(client, { immediate: false, leader, intervalMs: 2000, leaderTtlMs: 400 }), ['leaderTtlMs (400 ms)', 'intervalMs (2000 ms)']],
		['clock with the default interval', (client) => createClusterClock(client, { immediate: false, leader, leaderTtlMs: 30_000 }), ['leaderTtlMs (30000 ms)', 'intervalMs (30000 ms)']]
	])('%s refuses them and names both', (_label, create, values) => {
		let message = '';
		try { create(mockRedisClient('lifetime:')); } catch (err) { message = err.message; }
		for (const value of values) expect(message).toContain(value);
	});

	it('refuses a lifetime of 1 ms, which no timer can renew in time', () => {
		const client = mockRedisClient('lifetime:');
		expect(() => createTopicBroadcast(client, { presenceTtlMs: 1 })).toThrow('presenceTtlMs (1 ms)');
		expect(() => createPublishRateAggregator(client, { staleAfter: 1 })).toThrow('staleAfter (1 ms)');
	});

	it('a value that is wrong on its own keeps its own message', () => {
		const client = mockRedisClient('lifetime:');
		expect(() => createPresence(client, { heartbeat: 0, ttlSeconds: 20 })).toThrow('0 cannot turn it off');
		expect(() => createPresence(client, { heartbeat: 30_000, ttlSeconds: 0 })).toThrow('ttlSeconds must be a positive number');
		expect(() => createConnectionRegistry(client, { identify: () => null, heartbeat: 30_000, ttlSeconds: 0 })).toThrow('ttlSeconds must be a positive number');
		expect(() => createPublishRateAggregator(client, { publishInterval: 5000, staleAfter: 0 })).toThrow('staleAfter must be a positive number');
	});

	it('the clock takes a longer leaderTtlMs, and any without a leader', async () => {
		const client = mockRedisClient('lifetime:');
		for (const options of [
			{ leader, intervalMs: 2000, leaderTtlMs: 2001 },
			{ leader, intervalMs: 60_000 },
			{ intervalMs: 2000, leaderTtlMs: 400 }
		]) {
			await createClusterClock(client, { immediate: false, ...options }).stop();
		}
	});
});

it('a derived value never leaves the pair contradicting itself', () => {
	for (const scale of [1, 1000]) {
		for (const value of [2, 3, 4, 10, 999, 1000, 1001, 29_999, 30_000, 30_001, 90_000, 0x7fffffff]) {
			const fromLifetime = renewedLifetime('x', { name: 'l', given: value, fallback: 90, scale }, { name: 'r', given: null, fallback: 30_000 });
			expect(fromLifetime[0]).toBe(value);
			expect(fromLifetime[1]).toBeLessThan(value * scale);
			expect(fromLifetime[1]).toBeGreaterThanOrEqual(1);
			const fromRenewal = renewedLifetime('x', { name: 'l', given: undefined, fallback: 90, scale }, { name: 'r', given: value, fallback: 30_000 });
			expect(fromRenewal[1]).toBe(value);
			expect(fromRenewal[0] * scale).toBeGreaterThan(value);
			expect(Number.isInteger(fromRenewal[0])).toBe(true);
		}
	}
});
