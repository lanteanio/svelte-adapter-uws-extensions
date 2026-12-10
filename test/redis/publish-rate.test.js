import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { createPublishRateAggregator } from '../../src/redis/publish-rate.js';
import { createMetrics } from '../../src/prometheus/index.js';
import { EXTENSIONS_ERROR_IDS } from '../../src/error-registry.js';
import { captureRegistered } from '../helpers/diagnostic-line.js';

describe('redis publish-rate aggregator', () => {
	let client;
	let platform;

	beforeEach(() => {
		client = mockRedisClient('app:');
		platform = mockPlatform();
		platform._setPressure({
			active: false,
			subscriberRatio: 0,
			publishRate: 0,
			memoryMB: 0,
			reason: 'NONE',
			topPublishers: [
				{ topic: 'chat:room1', messagesPerSec: 100, bytesPerSec: 1000 },
				{ topic: 'audit:org1', messagesPerSec: 50, bytesPerSec: 500 }
			]
		});
	});

	describe('construction', () => {
		it('requires a redis client', () => {
			expect(() => createPublishRateAggregator(null)).toThrow(/client/);
			expect(() => createPublishRateAggregator({})).toThrow(/client/);
		});

		it('rejects invalid options', () => {
			expect(() => createPublishRateAggregator(client, { publishInterval: 0 })).toThrow();
			expect(() => createPublishRateAggregator(client, { staleAfter: -1 })).toThrow();
			expect(() => createPublishRateAggregator(client, { topN: 0 })).toThrow();
			expect(() => createPublishRateAggregator(client, { topN: 1.5 })).toThrow();
		});

		it('exposes a stable instanceId per aggregator', () => {
			const a = createPublishRateAggregator(client);
			const b = createPublishRateAggregator(client);
			expect(typeof a.instanceId).toBe('string');
			expect(a.instanceId).not.toBe(b.instanceId);
			a.deactivate();
			b.deactivate();
		});
	});

	describe('local slice', () => {
		it('topPublishers reads platform.pressure.topPublishers fresh on each call', async () => {
			const agg = createPublishRateAggregator(client);
			await agg.activate(platform);

			const snap1 = agg.topPublishers;
			expect(snap1).toHaveLength(2);
			expect(snap1[0]).toMatchObject({
				topic: 'chat:room1',
				messagesPerSec: 100,
				bytesPerSec: 1000,
				contributingInstances: 1
			});

			// Update the platform's slice; next read should reflect it.
			platform._setPressure({
				...platform.pressure,
				topPublishers: [{ topic: 'new:topic', messagesPerSec: 999, bytesPerSec: 9999 }]
			});
			expect(agg.topPublishers[0]).toMatchObject({ topic: 'new:topic', messagesPerSec: 999 });

			await agg.deactivate();
		});

		it('returns an empty array when platform has no pressure data', async () => {
			const bare = mockPlatform();
			// Clear topPublishers
			bare._setPressure({ ...bare.pressure, topPublishers: undefined });
			const agg = createPublishRateAggregator(client);
			await agg.activate(bare);
			expect(agg.topPublishers).toEqual([]);
			await agg.deactivate();
		});

		it('caps the local slice at topN', async () => {
			const big = Array.from({ length: 30 }, (_, i) => ({
				topic: 't' + i, messagesPerSec: 30 - i, bytesPerSec: (30 - i) * 10
			}));
			platform._setPressure({ ...platform.pressure, topPublishers: big });
			const agg = createPublishRateAggregator(client, { topN: 5 });
			await agg.activate(platform);
			expect(agg.topPublishers).toHaveLength(5);
			expect(agg.topPublishers[0].topic).toBe('t0');
			await agg.deactivate();
		});
	});

	describe('cross-instance merging', () => {
		it('merges remote slices with the local slice and sums by topic', async () => {
			const agg = createPublishRateAggregator(client);
			await agg.activate(platform);

			// Inject a remote slice envelope on the channel.
			const remoteEnvelope = JSON.stringify({
				instanceId: 'other-inst',
				ts: Date.now(),
				slice: [
					{ topic: 'chat:room1', messagesPerSec: 200, bytesPerSec: 2000 },
					{ topic: 'org:42:items', messagesPerSec: 75, bytesPerSec: 750 }
				]
			});
			client.redis.publish('uws:pressure:rates', remoteEnvelope);
			await new Promise((r) => setImmediate(r));

			const merged = agg.topPublishers;
			const chat = merged.find((t) => t.topic === 'chat:room1');
			expect(chat).toMatchObject({
				topic: 'chat:room1',
				messagesPerSec: 300, // 100 local + 200 remote
				bytesPerSec: 3000,
				contributingInstances: 2
			});
			const audit = merged.find((t) => t.topic === 'audit:org1');
			expect(audit.contributingInstances).toBe(1);
			const org = merged.find((t) => t.topic === 'org:42:items');
			expect(org).toMatchObject({ messagesPerSec: 75, contributingInstances: 1 });

			await agg.deactivate();
		});

		it('drops echo (envelope from this instance)', async () => {
			const agg = createPublishRateAggregator(client);
			await agg.activate(platform);

			// Local slice contributes once; an echoed envelope must NOT
			// double-count the same topic.
			const ourEcho = JSON.stringify({
				instanceId: agg.instanceId,
				ts: Date.now(),
				slice: [{ topic: 'chat:room1', messagesPerSec: 9999, bytesPerSec: 99999 }]
			});
			client.redis.publish('uws:pressure:rates', ourEcho);
			await new Promise((r) => setImmediate(r));

			const chat = agg.topPublishers.find((t) => t.topic === 'chat:room1');
			expect(chat.messagesPerSec).toBe(100); // local only, echo suppressed
			expect(chat.contributingInstances).toBe(1);
			await agg.deactivate();
		});

		it('drops malformed envelopes silently', async () => {
			const metrics = createMetrics();
			const agg = createPublishRateAggregator(client, { metrics });
			await agg.activate(platform);

			client.redis.publish('uws:pressure:rates', 'not json');
			client.redis.publish('uws:pressure:rates', JSON.stringify({ instanceId: null }));
			client.redis.publish('uws:pressure:rates', JSON.stringify({ instanceId: 'x', slice: 'not array' }));
			await new Promise((r) => setImmediate(r));

			const out = await metrics.serialize();
			expect(out).toMatch(/cluster_publish_rate_parse_errors_total\s+\d/);
			await agg.deactivate();
		});
	});

	describe('staleAfter pruning', () => {
		it.each([-5000, 5000])('ages a replica with a %i ms wall clock offset from its last receipt', async clockOffset => {
			let received = 100;
			setRuntimeEnv({ clock: { monotonic: () => received } });
			const agg = createPublishRateAggregator(client, { staleAfter: 50 });
			try {
				await agg.activate(platform);
				const refresh = () => client.redis.publish('uws:pressure:rates', JSON.stringify({
					instanceId: 'replica',
					ts: Date.now() + clockOffset,
					slice: [{ topic: 'sim', messagesPerSec: 50, bytesPerSec: 500 }],
					subs: [{ topic: 'sim', count: 2 }]
				}));
				await refresh();
				received += 45;
				expect(agg.subscribersOf('sim')).toBe(2);
				await refresh();
				received += 50;
				expect(agg.topPublishers.some(row => row.topic === 'sim')).toBe(true);
				expect(agg.subscribersOf('sim')).toBe(2);
				received++;
				expect(agg.topPublishers.some(row => row.topic === 'sim')).toBe(false);
				expect(agg.subscribersOf('sim')).toBe(0);
			} finally {
				await agg.deactivate();
				resetRuntimeEnv();
			}
		});
	});

	describe('rateOf', () => {
		it('returns the cluster-wide rate for a topic, summed across instances', async () => {
			const agg = createPublishRateAggregator(client);
			await agg.activate(platform);

			const remote = JSON.stringify({
				instanceId: 'other',
				ts: Date.now(),
				slice: [{ topic: 'chat:room1', messagesPerSec: 200, bytesPerSec: 2000 }]
			});
			client.redis.publish('uws:pressure:rates', remote);
			await new Promise((r) => setImmediate(r));

			expect(agg.rateOf('chat:room1')).toBe(300);
			await agg.deactivate();
		});

		it('returns 0 for a topic not in the merged top-N', async () => {
			const agg = createPublishRateAggregator(client);
			await agg.activate(platform);
			expect(agg.rateOf('unknown')).toBe(0);
			await agg.deactivate();
		});
	});

	describe('broadcast', () => {
		it('publishes the local slice on the configured channel', async () => {
			const agg = createPublishRateAggregator(client, { channel: 'custom:channel' });
			await agg.activate(platform);

			let received;
			const probeAgg = createPublishRateAggregator(client, { channel: 'custom:channel' });
			await probeAgg.activate(mockPlatform());

			// Use a probe subscriber on the same channel by hooking into mock-redis.
			const handlers = client._pubsubHandlers;
			const probeDup = handlers[handlers.length - 1];
			const origMsg = probeDup.listeners.get('message');
			probeDup.listeners.set('message', (ch, raw) => {
				if (origMsg) origMsg(ch, raw);
				try { received = JSON.parse(raw); } catch { /* noop */ }
			});

			await agg._broadcastNow();
			await new Promise((r) => setImmediate(r));

			expect(received).toBeDefined();
			expect(received.instanceId).toBe(agg.instanceId);
			expect(Array.isArray(received.slice)).toBe(true);
			expect(received.slice).toHaveLength(2);

			await agg.deactivate();
			await probeAgg.deactivate();
		});

		it('counts cluster_publish_rate_broadcasts_total', async () => {
			const metrics = createMetrics();
			const agg = createPublishRateAggregator(client, { metrics });
			await agg.activate(platform);
			await agg._broadcastNow();
			await agg._broadcastNow();
			const out = await metrics.serialize();
			expect(out).toMatch(/cluster_publish_rate_broadcasts_total\s+2/);
			await agg.deactivate();
		});

		it('counts cluster_publish_rate_received_total when a sibling slice arrives', async () => {
			const metrics = createMetrics();
			const agg = createPublishRateAggregator(client, { metrics });
			await agg.activate(platform);

			client.redis.publish('uws:pressure:rates', JSON.stringify({
				instanceId: 'sibling',
				ts: Date.now(),
				slice: [{ topic: 't', messagesPerSec: 1, bytesPerSec: 1 }]
			}));
			await new Promise((r) => setImmediate(r));

			const out = await metrics.serialize();
			expect(out).toMatch(/cluster_publish_rate_received_total\s+1/);
			await agg.deactivate();
		});
	});

	describe('lifecycle', () => {
		it('activate is idempotent', async () => {
			const agg = createPublishRateAggregator(client);
			await agg.activate(platform);
			await expect(agg.activate(platform)).resolves.toBeUndefined();
			await agg.deactivate();
		});

		it('deactivate clears remote slices', async () => {
			const agg = createPublishRateAggregator(client);
			await agg.activate(platform);

			client.redis.publish('uws:pressure:rates', JSON.stringify({
				instanceId: 'sib',
				ts: Date.now(),
				slice: [{ topic: 't', messagesPerSec: 50, bytesPerSec: 500 }]
			}));
			await new Promise((r) => setImmediate(r));
			expect(agg.topPublishers.find((t) => t.topic === 't')).toBeDefined();

			await agg.deactivate();
			// After deactivate, both remote and local slices are unavailable
			// (subscriber gone, platform null). Re-activating with platform
			// recovers local; remote starts empty.
			await agg.activate(platform);
			expect(agg.topPublishers.find((t) => t.topic === 't')).toBeUndefined();
			await agg.deactivate();
		});

		it('deactivate is idempotent', async () => {
			const agg = createPublishRateAggregator(client);
			await agg.activate(platform);
			await agg.deactivate();
			await expect(agg.deactivate()).resolves.toBeUndefined();
		});

		// Subscriber connections whose SUBSCRIBE settles as `gate` decides, and
		// the broadcasts that reach the aggregation channel.
		function gatedClient(gate) {
			const subscribers = [];
			const duplicate = client.duplicate.bind(client);
			client.duplicate = (overrides) => {
				const sub = duplicate(overrides);
				const subscribe = sub.subscribe.bind(sub);
				sub.subscribe = (...channels) => gate(() => subscribe(...channels));
				subscribers.push(sub);
				return sub;
			};
			const broadcasts = [];
			const publish = client.redis.publish.bind(client.redis);
			client.redis.publish = (ch, message) => {
				if (ch === 'uws:pressure:rates') broadcasts.push(JSON.parse(message));
				return publish(ch, message);
			};
			return { subscribers, broadcasts };
		}

		it('activates again after a refused SUBSCRIBE', async () => {
			let refuse = true;
			const { subscribers, broadcasts } = gatedClient((go) => (refuse ? Promise.reject(new Error('NOPERM')) : go()));
			const agg = createPublishRateAggregator(client, { publishInterval: 10 });
			try {
				await expect(agg.activate(platform)).rejects.toThrow('NOPERM');
				refuse = false;
				await agg.activate(platform);
				expect(subscribers).toHaveLength(2);
				await new Promise((r) => setTimeout(r, 40));
				expect(broadcasts.length).toBeGreaterThan(0);

				client.redis.publish('uws:pressure:rates', JSON.stringify({
					instanceId: 'sib',
					ts: Date.now(),
					slice: [{ topic: 't', messagesPerSec: 50, bytesPerSec: 500 }]
				}));
				expect(agg.topPublishers.find((t) => t.topic === 't')).toBeDefined();
			} finally {
				await agg.deactivate();
			}
		});

		it('shares one activation between overlapping calls', async () => {
			const { subscribers } = gatedClient(() => Promise.reject(new Error('NOPERM')));
			const agg = createPublishRateAggregator(client);
			const first = agg.activate(platform);
			const second = agg.activate(platform);
			await expect(first).rejects.toThrow('NOPERM');
			await expect(second).rejects.toThrow('NOPERM');
			expect(subscribers).toHaveLength(1);
			await agg.deactivate();
		});

		it('starts no broadcast timer when deactivated during activation', async () => {
			vi.useFakeTimers();
			try {
				let release;
				gatedClient((go) => new Promise((resolve) => { release = () => resolve(go()); }));
				const agg = createPublishRateAggregator(client, { publishInterval: 10 });
				const activating = agg.activate(platform);
				await agg.deactivate();
				release();
				await expect(activating).rejects.toMatchObject({ code: 'BUS_DEACTIVATED' });
				expect(vi.getTimerCount()).toBe(0);
			} finally {
				vi.useRealTimers();
			}
		});

		// 'pending' when `promise` has not settled within `ms`.
		const within = (promise, ms = 200) => Promise.race([
			promise.then(() => 'resolved', (err) => err),
			new Promise((r) => setTimeout(() => r('pending'), ms))
		]);

		it('rejects an activation that deactivate() overtakes, even when SUBSCRIBE is never answered', async () => {
			gatedClient(() => new Promise(() => {}));
			const agg = createPublishRateAggregator(client);
			const activating = agg.activate(platform);
			await agg.deactivate();
			const outcome = await within(activating);
			expect(outcome).toBeInstanceOf(Error);
			expect(outcome.code).toBe('BUS_DEACTIVATED');
		});

		it('deactivates without waiting for Redis to answer QUIT', async () => {
			const { subscribers } = gatedClient((go) => go());
			const agg = createPublishRateAggregator(client);
			await agg.activate(platform);
			subscribers[0].quit = () => new Promise(() => {});
			expect(await within(agg.deactivate())).toBe('resolved');
		});

		it('keeps the platform of an activate() that follows deactivate() at once', async () => {
			const agg = createPublishRateAggregator(client);
			await agg.activate(mockPlatform());
			const deactivating = agg.deactivate();
			const activating = agg.activate(platform);
			await deactivating;
			await activating;
			try {
				expect(agg.topPublishers.map((t) => t.topic)).toContain('chat:room1');
			} finally {
				await agg.deactivate();
			}
		});
	});

	describe('subjects (cluster subscriber counts)', () => {
		it('rejects a non-function subjects option', () => {
			expect(() => createPublishRateAggregator(client, { subjects: 'nope' })).toThrow(/subjects/);
			expect(() => createPublishRateAggregator(client, { subjects: 123 })).toThrow(/subjects/);
		});

		it('omits the subs field when no subjects callback is wired', async () => {
			const agg = createPublishRateAggregator(client);
			await agg.activate(platform);

			let received;
			const handlers = client._pubsubHandlers;
			const probeDup = handlers[handlers.length - 1];
			const orig = probeDup.listeners.get('message');
			probeDup.listeners.set('message', (ch, raw) => {
				if (orig) orig(ch, raw);
				try { received = JSON.parse(raw); } catch { /* noop */ }
			});
			await agg._broadcastNow();
			await new Promise((r) => setImmediate(r));

			expect(received).toBeDefined();
			expect(received.subs).toBeUndefined();
			await agg.deactivate();
		});

		it('broadcasts subs when the subjects callback returns a list', async () => {
			const agg = createPublishRateAggregator(client, {
				subjects: () => [
					{ topic: 'chat:room1', count: 5 },
					{ topic: 'audit:org1', count: 2 }
				]
			});
			await agg.activate(platform);

			let received;
			const handlers = client._pubsubHandlers;
			const probeDup = handlers[handlers.length - 1];
			const orig = probeDup.listeners.get('message');
			probeDup.listeners.set('message', (ch, raw) => {
				if (orig) orig(ch, raw);
				try { received = JSON.parse(raw); } catch { /* noop */ }
			});
			await agg._broadcastNow();
			await new Promise((r) => setImmediate(r));

			expect(received).toBeDefined();
			expect(Array.isArray(received.subs)).toBe(true);
			expect(received.subs).toHaveLength(2);
			const byTopic = Object.fromEntries(received.subs.map((s) => [s.topic, s.count]));
			expect(byTopic).toEqual({ 'chat:room1': 5, 'audit:org1': 2 });
			await agg.deactivate();
		});

		it('caps the local subs at topN sorted descending by count', async () => {
			const big = Array.from({ length: 30 }, (_, i) => ({ topic: 't' + i, count: 30 - i }));
			big.push({ topic: 't29', count: 2 });
			const agg = createPublishRateAggregator(client, {
				topN: 5,
				subjects: () => big
			});
			await agg.activate(platform);

			let received;
			const handlers = client._pubsubHandlers;
			const probeDup = handlers[handlers.length - 1];
			const orig = probeDup.listeners.get('message');
			probeDup.listeners.set('message', (ch, raw) => {
				if (orig) orig(ch, raw);
				try { received = JSON.parse(raw); } catch { /* noop */ }
			});
			await agg._broadcastNow();
			await new Promise((r) => setImmediate(r));

			expect(received.subs).toHaveLength(5);
			expect(received.subs[0]).toEqual({ topic: 't0', count: 30 });
			expect(received.subs[4]).toEqual({ topic: 't4', count: 26 });
			expect(agg.subscribersOf('t29')).toBe(3);
			await agg.deactivate();
		});

		it('dedupes duplicate topics in the local subs slice', async () => {
			const agg = createPublishRateAggregator(client, {
				subjects: () => [
					{ topic: 'chat:room1', count: 3 },
					{ topic: 'chat:room1', count: 2 }
				]
			});
			await agg.activate(platform);

			let received;
			const handlers = client._pubsubHandlers;
			const probeDup = handlers[handlers.length - 1];
			const orig = probeDup.listeners.get('message');
			probeDup.listeners.set('message', (ch, raw) => {
				if (orig) orig(ch, raw);
				try { received = JSON.parse(raw); } catch { /* noop */ }
			});
			await agg._broadcastNow();
			await new Promise((r) => setImmediate(r));

			expect(received.subs).toHaveLength(1);
			expect(received.subs[0]).toEqual({ topic: 'chat:room1', count: 5 });
			await agg.deactivate();
		});

		it('catches a throwing subjects callback and broadcasts an empty subs slice', async () => {
			const agg = createPublishRateAggregator(client, {
				subjects: () => { throw new Error('boom'); }
			});
			await agg.activate(platform);

			let received;
			const handlers = client._pubsubHandlers;
			const probeDup = handlers[handlers.length - 1];
			const orig = probeDup.listeners.get('message');
			probeDup.listeners.set('message', (ch, raw) => {
				if (orig) orig(ch, raw);
				try { received = JSON.parse(raw); } catch { /* noop */ }
			});
			await agg._broadcastNow();
			await new Promise((r) => setImmediate(r));

			expect(received).toBeDefined();
			expect(received.subs).toEqual([]);
			await agg.deactivate();
		});
	});

	describe('subscribersOf', () => {
		it('returns 0 for an unknown topic', async () => {
			const agg = createPublishRateAggregator(client);
			await agg.activate(platform);
			expect(agg.subscribersOf('nope')).toBe(0);
			await agg.deactivate();
		});

		it('sums the local count and remote contributions', async () => {
			const agg = createPublishRateAggregator(client, {
				subjects: () => [{ topic: 'chat:room1', count: 5 }]
			});
			await agg.activate(platform);

			client.redis.publish('uws:pressure:rates', JSON.stringify({
				instanceId: 'instB',
				ts: Date.now(),
				slice: [],
				subs: [{ topic: 'chat:room1', count: 7 }]
			}));
			client.redis.publish('uws:pressure:rates', JSON.stringify({
				instanceId: 'instC',
				ts: Date.now(),
				slice: [],
				subs: [{ topic: 'chat:room1', count: 3 }]
			}));
			await new Promise((r) => setImmediate(r));

			expect(agg.subscribersOf('chat:room1')).toBe(15); // 5 + 7 + 3
			await agg.deactivate();
		});

		it('returns the live local count even when no remotes have reported the topic', async () => {
			const agg = createPublishRateAggregator(client, {
				subjects: () => [{ topic: 'solo', count: 4 }]
			});
			await agg.activate(platform);
			expect(agg.subscribersOf('solo')).toBe(4);
			await agg.deactivate();
		});

		it('returns the remote sum even when subjects is not wired', async () => {
			const agg = createPublishRateAggregator(client);
			await agg.activate(platform);

			client.redis.publish('uws:pressure:rates', JSON.stringify({
				instanceId: 'instB',
				ts: Date.now(),
				slice: [],
				subs: [{ topic: 'remote-only', count: 9 }]
			}));
			await new Promise((r) => setImmediate(r));

			expect(agg.subscribersOf('remote-only')).toBe(9);
			await agg.deactivate();
		});


		it('reads the local slice fresh on every call (no stale cache)', async () => {
			let count = 1;
			const agg = createPublishRateAggregator(client, {
				subjects: () => [{ topic: 'live', count }]
			});
			await agg.activate(platform);

			expect(agg.subscribersOf('live')).toBe(1);
			count = 7;
			expect(agg.subscribersOf('live')).toBe(7);
			await agg.deactivate();
		});
	});

	describe('subs envelope compatibility', () => {
		it('parses an envelope without a subs field cleanly (back-compat)', async () => {
			const agg = createPublishRateAggregator(client);
			await agg.activate(platform);

			client.redis.publish('uws:pressure:rates', JSON.stringify({
				instanceId: 'old-style',
				ts: Date.now(),
				slice: [{ topic: 't', messagesPerSec: 10, bytesPerSec: 100 }]
				// no subs field
			}));
			await new Promise((r) => setImmediate(r));

			// slice merged; subs absent doesn't poison anything.
			expect(agg.rateOf('t')).toBe(10);
			expect(agg.subscribersOf('t')).toBe(0);
			await agg.deactivate();
		});

		it('ignores subs field when not subscribing to it (forward-compat)', async () => {
			// Aggregator with no subjects - still receives subs from siblings,
			// caches them, and exposes via subscribersOf.
			const agg = createPublishRateAggregator(client);
			await agg.activate(platform);

			client.redis.publish('uws:pressure:rates', JSON.stringify({
				instanceId: 'newer',
				ts: Date.now(),
				slice: [],
				subs: [{ topic: 'shared', count: 4 }]
			}));
			await new Promise((r) => setImmediate(r));

			expect(agg.subscribersOf('shared')).toBe(4);
			await agg.deactivate();
		});

		it('deactivate clears remote subs cache', async () => {
			const agg = createPublishRateAggregator(client);
			await agg.activate(platform);

			client.redis.publish('uws:pressure:rates', JSON.stringify({
				instanceId: 'sibling',
				ts: Date.now(),
				slice: [],
				subs: [{ topic: 't', count: 3 }]
			}));
			await new Promise((r) => setImmediate(r));
			expect(agg.subscribersOf('t')).toBe(3);

			await agg.deactivate();
			await agg.activate(platform);
			expect(agg.subscribersOf('t')).toBe(0);
			await agg.deactivate();
		});
	});

	describe('onPublishRate (cluster threshold crossings)', () => {
		function setRates(pairs) {
			platform._setPressure({
				...platform.pressure,
				topPublishers: pairs.map(([topic, mps]) => ({ topic, messagesPerSec: mps, bytesPerSec: mps * 10 }))
			});
		}

		it('validates the callback and the threshold option', async () => {
			const agg = createPublishRateAggregator(client, { topicPublishRatePerSec: 80 });
			expect(() => agg.onPublishRate(null)).toThrow(/callback/);
			expect(() => agg.onPublishRate(123)).toThrow(/callback/);
			await agg.deactivate();
			expect(() => createPublishRateAggregator(client, { topicPublishRatePerSec: -1 })).toThrow(/topicPublishRatePerSec/);
			expect(() => createPublishRateAggregator(client, { topicPublishRatePerSec: 'x' })).toThrow(/topicPublishRatePerSec/);
		});

		it('fires on the rising edge with the crossing events', async () => {
			const agg = createPublishRateAggregator(client, { topicPublishRatePerSec: 80 });
			await agg.activate(platform);
			const fired = [];
			agg.onPublishRate((events) => fired.push(events));

			setRates([['chat:room1', 100], ['audit:org1', 50]]); // only chat:room1 >= 80
			agg._evaluateCrossingsNow();

			expect(fired).toHaveLength(1);
			expect(fired[0].map((e) => e.topic)).toEqual(['chat:room1']);
			expect(fired[0][0]).toMatchObject({ topic: 'chat:room1', messagesPerSec: 100, contributingInstances: 1 });
			await agg.deactivate();
		});

		it('does not fire again while the topic stays above (edge-triggered)', async () => {
			const agg = createPublishRateAggregator(client, { topicPublishRatePerSec: 80 });
			await agg.activate(platform);
			let count = 0;
			agg.onPublishRate(() => count++);

			setRates([['chat:room1', 100]]);
			agg._evaluateCrossingsNow();
			agg._evaluateCrossingsNow();
			agg._evaluateCrossingsNow();
			expect(count).toBe(1);
			await agg.deactivate();
		});

		it('re-fires after the topic drops below then rises again', async () => {
			const agg = createPublishRateAggregator(client, { topicPublishRatePerSec: 80 });
			await agg.activate(platform);
			let count = 0;
			agg.onPublishRate(() => count++);

			setRates([['chat:room1', 100]]);
			agg._evaluateCrossingsNow();
			expect(count).toBe(1);

			setRates([['chat:room1', 10]]); // drop below -> re-arm, no fire
			agg._evaluateCrossingsNow();
			expect(count).toBe(1);

			setRates([['chat:room1', 200]]); // rise again -> fire
			agg._evaluateCrossingsNow();
			expect(count).toBe(2);
			await agg.deactivate();
		});

		it('fires independently for multiple subscribers on the same aggregator', async () => {
			const agg = createPublishRateAggregator(client, { topicPublishRatePerSec: 80 });
			await agg.activate(platform);
			const a = [];
			const b = [];
			agg.onPublishRate((e) => a.push(...e.map((x) => x.topic)));
			agg.onPublishRate((e) => b.push(...e.map((x) => x.topic)));

			setRates([['hot', 100], ['cold', 10]]);
			agg._evaluateCrossingsNow();
			expect(a).toEqual(['hot']);
			expect(b).toEqual(['hot']);
			await agg.deactivate();
		});

		it('a subscriber registered after a topic is already hot fires for it on its first tick', async () => {
			const agg = createPublishRateAggregator(client, { topicPublishRatePerSec: 80 });
			await agg.activate(platform);
			setRates([['hot', 100]]);

			const first = [];
			agg.onPublishRate((e) => first.push(...e.map((x) => x.topic)));
			agg._evaluateCrossingsNow();
			expect(first).toEqual(['hot']);

			// A late subscriber catches the already-hot topic on its own first tick;
			// the first subscriber must NOT re-fire for it.
			const late = [];
			agg.onPublishRate((e) => late.push(...e.map((x) => x.topic)));
			agg._evaluateCrossingsNow();
			expect(late).toEqual(['hot']);
			expect(first).toEqual(['hot']);
			await agg.deactivate();
		});

		it('unsubscribe stops further callbacks', async () => {
			const agg = createPublishRateAggregator(client, { topicPublishRatePerSec: 80 });
			await agg.activate(platform);
			let count = 0;
			const off = agg.onPublishRate(() => count++);

			setRates([['a', 100]]);
			agg._evaluateCrossingsNow();
			expect(count).toBe(1);

			off();
			setRates([['a', 10]]);
			agg._evaluateCrossingsNow();
			setRates([['a', 100]]);
			agg._evaluateCrossingsNow();
			expect(count).toBe(1); // unsubscribed: no further fires
			await agg.deactivate();
		});

		it('contains a throwing callback so sibling subscribers still fire', async () => {
			const agg = createPublishRateAggregator(client, { topicPublishRatePerSec: 80 });
			await agg.activate(platform);
			let good = 0;
			agg.onPublishRate(() => { throw new Error('boom'); });
			agg.onPublishRate(() => { good++; });

			setRates([['a', 100]]);
			const sink = captureRegistered();
			try {
				expect(() => agg._evaluateCrossingsNow()).not.toThrow();
			} finally {
				sink.stop();
			}
			expect(good).toBe(1);
			expect(sink.ids()).toEqual([EXTENSIONS_ERROR_IDS.PUBLISH_RATE_LISTENER]);
			expect(sink.records[0].attributes.error.message).toBe('boom');
			await agg.deactivate();
		});

		it('never fires when topicPublishRatePerSec is false', async () => {
			const agg = createPublishRateAggregator(client, { topicPublishRatePerSec: false });
			await agg.activate(platform);
			let count = 0;
			agg.onPublishRate(() => count++);

			setRates([['a', 1e9]]);
			agg._evaluateCrossingsNow();
			expect(count).toBe(0);
			await agg.deactivate();
		});

		it('does not re-fire a continuously-hot topic that churns in and out of the top-N display', async () => {
			// topN default 20. 'hot' stays above the threshold the whole time, but
			// its RANK moves out of the top-20 display (and back) as other topics
			// surge. The edge contract (fire once) must hold over the full merged
			// view, not the capped display - so 'hot' must fire exactly once.
			const agg = createPublishRateAggregator(client, { topicPublishRatePerSec: 10 }); // topN = 20
			await agg.activate(platform);
			let hotFires = 0;
			agg.onPublishRate((events) => {
				if (events.some((e) => e.topic === 'hot')) hotFires++;
			});
			const others = (rate) => Array.from({ length: 20 }, (_, i) => ['o' + i, rate]);

			// Tick 1: hot is the hottest (in the top-20).
			setRates([['hot', 100], ...others(50)]);
			agg._evaluateCrossingsNow();

			// Tick 2: hot drops to just-above-threshold while 20 others surge,
			// pushing hot to rank 21 - OUT of the top-20 display but STILL above 10.
			setRates([['hot', 11], ...others(100)]);
			agg._evaluateCrossingsNow();

			// Tick 3: hot is hottest again, back in the top-20.
			setRates([['hot', 100], ...others(50)]);
			agg._evaluateCrossingsNow();

			expect(hotFires).toBe(1); // fired on tick 1, never spuriously re-fired
			await agg.deactivate();
		});

		it('re-arms across a deactivate/activate cycle', async () => {
			const agg = createPublishRateAggregator(client, { topicPublishRatePerSec: 80 });
			await agg.activate(platform);
			let count = 0;
			agg.onPublishRate(() => count++);

			setRates([['a', 100]]);
			agg._evaluateCrossingsNow();
			expect(count).toBe(1);

			await agg.deactivate();
			await agg.activate(platform);
			setRates([['a', 100]]); // still hot after reactivate -> fresh crossing
			agg._evaluateCrossingsNow();
			expect(count).toBe(2);
			await agg.deactivate();
		});
	});
});
