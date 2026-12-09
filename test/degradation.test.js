import { describe, it, expect, vi } from 'vitest';
import { createDegradationPolicy } from '../src/shared/degradation.js';
import { isHealthEvent } from '../src/shared/health-envelope.js';
import { createCircuitBreaker } from '../src/shared/breaker.js';
import { createPubSubBus } from '../src/redis/pubsub.js';
import { createShardedBus } from '../src/redis/sharded-pubsub.js';
import { mockRedisClient } from './helpers/mock-redis.js';
import { mockPlatform } from './helpers/mock-platform.js';
import { HINT_HOLD_MS, HINT_MAX_HOLD_MS } from '../src/shared/delivery-hints.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../src/shared/runtime.js';

describe('createDegradationPolicy', () => {
	const degrade = { from: 'healthy', to: 'broken' };

	it('returns a static mitigation with the default jitter derived from retryAfterMs', () => {
		const p = createDegradationPolicy({ mitigation: { retryAfterMs: 8000, bannerCopy: 'Read-only mode' } });
		const out = p.onDegraded(degrade);
		expect(out.mitigation).toEqual({ retryAfterMs: 8000, bannerCopy: 'Read-only mode' });
		expect(out.jitterMs).toBe(2000); // min(8000/4, 5000)
	});

	it('caps the default jitter at 5000ms', () => {
		const p = createDegradationPolicy({ mitigation: { retryAfterMs: 60000 } });
		expect(p.onDegraded(degrade).jitterMs).toBe(5000);
	});

	it('an explicit jitterMs overrides the derived default', () => {
		const p = createDegradationPolicy({ mitigation: { retryAfterMs: 8000 }, jitterMs: 250 });
		expect(p.onDegraded(degrade).jitterMs).toBe(250);
	});

	it('no retryAfterMs and no explicit jitter -> 0 (immediate)', () => {
		const p = createDegradationPolicy({ mitigation: { bannerCopy: 'down' } });
		expect(p.onDegraded(degrade).jitterMs).toBe(0);
	});

	it('the function form receives the transition and can return null', () => {
		const p = createDegradationPolicy({ mitigation: (t) => (t.to === 'broken' ? { bannerCopy: 'down' } : null) });
		expect(p.onDegraded(degrade).mitigation).toEqual({ bannerCopy: 'down' });
		expect(p.onDegraded({ from: 'healthy', to: 'probing' })).toBeNull();
	});

	it('no mitigation configured -> onDegraded returns null', () => {
		expect(createDegradationPolicy({}).onDegraded(degrade)).toBeNull();
	});

	it('resolves a recovery hint + its own jitter window', () => {
		const p = createDegradationPolicy({ recovery: { refetch: true, bannerCopy: 'Back online' }, recoveryJitterMs: 3000 });
		const out = p.onRecovered({ from: 'broken', to: 'healthy' });
		expect(out.recovery).toEqual({ refetch: true, bannerCopy: 'Back online' });
		expect(out.jitterMs).toBe(3000);
	});

	for (const field of ['mitigation', 'recovery']) {
		const nonTextNotices = ['\u2800', '\u{1d159}', '\u0301', '\ufffc', '\ue000', '\u0378', '\ud800', '\udc00', '\udc00\ud800', 'Notice\ud800', 'Notice\udc00', '\ud83d\udc69\u200d\u2695\ufe0f', '...', 'Notice\u2028continues', 'Notice\u2029continues'];
		for (const filler of ['\u115f', '\u1160', '\u3164', '\uffa0']) {
			for (const nonText of ['\u2800', '\u0301', '\ufffc']) nonTextNotices.push(filler + nonText, nonText + filler);
		}
		it.each(nonTextNotices)('rejects malformed or non-text ' + field + ' notice %j', (bannerCopy) => {
			expect(() => createDegradationPolicy({ [field]: { bannerCopy } })).toThrow(/bannerCopy/);
			const policy = createDegradationPolicy({ [field]: () => ({ bannerCopy }) });
			expect(() => policy[field === 'mitigation' ? 'onDegraded' : 'onRecovered'](degrade)).toThrow(/bannerCopy/);
		});
		it.each(['', ' ', '\t', '\n', '\u00a0', 'x'.repeat(2049), '\u00e9'.repeat(1025), 'notice\u0000', 'notice\u007f', 'notice\u0085more', 'notice\u009f', '\u200b', '\u200c', '\u200d', '\u2060', '\u00ad', '\u034f', '\ufe0f', '\u200e', '\u202eNotice', '\u2066Notice\u2069'])('rejects invalid ' + field + ' notice %j', (bannerCopy) => {
			expect(() => createDegradationPolicy({ [field]: { bannerCopy } })).toThrow(/bannerCopy/);
			const policy = createDegradationPolicy({ [field]: () => ({ bannerCopy }) });
			expect(() => policy[field === 'mitigation' ? 'onDegraded' : 'onRecovered'](degrade)).toThrow(/bannerCopy/);
		});
		it('preserves bounded Unicode and literal text for ' + field, () => {
			for (const bannerCopy of ['\u00e9'.repeat(1024), 'Saving <orders> is unavailable.', '  Saving is unavailable.  ', '\u0645\u06cc\u200c\u0631\u0648\u062f', '\ud83d\udc69\u200d\u2695\ufe0f Saving is unavailable.', 'Cafe\u0301', '0', '\u0663', '\u{10400}']) {
				for (const envelope of [{ bannerCopy }, () => ({ bannerCopy })]) {
					const policy = createDegradationPolicy({ [field]: envelope });
					const result = policy[field === 'mitigation' ? 'onDegraded' : 'onRecovered'](degrade);
					expect(result[field].bannerCopy).toBe(bannerCopy);
				}
			}
		});
	}

	for (const field of ['mitigation', 'recovery']) {
		const resolve = (policy) => policy[field === 'mitigation' ? 'onDegraded' : 'onRecovered'](degrade);

		it('preserves localizable notice metadata for ' + field, () => {
			const messageKey = 'realtime.orders.unavailable';
			const messageParams = Object.assign(Object.create(null), { service: 'Redis', retry: 30, transient: true, detail: null });
			const bannerCopy = 'Saving orders is temporarily unavailable.';
			for (const envelope of [{ messageKey, messageParams, bannerCopy }, () => ({ messageKey, messageParams, bannerCopy })]) {
				const result = resolve(createDegradationPolicy({ [field]: envelope }));
				expect(result[field]).toEqual({ messageKey, messageParams, bannerCopy });
			}
		});

		it.each(['', 'not a key', 'orders/create', 'caf\u00e9', 'x'.repeat(129), 5, '__proto__', 'constructor', 'prototype'])('rejects invalid ' + field + ' message key %j', (messageKey) => {
			expect(() => createDegradationPolicy({ [field]: { messageKey } })).toThrow(/messageKey/);
			expect(() => resolve(createDegradationPolicy({ [field]: () => ({ messageKey }) }))).toThrow(/messageKey/);
		});

		it.each([
			null,
			[],
			'params',
			new Date(),
			Object.fromEntries(Array.from({ length: 65 }, (_, i) => ['key' + i, i])),
			{ 'not a key': 'value' },
			JSON.parse('{"__proto__":"safe"}'),
			{ constructor: false },
			{ prototype: null },
			{ nested: {} },
			{ missing: undefined },
			{ count: Infinity },
			{ count: NaN },
			{ count: 1n },
			{ reason: 'x'.repeat(1025) },
			// 513 two-byte characters: 1026 UTF-8 bytes, within a 1024 character count.
			{ reason: '\u00e9'.repeat(513) },
			{ a: 'x'.repeat(1024), b: 'x'.repeat(1024), c: 'x'.repeat(1024), d: 'x'.repeat(996) },
			// Each string is exactly 1024 bytes; the object serializes to 5156 bytes but
			// only 2596 characters.
			Object.fromEntries(['a', 'b', 'c', 'd', 'e'].map((key) => [key, '\u00e9'.repeat(512)]))
		])('rejects invalid ' + field + ' message parameters %#', (messageParams) => {
			expect(() => createDegradationPolicy({ [field]: { messageParams } })).toThrow(/messageParams/);
			expect(() => resolve(createDegradationPolicy({ [field]: () => ({ messageParams }) }))).toThrow(/messageParams/);
		});

		it('accepts parameter bounds without prototype mutation for ' + field, () => {
			const entries = Object.fromEntries(Array.from({ length: 64 }, (_, i) => ['key' + i, i]));
			const serializedLimit = { a: 'x'.repeat(1024), b: 'x'.repeat(1024), c: 'x'.repeat(1024), d: 'x'.repeat(995) };
			const special = JSON.parse('{"toString":null,"valueOf":"safe"}');
			const multiByteLimit = { reason: '\u00e9'.repeat(512) };
			for (const messageParams of [entries, serializedLimit, multiByteLimit, special, Object.create(null)]) {
				expect(Buffer.byteLength(JSON.stringify(messageParams), 'utf8')).toBeLessThanOrEqual(4096);
				const result = resolve(createDegradationPolicy({ [field]: { messageKey: 'x'.repeat(128), messageParams } }));
				expect(result[field].messageParams).toBe(messageParams);
			}
			expect({}.polluted).toBeUndefined();
		});
	}

	it('validates envelope fields and jitter ranges', () => {
		expect(() => createDegradationPolicy({ mitigation: { retryAfterMs: -1 } })).toThrow(/retryAfterMs/);
		expect(() => createDegradationPolicy({ mitigation: { streams: 'x' } })).toThrow(/streams/);
		expect(() => createDegradationPolicy({ mitigation: { bannerCopy: 5 } })).toThrow(/bannerCopy/);
		expect(() => createDegradationPolicy({ jitterMs: 99999 })).toThrow(/jitterMs/);
		expect(() => createDegradationPolicy(null)).toThrow(/spec/);
	});

	it('bounds streams and rpcs arrays to at most 256 entries in policies and inbound health envelopes', () => {
		const maxStreams = Array.from({ length: 256 }, (_, i) => 'stream-' + i);
		const tooManyStreams = [...maxStreams, 'stream-256'];
		const maxRpcs = Array.from({ length: 256 }, (_, i) => 'rpc/' + i);
		const tooManyRpcs = [...maxRpcs, 'rpc/256'];

		expect(() => createDegradationPolicy({ mitigation: { streams: maxStreams, rpcs: maxRpcs } })).not.toThrow();
		expect(() => createDegradationPolicy({ mitigation: { streams: tooManyStreams } })).toThrow(/streams.*256/);
		expect(() => createDegradationPolicy({ mitigation: { rpcs: tooManyRpcs } })).toThrow(/rpcs.*256/);

		expect(isHealthEvent('degraded', { at: 1, mitigation: { streams: maxStreams, rpcs: maxRpcs } })).toBe(true);
		expect(isHealthEvent('degraded', { at: 1, mitigation: { streams: tooManyStreams } })).toBe(false);
		expect(isHealthEvent('degraded', { at: 1, mitigation: { rpcs: tooManyRpcs } })).toBe(false);
		expect(isHealthEvent('recovered', { at: 1, recovery: { streams: tooManyStreams } })).toBe(false);
		expect(isHealthEvent('recovered', { at: 1, recovery: { rpcs: tooManyRpcs } })).toBe(false);

		// Sparse arrays must not slip past Array.prototype.every() hole skipping.
		const sparse = ['a'];
		sparse.length = 3;
		sparse[2] = 'b';
		expect(() => createDegradationPolicy({ mitigation: { streams: sparse } })).toThrow(/streams/);
		expect(() => createDegradationPolicy({ mitigation: { rpcs: sparse } })).toThrow(/rpcs/);
		expect(isHealthEvent('degraded', { at: 1, mitigation: { streams: sparse } })).toBe(false);
		expect(isHealthEvent('degraded', { at: 1, mitigation: { rpcs: sparse } })).toBe(false);
	});
});

describe('createPubSubBus degradationPolicy integration', () => {
	function wire(opts) {
		const client = mockRedisClient();
		const platform = mockPlatform();
		const breaker = createCircuitBreaker({ failureThreshold: 1 });
		const bus = createPubSubBus(client, { breaker, ...opts });
		bus.activate(platform);
		return { platform, breaker };
	}
	const find = (platform, event) => platform.published.find((p) => p.topic === '__realtime' && p.event === event);

	it('ships the mitigation + de-herd jitter on the degraded event', () => {
		const mitigation = { retryAfterMs: 4000, messageKey: 'orders.unavailable', messageParams: { service: 'Redis' }, bannerCopy: 'Read-only', rpcs: ['orders/create'] };
		const policy = createDegradationPolicy({ mitigation });
		const { platform, breaker } = wire({ degradationPolicy: policy });
		breaker.failure(new Error('down')); // healthy -> broken
		const deg = find(platform, 'degraded');
		expect(deg).toBeDefined();
		expect(deg.data.mitigation).toEqual(mitigation);
		expect(deg.options).toEqual({ relay: false, seq: false, jitterMs: 1000 }); // min(4000/4, 5000)
	});

	it('without a policy the degraded event is { at } only (unchanged)', () => {
		const { platform, breaker } = wire({});
		breaker.failure(new Error('down'));
		const deg = find(platform, 'degraded');
		expect(deg).toBeDefined();
		expect('mitigation' in deg.data).toBe(false);
		// This worker's breaker, so this worker's subscribers only, and no seq.
		expect(deg.options).toEqual({ relay: false, seq: false });
	});

	it('ships recovery hints + jitter on the recovered event', async () => {
		vi.useFakeTimers();
		try {
			const policy = createDegradationPolicy({ recovery: { refetch: true, bannerCopy: 'Back online' }, recoveryJitterMs: 3000 });
			const { platform, breaker } = wire({ degradationPolicy: policy });
			await vi.advanceTimersByTimeAsync(0);
			breaker.failure(new Error('down')); // -> broken
			breaker.reset(); // -> healthy
			// A frame that asks for a refetch waits for refetch requests from
			// other instances to merge into it.
			expect(find(platform, 'recovered')).toBeUndefined();
			await vi.advanceTimersByTimeAsync(HINT_HOLD_MS);
			const rec = find(platform, 'recovered');
			expect(rec).toBeDefined();
			expect(rec.data.recovery).toEqual({ refetch: true, bannerCopy: 'Back online' });
			expect(rec.options).toEqual({ relay: false, seq: false, jitterMs: 3000 });
		} finally {
			vi.useRealTimers();
		}
	});

	it('ships a recovery envelope without refetch on the recovered event at once', () => {
		const policy = createDegradationPolicy({ recovery: { bannerCopy: 'Back online' }, recoveryJitterMs: 3000 });
		const { platform, breaker } = wire({ degradationPolicy: policy });
		breaker.failure(new Error('down'));
		breaker.reset();
		const rec = find(platform, 'recovered');
		expect(rec.data.recovery).toEqual({ bannerCopy: 'Back online' });
		expect(rec.options).toEqual({ relay: false, seq: false, jitterMs: 3000 });
	});

	it('rejects a malformed degradationPolicy', () => {
		const client = mockRedisClient();
		expect(() => createPubSubBus(client, { degradationPolicy: { onDegraded: () => {} } })).toThrow(/degradationPolicy/);
	});

	it('spaces inbound recovered refetch requests on breaker-less pubsub and sharded buses', async () => {
		let monotonic = 10_000;
		setRuntimeEnv({ clock: { monotonic: () => monotonic } });
		const client = mockRedisClient('refetch-space:');
		const pubPlatform = mockPlatform();
		const shardPlatform = mockPlatform();
		const pubBus = createPubSubBus(client);
		const shardBus = createShardedBus(client, { allowSystemTopics: true });
		try {
			await pubBus.activate(pubPlatform);
			await shardBus.activate(shardPlatform);
			await shardBus.follow('__realtime');

			const single = JSON.stringify({ instanceId: 'peer', topic: '__realtime', event: 'recovered', data: { at: 1, recovery: { refetch: true } } });
			const batch = JSON.stringify({
				instanceId: 'peer',
				batch: [
					{ topic: '__realtime', event: 'recovered', data: { at: 2, recovery: { refetch: true } } },
					{ topic: '__realtime', event: 'recovered', data: { at: 3, recovery: { refetch: false } } }
				]
			});

			// First refetch arrives immediately on both buses.
			await client.redis.publish('uws:pubsub', single);
			await client.redis.spublish('uws:sharded:__realtime', single);
			expect(pubPlatform.published.filter((p) => p.event === 'recovered')).toHaveLength(1);
			expect(shardPlatform.published.filter((p) => p.event === 'recovered')).toHaveLength(1);

			// Further refetches inside HINT_MAX_HOLD_MS (single or batched) are dropped;
			// non-refetch recovered events inside the same batch still deliver.
			monotonic += HINT_MAX_HOLD_MS - 1;
			await client.redis.publish('uws:pubsub', single);
			await client.redis.publish('uws:pubsub', batch);
			await client.redis.spublish('uws:sharded:__realtime', single);
			await client.redis.spublish('uws:sharded:__realtime', batch);
			const pubRefetches = () => pubPlatform.published.filter((p) => p.event === 'recovered' && p.data?.recovery?.refetch === true);
			const shardRefetches = () => shardPlatform.published.filter((p) => p.event === 'recovered' && p.data?.recovery?.refetch === true);
			expect(pubRefetches()).toHaveLength(1);
			expect(shardRefetches()).toHaveLength(1);
			expect(pubPlatform.published.filter((p) => p.event === 'recovered' && p.data?.recovery?.refetch === false)).toHaveLength(1);
			expect(shardPlatform.published.filter((p) => p.event === 'recovered' && p.data?.recovery?.refetch === false)).toHaveLength(1);

			// Once HINT_MAX_HOLD_MS passes, the next refetch is delivered.
			monotonic += 1;
			await client.redis.publish('uws:pubsub', single);
			await client.redis.spublish('uws:sharded:__realtime', single);
			expect(pubRefetches()).toHaveLength(2);
			expect(shardRefetches()).toHaveLength(2);
		} finally {
			await pubBus.deactivate();
			await shardBus.deactivate();
			resetRuntimeEnv();
		}
	});
});
