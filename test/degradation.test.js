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
import { captureRegistered } from './helpers/diagnostic-line.js';

describe('createDegradationPolicy', () => {
	const degrade = { from: 'healthy', to: 'broken' };

	it('returns a static mitigation with the default jitter derived from retryAfterMs', () => {
		const p = createDegradationPolicy({ mitigation: { retryAfterMs: 8000, messageKey: 'live.read-only' } });
		const out = p.onDegraded(degrade);
		expect(out.mitigation).toEqual({ retryAfterMs: 8000, messageKey: 'live.read-only' });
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
		const p = createDegradationPolicy({ mitigation: { messageKey: 'live.down' } });
		expect(p.onDegraded(degrade).jitterMs).toBe(0);
	});

	it('the function form receives the transition and can return null', () => {
		const mitigation = { messageKey: 'live.down' };
		const p = createDegradationPolicy({ mitigation: (t) => (t.to === 'broken' ? mitigation : null) });
		expect(p.onDegraded(degrade).mitigation).toBe(mitigation);
		expect(p.onDegraded({ from: 'healthy', to: 'probing' })).toBeNull();
	});

	it('no mitigation configured -> onDegraded returns null', () => {
		expect(createDegradationPolicy({}).onDegraded(degrade)).toBeNull();
	});

	it('keeps a window that has no envelope, for each event on its own', () => {
		const degraded = createDegradationPolicy({ jitterMs: 500 });
		expect([degraded.onDegraded(degrade), degraded.onRecovered(degrade)]).toEqual([{ mitigation: null, jitterMs: 500 }, null]);
		const recovery = createDegradationPolicy({ recoveryJitterMs: 2000, recovery: () => null });
		expect([recovery.onDegraded(degrade), recovery.onRecovered(degrade)]).toEqual([null, { recovery: null, jitterMs: 2000 }]);
		expect(createDegradationPolicy({ jitterMs: 0 }).onDegraded(degrade)).toBeNull();
	});

	it('resolves a recovery hint + its own jitter window', () => {
		const p = createDegradationPolicy({ recovery: { refetch: true, messageKey: 'live.restored' }, recoveryJitterMs: 3000 });
		const out = p.onRecovered({ from: 'broken', to: 'healthy' });
		expect(out.recovery).toEqual({ refetch: true, messageKey: 'live.restored' });
		expect(out.jitterMs).toBe(3000);
	});

	for (const field of ['mitigation', 'recovery']) {
		it('strips display copy only from callback results for ' + field, () => {
			const copy = Object.freeze({ messageKey: 'live.status', bannerCopy: 'Status changed' });
			for (const envelope of [copy, { toJSON: () => copy }]) {
				expect(() => createDegradationPolicy({ [field]: envelope })).toThrow(/bannerCopy/);
				const event = field === 'mitigation' ? 'degraded' : 'recovered';
				expect(isHealthEvent(event, { at: 1, [field]: envelope })).toBe(false);
				const policy = createDegradationPolicy({ [field]: () => envelope });
				const out = policy[field === 'mitigation' ? 'onDegraded' : 'onRecovered'](degrade);
				expect(out[field]).toEqual({ messageKey: 'live.status' });
			}
			expect(copy.bannerCopy).toBe('Status changed');
		});

		it('keeps checking the serialized ' + field + ' after omitting display copy', () => {
			const resolve = (value) => createDegradationPolicy({ [field]: () => ({ toJSON: () => value }) })
				[field === 'mitigation' ? 'onDegraded' : 'onRecovered'](degrade);
			expect(() => resolve({ bannerCopy: 'private', streams: 42 })).toThrow(/streams/);
			expect(() => resolve({ bannerCopy: 'private', extra: { constructor: true } })).toThrow(/prototype key/);
			const params = { bannerCopy: 'catalog-parameter' };
			expect(resolve({ bannerCopy: 'private', messageParams: params })[field]).toEqual({ messageParams: params });
		});
	}

	for (const field of ['mitigation', 'recovery']) {
		const resolve = (policy) => policy[field === 'mitigation' ? 'onDegraded' : 'onRecovered'](degrade);

		it('preserves localizable notice metadata for ' + field, () => {
			const messageKey = 'realtime.orders.unavailable';
			const messageParams = Object.assign(Object.create(null), { service: 'Redis', retry: 30, transient: true, detail: null });
			for (const envelope of [{ messageKey, messageParams }, () => ({ messageKey, messageParams })]) {
				const result = resolve(createDegradationPolicy({ [field]: envelope }));
				expect(result[field]).toEqual({ messageKey, messageParams });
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

	it('reports one refused field per failure streak without exposing policy values', () => {
		const valid = { streams: ['orders'], rpcs: ['submit'], retryAfterMs: 1200, messageParams: { id: 'private parameter' } };
		let detail = { ...valid, bannerCopy: 'private copy' };
		const policy = createDegradationPolicy({ mitigation: () => detail });
		const { platform, breaker } = wire({ degradationPolicy: policy });
		const capture = captureRegistered();
		try {
			function cycle() { breaker.failure(new Error('down')); breaker.reset(); }
			cycle();
			cycle();
			delete detail.bannerCopy;
			detail.retryAfterMs = 100;
			cycle();
			detail = { bannerCopy: 'private copy', messageParams: { key: ['private'] } };
			cycle();
			const warnings = capture.records.filter(r => r.event === 'health.policy.failed');
			expect(warnings.map(r => r.attributes)).toEqual([
				{ policy: 'mitigation', field: 'bannerCopy', reason: 'retired', replacement: 'messageKey' },
				{ policy: 'mitigation', field: 'messageParams', reason: 'invalid' }
			]);
			expect(JSON.stringify(warnings)).not.toContain('private');
			const frames = platform.published.filter(p => p.event === 'degraded');
			expect(frames.map(f => f.data.mitigation)).toEqual([valid, valid, { ...valid, retryAfterMs: 100 }, undefined]);
			expect(frames.map(f => f.options.jitterMs)).toEqual([300, 300, 25, undefined]);
			expect(platform.published.filter(p => p.event === 'recovered')).toHaveLength(4);
		} finally { capture.stop(); }
	});

	it('recognizes retired and invalid fields from a reloaded policy module', async () => {
		vi.resetModules();
		const reloaded = await import('../src/shared/degradation.js');
		const policy = reloaded.createDegradationPolicy({
			mitigation: () => ({ bannerCopy: 'private' }),
			recovery: () => ({ clearCache: 'private' })
		});
		const { breaker } = wire({ degradationPolicy: policy });
		const capture = captureRegistered();
		try {
			breaker.failure(new Error('down'));
			breaker.reset();
			expect(capture.records.filter(r => r.event === 'health.policy.failed').map(r => r.attributes)).toEqual([
				{ policy: 'mitigation', field: 'bannerCopy', reason: 'retired', replacement: 'messageKey' },
				{ policy: 'recovery', field: 'clearCache', reason: 'invalid' }
			]);
		} finally { capture.stop(); }
	});

	it('drops retired display text without reading it or changing recovery jitter', () => {
		const hint = { clearCache: true, get bannerCopy() { throw new Error('private'); } };
		const policy = createDegradationPolicy({ recovery: () => hint, recoveryJitterMs: 875 });
		const { platform, breaker } = wire({ degradationPolicy: policy });
		const capture = captureRegistered();
		try {
			for (let i = 0; i < 2; i++) { breaker.failure(new Error('down')); breaker.reset(); }
			const frames = platform.published.filter(p => p.event === 'recovered');
			expect(frames.map(f => f.data.recovery)).toEqual([{ clearCache: true }, { clearCache: true }]);
			expect(frames.map(f => f.options.jitterMs)).toEqual([875, 875]);
			expect(capture.records.filter(r => r.event === 'health.policy.failed').map(r => r.attributes))
				.toEqual([{ policy: 'recovery', field: 'bannerCopy', reason: 'retired', replacement: 'messageKey' }]);
		} finally { capture.stop(); }
	});

	it('keeps sending recovery when a callback throws an unreadable error', () => {
		const policy = createDegradationPolicy({ recovery() {
			throw new Proxy({}, { get() { throw new Error('private error'); } });
		} });
		const { platform, breaker } = wire({ degradationPolicy: policy });
		const capture = captureRegistered();
		try {
			for (let i = 0; i < 2; i++) { breaker.failure(new Error('down')); breaker.reset(); }
			expect(platform.published.filter(p => p.event === 'recovered')).toHaveLength(2);
			const warnings = capture.records.filter(r => r.event === 'health.policy.failed');
			expect(warnings.map(r => r.attributes)).toEqual([{ policy: 'recovery', field: 'recovery', reason: 'threw' }]);
			expect(JSON.stringify(warnings)).not.toContain('private');
		} finally { capture.stop(); }
	});

	it('ships the mitigation + de-herd jitter on the degraded event', () => {
		const mitigation = { retryAfterMs: 4000, messageKey: 'orders.unavailable', messageParams: { service: 'Redis' }, rpcs: ['orders/create'] };
		const policy = createDegradationPolicy({ mitigation });
		const { platform, breaker } = wire({ degradationPolicy: policy });
		breaker.failure(new Error('down')); // healthy -> broken
		const deg = find(platform, 'degraded');
		expect(deg).toBeDefined();
		expect(deg.data.mitigation).toEqual(mitigation);
		expect(deg.options).toEqual({ relay: false, seq: false, jitterMs: 1000 }); // min(4000/4, 5000)
	});

	it('spreads both events with a window alone, and adds nothing to them', () => {
		const { platform, breaker } = wire({ degradationPolicy: createDegradationPolicy({ jitterMs: 500, recoveryJitterMs: 2000 }) });
		breaker.failure(new Error('down'));
		breaker.reset();
		expect(['degraded', 'recovered'].map((event) => find(platform, event)).map(({ data, options }) => [data, options])).toEqual([
			[{ at: expect.any(Number) }, { relay: false, seq: false, jitterMs: 500 }],
			[{ at: expect.any(Number) }, { relay: false, seq: false, jitterMs: 2000 }]
		]);
	});

	it.each([
		['nothing', () => null],
		['an envelope of null and no window', () => ({ mitigation: null, recovery: null, jitterMs: 0 })]
	])('sends the plain events for a policy that returns %s', (_label, answer) => {
		const { platform, breaker } = wire({ degradationPolicy: { onDegraded: answer, onRecovered: answer } });
		breaker.failure(new Error('down'));
		breaker.reset();
		for (const event of ['degraded', 'recovered']) {
			expect(find(platform, event)).toMatchObject({ data: { at: expect.any(Number) }, options: { relay: false, seq: false } });
			expect(find(platform, event).options).not.toHaveProperty('jitterMs');
		}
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
			const policy = createDegradationPolicy({ recovery: { refetch: true, messageKey: 'live.restored' }, recoveryJitterMs: 3000 });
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
			expect(rec.data.recovery).toEqual({ refetch: true, messageKey: 'live.restored' });
			expect(rec.options).toEqual({ relay: false, seq: false, jitterMs: 3000 });
		} finally {
			vi.useRealTimers();
		}
	});

	it('ships a recovery envelope without refetch on the recovered event at once', () => {
		const policy = createDegradationPolicy({ recovery: { messageKey: 'live.restored' }, recoveryJitterMs: 3000 });
		const { platform, breaker } = wire({ degradationPolicy: policy });
		breaker.failure(new Error('down'));
		breaker.reset();
		const rec = find(platform, 'recovered');
		expect(rec.data.recovery).toEqual({ messageKey: 'live.restored' });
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
