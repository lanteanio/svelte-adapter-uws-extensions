import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { DEACTIVATE_DRAIN_DEADLINE_MS, DEACTIVATE_GAP_DEADLINE_MS } from '../../src/redis/_relay-queue.js';
import { createMetrics } from '../../src/prometheus/index.js';
import { MAX_REDIS_INFLIGHT_BATCHES } from '../../src/shared/caps.js';
import { execMultiSlot } from '../../src/shared/cluster.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { captureRegistered } from '../helpers/diagnostic-line.js';

for (const [name, factory, prefix, method] of [
	['standard', createPubSubBus, 'pubsub', 'publish'],
	['sharded', createShardedBus, 'sharded_pubsub', 'spublish']
]) describe(`${name} relay outcomes`, () => {
	let client, source, metrics, bus, clock, diagnostics;
	beforeEach(() => {
		vi.useFakeTimers(); clock = 0;
		setRuntimeEnv({ clock: { monotonic: () => clock } });
		client = mockRedisClient(); source = mockPlatform(); metrics = createMetrics();
		diagnostics = captureRegistered();
	});
	afterEach(async () => { await bus?.deactivate(); diagnostics.stop(); resetRuntimeEnv(); vi.useRealTimers(); });
	function setup(options = {}) { bus = factory(client, { metrics, shardKey: topic => topic, ...options }); return bus.wrap(source); }
	function count(suffix, labels) {
		const line = metrics.serialize().split('\n').find(line => line.startsWith(prefix + suffix + (labels ? '{' + labels + '} ' : ' ')));
		return line ? Number(line.split(' ').at(-1)) : 0;
	}
	const flush = () => vi.advanceTimersByTimeAsync(0);
	it('counts envelopes separately from their logical message count and reports seconds', async () => {
		const wrapped = setup();
		const original = client.redis[method].bind(client.redis);
		client.redis[method] = (...args) => { clock += 1250; return original(...args); };
		wrapped.publishBatched([{ topic: 'room', event: 'event', data: 1 }, { topic: 'room', event: 'event', data: 2 }]);
		await flush();
		expect(count('_relay_attempts_total', 'outcome="success"')).toBe(1);
		expect(count('_messages_local_only_total', 'reason="backend_error"')).toBe(0);
		expect(count('_relay_duration_seconds_sum')).toBe(1.25);
		expect(count('_relay_duration_seconds_count')).toBe(1);
		expect(source.published).toHaveLength(2);
	});
	it('counts partial pipeline errors only for failed envelopes and all their messages', async () => {
		const wrapped = setup();
		const original = client.redis[method].bind(client.redis); let calls = 0;
		client.redis[method] = (...args) => ++calls === 1 ? Promise.reject(new Error('NOPERM private-room-user@example.test')) : original(...args);
		wrapped.publishBatched([{ topic: 'private-room', event: 'event', data: 1 }, { topic: 'private-room', event: 'event', data: 2 }]);
		wrapped.publish('other', 'event', 3);
		await flush();
		expect(count('_relay_attempts_total', 'outcome="error"')).toBe(1);
		expect(count('_relay_attempts_total', 'outcome="success"')).toBe(1);
		expect(count('_messages_local_only_total', 'reason="backend_error"')).toBe(2);
		expect(source.published).toHaveLength(3);
		expect(metrics.serialize()).not.toContain('private-room');
		expect(metrics.serialize()).not.toContain('user@example.test');
	});
	it('distinguishes relay tails above one second independently of registry defaults', async () => {
		metrics = createMetrics({ defaultBuckets: [1000] });
		const wrapped = setup();
		const original = client.redis[method].bind(client.redis);
		client.redis[method] = (...args) => { clock += 3500; return original(...args); };
		wrapped.publish('room', 'event', 1); await flush();
		expect(count('_relay_duration_seconds_bucket', 'le="2.5"')).toBe(0);
		expect(count('_relay_duration_seconds_bucket', 'le="5"')).toBe(1);
		expect(count('_relay_duration_seconds_bucket', 'le="10"')).toBe(1);
	});
	it('counts a rejected whole pipeline once per envelope, then records recovery', async () => {
		const wrapped = setup();
		const pipeline = client.redis.pipeline.bind(client.redis);
		client.redis.pipeline = () => new Proxy(pipeline(), { get: (target, key) => key === 'exec' ? () => Promise.reject(new Error('connection lost')) : target[key] });
		wrapped.publish('a', 'event', 1); wrapped.publish('b', 'event', 2);
		await flush();
		expect(count('_relay_attempts_total', 'outcome="error"')).toBe(2);
		expect(count('_messages_local_only_total', 'reason="backend_error"')).toBe(2);
		client.redis.pipeline = pipeline;
		wrapped.publish('a', 'event', 3); await flush();
		expect(count('_relay_attempts_total', 'outcome="success"')).toBe(1);
		expect(count('_relay_duration_seconds_count')).toBe(2);
	});
	it('distinguishes open-breaker refusal without inventing a backend duration', async () => {
		const breaker = { guard() { throw new Error('breaker open'); }, success() {}, failure() {} };
		const wrapped = setup({ breaker });
		const publish = vi.spyOn(client.redis, method);
		wrapped.publishBatched([{ topic: 'room', event: 'event', data: 1 }, { topic: 'room', event: 'event', data: 2 }]);
		await flush();
		expect(publish).not.toHaveBeenCalled();
		expect(count('_relay_attempts_total', 'outcome="breaker_open"')).toBe(1);
		expect(count('_messages_local_only_total', 'reason="breaker_open"')).toBe(2);
		expect(count('_relay_duration_seconds_count')).toBe(0);
	});
	it('separates locally retained oversized publishes from atomically refused batches and relay opt-outs', async () => {
		const wrapped = setup({ maxEnvelopeBytes: 128 });
		wrapped.publish('a', 'event', 'x'.repeat(300));
		expect(() => wrapped.publishBatched([{ topic: 'a', event: 'event', data: 'x'.repeat(300) }])).toThrow(RangeError);
		wrapped.publish('a', 'event', 'local', { relay: false });
		await flush();
		expect(source.published).toHaveLength(2);
		expect(count('_messages_local_only_total', 'reason="envelope_oversized"')).toBe(1);
		expect(count('_relay_attempts_total', 'outcome="error"')).toBe(0);
		expect(count('_relay_duration_seconds_count')).toBe(0);
	});
	it('records direct and synchronous publish failures without losing the local result', async () => {
		const wrapped = setup();
		client.redis[method] = () => { throw new Error('synchronous send failure'); };
		wrapped.publish('a', 'event', 1);
		await flush();
		expect(source.published).toHaveLength(1);
		expect(count('_relay_attempts_total', 'outcome="error"')).toBe(1);
		expect(count('_messages_local_only_total', 'reason="backend_error"')).toBe(1);
		expect(count('_relay_duration_seconds_count')).toBe(1);
	});
	it('counts queued messages discarded at deactivation without inventing attempts', async () => {
		const wrapped = setup();
		await bus.activate(source);
		client.redis[method] = () => new Promise(() => {});
		wrapped.publish('a', 'event', 1);
		const deactivating = bus.deactivate();
		clock += DEACTIVATE_DRAIN_DEADLINE_MS;
		await vi.advanceTimersByTimeAsync(DEACTIVATE_DRAIN_DEADLINE_MS);
		clock += DEACTIVATE_GAP_DEADLINE_MS;
		await vi.advanceTimersByTimeAsync(DEACTIVATE_GAP_DEADLINE_MS);
		await deactivating;
		await flush();
		expect(count('_messages_local_only_total', 'reason="deactivated"')).toBe(1);
		expect(count('_relay_attempts_total', 'outcome="error"')).toBe(0);
		expect(count('_relay_duration_seconds_count')).toBe(0);
	});
	it('reports expiry without metrics once per minute and never logs message data', async () => {
		const pending = Promise.withResolvers();
		client.redis[method] = () => pending.promise;
		const wrapped = setup({ metrics: undefined });
		try {
			wrapped.publish('room', 'event', 1);
			await flush();
			for (let i = 0; i < 2; i++) {
				wrapped.publish('room', 'event', 'private payload');
				clock += 5000;
				await vi.advanceTimersByTimeAsync(5000);
			}
			expect(diagnostics.ids().filter(id => id === 'EXTENSIONS-ERR-RELAY-EXPIRED')).toHaveLength(1);
			expect(JSON.stringify(diagnostics.records)).not.toContain('private payload');
		} finally { pending.resolve(1); await flush(); }
	});
	it('reads only the queue expiry clock when metrics are disabled', async () => {
		const monotonic = vi.fn(() => 0);
		setRuntimeEnv({ clock: { monotonic } });
		const wrapped = setup({ metrics: undefined });
		wrapped.publish('a', 'event', 1); await flush();
		// Admission, queue drain and, on the sharded bus, execution slot admission.
		// Timing the Redis call would read the clock twice more.
		expect(monotonic).toHaveBeenCalledTimes(name === 'sharded' ? 3 : 2);
		// Ten channels are ten sharded envelopes, still one call and one pipeline.
		monotonic.mockClear();
		wrapped.publishBatched(Array.from({ length: 10 }, (_, i) => ({ topic: 'room' + i, event: 'event', data: i }))); await flush();
		expect(monotonic).toHaveBeenCalledTimes(name === 'sharded' ? 3 : 2);
	});
	it.each(['mapTopic', 'every counter'])('gives the breaker a verdict and stops with its gap notices when %s throws', async part => {
		const refuse = () => { throw new Error('registry failed'); };
		const breaker = { guard: () => () => {}, success: vi.fn(), failure: vi.fn() };
		metrics = createMetrics(part === 'mapTopic' ? { mapTopic: refuse } : {});
		if (part !== 'mapTopic') {
			for (const [kind, record] of [['counter', 'inc'], ['histogram', 'observe']]) {
				const create = metrics[kind].bind(metrics);
				metrics[kind] = (...args) => Object.assign(create(...args), { [record]: refuse });
			}
		}
		const wrapped = setup({ breaker });
		wrapped.publish('room', 'event', 1);
		await flush();
		expect(breaker.success.mock.calls.length + breaker.failure.mock.calls.length).toBe(1);

		const notices = [];
		const original = client.redis[method].bind(client.redis);
		client.redis[method] = (channel, raw) => {
			const { topic, event } = JSON.parse(raw);
			if (event === '__realtime.gap') notices.push(topic);
			else if (topic === 'lost') return Promise.reject(new Error('NOPERM'));
			return original(channel, raw);
		};
		wrapped.publish('lost', 'event', 0);
		for (let i = 0; i < 300; i++) wrapped.publish('room', 'event', i);
		await expect(bus.deactivate()).resolves.toBeUndefined();
		expect(notices.sort()).toEqual(['lost', 'room']);
	});
	if (name === 'sharded') it('reports all envelopes that expired while waiting for a Redis slot', async () => {
		const pending = Promise.withResolvers();
		client.redis.get = () => pending.promise;
		const slots = Array.from({ length: MAX_REDIS_INFLIGHT_BATCHES }, () => execMultiSlot(client.redis, [['get', 'busy']]));
		const wrapped = setup({ metrics: undefined });
		wrapped.publish('a', 'event', 1); wrapped.publish('b', 'event', 2);
		wrapped.publishBatched([{ topic: 'c', event: 'event', data: 3 }, { topic: 'c', event: 'event', data: 4 }]);
		await flush();
		clock += 5000;
		pending.resolve('done');
		await Promise.all(slots); await flush();
		expect(diagnostics.records.map(record => record.attributes)).toEqual([
			expect.objectContaining({ envelopes: 3, messages: 4 })
		]);
	});
});
