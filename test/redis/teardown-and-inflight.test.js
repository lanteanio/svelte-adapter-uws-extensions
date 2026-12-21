import { describe, it, expect, afterEach, vi } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createClusterClock } from '../../src/redis/clock.js';
import { createClockSkewSampler } from '../../src/redis/clock-skew.js';
import { createTopicBroadcast } from '../../src/redis/topic-broadcast.js';

describe('Redis periodic workers: bounded in-flight ticks and single-flight teardown', () => {
	afterEach(() => {
		vi.useRealTimers();
	});

	it.each([
		['cluster clock', createClusterClock],
		['clock skew', createClockSkewSampler]
	])('%s drops missed samples before resuming on the next interval and shares stop()', async (_, create) => {
		vi.useFakeTimers();
		const client = mockRedisClient('clk:');
		let releaseSample;
		const origTime = client.redis.time.bind(client.redis);
		const stall = () => new Promise(resolve => { releaseSample = () => resolve(origTime()); });
		const time = vi.spyOn(client.redis, 'time').mockImplementationOnce(stall);
		const sampler = create(client, { intervalMs: 50, samples: 1 });
		expect(time).toHaveBeenCalledOnce();
		vi.advanceTimersByTime(500);
		expect(time).toHaveBeenCalledOnce();
		releaseSample();
		await vi.advanceTimersByTimeAsync(0);
		expect(time).toHaveBeenCalledOnce();

		time.mockImplementationOnce(stall);
		await vi.advanceTimersByTimeAsync(50);
		expect(time).toHaveBeenCalledTimes(2);
		let secondDone = false;
		const s1 = sampler.stop();
		const s2 = sampler.stop().then(() => { secondDone = true; });
		await Promise.resolve();
		await Promise.resolve();
		expect(secondDone).toBe(false);

		releaseSample();
		await Promise.all([s1, s2]);
		expect(secondDone).toBe(true);
		expect(time).toHaveBeenCalledTimes(2);
	});

	it('topic-broadcast.js shares a single destroy() teardown promise across concurrent callers', async () => {
		const client = mockRedisClient('tb:');
		const tb = createTopicBroadcast(client);
		await tb.ready();
		const cleanup = Promise.withResolvers();
		const run = client.redis.eval.bind(client.redis);
		client.redis.eval = async (...args) => {
			await cleanup.promise;
			return run(...args);
		};

		let secondDone = false;
		const d1 = tb.destroy();
		const d2 = tb.destroy().then(() => { secondDone = true; });
		await Promise.resolve();
		await Promise.resolve();
		expect(secondDone).toBe(false);

		cleanup.resolve();
		await Promise.all([d1, d2]);
		expect(secondDone).toBe(true);
		expect(await client.redis.zrange(client.key('{topic-broadcast}:instances'), 0, -1)).toEqual([]);
	});
});
