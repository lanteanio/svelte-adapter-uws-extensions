import { describe, it, expect, afterEach, vi } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createClusterClock } from '../../src/redis/clock.js';
import { createClockSkewSampler } from '../../src/redis/clock-skew.js';
import { createTopicBroadcast } from '../../src/redis/topic-broadcast.js';

describe('Redis periodic workers: bounded in-flight ticks and single-flight teardown', () => {
	afterEach(() => {
		vi.useRealTimers();
	});

	it('clock.js drops overlapping ticks while a sample is stalled and shares stop() teardown', async () => {
		vi.useFakeTimers();
		const client = mockRedisClient('clk:');
		let calls = 0;
		let releaseSample;
		const origTime = client.redis.time.bind(client.redis);
		client.redis.time = () => {
			calls++;
			if (calls === 1) {
				return new Promise((resolve) => { releaseSample = () => resolve(origTime()); });
			}
			return origTime();
		};

		const clock = createClusterClock(client, { intervalMs: 50, samples: 1 });
		expect(calls).toBe(1);
		vi.advanceTimersByTime(500);
		expect(calls).toBe(1);

		let secondDone = false;
		const s1 = clock.stop();
		const s2 = clock.stop().then(() => { secondDone = true; });
		await Promise.resolve();
		await Promise.resolve();
		expect(secondDone).toBe(false);

		releaseSample();
		await Promise.all([s1, s2]);
		expect(secondDone).toBe(true);
		expect(calls).toBe(1);
	});

	it('clock-skew.js drops overlapping ticks while a sample is stalled and shares stop() teardown', async () => {
		vi.useFakeTimers();
		const client = mockRedisClient('skew:');
		let calls = 0;
		let releaseSample;
		const origTime = client.redis.time.bind(client.redis);
		client.redis.time = () => {
			calls++;
			if (calls === 1) {
				return new Promise((resolve) => { releaseSample = () => resolve(origTime()); });
			}
			return origTime();
		};

		const sampler = createClockSkewSampler(client, { intervalMs: 50, samples: 1 });
		expect(calls).toBe(1);
		vi.advanceTimersByTime(500);
		expect(calls).toBe(1);

		let secondDone = false;
		const s1 = sampler.stop();
		const s2 = sampler.stop().then(() => { secondDone = true; });
		await Promise.resolve();
		await Promise.resolve();
		expect(secondDone).toBe(false);

		releaseSample();
		await Promise.all([s1, s2]);
		expect(secondDone).toBe(true);
		expect(calls).toBe(1);
	});

	it('topic-broadcast.js shares a single destroy() teardown promise across concurrent callers', async () => {
		const client = mockRedisClient('tb:');
		const tb = createTopicBroadcast(client);
		let releaseZrem;
		const origZrem = client.redis.zrem.bind(client.redis);
		client.redis.zrem = (...args) => new Promise((resolve) => {
			releaseZrem = () => resolve(origZrem(...args));
		});

		let secondDone = false;
		const d1 = tb.destroy();
		const d2 = tb.destroy().then(() => { secondDone = true; });
		await Promise.resolve();
		await Promise.resolve();
		expect(secondDone).toBe(false);

		releaseZrem();
		await Promise.all([d1, d2]);
		expect(secondDone).toBe(true);
	});
});
