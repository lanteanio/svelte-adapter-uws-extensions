import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { performance } from 'node:perf_hooks';
import { setRuntimeEnv, resetRuntimeEnv } from '../../../src/shared/runtime.js';
import { createClusterClock } from '../../../src/redis/clock.js';
import { createLeader } from '../../../src/redis/leader.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';

const JUMP_MS = 20_000;

describe('cluster clock when the clock of the server is set', () => {
	/** How far the wall clock is wrong, and how long the monotonic clock stood still. */
	let wallError;
	let stoodStill;
	let client;
	let leader;
	let samples;
	const clocks = [];

	beforeEach(async () => {
		wallError = 0;
		stoodStill = 0;
		samples = 0;
		setRuntimeEnv({
			clock: {
				wallEpoch: () => Date.now() + wallError,
				monotonic: () => performance.now() - stoodStill
			}
		}, { force: true });
		client = createBackendClient({ keyPrefix: 'clock-jump:' });
		await resetBackendKeys(client);
		leader = createLeader(client, { key: 'clock-leader' });
		await expect.poll(() => leader.isLeader(), { timeout: 10_000 }).toBe(true);
	});

	afterEach(async () => {
		await Promise.all(clocks.splice(0).map((clock) => clock.stop()));
		await leader.stop();
		await client.quit();
		resetRuntimeEnv();
	});

	/** The real clock stands in for NTP: it is right whatever the test does to the server. */
	async function startClock(election) {
		const clock = createClusterClock(client, {
			intervalMs: 3_600_000,
			immediate: false,
			ntp: { read: async () => Date.now() },
			leader: election,
			onSample: () => { samples++; }
		});
		clocks.push(clock);
		await clock.sample();
		samples = 0;
		return clock;
	}

	const read = (clock) => ({ now: clock.now(), consistent: clock.consistent(), stamp: clock.stamp() });

	/** How far each reading moved against the time that really passed. */
	function moved(clock, before, sinceMs) {
		const passed = performance.now() - sinceMs;
		const after = read(clock);
		return Object.keys(after).map((name) => Math.abs(after[name] - before[name] - passed));
	}

	it.each([[JUMP_MS], [-JUMP_MS]])('leader and follower keep the right time after a jump by %i ms', async (jump) => {
		const onLeader = await startClock(leader);
		const onFollower = await startClock({ isLeader: () => false });
		const servers = [onLeader, onFollower].map((clock) => ({ clock, sinceMs: performance.now(), before: read(clock) }));
		expect(Math.abs(servers[0].before.stamp - servers[1].before.stamp)).toBeLessThan(100);

		wallError = jump;
		for (const { clock, before, sinceMs } of servers) {
			expect(Math.max(...moved(clock, before, sinceMs))).toBeLessThan(100);
		}
		await expect.poll(() => samples).toBe(2);
		for (const { clock, before, sinceMs } of servers) {
			expect(clock.tripped()).toBe(true);
			expect(Math.abs(clock.skew() - jump)).toBeLessThan(100);
			expect(Math.max(...moved(clock, before, sinceMs))).toBeLessThan(100);
			// None of them waits for the true time to catch up.
			const first = read(clock);
			await expect.poll(() => {
				const next = read(clock);
				return Object.keys(next).every((name) => next[name] > first[name]);
			}, { timeout: 2_000, interval: 5 }).toBe(true);
		}
		expect(samples).toBe(2);
	});

	it('one sample puts every reading right after the monotonic clock stood still', async () => {
		const clock = await startClock(leader);
		const before = read(clock);
		const sinceMs = performance.now();
		// 20 s pass on the wall clock and in Redis. The test cannot move Redis,
		// so it moves the monotonic clock back by the same time.
		stoodStill = JUMP_MS;
		for (let i = 0; i < 1_000; i++) read(clock);
		await expect.poll(() => samples).toBe(1);
		expect(Math.max(...moved(clock, before, sinceMs))).toBeLessThan(100);
		expect(clock.tripped()).toBe(false);
		expect(samples).toBe(1);
	});
});
