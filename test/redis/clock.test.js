import { describe, it, expect, afterEach } from 'vitest';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { createMetrics } from '../../src/prometheus/index.js';
import { createClusterClock, attachClusterClock } from '../../src/redis/clock.js';
import { EXTENSIONS_ERROR_IDS } from '../../src/error-registry.js';
import { captureRegistered } from '../helpers/diagnostic-line.js';

// A minimal RedisClient shape: the clock exercises `.redis.time()` plus, in
// leader mode, `.redis.set()` / `.redis.get()`.
function fakeClient(timeFn, extra = {}) {
	return { redis: { time: timeFn, ...extra }, key: (k) => k };
}

// Build a Redis TIME reply [seconds, microseconds] (strings, as ioredis returns)
// for a given epoch-millisecond value.
function timeReplyFor(epochMs) {
	const sec = Math.floor(epochMs / 1000);
	const usec = (epochMs % 1000) * 1000;
	return [String(sec), String(usec)];
}

// Pin the local wall clock through the runtime seam, so every source skew is
// exactly (localMs - sourceMs). Returns a repin function for clamp tests.
function pinLocalClock(localMs, elapsedMs = localMs) {
	setRuntimeEnv({ clock: { wallEpoch: () => localMs, monotonic: () => elapsedMs } }, { force: true });
}

// An NTP source pinned to a fixed epoch (or throwing when handed an Error).
function fakeNtp(valueOrError) {
	return {
		read: async () => {
			if (valueOrError instanceof Error) throw valueOrError;
			return valueOrError;
		}
	};
}

const LOCAL_MS = 1_700_000_000_000;

afterEach(() => resetRuntimeEnv());

describe('cluster clock - validation', () => {
	it('requires a client', () => {
		expect(() => createClusterClock(null)).toThrow('client');
		expect(() => createClusterClock({})).toThrow('client');
	});
	it('validates numeric options', () => {
		const c = fakeClient(async () => timeReplyFor(LOCAL_MS));
		expect(() => createClusterClock(c, { intervalMs: 0 })).toThrow('intervalMs');
		expect(() => createClusterClock(c, { samples: 0 })).toThrow('samples');
		expect(() => createClusterClock(c, { warnMs: -1 })).toThrow('warnMs');
		expect(() => createClusterClock(c, { driftThresholdMs: -1 })).toThrow('driftThresholdMs');
		expect(() => createClusterClock(c, { leaderTtlMs: 0 })).toThrow('leaderTtlMs');
	});
	it('validates the ntp and leader shapes', () => {
		const c = fakeClient(async () => timeReplyFor(LOCAL_MS));
		expect(() => createClusterClock(c, { ntp: {} })).toThrow('ntp');
		expect(() => createClusterClock(c, { leader: {} })).toThrow('isLeader');
		expect(() => createClusterClock(c, { leaderKey: '' })).toThrow('leaderKey');
	});
});

describe('cluster clock - source fusion (now)', () => {
	it('with local+redis the median of two is their midpoint', async () => {
		pinLocalClock(LOCAL_MS);
		const clock = createClusterClock(
			fakeClient(async () => timeReplyFor(LOCAL_MS - 300)),
			{ samples: 1, immediate: false }
		);
		await clock.sample();
		await clock.stop();
		// sources: local = L, redis-corrected = L - 300 -> median = L - 150
		expect(clock.now()).toBe(LOCAL_MS - 150);
		expect(clock.skew()).toBe(300);
	});

	it('with a third source the median outvotes a lone wrong local clock', async () => {
		pinLocalClock(LOCAL_MS);
		const clock = createClusterClock(
			fakeClient(async () => timeReplyFor(LOCAL_MS - 300)),
			{ samples: 1, immediate: false, ntp: fakeNtp(LOCAL_MS - 300) }
		);
		await clock.sample();
		await clock.stop();
		// sources: local = L, redis = L-300, ntp = L-300 -> median = L-300
		expect(clock.now()).toBe(LOCAL_MS - 300);
	});

	it('before the first sample now() falls back to the seam wall clock', () => {
		pinLocalClock(LOCAL_MS);
		const clock = createClusterClock(
			fakeClient(async () => timeReplyFor(LOCAL_MS)),
			{ immediate: false }
		);
		expect(clock.ready()).toBe(false);
		expect(clock.now()).toBe(LOCAL_MS);
		expect(clock.skew()).toBeNull();
		clock.stop();
	});
});

describe('cluster clock - consistent()', () => {
	it('anchors on the Redis reference (local wall minus skew)', async () => {
		pinLocalClock(LOCAL_MS);
		const clock = createClusterClock(
			fakeClient(async () => timeReplyFor(LOCAL_MS - 300)),
			{ samples: 1, immediate: false }
		);
		await clock.sample();
		await clock.stop();
		expect(clock.consistent()).toBe(LOCAL_MS - 300);
		expect(clock.ready()).toBe(true);
	});

	it('never regresses: a skew step backward holds the last returned value', async () => {
		pinLocalClock(LOCAL_MS);
		let redisAt = LOCAL_MS + 300; // redis ahead: consistent = L + 300
		const clock = createClusterClock(
			fakeClient(async () => timeReplyFor(redisAt)),
			{ samples: 1, immediate: false }
		);
		await clock.sample();
		expect(clock.consistent()).toBe(LOCAL_MS + 300);

		// The reference jumps back (e.g. a different cluster node answers):
		// the raw reading would regress by 800ms; the clamp holds.
		redisAt = LOCAL_MS - 500;
		await clock.sample();
		await clock.stop();
		expect(clock.consistent()).toBe(LOCAL_MS + 300);
	});
});

describe('cluster clock - thresholds and drift', () => {
	it('fires onWarn in the warn band and onTrip past the trip threshold', async () => {
		pinLocalClock(LOCAL_MS);
		const events = [];
		let redisAt = LOCAL_MS - 250; // |skew| 250: warn band (100..500)
		const clock = createClusterClock(
			fakeClient(async () => timeReplyFor(redisAt)),
			{
				samples: 1, immediate: false,
				onWarn: (ms) => events.push(['warn', ms]),
				onTrip: (ms) => events.push(['trip', ms])
			}
		);
		await clock.sample();
		expect(clock.tripped()).toBe(false);

		redisAt = LOCAL_MS - 600; // |skew| 600: tripped
		await clock.sample();
		await clock.stop();
		expect(events).toEqual([['warn', 250], ['trip', 600]]);
		expect(clock.tripped()).toBe(true);
	});

	it('reports max pairwise source disagreement as drift and fires onDrift', async () => {
		pinLocalClock(LOCAL_MS);
		const drifts = [];
		const metrics = createMetrics();
		// redis agrees with local (skew 0), ntp is 400ms behind local:
		// pairwise = {|0|, |400|, |0-400|} -> drift 400.
		const clock = createClusterClock(
			fakeClient(async () => timeReplyFor(LOCAL_MS)),
			{ samples: 1, immediate: false, ntp: fakeNtp(LOCAL_MS - 400), metrics, onDrift: (d) => drifts.push(d) }
		);
		await clock.sample();
		await clock.stop();
		expect(clock.drift()).toBe(400);
		expect(drifts).toEqual([{ driftMs: 400, sources: { redis: 0, ntp: 400 } }]);
		expect(metrics.serialize()).toContain('platform_clock_drift_ms 400');
	});

	it('a failed NTP read drops the source from the median and reports the error', async () => {
		pinLocalClock(LOCAL_MS);
		const errors = [];
		let ntpValue = LOCAL_MS - 300;
		const ntp = { read: async () => { if (ntpValue instanceof Error) throw ntpValue; return ntpValue; } };
		const clock = createClusterClock(
			fakeClient(async () => timeReplyFor(LOCAL_MS - 300)),
			{ samples: 1, immediate: false, ntp, onError: (e) => errors.push(e.message) }
		);
		await clock.sample();
		expect(clock.now()).toBe(LOCAL_MS - 300); // 3-source median

		ntpValue = new Error('ntp down');
		const sink = captureRegistered();
		try {
			await clock.sample();
		} finally {
			sink.stop();
		}
		await clock.stop();
		// Back to the 2-source midpoint - the dead source no longer votes.
		expect(clock.now()).toBe(LOCAL_MS - 150);
		expect(errors).toEqual(['ntp down']);
		expect(sink.ids()).toEqual([EXTENSIONS_ERROR_IDS.CLOCK_NTP_SAMPLE]);
	});

	it('a failed Redis round keeps the last good state and reports the error', async () => {
		pinLocalClock(LOCAL_MS);
		const errors = [];
		let fail = false;
		const clock = createClusterClock(
			fakeClient(async () => {
				if (fail) throw new Error('redis down');
				return timeReplyFor(LOCAL_MS - 300);
			}),
			{ samples: 1, immediate: false, onError: (e) => errors.push(e.message) }
		);
		await clock.sample();
		fail = true;
		const sink = captureRegistered();
		let second;
		try {
			second = await clock.sample();
		} finally {
			sink.stop();
		}
		await clock.stop();
		expect(second).toBeNull();
		expect(clock.skew()).toBe(300);
		expect(errors).toEqual(['redis down']);
		expect(sink.ids()).toEqual([EXTENSIONS_ERROR_IDS.CLOCK_SAMPLE]);
	});
});

describe('cluster clock - leader stamping', () => {
	it('the leader stamps from its own fused clock and publishes its offset', async () => {
		pinLocalClock(LOCAL_MS);
		const sets = [];
		const clock = createClusterClock(
			fakeClient(async () => timeReplyFor(LOCAL_MS - 300), {
				set: async (...args) => { sets.push(args); return 'OK'; }
			}),
			{ samples: 1, immediate: false, leader: { isLeader: () => true }, leaderTtlMs: 90_000 }
		);
		await clock.sample();
		await clock.stop();

		// stamp = own fused clock (median of local, redis-corrected).
		expect(clock.stamp()).toBe(LOCAL_MS - 150);
		// Published offset o = fused - redisEstimate = (L-150) - (L-300) = 150,
		// keyed under the leader key with a PX freshness bound.
		expect(sets).toHaveLength(1);
		const [key, payload, px, ttl] = sets[0];
		expect(key).toBe('clock:leader-offset');
		expect(JSON.parse(payload)).toEqual({ o: 150 });
		expect(px).toBe('PX');
		expect(ttl).toBe(90_000);
	});

	it('a follower reproduces the leader clock through the shared reference', async () => {
		pinLocalClock(LOCAL_MS);
		const clock = createClusterClock(
			fakeClient(async () => timeReplyFor(LOCAL_MS - 300), {
				get: async () => JSON.stringify({ o: 500 })
			}),
			{ samples: 1, immediate: false, leader: { isLeader: () => false } }
		);
		await clock.sample();
		await clock.stop();

		// stamp = own redis-corrected reading + leader offset = (L-300) + 500.
		expect(clock.stamp()).toBe(LOCAL_MS + 200);
	});

	it('a follower with a stale leader cache falls back to consistent()', async () => {
		pinLocalClock(LOCAL_MS);
		const clock = createClusterClock(
			fakeClient(async () => timeReplyFor(LOCAL_MS - 300), {
				get: async () => JSON.stringify({ o: 500 })
			}),
			{ samples: 1, immediate: false, intervalMs: 900, leader: { isLeader: () => false }, leaderTtlMs: 1_000 }
		);
		await clock.sample();
		await clock.stop();
		expect(clock.stamp()).toBe(LOCAL_MS + 200); // fresh cache

		// The offset expires by the monotonic clock. Moving the wall clock
		// forward neither expires it nor moves the stamp.
		pinLocalClock(LOCAL_MS + 5_000, LOCAL_MS + 100);
		expect(clock.stamp()).toBe(LOCAL_MS + 100 + 200);
		pinLocalClock(LOCAL_MS + 6_000, LOCAL_MS + 1_001);
		expect(clock.stamp()).toBe(LOCAL_MS + 1_001 - 300);
	});

	it.each([
		['true', async () => true],
		['false', async () => false],
		['a rejection', async () => { throw new Error('no answer'); }]
	])('an isLeader() that returns a promise of %s counts as no and is reported once', async (_label, isLeader) => {
		pinLocalClock(LOCAL_MS);
		const sets = [];
		const clock = createClusterClock(
			fakeClient(async () => timeReplyFor(LOCAL_MS - 300), {
				set: async (...args) => { sets.push(args); return 'OK'; },
				get: async () => JSON.stringify({ o: 500 })
			}),
			{ samples: 1, immediate: false, leader: { isLeader } }
		);
		const sink = captureRegistered();
		try {
			await clock.sample();
			await clock.sample();
			await clock.stop();
			expect(clock.stamp()).toBe(LOCAL_MS - 300 + 500);
			expect(sets).toEqual([]);
			expect(sink.ids()).toEqual([EXTENSIONS_ERROR_IDS.CLOCK_LEADER_PROMISE]);
		} finally {
			sink.stop();
		}
	});

	it('without a leader option stamp() equals consistent()', async () => {
		pinLocalClock(LOCAL_MS);
		const clock = createClusterClock(
			fakeClient(async () => timeReplyFor(LOCAL_MS - 300)),
			{ samples: 1, immediate: false }
		);
		await clock.sample();
		await clock.stop();
		expect(clock.stamp()).toBe(clock.consistent());
	});

	it('a leader read/write failure is reported but never fails the round', async () => {
		pinLocalClock(LOCAL_MS);
		const errors = [];
		const clock = createClusterClock(
			fakeClient(async () => timeReplyFor(LOCAL_MS - 300), {
				set: async () => { throw new Error('set failed'); }
			}),
			{ samples: 1, immediate: false, leader: { isLeader: () => true }, onError: (e) => errors.push(e.message) }
		);
		const sink = captureRegistered();
		let skew;
		try {
			skew = await clock.sample();
		} finally {
			sink.stop();
		}
		await clock.stop();
		expect(skew).toBe(300);
		expect(errors).toEqual(['set failed']);
		expect(sink.ids()).toEqual([EXTENSIONS_ERROR_IDS.CLOCK_LEADER_OFFSET]);
	});

	it('a follower whose leader-offset read fails reports it and keeps the round', async () => {
		pinLocalClock(LOCAL_MS);
		const clock = createClusterClock(
			fakeClient(async () => timeReplyFor(LOCAL_MS - 300), {
				get: async () => { throw new Error('get failed'); }
			}),
			{ samples: 1, immediate: false, leader: { isLeader: () => false } }
		);
		const sink = captureRegistered();
		let skew;
		try {
			skew = await clock.sample();
		} finally {
			sink.stop();
		}
		await clock.stop();
		expect(skew).toBe(300);
		expect(sink.ids()).toEqual([EXTENSIONS_ERROR_IDS.CLOCK_LEADER_OFFSET]);
		expect(sink.records[0].attributes.error.message).toBe('get failed');
	});
});

describe('cluster clock - a jump of the local clock', () => {
	/**
	 * A machine whose wall clock can be set and whose monotonic clock can stand
	 * still. `ms` is the true time. Redis and NTP always know it.
	 */
	function machine({ wallError = 0 } = {}) {
		const host = {
			ms: LOCAL_MS,
			wallError,
			stoodStill: 0,
			timeCalls: 0,
			time: async () => { host.timeCalls++; return timeReplyFor(host.ms); },
			ntp: { read: async () => host.ms }
		};
		setRuntimeEnv({
			clock: {
				wallEpoch: () => host.ms + host.wallError,
				monotonic: () => host.ms - 7_000_000 - host.stoodStill
			}
		}, { force: true });
		return host;
	}

	const errors = (clock, host) => [clock.now(), clock.consistent(), clock.stamp()].map((v) => v - host.ms);

	/** Let a round against the in-memory Redis finish. */
	async function settle() {
		for (let i = 0; i < 50; i++) await Promise.resolve();
	}

	const roles = {
		'without a leader': {},
		'on the leader': { leader: { isLeader: () => true } },
		'on a follower': { leader: { isLeader: () => false } }
	};

	const jumps = Object.keys(roles).flatMap((role) => [
		[role, 'ahead by 20 s', 0, 20_000],
		[role, 'back by 20 s', 0, -20_000],
		[role, 'from 20 s behind to the right time', -20_000, 0],
		[role, 'from 20 s ahead to the right time', 20_000, 0]
	]);

	it.each(jumps)('%s no reading moves when the wall clock is set %s', async (role, _label, before, after) => {
		const host = machine({ wallError: before });
		const clock = createClusterClock(
			fakeClient(host.time, { set: async () => 'OK', get: async () => JSON.stringify({ o: 0 }) }),
			{ samples: 1, immediate: false, ntp: host.ntp, ...roles[role] }
		);
		await clock.sample();
		expect(errors(clock, host)).toEqual([0, 0, 0]);

		host.wallError = after;
		for (let i = 0; i < 40; i++) {
			host.ms += 1;
			expect(errors(clock, host)).toEqual([0, 0, 0]);
			await settle();
		}
		await clock.stop();
	});

	it('the time a request takes is not added to the readings', async () => {
		// With the wall clock far ahead, now() is the later one of Redis and NTP.
		const host = machine({ wallError: 20_000 });
		// The answer is written halfway through a round trip of 20 ms.
		const roundTrip = (read) => async () => {
			host.ms += 10;
			const answer = await read();
			host.ms += 10;
			return answer;
		};
		const clock = createClusterClock(
			fakeClient(roundTrip(host.time)),
			{ samples: 3, immediate: false, ntp: { read: roundTrip(host.ntp.read) } }
		);
		await clock.sample();
		expect(errors(clock, host)).toEqual([0, 0, 0]);
		await clock.stop();
	});

	it('now() goes to the middle while NTP does not answer, and stands still only after a clock that was ahead', async () => {
		for (const [wrongBy, afterwards] of [[20_000, 9_999], [-20_000, 0]]) {
			const host = machine();
			let ntpAnswers = true;
			const clock = createClusterClock(fakeClient(host.time), {
				samples: 1, immediate: false,
				ntp: { read: async () => { if (!ntpAnswers) throw new Error('ntp down'); return host.ms; } }
			});
			await clock.sample();
			ntpAnswers = false;
			host.wallError = wrongBy;
			const sink = captureRegistered();
			try {
				expect(errors(clock, host)).toEqual([0, 0, 0]);
				await settle();
				host.ms += 10_000;
				expect(errors(clock, host)).toEqual([wrongBy / 2, 0, 0]);
				host.wallError = 0;
				host.ms += 1;
				expect(errors(clock, host)).toEqual([afterwards, 0, 0]);
				await settle();
			} finally {
				sink.stop();
			}
			ntpAnswers = true;
			await clock.sample();
			host.wallError = 20_000;
			host.ms += 10_000;
			expect(errors(clock, host)).toEqual([0, 0, 0]);
			await clock.stop();
		}
	});

	it('without NTP now() goes to the middle and consistent() stays', async () => {
		const host = machine();
		const clock = createClusterClock(fakeClient(host.time), { samples: 1, immediate: false });
		await clock.sample();
		host.wallError = 20_000;
		expect(errors(clock, host)).toEqual([10_000, 0, 0]);
		await clock.stop();
	});

	it('a leader and a follower on another machine agree before and after the leader clock is set', async () => {
		const host = machine();
		const store = new Map();
		const redisCommands = {
			set: async (key, value) => { store.set(key, value); return 'OK'; },
			get: async (key) => store.get(key) ?? null
		};
		const options = { samples: 1, immediate: false, ntp: host.ntp };
		const leader = createClusterClock(fakeClient(host.time, redisCommands), { ...options, leader: { isLeader: () => true } });
		const follower = createClusterClock(fakeClient(host.time, redisCommands), { ...options, leader: { isLeader: () => false } });
		await leader.sample();
		await follower.sample();
		const stamps = () => {
			// The wall clock is wrong on the machine of the leader only.
			const wrongBy = host.wallError;
			const fromLeader = leader.stamp();
			host.wallError = 0;
			const fromFollower = follower.stamp();
			host.wallError = wrongBy;
			return [fromLeader - host.ms, fromFollower - host.ms];
		};
		expect(stamps()).toEqual([0, 0]);
		for (const wrongBy of [20_000, -20_000]) {
			host.ms += 10;
			host.wallError = wrongBy;
			expect(stamps()).toEqual([0, 0]);
			await settle();
			host.wallError = 0;
			await follower.sample();
			host.wallError = wrongBy;
			host.ms += 10;
			expect(stamps()).toEqual([0, 0]);
		}
		await leader.stop();
		await follower.stop();
	});

	it.each([['now'], ['consistent'], ['stamp']])('%s() starts one sample when the clocks are 100 ms apart, not at 99', async (reading) => {
		const host = machine();
		const clock = createClusterClock(fakeClient(host.time), { samples: 1, immediate: false });
		await clock.sample();
		for (const apart of [99, -99]) {
			host.wallError = apart;
			clock[reading]();
			expect(host.timeCalls).toBe(1);
		}
		let expected = 1;
		for (const apart of [100, 0, -100]) {
			host.wallError = apart;
			for (let i = 0; i < 500; i++) clock[reading]();
			expect(host.timeCalls).toBe(++expected);
			await settle();
			for (let i = 0; i < 500; i++) clock[reading]();
			expect(host.timeCalls).toBe(expected);
		}
		await clock.stop();
	});

	it.each([
		['refuses', () => Promise.reject(new Error('redis down'))],
		['does not answer', () => new Promise(() => {})]
	])('one jump starts one sample when Redis %s', async (_label, answer) => {
		const host = machine();
		let calls = 0;
		let away = false;
		const clock = createClusterClock(
			fakeClient(() => { calls++; return away ? answer() : host.time(); }),
			{ samples: 1, immediate: false, ntp: host.ntp }
		);
		await clock.sample();
		away = true;
		host.wallError = 20_000;
		const sink = captureRegistered();
		try {
			for (let round = 0; round < 20; round++) {
				host.ms += 1;
				expect(errors(clock, host)).toEqual([0, 0, 0]);
				await settle();
			}
		} finally {
			sink.stop();
		}
		expect(calls).toBe(2);
	});

	it('a jump during a sample starts another one after it', async () => {
		const host = machine();
		let release;
		let calls = 0;
		const clock = createClusterClock(
			fakeClient(async () => {
				if (++calls === 1) await new Promise((resolve) => { release = resolve; });
				return timeReplyFor(host.ms);
			}),
			{ samples: 1, ntp: host.ntp }
		);
		host.ms += 20_000;
		host.stoodStill = 20_000;
		clock.now();
		expect(calls).toBe(1);
		release();
		await settle();
		clock.consistent();
		expect(calls).toBe(2);
		await settle();
		expect(errors(clock, host)).toEqual([0, 0, 0]);
		expect(calls).toBe(2);
		await clock.stop();
	});

	it('an older sample that finishes last does not keep its offsets', async () => {
		const host = machine();
		const answers = [];
		const clock = createClusterClock(
			fakeClient(() => new Promise((resolve) => { answers.push(resolve); })),
			{ samples: 1, immediate: false }
		);
		const older = clock.sample();
		const beforePause = timeReplyFor(host.ms);
		host.ms += 20_000;
		host.stoodStill = 20_000;
		const newer = clock.sample();
		answers[1](timeReplyFor(host.ms));
		await newer;
		answers[0](beforePause);
		await older;
		clock.consistent();
		expect(answers).toHaveLength(3);
		answers[2](timeReplyFor(host.ms));
		await settle();
		expect(clock.consistent()).toBe(host.ms);
		await clock.stop();
	});

	it.each([[true], [false]])('all readings are right after one sample when the monotonic clock stood still (ntp: %s)', async (withNtp) => {
		const host = machine();
		const clock = createClusterClock(
			fakeClient(host.time),
			{ samples: 1, immediate: false, ntp: withNtp ? host.ntp : undefined }
		);
		await clock.sample();
		clock.now();
		host.ms += 20_000;
		host.stoodStill = 20_000;
		clock.now();
		await settle();
		expect(host.timeCalls).toBe(2);
		expect(errors(clock, host)).toEqual([0, 0, 0]);
		host.ms += 5;
		expect(errors(clock, host)).toEqual([0, 0, 0]);
		expect(host.timeCalls).toBe(2);
		await clock.stop();
	});

	it('skew, gauges, callbacks and tripped() still report a wall clock that was set wrong', async () => {
		const host = machine();
		const metrics = createMetrics();
		const events = [];
		const clock = createClusterClock(fakeClient(host.time), {
			samples: 1, immediate: false, ntp: host.ntp, metrics,
			onSample: (ms) => events.push(['sample', ms]),
			onTrip: (ms) => events.push(['trip', ms]),
			onDrift: (d) => events.push(['drift', d])
		});
		await clock.sample();
		expect(clock.tripped()).toBe(false);
		host.wallError = 20_000;
		clock.now();
		await settle();
		expect(clock.skew()).toBe(20_000);
		expect(clock.drift()).toBe(20_000);
		expect(clock.tripped()).toBe(true);
		expect(events).toEqual([
			['sample', 0],
			['sample', 20_000],
			['trip', 20_000],
			['drift', { driftMs: 20_000, sources: { redis: 20_000, ntp: 20_000 } }]
		]);
		expect(metrics.serialize()).toContain('platform_clock_skew_ms 20000');
		expect(metrics.serialize()).toContain('platform_clock_drift_ms 20000');
		await clock.stop();
	});

	it('readings are whole milliseconds and hold when a sample moves them back a little', async () => {
		const host = machine();
		let redisError = 0.4;
		const clock = createClusterClock(
			fakeClient(async () => timeReplyFor(host.ms + redisError)),
			{ samples: 1, immediate: false }
		);
		await clock.sample();
		host.ms += 0.3;
		const before = clock.consistent();
		expect(Number.isInteger(before)).toBe(true);
		expect(Number.isInteger(clock.now())).toBe(true);
		redisError = -3;
		await clock.sample();
		const after = [];
		for (let i = 0; i < 6; i++) {
			after.push(clock.consistent() - before);
			host.ms += 1;
		}
		expect(after).toEqual([0, 0, 0, 0, 1, 2]);
		await clock.stop();
	});

	it('a clock that never sampled or is stopped starts no sample', async () => {
		const host = machine();
		const clock = createClusterClock(fakeClient(host.time), { samples: 1, immediate: false });
		host.wallError = 20_000;
		clock.now();
		clock.consistent();
		expect(host.timeCalls).toBe(0);
		await clock.sample();
		await clock.stop();
		host.wallError = 0;
		clock.now();
		await settle();
		expect(host.timeCalls).toBe(1);
	});
});

describe('cluster clock - platform attachment', () => {
	it('attachClusterClock exposes the clusterClock convention', async () => {
		pinLocalClock(LOCAL_MS);
		const clock = createClusterClock(
			fakeClient(async () => timeReplyFor(LOCAL_MS - 300)),
			{ samples: 1, immediate: false }
		);
		await clock.sample();
		const platform = {};
		attachClusterClock(platform, clock);
		expect(platform.clusterClock.now()).toBe(LOCAL_MS - 150);
		expect(platform.clusterClock.consistent()).toBe(LOCAL_MS - 300);
		expect(platform.clusterClock.stamp()).toBe(LOCAL_MS - 300);
		expect(platform.clusterClock.ready()).toBe(true);
		expect(platform.clusterClock.tripped()).toBe(false);
		await clock.stop();
	});

	it('validates its arguments', () => {
		expect(() => attachClusterClock(null, { now: () => 1, stamp: () => 1 })).toThrow('platform');
		expect(() => attachClusterClock({}, {})).toThrow('clock');
	});
});

describe('cluster clock - lifecycle', () => {
	it('immediate: true takes the startup sample; stop() is idempotent', async () => {
		pinLocalClock(LOCAL_MS);
		let calls = 0;
		const clock = createClusterClock(
			fakeClient(async () => { calls++; return timeReplyFor(LOCAL_MS - 250); }),
			{ samples: 1 }
		);
		await clock.stop();
		await clock.stop();
		expect(calls).toBe(1);
		expect(clock.ready()).toBe(true);
		expect(clock.skew()).toBe(250);
	});
});
