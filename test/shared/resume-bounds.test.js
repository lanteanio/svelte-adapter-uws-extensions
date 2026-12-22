import { describe, it, expect } from 'vitest';
import { createResumeHook } from '../../src/shared/replay-helpers.js';
import { createLruMap } from '../../src/shared/lru-map.js';
import { MAX_RESUME_TOPICS } from '../../src/shared/caps.js';
import { mockWs } from '../../src/testing/mock-ws.js';
import { mockPlatform } from '../../src/testing/mock-platform.js';
import { EXTENSIONS_ERROR_IDS } from '../../src/error-registry.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { registeredRecord, captureRegistered } from '../helpers/diagnostic-line.js';
import { createReplay } from '../../src/redis/replay.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { mockRedisClient } from '../../src/testing/mock-redis.js';

describe('resume topic bound', () => {
	function hookWithSpies(options = {}) {
		const epochQueries = [];
		const replayed = [];
		const hook = createResumeHook({
			currentEpochs: async (topics) => {
				epochQueries.push(topics);
				return new Map(topics.map((t) => [t, 0]));
			},
			replay: async (_ws, topic) => { replayed.push(topic); return 0; },
			...options
		});
		return { hook, epochQueries, replayed };
	}

	it('caps how many client-presented topics reach the store', async () => {
		const { hook, replayed } = hookWithSpies();
		const lastSeenSeqs = {};
		for (let i = 0; i < MAX_RESUME_TOPICS + 5000; i++) lastSeenSeqs['forged-' + i] = 0;

		await hook(mockWs({ id: 'm' }), { lastSeenSeqs, platform: mockPlatform() });

		// Every accepted topic costs pre-authorization state and a query, so
		// the bound has to be observable in what the store actually saw.
		expect(replayed.length).toBe(MAX_RESUME_TOPICS);
		expect(replayed).toContain('forged-0');
		expect(replayed).not.toContain('forged-' + (MAX_RESUME_TOPICS + 4999));
	});

	it('stops enumerating as soon as the first overflow topic is detected', async () => {
		const target = {};
		for (let i = 0; i < MAX_RESUME_TOPICS + 5000; i++) target['forged-' + i] = 0;
		const lastSeenSeqs = new Proxy(target, {
			getOwnPropertyDescriptor(obj, key) {
				const index = Number(String(key).slice('forged-'.length));
				// The first overflow entry (index == MAX_RESUME_TOPICS) is
				// inspected to detect truncation. Looking at any later entry means
				// the hostile tail is still being scanned after the cap.
				if (index > MAX_RESUME_TOPICS) throw new Error('enumerated beyond resume cap');
				return Reflect.getOwnPropertyDescriptor(obj, key);
			}
		});
		const { hook } = hookWithSpies({ authorize: async () => false });

		await expect(hook(mockWs({ id: 'm' }), {
			lastSeenSeqs,
			platform: mockPlatform()
		})).resolves.toEqual({});
	});

	it('still resumes a normal client in full', async () => {
		const { hook, replayed } = hookWithSpies();
		await hook(mockWs({ id: 'u' }), {
			lastSeenSeqs: { 'room:1': 5, 'room:2': 9 },
			platform: mockPlatform()
		});
		expect(replayed.sort()).toEqual(['room:1', 'room:2']);
	});

	it('bounds concurrent replay calls and settles per topic so one failure keeps other watermarks', async () => {
		let inFlight = 0;
		let peak = 0;
		const hook = createResumeHook({
			currentEpochs: async (topics) => new Map(topics.map((t) => [t, 1])),
			replay: async (_ws, topic) => {
				inFlight++;
				if (inFlight > peak) peak = inFlight;
				try {
					await new Promise((r) => setTimeout(r, 2));
					if (topic === 'room:10') throw new Error('storage timeout');
					return 42;
				} finally {
					inFlight--;
				}
			}
		});
		const lastSeenSeqs = {};
		for (let i = 0; i < 64; i++) lastSeenSeqs['room:' + i] = 1;

		const watermarks = await hook(mockWs({ id: 'u' }), {
			lastSeenSeqs,
			platform: mockPlatform()
		});
		expect(peak).toBeGreaterThan(1);
		expect(peak).toBeLessThanOrEqual(16);
		expect(watermarks['room:0']).toBe(42);
		expect(watermarks['room:63']).toBe(42);
		expect(watermarks['room:10']).toBeUndefined();
		expect(Object.keys(watermarks)).toHaveLength(63);
	});

	describe('failed gap-fill', () => {
		/** @param {(topic: string) => boolean} fails */
		function failingHook(fails, error = Object.assign(new Error('READONLY replica for replay:buf:{room:secret}'), { code: 'READONLY' })) {
			return createResumeHook({
				currentEpochs: async (topics) => new Map(topics.map((t) => [t, 1])),
				replay: async (_ws, topic, seq) => {
					if (fails(topic)) throw error;
					return seq + 3;
				}
			});
		}

		function replayFrames(platform, topic) {
			return platform.sent.filter((s) => s.topic === '__replay:' + topic).map((s) => ({ event: s.event, data: s.data }));
		}

		it('tells the failing topic to rehydrate, keeps sibling watermarks, and reports the failure', async () => {
			const hook = failingHook((topic) => topic === 'room:secret');
			const platform = mockPlatform();
			const cap = captureRegistered();
			let covered;
			try {
				covered = await hook(mockWs({ id: 'u' }), {
					lastSeenSeqs: { 'room:a': 4, 'room:secret': 7, 'room:b': 9 },
					platform,
					reqId: 'r1'
				});
			} finally { cap.stop(); }

			expect({ ...covered }).toEqual({ 'room:a': 7, 'room:b': 12 });
			expect(replayFrames(platform, 'room:secret')).toEqual([{ event: 'end', data: { reqId: 'r1', truncated: true } }]);
			expect(replayFrames(platform, 'room:a')).toEqual([]);
			expect(replayFrames(platform, 'room:b')).toEqual([]);

			expect(cap.ids()).toEqual([EXTENSIONS_ERROR_IDS.RESUME_REPLAY_FAILED]);
			const record = cap.records[0];
			expect(record.attributes).toEqual({
				failed: 1,
				intervalMs: 60000,
				error: { name: 'Error', code: 'READONLY', message: '<redacted>' }
			});
			// The thrown message names the topic key; neither it nor the user may
			// reach the record.
			const text = JSON.stringify(record);
			expect(text).not.toContain('secret');
			expect(text).not.toContain('"u"');
		});

		it('settles every topic when all of them fail, with one report for the request', async () => {
			const hook = failingHook(() => true);
			const platform = mockPlatform();
			const lastSeenSeqs = {};
			for (let i = 0; i < 40; i++) lastSeenSeqs['room:' + i] = 1;
			const cap = captureRegistered();
			let covered;
			try {
				covered = await hook(mockWs({ id: 'u' }), { lastSeenSeqs, platform });
			} finally { cap.stop(); }

			expect(Object.keys(covered)).toEqual([]);
			for (let i = 0; i < 40; i++) {
				expect(replayFrames(platform, 'room:' + i)).toEqual([{ event: 'end', data: { reqId: undefined, truncated: true } }]);
			}
			expect(cap.records).toHaveLength(1);
			expect(cap.records[0].attributes.failed).toBe(40);
		});

		it('keeps settling the other topics when the end frame itself cannot be sent', async () => {
			const hook = failingHook((topic) => topic === 'room:x');
			const platform = mockPlatform();
			const send = platform.send.bind(platform);
			platform.send = (ws, topic, event, data) => {
				if (topic === '__replay:room:x') throw new Error('socket closed');
				return send(ws, topic, event, data);
			};
			const cap = captureRegistered();
			let covered;
			try {
				covered = await hook(mockWs({ id: 'u' }), { lastSeenSeqs: { 'room:x': 1, 'room:y': 2 }, platform });
			} finally { cap.stop(); }
			expect({ ...covered }).toEqual({ 'room:y': 5 });
			expect(cap.ids()).toEqual([EXTENSIONS_ERROR_IDS.RESUME_REPLAY_FAILED]);
		});

		it('reports at most once per interval and counts the failures in between', async () => {
			let elapsed = 0;
			setRuntimeEnv({ clock: { now: () => 1, monotonic: () => elapsed } });
			const cap = captureRegistered();
			try {
				const hook = failingHook((topic) => topic.startsWith('down:'));
				const ctx = () => ({ lastSeenSeqs: { 'down:1': 1, 'down:2': 1, 'up:1': 1 }, platform: mockPlatform() });
				await hook(mockWs(), ctx());
				await hook(mockWs(), ctx());
				await hook(mockWs(), ctx());
				expect(cap.records).toHaveLength(1);
				expect(cap.records[0].attributes.failed).toBe(2);
				elapsed += 60000;
				await hook(mockWs(), ctx());
				expect(cap.records).toHaveLength(2);
				// The two throttled requests' failures plus this one.
				expect(cap.records[1].attributes.failed).toBe(6);
			} finally {
				cap.stop();
				resetRuntimeEnv();
			}
		});

		it('says nothing when every gap-fill succeeds', async () => {
			const hook = failingHook(() => false);
			const cap = captureRegistered();
			try {
				await hook(mockWs({ id: 'u' }), { lastSeenSeqs: { 'room:1': 1 }, platform: mockPlatform() });
			} finally { cap.stop(); }
			expect(cap.records).toEqual([]);
		});

		describe('through the Redis replay store', () => {
			async function storeWithFailingReads(breaker) {
				const client = mockRedisClient();
				const replay = createReplay(client, { breaker });
				await replay.publish(mockPlatform(), 'room', 'msg', { a: 1 });
				await new Promise(resolve => setImmediate(resolve)); // finish seeding before refusing reads
				const err = new Error('READONLY You can\'t write against a read only replica');
				client.redis.eval = () => Promise.reject(err);
				client.redis.evalsha = () => Promise.reject(err);
				return replay;
			}

			it('a failing store read records the breaker failure and still answers the client', async () => {
				const breaker = createCircuitBreaker({ failureThreshold: 1000 });
				const replay = await storeWithFailingReads(breaker);
				const platform = mockPlatform();
				const cap = captureRegistered();
				let covered;
				try {
					covered = await replay.resumeHook()(mockWs({ id: 'u' }), { lastSeenSeqs: { room: 0 }, platform });
				} finally { cap.stop(); breaker.destroy(); }
				expect({ ...covered }).toEqual({});
				expect(breaker.failures).toBe(1);
				expect(replayFrames(platform, 'room')).toEqual([{ event: 'end', data: { reqId: undefined, truncated: true } }]);
				expect(cap.ids()).toEqual([EXTENSIONS_ERROR_IDS.RESUME_REPLAY_FAILED]);
			});

			it('an open breaker answers the client and names CIRCUIT_BROKEN', async () => {
				const breaker = createCircuitBreaker({ failureThreshold: 1 });
				const replay = await storeWithFailingReads(breaker);
				const hook = replay.resumeHook();
				const first = mockPlatform();
				const second = mockPlatform();
				const cap = captureRegistered();
				let elapsed = 0;
				setRuntimeEnv({ clock: { now: () => 1, monotonic: () => elapsed } });
				try {
					await hook(mockWs({ id: 'u' }), { lastSeenSeqs: { room: 0 }, platform: first });
					expect(breaker.state).toBe('broken');
					elapsed += 60000;
					await hook(mockWs({ id: 'u' }), { lastSeenSeqs: { room: 0 }, platform: second });
				} finally {
					cap.stop();
					resetRuntimeEnv();
					breaker.destroy();
				}
				expect(replayFrames(second, 'room')).toEqual([{ event: 'end', data: { reqId: undefined, truncated: true } }]);
				expect(cap.records).toHaveLength(2);
				expect(cap.records[1].attributes.error).toMatchObject({ name: 'CircuitBrokenError', code: 'CIRCUIT_BROKEN' });
			});
		});
	});

	describe('truncation report', () => {
		function overflowing() {
			const lastSeenSeqs = {};
			for (let i = 0; i < MAX_RESUME_TOPICS + 10; i++) lastSeenSeqs['t-' + i] = 0;
			return lastSeenSeqs;
		}

		async function warningsFrom(fn) {
			const seen = [];
			const real = console.warn;
			console.warn = (...args) => seen.push(args.join(' '));
			try { await fn(); } finally { console.warn = real; }
			return seen;
		}

		it('reports a truncated topic set', async () => {
			const { hook } = hookWithSpies();
			const warnings = await warningsFrom(() =>
				hook(mockWs({ id: 'm' }), { lastSeenSeqs: overflowing(), platform: mockPlatform() })
			);
			expect(warnings).toHaveLength(1);
			const record = registeredRecord(warnings[0], EXTENSIONS_ERROR_IDS.RESUME_TOPICS_TRUNCATED);
			expect(record.attributes).toEqual({ accepted: MAX_RESUME_TOPICS, intervalMs: expect.any(Number) });
		});

		it('allows a new warning after the interval while wall time stays fixed', async () => {
			let elapsed = 0;
			setRuntimeEnv({ clock: { now: () => 1, monotonic: () => elapsed } });
			try {
				const { hook } = hookWithSpies({ authorize: async () => false });
				const ctx = { lastSeenSeqs: overflowing(), platform: mockPlatform() };
				const warnings = await warningsFrom(async () => {
					await hook(mockWs(), ctx);
					elapsed += 60000;
					await hook(mockWs(), ctx);
				});
				expect(warnings).toHaveLength(2);
			} finally { resetRuntimeEnv(); }
		});

		it('reports every overflow to metrics even while logs are throttled', async () => {
			let overflows = 0;
			const { hook } = hookWithSpies({
				authorize: async () => false,
				onTruncate: () => { overflows++; }
			});
			const warnings = await warningsFrom(async () => {
				await hook(mockWs({ id: 'm' }), { lastSeenSeqs: overflowing(), platform: mockPlatform() });
				await hook(mockWs({ id: 'm' }), { lastSeenSeqs: overflowing(), platform: mockPlatform() });
			});
			expect(overflows).toBe(2);
			expect(warnings).toHaveLength(1);
		});

		it('throttles a repeated frame rather than amplifying it', async () => {
			const { hook } = hookWithSpies();
			const ws = mockWs({ id: 'm' });
			const warnings = await warningsFrom(async () => {
				for (let i = 0; i < 5; i++) {
					await hook(ws, { lastSeenSeqs: overflowing(), platform: mockPlatform() });
				}
			});
			// Any socket can send this frame at will, so a line per frame is an
			// amplifier of exactly the kind the bound exists to prevent.
			expect(warnings).toHaveLength(1);
		});

		it('does not silence a DIFFERENT store, because the throttle is per hook', async () => {
			// A module-global latch let whichever store warned first mute every
			// other one for the life of the process - and made the behaviour
			// depend on test file order.
			const a = hookWithSpies();
			const b = hookWithSpies();
			const warnings = await warningsFrom(async () => {
				await a.hook(mockWs({ id: 'm' }), { lastSeenSeqs: overflowing(), platform: mockPlatform() });
				await b.hook(mockWs({ id: 'm' }), { lastSeenSeqs: overflowing(), platform: mockPlatform() });
			});
			expect(warnings).toHaveLength(2);
		});

		it('says nothing when the client is within the bound', async () => {
			const { hook } = hookWithSpies();
			const warnings = await warningsFrom(() =>
				hook(mockWs({ id: 'u' }), { lastSeenSeqs: { 'room:1': 1 }, platform: mockPlatform() })
			);
			expect(warnings).toEqual([]);
		});
	});
});

describe('epoch cache bound', () => {
	it('evicts least-recently-used, not first-inserted', () => {
		// Map.set on an existing key updates the value but does NOT move the
		// key, so evicting map.keys().next().value throws out the
		// first-INSERTED entry. Under a spray of fresh topics that is
		// precisely backwards: the hot topics subscribed at boot go first and
		// every forged entry survives.
		const lru = createLruMap(3);
		lru.set('hot', 1);
		lru.set('b', 2);
		lru.set('c', 3);

		lru.get('hot');       // touch: 'hot' is now the most recent
		lru.set('d', 4);      // evicts 'b', the genuinely least-recently-used

		expect(lru.has('hot')).toBe(true);
		expect(lru.has('b')).toBe(false);
		expect(lru.size).toBe(3);
	});

	it('re-setting an existing key refreshes its position', () => {
		const lru = createLruMap(2);
		lru.set('a', 1);
		lru.set('b', 2);
		lru.set('a', 11);
		lru.set('c', 3);
		expect(lru.has('a')).toBe(true);
		expect(lru.has('b')).toBe(false);
		expect(lru.get('a')).toBe(11);
	});

	it('a large map makes room by dropping a small share of its oldest keys', () => {
		const lru = createLruMap(1024);
		for (let i = 0; i < 1024; i++) lru.set('t' + i, i);
		lru.get('t1');
		lru.set('new', 0);
		expect(lru.size).toBe(1021);
		expect(['t0', 't1', 't2', 't3', 't4', 't5', 'new'].filter((key) => lru.has(key))).toEqual(['t1', 't5', 'new']);
	});

	it('never exceeds its bound', () => {
		const lru = createLruMap(50);
		for (let i = 0; i < 5000; i++) lru.set('forged-' + i, i);
		expect(lru.size).toBe(50);
	});

	it('rejects a nonsensical bound instead of silently not bounding', () => {
		expect(() => createLruMap(0)).toThrow();
		expect(() => createLruMap(1.5)).toThrow();
		expect(() => createLruMap(NaN)).toThrow();
	});
});
