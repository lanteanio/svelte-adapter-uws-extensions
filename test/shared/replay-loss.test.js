import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { EXTENSIONS_ERROR_IDS } from '../../src/error-registry.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { captureRegistered } from '../helpers/diagnostic-line.js';
import { createReplay as createRedisReplay } from '../../src/redis/replay.js';
import { createReplay as createPgReplay } from '../../src/postgres/replay.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';
import { createReplayLosses } from '../../src/shared/replay-loss.js';
import { mockPgClient } from '../helpers/mock-pg.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { mockWs, subscribedWs } from '../helpers/mock-ws.js';
import { gaps, replayLossCases, replayLossRequestCases } from '../helpers/replay-loss.js';

const FIRST_REPORTS = Symbol.for('svelte-adapter-uws-extensions.first-reports.v1');
const wait = ms => vi.advanceTimersByTimeAsync(ms);
beforeEach(() => { vi.useFakeTimers(); setRuntimeEnv({ clock: { now: () => Date.now(), monotonic: () => Date.now() } }); });
afterEach(() => { resetRuntimeEnv(); vi.useRealTimers(); });

const kinds = {
	'Redis sorted set': [mockRedisClient, (client, options) => createRedisReplay(client, options)],
	'Redis stream': [mockRedisClient, (client, options) => createRedisReplay(client, { storage: 'stream', ...options })],
	PostgreSQL: [mockPgClient, (client, options) => createPgReplay(client, { cleanupInterval: 0, ...options })]
};
describe.each(Object.entries(kinds))('events lost by a %s replay store', (kind, [connect, create]) => {
	const stores = [];
	async function open() {
		const client = connect(), breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 3_600_000 });
		const [writer, sender, other] = [{ breaker }, { breaker, localFanoutOnStorageFailure: true }, {}].map(options => create(client, { maxTopics: 3, ...options }));
		stores.push(writer, sender, other);
		return { writer, sender, other, refuse: on => on ? breaker.failure(new Error('store away')) : breaker.reset() };
	}
	afterEach(() => { for (const store of stores.splice(0)) store.destroy(); });

	replayLossCases(open, wait);
	if (kind === 'Redis stream') replayLossRequestCases(open, wait);

	it('sends a returning page to its loader while the topic waits for a new epoch', async () => {
		const { writer, refuse } = await open(), platform = mockPlatform();
		await writer.publish(platform, 'room', 'add', 1);
		const epoch = await writer.currentEpoch('room'), ws = subscribedWs('room');
		await refuse(true);
		await writer.publish(platform, 'room', 'add', 2);
		await refuse(false);
		await writer.resumeHook()(ws, { platform, lastSeenSeqs: { room: 1 }, lastSeenEpochs: { room: epoch } });
		await writer.resumeHook()(ws, { platform, lastSeenSeqs: { room: 1 } });
		await writer.replay(ws, 'room', 1, platform, 7, epoch);
		expect(platform.sent.filter(({ topic }) => topic === '__replay:room').map(({ event }) => event)).toEqual(['rehydrate', 'rehydrate', 'rehydrate']);
	});

	it('leaves the breaker to the calls of the app', async () => {
		const client = connect(), breaker = createCircuitBreaker({ failureThreshold: 3, resetTimeout: 3_600_000 }), platform = mockPlatform();
		const store = create(client, { breaker });
		stores.push(store);
		await store.publish(platform, 'room', 'add', 1);
		// The count of the topics that a store takes once.
		await wait(5000);
		breaker.failure(new Error('another call'));
		await expect(store.publish(platform, 'room', 'add', 1n)).rejects.toMatchObject({ code: 'REPLAY_SERIALIZATION_FAILED' });
		const run = client.redis ? ['evalsha', 'eval'] : ['query'], target = client.redis ?? client;
		const real = run.map(name => target[name]);
		let tries = 0;
		for (const name of run) target[name] = async () => { tries++; throw new Error('READONLY'); };
		await wait(30_000);
		expect(tries).toBeGreaterThan(3);
		expect([breaker.state, breaker.failures]).toEqual(['healthy', 1]);
		run.forEach((name, i) => { target[name] = real[i]; });
		await wait(10_000);
		expect(gaps(platform)).toEqual(['room']);
		expect(breaker.failures).toBe(1);
	});

	it('sends no command beside a publish that succeeds', async () => {
		const { writer } = await open(), platform = mockPlatform();
		for (let i = 0; i < 3; i++) await writer.publish(platform, 'room', 'add', i);
		await wait(30_000);
		expect(vi.getTimerCount()).toBe(0);
		expect(gaps(platform)).toEqual([]);
	});
});

it('marks every topic of a refused batch', async () => {
	const store = createPgReplay(mockPgClient(), { cleanupInterval: 0 }), platform = mockPlatform();
	await expect(store.publishBatch(platform, [{ topic: 'a', event: 'add', data: 1 }, { topic: 'b', event: 'add', data: 1n }])).rejects.toMatchObject({ code: 'REPLAY_SERIALIZATION_FAILED' });
	await wait(2000);
	expect(gaps(platform)).toEqual(['a', 'b']);
	store.destroy();
});

describe('the topics a store owes a new epoch', () => {
	/** @param {(topic: string, lostMs: number, floor: number) => Promise<number | null>} renew */
	function setup(renew, ...limits) {
		const losses = createReplayLosses(renew, new Map(), ...limits);
		return { publish: (platform, topic, event, data, options) => losses.report(platform, topic, options?.seq, { outcome: 'storage-rejected', persisted: false }), destroy: losses.stop };
	}

	it('tells the pages of a topic at most every ten seconds', async () => {
		const store = setup(async () => 1), platform = mockPlatform();
		for (let i = 0; i < 120; i++) { await store.publish(platform, 'room', 'add', i); await wait(500); }
		expect(gaps(platform).length).toBeGreaterThan(4);
		expect(gaps(platform).length).toBeLessThan(8);
	});

	it('tries again after 2, 4 and then every 8 seconds, and stops with the store', async () => {
		const at = [], start = Date.now();
		const store = setup(async () => { at.push(Math.round((Date.now() - start) / 1000)); throw new Error('away'); });
		await store.publish(mockPlatform(), 'room', 'add', 1);
		await wait(40_000);
		expect(at).toEqual([1, 3, 7, 15, 23, 31, 39]);
		store.destroy();
		await wait(60_000);
		expect(at).toHaveLength(7);
		expect(vi.getTimerCount()).toBe(0);
	});

	it('does not hold up a topic behind others that get no answer', async () => {
		const store = setup(topic => topic.startsWith('hangs') ? new Promise(() => {}) : Promise.resolve(1)), platform = mockPlatform();
		for (let i = 0; i < 1000; i++) await store.publish(platform, 'hangs' + i, 'add', 1);
		await store.publish(platform, 'fine', 'add', 1);
		await wait(3000);
		expect(gaps(platform)).toEqual(['fine']);
	});

	it('renews the epoch again for an event lost while it waited for one, and keeps the highest refused number', async () => {
		const calls = [];
		let answer;
		const store = setup((topic, lostMs, floor) => { calls.push([Math.round(lostMs / 1000), floor]); return new Promise(resolve => { answer = resolve; }); }), platform = mockPlatform();
		await store.publish(platform, 'room', 'add', 1, { seq: 40 });
		await store.publish(platform, 'room', 'add', 1, { seq: 30 });
		await wait(2000);
		await store.publish(platform, 'room', 'add', 1, { seq: 50 });
		answer(1);
		await wait(12_000);
		expect(calls).toEqual([[1, 40], [10, 50]]);
	});

	it('tells every server that published to the topic, and once more if a notice failed', async () => {
		const store = setup(async () => 1), first = mockPlatform(), second = mockPlatform();
		let fail = true;
		await store.publish(first, 'room', 'add', 1);
		await store.publish({ ...second, publish(...args) { if (fail) { fail = false; throw new Error('bus'); } return second.publish(...args); } }, 'room', 'add', 1);
		await wait(2000);
		expect([gaps(first), gaps(second)]).toEqual([['room'], []]);
		await wait(12_000);
		expect([gaps(first), gaps(second)]).toEqual([['room'], ['room']]);
	});

	it('tells a topic through the bus if any of its events went there', async () => {
		const store = setup(async () => 1), local = mockPlatform(), other = mockPlatform(), client = mockRedisClient();
		const [bus, peer] = [createPubSubBus(client), createPubSubBus(client)];
		await bus.activate(local);
		await peer.activate(other);
		other.subscribe(mockWs({}), 'room');
		await store.publish(bus.wrap(local), 'room', 'add', 1);
		await store.publish(Object.create(local), 'room', 'add', 1);
		await wait(4000);
		expect([gaps(local), gaps(other)]).toEqual([['room'], ['room']]);
		await bus.deactivate();
		await peer.deactivate();
	});

	it('sends a notice again that the platform refused, also behind a bus', async () => {
		for (const create of [null, createPubSubBus, createShardedBus]) {
			const store = setup(async () => 1), local = mockPlatform(), other = mockPlatform(), client = mockRedisClient();
			const buses = create ? [create(client), create(client)] : [];
			await buses[0]?.activate(local);
			await buses[1]?.activate(other);
			for (const [i, platform] of [local, other].entries()) {
				const ws = mockWs({});
				platform.subscribe(ws, 'room');
				await buses[i]?.hooks?.subscribe?.(ws, 'room', { platform });
			}
			await wait(100);
			const publish = local.publish, end = Date.now() + 5000;
			local.publish = (topic, event, ...rest) => event === '__realtime.gap' && Date.now() < end ? false : publish.call(local, topic, event, ...rest);
			await store.publish(buses[0]?.wrap(local) ?? local, 'room', 'add', 1);
			await wait(4500);
			expect(gaps(local)).toEqual([]);
			await wait(30_000);
			expect([gaps(local), gaps(other)]).toEqual([['room'], create ? ['room'] : []]);
			store.destroy();
			for (const bus of buses) await bus.deactivate();
		}
	});

	it('does not send a notice again that nobody is there for', async () => {
		const store = setup(async () => 1), calls = [];
		await store.publish({ publish: topic => { calls.push(topic); return false; }, subscribers: () => 0 }, 'room', 'add', 1);
		await wait(60_000);
		expect(calls).toEqual(['room']);
	});

	it('asks for a few topics at a time while the store refuses, and for all soon after', async () => {
		let calls = 0, away = true;
		const store = setup(async () => { calls++; if (away) throw new Error('away'); return 1; }), platform = mockPlatform();
		for (let i = 0; i < 8000; i++) await store.publish(platform, 'room' + i, 'add', 1);
		await wait(10_000);
		calls = 0;
		await wait(60_000);
		expect(calls).toBeGreaterThan(200);
		expect(calls).toBeLessThan(1000);
		away = false;
		await wait(12_000);
		expect(new Set(gaps(platform)).size).toBe(8000);
	});

	it('keeps to the limit of tries at once', async () => {
		let open = 0, most = 0;
		const store = setup(() => { most = Math.max(most, ++open); return new Promise(resolve => { setTimeout(() => { open--; resolve(1); }, 2000); }); }, 0, 20), platform = mockPlatform();
		for (let i = 0; i < 100; i++) await store.publish(platform, 'room' + i, 'add', 1);
		await wait(20_000);
		expect(most).toBe(20);
		expect(gaps(platform)).toHaveLength(100);
	});

	it.each([[undefined, 8192], [9000, 9000]])('remembers 8192 topics or as many as the store keeps (maxTopics %s), and says so once past that', async (maxTopics, kept) => {
		delete globalThis[FIRST_REPORTS];
		const sink = captureRegistered();
		try {
			const store = setup(async () => 1, maxTopics), platform = mockPlatform();
			for (let i = 0; i < kept; i++) await store.publish(platform, 'room' + i, 'add', 1);
			expect(sink.ids()).toEqual([]);
			for (let i = 0; i < 8; i++) await store.publish(platform, 'more' + i, 'add', 1);
			expect(sink.ids()).toEqual([EXTENSIONS_ERROR_IDS.REPLAY_LOST_TOPICS_OVER_CAP]);
			expect(sink.records[0].attributes).toEqual({ topics: kept });
			await wait(12_000);
			expect(gaps(platform)).toHaveLength(kept);
		} finally {
			sink.stop();
			delete globalThis[FIRST_REPORTS];
		}
	});
});
