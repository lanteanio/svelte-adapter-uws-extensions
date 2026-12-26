import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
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
	function setup(renew) {
		const losses = createReplayLosses(renew, new Map());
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

	it('remembers 8192 topics', async () => {
		const store = setup(async () => 1), platform = mockPlatform();
		for (let i = 0; i < 8200; i++) await store.publish(platform, 'room' + i, 'add', 1);
		await wait(12_000);
		expect(gaps(platform)).toHaveLength(8192);
	});
});
