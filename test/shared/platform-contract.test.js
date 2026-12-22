import { afterEach, describe, expect, it, vi } from 'vitest';
import { createTestServer } from 'svelte-adapter-uws/testing';
import {
	definePlatformContract,
	INVALID_PLATFORM_CONTRACT,
	PLATFORM_ACTIVATION_FAILED,
	TEST_PLATFORM_CONTRACT
} from 'svelte-adapter-uws/platform-contract';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { createPublishRateAggregator } from '../../src/redis/publish-rate.js';
import { createNotifyBridge } from '../../src/postgres/notify.js';
import { EXTENSIONS_ERROR_IDS } from '../../src/error-registry.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPgClient } from '../helpers/mock-pg.js';
import { mockPlatform, mockPlatformContractWithout } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';
import { captureRegistered } from '../helpers/diagnostic-line.js';

let uWS;
try { uWS = (await import('svelte-adapter-uws/internal/native')).default; } catch { uWS = null; }
if (!uWS && process.env.REQUIRE_UWS === '1') throw new Error('uWebSockets.js is required');
const describeUWS = uWS ? describe : describe.skip;

const cleanups = [];
afterEach(async () => {
	for (const fn of cleanups.splice(0).reverse()) await fn();
});

describe('platform capability activation contracts', () => {
	it('rejects an invalid platformContract at construction before any backend work', () => {
		const redis = mockRedisClient('pc-invalid:');
		const pg = mockPgClient();
		const bad = { schemaVersion: 2, adapter: 'bad', members: {} };

		for (const create of [
			() => createPubSubBus(redis, { platformContract: bad }),
			() => createShardedBus(redis, { platformContract: bad }),
			() => createPublishRateAggregator(redis, { platformContract: bad }),
			() => createNotifyBridge(pg, { channel: 'events', platformContract: bad })
		]) {
			expect(create).toThrow(TypeError);
			try { create(); } catch (err) {
				expect(err.code).toBe(INVALID_PLATFORM_CONTRACT);
			}
		}
	});

	it('rejects a custom contract missing a required member for each coordinator', () => {
		const redis = mockRedisClient('pc-req:');
		const pg = mockPgClient();
		const noPublish = mockPlatformContractWithout('publish');
		const noSubscribers = mockPlatformContractWithout('subscribers');
		const noPressure = mockPlatformContractWithout('pressure');

		expect(() => createPubSubBus(redis, { platformContract: noPublish })).toThrow(/must declare worker member publish\(\)/);
		expect(() => createShardedBus(redis, { platformContract: noPublish })).toThrow(/must declare worker member publish\(\)/);
		expect(() => createShardedBus(redis, { platformContract: noSubscribers })).toThrow(/must declare worker member subscribers\(\)/);
		expect(() => createNotifyBridge(pg, { channel: 'events', platformContract: noPublish })).toThrow(/must declare worker member publish\(\)/);
		expect(() => createPublishRateAggregator(redis, { platformContract: noPressure })).toThrow(/must declare worker member pressure \(object\)/);
		try { createPubSubBus(redis, { platformContract: noPublish }); } catch (err) {
			expect(err.code).toBe(INVALID_PLATFORM_CONTRACT);
		}
	});

	it('rejects connection-scoped required members and ignores connection-scoped optional lanes', async () => {
		const redis = mockRedisClient('pc-ctx:');
		const pg = mockPgClient();
		const connPublish = definePlatformContract({
			schemaVersion: 1,
			adapter: 'example-conn-publish',
			members: {
				publish: { kind: 'function', context: 'connection' }
			}
		});
		expect(() => createPubSubBus(redis, { platformContract: connPublish })).toThrow(/must declare worker member publish\(\)/);
		expect(() => createNotifyBridge(pg, { channel: 'events', platformContract: connPublish })).toThrow(/must declare worker member publish\(\)/);

		const connBatch = definePlatformContract({
			schemaVersion: 1,
			adapter: 'example-conn-batch',
			members: {
				publish: { kind: 'function', context: 'worker' },
				publishBatched: { kind: 'function', context: 'connection' }
			}
		});
		const published = [];
		const workerOnly = { publish: (...args) => { published.push(args); return true; } };
		const bus = createPubSubBus(redis, { platformContract: connBatch, systemChannel: false });
		cleanups.push(() => bus.deactivate());
		await bus.activate(workerOnly);
		// A peer batch envelope must fall back to individual publish() instead of calling undeclared worker publishBatched().
		await redis.redis.publish('uws:pubsub', JSON.stringify({
			instanceId: 'peer',
			batch: [{ topic: 'chat', event: 'msg', data: 1 }]
		}));
		await vi.waitFor(() => expect(published).toHaveLength(1));
		expect(published[0][0]).toBe('chat');
	});

	it.each([['standard', createPubSubBus], ['sharded', createShardedBus]])('%s bus forwards received messages to the current worker method', (_name, factory) => {
		const worker = mockPlatform();
		const original = worker.deliverReceived = vi.fn();
		const bus = factory(mockRedisClient());
		cleanups.push(() => bus.deactivate());
		const wrapped = bus.wrap(worker);
		const receive = wrapped.deliverReceived;
		const options = { seq: 12 };
		const result = {};
		worker.deliverReceived = vi.fn(function () {
			expect(this).toBe(worker);
			return result;
		});
		expect(receive('chat', 'message', 42, options)).toBe(result);
		expect(worker.deliverReceived).toHaveBeenCalledWith('chat', 'message', 42, options);
		expect(original).not.toHaveBeenCalled();

		const fallback = factory(mockRedisClient(), { platformContract: mockPlatformContractWithout('deliverReceived') });
		cleanups.push(() => fallback.deactivate());
		expect(fallback.wrap(worker).deliverReceived).toBeUndefined();
	});

	// The default contract is the installed adapter's own, so a member it adds
	// fails here until the wrap forwards it.
	it.each([['standard', createPubSubBus], ['sharded', createShardedBus]])('activates a platform wrapped by the %s bus', async (_name, factory) => {
		const wrapped = factory(mockRedisClient('pc-wrapped:')).wrap(mockPlatform());
		const bridge = createNotifyBridge(mockPgClient(), { channel: 'events', autoReconnect: false });
		cleanups.push(() => bridge.deactivate());
		await expect(bridge.activate(wrapped)).resolves.toBeUndefined();
	});

	it('delivers remote messages through the declared receive method', async () => {
		const redis = mockRedisClient('pc-received:');
		const fn = { kind: 'function', context: 'worker' };
		const platformContract = definePlatformContract({
			schemaVersion: 1, adapter: 'external-receiver',
			members: { publish: fn, deliverReceived: fn }
		});
		const worker = { publish: vi.fn(), deliverReceived: vi.fn() };
		const bus = createPubSubBus(redis, { platformContract, systemChannel: false });
		cleanups.push(() => bus.deactivate());
		await bus.activate(worker);
		await redis.redis.publish('uws:pubsub', JSON.stringify({
			instanceId: 'peer', topic: 'chat', event: 'msg', data: 1, s: 7
		}));
		await vi.waitFor(() => expect(worker.deliverReceived).toHaveBeenCalledWith(
			'chat', 'msg', 1, expect.objectContaining({ seq: 7 })
		));
		expect(worker.publish).not.toHaveBeenCalled();
	});

	it('treats platformContract: null as the default production contract', async () => {
		const client = mockRedisClient('pc-null:');
		const platform = mockPlatform();
		delete platform.publishWire;
		const bus = createPubSubBus(client, { platformContract: null });
		cleanups.push(() => bus.deactivate());
		await expect(bus.activate(platform)).rejects.toMatchObject({
			code: PLATFORM_ACTIVATION_FAILED,
			adapter: 'svelte-adapter-uws'
		});
	});

	it('createPubSubBus rejects an incomplete uWS platform before opening its Redis subscriber', async () => {
		const client = mockRedisClient('pc-pubsub:');
		const platform = mockPlatform();
		delete platform.publishBatched;
		delete platform.publishWire;
		const duplicate = vi.spyOn(client, 'duplicate');
		const bus = createPubSubBus(client);
		cleanups.push(() => bus.deactivate());

		await expect(bus.activate(platform)).rejects.toMatchObject({
			code: PLATFORM_ACTIVATION_FAILED,
			adapter: 'svelte-adapter-uws',
			context: 'worker',
			failures: [
				{ member: 'publishBatched', problem: 'missing', expected: 'function' },
				{ member: 'publishWire', problem: 'missing', expected: 'function' }
			]
		});
		expect(duplicate).not.toHaveBeenCalled();
	});

	it('createShardedBus rejects an incomplete uWS platform before opening its Redis subscriber', async () => {
		const client = mockRedisClient('pc-sharded:');
		const platform = mockPlatform();
		delete platform.publishBatched;
		delete platform.sendCoalesced;
		const duplicate = vi.spyOn(client, 'duplicate');
		const bus = createShardedBus(client);
		cleanups.push(() => bus.deactivate());

		await expect(bus.activate(platform)).rejects.toMatchObject({
			code: PLATFORM_ACTIVATION_FAILED,
			adapter: 'svelte-adapter-uws',
			context: 'worker',
			failures: [
				{ member: 'publishBatched', problem: 'missing', expected: 'function' },
				{ member: 'sendCoalesced', problem: 'missing', expected: 'function' }
			]
		});
		expect(duplicate).not.toHaveBeenCalled();
	});

	it('createNotifyBridge rejects an incomplete uWS platform before opening its Postgres LISTEN session', async () => {
		const client = mockPgClient();
		const platform = mockPlatform();
		delete platform.publish;
		const createClient = vi.spyOn(client, 'createClient');
		const bridge = createNotifyBridge(client, { channel: 'events', autoReconnect: false });
		cleanups.push(() => bridge.deactivate());

		await expect(bridge.activate(platform)).rejects.toMatchObject({
			code: PLATFORM_ACTIVATION_FAILED,
			adapter: 'svelte-adapter-uws',
			context: 'worker',
			failures: [{ member: 'publish', problem: 'missing', expected: 'function' }]
		});
		expect(createClient).not.toHaveBeenCalled();
	});

	it('createPublishRateAggregator rejects an incomplete uWS platform before opening its Redis subscriber', async () => {
		const client = mockRedisClient('pc-rate:');
		const platform = mockPlatform();
		delete platform.pressure;
		const duplicate = vi.spyOn(client, 'duplicate');
		const agg = createPublishRateAggregator(client);
		cleanups.push(() => agg.deactivate());

		await expect(agg.activate(platform)).rejects.toMatchObject({
			code: PLATFORM_ACTIVATION_FAILED,
			adapter: 'svelte-adapter-uws',
			context: 'worker',
			failures: [{ member: 'pressure', problem: 'missing', expected: 'object' }]
		});
		expect(duplicate).not.toHaveBeenCalled();
	});

	it('pubsub.hooks.open reports PLATFORM_ACTIVATION_FAILED once and leaves the connection open', async () => {
		const client = mockRedisClient('pc-open:');
		const platform = mockPlatform();
		delete platform.publishWire;
		const bus = createPubSubBus(client);
		cleanups.push(() => bus.deactivate());
		const cap = captureRegistered();
		cleanups.push(() => cap.stop());

		await expect(bus.hooks.open(mockWs(), { platform })).resolves.toBeUndefined();
		await expect(bus.hooks.open(mockWs(), { platform })).resolves.toBeUndefined();
		expect(cap.ids()).toEqual([EXTENSIONS_ERROR_IDS.PUBSUB_ACTIVATION]);
		expect(cap.records[0].attributes.error.code).toBe(PLATFORM_ACTIVATION_FAILED);

		// Deactivating resets the report-once latch so a later bad open reports again.
		await bus.deactivate();
		await expect(bus.hooks.open(mockWs(), { platform })).resolves.toBeUndefined();
		expect(cap.ids()).toEqual([EXTENSIONS_ERROR_IDS.PUBSUB_ACTIVATION, EXTENSIONS_ERROR_IDS.PUBSUB_ACTIVATION]);

		// Activating with a valid platform also resets the latch for any later bad platform.
		await bus.activate(mockPlatform());
		await expect(bus.hooks.open(mockWs(), { platform })).resolves.toBeUndefined();
		expect(cap.ids()).toHaveLength(3);
	});

	it('rejects re-activating an active coordinator with a broken platform without clobbering activePlatform', async () => {
		const client = mockRedisClient('pc-reactivate:');
		const good = mockPlatform();
		good.pressure.topPublishers = [{ topic: 'room', messagesPerSec: 10, bytesPerSec: 100 }];
		const bad = mockPlatform();
		delete bad.pressure;
		const agg = createPublishRateAggregator(client);
		cleanups.push(() => agg.deactivate());

		await agg.activate(good);
		await expect(agg.activate(bad)).rejects.toMatchObject({ code: PLATFORM_ACTIVATION_FAILED });
		await expect(agg.activate(null)).rejects.toMatchObject({ code: PLATFORM_ACTIVATION_FAILED });
		expect(agg.topPublishers).toHaveLength(1);
		expect(agg.topPublishers[0].topic).toBe('room');
		expect(agg.rateOf('room')).toBe(10);
	});

	it('createNotifyBridge rejects a bad platform immediately even while deactivate() is pending', async () => {
		const client = mockPgClient();
		let releaseEnd;
		const realCreateClient = client.createClient.bind(client);
		client.createClient = () => {
			const conn = realCreateClient();
			const origEnd = conn.end.bind(conn);
			conn.end = () => new Promise((resolve) => {
				releaseEnd = () => resolve(origEnd());
			});
			return conn;
		};
		const bridge = createNotifyBridge(client, { channel: 'events', autoReconnect: false });
		await bridge.activate(mockPlatform());
		let deactivateDone = false;
		const deactivating = bridge.deactivate().then(() => { deactivateDone = true; });
		const bad = mockPlatform();
		delete bad.publish;
		let settled = false;
		const rejected = bridge.activate(bad).catch((err) => { settled = true; return err; });
		await Promise.resolve();
		await Promise.resolve();
		expect(typeof releaseEnd).toBe('function');
		expect(deactivateDone).toBe(false);
		expect(settled).toBe(true);
		expect(await rejected).toMatchObject({ code: PLATFORM_ACTIVATION_FAILED });
		releaseEnd();
		await deactivating;
		expect(deactivateDone).toBe(true);
	});

	it('accepts a minimal alternate adapter contract declaring only publish for pubsub and notify', async () => {
		const minimalContract = definePlatformContract({
			schemaVersion: 1,
			adapter: 'example-minimal-adapter',
			members: {
				publish: { kind: 'function', context: 'worker' }
			}
		});
		const published = [];
		const minimalPlatform = { publish: (...args) => { published.push(args); return true; } };

		const redis = mockRedisClient('pc-alt:');
		const bus = createPubSubBus(redis, { platformContract: minimalContract, systemChannel: false });
		cleanups.push(() => bus.deactivate());
		await expect(bus.activate(minimalPlatform)).resolves.toBeUndefined();

		const pg = mockPgClient();
		const bridge = createNotifyBridge(pg, { channel: 'events', autoReconnect: false, platformContract: minimalContract });
		cleanups.push(() => bridge.deactivate());
		await expect(bridge.activate(minimalPlatform)).resolves.toBeUndefined();
	});

	describeUWS('against real createTestServer', () => {
		it('rejects createTestServer under default production contract and accepts it under TEST_PLATFORM_CONTRACT', async () => {
			const server = await createTestServer({ handler: {} });
			cleanups.push(() => server.close());

			const redis = mockRedisClient('pc-uws:');
			const pg = mockPgClient();
			const defaultBus = createPubSubBus(redis);
			const defaultSharded = createShardedBus(redis);
			const defaultNotify = createNotifyBridge(pg, { channel: 'events', autoReconnect: false });
			const defaultRate = createPublishRateAggregator(redis);

			for (const coordinator of [defaultBus, defaultSharded, defaultNotify, defaultRate]) {
				await expect(coordinator.activate(server.platform)).rejects.toMatchObject({
					code: PLATFORM_ACTIVATION_FAILED,
					failures: [
						{ member: 'onPressure', problem: 'missing', expected: 'function' },
						{ member: 'onPublishRate', problem: 'missing', expected: 'function' }
					]
				});
			}

			const testBus = createPubSubBus(redis, { platformContract: TEST_PLATFORM_CONTRACT, systemChannel: false });
			const testSharded = createShardedBus(redis, { platformContract: TEST_PLATFORM_CONTRACT });
			const testNotify = createNotifyBridge(pg, { channel: 'events', autoReconnect: false, platformContract: TEST_PLATFORM_CONTRACT });
			const testRate = createPublishRateAggregator(redis, { platformContract: TEST_PLATFORM_CONTRACT });
			cleanups.push(() => testBus.deactivate(), () => testSharded.deactivate(), () => testNotify.deactivate(), () => testRate.deactivate());

			await expect(testBus.activate(server.platform)).resolves.toBeUndefined();
			await expect(testSharded.activate(server.platform)).resolves.toBeUndefined();
			await expect(testNotify.activate(server.platform)).resolves.toBeUndefined();
			await expect(testRate.activate(server.platform)).resolves.toBeUndefined();
		});

		it.each([['standard', createPubSubBus], ['sharded', createShardedBus]])('activates the platform of a running server wrapped by the %s bus', async (_name, factory) => {
			const bus = factory(mockRedisClient('pc-uws-wrapped:'), { platformContract: TEST_PLATFORM_CONTRACT });
			let wrapped;
			const during = [];
			const server = await createTestServer({ handler: { init({ platform }) {
				wrapped = bus.wrap(platform);
				during.push(platform.ready, wrapped.ready);
			} } });
			cleanups.push(() => server.close());
			const bridge = createNotifyBridge(mockPgClient(), { channel: 'events', autoReconnect: false, platformContract: TEST_PLATFORM_CONTRACT });
			cleanups.push(() => bridge.deactivate());
			await expect(bridge.activate(wrapped)).resolves.toBeUndefined();

			// The wrap of an adapter without `ready` has none either.
			const known = Object.hasOwn(TEST_PLATFORM_CONTRACT.members, 'ready');
			expect(during).toEqual(known ? [false, false] : [undefined, undefined]);
			expect(wrapped.ready).toBe(known ? true : undefined);
		});
	});
});
