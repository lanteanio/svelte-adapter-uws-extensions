import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { createGroup } from '../../src/redis/groups.js';
import { createDistributedSession } from '../../src/redis/session.js';
import { createCursor } from '../../src/redis/cursor.js';
import { createPresence } from '../../src/redis/presence.js';
import { createTopicBroadcast } from '../../src/redis/topic-broadcast.js';
import { createConnectionRegistry } from '../../src/redis/registry.js';
import { createCrdtCluster } from '../../src/redis/crdt.js';
import { createSmoothCluster } from '../../src/redis/smooth-cluster.js';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { createReplay } from '../../src/redis/replay.js';
import { createReplay as createPgReplay } from '../../src/postgres/replay.js';
import { createIdempotencyStore } from '../../src/postgres/idempotency.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPgClient } from '../helpers/mock-pg.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs, subscribedWs } from '../helpers/mock-ws.js';
import { stubReplicatedConnections } from '../helpers/replicated-connections.js';

// A healthy breaker accepts concurrent admissions. Count each operation's
// settlements, including explicit probe releases, before teardown can hide
// a missing verdict. Report the first unbalanced public call.
describe('breaker admission settlement', () => {
	let client, breaker, platform, ws, admissions, releases, cleanup;

	beforeEach(() => {
		vi.useFakeTimers();
		client = mockRedisClient('settlement:');
		platform = mockPlatform();
		ws = mockWs({ id: 'alice' });
		cleanup = [];
		admissions = releases = 0;
		breaker = createCircuitBreaker();
		const guard = breaker.guard;
		breaker.guard = key => {
			const release = guard(key);
			admissions++;
			return () => { releases++; release(); };
		};
		vi.spyOn(breaker, 'success');
		vi.spyOn(breaker, 'failure');
	});

	afterEach(async () => {
		try {
			for (const close of cleanup) await close();
		} finally {
			breaker.destroy();
			vi.useRealTimers();
		}
	});

	async function check(action) {
		const before = admissions;
		await action();
		if (vi.isFakeTimers()) await vi.advanceTimersByTimeAsync(0);
		expect(admissions).toBeGreaterThan(before);
		expect(releases + breaker.success.mock.calls.length + breaker.failure.mock.calls.length).toBe(admissions);
	}

	it.each(['plain', 'user', 'tenant'])('balances %s session reads, edits and erasure', async kind => {
		const options = kind === 'tenant' ? { forgetIdentity: data => ({ tenantId: 't', userId: data.id }) }
			: kind === 'user' ? { forgetUserId: data => data.id } : {};
		const store = createDistributedSession(client, { breaker, ...options });
		await check(() => store.set('token', { id: 'alice' }));
		await check(() => store.get('token'));
		await check(() => store.touch('token'));
		await check(() => store.delete('token'));
		await check(() => store.create({ id: 'alice' }));
		if (kind !== 'plain') await check(() => store.purgeUser('t', 'alice'));
		await check(() => store.clear());
	});

	it('balances group metadata, roster and close operations', async () => {
		const group = createGroup(client, 'room', { breaker });
		cleanup.push(() => group.destroy());
		await check(() => group.getMeta());
		await check(() => group.join(ws, platform));
		await check(() => group.leave(ws, platform));
		await check(() => group.close(platform));
	});

	it('balances presence membership transitions', async () => {
		const presence = createPresence(client, { breaker });
		cleanup.push(() => presence.destroy());
		await check(() => presence.join(ws, 'room', platform));
		await check(() => presence.leave(ws, platform, 'room'));
		await check(() => presence.clear());
	});

	it('balances cursor snapshots and removal', async () => {
		const cursor = createCursor(client, { breaker, snapshotIntervalMs: 0, throttle: 0, topicThrottle: 0 });
		cleanup.push(() => cursor.destroy());
		await check(() => cursor.update(ws, 'room', { x: 1 }, platform));
		await check(() => cursor.list('room'));
		await check(() => cursor.remove(ws, platform, 'room'));
		await check(() => cursor.clear());
	});

	it('balances connection lookup', async () => {
		const registry = createConnectionRegistry(client, { identify: () => 'alice', breaker });
		cleanup.push(() => registry.destroy());
		await check(() => registry.lookup('alice'));
	});

	it('balances CRDT updates', async () => {
		const cluster = createCrdtCluster(client, { breaker });
		cleanup.push(() => cluster.destroy());
		await check(() => cluster.relayUpdate('board', 'room', new Uint8Array([1])));
	});

	it('balances smooth relays', async () => {
		const cluster = createSmoothCluster(client, { breaker });
		cleanup.push(() => cluster.destroy());
		await check(() => cluster.relayCommand('__smooth:room', 'member', cluster.instanceId, []));
	});

	it.each([['standard', createPubSubBus], ['sharded', createShardedBus]])('balances %s activation and relay', async (_, make) => {
		const bus = make(client, { breaker });
		cleanup.push(() => bus.deactivate());
		await check(() => bus.activate(platform));
		if (bus.follow) await check(() => bus.follow('room'));
		await check(() => bus.wrap(platform).publish('room', 'message', 1));
	});

	it('balances topic broadcasts across instances', async () => {
		const a = createTopicBroadcast(client, { breaker });
		const b = createTopicBroadcast(client);
		cleanup.push(() => a.destroy(), () => b.destroy());
		a.onRequest(async () => []);
		b.onRequest(async () => []);
		await vi.advanceTimersByTimeAsync(0);
		await check(() => a.broadcast('room', 'ping', null));
	});

	it.each(['stream', 'sortedset'])('balances replicated %s writes and reads', async storage => {
		stubReplicatedConnections(client);
		const replay = createReplay(client, { storage, breaker, durability: 'replicated' });
		cleanup.push(() => replay.destroy());
		const published = replay.publish(platform, 'room', 'event', 1);
		await vi.advanceTimersByTimeAsync(0);
		await published;
		await check(() => replay.replay(subscribedWs('room'), 'room', 0, platform));
	});

	it('balances PostgreSQL replay and idempotency', async () => {
		vi.useRealTimers();
		const pg = mockPgClient();
		const replay = createPgReplay(pg, { breaker, ttlSeconds: 60, cleanupInterval: 0 });
		const store = createIdempotencyStore(pg, { breaker, cleanupInterval: 0 });
		cleanup.push(() => replay.destroy(), () => store.destroy());
		await check(() => replay.publish(platform, 'room', 'event', 1));
		await check(() => store.acquire('one', 60));
	});
});
