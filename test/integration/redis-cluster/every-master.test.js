// Jobs that have to reach every master, while one of them is lost.
import { afterEach, expect, it } from 'vitest';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { createCursor } from '../../../src/redis/cursor.js';
import { createFunctionLibrary } from '../../../src/redis/functions.js';
import { createPresence } from '../../../src/redis/presence.js';
import { createReplay, migrateReplayToStream } from '../../../src/redis/replay.js';
import { createDistributedSession } from '../../../src/redis/session.js';
import { keySlot } from '../../../src/shared/cluster.js';
import { createForgetStore } from '../../../src/shared/forget-store.js';
import { scanKeys } from '../../../src/shared/redis-scan.js';
import { clusterClient } from '../helpers/cluster-client.js';
import { hashFieldTtl, shardedPubsub as redisFunctions } from '../helpers/capabilities.js';
import { address, promote, replicatedRange } from '../helpers/cluster-failover.js';
import { outageProxy } from '../helpers/outage-proxy.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { mockWs } from '../../helpers/mock-ws.js';

const natMap = JSON.parse(process.env.INTEGRATION_REDIS_CLUSTER_NAT_MAP);
const topics = Array.from({ length: 12 }, (_, i) => 'room-' + i);
const cleanup = [];
afterEach(async () => { for (const stop of cleanup.splice(0).reverse()) await stop(); });

function wrap(prefix, overrides) {
	const connections = [];
	const open = (options) => {
		const redis = clusterClient({ maxRedirections: 3, ...overrides, ...options });
		redis.on('error', () => {});
		connections.push(redis);
		return redis;
	};
	cleanup.push(() => { for (const redis of connections) redis.disconnect(); });
	return { redis: open(), keyPrefix: prefix, key: k => prefix + k, duplicate: open, quit: async () => {} };
}

/** The stores that find a person's data with a scan, each with 'ann' in every topic. */
async function filled(client, whole) {
	const platform = mockPlatform();
	const replay = createReplay(client, { size: 10, forgetUserId: ({ data }) => data.user });
	const presence = createPresence(client, { key: 'id' });
	const cursors = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, select: ({ id }) => ({ id }) });
	cleanup.push(() => replay.destroy?.(), () => presence.destroy(), () => cursors.destroy());
	const writers = { presence: createPresence(whole, { key: 'id' }), cursors: createCursor(whole, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, select: ({ id }) => ({ id }) }) };
	cleanup.push(() => writers.presence.destroy(), () => writers.cursors.destroy());
	const ws = mockWs({ id: 'ann' });
	for (const topic of topics) {
		await replay.publish(platform, topic, 'said', { user: 'ann' });
		if (hashFieldTtl) await writers.presence.join(ws, topic, platform);
		else {
			// Even a server that refuses new joins can hold rosters from 0.5.
			await expect(writers.presence.join(ws, topic, platform)).rejects.toThrow(/requires Redis 7.4\+ or Valkey 9.0\+/);
			await whole.redis.hset(whole.key('presence:user:' + topic + ':ann'), 'instance', 1);
			await whole.redis.hset(whole.key('presence:topic:' + topic), 'ann', JSON.stringify({ data: { id: 'ann' }, ts: 1 }));
		}
		await writers.cursors.attach(ws, topic, platform);
		writers.cursors.update(ws, topic, { x: 1 }, platform);
	}
	async function roster(topic) {
		if (hashFieldTtl) return writers.presence.list(topic);
		const members = await whole.redis.hkeys(whole.key('presence:topic:' + topic));
		expect(await whole.redis.exists(whole.key('presence:user:' + topic + ':ann'))).toBe(members.length);
		return members;
	}
	const left = {
		replay: async () => (await Promise.all(topics.map(topic => replay.since(topic, 0)))).flat().length,
		presence: async () => (await Promise.all(topics.map(roster))).flat().length,
		cursors: async () => (await Promise.all(topics.map(topic => writers.cursors.list(topic)))).flat().length
	};
	for (const count of Object.values(left)) await expect.poll(count).toBe(topics.length);
	return { stores: { replay, presence, cursors }, left };
}

const LIBRARY = '#!lua name=' + 'everymaster' + "\nredis.register_function('everymaster_v', function() return 1 end)";

it('refuses or completes an erasure while a master is lost, and leaves nothing when repeated after the takeover', async () => {
	const prefix = 'inttest-every-master:' + randomUUID() + ':';
	const admin = clusterClient();
	// The master of a topic, whatever ranges it owns.
	const slot = keySlot('{' + topics[0] + '}');
	const [, , master, replica] = await replicatedRange(admin, slot);
	admin.disconnect();
	// Only this client loses the master.
	const proxy = await outageProxy(natMap[address(master)]);
	cleanup.push(() => proxy.down());
	const client = wrap(prefix, { natMap: { ...natMap, [address(master)]: { host: proxy.host, port: proxy.port } } }), whole = wrap(prefix);
	const { stores, left } = await filled(client, whole);
	await client.redis.set(client.key('session:old'), JSON.stringify({ user: 'ann' }));
	const sessions = createDistributedSession(client, { forgetIdentity: () => ({ tenantId: null, userId: 'ann' }) });
	cleanup.push(() => sessions.destroy?.());
	const library = createFunctionLibrary(client, LIBRARY);
	const owner = topic => client.key('__live-room-owner:@t/acme/' + topic), rooms = createForgetStore({}, { redis: client });
	for (const topic of topics) await whole.redis.hset(owner(topic), 'o', 'ann', 'j:ann', '1', 'j:bob', '2');
	const migrate = () => migrateReplayToStream(client, { size: 10, dryRun: true });

	await Promise.all(client.redis.nodes('master').map(node => node.ping()));
	await Promise.all([once(client.redis, '-node'), proxy.down()]);
	for (const [name, store] of Object.entries(stores)) {
		await expect(store.purgeUser(null, 'ann'), name).rejects.toMatchObject({ code: expect.stringMatching(/ERASURE_INCOMPLETE|CONNECTION_FAILED/) });
	}
	await expect(sessions.purgeUser(null, 'ann')).rejects.toBeInstanceOf(Error);
	await expect(library.load()).rejects.toBeInstanceOf(Error);
	await expect(library.delete()).rejects.toBeInstanceOf(Error);
	await expect(rooms.purgeUser('acme', 'ann')).rejects.toBeInstanceOf(Error);
	await expect(migrate()).rejects.toBeInstanceOf(Error);

	const heir = await promote(replica, slot);
	// Nothing was erased on the other masters.
	await expect.poll(() => migrate().then(({ migrated }) => migrated.map(({ topic }) => topic).sort(), error => error.code), { timeout: 15000 }).toEqual([...topics].sort());
	await rooms.purgeUser('acme', 'ann');
	for (const topic of topics) expect(await whole.redis.hget(owner(topic), 'o')).toBe('bob');
	for (const [name, store] of Object.entries(stores)) {
		await expect.poll(() => store.purgeUser(null, 'ann').then(() => 'done', error => error.code), { timeout: 15000 }).toBe('done');
		expect(await left[name](), name).toBe(0);
	}
	expect(client.redis.slots[slot][0]).toBe(heir);
	const markers = await scanKeys(whole.redis, prefix + '*identity:v1:legacy*');
	for (const key of markers) expect(await whole.redis.get(key)).not.toContain('clean');
	if (!redisFunctions) return expect(library.load()).rejects.toThrow(/requires Redis 7 or newer/);
	await library.load();
	for (const node of whole.redis.nodes('master')) expect(JSON.stringify(await node.function('LIST', 'LIBRARYNAME', 'everymaster'))).toContain('everymaster_v');
	await library.delete();
}, 90000);

it('finds a healthy master whose idle connection was closed', async () => {
	const prefix = 'inttest-idle-master:' + randomUUID() + ':';
	const client = wrap(prefix), whole = wrap(prefix);
	const { stores, left } = await filled(client, whole);
	const others = whole.redis.nodes('master');
	for (const [name, store] of Object.entries(stores)) {
		const masters = client.redis.nodes('master');
		const [victim] = masters;
		const id = await victim.client('ID');
		const same = others.find(({ options }) => options.port === victim.options.port);
		await Promise.all([once(client.redis, '-node'), same.client('KILL', 'ID', id)]);
		expect(client.redis.nodes('master')).toHaveLength(masters.length - 1);
		await store.purgeUser(null, 'ann');
		expect(await left[name](), name).toBe(0);
	}
}, 60000);
