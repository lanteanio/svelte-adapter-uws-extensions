// Jobs that have to reach every master, while slots move and masters change.
import { afterEach, expect, it } from 'vitest';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import Redis from 'ioredis';
import { createFunctionLibrary } from '../../../src/redis/functions.js';
import { createReplay } from '../../../src/redis/replay.js';
import { keySlot } from '../../../src/shared/cluster.js';
import { scanEach, scanKeys } from '../../../src/shared/redis-scan.js';
import { clusterClient, migrateSlotKeys } from '../helpers/cluster-client.js';
import { shardedPubsub as redisFunctions } from '../helpers/capabilities.js';
import { address, promote, replicatedRange } from '../helpers/cluster-failover.js';
import { finishSlotMigration, importSlotKeys } from '../helpers/cluster-reshard.js';
import { outageProxy } from '../helpers/outage-proxy.js';
import { mockPlatform } from '../../helpers/mock-platform.js';

const natMap = JSON.parse(process.env.INTEGRATION_REDIS_CLUSTER_NAT_MAP);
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
/** A client that knows the Cluster as it is now, and sends nothing until the job. */
async function idle(prefix, overrides) {
	const client = wrap(prefix, overrides);
	await client.redis.ping();
	await Promise.all(client.redis.nodes('master').map(node => node.ping()));
	return client;
}
function replayOf(client) {
	const replay = createReplay(client, { size: 10, forgetUserId: ({ data }) => data.user });
	cleanup.push(() => replay.destroy?.());
	return replay;
}
const direct = (row) => {
	const { host, port } = natMap[address(row)], node = new Redis(port, host);
	cleanup.push(() => node.disconnect());
	return node;
};
const LIBRARY = '#!lua name=everymasterreshard\nredis.register_function(\'everymasterreshard_v\', function() return 1 end)';
const loadedOn = async node => JSON.stringify(await node.function('LIST', 'LIBRARYNAME', 'everymasterreshard')).includes('everymasterreshard_v');

it('reaches a shard that joined after the client read the slot map', async () => {
	const prefix = 'inttest-new-shard:' + randomUUID() + ':', topic = 'room', platform = mockPlatform();
	const slot = keySlot('{' + topic + '}'), busy = wrap(prefix);
	const [, , master, replica] = await replicatedRange(busy.redis, slot);
	const nodes = Object.keys(natMap).map(name => { const at = name.lastIndexOf(':'); return direct([name.slice(0, at), name.slice(at + 1)]); });
	const at = row => nodes.find(node => node.options.port === natMap[address(row)].port);
	const source = at(master), joined = at(replica);
	const from = await source.cluster('MYID'), to = await joined.cluster('MYID');
	const flagsOf = async (node, id) => (await node.cluster('NODES')).split('\n').find(line => line.startsWith(id))?.split(' ')[2] ?? '';
	const everyNodeSays = (role) => expect.poll(async () => (await Promise.all(nodes.map(node => flagsOf(node, to)))).map(flags => flags.replace('myself,', '')), { timeout: 30000 }).toEqual(nodes.map(() => role));

	const [, bus] = (await source.cluster('NODES')).match(new RegExp('^' + from + ' \\S+@(\\d+)', 'm'));

	// The replica becomes a master without slots.
	cleanup.push(async () => {
		await expect.poll(() => joined.cluster('REPLICATE', from).catch(error => error.message), { timeout: 20000 }).toBe('OK');
		await everyNodeSays('slave');
		await expect.poll(() => joined.info('replication'), { timeout: 30000 }).toContain('master_link_status:up');
	});
	await joined.cluster('RESET', 'SOFT');
	await joined.cluster('MEET', master[0], master[1], bus);
	const ids = await Promise.all(nodes.map(node => node.cluster('MYID')));
	await expect.poll(async () => {
		const known = await joined.cluster('NODES');
		return ids.filter(id => !new RegExp('^' + id + ' .* connected', 'm').test(known) && id !== to);
	}, { timeout: 30000 }).toEqual([]);
	await everyNodeSays('master');
	await expect.poll(() => joined.cluster('INFO'), { timeout: 20000 }).toContain('cluster_state:ok');

	const writer = replayOf(busy);
	for (let i = 0; i < 3; i++) await writer.publish(platform, topic, 'said', { user: 'ann', i });
	const left = async () => (await writer.since(topic, 0)).length;
	const erasing = replayOf(await idle(prefix)), clearing = replayOf(await idle(prefix)), early = replayOf(await idle(prefix));
	const library = createFunctionLibrary(await idle(prefix), LIBRARY);

	const masters = new Map([[from, source], [to, joined]]);
	for (const node of nodes) if (node !== joined && (await flagsOf(node, await node.cluster('MYID'))).includes('master')) masters.set(await node.cluster('MYID'), node);
	const move = async (a, b, row) => {
		await b[1].cluster('SETSLOT', slot, 'IMPORTING', a[0]);
		await a[1].cluster('SETSLOT', slot, 'MIGRATING', b[0]);
		for (let keys; (keys = await a[1].clusterBuffer('GETKEYSINSLOT', slot, 128)).length;) await migrateSlotKeys(a[1], b[1], { host: row[0], port: row[1] }, keys);
	};
	let finished = false;
	cleanup.push(async () => {
		if (!finished) await finishSlotMigration(masters, slot, from, to);
		await move([to, joined], [from, source], master);
		// It hears first, while it is a master. Without its last slot it becomes a replica again,
		// and Valkey 8.1 then keeps the slot marked as moving until the next failover makes it answer ASK.
		for (const node of [joined, ...[...masters.values()].filter(other => other !== joined)]) await node.cluster('SETSLOT', slot, 'NODE', from);
	});
	await move([from, source], [to, joined], replica);
	// Its keys are on a master that the slot map does not name yet.
	await expect(early.purgeUser(null, 'ann')).rejects.toMatchObject({ code: 'ERASURE_INCOMPLETE', removed: 0 });
	await finishSlotMigration(masters, slot, from, to);
	finished = true;

	expect(await left()).toBe(3);
	expect(await erasing.purgeUser(null, 'ann')).toBe(3);
	expect(await left()).toBe(0);
	await writer.publish(platform, topic, 'said', { user: 'bob' });
	await clearing.clear();
	expect(await left()).toBe(0);
	if (!redisFunctions) return expect(library.load()).rejects.toThrow(/requires Redis 7 or newer/);
	await library.load();
	expect(await loadedOn(joined)).toBe(true);
	await library.delete();
	expect(await loadedOn(joined)).toBe(false);
}, 120000);

it.each([
	['moved', true],
	['partly moved', false]
])('finds the keys of a slot that is %s to a master the scan has visited', async (_label, whole) => {
	const prefix = 'inttest-moving-slot:' + randomUUID() + ':';
	const { redis } = await idle(prefix), masters = new Map();
	for (const node of redis.nodes('master')) masters.set(await node.cluster('MYID'), node);
	const all = Array.from({ length: 60 }, (_, i) => prefix + i);
	for (const key of all) await redis.set(key, '1');
	const visited = [], found = new Set();
	let slot, from, to;
	const listed = await Promise.all([...masters].map(async ([id, node]) => [id, (await node.scan('0', 'MATCH', prefix + '*', 'COUNT', 1000000))[1]]));
	cleanup.push(async () => {
		if (slot === undefined) return;
		if (!whole) await finishSlotMigration(masters, slot, from, to);
		await importSlotKeys(masters, slot, to, from);
		await finishSlotMigration(masters, slot, to, from);
		for (const key of all) await redis.unlink(key);
	});
	await scanEach(redis, prefix + '*', async (keys) => {
		for (const key of keys) found.add(key);
		const [id] = listed.find(([, own]) => own.includes(keys[0]));
		if (visited.at(-1) !== id) visited.push(id);
		// The second master is being read. Its predecessor gets a slot of the third.
		if (visited.length !== 2 || slot !== undefined) return;
		to = visited[0];
		const [last, own] = listed.find(([other]) => !visited.includes(other));
		from = last;
		slot = keySlot(own[0]);
		await importSlotKeys(masters, slot, from, to);
		if (whole) await finishSlotMigration(masters, slot, from, to);
	});
	expect(slot).toBeDefined();
	expect([...found].sort()).toEqual([...all].sort());
	expect((await scanKeys(redis, prefix + '*')).sort()).toEqual([...all].sort());
}, 60000);

it('works on the new master after a planned failover, although the client sent nothing since', async () => {
	const prefix = 'inttest-planned:' + randomUUID() + ':', topic = 'room', slot = keySlot('{' + topic + '}');
	const busy = wrap(prefix), writer = replayOf(busy);
	const [, , , replica] = await replicatedRange(busy.redis, slot);
	const library = createFunctionLibrary(await idle(prefix), LIBRARY), clearing = replayOf(await idle(prefix));
	await writer.publish(mockPlatform(), topic, 'said', { user: 'ann' });
	await promote(replica, slot);
	await clearing.clear();
	expect(await writer.since(topic, 0)).toEqual([]);
	if (!redisFunctions) return expect(library.load()).rejects.toThrow(/requires Redis 7 or newer/);
	await library.load();
	expect(await loadedOn(direct(replica))).toBe(true);
	await library.delete();
}, 90000);

it('erases after the takeover with a client that keeps dialling the lost master', async () => {
	const prefix = 'inttest-node-retry:' + randomUUID() + ':', topic = 'room', slot = keySlot('{' + topic + '}');
	const whole = wrap(prefix), writer = replayOf(whole);
	const [, , master, replica] = await replicatedRange(whole.redis, slot);
	const proxy = await outageProxy(natMap[address(master)]);
	cleanup.push(() => proxy.down());
	const client = await idle(prefix, { clusterNodeRetryStrategy: () => 100, natMap: { ...natMap, [address(master)]: { host: proxy.host, port: proxy.port } } });
	const erasing = replayOf(client);
	await writer.publish(mockPlatform(), topic, 'said', { user: 'ann' });
	await proxy.down();
	await expect.poll(() => client.redis.nodes('master').some(node => node.status === 'reconnecting')).toBe(true);
	await expect(erasing.purgeUser(null, 'ann')).rejects.toMatchObject({ code: 'ERASURE_INCOMPLETE' });
	await promote(replica, slot);
	// Paced after the read above.
	await delay(1000);
	expect(await erasing.purgeUser(null, 'ann')).toBe(1);
	expect(await writer.since(topic, 0)).toEqual([]);
}, 90000);
