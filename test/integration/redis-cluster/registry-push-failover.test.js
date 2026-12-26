import { afterEach, expect, it, vi } from 'vitest';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import Redis from 'ioredis';
import { WS_SESSION_ID } from 'svelte-adapter-uws/testing';
import { createConnectionRegistry } from '../../../src/redis/registry.js';
import { keySlot } from '../../../src/shared/cluster.js';
import { clusterClient } from '../helpers/cluster-client.js';
import { address, promote, rangeOf, replicatedRange, witnesses } from '../helpers/cluster-failover.js';
import { outageProxy } from '../helpers/outage-proxy.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { mockWs } from '../../helpers/mock-ws.js';

const cleanup = [];
afterEach(async () => { for (const stop of cleanup.splice(0).reverse()) await stop(); });

function instance(prefix, overrides) {
	const redis = clusterClient(overrides);
	const client = { redis, keyPrefix: prefix, key: k => prefix + k, duplicate: o => clusterClient({ ...overrides, ...o }), quit: () => redis.quit() };
	const registry = createConnectionRegistry(client, { identify: ws => ws.getUserData().userId, heartbeat: 60000 });
	cleanup.push(async () => { await registry.destroy(); redis.disconnect(); });
	return { redis, registry };
}

it.each([
	['with a message it had not answered', 'unanswered'],
	// No command fails here, so ioredis alone never asks for the new owner.
	['between two messages', 'answered'],
	['and nothing is sent until a replica took over', 'quiet'],
	// As with a Redis process that hangs. Opening the connection again does not fail.
	['and its host still accepts connections without answering', 'mute']
])('keeps sending when the master in use dies %s and keeps the order again afterwards', async (_, when) => {
	const prefix = 'inttest-push-failover:' + randomUUID() + ':';
	const natMap = JSON.parse(process.env.INTEGRATION_REDIS_CLUSTER_NAT_MAP);
	const admin = clusterClient();
	cleanup.push(() => admin.disconnect());
	const owner = instance(prefix), platform = mockPlatform();
	const slot = keySlot(prefix + '__push:' + owner.registry.instanceId);
	const [, , master, replica] = await replicatedRange(admin, slot);
	// The lookup must not depend on the master that dies, which can own several ranges.
	const slots = await admin.cluster('SLOTS');
	let userId = 'user';
	while (address(rangeOf(slots, keySlot(prefix + 'conns:' + userId))[2]) === address(master)) userId += 'x';
	await owner.registry.hooks.open(mockWs({ userId, [WS_SESSION_ID]: 'socket' }), { platform });

	// Only the sender loses this master, so the other suites keep a whole cluster.
	const proxy = await outageProxy(natMap[address(master)]);
	cleanup.push(() => proxy.down());
	const origin = instance(prefix, { natMap: { ...natMap, [address(master)]: { host: proxy.host, port: proxy.port } } });
	await origin.registry.hooks.open(mockWs({}), { platform: mockPlatform() });
	const send = data => origin.registry.send(userId, 'job', 'progress', data);
	const arrived = phase => platform.sent.filter(frame => frame.data.phase === phase).map(frame => frame.data.i);
	const plain = await witnesses(prefix + '__push:' + owner.registry.instanceId, ({ data }) => data && [data.phase, data.i]);
	cleanup.push(() => plain.stop());
	async function sendAll(phase, count, through) {
		for (let i = 0; i < count; i++) await send({ phase, i });
		await plain.compare(phase, count, through, () => arrived(phase));
	}

	await sendAll('before', 200, natMap[address(master)].host + ':' + natMap[address(master)].port);

	if (when === 'unanswered') {
		proxy.loseRepliesTo('"unanswered"');
		await send({ phase: 'unanswered', i: 0 });
		expect(proxy.lost).toBeGreaterThan(0);
		// The master delivered each copy it did not answer, a live one the last.
		await expect.poll(() => arrived('unanswered').length, { timeout: 10000 }).toBe(proxy.lost + 1);
	}
	if (when === 'unanswered') await proxy.down();
	else if (when === 'mute') {
		proxy.holdNewConnections();
		const lost = origin.redis.nodes('master').find(node => node.options.port === proxy.port);
		await Promise.all([once(origin.redis, '-node'), lost.stream.destroy()]);
	} else await Promise.all([once(origin.redis, '-node'), proxy.down()]);
	if (when !== 'quiet') await sendAll('down', 20, null);
	// Past the read that follows the loss.
	if (when === 'mute') await delay(3000);

	const heirName = await promote(replica, slot);
	const deadline = Date.now() + 20000;
	while (origin.redis.slots[slot]?.[0] !== heirName) {
		if (Date.now() > deadline) throw new Error('the client never learned the new owner of slot ' + slot);
		if (when !== 'quiet' && when !== 'mute') await send({ phase: 'refresh', i: 0 });
		await delay(50);
	}
	for (const phase of ['after 1', 'after 2', 'after 3']) await sendAll(phase, 200, heirName);
}, 90000);

const docker = (...args) => execFileSync('docker', args, { encoding: 'utf8', windowsHide: true, timeout: 60000 }).trim();

it('does not keep reading the slot map while a killed master has no successor', async () => {
	const prefix = 'inttest-push-killed:' + randomUUID() + ':';
	const natMap = JSON.parse(process.env.INTEGRATION_REDIS_CLUSTER_NAT_MAP);
	const portOf = node => natMap[address(node)].port;
	const nodes = [...new Set(Object.values(natMap).map(({ port }) => port))]
		.map(port => new Redis(port, '127.0.0.1', { retryStrategy: () => 250, commandTimeout: 2000 }));
	for (const node of nodes) node.on('error', () => {});
	cleanup.push(() => { for (const node of nodes) node.disconnect(); });
	const whole = () => expect.poll(async () => (await Promise.all(nodes.map(async node =>
		(await node.cluster('INFO')).includes('cluster_state:ok') && !(await node.cluster('NODES')).includes('fail') &&
		(await node.cluster('SLOTS')).every(range => range.length === 4) &&
		!(await node.info('replication')).includes('master_link_status:down')))).every(Boolean), { timeout: 60000 }).toBe(true);
	await whole();
	const slots = await nodes[0].cluster('SLOTS');

	// The receiver must not listen on the master that dies.
	let owner, slot, master, replica, listensOn;
	do {
		owner = instance(prefix);
		const channel = prefix + '__push:' + owner.registry.instanceId;
		slot = keySlot(channel);
		[, , master, replica] = rangeOf(slots, slot);
		await owner.registry.hooks.open(mockWs({}), { platform: mockPlatform() });
		await expect.poll(async () => {
			const listening = await Promise.all(nodes.map(async node => (await node.pubsub('NUMSUB', channel))[1] > 0));
			return listensOn = nodes[listening.indexOf(true)]?.options.port;
		}).toBeDefined();
	} while (listensOn === portOf(master));
	let userId = 'user';
	while (address(rangeOf(slots, keySlot(prefix + 'conns:' + userId))[2]) === address(master)) userId += 'x';
	const platform = mockPlatform();
	await owner.registry.hooks.open(mockWs({ userId, [WS_SESSION_ID]: 'socket' }), { platform });
	const origin = instance(prefix, { clusterRetryStrategy: () => 100 });
	origin.redis.on('error', () => {});
	await origin.registry.hooks.open(mockWs({}), { platform: mockPlatform() });
	const send = data => origin.registry.send(userId, 'job', 'progress', data);
	await send({ phase: 'before', i: 0 });
	const plain = await witnesses(prefix + '__push:' + owner.registry.instanceId, ({ data }) => data && [data.phase, data.i]);
	cleanup.push(() => plain.stop());

	const read = vi.spyOn(origin.redis, 'getInfoFromNode');
	const container = docker('ps', '-q', '--filter', 'publish=' + portOf(master));
	expect(container).toMatch(/^[0-9a-f]+$/);
	cleanup.push(async () => {
		docker('start', container);
		await whole();
	});
	docker('kill', container);

	const started = performance.now(), dead = origin.redis.slots[slot][0], pending = [];
	const successor = nodes.find(node => node.options.port === portOf(replica));
	let sent = 0, seconds = 0, asked = 6;
	while (origin.redis.slots[slot][0] === dead) {
		seconds = (performance.now() - started) / 1000;
		if (seconds > 40) throw new Error('the client never learned the new owner of slot ' + slot);
		// How long an election takes is up to Redis. After some seconds without a
		// successor the replica takes over without one, if it has not been elected.
		if (seconds > asked) {
			asked += 2;
			successor.cluster('FAILOVER', 'TAKEOVER').catch(() => {});
		}
		pending.push(send({ phase: 'load', i: sent++ }));
		await delay(5);
	}
	const reads = read.mock.calls.length;
	expect(reads).toBeGreaterThan(1);
	// One a second to follow the owner. ioredis itself reads the map each
	// retryDelayOnFailover while it retries messages for the dead master, and
	// each retryDelayOnClusterDown once the Cluster refuses commands (100 ms both).
	expect(reads).toBeLessThanOrEqual(seconds * 21 + 5);
	await Promise.all(pending);
	for (let i = 0; i < 200; i++) await send({ phase: 'after', i });
	await plain.compare('after', 200, origin.redis.slots[slot][0], () => platform.sent.filter(frame => frame.data.phase === 'after').map(frame => frame.data.i));
}, 150000);
