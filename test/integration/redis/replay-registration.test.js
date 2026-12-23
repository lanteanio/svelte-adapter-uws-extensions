import { randomUUID } from 'node:crypto';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { createRedisClient } from '../../../src/redis/index.js';
import { createReplay } from '../../../src/redis/replay.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../../src/shared/runtime.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { countBackendKeys, createBackendClient, isClusterBackend, resetBackendKeys } from '../helpers/backend.js';
import { waitRedisMs } from '../helpers/backend-clock.js';
import { outageProxy } from '../helpers/outage-proxy.js';

const replicated = { durability: 'replicated', minReplicas: 1, replicationTimeoutMs: 200 };
const paths = [
	['sortedset', false],
	['stream', false],
	['stream', true]
];
const ids = { producerId: 'pub', requestId: 'first' };
const cluster = isClusterBackend();
const cleanup = [];
let admin, keyPrefix, registry, platform;

beforeEach(async () => {
	keyPrefix = 'inttest-replay-registration:' + randomUUID() + ':';
	admin = createBackendClient({ keyPrefix });
	platform = mockPlatform();
	registry = admin.key('replay:topics:{replay-topics}');
	// No scan should be able to repair a missing registration.
	await admin.redis.hset(admin.key('replay:seed:{replay-topics}'), 'seeded', '1');
});
afterEach(async () => {
	resetRuntimeEnv();
	for (const close of cleanup.splice(0).reverse()) await close();
	try { await resetBackendKeys(admin); }
	finally { await admin.quit(); }
});

function replay(client, options) {
	const store = createReplay(client, { ttlSeconds: 240, maxTopics: 1, ...options });
	cleanup.push(() => store.destroy());
	return store;
}

async function throughProxy() {
	const targets = cluster ? JSON.parse(process.env.INTEGRATION_REDIS_CLUSTER_NAT_MAP) : { solo: admin.redis.options };
	const proxies = [];
	cleanup.push(() => Promise.all(proxies.map(proxy => proxy.down())));
	const natMap = {};
	for (const [address, target] of Object.entries(targets)) {
		const proxy = await outageProxy(target);
		proxies.push(proxy);
		natMap[address] = { host: proxy.host, port: proxy.port };
	}
	// Keep the Cluster client from retrying a disconnected command on another node.
	const options = {
		natMap,
		retryDelayOnFailover: 0,
		redisOptions: { autoResendUnfulfilledCommands: false, maxRetriesPerRequest: 1 }
	};
	const client = cluster
		? createBackendClient({ keyPrefix, options })
		: createRedisClient({ keyPrefix, autoShutdown: false, url: 'redis://' + natMap.solo.host + ':' + natMap.solo.port });
	cleanup.push(() => client.quit());
	await client.redis.ping();
	// Match the epoch argument of the first creation, even when the
	// same payload is also sent in a read-only probe.
	const epoch = 123456789;
	let draw = epoch - 1;
	setRuntimeEnv({ rng: { u32: () => draw++ } });
	for (const proxy of proxies) proxy.loseRepliesTo(String(epoch));
	return { client, proxies };
}

it.skipIf(cluster).each(['sortedset', 'stream'])('keeps %s appends moving past an unanswered scan', async storage => {
	const proxy = await outageProxy(admin.redis.options);
	cleanup.push(() => proxy.down());
	const client = createRedisClient({ keyPrefix, url: 'redis://' + proxy.host + ':' + proxy.port, autoShutdown: false });
	cleanup.push(() => client.quit());
	const store = replay(client, { storage });
	const seed = admin.key('replay:seed:{replay-topics}');
	await admin.redis.del(seed);
	proxy.pauseRepliesTo('$4\r\nscan\r\n');
	const first = store.publish(platform, 'a', 'msg', 1);
	let second;
	try {
		await expect.poll(() => proxy.paused, { timeout: 2000 }).toBe(1);
		second = store.publish(platform, 'b', 'msg', 2);
		await expect.poll(() => platform.published.map(frame => frame.data), { timeout: 2000 }).toEqual([1, 2]);
		expect((await second).outcome).toBe('committed');
	} finally {
		proxy.resume();
		await Promise.all([first, second]);
	}
	await expect.poll(() => admin.redis.zrange(registry, 0, -1), { timeout: 3000 }).toEqual(['b']);
});

it.each(['sortedset', 'stream'])('trims %s after every old topic was used since registration', async storage => {
	const store = replay(admin, { storage, maxTopics: 6 });
	const topics = ['a', 'b', 'c', 'd', 'e', 'f'];
	for (const topic of topics) await store.publish(platform, topic, 'msg', 1);
	await waitRedisMs(admin, 5);
	for (const topic of topics) await store.publish(platform, topic, 'msg', 2);
	await store.publish(platform, 'new', 'msg', 3);
	await expect.poll(() => admin.redis.zcard(registry), { timeout: 2000 }).toBe(6);
	expect(await store.seq('new')).toBe(1);
});

it.each(['sortedset', 'stream'])('clears topic names during a paused %s registry scan', async storage => {
	const seed = admin.key('replay:seed:{replay-topics}');
	await admin.redis.hset(seed, 'seeded', '0', 'lease', 'another', 'leaseUntil', '9007199254740991');
	const store = replay(admin, { storage });
	await store.publish(platform, 'private-room', 'msg', 1);
	expect(await admin.redis.hget(seed, 'latest')).toBe('private-room');
	await store.clear();
	expect(await admin.redis.hget(seed, 'latest')).toBeNull();
	expect(await admin.redis.hget(seed, 'lease')).toBe('another');
});

describe.each(paths)('replay registration (%s, idempotent=%s)', (storage, idempotent) => {
	it.each(['default', 'replicated'])('evicts a topic whose creation reply was lost (%s)', async mode => {
		const { client, proxies } = await throughProxy();
		const store = replay(client, { storage, ...(mode === 'replicated' ? replicated : {}) });
		if (idempotent) {
			await expect(store.publishIdempotent(platform, 'a', 'msg', 'unanswered', ids))
				.rejects.toMatchObject({ code: 'REPLAY_STORAGE_FAILED' });
		} else {
			await expect(store.publish(platform, 'a', 'msg', 'unanswered'))
				.resolves.toMatchObject({ outcome: 'indeterminate', persisted: null, broadcasted: false });
		}
		expect(proxies.some(proxy => proxy.lost > 0)).toBe(true);
		expect(platform.published).toHaveLength(0);
		const seq = admin.key('replay:seq:{a}');
		expect(await admin.redis.get(seq)).toBe('1');
		await expect.poll(() => client.redis.status).toBe('ready');

		// A standalone server has no replica to acknowledge WAIT. In both
		// modes the primary must store the second append and the next topic.
		expect(await store.publish(platform, 'a', 'msg', 'second')).toMatchObject({ persisted: true, seq: 2 });
		expect(await store.publish(platform, 'b', 'msg', 'new')).toMatchObject({ persisted: true, seq: 1 });
		expect(await admin.redis.zrange(registry, 0, -1)).toEqual(['b']);
		expect(await admin.redis.get(admin.key('replay:seq:{b}'))).toBe('1');
		expect(await admin.redis.get(seq)).toBeNull();
		const buffer = storage === 'stream' ? 'streambuf' : 'buf';
		expect(await admin.redis.exists(admin.key('replay:' + buffer + ':{a}'))).toBe(0);
	});

	it('opens the breaker on two consecutive WAIT errors despite successful registration', async () => {
		const nodes = cluster ? admin.redis.nodes('all') : [admin.redis];
		const credentials = { username: 'test-' + randomUUID(), password: randomUUID() };
		cleanup.push(() => Promise.all(nodes.map(node => node.acl('DELUSER', credentials.username))));
		for (const node of nodes) {
			await node.acl('SETUSER', credentials.username, 'on', '>' + credentials.password, '~*', '+@all', '-wait');
		}
		const client = createBackendClient({ keyPrefix, options: cluster ? { redisOptions: credentials } : credentials });
		cleanup.push(() => client.quit());
		await client.redis.ping();
		const breaker = createCircuitBreaker({ failureThreshold: 2 });
		cleanup.push(() => breaker.destroy());
		const store = replay(client, { storage, breaker, ...replicated });
		for (const seq of [1, 2]) {
			if (idempotent) {
				await expect(store.publishIdempotent(platform, 'a', 'msg', seq, { ...ids, requestId: String(seq) }))
					.rejects.toThrow(/NOPERM.*wait/i);
			} else {
				const result = await store.publish(platform, 'a', 'msg', seq);
				expect(result).toMatchObject({ outcome: 'indeterminate', persisted: true, broadcasted: false, seq });
				expect(result.error.message).toMatch(/NOPERM.*wait/i);
			}
			expect(await admin.redis.get(admin.key('replay:seq:{a}'))).toBe(String(seq));
			expect(await admin.redis.zrange(registry, 0, -1)).toEqual(['a']);
		}
		expect(platform.published).toHaveLength(0);
		expect(breaker).toMatchObject({ state: 'broken', failures: 2 });
	});
});

it('retains the newer topic while an idempotent delivery is pending', async () => {
	const store = replay(admin, { storage: 'stream' });
	const entered = Promise.withResolvers(), release = Promise.withResolvers();
	platform.publish = topic => {
		if (topic !== 'a') return true;
		entered.resolve();
		return release.promise;
	};
	const first = store.publishIdempotent(platform, 'a', 'msg', 1, ids);
	try {
		await entered.promise;
		await waitRedisMs(admin, 2);
		expect(await store.publish(platform, 'b', 'msg', 2)).toMatchObject({ persisted: true, seq: 1 });
	} finally { release.resolve(true); await first; }
	expect(await admin.redis.zrange(registry, 0, -1)).toEqual(['b']);
	expect(await admin.redis.exists(admin.key('replay:seq:{a}'))).toBe(0);
	expect(await store.seq('b')).toBe(1);
});

it('rejects an excessive idempotencyTtl before writing any replay data', async () => {
	const idempotencyTtl = 1_000_000_000_000_000;
	const store = replay(admin, { storage: 'stream' });
	await expect.soft(store.publishIdempotent(platform, 'a', 'msg', 1, { ...ids, idempotencyTtl }))
		.rejects.toThrow(/idempotencyTtl/);
	expect.soft(await countBackendKeys(admin)).toBe(1); // Only the seed marker.
	expect(platform.published).toHaveLength(0);
	expect.soft(() => replay(admin, { storage: 'stream', idempotencyTtl })).toThrow(/idempotencyTtl/);
	await expect(store.publishIdempotent(platform, 'a', 'msg', 1, ids)).resolves.toEqual({ seq: 1, isDuplicate: false });
});
