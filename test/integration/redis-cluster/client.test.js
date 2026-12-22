import { randomUUID } from 'node:crypto';
import { Cluster, Redis } from 'ioredis';
import { expect, it } from 'vitest';
import { createRedisClusterClient } from 'svelte-adapter-uws-extensions/redis';
import { createPubSubBus } from 'svelte-adapter-uws-extensions/redis/pubsub';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { TEST_PLATFORM_CONTRACT } from 'svelte-adapter-uws/platform-contract';
import { namedPubsubClients } from '../helpers/named-pubsub.js';

// Start with a single endpoint so every other address must come from discovery.
function cluster(name, options) {
	const seed = process.env.INTEGRATION_REDIS_CLUSTER_NODES.split(',')[0];
	return new Cluster([seed], {
		lazyConnect: true,
		natMap: JSON.parse(process.env.INTEGRATION_REDIS_CLUSTER_NAT_MAP),
		clusterRetryStrategy: times => times < 3 ? 100 : null,
		redisOptions: { connectionName: name, commandTimeout: 5000 },
		...options
	});
}

it('discovers every node from one seed and rejects a cross-slot write without changing either key', async () => {
	const root = cluster('publisher');
	const keyPrefix = randomUUID() + ':';
	const client = createRedisClusterClient(root, { keyPrefix, autoShutdown: false });
	const copy = client.duplicate({ enableReadyCheck: false, redisOptions: { connectionName: 'reader' } });
	const a = client.key('{a}:one'), b = client.key('{b}:two'), c = client.key('{a}:three');
	try {
		expect(client.redis).toBe(root);
		expect(a).toBe(keyPrefix + '{a}:one');
		expect(copy).toBeInstanceOf(Cluster);
		expect(copy.options.enableReadyCheck).toBe(false);
		expect(root.options.enableReadyCheck).toBe(true);
		expect(copy.options.redisOptions).toMatchObject({ connectionName: 'reader', commandTimeout: 5000 });
		expect(root.options.redisOptions.connectionName).toBe('publisher');
		await Promise.all([root.connect(), copy.connect()]);
		for (const connection of [root, copy]) {
			expect(connection.nodes('master')).toHaveLength(3);
			expect(connection.nodes('slave')).toHaveLength(3);
		}
		expect(await root.cluster('KEYSLOT', a)).not.toBe(await root.cluster('KEYSLOT', b));
		await root.mset(a, 'before', c, 'same-slot');
		await expect(root.mset(a, 'after', b, 'other-slot')).rejects.toThrow(/CROSSSLOT/);
		expect(await copy.mget(a, c)).toEqual(['before', 'same-slot']);
		expect(await copy.get(b)).toBeNull();
	} finally {
		await Promise.allSettled([a, b, c].map(key => root.del(key)));
		await client.quit();
	}
});

it.each([{ keyPrefix: 'drv:' }, { redisOptions: { keyPrefix: 'drv:' } }])('refuses a Cluster or duplicate with an ioredis prefix (%j)', options => {
	const root = cluster('plain');
	const client = createRedisClusterClient(root, { autoShutdown: false });
	const prefixed = cluster('prefixed', options);
	try {
		expect(() => createRedisClusterClient(prefixed)).toThrow(/set keyPrefix on createRedisClusterClient/);
		expect(() => client.duplicate(options)).toThrow(/set keyPrefix on createRedisClusterClient/);
	} finally {
		prefixed.disconnect();
		root.disconnect();
	}
});

it('restores a dropped subscription, releases it on deactivate and closes every owned Cluster on quit', async () => {
	const name = 'pubsub-' + randomUUID();
	const client = createRedisClusterClient(cluster(name), { autoShutdown: false });
	const bus = createPubSubBus(client, { channel: name, platformContract: TEST_PLATFORM_CONTRACT });
	const server = await createTestServer({ handler: {} });
	try {
		await client.redis.connect();
		const nodes = client.redis.nodes('all');
		const subscribers = () => namedPubsubClients(nodes, name);
		await bus.activate(server.platform);
		const before = await subscribers();
		expect(before).toHaveLength(1);
		const [initial] = before;
		expect(await initial.server.call('CLIENT', 'KILL', 'ID', initial.id)).toBe(1);
		await expect.poll(async () => {
			const current = await subscribers();
			return current.length === 1 && (current[0].server !== initial.server || current[0].id !== initial.id);
		}, { timeout: 10000 }).toBe(true);
		await bus.deactivate();
		await expect.poll(subscribers).toHaveLength(0);
		expect(await client.redis.ping()).toBe('PONG');

		const active = client.duplicate();
		const idle = client.duplicate({ redisOptions: undefined });
		expect(idle.options.redisOptions.connectionName).toBe(name);
		await active.ping();
		const closing = client.quit();
		expect(client.quit()).toBe(closing);
		expect(() => client.duplicate()).toThrow(/shut down/);
		await closing;
		await expect.poll(() => [client.redis, active, idle].map(c => c.status), { timeout: 5000 }).toEqual(['end', 'end', 'end']);
		expect(() => client.duplicate()).toThrow(/shut down/);
	} finally {
		await bus.deactivate();
		await client.quit();
		await server.close();
	}
});

it('disconnects a duplicate when blocking commands hold its QUIT behind them', async () => {
	const name = 'blocked-' + randomUUID();
	const client = createRedisClusterClient(cluster('observer'), { autoShutdown: false });
	const copy = client.duplicate({ redisOptions: { connectionName: name, commandTimeout: undefined } });
	try {
		await Promise.all([client.redis.connect(), copy.connect()]);
		let ends = 0;
		copy.on('end', () => { ends++; });
		// One key on every master.
		const pending = Promise.allSettled(['{a}', '{b}', '{c}'].map(tag => copy.blpop(name + tag, 30)));
		await expect.poll(async () => {
			const lists = await Promise.all(client.redis.nodes('master').map(node => node.call('CLIENT', 'LIST')));
			return lists.every(list => list.split('\n').some(row => row.includes(' name=' + name + ' ') && row.includes(' cmd=blpop')));
		}, { timeout: 5000 }).toBe(true);
		const nodes = copy.nodes();
		await client.quit();
		expect((await pending).map(result => result.status)).toEqual(['rejected', 'rejected', 'rejected']);
		await expect.poll(() => nodes.every(node => node.status === 'end')).toBe(true);
		expect(copy.nodes()).toHaveLength(0);
		await expect(copy.ping()).rejects.toThrow();
		expect(ends).toBe(1);
	} finally {
		await client.quit();
	}
}, 15000);

it('cancels a pending retry and rejects work waiting for the duplicate to reconnect', async () => {
	const client = createRedisClusterClient(cluster('retry'), { autoShutdown: false });
	const copy = client.duplicate({ clusterRetryStrategy: () => 60000 });
	try {
		await copy.connect();
		for (const node of copy.nodes()) node.disconnect();
		await expect.poll(() => copy.status, { timeout: 5000 }).toBe('reconnecting');
		const pending = copy.ping().then(() => 'sent', () => 'rejected');
		await client.quit();
		expect(copy.status).toBe('end');
		expect(await pending).toBe('rejected');
	} finally {
		await client.quit();
	}
});

it('ends a duplicate and its queued work before the first slot map arrives', async () => {
	const root = cluster('starting');
	const hooks = process.listenerCount('sveltekit:shutdown');
	const client = createRedisClusterClient(root);
	expect(process.listenerCount('sveltekit:shutdown')).toBe(hooks + 1);
	const copy = client.duplicate();
	const pending = Promise.allSettled([copy.ping(), copy.pipeline().get('key').exec()]);
	try {
		expect(copy.status).toBe('connecting');
		process.emit('sveltekit:shutdown');
		expect(() => client.duplicate()).toThrow(/shut down/);
	} finally {
		await client.quit();
	}
	expect(process.listenerCount('sveltekit:shutdown')).toBe(hooks);
	expect(copy.status).toBe('end');
	expect((await pending).map(result => result.status)).toEqual(['rejected', 'rejected']);
});

it('refuses standalone connections and invalid wrapper options before taking ownership', () => {
	const standalone = new Redis({ lazyConnect: true });
	const root = cluster('invalid');
	try {
		expect(() => createRedisClusterClient(standalone)).toThrow(/ioredis Cluster/);
		expect(() => createRedisClusterClient(root, { keyPrefix: 1 })).toThrow(/keyPrefix/);
		expect(() => createRedisClusterClient(root, { autoShutdown: 'no' })).toThrow(/autoShutdown/);
		expect(root.status).toBe('wait');
	} finally {
		root.disconnect();
		standalone.disconnect();
	}
});
