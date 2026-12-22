import { execFile } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { expect, it } from 'vitest';
import { createRedisClusterClient } from 'svelte-adapter-uws-extensions/redis';
import { clusterClient } from '../helpers/cluster-client.js';
import { finishSlotMigration, importSlotKeys, slotOwner } from '../helpers/cluster-reshard.js';

const fixture = fileURLToPath(new URL('../fixtures/cluster-shutdown.mjs', import.meta.url));

it.each(['shutdown', 'exhaustion', 'adoption', 'backoff', 'disconnect'])('lets a worker with periodic slot refresh exit after %s', async mode => {
	const { stdout } = await promisify(execFile)(process.execPath, [fixture, mode], { timeout: 20000 });
	expect(stdout).toContain('closed');
});

it.each(['+node', 'refresh', 'connect'])('ends a Cluster that is still starting (%s)', async event => {
	const root = clusterClient({ lazyConnect: true, clusterRetryStrategy: () => 60000 });
	const client = createRedisClusterClient(root);
	const closing = new Promise(resolve => root.once(event, () => resolve(client.quit())));
	root.connect().catch(() => {});
	await closing;
	expect(root.status).toBe('end');
	expect(root.nodes()).toHaveLength(0);
	await expect(root.ping()).rejects.toThrow();
	// Settles, with the error of each command once the slot map was known.
	await root.pipeline().get('key').exec().catch(() => {});
});

it.each(['client', 'application'])('finishes the commands in flight when the %s quits first', async first => {
	const root = clusterClient({ lazyConnect: true });
	const client = createRedisClusterClient(root);
	await root.connect();
	await Promise.all(root.nodes().map(node => node.ping()));
	const replies = Promise.allSettled(Array.from({ length: 300 }, (_, i) => root.set('quit:' + i, i, 'EX', 5)));
	if (first === 'application') root.quit();
	await client.quit();
	expect(root.status).toBe('end');
	expect((await replies).filter(reply => reply.status === 'rejected')).toEqual([]);
	// The shutdown of the application often ends its own Cluster as well.
	await root.quit();
	root.disconnect();
	expect(await Promise.race([root.ping().catch(() => 'refused'), delay(500, 'pending')])).toBe('refused');
});

async function migrationFor(admin, key) {
	const masters = new Map();
	for (const node of admin.nodes('master')) masters.set(await node.cluster('MYID'), node);
	const slot = await admin.cluster('KEYSLOT', key);
	const from = slotOwner(await admin.cluster('SLOTS'), slot);
	const to = [...masters.keys()].find(id => id !== from);
	return { masters, slot, from, to };
}

it('cancels the retry of an individual node and rejects its queued work', async () => {
	const root = clusterClient({ lazyConnect: true, clusterNodeRetryStrategy: () => 60000 });
	const client = createRedisClusterClient(root);
	const admin = clusterClient();
	try {
		await Promise.all([root.connect(), admin.ping()]);
		const node = root.nodes('master')[0];
		const control = admin.nodes().find(n => n.options.port === node.options.port);
		const id = await node.call('CLIENT', 'ID');
		const retrying = once(node, 'reconnecting');
		expect(await control.call('CLIENT', 'KILL', 'ID', id)).toBe(1);
		await retrying;
		const pending = node.ping().then(() => 'ready', () => 'rejected');
		await client.quit();
		expect(await pending).toBe('rejected');
		expect(node.status).toBe('end');
		expect(root.status).toBe('end');
	} finally {
		await client.quit();
		await admin.quit();
	}
});

it('rejects an ASK command when the destination reconnects but has not finished its handshake', async () => {
	const admin = clusterClient();
	const client = createRedisClusterClient(clusterClient({
		// A command that waits to be sent again would settle too late.
		clusterNodeRetryStrategy: () => 10, retryDelayOnFailover: 3000, redisOptions: { disableClientInfo: true }
	}));
	const key = randomUUID();
	let masters, slot, from, to;
	try {
		await Promise.all([admin.ping(), client.redis.ping()]);
		({ masters, slot, from, to } = await migrationFor(admin, key));
		await importSlotKeys(masters, slot, from, to);
		const control = masters.get(to);
		const destination = client.redis.nodes().find(node => node.options.port === control.options.port);
		await destination.ping();
		await control.call('CLIENT', 'PAUSE', 3000, 'ALL');
		const pending = client.redis.get(key).then(() => 'resolved', () => 'rejected');
		await expect.poll(() => destination.commandQueue.peekBack()?.command.name, { interval: 10 }).toBe('get');
		const handshake = once(destination, 'connect');
		destination.stream.destroy();
		await handshake;
		expect(destination.commandQueue.peekBack().command.name).toBe('info');
		expect(destination.prevCommandQueue.peekBack().command.name).toBe('get');
		await client.quit();
		expect(destination.status).toBe('end');
		expect(await Promise.race([pending, delay(500, 'pending', { ref: false })])).toBe('rejected');
	} finally {
		await client.quit();
		if (to) {
			await masters.get(to).call('CLIENT', 'UNPAUSE');
			await finishSlotMigration(masters, slot, from, to);
		}
		await admin.quit();
	}
});
