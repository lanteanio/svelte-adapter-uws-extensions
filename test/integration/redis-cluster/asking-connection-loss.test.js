/**
 * A node connection that closes between ASKING and its reply, on a real
 * Redis Cluster. The Cluster client sends ASKING on its own when a command
 * meets a slot that is being moved, and nobody holds that promise: a
 * rejection of it ends a Node process.
 */
import { afterAll, beforeAll, expect, it, onTestFinished, vi } from 'vitest';
import { clusterClient } from '../helpers/cluster-client.js';
import { importSlotKeys, finishSlotMigration, slotOwner } from '../helpers/cluster-reshard.js';
import { createDistributedLock } from '../../../src/redis/lock.js';
import { createRevocation } from '../../../src/redis/revocation.js';
import { keySlot } from '../../../src/shared/cluster.js';

const KEY = 'inttest-asking:{moving}';
let control, masters, from, to;
const slot = keySlot(KEY);

beforeAll(async () => {
	control = clusterClient();
	const topology = await control.cluster('SLOTS');
	masters = new Map(await Promise.all(control.nodes('master').map(async node => [await node.cluster('MYID'), node])));
	from = slotOwner(topology, slot);
	to = [...masters.keys()].find(id => id !== from);
	await control.set(KEY, 'kept');
	await importSlotKeys(masters, slot, from, to);
});

afterAll(async () => {
	if (to) {
		await finishSlotMigration(masters, slot, from, to);
		await importSlotKeys(masters, slot, to, from);
		await finishSlotMigration(masters, slot, to, from);
		await new Promise((resolve, reject) => control.refreshSlotsCache(err => err ? reject(err) : resolve()));
		await control.del(KEY);
	}
	await control?.quit();
});

it.each([
	['a lock', createDistributedLock],
	['a revocation store', client => createRevocation(client, { key: () => null, secret: new Uint8Array(32), workerId: 'one' })]
])('answers the read and leaves no unhandled rejection on the Cluster of %s', async (_, create) => {
	const redis = clusterClient();
	onTestFinished(() => redis.quit());
	await redis.cluster('INFO');
	create({ redis, keyPrefix: '', key: key => key, duplicate: options => redis.duplicate([], options) });
	const unhandled = [];
	const record = error => { unhandled.push(error); };
	process.on('unhandledRejection', record);
	onTestFinished(() => { process.off('unhandledRejection', record); });

	const ids = await Promise.all(redis.nodes('master').map(async node => [await node.cluster('MYID'), node]));
	const target = new Map(ids).get(to);
	await masters.get(to).client('PAUSE', 1000, 'ALL');
	const read = redis.get(KEY);
	await vi.waitFor(() => {
		const queued = [];
		for (let i = 0; i < target.commandQueue.length; i++) queued.push(target.commandQueue.peekAt(i).command.name);
		expect(queued).toEqual(['asking', 'get']);
	}, { timeout: 900, interval: 5 });
	target.stream.destroy();

	expect(await read).toBe('kept');
	await new Promise(resolve => setImmediate(resolve));
	expect(unhandled).toEqual([]);
});
