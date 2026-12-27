import { afterEach, beforeEach, expect, it } from 'vitest';
import { clusterClient } from '../helpers/cluster-client.js';
import { slotOwner } from '../helpers/cluster-reshard.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { createReplay } from '../../../src/redis/replay.js';
import { keySlot } from '../../../src/shared/cluster.js';
import { scanAndUnlink } from '../../../src/shared/redis-scan.js';
import { createReplicatedWriter } from '../../../src/shared/replicated-writer.js';

const prefix = 'inttest-replicated-scripts:';
let redis;

beforeEach(() => { redis = clusterClient(); });
afterEach(async () => {
	try { await scanAndUnlink(redis, prefix + '*'); }
	finally { redis.disconnect(); }
});

async function targets() {
	// After a promotion or a slot move, a primary can have just one slot or
	// still be waiting for its replica. Both writes below need a replica.
	let owners;
	await expect.poll(async () => {
		const slots = (await redis.cluster('SLOTS')).filter(range => range.length > 3);
		const names = new Map();
		owners = [];
		for (let i = 0; i < 16384 && owners.length < 2; i++) {
			const name = 'mixed-' + i;
			const slot = keySlot(name);
			const id = slotOwner(slots, slot);
			if (!id) continue;
			if (!names.has(id)) names.set(id, new Map());
			const pair = names.get(id);
			if (pair.size === 2) continue;
			pair.set(slot, name);
			if (pair.size === 2) owners.push([id, ...pair.values()]);
		}
		return owners.length;
	}, { timeout: 20000 }).toBe(2);

	const nodes = new Map(await Promise.all(redis.nodes('all').map(async node => [await node.cluster('MYID'), node])));
	return owners.map(([id, topic, other]) => {
		const node = nodes.get(id);
		expect(node).toBeDefined();
		expect(keySlot(topic)).not.toBe(keySlot(other));
		return { node, topic, other };
	});
}

// Count the commands on the server even when another store has already
// loaded the same scripts there.
async function calls(node, before = {}) {
	const stats = await node.info('commandstats');
	const count = name => Number(stats.match(new RegExp('cmdstat_' + name + ':calls=(\\d+)'))?.[1] ?? 0) - (before[name] ?? 0);
	return { eval: count('eval'), evalsha: count('evalsha'), wait: count('wait') };
}

it('keeps mixed replicated stream writes in order when each primary knows a different script', async () => {
	const platform = mockPlatform();
	const store = createReplay({ redis, keyPrefix: prefix, key: key => prefix + key }, {
		storage: 'stream', durability: 'replicated', minReplicas: 1, replicationTimeoutMs: 2000, ttlSeconds: 300
	});
	const ordinary = (topic, n) => store.publish(platform, topic, 'step', n);
	const idempotent = (topic, n) => store.publishIdempotent(platform, topic, 'step', n,
		{ producerId: 'publisher', requestId: String(n) });
	try {
		const [a, b] = await targets();
		await idempotent(a.topic, 0);
		await ordinary(b.topic, 0);
		// Let the registry's background scripts finish before counting calls.
		await expect.poll(() => redis.hget(prefix + 'replay:seed:{replay-topics}', 'seeded'), { timeout: 10000 }).toBe('1');

		for (const [{ node, topic }, first, second] of [[b, idempotent, ordinary], [a, ordinary, idempotent]]) {
			const before = await calls(node);
			const pair = await Promise.all([first(topic, 1), second(topic, 2)]);
			const counts = await calls(node, before);
			const stored = (await store.since(topic, 0)).map(row => row.data);
			const live = platform.published.filter(row => row.topic === topic).map(row => row.data);
			expect({ stored, live }).toEqual({ stored: [0, 1, 2], live: [0, 1, 2] });
			expect(pair.map(result => result.seq)).toEqual([2, 3]);
			expect(counts).toEqual({ eval: 1, evalsha: 1, wait: 1 });

			// Both digests are now warm. A duplicate must not append or fan out.
			const warm = await calls(node);
			const [duplicate, next] = await Promise.all([idempotent(topic, first === idempotent ? 1 : 2), ordinary(topic, 3)]);
			expect(duplicate.isDuplicate).toBe(true);
			expect(next).toMatchObject({ outcome: 'committed', seq: 4 });
			expect(await calls(node, warm)).toEqual({ eval: 0, evalsha: 2, wait: 1 });
			expect(platform.published.filter(row => row.topic === topic).map(row => row.data)).toEqual([0, 1, 2, 3]);
		}
	} finally {
		store.destroy();
	}
});

it('shares a digest across slots only on the primary that ran the script successfully', async () => {
	const writer = createReplicatedWriter({ redis }, { minReplicas: 1, timeoutMs: 2000 });
	const key = topic => prefix + 'count:{' + topic + '}';
	const one = "return redis.call('incr', KEYS[1])";
	const two = "return redis.call('incrby', KEYS[1], 2)";
	async function add(topic, script) {
		const result = await writer.run(undefined, script, [key(topic)], [], () => true);
		writer.confirm(result);
		return result.reply;
	}
	try {
		const [a, b] = await targets();
		await add(a.topic, one);
		await add(b.topic, two);
		const before = await calls(b.node);
		expect(await Promise.all([add(b.topic, one), add(b.topic, two)])).toEqual([3, 5]);
		expect(await calls(b.node, before)).toEqual({ eval: 1, evalsha: 1, wait: 1 });

		await redis.set(key(a.other), 'not a number');
		await expect(add(a.other, two)).rejects.toThrow(/integer/);
		const afterError = await calls(a.node);
		expect(await add(a.topic, two)).toBe(3);
		expect(await calls(a.node, afterError)).toEqual({ eval: 1, evalsha: 0, wait: 1 });
		const warm = await calls(b.node);
		expect(await add(b.other, two)).toBe(2);
		expect(await calls(b.node, warm)).toEqual({ eval: 0, evalsha: 1, wait: 1 });
	} finally {
		writer.destroy();
	}
});
