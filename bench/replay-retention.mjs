// Run from the repository root with dedicated disposable databases.
// node bench/replay-retention.mjs ../baseline ../other-candidate .
// PG_URL, REDIS_URL and REPLICA_URL name a database, a primary and its replica.
import { pathToFileURL } from 'node:url';
import { resolve } from 'node:path';
import { randomUUID } from 'node:crypto';
import { createPgClient } from '../src/postgres/index.js';
import { createRedisClient } from '../src/redis/index.js';

const paths = process.argv.slice(2);
const { PG_URL, REDIS_URL, REPLICA_URL, ROUNDS = 8, COUNT = 4096 } = process.env;
if (!paths.length || !PG_URL || !REDIS_URL || !REPLICA_URL) throw new Error('Supply source directories and database URLs');
const pg = createPgClient({ connectionString: PG_URL, autoShutdown: false });
// Each source tree assigns its own names to cached Lua scripts.
const clients = new Map([...new Set(paths)].map(path => [path, createRedisClient({ url: REDIS_URL, autoShutdown: false })]));
const replica = createRedisClient({ url: REPLICA_URL, autoShutdown: false });
const size = 1000;
const table = 'bench_' + randomUUID().replaceAll('-', '');
const platform = { publish() { return true; } };

async function replicatedWrites(primary) {
	if (await primary.redis.wait(1, 2000) !== 1) throw new Error('Replica behind');
	const stats = await replica.redis.info('commandstats');
	let total = 0, framing = 0;
	for (const match of stats.matchAll(/^cmdstat_(set|incr|xadd|zadd|zremrangebyrank|pexpireat|expireat|multi|exec):calls=(\d+)/gm)) {
		if (match[1] === 'multi' || match[1] === 'exec') framing += Number(match[2]);
		else total += Number(match[2]);
	}
	return { total, framing };
}

async function measure(dir, kind, round) {
	const primary = clients.get(dir);
	const postgres = kind === 'postgres';
	const backend = postgres ? 'postgres' : 'redis';
	const { createReplay } = await import(pathToFileURL(resolve(dir, 'src', backend, 'replay.js')));
	const store = postgres
		? createReplay(pg, { table, size, cleanupInterval: 0 })
		: createReplay(primary, { size, ttlSeconds: 60, ...(kind === 'stream' && { storage: 'stream' }) });
	const topic = randomUUID();
	const times = new Float64Array(Number(COUNT));
	const data = { value: 'sample' };
	const publish = async i => {
		const result = await store.publish(platform, topic, 'change', data);
		if (result.outcome !== 'committed' || result.seq !== i) throw result.error || new Error('Invalid sequence');
	};
	try {
		const warm = size + 256;
		for (let i = 1; i <= warm; i++) await publish(i);
		const before = postgres ? 0 : await replicatedWrites(primary);
		const start = performance.now();
		for (let i = 0; i < times.length; i++) {
			const t = performance.now();
			await publish(warm + i + 1);
			times[i] = performance.now() - t;
		}
		const perSecond = 1000 * times.length / (performance.now() - start);
		const after = postgres ? null : await replicatedWrites(primary);
		const writes = postgres ? undefined : (after.total - before.total) / times.length;
		const commands = postgres ? undefined : writes + (after.framing - before.framing) / times.length;
		if (writes < 3) throw new Error('Replica did not receive all publishes');
		const p99us = times.sort()[Math.ceil(times.length * 0.99) - 1] * 1000;
		console.log(JSON.stringify({ kind, dir, round, perSecond, p99us, writes, commands }));
	} finally {
		await store.clearTopic(topic);
		store.destroy?.();
	}
}

try {
	for (let round = 0; round < Number(ROUNDS); round++) {
		for (const kind of ['postgres', 'sorted', 'stream']) {
			const dirs = kind === 'postgres' ? paths : [paths[0], paths.at(-1)];
			for (const dir of round % 2 ? dirs.toReversed() : dirs) await measure(dir, kind, round);
		}
	}
} finally {
	await Promise.all([pg.end(), replica.quit(), ...Array.from(clients.values(), client => client.quit())]);
}
