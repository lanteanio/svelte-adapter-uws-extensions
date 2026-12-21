// Run against standalone Redis with REDIS_URL set. To compare two source
// trees, set BENCH_SRC to the other tree's src directory. Alternate the
// order each round and require a committed sequence for every publish.
import { randomUUID } from 'node:crypto';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

const url = process.env.REDIS_URL;
if (!url) throw new Error('Set REDIS_URL to a standalone Redis test server');
const platform = { publish: () => true };
const concurrency = 64;

async function open(src, storage) {
	const { createRedisClient } = await import(new URL('redis/index.js', src));
	const { createReplay } = await import(new URL('redis/replay.js', src));
	const client = createRedisClient({ url, keyPrefix: 'bench:' + randomUUID() + ':', autoShutdown: false });
	const store = createReplay(client, { storage, size: 1000, ttlSeconds: 60 });
	const publish = () => store.publish(platform, 'room', 'msg', 'abcdefghij');
	let seq = 0;
	return {
		values: [],
		async measure(turns) {
			const start = performance.now();
			for (let i = 0; i < turns; i++) {
				const replies = await Promise.all(Array.from({ length: concurrency }, publish));
				for (const reply of replies) {
					if (reply.outcome !== 'committed' || reply.seq !== ++seq) throw new Error('Unexpected publish outcome');
				}
			}
			return Math.round(turns * concurrency * 1000 / (performance.now() - start));
		},
		async close() {
			try { await store.clear(); }
			finally { store.destroy(); await client.quit(); }
		}
	};
}

for (const storage of ['sortedset', 'stream']) {
	const runs = new Map();
	try {
		if (process.env.BENCH_SRC) {
			const src = pathToFileURL(resolve(process.env.BENCH_SRC) + '/');
			runs.set('baseline', await open(src, storage));
		}
		runs.set('current', await open(new URL('../src/', import.meta.url), storage));
		const order = [...runs.values()];
		for (const run of order) await run.measure(50);
		for (let i = 0; i < 12; i++) {
			for (const run of order) run.values.push(await run.measure(160));
			order.reverse();
		}
		for (const [label, { values }] of runs) {
			values.sort((a, b) => a - b);
			const median = (values[5] + values[6]) / 2;
			console.log(storage, label, median, 'publishes/s median, range', values[0], '-', values.at(-1));
		}
	} finally {
		await Promise.all([...runs.values()].map(run => run.close()));
	}
}
