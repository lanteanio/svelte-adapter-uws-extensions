// What single operations may cost, as numbers that a slower form would break.
//
// BENCH_REDIS_URL=redis://127.0.0.1:26379 node --expose-gc bench/redis-paths.mjs [pattern]
//
// Use a Redis of its own. Ends with an error when a row is over its limit. The
// counts are the same on every machine. The times have limits that only another
// order of magnitude reaches.

import { constants, performance, PerformanceObserver } from 'node:perf_hooks';
import { setTimeout as sleep } from 'node:timers/promises';
import { createRedisClient } from '../src/redis/index.js';

const url = process.env.BENCH_REDIS_URL ?? process.env.INTEGRATION_REDIS_URL;
if (!url) throw new Error('Set BENCH_REDIS_URL to an isolated Redis');
const wanted = new RegExp(process.argv[2] ?? '.');

/** @type {Array<{ name: string, limit: number, measure: () => Promise<number> }>} */
const rows = [];
const row = (name, limit, measure) => { rows.push({ name, limit, measure }); };

async function withClient(work, options) {
	const client = createRedisClient({ url, keyPrefix: 'bench:' + process.pid + ':', autoShutdown: false, options });
	try {
		await client.redis.ping();
		return await work(client);
	} finally { await client.quit(); }
}

/** How many timers `work` sets. */
async function timersSetBy(work) {
	const native = globalThis.setTimeout;
	let count = 0;
	globalThis.setTimeout = function () { count++; return native.apply(this, arguments); };
	try { await work(); } finally { globalThis.setTimeout = native; }
	return count;
}

async function inBursts(redis, bursts, size) {
	for (let i = 0; i < bursts; i++) {
		const all = [];
		for (let j = 0; j < size; j++) all.push(redis.get('bench:none'));
		await Promise.all(all);
	}
}

row('client: timers for one command that is alone in flight', 0.1, () => withClient(async ({ redis }) =>
	await timersSetBy(async () => { for (let i = 0; i < 100; i++) await redis.ping(); }) / 100));

// Answered commands that something still holds are copied by every collection
// of the young generation, one after the other, and the process stands still.
row('client: pauses for garbage collection for 1,000 times 100 commands at once, ms', 30, () => withClient(async ({ redis }) => {
	await inBursts(redis, 500, 100);
	globalThis.gc?.();
	await sleep(20);
	let paused = 0;
	const observer = new PerformanceObserver((list) => {
		for (const { detail, duration } of list.getEntries()) if (detail.kind === constants.NODE_PERFORMANCE_GC_MINOR) paused += duration;
	});
	observer.observe({ entryTypes: ['gc'] });
	await inBursts(redis, 1000, 100);
	await sleep(20);
	observer.disconnect();
	return paused;
}));

let over = 0;
for (const { name, limit, measure } of rows) {
	if (!wanted.test(name)) continue;
	const begun = performance.now(), value = await measure();
	if (!(value <= limit)) over++;
	console.log(`${value <= limit ? 'ok  ' : 'OVER'} ${String(Number(value.toFixed(2))).padStart(8)}  limit ${String(limit).padEnd(6)} ${name} (${Math.round(performance.now() - begun)} ms)`);
}
if (over) console.log(`${over} of ${rows.length} rows are over their limit.`);
process.exit(over ? 1 : 0);
