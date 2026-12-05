// Each observation runs in a fresh process. Set CURSOR_BENCH_ROUNDS,
// CURSOR_BENCH_ITERATIONS and CURSOR_BENCH_REDIS_URL to override the defaults.
import { spawnSync } from 'node:child_process';
import { performance } from 'node:perf_hooks';
import { fileURLToPath } from 'node:url';
import Redis from 'ioredis';
import { ERASE_FIELD, SNAPSHOT_SCRIPT, erasureStateKey } from '../src/redis/cursor/erase.js';

const url = process.env.CURSOR_BENCH_REDIS_URL || 'redis://127.0.0.1:56379';
const scriptPath = fileURLToPath(import.meta.url);
const widths = [1, 8, 64];

function percentile(sorted, fraction) {
	return sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * fraction))];
}

function distribution(values) {
	const sorted = [...values].sort((a, b) => a - b);
	return {
		p50: percentile(sorted, 0.5),
		p95: percentile(sorted, 0.95),
		p99: percentile(sorted, 0.99),
		mean: values.reduce((sum, value) => sum + value, 0) / values.length
	};
}

async function measure(mode, width, iterations) {
	const redis = new Redis(url, { lazyConnect: true });
	await redis.connect();
	redis.defineCommand('fencedSnapshot', { lua: SNAPSHOT_SCRIPT });
	const key = `bench:cursor:{snapshot:${process.pid}:${mode}:${width}}`;
	const stateKey = erasureStateKey(key);
	const fields = [];
	const args = [ERASE_FIELD, 60];
	for (let i = 0; i < width; i++) {
		const field = `connection:${i}`;
		const value = JSON.stringify({ user: 'mover', data: { x: i, y: i }, activation: 1, ts: Date.now() });
		fields.push(field, value);
		args.push(field, value);
	}
	const write = mode === 'legacy'
		? () => redis.pipeline().hset(key, ...fields).expire(key, 60).exec()
		: () => redis.fencedSnapshot(2, key, stateKey, ...args);
	try {
		for (let i = 0; i < 200; i++) await write();
		const samples = [];
		for (let i = 0; i < iterations; i++) {
			const started = performance.now();
			await write();
			samples.push((performance.now() - started) * 1000);
		}
		return distribution(samples);
	} finally {
		await redis.del(key, stateKey);
		await redis.quit();
	}
}

function runPaired(rounds, iterations) {
	const results = [];
	for (let round = 0; round < rounds; round++) {
		for (const width of widths) {
			const modes = round % 2 === 0 ? ['legacy', 'fenced'] : ['fenced', 'legacy'];
			const row = { round: round + 1, width };
			for (const mode of modes) {
				const child = spawnSync(process.execPath, [scriptPath, '--measure', mode, String(width), String(iterations)], {
					cwd: new URL('..', import.meta.url),
					encoding: 'utf8',
					env: { ...process.env, CURSOR_BENCH_REDIS_URL: url }
				});
				if (child.status !== 0) throw new Error(child.stderr || child.stdout || `benchmark exited ${child.status}`);
				row[mode] = JSON.parse(child.stdout);
			}
			row.delta = (row.fenced.p50 / row.legacy.p50 - 1) * 100;
			results.push(row);
			console.log(JSON.stringify(row));
		}
	}
	console.log('Summary of round medians (microseconds):');
	for (const width of widths) {
		const rows = results.filter(row => row.width === width);
		const legacy = distribution(rows.map(row => row.legacy.p50));
		const fenced = distribution(rows.map(row => row.fenced.p50));
		const delta = (fenced.p50 / legacy.p50 - 1) * 100;
		console.log(JSON.stringify({ width, legacy, fenced, medianDelta: delta }));
	}
}

const args = process.argv.slice(2);
if (args[0] === '--measure') {
	const result = await measure(args[1], Number(args[2]), Number(args[3]));
	process.stdout.write(JSON.stringify(result));
} else {
	runPaired(Number(process.env.CURSOR_BENCH_ROUNDS) || 14, Number(process.env.CURSOR_BENCH_ITERATIONS) || 1500);
}
