// PG_URL must point to a disposable database. Each side uses a fresh schema.
// node bench/task-admission.mjs ../baseline .
import { randomUUID } from 'node:crypto';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import pg from 'pg';

const connectionString = process.env.PG_URL;
const paths = process.argv.slice(2);
if (!connectionString || paths.length !== 2) throw new Error('Provide PG_URL and two checkout paths');
if (new URL(connectionString).searchParams.has('options')) throw new Error('PG_URL must not override the benchmark search path');
const count = Number(process.env.COUNT ?? 800);
const rounds = Number(process.env.ROUNDS ?? 8);
const input = 'x'.repeat(208);
const admin = new pg.Client({ connectionString });
const sides = [];
await admin.connect();
try {
	console.log((await admin.query("SELECT current_setting('fsync') AS fsync, current_setting('synchronous_commit') AS synchronous_commit")).rows[0]);
	for (const dir of paths) {
		const load = file => import(pathToFileURL(resolve(dir, 'src/postgres', file)));
		const { createPgClient } = await load('index.js');
		const { createTaskRunner } = await load('tasks.js');
		const schema = 'admit_' + randomUUID().replaceAll('-', '');
		await admin.query('CREATE SCHEMA ' + schema);
		const side = { dir, schema };
		sides.push(side);
		side.client = createPgClient({ connectionString, autoShutdown: false, options: { max: 10, options: '-c search_path=' + schema } });
		const { rows: [location] } = await side.client.query('SELECT current_schema() AS name');
		if (location.name !== schema) throw new Error('Benchmark schema is not isolated');
		side.runner = createTaskRunner(side.client, { dispatchInterval: 0, recoveryInterval: 0, cleanupInterval: 0 });
		await side.runner.ready();
		await sample(side, 10, 200);
	}
	for (const producers of [1, 10, 40]) {
		for (let round = 0; round < rounds; round++) {
			for (const side of round % 2 ? [...sides].reverse() : sides) {
				const result = await sample(side, producers, count);
				console.log(JSON.stringify({ dir: side.dir, producers, round, ...result }));
			}
		}
	}
} finally {
	for (const side of sides) {
		side.runner?.destroy();
		await side.client?.end();
		await admin.query('DROP SCHEMA ' + side.schema + ' CASCADE');
	}
	await admin.end();
}

async function sample({ runner }, producers, n) {
	const latency = [];
	const start = performance.now();
	await Promise.all(Array.from({ length: producers }, async (_, index) => {
		for (let i = index; i < n; i += producers) {
			const t = performance.now();
			await runner.enqueue('mail', { input });
			latency.push(performance.now() - t);
		}
	}));
	const rate = n * 1000 / (performance.now() - start);
	latency.sort((a, b) => a - b);
	return { rate, medianMs: latency[Math.floor(n / 2)], p99Ms: latency[Math.ceil(n * 0.99) - 1] };
}
