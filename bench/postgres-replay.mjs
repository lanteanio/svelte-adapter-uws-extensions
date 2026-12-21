// REPLAY_PG_URL must point to a disposable database. Pass the old src directory
// to interleave two baseline runs and the current code. Run on Linux for 1ms timers.
// REPLAY_PG_URL=... node bench/postgres-replay.mjs ./old/src
// CASE=delayed-10-1-1 selects path, pool size, callers and topics for a repeat.
import { once } from 'node:events';
import { connect, createServer } from 'node:net';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

const url = new URL(process.env.REPLAY_PG_URL);
const rounds = Number(process.env.ROUNDS ?? 5);
const duration = Number(process.env.SAMPLE_MS ?? 1200);
const table = 'bench_replay_publish';
const platform = { publish() { return true; } };

async function load(src) {
	const { createPgClient } = await import(new URL('postgres/index.js', src));
	const { createReplay } = await import(new URL('postgres/replay.js', src));
	return { createPgClient, createReplay };
}

const current = await load(new URL('../src/', import.meta.url));
const old = process.argv[2] && await load(pathToFileURL(resolve(process.argv[2]) + '/'));
const variants = old ? { old, current, control: old } : { current };

// Delay the actual reply, keeping the pg connection busy through the extra trip.
const proxy = createServer(front => {
	const back = connect(Number(url.port || 5432), url.hostname);
	front.setNoDelay();
	back.setNoDelay();
	front.pipe(back);
	back.on('data', data => setTimeout(() => front.write(data), 1));
	back.on('end', () => front.end());
	back.on('error', () => front.destroy());
	front.on('error', () => back.destroy());
	front.on('close', () => back.destroy());
});
proxy.listen(Number(process.env.PROXY_PORT ?? 37102), '127.0.0.1');
await once(proxy, 'listening');
const delayed = new URL(url);
delayed.hostname = '127.0.0.1';
delayed.port = String(proxy.address().port);

function percentile(times, q) {
	times.sort((a, b) => a - b);
	return +times[Math.floor(times.length * q)].toFixed(3);
}

async function sample(lib, db, max, callers, topics) {
	const client = lib.createPgClient({ connectionString: db.href, autoShutdown: false, options: { max } });
	// Keep retention and cleanup out of the measured interval.
	const store = lib.createReplay(client, { table, size: 10000000, ttlSeconds: 86400, cleanupInterval: 0 });
	try {
		await store.ready();
		await client.query(`TRUNCATE ${table}, ${table}_seq`);
		const ping = [];
		for (let i = 0; i < 31; i++) {
			const t = performance.now();
			await client.query('SELECT 1');
			ping.push(performance.now() - t);
		}
		let busy = 0, last = 0, integral = 0;
		function change(delta) {
			const now = performance.now();
			integral += busy * (now - last);
			last = now;
			busy += delta;
		}
		client.pool.on('acquire', () => change(1));
		client.pool.on('release', () => change(-1));
		async function run(ms) {
			const times = [];
			const start = last = performance.now();
			integral = 0;
			await Promise.all(Array.from({ length: callers }, async (_, i) => {
				const topic = 'room:' + (i % topics);
				let n = 0;
				do {
					const t = performance.now();
					const result = await store.publish(platform, topic, 'change', { n: n++ });
					if (result.outcome !== 'committed') throw result.error;
					times.push(performance.now() - t);
				} while (performance.now() - start < ms);
			}));
			const elapsed = performance.now() - start;
			if (busy !== 0) throw new Error('Unreleased connection');
			return {
				rtt: percentile(ping, 0.5), perSec: Math.round(times.length * 1000 / elapsed),
				p50: percentile(times, 0.5), p99: percentile(times, 0.99), busy: +(integral / elapsed).toFixed(2)
			};
		}
		await run(Math.max(250, duration / 4));
		return await run(duration);
	} finally {
		store.destroy();
		await client.end();
	}
}

try {
	const order = Object.keys(variants);
	for (let round = 1; round <= rounds; round++) {
		for (const db of [url, delayed]) for (const max of [10, 2]) {
			for (const [callers, topics] of [[1, 1], [50, 1], [50, 50]]) {
				const key = [db === url ? 'local' : 'delayed', max, callers, topics].join('-');
				if (process.env.CASE && process.env.CASE !== key) continue;
				for (const name of order) {
					const result = await sample(variants[name], db, max, callers, topics);
					console.log(JSON.stringify({ round, delayed: db === delayed, max, callers, topics, name, ...result }));
				}
				order.push(order.shift());
			}
		}
		order.push(order.shift());
	}
} finally {
	proxy.close();
}
