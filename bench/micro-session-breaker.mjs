// Set BENCH_SRC to the baseline src directory and INTEGRATION_REDIS_URL
// to a local test Redis. BENCH_CURRENT_SRC overrides the current src and
// BENCH_ROUNDS changes the round count. Run with node bench/micro-session-breaker.mjs.
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { resolve } from 'node:path';
import { performance } from 'node:perf_hooks';
import { pathToFileURL } from 'node:url';
import { createRedisClient } from '../src/redis/index.js';

const { BENCH_SRC, BENCH_CURRENT_SRC, BENCH_ROUNDS, INTEGRATION_REDIS_URL: url } = process.env;
if (!BENCH_SRC || !url) throw new Error('Set BENCH_SRC and INTEGRATION_REDIS_URL');
const width = 64;
const rounds = Number(BENCH_ROUNDS) || 31;
const client = createRedisClient({ url, autoShutdown: false, keyPrefix: 'bench:' + randomUUID() + ':' });

async function setup(src) {
	const { createDistributedSession } = await import(new URL('redis/session.js', src));
	const { createCircuitBreaker } = await import(new URL('shared/breaker.js', src));
	const breaker = createCircuitBreaker();
	const create = () => createDistributedSession(client, { breaker, refreshOnGet: false });
	const store = create();
	const data = { id: 1 };
	await store.set('item', data);
	return {
		breaker,
		read: () => store.get('item'),
		write: () => store.set('item', data),
		// Each fresh store must renew coverage before its first write.
		renew: () => create().set('item', data)
	};
}

async function measure(store, name, totals) {
	const cpu = process.cpuUsage();
	const start = performance.now();
	const results = await Promise.all(Array.from({ length: width }, store[name]));
	totals.wall += (performance.now() - start) * 1000;
	const { user, system } = process.cpuUsage(cpu);
	totals.cpu += user + system;
	if (name === 'read') for (const result of results) assert.equal(result.id, 1);
}

function quartiles(values) {
	const sorted = values.toSorted((a, b) => a - b);
	return [0.25, 0.5, 0.75].map(p => sorted[Math.floor(p * sorted.length)].toFixed(2)).join('/');
}

function sum(values) {
	return values.reduce((total, value) => total + value, 0);
}

try {
	await client.redis.ping();
	const current = BENCH_CURRENT_SRC ? pathToFileURL(resolve(BENCH_CURRENT_SRC) + '/') : new URL('../src/', import.meta.url);
	const variants = [await setup(pathToFileURL(resolve(BENCH_SRC) + '/')), await setup(current)];
	console.log(`${rounds} rounds, ${width} concurrent operations, p25/median/p75 in us/op`);
	for (const name of ['read', 'write', 'renew']) {
		const samples = [];
		const pairs = name === 'renew' ? 32 : 80;
		for (let round = -4; round < rounds; round++) {
			const totals = variants.map(() => ({ wall: 0, cpu: 0 }));
			for (let i = 0; i < pairs; i++) {
				for (const index of i % 2 ? [1, 0] : [0, 1]) {
					await measure(variants[index], name, totals[index]);
				}
			}
			if (round >= 0) samples.push(totals);
		}
		for (const metric of ['wall', 'cpu']) {
			const before = samples.map(([a]) => a[metric] / (pairs * width));
			const after = samples.map(([, b]) => b[metric] / (pairs * width));
			const changes = after.map((v, i) => (v / before[i] - 1) * 100);
			const aggregate = (sum(after) / sum(before) - 1) * 100;
			console.log(`${name} ${metric} baseline ${quartiles(before)}, current ${quartiles(after)}, paired % ${quartiles(changes)}, aggregate % ${aggregate.toFixed(2)}`);
		}
	}
	for (const { breaker } of variants) {
		assert.equal(breaker.state, 'healthy');
		breaker.destroy();
	}
	await client.redis.del(client.key('sess:item'), client.key('sess:identity:v1:legacy-active'));
} finally {
	await client.quit();
}
