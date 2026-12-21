// Run against the standalone integration Redis with BENCH_REDIS_URL set.
// node bench/04-session-read.mjs src/redis/session-old.js --control   (A/A)
// node bench/04-session-read.mjs src/redis/session-old.js             (A/B)
// For A/B, save the earlier session.js beside the current one so both
// versions use the same dependencies, client, keys and Redis connection.

import assert from 'node:assert/strict';
import { pathToFileURL } from 'node:url';
import { createRedisClient } from '../src/redis/index.js';
import { createDistributedSession } from '../src/redis/session.js';

const path = process.argv.slice(2).find(arg => arg !== '--control');
const baseline = path ? pathToFileURL(path) : new URL('../src/redis/session.js', import.meta.url);
const { createDistributedSession: before } = await import(baseline.href + '?baseline');
const control = !path || process.argv.includes('--control');
const after = control ? (await import(baseline.href + '?control')).createDistributedSession : createDistributedSession;
const url = process.env.BENCH_REDIS_URL || process.env.INTEGRATION_REDIS_URL || 'redis://127.0.0.1:26379';
const client = createRedisClient({ url, keyPrefix: 'bench:session:' + process.pid + ':', autoShutdown: false });
const ttl = 600_000;
const data = { userId: 42, role: 'admin' };
const options = { ttl, identify: ctx => ctx.token };
const stores = [before(client, options), after(client, options)];

function summary(samples) {
	const sorted = samples.toSorted((a, b) => a - b);
	const mid = sorted.length / 2;
	const median = (sorted[mid - 1] + sorted[mid]) / 2;
	return median.toFixed(3) + ' [' + sorted[0].toFixed(3) + ', ' + sorted.at(-1).toFixed(3) + ']';
}

async function compare(name, token, read, burst) {
	const key = client.key('sess:' + token);
	const raw = await client.redis.get(key);
	const samples = [[], []];
	const ttls = [];
	const count = burst ? 3000 : 300;
	const pairs = burst ? 50 : 10;
	for (let round = 0; round <= pairs; round++) {
		for (const i of round % 2 ? [0, 1] : [1, 0]) {
			await client.redis.pexpire(key, ttl / 2);
			let values = [];
			const start = performance.now();
			if (burst) {
				for (let j = 0; j < count; j++) values.push(read[i]());
				values = await Promise.all(values);
			} else {
				for (let j = 0; j < count; j++) values.push(await read[i]());
			}
			const ms = performance.now() - start;
			const left = await client.redis.pttl(key);
			assert(left > ttl * 0.9 && left <= ttl, 'unexpected PTTL ' + left);
			assert.equal(await client.redis.get(key), raw);
			for (const value of values) assert.deepEqual(value, data);
			ttls.push(left);
			if (round) samples[i].push(burst ? ms : ms / count);
		}
	}
	console.log(name, pairs, 'pairs', burst ? 'ms/3000' : 'ms/read', 'A', summary(samples[0]), 'B', summary(samples[1]), 'PTTL', Math.min(...ttls), Math.max(...ttls));
}

try {
	console.log(process.version, (await client.redis.info('server')).match(/redis_version:[^\r\n]+/)[0], control ? 'A/A' : 'A/B', 'median [min, max]');
	for (const store of stores) await store.set('raw', data);
	const token = await stores[0].create(data);
	const get = stores.map(store => () => store.get('raw'));
	const load = stores.map(store => {
		const { upgrade } = store.withHooks();
		return async () => {
			const userData = await upgrade({ token });
			return store.of({ getUserData: () => userData });
		};
	});
	for (const burst of [false, true]) {
		await compare('get', 'raw', get, burst);
		await compare('withHooks', token, load, burst);
	}
} finally {
	try { await stores[0].clear(); }
	finally { await client.quit(); }
}
