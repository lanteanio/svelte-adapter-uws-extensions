// Run against an idle, disposable local Redis 7.4+.
// node bench/micro-presence-json.mjs <port> [rounds] [calls per round]
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import Redis from 'ioredis';
import * as current from '../src/redis/presence/lua.js';

const [port, rounds = 21, calls = 500] = process.argv.slice(2).map(Number);
for (const n of [port, rounds, calls]) assert(Number.isSafeInteger(n) && n > 0);
const before = 'ac3e4968';
const source = name => execFileSync('git', ['show', before + ':src/redis/presence/' + name], { encoding: 'utf8' });
const url = js => 'data:text/javascript;base64,' + Buffer.from(js).toString('base64');
const baseline = await import(url(source('lua.js').replace('./lease.js', url(source('lease.js')))));
const redis = new Redis(port, '127.0.0.1');
const prefix = 'presence:{' + randomUUID() + '}:';
const keys = ['user', 'topic', 'pending'].map(name => prefix + name);
const data = { id: 'alice', name: 'Alice', roles: ['editor', 'member'], profile: { color: '#5050cc', zone: 'Europe/Berlin' } };
const identity = JSON.stringify(data);
const ts = 1800000000000, ttl = 180000, owner = randomUUID(), epoch = owner + ':0';
const receipt = 'erase:' + 'a'.repeat(43);

async function stats() {
	const info = await redis.info('commandstats');
	const [, count, us] = /cmdstat_evalsha:calls=(\d+),usec=(\d+)/.exec(info) || [null, 0, 0];
	return { count: Number(count), us: Number(us) };
}

// Take differences so INFO's rounded usec_per_call and earlier rounds do
// not influence a sample. Reject any failed or fenced call.
async function measure(enqueue, accepted) {
	const pipe = redis.pipeline();
	for (let i = 1; i <= calls; i++) enqueue(pipe, i);
	const start = await stats();
	const replies = await pipe.exec();
	const end = await stats();
	assert.equal(end.count - start.count, calls);
	for (const [error, reply] of replies) {
		if (error) throw error;
		assert(accepted(reply));
	}
	return (end.us - start.us) / calls;
}

async function sample(scripts, fields) {
	const [join, commit, update] = await Promise.all([scripts.JOIN_SCRIPT, scripts.FINALIZE_JOIN_SCRIPT, scripts.UPDATE_SCRIPT]
		.map(script => redis.script('LOAD', script)));
	const entry = JSON.stringify({ data, ts });
	const token = i => owner + ':' + i;
	const reserve = (pipe, i) => pipe.evalsha(join, 3, ...keys, owner, data.id, entry, ts, ttl, token(i), '0', receipt);
	const finalize = (pipe, i) => pipe.evalsha(commit, 3, ...keys, owner, data.id, token(i), epoch, i + 1, identity, ts, ttl, '0');
	const names = Object.keys(fields);
	const expected = { ...fields };
	const patch = (pipe, i) => {
		const name = names[(i - 1) % names.length];
		const value = (Math.floor((i - 1) / names.length) % 2 ? 'c' : 'b').repeat(fields[name].length);
		expected[name] = value;
		const args = scripts.UPDATE_SCRIPT === baseline.UPDATE_SCRIPT
			? [JSON.stringify({ [name]: value }), ts, ttl, '0', epoch]
			: [ts, ttl, '0', epoch, JSON.stringify(name), JSON.stringify(value)];
		return pipe.evalsha(update, 2, keys[1], keys[2], data.id, ...args);
	};
	await redis.del(...keys);
	await reserve(redis, 0);
	await finalize(redis, 0);
	await redis.hset(keys[1], data.id, JSON.stringify({ data, ts, fields }));
	// Every reservation has a distinct generation. Commit them in order so
	// each promotion writes both rows and we can time each script separately.
	const reserveUs = await measure(reserve, r => r[2] === 1);
	const commitUs = await measure(finalize, r => r[4] > 1);
	const updateUs = await measure(patch, r => r > 1);
	assert.equal(JSON.parse(await redis.hget(keys[2], data.id)).revision, 1 + 2 * calls);
	assert.deepEqual(JSON.parse(await redis.hget(keys[1], data.id)), { data, ts, fields: expected });
	return { reserve: reserveUs, commit: commitUs, join: reserveUs + commitUs, update: updateUs };
}

try {
	console.log((await redis.info('server')).match(/redis_version:.+/)[0], { rounds, calls });
	for (const [count, size] of [[5, 18], [100, 57]]) {
		const fields = Object.fromEntries(Array.from({ length: count }, (_, i) => ['field' + i, 'a'.repeat(size)]));
		console.log(Buffer.byteLength(JSON.stringify({ data, ts, fields })), 'bytes,', count, 'fields. EVALSHA us/call, median [p10, p90]');
		const samples = { [before]: [], current: [] };
		for (let i = 0; i <= rounds; i++) {
			const order = [[before, baseline], ['current', current]];
			for (const [name, scripts] of i % 2 ? order : order.reverse()) {
				const result = await sample(scripts, fields);
				if (i) samples[name].push(result);
			}
		}
		for (const [name, results] of Object.entries(samples)) {
			for (const key of Object.keys(results[0])) {
				const values = results.map(row => row[key]).sort((a, b) => a - b);
				const at = p => values[Math.floor(values.length * p)].toFixed(2);
				console.log(name, key, at(0.5), '[' + at(0.1) + ', ' + at(0.9) + ']');
			}
		}
		for (const key of ['join', 'update']) {
			const changes = samples.current.map((row, i) => 100 * (row[key] / samples[before][i][key] - 1)).sort((a, b) => a - b);
			const at = p => changes[Math.floor(rounds * p)].toFixed(2);
			console.log('paired', key, '%', at(0.5), '[' + at(0.1) + ', ' + at(0.9) + ']');
		}
	}
} finally {
	try { await redis.del(...keys); } finally { redis.disconnect(); }
}
