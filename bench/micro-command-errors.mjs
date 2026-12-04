// Measure the Redis error hook's cost on normal pub/sub events. This measures
// event dispatch only, without Redis traffic or a subscriber's application work.
import { performance } from 'node:perf_hooks';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import Redis from 'ioredis';

const hookModule = process.env.BENCH_SRC
	? pathToFileURL(resolve(process.env.BENCH_SRC, 'shared/command-errors.js'))
	: new URL('../src/shared/command-errors.js', import.meta.url);
const { keepCommandDataOutOfErrors } = await import(hookModule.href);

const raw = new Redis({ lazyConnect: true });
const cleaned = new Redis({ lazyConnect: true });
keepCommandDataOutOfErrors(cleaned);
let received = 0;
for (const redis of [raw, cleaned]) redis.on('message', () => { received++; });

const iterations = 1_000_000;
const runs = Array.from({ length: 10 }, (_, index) => index % 2 ? [cleaned, raw] : [raw, cleaned]);
const samples = new Map([[raw, []], [cleaned, []]]);

function dispatch(redis) {
	const start = performance.now();
	for (let i = 0; i < iterations; i++) redis.emit('message', 'cursor:updates', '{}');
	return (performance.now() - start) * 1_000_000 / iterations;
}

dispatch(raw);
dispatch(cleaned);
for (const pair of runs) for (const redis of pair) samples.get(redis).push(dispatch(redis));
if (received !== iterations * (runs.length * 2 + 2)) throw new Error('Unequal message delivery');
for (const [redis, values] of samples) {
	const sorted = values.toSorted((a, b) => a - b);
	console.log(`${redis === raw ? 'unwrapped' : 'error hook'}: ${sorted[4].toFixed(2)} ns/event median, ${sorted[0].toFixed(2)}-${sorted.at(-1).toFixed(2)} ns/event range`);
	redis.disconnect();
}
