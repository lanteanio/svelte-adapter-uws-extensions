// INTEGRATION_REDIS_URL=redis://127.0.0.1:26379 node bench/redis-presence-recovery.mjs [baseline directory]
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { createRedisClient } from '../src/redis/index.js';
import { createPresence } from '../src/redis/presence.js';
import { mockPlatform } from '../test/helpers/mock-platform.js';
import { mockWs } from '../test/helpers/mock-ws.js';

const url = process.env.INTEGRATION_REDIS_URL;
assert(url, 'Set INTEGRATION_REDIS_URL to an isolated local Redis');
const variants = [['current', createPresence]];
if (process.argv[2]) {
	const path = pathToFileURL(resolve(process.argv[2], 'src/redis/presence.js'));
	variants.push(['baseline', (await import(path)).createPresence]);
}
const count = 8192, rounds = 31;
const events = Array.from({ length: count }, (_, i) => JSON.stringify({
	instanceId: 'publisher', topic: 'room', event: 'fields',
	payload: { key: 'u' + (i % 256), durable: { value: i }, transient: {} }
}));

// Measure the ordinary subscriber path, including Redis delivery, decoding,
// coalescing and one flush. Alternate order and omit the first three pairs.
async function measure([name, create]) {
	const client = createRedisClient({ url, keyPrefix: randomUUID() + ':', autoShutdown: false });
	let received = 0, done;
	const duplicate = client.duplicate.bind(client);
	client.duplicate = opts => {
		const sub = duplicate(opts);
		sub.on('message', () => { if (++received === count) done(); });
		return sub;
	};
	const tracker = create(client, { topicThrottle: 60000, heartbeat: 60000 });
	const platform = mockPlatform();
	await tracker.sync(mockWs({}), 'room', platform);
	const channel = client.key('presence:events:room');
	const samples = [];
	return {
		async round(warm) {
			received = 0;
			const end = Promise.withResolvers();
			done = end.resolve;
			const pipeline = client.redis.pipeline();
			for (const event of events) pipeline.publish(channel, event);
			const start = performance.now();
			const replies = await pipeline.exec();
			assert(replies.every(([err, n]) => !err && n === 1));
			await end.promise;
			tracker.flushDiffs();
			const elapsed = performance.now() - start;
			const [frame] = platform.published.splice(0);
			assert.equal(frame.data.updates.u255.value, count - 1);
			assert.equal(Object.keys(frame.data.updates).length, 256);
			if (!warm) samples.push(elapsed);
		},
		async finish() {
			tracker.destroy();
			await client.quit();
			samples.sort((a, b) => a - b);
			console.log(name, count, 'events, ms (min, median, max):',
				...[samples[0], samples[Math.floor(samples.length / 2)], samples.at(-1)].map(n => n.toFixed(2)));
		}
	};
}

const runs = await Promise.all(variants.map(measure));
try {
	for (let i = 0; i < rounds + 3; i++) for (const run of runs.reverse()) await run.round(i < 3);
} finally {
	for (const run of runs) await run.finish();
}
