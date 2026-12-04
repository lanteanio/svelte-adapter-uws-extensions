// Compare the standalone cursor relay on two local source trees with installed
// dependencies. Start disposable standalone Redis and point both trees at it.
//   docker compose -p cursor-bench -f test/integration/docker-compose.yml up -d --wait redis
//   node bench/micro-cursor-relay.mjs ../baseline [../candidate]
//   docker compose -p cursor-bench -f test/integration/docker-compose.yml down
// INTEGRATION_REDIS_HOST_PORT overrides the default host port, 56379.

import { randomUUID } from 'node:crypto';
import { resolve } from 'node:path';
import { performance } from 'node:perf_hooks';
import { fileURLToPath, pathToFileURL } from 'node:url';

const port = Number(process.env.INTEGRATION_REDIS_HOST_PORT) || 56379;
const batchSize = 512;
const batchesPerRound = 12;
const rounds = 12;
const user = { id: 'mover' };

async function openRelay(root, label) {
	const load = path => import(pathToFileURL(resolve(root, path)).href);
	const { createRedisClient } = await load('src/redis/index.js');
	const { createRedisIo } = await load('src/redis/cursor/redis-io.js');
	const client = createRedisClient({ url: 'redis://127.0.0.1:' + port, autoShutdown: false });
	const channel = 'bench:cursor-relay:' + randomUUID();
	const observer = client.duplicate({ enableReadyCheck: false });
	let waiting;
	observer.on('message', (receivedChannel, raw) => {
		if (receivedChannel !== channel || !waiting) return;
		try {
			const frame = JSON.parse(raw);
			if (frame.event !== 'update' || frame.payload.data.x !== waiting.received++) {
				throw new Error(label + ' sent an unexpected cursor frame');
			}
			if (waiting.received === batchSize) waiting.resolve(performance.now());
		} catch (error) { waiting.reject(error); }
	});
	const io = createRedisIo({ client, redis: client.redis, channel, instanceId: label, cursorTtl: 30, activeTopics: new Set() });
	const close = async () => { io.dispose(); await client.quit(); };
	try {
		await Promise.all([client.redis.ping(), observer.subscribe(channel)]);
	} catch (error) {
		await close();
		throw error;
	}
	return {
		label,
		close,
		async runBatch() {
			const complete = Promise.withResolvers();
			waiting = { ...complete, received: 0 };
			const timeout = setTimeout(() => complete.reject(new Error(label + ' did not deliver the complete batch')), 5000);
			try {
				const started = performance.now();
				for (let x = 0; x < batchSize; x++) io.relay('room', 'update', { key: 'socket', user, data: { x, y: 1 } });
				const enqueued = performance.now();
				const delivered = await complete.promise;
				return { enqueueMs: enqueued - started, deliveryMs: delivered - started };
			} finally {
				clearTimeout(timeout);
				waiting = null;
			}
		}
	};
}

function median(values) {
	const sorted = [...values].sort((a, b) => a - b);
	return (sorted[Math.floor((sorted.length - 1) / 2)] + sorted[Math.floor(sorted.length / 2)]) / 2;
}

function spread(values) {
	return { median: median(values), min: Math.min(...values), max: Math.max(...values) };
}

async function measureRound(relay) {
	const samples = [];
	for (let i = 0; i < batchesPerRound; i++) samples.push(await relay.runBatch());
	return {
		enqueueMs: median(samples.map(sample => sample.enqueueMs)),
		deliveryMs: median(samples.map(sample => sample.deliveryMs))
	};
}

const [baseline, candidate = fileURLToPath(new URL('../', import.meta.url))] = process.argv.slice(2);
if (!baseline) throw new Error('Usage: node bench/micro-cursor-relay.mjs <baseline-tree> [candidate-tree]');
const relays = [];
try {
	relays.push(await openRelay(baseline, 'baseline'));
	relays.push(await openRelay(candidate, 'candidate'));
	for (let i = 0; i < 10; i++) for (const relay of relays) await relay.runBatch();
	const samples = { baseline: [], candidate: [] };
	for (let round = 0; round < rounds; round++) {
		const order = round % 2 === 0 ? relays : [...relays].reverse();
		for (const relay of order) samples[relay.label].push(await measureRound(relay));
	}
	const summary = Object.fromEntries(['enqueueMs', 'deliveryMs'].map(metric => {
		const before = samples.baseline.map(sample => sample[metric]);
		const after = samples.candidate.map(sample => sample[metric]);
		const change = before.map((value, i) => (after[i] / value - 1) * 100);
		return [metric, { baseline: spread(before), candidate: spread(after), pairedChangePct: spread(change) }];
	}));
	console.log(JSON.stringify({ node: process.version, batchSize, batchesPerRound, rounds, summary, samples }, null, 2));
} finally {
	await Promise.all(relays.map(relay => relay.close()));
}
