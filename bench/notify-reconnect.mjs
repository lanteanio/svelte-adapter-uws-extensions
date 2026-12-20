// Set INTEGRATION_POSTGRES_URL to a disposable local Postgres database.
// Run with node bench/notify-reconnect.mjs. Use --observed-only for a
// bridge that sends recovery notices only on previously forwarded topics.
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { TEST_PLATFORM_CONTRACT } from 'svelte-adapter-uws/platform-contract';
import { createPgClient } from '../src/postgres/index.js';
import { createNotifyBridge } from '../src/postgres/notify.js';

const connectionString = process.env.INTEGRATION_POSTGRES_URL;
assert.equal(new URL(connectionString).hostname, '127.0.0.1');
const channel = 'bench_notify_reconnect';
const sockets = 32, topics = 32, messages = 2000;
const expected = process.argv.includes('--observed-only') ? 1 : sockets * topics;
const client = createPgClient({ connectionString, autoShutdown: false });
const server = await createTestServer({ handler: {} });
const peers = [];
let subscribed = 0, delivered, lastLive, lastGap, gaps;
async function until(check) {
	const deadline = performance.now() + 5000;
	while (!check()) {
		assert.ok(performance.now() < deadline, 'timed out waiting for WebSocket delivery');
		await delay(2);
	}
}

async function sample() {
	const bridge = createNotifyBridge(client, {
		channel, reconnectInterval: 0, platformContract: TEST_PLATFORM_CONTRACT
	});
	try {
		delivered = 0;
		gaps = new Set();
		await bridge.activate(server.platform);
		const start = performance.now();
		await client.query(`SELECT pg_notify($1, json_build_object(
			'topic', 'orders:0:0', 'event', 'created', 'data', n)::text)
			FROM generate_series(1, $2::int) AS n`, [channel, messages]);
		await until(() => delivered >= messages);
		assert.equal(delivered, messages);
		const cut = performance.now();
		await client.query('SELECT pg_terminate_backend($1, 5000)', [listener.processID]);
		await until(() => gaps.size >= expected);
		assert.equal(gaps.size, expected);
		return { liveMs: lastLive - start, recoveryMs: lastGap - cut };
	} finally { await bridge.deactivate(); }
}

let listener;
const open = client.createClient.bind(client);
client.createClient = () => (listener = open());
try {
	await Promise.all(Array.from({ length: sockets }, async (_, i) => {
		const ws = new WebSocket(server.wsUrl);
		peers.push(ws);
		ws.on('message', raw => {
			const frame = JSON.parse(raw);
			if (frame.type === 'subscribed') subscribed++;
			if (frame.event === 'created') {
				delivered++;
				lastLive = performance.now();
			}
			if (frame.event === '__realtime.gap') {
				gaps.add(frame.topic);
				lastGap = performance.now();
			}
		});
		await once(ws, 'open');
		for (let j = 0; j < topics; j++) ws.send(JSON.stringify({ type: 'subscribe', topic: 'orders:' + i + ':' + j, ref: j + 1 }));
	}));
	await until(() => subscribed === sockets * topics);
	console.log({ sockets, topicsPerSocket: topics, messages, expected });
	await sample();
	const results = [];
	for (let i = 0; i < 9; i++) results.push(await sample());
	for (const key of ['liveMs', 'recoveryMs']) {
		const values = results.map(row => row[key]).sort((a, b) => a - b);
		console.log(key, { min: values[0], median: values[4], max: values[8] });
	}
} finally {
	for (const ws of peers) ws.terminate();
	await server.close();
	await client.end();
}
