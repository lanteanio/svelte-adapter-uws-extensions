// Start the disposable Redis from test/integration/docker-compose.yml.
// Run with --parse for the manual JSON handler, then without for direct dispatch.
// INTEGRATION_REDIS_HOST_PORT selects the local Redis port.
import { randomUUID } from 'node:crypto';
import { on } from 'node:events';
import { performance } from 'node:perf_hooks';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { createRedisClient } from '../src/redis/index.js';
import { createCursor } from '../src/redis/cursor.js';

const port = Number(process.env.INTEGRATION_REDIS_HOST_PORT) || 26379;
const client = createRedisClient({ url: 'redis://127.0.0.1:' + port, keyPrefix: 'moves:' + randomUUID() + ':', autoShutdown: false });
const cursors = createCursor(client);
const { message, close } = cursors.hooks;
const dispatch = process.argv.includes('--parse')
	? (ws, ctx) => message(ws, { data: JSON.parse(Buffer.from(ctx.data).toString()), platform: ctx.platform })
	: message;
const topic = 'room', moves = 4096;
let server, closing, count, elapsed;
try {
	server = await createTestServer({ host: '127.0.0.1', handler: {
		upgrade: () => ({ id: 'mover' }),
		async open(ws, { platform }) {
			await cursors.attach(ws, topic, platform);
			platform.send(ws, topic, 'ready', {});
		},
		message(ws, ctx) {
			const start = performance.now();
			dispatch(ws, ctx);
			elapsed += performance.now() - start;
			count++;
		},
		close(ws, ctx) { closing = close(ws, ctx); return closing; }
	} });
	const socket = server.track(new WebSocket(server.wsUrl));
	async function until(match) {
		for await (const [raw] of on(socket, 'message', { signal: AbortSignal.timeout(10000) })) {
			const frame = JSON.parse(raw.toString());
			if (frame.type === 'batch' ? frame.events.some(match) : match(frame)) return;
		}
	}
	await until(frame => frame.event === 'ready');
	socket.send(JSON.stringify({ type: 'hello', caps: ['wire.ingress:1'] }));
	await until(frame => frame.type === 'ingress-ok');
	socket.send(JSON.stringify({ type: 'ingress-bind', id: 1, kind: 'cursor.move:1', target: { topic } }));
	await until(frame => frame.type === 'ingress-bound' && frame.id === 1);
	for (const wire of ['json', 'cursor.move:1']) {
		const samples = [];
		for (let round = 0; round < 17; round++) {
			count = elapsed = 0;
			for (let x = 0; x < moves; x++) {
				if (wire === 'json') socket.send(JSON.stringify({ type: 'cursor', topic, data: { x, y: round } }));
				else {
					const frame = Buffer.alloc(20);
					frame.set([3, 1, 1, 0]);
					frame.writeDoubleBE(x, 4);
					frame.writeDoubleBE(round, 12);
					socket.send(frame);
				}
			}
			// Default throttling coalesces moves. Require delivery of the last one.
			const last = entry => entry.data.x === moves - 1 && entry.data.y === round;
			await until(frame => frame.event === 'bulk' ? frame.data.some(last) : frame.event === 'update' && last(frame.data));
			if (count !== moves) throw new Error('Received ' + count + ' moves, expected ' + moves);
			if (round >= 4) samples.push(elapsed * 1e6 / moves);
		}
		samples.sort((a, b) => a - b);
		console.log(wire, 'hook ns/move', { min: samples[0], median: samples[6], max: samples.at(-1) });
	}
} finally {
	await server?.close();
	await closing;
	cursors.destroy();
	await client.quit();
}
