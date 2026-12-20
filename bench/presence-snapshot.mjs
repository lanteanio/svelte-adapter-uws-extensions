// Round trips from a native WebSocket request through Redis to the decoded roster.
// INTEGRATION_REDIS_URL=redis://127.0.0.1:26379 node bench/presence-snapshot.mjs
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { createPresence } from '../src/redis/presence.js';
import { createBackendClient, resetBackendKeys } from '../test/integration/helpers/backend.js';

const client = createBackendClient({ keyPrefix: 'snapshot:' + randomUUID() + ':' });
const presence = createPresence(client, { key: 'id', binary: false, snapshotRateLimit: false });
let server;
try {
	server = await createTestServer({ handler: { ...presence.hooks, upgrade: () => ({ id: 'member' }) } });
	const socket = server.track(new WebSocket(server.wsUrl));
	await once(socket, 'open');
	const ws = [...server.wsConnections][0];
	const request = JSON.stringify({ type: 'presence-snapshot', topic: 'room' });
	let received = 0;
	function receive(frame) {
		if (frame.type === 'batch') return frame.events.forEach(receive);
		if (frame.topic === '__presence:room' && frame.event === 'state' && frame.data.member?.id === 'member') received++;
	}
	socket.on('message', data => receive(JSON.parse(data.toString())));
	async function sample(n) {
		const signal = AbortSignal.timeout(30000);
		const start = performance.now();
		for (let i = 0; i < n; i++) {
			const before = received;
			socket.send(request);
			while (received === before) await once(socket, 'message', { signal });
		}
		return (performance.now() - start) * 1000 / n;
	}
	if (await server.platform.subscribe(ws, 'room')) throw new Error('Room refused');
	while (!received) await once(socket, 'message', { signal: AbortSignal.timeout(5000) });
	await sample(250);
	const samples = [];
	for (let i = 0; i < 9; i++) samples.push(Math.round(await sample(500)));
	samples.sort((a, b) => a - b);
	console.log('500 snapshots per sample, us/round trip', samples, 'median', samples[4]);
} finally {
	await server?.close();
	presence.destroy();
	await resetBackendKeys(client);
	await client.quit();
}
