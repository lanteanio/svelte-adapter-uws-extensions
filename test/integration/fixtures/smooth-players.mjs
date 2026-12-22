// Players of one room, each sending 60 command batches a second. They run in
// a worker so that they keep playing while the server's thread is blocked.
import { connect } from 'node:net';
import { once } from 'node:events';
import { parentPort, workerData } from 'node:worker_threads';
import { WebSocket } from 'ws';

const { url, room, players, batches, holdNetworkMs } = workerData;
const connections = await Promise.all(Array.from({ length: players }, async () => {
	let socket;
	const ws = new WebSocket(url, { createConnection: options => (socket = connect(options)) });
	await once(ws, 'open');
	return { ws, socket };
}));
parentPort.postMessage('connected');
await once(parentPort, 'message');

let sent = 0;
const send = () => {
	sent++;
	const cmd = sent === batches ? 'stop' : 'move';
	connections.forEach(({ ws }, player) => ws.send(JSON.stringify({ room, player: 'p' + player, batch: [{ id: sent, cmd }] })));
};
send();
if (holdNetworkMs > 0) {
	// A corked socket keeps its bytes, like a connection waiting for a
	// retransmission.
	for (const { socket } of connections) socket.cork();
	setTimeout(() => { for (const { socket } of connections) socket.uncork(); }, holdNetworkMs);
}
const start = performance.now();
const timer = setInterval(() => {
	const due = Math.min(batches, 1 + Math.floor((performance.now() - start) * 60 / 1000));
	while (sent < due) send();
	if (sent === batches) clearInterval(timer);
}, 5);
