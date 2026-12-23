// One visitor with the adapter's client. The client holds one connection per
// thread, so every visitor is a worker of their own.
import { parentPort, workerData } from 'node:worker_threads';
import { WebSocket } from 'ws';

const { url, room, id, reconnectInterval } = workerData;
globalThis.window = globalThis;
globalThis.WebSocket = class extends WebSocket {
	constructor(address, protocols) {
		super(address, protocols, { headers: { 'x-id': id } });
		this.on('error', () => {});
	}
};
const { connect, on } = await import('svelte-adapter-uws/client');
const connection = connect({ url, reconnectInterval });
on(room).subscribe(() => {});
parentPort.once('message', () => {
	connection.close();
	parentPort.postMessage('closed');
});
