import { once } from 'node:events';
import { vi, expect } from 'vitest';
import { createTestServer } from 'svelte-adapter-uws/testing';
import WebSocket from 'ws';

/**
 * A real uWebSockets.js server and its real clients. `frames` collects what a
 * client received, `ws` is the server side of the same connection.
 */
export async function nativeServer(handler = {}, options = {}) {
	const server = await createTestServer({ ...options, handler });
	const sockets = [];
	return {
		platform: server.platform,
		async connect(id = 'anonymous') {
			const known = new Set(server.wsConnections);
			const socket = new WebSocket(server.wsUrl.replace('localhost', '127.0.0.1') + '?' + id);
			sockets.push(socket);
			const frames = [];
			socket.on('message', (data) => frames.push(JSON.parse(data.toString())));
			await once(socket, 'open');
			const ws = [...server.wsConnections].find((connection) => !known.has(connection));
			return {
				ws,
				socket,
				frames,
				send: (frame) => socket.send(JSON.stringify(frame)),
				of: (topic, event) => frames.filter((f) => f.topic === topic && (!event || f.event === event)),
				until: (frame) => vi.waitFor(() => expect(frames).toContainEqual(expect.objectContaining(frame)), 5000)
			};
		},
		async close() {
			for (const socket of sockets) socket.terminate();
			await server.close();
		}
	};
}

/** Reads the id that `connect(id)` put into the query. */
export const upgradeById = ({ url }) => ({ id: url.split('?')[1] });
