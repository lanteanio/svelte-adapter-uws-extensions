import { once } from 'node:events';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';

// Wait for the registry hooks as well as the WebSocket handshake. The adapter
// invokes both hooks without waiting for their Redis writes.
export async function serveRegistry(registry) {
	const tabs = new Map();
	const server = await createTestServer({ handler: {
		upgrade: ({ headers }) => ({
			tab: headers['x-tab'], user: headers['x-user'], sid: headers['x-session']
		}),
		open(ws, ctx) {
			const tab = tabs.get(ws.getUserData().tab);
			tab.opened = registry.hooks.open(ws, ctx);
			return tab.opened;
		},
		close(ws, ctx) {
			const tab = tabs.get(ws.getUserData().tab);
			tab.closed = registry.hooks.close(ws, ctx);
			return tab.closed;
		}
	} });

	async function connect(tab, user = 'user', sid = '', { waitForOpen = true } = {}) {
		const hooks = {};
		tabs.set(tab, hooks);
		const headers = { 'x-tab': tab, 'x-user': user, 'x-session': sid };
		const socket = server.track(new WebSocket(server.wsUrl, { headers }));
		const frames = [];
		function receive(frame) {
			if (frame.type === 'batch') frame.events.forEach(receive);
			else if (frame.type === 'request') {
				socket.send(JSON.stringify({ type: 'reply', ref: frame.ref, data: tab }));
			} else if (frame.topic === 'updates') frames.push(frame);
		}
		socket.on('message', raw => receive(JSON.parse(raw.toString())));
		await once(socket, 'open');
		if (waitForOpen) await hooks.opened;
		return {
			frames, opened: hooks.opened,
			async close() {
				const closed = once(socket, 'close');
				socket.close();
				await closed;
				await hooks.closed;
				tabs.delete(tab);
			}
		};
	}

	return { registry, connect, close: () => server.close() };
}
