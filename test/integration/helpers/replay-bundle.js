import { once } from 'node:events';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { expect } from 'vitest';
import { WebSocket } from 'ws';
import { withCommonJsBundle } from '../../helpers/commonjs-bundle.js';

export async function checkBundledReplay(backend, client, options) {
	await withCommonJsBundle(backend + '/replay', async ({ createReplay }) => {
		const store = createReplay(client, options);
		const opened = Promise.withResolvers();
		let server, socket;
		try {
			server = await createTestServer({
				authorizeWireSubscribe: 'strict',
				handler: { open(ws, { platform }) { opened.resolve({ ws, platform }); } }
			});
			const frames = [];
			socket = new WebSocket(server.wsUrl);
			socket.on('message', raw => {
				const frame = JSON.parse(raw.toString());
				if (frame.topic === '__replay:history') frames.push(frame);
			});
			await once(socket, 'open');
			const { ws, platform } = await opened.promise;
			await store.publish(platform, 'history', 'change', { n: 1 });
			await store.replay(ws, 'history', 0, platform, 'blocked');

			await platform.subscribe(ws, 'history');
			expect(await store.replay(ws, 'history', 0, platform, 'read')).toBe(1);
			await expect.poll(() => frames).toMatchObject([
				{ event: 'denied', data: { reqId: 'blocked' } },
				{ event: 'msg', data: { seq: 1, data: { n: 1 }, reqId: 'read' } },
				{ event: 'end', data: { reqId: 'read' } }
			]);
		} finally {
			socket?.close();
			await server?.close();
			store.destroy?.();
		}
	});
}
