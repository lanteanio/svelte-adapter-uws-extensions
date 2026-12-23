import { randomUUID } from 'node:crypto';
import { expect, it, onTestFinished, vi } from 'vitest';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { loadDocExample } from '../../helpers/doc-example.js';
import { nativeTestServer } from './capabilities.js';

const WAIT = { timeout: 10_000 };

/**
 * Run the resume example of a page on one server with the shipped client.
 * @param {string} page
 * @param {() => any} createStore
 */
export function resumeExampleCase(page, createStore) {
	it.runIf(nativeTestServer)('replay: the resume example brings back what a page missed that was open before the first message', async () => {
		const replay = createStore(), topic = 'room-' + randomUUID();
		const { init, resume } = await loadDocExample(page, 'platform.topicEpoch', { modules: { '#lib/server/replay.js': { replay } } });
		let closed = 0;
		const server = await createTestServer({ handler: { init, resume, close() { closed++; } } });
		onTestFinished(() => server.close());
		// Live messages come on the topic, missed ones on its replay channel.
		const seen = new Set();
		const receive = frame => {
			if (frame.type === 'batch') frame.events.forEach(receive);
			else if (frame.topic === topic && frame.event) seen.add(frame.data);
			else if (frame.topic === '__replay:' + topic && frame.event === 'msg') seen.add(frame.data.data);
		};
		vi.stubGlobal('WebSocket', class extends WebSocket {
			constructor(url) {
				super(url);
				this.on('message', (raw, binary) => { if (!binary) receive(JSON.parse(raw.toString())); });
			}
		});
		vi.resetModules();
		const { connect, on, ready } = await import('svelte-adapter-uws/client');
		const client = connect({ url: server.wsUrl, reconnectInterval: 20 });
		const stop = on(topic).subscribe(() => {});
		onTestFinished(() => { stop(); client.close(); vi.unstubAllGlobals(); });
		await ready();
		await expect.poll(() => server.platform.subscribers(topic), WAIT).toBe(1);

		let n = 0;
		const publish = () => replay.publish(server.platform, topic, 'said', ++n);
		const all = () => Array.from({ length: n }, (_, i) => i + 1);
		await publish();
		for (let gap = 1; gap <= 3; gap++) {
			await expect.poll(() => [...seen], WAIT).toEqual(all());
			client.simulateOffline();
			await expect.poll(() => closed, WAIT).toBe(gap);
			await publish();
			await publish();
			client.resumeOnline();
			await expect.poll(() => server.platform.subscribers(topic), WAIT).toBe(1);
		}
		await expect.poll(() => [...seen], WAIT).toEqual(all());
	}, 30_000);
}
