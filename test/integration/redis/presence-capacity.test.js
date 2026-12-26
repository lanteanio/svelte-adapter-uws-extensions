import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { describe, expect, it, onTestFinished } from 'vitest';
import { WebSocket } from 'ws';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl, nativeTestServer } from '../helpers/capabilities.js';

const MAX_SUBSCRIPTIONS = 65_536;

describe.runIf(nativeTestServer && hashFieldTtl)('presence on the last subscription slots of a connection', () => {
	async function outcome(kind, lane, free, topics) {
		const { createTestServer } = await import('svelte-adapter-uws/testing');
		const { trackedSubscribe } = await import('svelte-adapter-uws/subscriptions');
		let presence;
		if (kind === 'redis') {
			const { createPresence } = await import('../../../src/redis/presence.js');
			const client = createBackendClient({ keyPrefix: 'capacity:' + randomUUID() + ':' });
			onTestFinished(async () => { try { await resetBackendKeys(client); } finally { await client.quit(); } });
			presence = createPresence(client, { key: 'id', binary: false });
			onTestFinished(() => presence.destroy());
		} else {
			const { createPresence } = await import('svelte-adapter-uws/plugins/presence');
			presence = createPresence({ key: 'id', binary: false });
		}
		const takenBack = new Set();
		const server = await createTestServer({
			authorizeWireSubscribe: false,
			handler: {
				...presence.hooks,
				upgrade: () => ({ id: 'alice' }),
				unsubscribe(ws, topic, ctx) {
					takenBack.add(topic);
					return presence.hooks.unsubscribe(ws, topic, ctx);
				}
			}
		});
		onTestFinished(() => server.close());
		const socket = server.track(new WebSocket(server.wsUrl)), answers = new Map();
		const receive = frame => {
			if (frame.type === 'batch') frame.events.forEach(receive);
			else if (frame.type === 'subscribed') answers.set(frame.topic, null);
			else if (frame.type === 'subscribe-denied') answers.set(frame.topic, frame.reason);
		};
		socket.on('message', data => receive(JSON.parse(data.toString())));
		await once(socket, 'open');
		const [ws] = server.wsConnections;
		for (let i = MAX_SUBSCRIPTIONS - free; i > 0; i--) trackedSubscribe(ws, 'held-' + i);

		if (lane === 'platform.subscribe') answers.set(topics[0], await server.platform.subscribe(ws, topics[0]));
		else socket.send(JSON.stringify(lane === 'batch' ? { type: 'subscribe-batch', topics, ref: 1 } : { type: 'subscribe', topic: topics[0], ref: 1 }));
		await expect.poll(() => answers.size, { timeout: 10_000, interval: 10 }).toBe(topics.length);
		const rooms = [];
		for (const topic of topics) {
			const refused = answers.get(topic) !== null;
			// An adapter that runs no unsubscribe hook here leaves the member in both plugins.
			if (takenBack.has(topic)) await expect.poll(() => presence.count(topic), { timeout: 5000, interval: 10 }).toBe(0);
			rooms.push({ answer: answers.get(topic), listed: await presence.count(topic), tap: ws.isSubscribed('__presence:' + topic), takenBack: refused && takenBack.has(topic) });
		}
		return rooms;
	}

	it.each([
		['subscribe', 1, ['a']],
		['batch', 2, ['a', 'b']],
		['platform.subscribe', 1, ['a']]
	])('ends as with the in-memory plugin when the adapter refuses the room (%s)', async (lane, free, topics) => {
		const redis = await outcome('redis', lane, free, topics);
		expect(redis[0].answer).toBe('RATE_LIMITED');
		if (redis[0].takenBack) expect(redis[0]).toMatchObject({ listed: 0, tap: false });
		expect(redis).toEqual(await outcome('memory', lane, free, topics));
	}, 30_000);
});
