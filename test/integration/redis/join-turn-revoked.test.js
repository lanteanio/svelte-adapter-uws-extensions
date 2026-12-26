// Server code takes a topic away while the subscribe of the client waits for its turn.
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { expect, it, onTestFinished } from 'vitest';
import { WebSocket } from 'ws';
import { createGroup } from '../../../src/redis/groups.js';
import { createPresence } from '../../../src/redis/presence.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl, nativeTestServer } from '../helpers/capabilities.js';

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));

it.runIf(nativeTestServer && hashFieldTtl).each([
	['presence', 'room', client => createPresence(client, { binary: false, key: 'id', snapshotRateLimit: { cooldownMs: 400 } })],
	['a group', '__group:vip', client => createGroup(client, 'vip')]
])('%s: the connection receives nothing and nobody hears of it', async (_name, topic, create) => {
	const { createTestServer } = await import('svelte-adapter-uws/testing');
	const client = createBackendClient({ keyPrefix: 'join-turn:' + randomUUID() + ':' });
	onTestFinished(async () => { try { await resetBackendKeys(client); } finally { await client.quit(); } });
	const plugin = create(client);
	onTestFinished(() => plugin.destroy());
	const { subscribe, unsubscribe, close } = plugin.hooks;
	const server = await createTestServer({ authorizeWireSubscribe: false, handler: {
		upgrade: ({ headers }) => ({ id: headers['x-id'] }), subscribe, unsubscribe, close
	} });
	onTestFinished(() => server.close());
	async function connect(id) {
		const socket = server.track(new WebSocket(server.wsUrl, { headers: { 'x-id': id } })), frames = [];
		const receive = frame => frame.type === 'batch' ? frame.events.forEach(receive) : frames.push(frame);
		socket.on('message', data => receive(JSON.parse(data.toString())));
		await once(socket, 'open');
		const ws = [...server.wsConnections].find(ws => ws.getUserData().id === id);
		const answered = () => frames.filter(f => f.type === 'subscribed' || f.type === 'subscribe-denied').map(f => f.type);
		return { ws, frames, answered, send: type => socket.send(JSON.stringify({ type, topic, ref: 1 })) };
	}
	const member = await connect('member'), taken = await connect('taken');
	member.send('subscribe');
	taken.send('subscribe');
	await expect.poll(() => [member.answered(), taken.answered()]).toEqual([['subscribed'], ['subscribed']]);
	taken.send('unsubscribe');
	await expect.poll(() => plugin.count(topic)).toBe(1);
	taken.send('subscribe');
	await sleep(50);
	expect(taken.answered()).toEqual(['subscribed']);
	const before = [member.frames.length, taken.frames.length];

	expect(server.platform.unsubscribe(taken.ws, topic)).toBe(true);
	await expect.poll(taken.answered, { timeout: 5000 }).toEqual(['subscribed', 'subscribe-denied']);
	await sleep(100);
	expect(taken.frames.slice(before[1]).filter(f => f.event)).toEqual([]);
	expect(member.frames.slice(before[0]).filter(f => f.event === 'join' || f.event === 'diff' || f.data?.length > 1)).toEqual([]);
	expect(await plugin.count(topic)).toBe(1);

	taken.send('subscribe');
	await expect.poll(taken.answered, { timeout: 5000 }).toEqual(['subscribed', 'subscribe-denied', 'subscribed']);
	expect(await plugin.count(topic)).toBe(2);
});
