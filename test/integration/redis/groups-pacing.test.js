// What one connection can make a Redis group send by joining and leaving in turn.
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { beforeAll, describe, expect, it, onTestFinished } from 'vitest';
import { WebSocket } from 'ws';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { nativeTestServer } from '../helpers/capabilities.js';
import { holdJoinTurns } from '../helpers/join-turns.js';

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
const poll = read => expect.poll(read, { timeout: 5000, interval: 10 });

describe.runIf(nativeTestServer)('Redis group joins of one connection', () => {
	let createTestServer, createGroup;
	beforeAll(async () => {
		({ createTestServer } = await import('svelte-adapter-uws/testing'));
		({ createGroup } = await import('../../../src/redis/groups.js'));
	});

	async function start() {
		const client = createBackendClient({ keyPrefix: 'groups-pacing:' + randomUUID() + ':' });
		onTestFinished(async () => { try { await resetBackendKeys(client); } finally { await client.quit(); } });
		const group = createGroup(client, 'lobby');
		onTestFinished(() => group.destroy());
		const { subscribe, unsubscribe, close } = group.hooks;
		const server = await createTestServer({ authorizeWireSubscribe: false, handler: { upgrade: ({ headers }) => ({ id: headers['x-id'] }), subscribe, unsubscribe, close } });
		onTestFinished(() => server.close());
		return { group, server, async connect(id) {
			const socket = server.track(new WebSocket(server.wsUrl, { headers: { 'x-id': id } })), frames = [];
			const receive = frame => frame.type === 'batch' ? frame.events.forEach(receive) : frames.push(frame);
			socket.on('message', data => receive(JSON.parse(data.toString())));
			await once(socket, 'open');
			const ws = [...server.wsConnections].find(ws => ws.getUserData().id === id);
			const send = type => socket.send(JSON.stringify({ type, topic: '__group:lobby', ref: randomUUID() }));
			const count = (...events) => frames.filter(frame => events.includes(frame.event)).length;
			return { ws, frames, send, count };
		} };
	}

	it('sends a list for a repeated join once per cooldown, and tells the members as rarely', async () => {
		const { group, connect } = await start();
		const member = await connect('member');
		member.send('subscribe');
		await poll(() => member.count('members')).toBe(1);
		await sleep(50);
		const heard = member.count('join', 'leave');
		const client = await connect('client');
		const end = Date.now() + 1000;
		let rounds = 0;
		while (Date.now() < end) {
			const lists = client.count('members');
			client.send('subscribe');
			while (client.count('members') === lists) await sleep(1);
			client.send('unsubscribe');
			rounds++;
		}
		expect(rounds).toBeLessThanOrEqual(6);
		await poll(() => group.count()).toBe(1);
		await poll(() => member.count('join', 'leave') - heard).toBe(rounds * 2);
		client.send('subscribe');
		await poll(() => client.ws.isSubscribed('__group:lobby')).toBe(true);
		await poll(() => group.count()).toBe(2);
	});

	it('refuses a client that server code takes out while its join waits', async () => {
		const turns = holdJoinTurns();
		const { group, server, connect } = await start();
		const client = await connect('client');
		client.send('subscribe');
		await poll(() => client.count('members')).toBe(1);
		client.send('unsubscribe');
		await poll(() => group.count()).toBe(0);
		client.send('subscribe');
		await poll(turns.waits).toBeGreaterThan(0);
		await group.leave(client.ws, server.platform);
		await poll(() => client.frames.find(frame => frame.type === 'subscribe-denied')?.reason).toBe('FORBIDDEN');
		turns.go();
		await sleep(300);
		expect([client.ws.isSubscribed('__group:lobby'), await group.count()]).toEqual([false, 0]);
	});

	it('keeps a client out that the server removed while its join waited', async () => {
		const turns = holdJoinTurns();
		const { group, server, connect } = await start();
		const client = await connect('client');
		client.send('subscribe');
		await poll(() => client.count('members')).toBe(1);
		client.send('unsubscribe');
		await poll(() => group.count()).toBe(0);
		client.send('subscribe');
		await poll(turns.waits).toBeGreaterThan(0);
		server.platform.unsubscribe(client.ws, '__group:lobby');
		turns.go();
		await sleep(400);
		expect([client.ws.isSubscribed('__group:lobby'), await group.count()]).toEqual([false, 0]);
	});
});
