// The server puts a page in the room, and the page asks for the lists afterwards.
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { describe, expect, it, onTestFinished } from 'vitest';
import { WebSocket } from 'ws';
import { trackedSubscribe } from 'svelte-adapter-uws/subscriptions';
import { createCursor } from '../../../src/redis/cursor.js';
import { createPresence } from '../../../src/redis/presence.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl, nativeTestServer } from '../helpers/capabilities.js';

describe.runIf(nativeTestServer && hashFieldTtl)('a page that asks for the lists after the server put it in the room', () => {
	async function start() {
		const { createTestServer } = await import('svelte-adapter-uws/testing');
		const client = createBackendClient({ keyPrefix: 'after:' + randomUUID() + ':' });
		const presence = createPresence(client, { key: 'id', binary: false }), cursors = createCursor(client);
		onTestFinished(async () => {
			await presence.destroy();
			await cursors.destroy();
			try { await resetBackendKeys(client); } finally { await client.quit(); }
		});
		const app = { presence, cursors, checks: 0, answer: undefined };
		const server = await createTestServer({ handler: {
			upgrade: ({ headers }) => ({ id: headers['x-id'] }),
			subscribe(ws, topic, ctx) {
				if (!ctx.authorizationOnly) return;
				app.checks++;
				return app.answer;
			},
			message: (ws, ctx) => presence.hooks.message(ws, ctx) || cursors.hooks.message(ws, ctx)
		} });
		onTestFinished(() => server.close());
		app.platform = server.platform;
		app.open = async (id) => {
			const socket = server.track(new WebSocket(server.wsUrl, { headers: { 'x-id': id } })), frames = [];
			const receive = frame => { if (frame.type === 'batch') frame.events.forEach(receive); else frames.push(frame); };
			socket.on('message', data => receive(JSON.parse(data.toString())));
			await once(socket, 'open');
			const ws = [...server.wsConnections].find(ws => ws.getUserData().id === id);
			return {
				ws, frames,
				ask: () => { for (const type of ['presence-snapshot', 'cursor-snapshot']) socket.send(JSON.stringify({ type, topic: 'room' })); },
				enter: async () => {
					await presence.join(ws, 'room', server.platform);
					await cursors.attach(ws, 'room', server.platform);
					// What was sent before the page has its stores is lost.
					await expect.poll(() => frames.filter(isList).length).toBe(2);
					frames.length = 0;
				},
				people: () => frames.filter(isList).map(({ data }) => Array.isArray(data) ? 'cursors' : Object.keys(data).sort().join()).sort(),
				room: () => frames.filter(({ topic }) => topic === '__presence:room' || topic === '__cursor:room')
			};
		};
		return app;
	}
	const isList = ({ topic, event }) => (topic === '__presence:room' && event === 'state') || (topic === '__cursor:room' && event === 'catalog');
	const pause = ms => new Promise(resolve => setTimeout(resolve, ms));

	/** An older adapter does not count the channel. */
	async function countsChannel({ platform }, { ws }) {
		trackedSubscribe(ws, '__probe:other');
		return await platform.checkSubscribe(ws, 'other', { requireGrant: true, tap: '__probe:other' }) === null;
	}

	it('gets both, and nothing more once it is taken out of the room', async (ctx) => {
		const app = await start();
		const other = await app.open('other'), page = await app.open('page');
		ctx.skip(!await countsChannel(app, page), 'the installed adapter refuses such a page');
		await other.enter();
		await page.enter();
		page.ask();
		await expect.poll(page.people).toEqual(['cursors', 'other,page']);

		app.cursors.detach(page.ws, 'room', app.platform);
		await app.presence.leave(page.ws, app.platform, 'room');
		expect(['__presence:room', '__cursor:room'].filter(topic => page.ws.isSubscribed(topic))).toEqual([]);
		page.frames.length = 0;
		await app.cursors.update(other.ws, 'room', { x: 1, y: 2 }, app.platform);
		const third = await app.open('third');
		await third.enter();
		await expect.poll(() => other.room().some(({ event, data }) => event === 'diff' && data.joins.third)).toBe(true);
		await pause(100);
		expect(page.room()).toEqual([]);
	});

	it('gets nothing when the hook refuses, or when it was taken out while the hook ran', async () => {
		const app = await start();
		const page = await app.open('page');
		await page.enter();
		app.checks = 0;
		app.answer = false;
		page.ask();
		await pause(200);
		expect(page.people()).toEqual([]);

		const hook = Promise.withResolvers();
		app.answer = hook.promise;
		await pause(300);
		page.ask();
		await pause(200);
		app.cursors.detach(page.ws, 'room', app.platform);
		await app.presence.leave(page.ws, app.platform, 'room');
		hook.resolve();
		await pause(200);
		expect(page.people()).toEqual([]);
		expect(['__presence:room', '__cursor:room'].filter(topic => page.ws.isSubscribed(topic))).toEqual([]);
	});

	it.each([
		['no channel', () => {}],
		['a channel it has only through ws.subscribe', (ws) => { ws.subscribe('__presence:room'); ws.subscribe('__cursor:room'); }]
	])('gets nothing with %s', async (_name, prepare) => {
		const app = await start();
		const page = await app.open('page');
		prepare(page.ws);
		page.ask();
		await pause(200);
		expect(page.people()).toEqual([]);
		expect(app.checks).toBe(0);
	});
});
