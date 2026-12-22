// The ways the migration guide gives a page that only watches a room.
import { once } from 'node:events';
import { expect, it, onTestFinished } from 'vitest';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { markSideEffectHooks, trackedSubscribe } from 'svelte-adapter-uws/subscriptions';
import { createCursor } from '../../../src/redis/cursor.js';
import { createPresence } from '../../../src/redis/presence.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl, nativeTestServer } from '../helpers/capabilities.js';

const topic = 'board';

/** One person in the room with a cursor, and a page that asks for both states. */
async function watch({ hook = 'own', open } = {}) {
	const client = createBackendClient({ keyPrefix: 'watching-pages:' });
	const presence = createPresence(client, { key: 'id', select: ({ id }) => ({ id }), binary: false });
	const cursors = createCursor(client, { select: ({ id }) => ({ id }), binary: false, throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
	onTestFinished(async () => {
		await presence.destroy();
		cursors.destroy();
		await resetBackendKeys(client);
		await client.quit();
	});
	const own = { subscribe: (ws, name, ctx) => presence.hooks.subscribe(ws, name, ctx) };
	const isPublic = hook === 'plugin' || hook === 'marked';
	const server = await createTestServer({ authorizeWireSubscribe: isPublic ? false : undefined, handler: {
		upgrade: ({ headers }) => ({ id: headers['x-id'] }),
		open(ws, ctx) { if (ws.getUserData().id === 'watcher') return open?.(ws, ctx.platform); },
		...hook === 'own' && own,
		...hook === 'marked' && markSideEffectHooks(own, ['subscribe'], { observerCheck: true }),
		...hook === 'plugin' && { subscribe: presence.hooks.subscribe },
		unsubscribe: presence.hooks.unsubscribe,
		async message(ws, ctx) {
			if (ctx.msg?.type === 'ping') return void ctx.platform.send(ws, 'control', 'pong', null);
			if (ctx.msg?.type?.startsWith('cursor')) return cursors.hooks.message(ws, ctx);
			return presence.hooks.message(ws, ctx);
		},
		close(ws, ctx) { cursors.hooks.close(ws, ctx); return presence.hooks.close(ws, ctx); }
	} });
	onTestFinished(() => server.close());

	async function connect(id) {
		const socket = server.track(new WebSocket(server.wsUrl, { headers: { 'x-id': id } }));
		const frames = [];
		const receive = frame => frame.type === 'batch' ? frame.events.forEach(receive) : frames.push(frame);
		socket.on('message', (data, binary) => { if (!binary) receive(JSON.parse(data.toString())); });
		await once(socket, 'open');
		return {
			frames, send: frame => socket.send(JSON.stringify(frame)),
			ws: [...server.wsConnections].find(ws => ws.getUserData().id === id)
		};
	}
	const member = await connect('member');
	expect(await server.platform.subscribe(member.ws, topic)).toBeNull();
	await cursors.attach(member.ws, topic, server.platform);
	cursors.update(member.ws, topic, { x: 7 }, server.platform);
	await expect.poll(async () => JSON.stringify(await cursors.list(topic))).toContain('"x":7');

	const page = await connect('watcher');
	return {
		page,
		async ask() {
			// The member asks after the page, so its answer shows that the page's is out too.
			member.frames.length = 0;
			for (const { send } of [page, member]) for (const type of ['presence-snapshot', 'cursor-snapshot']) send({ type, topic });
			await expect.poll(() => member.frames.some(f => f.topic === '__presence:' + topic && f.event === 'state')
				&& member.frames.some(f => f.topic === '__cursor:' + topic)).toBe(true);
			page.send({ type: 'ping' });
			await expect.poll(() => page.frames.some(f => f.event === 'pong')).toBe(true);
			const people = page.frames.findLast(f => f.topic === '__presence:' + topic && f.event === 'state')?.data ?? {};
			const cursorFrames = JSON.stringify(page.frames.filter(f => f.topic === '__cursor:' + topic));
			return { people: Object.keys(people), cursor: cursorFrames.includes('"x":7') };
		},
		listed: async () => (await presence.list(topic)).map(({ id }) => id).sort()
	};
}

it.runIf(nativeTestServer && hashFieldTtl).each([
	['nothing', undefined],
	['ws.subscribe', ws => { ws.subscribe(topic); ws.subscribe('__cursor:' + topic); }]
])('shows nobody to a page with %s', async (_name, open) => {
	const { ask, listed } = await watch({ open });
	expect(await ask()).toEqual({ people: [], cursor: false });
	expect(await listed()).toEqual(['member']);
});

it.runIf(nativeTestServer && hashFieldTtl)('shows the room to a page that reads the topic, and lists the page', async () => {
	const { page, ask, listed } = await watch();
	page.send({ type: 'subscribe', topic, ref: 1 });
	await expect.poll(() => page.frames.find(f => f.ref === 1)?.type).toBe('subscribed');
	expect(await ask()).toMatchObject({ people: expect.arrayContaining(['member']), cursor: true });
	expect(await listed()).toEqual(['member', 'watcher']);
});

it.runIf(nativeTestServer && hashFieldTtl)('shows the room after platform.subscribe, and lists the page', async () => {
	const { ask, listed } = await watch({ open: (ws, platform) => platform.subscribe(ws, topic) });
	await expect.poll(listed).toEqual(['member', 'watcher']);
	expect(await ask()).toMatchObject({ people: expect.arrayContaining(['member']), cursor: true });
});

it.runIf(nativeTestServer && hashFieldTtl)('shows the cursors after platform.subscribe in an app without a subscribe hook', async () => {
	const { ask } = await watch({ hook: 'none', open: (ws, platform) => platform.subscribe(ws, topic) });
	expect(await ask()).toMatchObject({ cursor: true });
});

it.runIf(nativeTestServer && hashFieldTtl)('shows the room after trackedSubscribe without listing the page', async () => {
	const { ask, listed } = await watch({ open: ws => { trackedSubscribe(ws, topic); } });
	expect(await ask()).toEqual({ people: ['member'], cursor: true });
	expect(await listed()).toEqual(['member']);
});

it.runIf(nativeTestServer && hashFieldTtl).each(['plugin', 'marked'])('shows a public room to everybody without listing the page (%s hook)', async hook => {
	const { ask, listed } = await watch({ hook });
	expect(await ask()).toEqual({ people: ['member'], cursor: true });
	expect(await listed()).toEqual(['member']);
});
