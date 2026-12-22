import { once } from 'node:events';
import { describe, expect, it, onTestFinished } from 'vitest';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { createPresence as createLocalPresence } from 'svelte-adapter-uws/plugins/presence';
import { createPresence } from '../../../src/redis/presence.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl, nativeTestServer } from '../helpers/capabilities.js';

const options = { key: 'id', select: ({ id }) => ({ id }), binary: false };

function redisPresence() {
	const client = createBackendClient({ keyPrefix: 'observer-parity:' });
	const presence = createPresence(client, options);
	onTestFinished(async () => {
		await presence.destroy();
		await resetBackendKeys(client);
		await client.quit();
	});
	return presence;
}

// The same handler file with either plugin gives a viewer the same answer.
describe.runIf(nativeTestServer).each([
	['in-memory', () => createLocalPresence(options)],
	...hashFieldTtl ? [['Redis', redisPresence]] : []
])('viewers who do not join the room (%s presence)', (_name, make) => {
	async function start(authorizeWireSubscribe, wrap = (hooks) => hooks) {
		const presence = make();
		const server = await createTestServer({
			authorizeWireSubscribe,
			handler: {
				...wrap(presence.hooks),
				message(ws, ctx) {
					if (ctx.msg?.type === 'ping') ctx.platform.send(ws, 'control', 'pong', null);
					return presence.hooks.message(ws, ctx);
				},
				upgrade: ({ headers }) => ({ id: headers['x-id'] })
			}
		});
		onTestFinished(() => server.close());
		async function open(id) {
			const frames = [];
			const socket = server.track(new WebSocket(server.wsUrl, { headers: { 'x-id': id } }));
			socket.on('message', (raw, binary) => { if (!binary) frames.push(JSON.parse(raw.toString())); });
			await once(socket, 'open');
			return {
				frames,
				send: (frame) => socket.send(JSON.stringify(frame)),
				ws: [...server.wsConnections].find((ws) => ws.getUserData().id === id),
				roster: () => frames.find((f) => f.topic === '__presence:room' && f.event === 'state')?.data
			};
		}
		const member = await open('member');
		expect(await server.platform.subscribe(member.ws, 'room')).toBeNull();
		await expect.poll(() => presence.list('room')).toEqual([{ id: 'member' }]);
		return { presence, server, viewer: await open('viewer') };
	}
	const check = ({ server, viewer }) => server.platform.checkSubscribe(viewer.ws, 'room', { requireGrant: true });

	async function refused(app) {
		expect(await check(app)).toBe('FORBIDDEN');
		app.viewer.send({ type: 'presence-snapshot', topic: 'room' });
		app.viewer.send({ type: 'ping' });
		await expect.poll(() => app.viewer.frames.some((f) => f.event === 'pong')).toBe(true);
		await new Promise((resolve) => setTimeout(resolve, 100));
		expect(app.viewer.roster()).toBeUndefined();
		expect(app.viewer.ws.isSubscribed('__presence:room')).toBe(false);
	}

	it('serves a public room without listing the viewer', async () => {
		const app = await start(false);
		expect(await check(app)).toBeNull();
		app.viewer.send({ type: 'presence-snapshot', topic: 'room' });
		await expect.poll(app.viewer.roster).toEqual({ member: { id: 'member' } });
		expect(await app.presence.list('room')).toEqual([{ id: 'member' }]);
		expect(app.viewer.ws.isSubscribed('room')).toBe(false);
	});

	it('refuses a viewer without a grant when the gate is armed', async () => {
		const app = await start(true);
		await refused(app);
		expect(await app.server.platform.subscribe(app.viewer.ws, 'room')).toBeNull();
		app.viewer.send({ type: 'presence-snapshot', topic: 'room' });
		await expect.poll(() => app.viewer.roster()?.member).toEqual({ id: 'member' });
	});

	it('refuses a viewer when the app wraps the subscribe hook', async () => {
		await refused(await start(false, (hooks) => ({
			...hooks, subscribe: (ws, topic, ctx) => hooks.subscribe(ws, topic, ctx)
		})));
	});
});
