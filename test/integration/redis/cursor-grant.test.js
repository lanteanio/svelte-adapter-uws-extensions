import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { describe, expect, it, onTestFinished, vi } from 'vitest';
import { WebSocket } from 'ws';
import * as subscriptions from 'svelte-adapter-uws/subscriptions';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { createCursor } from '../../../src/redis/cursor.js';
import { createPresence } from '../../../src/redis/presence.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl, nativeTestServer } from '../helpers/capabilities.js';

// Adapters without the helper refuse a request that comes before the grant.
const waits = typeof subscriptions.afterServerGrant === 'function';
const poll = read => expect.poll(read, { timeout: 5000, interval: 10 });

describe.runIf(nativeTestServer && hashFieldTtl)('a page that asks for the cursors before its room is granted', () => {
	/** An app that grants the room in `open`. The subscribe hook waits for `gate`. */
	async function start(gate, refuse = false) {
		const client = createBackendClient({ keyPrefix: 'cursor-grant:' + randomUUID() + ':' });
		const select = ({ id }) => ({ id });
		const presence = createPresence(client, { key: 'id', select }), cursors = createCursor(client, { throttle: 0, select });
		const asked = [], denials = new Map();
		const { subscribe } = subscriptions.markSideEffectHooks({
			async subscribe(ws, topic, ctx) {
				const viewer = ws.getUserData().id === 'viewer';
				if (viewer && !ctx.authorizationOnly) await gate;
				return viewer && refuse ? false : presence.hooks.subscribe(ws, topic, ctx);
			}
		}, ['subscribe']);
		const server = await createTestServer({
			handler: {
				subscribe,
				upgrade: ({ headers }) => ({ id: headers['x-id'] ?? 'viewer' }),
				async open(ws, { platform }) {
					const { id } = ws.getUserData();
					denials.set(id, await platform.subscribe(ws, 'team'));
				},
				message(ws, ctx) {
					asked.push(ctx.msg?.type);
					if (ctx.msg?.type === 'attach') return cursors.attach(ws, 'team', ctx.platform);
					return cursors.hooks.message(ws, ctx) || presence.hooks.message(ws, ctx);
				},
				unsubscribe: presence.hooks.unsubscribe,
				close: (ws, ctx) => Promise.all([cursors.hooks.close(ws, ctx), presence.hooks.close(ws, ctx)])
			}
		});
		onTestFinished(async () => {
			await server.close();
			presence.destroy();
			cursors.destroy();
			try { await resetBackendKeys(client); } finally { await client.quit(); }
		});
		return { server, cursors, asked, denials };
	}

	/** The shipped client, with the two stores and no store of the room itself. */
	async function page({ server }) {
		vi.resetModules();
		vi.stubGlobal('window', globalThis);
		const { connect, ready } = await import('svelte-adapter-uws/client');
		const { cursor } = await import('svelte-adapter-uws/plugins/cursor/store');
		const { presence } = await import('svelte-adapter-uws/plugins/presence/client');
		const connection = connect({ url: server.wsUrl });
		let shown = new Map(), present = [];
		const stops = [cursor('team').subscribe(value => { shown = value; }), presence('team').subscribe(value => { present = value; })];
		onTestFinished(() => { for (const stop of stops) stop(); connection.close(); vi.unstubAllGlobals(); });
		await ready();
		return {
			drawn: () => [...shown.values()].map(({ user, data }) => [user.id, data?.x]),
			listed: () => present.map(({ id }) => id).sort()
		};
	}

	async function mover({ server, cursors }) {
		const socket = server.track(new WebSocket(server.wsUrl, { headers: { 'x-id': 'mover' } }));
		await once(socket, 'open');
		socket.send(JSON.stringify({ type: 'attach' }));
		await poll(() => [...server.wsConnections].some(ws => ws.isSubscribed('__cursor:team'))).toBe(true);
		socket.send(JSON.stringify({ type: 'cursor', topic: 'team', data: { x: 5, y: 1 } }));
		await poll(async () => (await cursors.list('team')).length).toBe(1);
	}

	it('shows cursors and members once the presence hook has let the page in', async () => {
		const hook = Promise.withResolvers(), app = await start(hook.promise);
		await mover(app);
		const viewer = await page(app);
		await poll(() => app.asked).toEqual(expect.arrayContaining(['cursor-snapshot', 'presence-snapshot']));
		await new Promise(resolve => setTimeout(resolve, 50));
		expect(viewer.drawn()).toEqual([]);
		hook.resolve();
		await poll(viewer.listed).toEqual(['mover', 'viewer']);
		if (waits) await poll(viewer.drawn).toEqual([['mover', 5]]);
		else expect(viewer.drawn()).toEqual([]);
	});

	it('shows nothing when the grant is refused', async () => {
		const hook = Promise.withResolvers(), app = await start(hook.promise, true);
		await mover(app);
		const viewer = await page(app);
		await poll(() => app.asked).toContain('cursor-snapshot');
		hook.resolve();
		await poll(() => app.denials.get('viewer')).toBeTruthy();
		await new Promise(resolve => setTimeout(resolve, 100));
		expect(viewer.drawn()).toEqual([]);
	});
});
