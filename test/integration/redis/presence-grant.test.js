import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { describe, expect, it, onTestFinished } from 'vitest';
import { WebSocket } from 'ws';
import * as subscriptions from 'svelte-adapter-uws/subscriptions';
import { createPresence } from '../../../src/redis/presence.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl, nativeTestServer } from '../helpers/capabilities.js';

const ROSTER = '__presence:team';
// Adapters without the helper refuse a request that comes before the grant.
const waits = typeof subscriptions.afterServerGrant === 'function';
const poll = read => expect.poll(read, { timeout: 5000, interval: 10 });

describe.runIf(nativeTestServer && hashFieldTtl)('a page that asks for the roster before its room is granted', () => {
	async function start(subscribe) {
		const { createTestServer } = await import('svelte-adapter-uws/testing');
		const client = createBackendClient({ keyPrefix: 'grant:' + randomUUID() + ':' });
		const presence = createPresence(client, { key: 'id', select: ({ id }) => ({ id }), binary: false });
		onTestFinished(async () => {
			presence.destroy();
			try { await resetBackendKeys(client); } finally { await client.quit(); }
		});
		const asked = [], denials = [];
		const server = await createTestServer({
			handler: {
				...subscribe(presence),
				upgrade: ({ headers }) => ({ id: headers['x-id'] }),
				async open(ws, { platform }) { denials.push(await platform.subscribe(ws, 'team')); },
				message(ws, ctx) {
					asked.push(ctx.msg?.type);
					return presence.hooks.message(ws, ctx);
				}
			}
		});
		onTestFinished(() => server.close());
		const socket = server.track(new WebSocket(server.wsUrl, { headers: { 'x-id': 'viewer' } })), frames = [];
		const receive = frame => { if (frame.type === 'batch') frame.events.forEach(receive); else frames.push(frame); };
		socket.on('message', data => receive(JSON.parse(data.toString())));
		await once(socket, 'open');
		socket.send(JSON.stringify({ type: 'presence-snapshot', topic: 'team' }));
		await poll(() => asked).toEqual(['presence-snapshot']);
		return { denials, ws: [...server.wsConnections][0], states: () => frames.filter(f => f.topic === ROSTER && f.event === 'state').length };
	}

	it.each([
		['granted', undefined, waits ? 1 : 0],
		['refused', false, 0]
	])('gets the outcome of a grant that is %s', async (_name, answer, expected) => {
		const hook = Promise.withResolvers();
		// A plugin hook that decides nothing, so that the room needs the grant.
		const page = await start(() => subscriptions.markSideEffectHooks({ subscribe: () => hook.promise }, ['subscribe']));
		await new Promise(resolve => setTimeout(resolve, 50));
		expect(page.states()).toBe(0);
		hook.resolve(answer);
		await poll(() => page.denials.length).toBe(1);
		await poll(page.states).toBe(expected);
		await new Promise(resolve => setTimeout(resolve, 100));
		expect(page.states()).toBe(expected);
		expect(page.ws.isSubscribed(ROSTER)).toBe(expected === 1);
	});

	it('does not hold up a subscribe hook that sends the roster itself', async () => {
		const page = await start(presence => ({
			async subscribe(ws, topic, { platform, authorizationOnly }) {
				if (authorizationOnly) return;
				await presence.sync(ws, topic, platform);
			}
		}));
		await poll(() => page.denials).toEqual([null]);
	});
});
