// A page still open on 0.5 asks for the lists first and subscribes afterwards.
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { setFlagsFromString } from 'node:v8';
import { runInNewContext } from 'node:vm';
import { describe, expect, it, onTestFinished } from 'vitest';
import { WebSocket } from 'ws';
import * as subscriptions from 'svelte-adapter-uws/subscriptions';
import { createCursor } from '../../../src/redis/cursor.js';
import { createPresence } from '../../../src/redis/presence.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl, nativeTestServer } from '../helpers/capabilities.js';

// An older adapter leaves such a request refused.
const repeats = String(subscriptions.afterServerGrant).includes('serveEarly(');
const OLD = { type: 'hello', caps: ['batch'] }, NEW = { type: 'hello', wireRevision: 1, caps: ['batch', 'hello.ok:1'] };
const pause = ms => new Promise(resolve => setTimeout(resolve, ms));

describe.runIf(nativeTestServer && hashFieldTtl)('a page that asks for the lists before it subscribes', () => {
	async function connect(options = {}) {
		const { createTestServer } = await import('svelte-adapter-uws/testing');
		const client = createBackendClient({ keyPrefix: 'before:' + randomUUID() + ':' });
		const presence = createPresence(client, { key: 'id', binary: false, ...options }), cursors = createCursor(client, options);
		const hook = Promise.withResolvers(), kept = [];
		onTestFinished(async () => {
			await presence.destroy();
			await cursors.destroy();
			try { await resetBackendKeys(client); } finally { await client.quit(); }
		});
		const server = await createTestServer({ handler: {
			upgrade: () => ({ id: 'viewer' }),
			// The hook only lets the page in. It joins nothing.
			async subscribe(ws, topic, ctx) {
				if (topic.startsWith('__presence:')) return presence.hooks.subscribe(ws, topic, ctx);
				if (topic.startsWith('__cursor:')) return cursors.hooks.subscribe(ws, topic, ctx);
				return ctx.authorizationOnly ? undefined : hook.promise;
			},
			message(ws, ctx) {
				if (ctx.msg?.ballast) kept.push(new WeakRef(ctx.msg));
				return presence.hooks.message(ws, ctx) || cursors.hooks.message(ws, ctx);
			}
		} });
		onTestFinished(() => server.close());
		const socket = server.track(new WebSocket(server.wsUrl)), frames = [];
		const receive = frame => { if (frame.type === 'batch') frame.events.forEach(receive); else frames.push(frame); };
		socket.on('message', data => receive(JSON.parse(data.toString())));
		await once(socket, 'open');
		return {
			ws: [...server.wsConnections][0], hook, kept,
			send: (...all) => { for (const frame of all) socket.send(JSON.stringify(frame)); },
			answered: type => frames.filter(frame => frame.type === type).length,
			lists: () => frames.filter(({ topic, event }) => (topic === '__presence:room' && event === 'state') || (topic === '__cursor:room' && event === 'catalog'))
				.map(({ topic }) => topic).sort()
		};
	}
	const ask = [{ type: 'presence-snapshot', topic: 'room' }, { type: 'cursor-snapshot', topic: 'room' }];
	const subscribe = { type: 'subscribe-batch', topics: ['room'], ref: 1 };
	const BOTH = ['__cursor:room', '__presence:room'];

	it.each([
		['gets both once the subscribe has gone through', [...ask, OLD, subscribe], undefined, repeats ? BOTH : []],
		['of the current client asks again by itself', [NEW, ...ask, subscribe], undefined, []],
		['gets nothing for a topic that the hook refuses', [...ask, OLD, subscribe], false, []],
		['gets nothing back that it has given up', [...ask, OLD, ...BOTH.map(topic => ({ type: 'unsubscribe', topic })), subscribe], undefined, []]
	])('%s', async (_name, sent, answer, expected) => {
		const page = await connect();
		page.send(...sent);
		await pause(100);
		expect(page.lists()).toEqual([]);
		page.hook.resolve(answer);
		await expect.poll(() => page.answered(answer === false ? 'subscribe-denied' : 'subscribed')).toBe(1);
		await expect.poll(page.lists).toEqual(expected);
		await pause(100);
		expect(page.lists()).toEqual(expected);
		expect(BOTH.filter(topic => page.ws.isSubscribed(topic))).toEqual(expected);
	});

	it.runIf(repeats).each([[1, []], [2, BOTH]])('stays within a rate limit of %i, both tries count', async (burst, expected) => {
		const page = await connect({ snapshotRateLimit: { burst, refillPerSec: 0.001 } });
		page.hook.resolve();
		page.send(...ask, OLD, subscribe);
		await expect.poll(() => page.answered('subscribed')).toBe(1);
		await expect.poll(page.lists).toEqual(expected);
		await pause(200);
		expect(page.lists()).toEqual(expected);
	});

	it.runIf(repeats)('keeps the topic of a refused request, not its frame', async () => {
		const page = await connect();
		page.send(...ask.map(frame => ({ ...frame, ballast: Array(1000).fill({}) })), OLD);
		await expect.poll(() => page.kept.length).toBe(2);
		await pause(200);
		setFlagsFromString('--expose-gc');
		const gc = runInNewContext('gc');
		await expect.poll(() => { gc(); return page.kept.filter(ref => ref.deref() !== undefined).length; }).toBe(0);
		// Both are still answered.
		page.send(subscribe);
		page.hook.resolve();
		await expect.poll(page.lists).toEqual(BOTH);
	});

	it('keeps the list of a page whose request is refused while its own join runs', async () => {
		const { createTestServer } = await import('svelte-adapter-uws/testing');
		const client = createBackendClient({ keyPrefix: 'running:' + randomUUID() + ':' });
		const presence = createPresence(client, { key: 'id', binary: false });
		onTestFinished(async () => {
			await presence.destroy();
			try { await resetBackendKeys(client); } finally { await client.quit(); }
		});
		const asked = Promise.withResolvers(), verdict = Promise.withResolvers();
		const server = await createTestServer({ authorizeWireSubscribe: false, handler: {
			upgrade: ({ headers }) => ({ id: headers['x-id'] }),
			subscribe: presence.hooks.subscribe,
			unsubscribe: presence.hooks.unsubscribe,
			message(ws, ctx) {
				const checkSubscribe = () => {
					asked.resolve();
					return verdict.promise;
				};
				return presence.hooks.message(ws, { ...ctx, msg: ctx.msg, data: ctx.data, platform: Object.create(ctx.platform, { checkSubscribe: { value: checkSubscribe } }) });
			},
			close: presence.hooks.close
		} });
		onTestFinished(() => server.close());
		async function connect(id) {
			const socket = server.track(new WebSocket(server.wsUrl, { headers: { 'x-id': id } })), frames = [];
			const receive = frame => { if (frame.type === 'batch') frame.events.forEach(receive); else frames.push(frame); };
			socket.on('message', data => receive(JSON.parse(data.toString())));
			await once(socket, 'open');
			return { socket, ws: [...server.wsConnections].find(ws => ws.getUserData().id === id), events: event => frames.filter(frame => frame.topic === '__presence:room' && frame.event === event) };
		}
		const { socket, ws, events } = await connect('ann');
		socket.send(JSON.stringify({ type: 'presence-snapshot', topic: 'room' }));
		await asked.promise;
		// The refusal comes right after the join has opened the channel and before
		// Redis has answered it.
		const open = ws.subscribe.bind(ws);
		ws.subscribe = topic => {
			const opened = open(topic);
			if (topic === '__presence:room') verdict.resolve('FORBIDDEN');
			return opened;
		};
		socket.send(JSON.stringify({ type: 'subscribe', topic: 'room', ref: 1 }));
		await expect.poll(() => events('state').length).toBe(1);
		await expect.poll(() => ws.isSubscribed('room')).toBe(true);
		expect(ws.isSubscribed('__presence:room')).toBe(true);
		const other = await connect('bob');
		other.socket.send(JSON.stringify({ type: 'subscribe', topic: 'room', ref: 1 }));
		await expect.poll(() => events('diff').some(({ data }) => data.joins?.bob)).toBe(true);
		expect(events('state')).toHaveLength(1);
	});
});
