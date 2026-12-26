/**
 * What a `presence-snapshot` frame and a `__presence:` subscribe do to a room,
 * on a real server with real clients and a real Redis.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { randomUUID } from 'node:crypto';
import { createRedisClient } from '../../../redis/index.js';
import { createCursor } from '../../../redis/cursor.js';
import { createPresence } from '../../../redis/presence.js';
import { nativeServer, upgradeById } from '../helpers/native-server.js';

describe('presence snapshot frames on a real server', () => {
	let client;
	let presence;
	let server;

	beforeEach(() => {
		client = createRedisClient({
			url: process.env.INTEGRATION_REDIS_URL,
			keyPrefix: 'presence-snapshot:' + randomUUID() + ':',
			autoShutdown: false
		});
		presence = createPresence(client, { key: 'id', select: ({ id }) => ({ id }) });
	});

	afterEach(async () => {
		await server?.close();
		presence.destroy();
		await client.quit();
	});

	async function start(subscribe, options) {
		server = await nativeServer({
			upgrade: upgradeById,
			subscribe,
			message: (ws, { msg, platform }) => presence.hooks.message(ws, { data: msg, platform }),
			unsubscribe: presence.hooks.unsubscribe,
			close: presence.hooks.close
		}, options);
		return server;
	}

	const snapshot = (topic) => ({ type: 'presence-snapshot', topic });

	it.each([
		['presence.hooks.subscribe', (ws, topic, ctx) => presence.hooks.subscribe(ws, topic, ctx)],
		['presence.join', (ws, topic, { platform }) => presence.join(ws, topic, platform)]
	])('lists a user whose subscribe arrives while the check waits, with a hook that calls %s', async (_name, enter) => {
		let release;
		const waiting = new Promise((resolve) => { release = resolve; });
		const hook = vi.fn(async (ws, topic, ctx) => {
			if (hook.mock.calls.length === 1) await waiting;
			await enter(ws, topic, ctx);
		});
		await start(hook);
		const user = await server.connect('returning');

		user.send(snapshot('room'));
		await vi.waitFor(() => expect(hook).toHaveBeenCalledTimes(1));
		user.send({ type: 'subscribe', topic: 'room', ref: 1 });
		await user.until({ type: 'subscribed', topic: 'room' });
		expect(await presence.list('room')).toEqual([{ id: 'returning' }]);

		release();
		await vi.waitFor(() => expect(user.of('__presence:room', 'state')).toHaveLength(2));
		expect(await presence.count('room')).toBe(1);
	});

	it.each([
		['waits for its join', (ws, topic, { platform }) => presence.join(ws, topic, platform)],
		['starts its join later and does not wait', (ws, topic, { platform }) => {
			setTimeout(() => presence.join(ws, topic, platform), 20);
		}]
	])('does not list a socket that only watches, with a hook that %s', async (_name, hook) => {
		await start(hook);
		const watcher = await server.connect('watcher');
		watcher.send(snapshot('room'));
		await watcher.until({ topic: '__presence:room', event: 'state', data: {} });
		await new Promise((resolve) => setTimeout(resolve, 60));
		expect(await presence.count('room')).toBe(0);
	});

	it('lists a socket that only watches in no other tracker the hook joins either', async () => {
		const staff = createPresence(client, { key: 'id' });
		try {
			await start(async (ws, topic, ctx) => {
				await presence.hooks.subscribe(ws, topic, ctx);
				await staff.join(ws, topic, ctx.platform);
			});
			const watcher = await server.connect('watcher');
			watcher.send(snapshot('room'));
			await watcher.until({ topic: '__presence:room', event: 'state', data: {} });
			expect(await staff.count('room')).toBe(0);
		} finally {
			staff.destroy();
		}
	});

	it('lets a hook that attaches cursors and opens the list admit nobody while it is asked', async () => {
		const cursors = createCursor(client);
		try {
			await start(async (ws, topic, { platform }) => {
				await cursors.attach(ws, topic, platform);
				await presence.sync(ws, topic, platform);
				return topic === 'lobby' ? undefined : false;
			});
			const watcher = await server.connect('watcher');
			watcher.send(snapshot('staff'));
			watcher.send(snapshot('lobby'));
			await watcher.until({ topic: '__presence:lobby', event: 'state', data: {} });
			expect(watcher.of('__presence:staff')).toEqual([]);
			expect(watcher.of('__presence:lobby', 'state')).toHaveLength(1);
			for (const topic of ['__presence:staff', '__cursor:staff', '__cursor:lobby']) {
				expect(watcher.ws.isSubscribed(topic)).toBe(false);
			}
		} finally {
			cursors.destroy();
		}
	});

	it('lists a user whose hook collects its joins in one timer', async () => {
		const queue = [];
		let timer;
		await start((ws, topic, { platform }) => {
			queue.push([ws, topic, platform]);
			timer ??= setTimeout(() => { for (const args of queue) presence.join(...args); }, 20);
		});
		const user = await server.connect('returning');
		user.send(snapshot('room'));
		user.send({ type: 'subscribe', topic: 'room', ref: 1 });
		await vi.waitFor(async () => expect(await presence.count('room')).toBe(1));
	});

	it('does nothing in a late join of the hook when the client has closed', async () => {
		let release, joined;
		const later = new Promise((resolve) => { release = resolve; });
		await start((ws, topic, { platform }) => { joined = later.then(() => presence.join(ws, topic, platform)); });
		const watcher = await server.connect('watcher');
		watcher.send(snapshot('room'));
		await watcher.until({ topic: '__presence:room', event: 'state', data: {} });
		watcher.ws.close();
		release();
		await expect(joined).resolves.toBeUndefined();
	});

	it('gives a member the changes again that gave up the channel and asks for the list', async () => {
		await start();
		const member = await server.connect('member');
		await presence.join(member.ws, 'room', server.platform);
		member.send({ type: 'unsubscribe', topic: '__presence:room' });
		member.send(snapshot('room'));
		await vi.waitFor(() => expect(member.of('__presence:room', 'state')).toHaveLength(2));
		const other = await server.connect('other');
		await presence.join(other.ws, 'room', server.platform);
		await vi.waitFor(() => expect(member.of('__presence:room', 'diff').some((f) => f.data.joins.other)).toBe(true));
	});

	it('does not let a member back in that leaves while its list is read', async () => {
		await start(() => false);
		const member = await server.connect('member');
		await presence.join(member.ws, 'staff', server.platform);
		const read = client.redis.hgetall;
		const left = new Promise((resolve) => {
			client.redis.hgetall = async function (...args) {
				const all = await read.apply(this, args);
				await presence.leave(member.ws, server.platform, 'staff');
				setTimeout(resolve, 50);
				return all;
			};
		});
		member.send(snapshot('staff'));
		await left;
		client.redis.hgetall = read;
		expect(member.ws.isSubscribed('__presence:staff')).toBe(false);
		expect(member.of('__presence:staff', 'state')).toHaveLength(1);
	});

	it('releases the room when the client closes while the hook is asked', async () => {
		let release;
		const answer = new Promise((resolve) => { release = resolve; });
		const hook = vi.fn(() => answer);
		await start(hook);
		const synced = vi.spyOn(presence, 'sync');
		const watcher = await server.connect('watcher');
		watcher.send(snapshot('room'));
		await vi.waitFor(() => expect(hook).toHaveBeenCalledTimes(1));
		watcher.ws.close();
		release();
		await vi.waitFor(() => expect(synced).toHaveBeenCalledTimes(1));
		await synced.mock.results[0].value;
		const [, listening] = await client.redis.pubsub('NUMSUB', client.key('presence:events:room'));
		expect(Number(listening)).toBe(0);
	});

	it('sends nothing for a room the hook refuses, unless the server itself let the socket in', async () => {
		await start((_ws, topic) => topic === 'lobby' ? undefined : false);
		const member = await server.connect('member');
		await presence.join(member.ws, 'staff', server.platform);

		const outsider = await server.connect('outsider');
		outsider.send(snapshot('staff'));
		outsider.send(snapshot('lobby'));
		await outsider.until({ topic: '__presence:lobby', event: 'state' });
		expect(outsider.of('__presence:staff')).toEqual([]);
		expect(outsider.ws.isSubscribed('__presence:staff')).toBe(false);

		member.send(snapshot('staff'));
		await vi.waitFor(() => expect(member.of('__presence:staff', 'state')).toHaveLength(2));
	});

	it('answers a hook that opens the member list of its own topic', async () => {
		const hook = vi.fn((ws, topic, ctx) => presence.hooks.subscribe(ws, '__presence:' + topic, ctx));
		await start(hook);
		const watcher = await server.connect('watcher');
		watcher.send({ type: 'subscribe', topic: 'room', ref: 1 });
		await watcher.until({ type: 'subscribed', topic: 'room' });
		expect(watcher.of('__presence:room', 'state')).toHaveLength(1);
		expect(hook).toHaveBeenCalledTimes(2);
	});
});
