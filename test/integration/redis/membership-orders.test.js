// Redis presence and Redis cursors next to a subscribe hook that answers late and out
// of order: whoever holds a room is on its presence list and has the channels that the
// hook opens, and whoever does not hold it has nothing of it.

import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import { WebSocket } from 'ws';
import { createCursor } from '../../../src/redis/cursor.js';
import { createPresence } from '../../../src/redis/presence.js';
import { createBackendClient, isClusterBackend, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl, nativeTestServer } from '../helpers/capabilities.js';
import { brokenLater, runGatedOrder } from '../helpers/gated-room-orders.js';

// An adapter without this slot takes nothing back that a hook attaches too late.
const HOOK_RUNS = Symbol.for('adapter-uws.subscribe-hook-runs');
/** How long a step has at least, see settled(). */
const SETTLE_MS = 15;

describe.runIf(nativeTestServer && hashFieldTtl && globalThis[HOOK_RUNS])('Redis presence and cursors of a room that comes and goes', () => {
	let client, presence, cursors, server;
	const sockets = [];

	// The check of a `gated-` topic waits for a `gate` message, which says whether a
	// waiting check admits, the oldest one by default. Only then does it join, like an
	// app hook that asks a database first. With `after` the hook refuses or throws once
	// it has joined. A `gate-order` message is for the hooks that start after it: with
	// `early` they join before they check, and with `limited` they refuse at once. The
	// hook of a topic named `-cursors` also attaches the cursors, which runs it once more
	// for the check of attach(). The hook of one named `-direct` calls presence.join()
	// instead of the hook of the plugin.
	const gate = [];
	let calls = 0, order = { early: false, limited: false };
	/** The hook call whose attach() runs the hook once more. */
	const inside = new AsyncLocalStorage();
	/** Hooks and calls of attach() that are not done: one can wait for Redis or for its turn. */
	let running = 0;
	const run = async (work) => { running++; try { return await work(); } finally { running--; } };
	const subscribe = (ws, topic, ctx) => topic.startsWith('gated-') ? run(() => decide(ws, topic, ctx)) : undefined;
	async function decide(ws, topic, ctx) {
		const call = { id: ++calls, topic, early: order.early, inside: inside.getStore(), check: ctx.authorizationOnly === true };
		if (order.limited && !call.check && call.inside === undefined) return 'RATE_LIMITED';
		const setUp = async () => {
			const answer = topic.includes('-direct') && !call.check ? await presence.join(ws, topic, ctx.platform) : await presence.hooks.subscribe(ws, topic, ctx);
			if (topic.includes('-cursors') && !call.check) {
				const attached = run(() => inside.run(call.id, () => cursors.attach(ws, topic, ctx.platform)));
				if (topic.includes('-loose')) attached.catch(() => {});
				else await attached;
			}
			return answer;
		};
		const ready = call.early ? setUp() : null;
		ready?.catch(() => {});
		const { admit, after } = await new Promise((resolve) => gate.push({ call, go: resolve }));
		if (after === 'fail') throw new Error('the check failed');
		if (!admit) return false;
		const answer = await (ready ?? setUp());
		if (after === 'throw') throw new Error('refused after the join');
		return after === 'refuse' ? false : answer;
	}

	/**
	 * Wait for what a step has started. Redis answers in order, so each round takes every
	 * call one command further, also when an answer needs longer than usual.
	 */
	async function settled() {
		const servers = isClusterBackend() ? client.redis.nodes('master') : [client.redis];
		for (let round = 0; round < 5; round++) {
			await Promise.all(servers.map((server) => server.ping()));
			await new Promise((resolve) => setTimeout(resolve, SETTLE_MS / 5));
		}
	}

	function message(ws, ctx) {
		if (presence.hooks.message(ws, ctx) || cursors.hooks.message(ws, ctx)) return;
		const { platform } = ctx, env = ctx.msg ?? JSON.parse(Buffer.from(ctx.data).toString());
		if (env.type === 'gate') {
			const at = env.call === undefined ? 0 : gate.findIndex((waiting) => waiting.call.id === env.call);
			if (at >= 0) gate.splice(at, 1)[0]?.go(env);
		} else if (env.type === 'gate-order') order = { early: env.early === true, limited: env.limited === true };
		else if (env.type === 'remove') platform.unsubscribe(ws, env.topic);
		else if (env.type === 'server-subscribe') platform.subscribe(ws, env.topic).then((denied) => platform.send(ws, 'audit', 'server-subscribed', denied));
		else if (env.type === 'attach') {
			// Server code lets a connection see the cursors of a room it is not in.
			cursors.attach(ws, env.topic, platform).then(() => null, (error) => error.reason ?? error.name)
				.then((refused) => platform.send(ws, 'audit', 'attached', { id: env.id, refused }));
		} else if (env.type === 'standing') {
			settled().then(async () => {
				const standing = async (topic) => ({
					topic, member: await presence.count(topic) > 0, room: ws.isSubscribed(topic),
					tap: ws.isSubscribed('__presence:' + topic), cursors: ws.isSubscribed('__cursor:' + topic)
				});
				const rooms = await Promise.all((env.topics ?? [env.topic]).map(standing));
				platform.send(ws, 'audit', 'standing', {
					id: env.id, waiting: running, calls: gate.map((waiting) => waiting.call), ...(env.topics ? { rooms } : rooms[0])
				});
			});
		}
	}

	beforeAll(async () => {
		const { createTestServer } = await import('svelte-adapter-uws/testing');
		client = createBackendClient({ keyPrefix: 'membership-orders:' + randomUUID() + ':' });
		const select = ({ id }) => ({ id });
		presence = createPresence(client, { binary: false, select });
		cursors = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, select });
		server = await createTestServer({ authorizeWireSubscribe: false, handler: {
			upgrade: ({ headers }) => ({ id: headers['x-id'] }), subscribe, message,
			unsubscribe: presence.hooks.unsubscribe,
			close(ws, ctx) { return Promise.all([presence.hooks.close(ws, ctx), cursors.hooks.close(ws, ctx)]); }
		} });
	});
	afterEach(() => {
		for (const socket of sockets.splice(0)) socket.terminate();
		for (const { go } of gate.splice(0)) go({ admit: false });
	});
	afterAll(async () => {
		await server?.close();
		presence?.destroy();
		cursors?.destroy();
		try { await resetBackendKeys(client); } finally { await client?.quit(); }
	});

	async function peer(id) {
		const socket = server.track(new WebSocket(server.wsUrl, { headers: { 'x-id': id } })), frames = [];
		sockets.push(socket);
		const receive = (frame) => frame.type === 'batch' ? frame.events.forEach(receive) : frames.push(JSON.stringify(frame));
		socket.on('message', (data) => receive(JSON.parse(data.toString())));
		await once(socket, 'open');
		return {
			frames, send: (frame) => socket.send(JSON.stringify(frame)),
			async waitFor(match, ms) {
				for (const end = Date.now() + ms; Date.now() < end; await new Promise((resolve) => setTimeout(resolve, 2))) {
					const parsed = frames.map((raw) => JSON.parse(raw)).find(match);
					if (parsed) return { parsed };
				}
				return null;
			}
		};
	}

	// The calls of the hook that wait are named in the order they came.
	async function room(name) {
		const topic = name + '-' + randomUUID().slice(0, 8), p = await peer(topic);
		let asked = 0;
		const look = async () => {
			const id = 'look ' + asked++;
			p.send({ type: 'standing', topic, id });
			const { calls, member, room, tap, cursors } = (await p.waitFor((f) => f.event === 'standing' && f.data.id === id, 3000)).parsed.data;
			return { calls, has: Object.entries({ member, room, tap, cursors }).filter(([, has]) => has).map(([name]) => name) };
		};
		return {
			p, topic,
			/** What the connection has of the room. */
			has: async () => (await look()).has,
			/** Send a frame, and name the calls of the hook it starts. */
			async send(frame, order = {}) {
				const before = (await look()).calls.map((call) => call.id);
				p.send({ type: 'gate-order', ...order });
				await look();
				p.send({ type: frame.type, topic, ...frame, ...(frame.topics && { topics: frame.topics.map((other) => other === name ? topic : other) }) });
				return (await look()).calls.map((call) => call.id).filter((id) => !before.includes(id));
			},
			/** Let a call go on, and name the ones it starts. */
			async answer(call, admit = true, after) {
				const before = (await look()).calls.map((waiting) => waiting.id);
				p.send({ type: 'gate', call, admit, after });
				return (await look()).calls.map((waiting) => waiting.id).filter((id) => !before.includes(id));
			},
			answered: async (ref) => (await p.waitFor((f) => f.type?.startsWith('subscribe') && f.ref === ref && f.topic === topic, 3000))?.parsed.type
		};
	}
	const everything = ['member', 'room', 'tap'];

	it('keeps a member whose hook has joined while a later subscribe is refused', async () => {
		const { has, send, answer, answered } = await room('gated-refused-in-between');
		const [left] = await send({ type: 'subscribe', ref: 1 });
		await send({ type: 'unsubscribe' });
		const [back] = await send({ type: 'subscribe', ref: 2 }, { early: true });
		await answer(left);
		await send({ type: 'subscribe', ref: 3 }, { limited: true });
		expect(await answered(3)).toBe('subscribe-denied');
		await answer(back);
		expect(await answered(2)).toBe('subscribed');
		expect(await has()).toEqual(everything);
	}, 30_000);

	it.each(['presence-snapshot', 'cursor-snapshot'])('keeps a member whose batch still waits while a %s is checked', async (request) => {
		const { has, send, answer, answered } = await room('gated-batch-in-between');
		const [left] = await send({ type: 'subscribe', ref: 1 });
		await send({ type: 'unsubscribe' });
		const [back, other] = await send({ type: 'subscribe-batch', topics: ['gated-batch-in-between', 'gated-batch-other'], ref: 2 });
		await answer(left);
		await answer(back);
		await send({ type: request });
		await answer(other);
		expect(await answered(2)).toBe('subscribed');
		expect(await has()).toEqual(everything);
	}, 30_000);

	it('refuses a subscribe whose hook had joined before the member was taken back', async () => {
		const { has, send, answer, answered } = await room('gated-joined-before');
		const [first] = await send({ type: 'subscribe', ref: 1 });
		await send({ type: 'remove' });
		const [second] = await send({ type: 'subscribe', ref: 2 });
		await answer(first);
		const [third] = await send({ type: 'subscribe', ref: 3 }, { early: true });
		await answer(second, false);
		const [fourth] = await send({ type: 'subscribe', ref: 4 }, { early: true });
		await answer(third, false);
		expect(await has()).toEqual([]);
		await answer(fourth);
		expect(await answered(4)).toBe('subscribe-denied');
		expect(await has()).toEqual([]);
	}, 30_000);

	const forgetHookRuns = () => { globalThis[HOOK_RUNS].storage = null; };
	it.each([
		['subscribe', 'the first attach of the process'], ['subscribe', 'a later one'],
		['subscribe-batch', 'a later one'], ['server-subscribe', 'a later one']
	])('gives a removed member no cursors when the hook of a %s attaches them afterwards (%s)', async (type, which) => {
		if (which !== 'a later one') forgetHookRuns();
		const topic = 'gated-removed-cursors-' + type + which.length;
		const { p, has, send, answer } = await room(topic);
		const [joined] = await send({ type: 'subscribe', ref: 1 });
		for (const check of await answer(joined)) await answer(check);
		expect(await has()).toEqual([...everything, 'cursors']);
		await send({ type: 'remove' });
		const [removed] = await send({ type, topics: [topic], ref: 2 });
		await send({ type: 'remove' });
		for (const check of await answer(removed)) await answer(check);
		expect((await p.waitFor((f) => f?.event === 'server-subscribed' || f?.ref === 2, 3000))?.parsed).toMatchObject(type === 'server-subscribe' ? { data: 'FORBIDDEN' } : { type: 'subscribe-denied', reason: 'FORBIDDEN' });
		expect(await has()).toEqual([]);
	}, 30_000);

	it.each(['the first attach of the process', 'a later one'])('gives a member who came back the cursors while the hook of the removed one runs (%s)', async (which) => {
		if (which !== 'a later one') forgetHookRuns();
		const { has, send, answer, answered } = await room('gated-back-cursors-' + which.length);
		const [removed] = await send({ type: 'subscribe', ref: 1 });
		await send({ type: 'remove' });
		const [back] = await send({ type: 'subscribe', ref: 2 });
		for (const check of await answer(back)) await answer(check);
		expect(await answered(2)).toBe('subscribed');
		expect(await has()).toEqual([...everything, 'cursors']);
		for (const check of await answer(removed)) await answer(check);
		expect(await has()).toEqual([...everything, 'cursors']);
	}, 30_000);

	it.each([['attach', 1], ['attach', 3], ['server-subscribe', 1], ['server-subscribe', 3]])('lets a page back in that every check admits while a check of server code ends in between (%s, page left %i times)', async (type, times) => {
		// The first attach of a process counts as the hook's own, see hookOpening().
		globalThis[HOOK_RUNS].storage ??= new AsyncLocalStorage();
		const { has, send, answer, answered } = await room('gated-in-between-' + type + times);
		let [page] = await send({ type: 'subscribe', ref: 0 });
		for (let n = 1; n <= times; n++) {
			await send({ type: 'unsubscribe' });
			const [server] = await send({ type, id: type + n });
			await answer(page);
			[page] = await send({ type: 'subscribe', ref: n });
			await answer(server, type === 'attach');
		}
		await answer(page);
		expect(await answered(times)).toBe('subscribed');
		await expect.poll(has).toEqual(type === 'attach' ? [...everything, 'cursors'] : everything);
	}, 30_000);

	it.each(['before', 'after'])('leaves a removed member the cursors that server code attaches %s the hook does', async (when) => {
		const { p, has, send, answer } = await room('gated-watching-cursors-' + when);
		const attach = async () => {
			const [check] = await send({ type: 'attach', id: when });
			await answer(check);
			expect((await p.waitFor((f) => f?.event === 'attached', 3000))?.parsed.data.refused).toBeNull();
		};
		const [removed] = await send({ type: 'subscribe', ref: 1 });
		await send({ type: 'remove' });
		if (when === 'before') await attach();
		const [back, check] = await send({ type: 'subscribe', ref: 2 }, { early: true });
		await answer(check ?? back);
		if (when === 'after') await attach();
		await answer(removed);
		await answer(back, false);
		expect(await has()).toEqual(['cursors']);
	}, 30_000);

	it('takes back what the check of an attach sets up after the member was removed', async () => {
		const { has, send, answer } = await room('gated-check-cursors-loose-direct');
		const [joined] = await send({ type: 'subscribe', ref: 1 });
		const [check] = await answer(joined);
		expect(await has()).toEqual(everything);
		await send({ type: 'remove' });
		await answer(check);
		expect(await has()).toEqual([]);
	}, 30_000);

	it('keeps a room, its presence list and its channels together in every order', async () => {
		// GATED_ORDERS=from-to runs other orders than these.
		const [from, to] = (process.env.GATED_ORDERS ?? '1-25').split('-').map(Number);
		let p, rooms = [];
		for (let seed = from; seed <= to; seed++) {
			// A connection may join 100 presence rooms.
			if ((seed - from) % 40 === 0) p = await peer('orders-' + seed);
			const { order, topics, waiting, broken } = await runGatedOrder(p, seed);
			expect.soft(waiting + broken.length, `seed ${seed} leaves ${broken.join(' and ')} after ${order}`).toBe(0);
			rooms.push(...topics);
			if (rooms.length < 80 && seed < to) continue;
			expect.soft(await brokenLater(p, rooms), 'what came later').toEqual([]);
			rooms = [];
		}
	}, 600_000);
});
