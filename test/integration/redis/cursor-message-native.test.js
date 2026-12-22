import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { runInNewContext } from 'node:vm';
import { expect, it, vi } from 'vitest';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { createCursor } from '../../../src/redis/cursor.js';
import { parseSnapshot } from '../../../src/redis/cursor/erase.js';
import { snapshotRows } from '../../helpers/cursor-erasure.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { nativeTestServer } from '../helpers/capabilities.js';

const wait = { timeout: 5000, interval: 5 };

async function connect(server, id) {
	const socket = server.track(new WebSocket(server.wsUrl, { headers: { 'x-id': id } }));
	const frames = [];
	let error;
	function receive(frame) {
		if (frame.type === 'batch') frame.events.forEach(receive);
		else frames.push(frame);
	}
	socket.on('error', err => { error = err; });
	socket.on('message', raw => {
		try { receive(JSON.parse(raw.toString())); } catch (err) { error = err; }
	});
	const until = predicate => vi.waitFor(() => {
		if (error) throw error;
		expect(frames.some(predicate), id + ': ' + predicate).toBe(true);
	}, wait);
	await until(frame => frame.event === 'ready');
	frames.length = 0;
	const native = [...server.wsConnections].find(ws => ws.getUserData().id === id);
	return { socket, native, frames, until, send: frame => socket.send(JSON.stringify(frame)) };
}

async function binaryMove(client, topic, { x, y }) {
	client.send({ type: 'hello', caps: ['wire.ingress:1'] });
	await client.until(frame => frame.type === 'ingress-ok');
	client.send({ type: 'ingress-bind', kind: 'cursor.move:1', id: 1, target: { topic } });
	await client.until(frame => frame.type === 'ingress-bound' && frame.id === 1);
	// Binary tag, schema, binding id, sequence, then two big-endian float64s.
	const bytes = Buffer.alloc(20);
	bytes.set([0x03, 1, 1, 0]);
	bytes.writeDoubleBE(x, 4);
	bytes.writeDoubleBE(y, 12);
	client.socket.send(bytes);
}

const foreignBuffer = runInNewContext('bytes => new Uint8Array(bytes).buffer');

it.runIf(nativeTestServer).each([
	'direct', 'cursor.move:1', 'msg', 'msg only', 'parsed', 'ArrayBuffer', 'cross-realm ArrayBuffer', 'Uint8Array'
])('routes cursor messages through %s with the room grant gate armed', async shape => {
	const topic = 'room', tap = '__cursor:' + topic;
	const direct = shape === 'direct' || shape === 'cursor.move:1';
	const binary = shape === 'cursor.move:1' || shape === 'msg';
	const client = createBackendClient({ keyPrefix: 'cursor-message:' + randomUUID() + ':' });
	const cursors = createCursor(client, {
		throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, viewport: { enabled: true, padding: 0 }
	});
	const { message, close } = cursors.hooks;
	const results = [], getters = [];
	const remove = vi.spyOn(cursors, 'remove');
	function chained(ws, ctx) {
		const { platform } = ctx;
		const lazy = Object.getOwnPropertyDescriptor(ctx, 'data')?.get;
		if (lazy) getters.push(vi.spyOn(ctx, 'data', 'get'));
		if (shape === 'msg only') ctx = { platform, msg: ctx.msg };
		if (shape === 'parsed') ctx = { platform, data: ctx.msg };
		if (shape === 'ArrayBuffer') ctx = { platform, data: ctx.data };
		if (shape === 'cross-realm ArrayBuffer') ctx = { platform, data: foreignBuffer(new Uint8Array(ctx.data)) };
		if (shape === 'Uint8Array') ctx = { platform, data: new Uint8Array(ctx.data) };
		results.push(message(ws, ctx));
	}
	let server;
	try {
		server = await createTestServer({ host: '127.0.0.1', authorizeWireSubscribe: true, handler: {
			upgrade: ({ headers }) => ({ id: headers['x-id'] }),
			async open(ws, { platform }) {
				const { id } = ws.getUserData();
				if (id !== 'outsider') await platform.subscribe(ws, topic);
				if (id === 'member') await cursors.attach(ws, topic, platform);
				platform.send(ws, topic, 'ready', {});
			},
			message: direct ? message : chained,
			close
		} });
		const member = await connect(server, 'member');
		const move = (peer, data) => binary ? binaryMove(peer, topic, data) : peer.send({ type: 'cursor', topic, data });
		const expected = { x: 12.5, y: -2 };
		const viewport = { type: 'cursor-viewport', topic, rect: { x: 0, y: 0, w: 10, h: 10 } };
		const request = { type: 'cursor-snapshot', topic };
		await move(member, expected);
		member.send(viewport);
		member.send(request);
		member.send({ type: 'presence-snapshot', topic });
		if (!direct) {
			await vi.waitFor(() => expect(results).toHaveLength(4), wait);
			expect(results).toEqual([true, true, true, undefined]);
		}
		await member.until(frame => frame.topic === tap && frame.event === 'update' && frame.data.data.x === expected.x && frame.data.data.y === expected.y);
		await member.until(frame => frame.event === 'bulk' && frame.data.some(entry => entry.data.x === expected.x));
		expect(cursors.viewportFor(member.native, topic)).toEqual({ ...viewport.rect, zoom: 1 });
		await vi.waitFor(async () => expect(await cursors.list(topic)).toMatchObject([{ user: { id: 'member' }, data: expected }]), wait);

		// The room grant lets a request subscribe the socket, whose viewport
		// and moves count from then on. Without it nothing does.
		for (const id of ['outsider', 'reader']) {
			const peer = await connect(server, id);
			results.length = 0;
			peer.send(request);
			if (id === 'reader') await peer.until(frame => frame.event === 'bulk');
			await move(peer, { x: 99, y: 99 });
			peer.send(viewport);
			// A pong on this connection follows both writes.
			const pong = once(peer.socket, 'pong', { signal: AbortSignal.timeout(wait.timeout) });
			peer.socket.ping();
			await pong;
			if (!direct) expect(results).toEqual([true, true, true]);
			const stored = async () => Object.fromEntries((await cursors.list(topic)).map(({ user, data }) => [user.id, data]));
			if (id === 'reader') {
				expect(peer.frames.find(frame => frame.event === 'bulk').data).toMatchObject([{ data: expected }]);
				expect(peer.native.isSubscribed(tap)).toBe(true);
				expect(cursors.viewportFor(peer.native, topic)).toEqual({ ...viewport.rect, zoom: 1 });
				await vi.waitFor(async () => expect(await stored()).toEqual({ member: expected, reader: { x: 99, y: 99 } }), wait);
				continue;
			}
			expect(peer.frames.filter(frame => frame.topic === tap)).toEqual([]);
			expect(peer.native.isSubscribed(tap)).toBe(false);
			expect(cursors.viewportFor(peer.native, topic)).toBeNull();
			expect(await stored()).toEqual({ member: expected });
		}
		if (shape === 'msg') {
			expect(getters).toHaveLength(3);
			for (const getter of getters) expect(getter).not.toHaveBeenCalled();
		}
		if (direct) {
			// Putting topic first skips the adapter's JSON fast path. The
			// outside move reaches Redis but only the inside move comes back.
			member.send({ topic, type: 'cursor', data: { x: 50, y: 50 } });
			await vi.waitFor(async () => expect((await cursors.list(topic)).find(({ user }) => user.id === 'member')).toMatchObject({ data: { x: 50 } }), wait);
			member.send({ topic, type: 'cursor', data: { x: 3, y: 4 } });
			await member.until(frame => frame.event === 'update' && frame.data.data.x === 3);
			expect(member.frames.some(frame => frame.event === 'update' && frame.data.data.x === 50)).toBe(false);
		}
	} finally {
		try {
			await server?.close();
			await Promise.all(remove.mock.results.map(result => result.value));
		} finally {
			cursors.destroy();
			try { await resetBackendKeys(client); } finally { await client.quit(); }
		}
	}
});

it.runIf(nativeTestServer)('ignores malformed UTF-8 inside a cursor label without persisting or broadcasting a move', async () => {
	const topic = 'room';
	const client = createBackendClient({ keyPrefix: 'cursor-message:' + randomUUID() + ':' });
	const reader = client.duplicate();
	async function stored() {
		const rows = await snapshotRows(reader, client.key('cursor:{' + topic + '}'));
		return Object.values(rows).map(row => parseSnapshot(row).data);
	}
	const cursors = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
	const message = vi.spyOn(cursors.hooks, 'message');
	const close = vi.spyOn(cursors.hooks, 'close');
	const warn = vi.spyOn(console, 'warn');
	let server;
	try {
		server = await createTestServer({ host: '127.0.0.1', handler: {
			upgrade: () => ({ id: 'member' }),
			async open(ws, { platform }) {
				// The snapshot request below needs the room, not only the cursor channel.
				await platform.subscribe(ws, topic);
				await cursors.attach(ws, topic, platform);
				platform.send(ws, topic, 'ready', {});
			},
			message, close
		} });
		const member = await connect(server, 'member');
		// Topic first keeps these binary JSON frames on the raw byte path.
		const move = data => Buffer.from(JSON.stringify({ topic, type: 'cursor', data }));
		const original = { x: 1, label: 'marker!' };
		member.socket.send(move(original));
		await member.until(frame => frame.event === 'update');
		await vi.waitFor(async () => expect(await stored()).toEqual([original]), wait);
		member.frames.length = 0;

		const invalid = move({ ...original, x: 2 });
		invalid[invalid.indexOf('!')] = 0xff;
		member.socket.send(invalid);
		// The snapshot follows the bad frame and reads the current position.
		member.send({ topic, type: 'cursor-snapshot' });
		await member.until(frame => frame.event === 'bulk');
		expect.soft(message.mock.results.map(result => result.value)).toEqual([true, undefined, true]);
		expect.soft(warn).not.toHaveBeenCalledWith(expect.stringContaining('hooks.message'));
		expect.soft(member.frames.filter(frame => frame.event === 'update')).toEqual([]);
		expect.soft(member.frames.find(frame => frame.event === 'bulk').data).toMatchObject([{ data: original }]);
		expect.soft(await stored()).toEqual([original]);

		// An explicitly encoded replacement character is valid UTF-8.
		const next = { x: 3, label: 'marker\ufffd' };
		member.socket.send(move(next));
		await member.until(frame => frame.event === 'update' && frame.data.data.x === next.x);
		await vi.waitFor(async () => expect(await stored()).toEqual([next]), wait);
	} finally {
		warn.mockRestore();
		try {
			await server?.close();
			await Promise.all(close.mock.results.map(result => result.value));
		} finally {
			cursors.destroy();
			try { await resetBackendKeys(client); } finally { await client.quit(); }
		}
	}
});

it.runIf(nativeTestServer)('attaches from the subscribe hook that decides the same topic', async () => {
	const client = createBackendClient({ keyPrefix: 'cursor-in-hook:' + randomUUID() + ':' });
	const cursors = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
	let server, runs = 0;
	try {
		server = await createTestServer({ host: '127.0.0.1', authorizeWireSubscribe: false, handler: {
			upgrade: ({ headers }) => ({ id: headers['x-id'] }),
			open: (ws, { platform }) => { platform.send(ws, 'room', 'ready', {}); },
			async subscribe(ws, topic, { platform }) {
				runs++;
				await client.redis.ping();
				await cursors.attach(ws, topic, platform);
				if (ws.getUserData().id === 'refused') return false;
			},
			close: cursors.hooks.close
		} });
		const member = await connect(server, 'member');
		member.send({ type: 'subscribe', topic: 'room', ref: 1 });
		await member.until(frame => frame.type === 'subscribed' && frame.ref === 1);
		expect(member.native.isSubscribed('__cursor:room')).toBe(true);
		expect(runs).toBe(2);
		const refused = await connect(server, 'refused');
		refused.send({ type: 'subscribe', topic: 'room', ref: 1 });
		await refused.until(frame => frame.type === 'subscribe-denied' && frame.ref === 1);
		expect(refused.native.isSubscribed('__cursor:room')).toBe(false);
		expect(runs).toBe(4);
	} finally {
		await server?.close();
		cursors.destroy();
		await resetBackendKeys(client);
		await client.quit();
	}
});
