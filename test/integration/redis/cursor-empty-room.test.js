import { expect, it, onTestFinished, vi } from 'vitest';
import { randomUUID } from 'node:crypto';
import { WebSocket } from 'ws';
import { createCursor as createMemoryCursor } from 'svelte-adapter-uws/plugins/cursor';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { createCursor } from '../../../src/redis/cursor.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { nativeTestServer } from '../helpers/capabilities.js';

const WAIT = { timeout: 10_000, interval: 10 };
const ROOM = 'board';

async function serve(kind, prefix, options = {}) {
	let client, cursors;
	if (kind === 'redis') {
		client = createBackendClient({ keyPrefix: prefix });
		cursors = createCursor(client, { throttle: 0, ...options });
	} else cursors = createMemoryCursor({ throttle: 0, ...options });
	const server = await createTestServer({ handler: {
		subscribe: (_ws, topic) => topic === ROOM ? null : 'FORBIDDEN',
		message(ws, ctx) {
			if (ctx.msg?.type === 'attach') return cursors.attach(ws, ROOM, ctx.platform);
			if (ctx.msg?.type === 'fence') { ctx.platform.send(ws, ROOM, 'fence', null); return; }
			return cursors.hooks.message(ws, { ...ctx, data: ctx.msg });
		},
		close: cursors.hooks.close
	} });
	onTestFinished(async () => {
		await server.close();
		cursors.destroy?.();
		if (client) { await resetBackendKeys(client); await client.quit(); }
	});
	return { server, cursors, count: async () => (await cursors.list(ROOM)).length };
}

async function connectSocket(server) {
	const socket = server.track(new WebSocket(server.wsUrl)), frames = [], connection = { socket, frames, fenced: false };
	socket.on('message', (raw, binary) => {
		if (binary) { frames.push({ binary: raw.toString('hex') }); return; }
		const message = JSON.parse(raw.toString());
		if (message.event === 'fence') connection.fenced = true;
		if (message.topic === '__cursor:' + ROOM && message.event) frames.push(message);
	});
	await new Promise((resolve, reject) => { socket.once('open', resolve); socket.once('error', reject); });
	connection.send = message => socket.send(JSON.stringify(message));
	return connection;
}

async function startMover({ server, count }) {
	const mover = await connectSocket(server);
	mover.send({ type: 'attach' });
	await expect.poll(() => mover.frames.length, WAIT).toBeGreaterThan(1);
	mover.send({ type: 'cursor', topic: ROOM, data: { x: 3, y: 4 } });
	await expect.poll(count, WAIT).toBe(1);
	return mover;
}

// Clock readings, generated keys and the instance's renewal flag aside, every
// frame has to match the in-memory plugin's. Binary frames of a filled room
// hold generated keys, so only an empty one is compared byte for byte.
const comparable = filled => frame => {
	if (frame.binary) return filled ? 'binary' : frame.binary;
	const { event, data, ...rest } = frame;
	const row = value => ({ ...value, ...('key' in value ? { key: 'key' } : {}), ...('t' in value ? { t: 0 } : {}) });
	return { event, data: Array.isArray(data) ? data.map(row) : row(data), ...rest };
};

it.runIf(nativeTestServer).each([
	['JSON', []],
	['binary', ['cursor.protocol:2']],
	['binary dictionary', ['cursor.protocol:2', 'cursor.protocol:3']]
])('answers %s clients with the frames of the in-memory plugin for an empty and a filled room', async (_name, caps) => {
	const answers = {};
	for (const kind of ['memory', 'redis']) {
		const instance = await serve(kind, 'inttest-cursor-empty:' + randomUUID() + ':');
		const read = async filled => {
			const viewer = await connectSocket(instance.server);
			if (caps.length) viewer.send({ type: 'hello', caps });
			viewer.send({ type: 'subscribe', topic: ROOM, ref: 1 });
			viewer.send({ type: 'cursor-snapshot', topic: ROOM });
			await expect.poll(() => viewer.frames.length, WAIT).toBeGreaterThanOrEqual(4);
			// Answered in order, so an extra frame would arrive before this one.
			viewer.send({ type: 'fence' });
			await expect.poll(() => viewer.fenced, WAIT).toBe(true);
			viewer.socket.close();
			return viewer.frames.map(comparable(filled));
		};
		const empty = await read(false);
		await startMover(instance);
		answers[kind] = { empty, filled: await read(true) };
	}
	expect(answers.redis).toEqual(answers.memory);
	expect(answers.redis.empty).toHaveLength(4);
	if (!caps.length) expect(answers.redis.empty.slice(2).map(({ event, data }) => [event, data])).toEqual([['catalog', []], ['bulk', []]]);
	expect(answers.redis.filled.includes('binary')).toBe(caps.length > 0);
});

it.runIf(nativeTestServer).each([true, false])('clears the cursors of a client that reconnects to an emptied room, binary %s', async binary => {
	const prefix = 'inttest-cursor-empty:' + randomUUID() + ':';
	const watching = await serve('redis', prefix, { binary }), moving = await serve('redis', prefix, { binary });
	vi.stubGlobal('window', globalThis);
	const { connect, on, ready } = await import('svelte-adapter-uws/client');
	const { cursor } = await import('svelte-adapter-uws/plugins/cursor/store');
	const connection = connect({ url: watching.server.wsUrl, reconnectDelay: 20 });
	let shown = new Map();
	const stops = [on(ROOM).subscribe(() => {}), cursor(ROOM).subscribe(value => { shown = value; })];
	onTestFinished(() => { for (const stop of stops) stop(); connection.close(); vi.unstubAllGlobals(); });
	await ready();
	connection.send({ type: 'attach' });
	const mover = await startMover(moving);
	await expect.poll(() => [...shown.values()].map(({ data }) => data), WAIT).toEqual([{ x: 3, y: 4 }]);

	connection.simulateOffline();
	await expect.poll(() => watching.server.wsConnections.size, WAIT).toBe(0);
	mover.socket.close();
	await expect.poll(moving.count, WAIT).toBe(0);
	expect(shown.size).toBe(1);
	connection.resumeOnline();
	await expect.poll(() => shown.size, WAIT).toBe(0);
});
