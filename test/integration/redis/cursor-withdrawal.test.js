import { nativeTestServer } from '../helpers/capabilities.js';
import { afterEach, expect, it } from 'vitest';
import { randomUUID } from 'node:crypto';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { createCursor } from '../../../src/redis/cursor.js';

const sockets = [], servers = [], trackers = [], clients = [], releases = [];
afterEach(async () => {
	for (const release of releases.splice(0)) release();
	for (const socket of sockets.splice(0)) socket.terminate();
	const results = await Promise.allSettled(servers.splice(0).map((server) => server.close()));
	for (const tracker of trackers.splice(0)) tracker.destroy();
	for (const client of clients.splice(0)) {
		results.push(...await Promise.allSettled([resetBackendKeys(client)]));
		results.push(...await Promise.allSettled([client.quit()]));
	}
	const errors = results.filter((result) => result.status === 'rejected').map((result) => result.reason);
	if (errors.length) throw new AggregateError(errors, 'Cursor withdrawal cleanup failed');
});

const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
async function waitFor(read, label) {
	const deadline = Date.now() + 10000;
	while (!await read()) {
		if (Date.now() >= deadline) throw new Error('Timed out waiting for ' + label);
		await delay(5);
	}
}
function deferred() {
	let resolve;
	const promise = new Promise((done) => { resolve = done; });
	releases.push(() => resolve());
	return { promise, resolve };
}

async function connect(server, id) {
	const socket = server.track(new WebSocket(server.wsUrl, { headers: { 'x-id': id } }));
	sockets.push(socket);
	const frames = [], state = { error: null };
	const append = (frame) => { if (frame.type === 'batch') frame.events.forEach(append); else frames.push(frame); };
	socket.on('message', (data, binary) => { if (!binary) { try { append(JSON.parse(data.toString())); } catch (error) { state.error = error; } } });
	socket.on('error', (error) => { state.error = error; });
	await waitFor(() => { if (state.error) throw state.error; return frames.some((frame) => frame.event === 'ready'); }, id + ' attached');
	return { socket, frames, state };
}
async function command(connection, action, fields = {}) {
	const ref = randomUUID();
	connection.socket.send(JSON.stringify({ type: 'cursor-control', action, ref, ...fields }));
	let reply;
	await waitFor(() => {
		if (connection.state.error) throw connection.state.error;
		reply = connection.frames.find((frame) => frame.event === 'control' && frame.data.ref === ref)?.data;
		return !!reply;
	}, action);
	if (reply.error) throw new Error('Control failed: ' + reply.error);
	return reply;
}
const move = (connection, topic, x) => connection.socket.send(JSON.stringify({ type: 'cursor', topic, data: { x, y: 0 } }));
const report = (connection, topic) => connection.socket.send(JSON.stringify({ type: 'cursor-viewport', topic, rect: { x: 0, y: 0, w: 10, h: 10 } }));
function positions(connection, topic) {
	return connection.frames.filter((frame) => frame.topic === '__cursor:' + topic && ['update', 'bulk'].includes(frame.event))
		.flatMap((frame) => frame.event === 'bulk' ? frame.data : [frame.data]);
}
const seen = (connection, topic, x) => positions(connection, topic).some((entry) => entry.data?.x === x);

/**
 * Two instances on one real Redis. `marker` and `actor` connect to the local
 * one, `observer` to the peer, all attached to the same room. Control frames
 * let a test drive server-side calls on the actor's own socket.
 */
async function fixture() {
	const id = randomUUID(), topic = 'withdraw-' + id, prefix = 'cursor-withdraw:' + id + ':';
	const start = async () => {
		const client = createBackendClient({ keyPrefix: prefix });
		clients.push(client);
		const cursor = createCursor(client, { binary: false, throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
		trackers.push(cursor);
		let marker, readGate, parkedRead;
		const server = await createTestServer({ handler: {
			upgrade: ({ headers }) => ({ id: headers['x-id'] }),
			subscribe: (_ws, name) => (name === topic ? null : 'FORBIDDEN'),
			close: (ws, context) => cursor.hooks.close(ws, context),
			async open(ws, { platform }) {
				await cursor.attach(ws, topic, platform);
				if (ws.getUserData().id === 'marker') marker = ws;
				platform.send(ws, 'control', 'ready', {});
			},
			async message(ws, context) {
				const data = context.msg;
				if (data?.type !== 'cursor-control') { cursor.hooks.message(ws, { ...context, data }); return; }
				const { platform } = context;
				try {
					if (data.action === 'raw-unsubscribe') ws.unsubscribe('__cursor:' + topic);
					else if (data.action === 'revoke-room') platform.unsubscribe(ws, topic);
					else if (data.action === 'attach') await cursor.attach(ws, topic, platform);
					else if (data.action === 'detach') cursor.detach(ws, topic, platform);
					// Sent on the actor's own socket, so it is handled after every
					// earlier actor frame; the move it makes for the marker, which
					// still holds its tap, reaches the observer after them too.
					else if (data.action === 'fence') cursor.update(marker, topic, { x: data.x, y: 0 }, platform);
					else if (data.action === 'begin-snapshot') {
						readGate = { entered: deferred(), release: deferred() };
						const read = client.redis.hgetall.bind(client.redis);
						let armed = true;
						client.redis.hgetall = async (key) => {
							if (armed && key === client.key('cursor:{' + topic + '}')) { armed = false; readGate.entered.resolve(); await readGate.release.promise; }
							return read(key);
						};
						parkedRead = cursor.snapshot(ws, topic, platform);
						await readGate.entered.promise;
					} else if (data.action === 'release-snapshot') { readGate.release.resolve(); await parkedRead; }
					else if (data.action !== 'state') throw new Error('Unknown control');
					platform.send(ws, 'control', 'control', { ref: data.ref, tap: ws.isSubscribed('__cursor:' + topic), reports: cursor.stats().viewportsReported });
				} catch (error) { platform.send(ws, 'control', 'control', { ref: data.ref, error: error.code || error.name }); }
			}
		} });
		servers.push(server);
		return { server, cursor, client };
	};
	const local = await start(), peer = await start();
	const observer = await connect(peer.server, 'observer');
	const marker = await connect(local.server, 'marker');
	const actor = await connect(local.server, 'actor');
	return { ...local, topic, actor, observer, marker };
}

/** Wait until everything the actor sent so far has been handled and relayed. */
let fences = 900;
async function fence(fx) {
	const x = ++fences;
	await command(fx.actor, 'fence', { x });
	await waitFor(() => seen(fx.observer, fx.topic, x), 'fence ' + x);
}

it.runIf(nativeTestServer).each([
	['a raw native unsubscribe', 'raw-unsubscribe'],
	['platform.unsubscribe of the room itself', 'revoke-room']
])('stops relaying and persisting a socket\'s moves after %s, until it attaches again', async (_label, revoke) => {
	const fx = await fixture();
	const { cursor, topic, actor, observer } = fx;
	move(actor, topic, 1);
	await waitFor(() => seen(observer, topic, 1), 'first move at the peer');

	expect((await command(actor, revoke)).tap).toBe(false);
	move(actor, topic, 2);
	await fence(fx);
	await delay(50);
	expect(seen(observer, topic, 2)).toBe(false);
	// The room's Redis hash still holds the last authorized position.
	expect((await cursor.list(topic)).find((entry) => entry.user.id === 'actor').data.x).toBe(1);

	expect((await command(actor, 'attach')).tap).toBe(true);
	move(actor, topic, 4);
	await waitFor(() => seen(observer, topic, 4), 'move after a fresh attach');
});

it.runIf(nativeTestServer)('does not announce a revoked socket that never moved', async () => {
	const fx = await fixture();
	const { cursor, topic, actor, observer } = fx;
	await command(actor, 'revoke-room');
	move(actor, topic, 5);
	await fence(fx);
	await delay(50);
	const joined = observer.frames.filter((frame) => frame.event === 'join' && frame.data?.user?.id === 'actor');
	expect(joined).toEqual([]);
	expect((await cursor.list(topic)).some((entry) => entry.user.id === 'actor')).toBe(false);
});

it.runIf(nativeTestServer)('releases a spectator\'s viewport report on every detach across attach cycles', async () => {
	const { topic, actor } = await fixture();
	for (let i = 0; i < 3; i++) {
		if (i > 0) expect((await command(actor, 'attach')).tap).toBe(true);
		report(actor, topic);
		// The control frame follows the report on the same socket.
		expect((await command(actor, 'state')).reports).toBe(1);
		const reply = await command(actor, 'detach');
		expect(reply).toMatchObject({ tap: false, reports: 0 });
	}
});

it.runIf(nativeTestServer)('releases a viewport report when the room is revoked without a call into the tracker', async () => {
	const { topic, actor } = await fixture();
	report(actor, topic);
	expect((await command(actor, 'state')).reports).toBe(1);
	await command(actor, 'revoke-room');
	// The next frame for the room finds the tap gone and releases the report.
	report(actor, topic);
	expect((await command(actor, 'state')).reports).toBe(0);
});

it.runIf(nativeTestServer)('sends no roster from a real backend read in flight when the tap is withdrawn', async () => {
	const fx = await fixture();
	const { topic, actor, marker, observer } = fx;
	move(marker, topic, 7);
	await waitFor(() => seen(observer, topic, 7), 'persisted marker move');
	// Cursor attachment owns its tap. A client-named snapshot additionally
	// requires a confirmed subscription to the base room.
	const ref = randomUUID();
	actor.socket.send(JSON.stringify({ type: 'subscribe', topic, ref }));
	await waitFor(() => actor.frames.some(frame => frame.type === 'subscribed' && frame.ref === ref), 'base room grant');
	const from = actor.frames.length;
	await command(actor, 'begin-snapshot');
	await command(actor, 'raw-unsubscribe');
	await command(actor, 'release-snapshot');
	expect(actor.frames.slice(from).filter((frame) => frame.event === 'catalog' || frame.event === 'bulk')).toEqual([]);
});
