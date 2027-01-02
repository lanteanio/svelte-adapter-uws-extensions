// The deadlines of a Redis connection: when they pass, and what they cost a
// connection that answers.

import { createServer } from 'node:net';
import { setFlagsFromString } from 'node:v8';
import { afterEach, expect, it, vi } from 'vitest';
import { createRedisClient } from '../../src/redis/index.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';

const cleanup = [];
afterEach(async () => {
	while (cleanup.length) await cleanup.pop()();
	resetRuntimeEnv();
	vi.restoreAllMocks();
});

/** A server that answers PING and the handshake until `silent` is set. */
async function peer() {
	const state = { silent: false, sockets: new Set(), seen: 0 };
	const server = createServer((socket) => {
		state.sockets.add(socket);
		socket.on('close', () => state.sockets.delete(socket));
		socket.on('error', () => {});
		socket.on('data', (chunk) => {
			// One answer for each command; no argument here starts with an asterisk.
			const commands = chunk.toString('latin1').match(/^\*\d+\r$/gm)?.length ?? 0;
			state.seen += commands;
			if (!state.silent) socket.write('+PONG\r\n'.repeat(commands));
		});
	});
	await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
	cleanup.push(async () => {
		for (const socket of state.sockets) socket.destroy();
		await new Promise((resolve) => server.close(resolve));
	});
	return { ...state, state, url: 'redis://127.0.0.1:' + server.address().port };
}

async function connected(url, options) {
	const client = createRedisClient({ url, autoShutdown: false, options: { enableReadyCheck: false, retryStrategy: () => 60_000, ...options } });
	client.redis.on('error', () => {});
	cleanup.push(() => { client.redis.disconnect(); });
	await client.redis.ping();
	return client.redis;
}

/** Time that only moves when the test says so. */
function virtualTime() {
	const timers = new Set();
	const clock = {
		now: 0,
		advance(to) {
			clock.now = to;
			for (const timer of timers) if (timer.at <= to) { timers.delete(timer); timer.callback(); }
		}
	};
	setRuntimeEnv({
		clock: { monotonic: () => clock.now },
		timers: {
			set(callback, ms) { const timer = { callback, at: clock.now + ms }; timers.add(timer); return timer; },
			clear(timer) { timers.delete(timer); }
		}
	});
	return clock;
}

const outcome = (promise) => {
	const result = { settled: false };
	promise.then((value) => Object.assign(result, { settled: true, value }), (error) => Object.assign(result, { settled: true, error }));
	return result;
};
const turn = () => new Promise((resolve) => setTimeout(resolve, 20));

it('sets one timer for commands that follow each other', async () => {
	const { url } = await peer();
	const redis = await connected(url, { socketTimeout: undefined });
	const timers = vi.spyOn(globalThis, 'setTimeout');
	for (let i = 0; i < 50; i++) await redis.ping();
	expect(timers.mock.calls.length).toBeLessThanOrEqual(1);
});

it.each([
	['one after the other', async (redis) => { for (let i = 0; i < 3; i++) await redis.ping(); }],
	['at once', (redis) => Promise.all([redis.ping(), redis.ping(), redis.ping()])]
])('does not hold the process open once all commands have their answers (%s)', async (_name, work) => {
	const { url } = await peer();
	const redis = await connected(url);
	const timers = vi.spyOn(globalThis, 'setTimeout');
	const cleared = vi.spyOn(globalThis, 'clearTimeout');
	const holding = () => timers.mock.results.filter(({ value }) => value.hasRef() && !cleared.mock.calls.some(([timer]) => timer === value)).length;
	// Shorter than the running timers, so these commands set their own.
	redis.options.commandTimeout = redis.options.socketTimeout = 4000;
	await work(redis);
	expect(timers.mock.calls.length).toBeGreaterThan(0);
	expect(holding()).toBe(0);
	const late = redis.ping();
	expect(holding()).toBeGreaterThan(0);
	await late;
	expect(holding()).toBe(0);
});

it('gives each command its full time and not a moment more', async () => {
	const clock = virtualTime();
	const { url, state } = await peer();
	const redis = await connected(url, { commandTimeout: 100, socketTimeout: undefined });
	clock.advance(50);
	state.silent = true;
	const first = outcome(redis.ping());
	clock.advance(60);
	const second = outcome(redis.ping());
	// The timer of the answered command.
	clock.advance(100);
	clock.advance(149);
	await turn();
	expect(first.settled).toBe(false);
	clock.advance(150);
	await turn();
	expect(first.error).toMatchObject({ name: 'TimeoutError', code: 'OPERATION_TIMEOUT', ms: 100 });
	// Its answer would have been the second one on this connection.
	expect(second.error).toBe(first.error);
	expect(redis.status).toBe('reconnecting');
});

it('takes the earliest deadline when a later command has less time', async () => {
	const clock = virtualTime();
	const { url, state } = await peer();
	const redis = await connected(url, { commandTimeout: 100, socketTimeout: undefined });
	state.silent = true;
	const patient = outcome(redis.ping());
	redis.options.commandTimeout = 30;
	const brief = outcome(redis.ping());
	clock.advance(29);
	await turn();
	expect(brief.settled).toBe(false);
	clock.advance(30);
	await turn();
	expect(brief.error).toMatchObject({ code: 'OPERATION_TIMEOUT', ms: 30 });
	expect(patient.error).toBe(brief.error);
});

it('rejects every unsent command at its own deadline', async () => {
	const clock = virtualTime();
	const { url } = await peer();
	const redis = await connected(url, { commandTimeout: 100, socketTimeout: undefined, enableOfflineQueue: true, maxRetriesPerRequest: null });
	redis.stream.destroy();
	await vi.waitFor(() => expect(redis.status).toBe('reconnecting'));
	const early = outcome(redis.ping());
	clock.advance(40);
	const late = outcome(redis.ping());
	clock.advance(100);
	await turn();
	expect(early.error).toMatchObject({ code: 'OPERATION_TIMEOUT', ms: 100 });
	expect(late.settled).toBe(false);
	expect(redis.offlineQueue.length).toBe(1);
	clock.advance(139);
	await turn();
	expect(late.settled).toBe(false);
	clock.advance(140);
	await turn();
	expect(late.error).toMatchObject({ code: 'OPERATION_TIMEOUT', ms: 100 });
	expect(redis.offlineQueue.length).toBe(0);
});

it('watches for silence with one timer and one listener', async () => {
	const { url } = await peer();
	const redis = await connected(url, { commandTimeout: undefined });
	const timers = vi.spyOn(globalThis, 'setTimeout');
	const listeners = vi.spyOn(redis.stream, 'on');
	const once = vi.spyOn(redis.stream, 'once');
	for (let i = 0; i < 50; i++) await redis.ping();
	expect(timers.mock.calls.length).toBeLessThanOrEqual(1);
	expect(listeners.mock.calls.length + once.mock.calls.length).toBeLessThanOrEqual(1);
});

it('closes a silent socket after socketTimeout, counted from the last data while an answer is missing', async () => {
	const clock = virtualTime();
	const { url, state } = await peer();
	const redis = await connected(url, { commandTimeout: undefined, socketTimeout: 100 });
	const { stream } = redis;
	// Nothing is owed: silence is fine.
	clock.advance(500);
	await turn();
	expect(stream.destroyed).toBe(false);
	state.silent = true;
	const waiting = outcome(redis.ping());
	clock.advance(560);
	// Half an answer is data.
	const [socket] = state.sockets;
	socket.write('+PO');
	await vi.waitFor(() => expect(stream.bytesRead).toBeGreaterThan(0));
	await turn();
	clock.advance(600);
	clock.advance(659);
	await turn();
	expect(stream.destroyed).toBe(false);
	expect(waiting.settled).toBe(false);
	clock.advance(660);
	expect(stream.destroyed).toBe(true);
	await turn();
	expect(waiting.error).toMatchObject({
		name: 'TimeoutError', code: 'OPERATION_TIMEOUT', ms: 100,
		cause: { message: "Socket timeout. Expecting data, but didn't receive any in 100ms." }
	});
});

it('follows a socketTimeout that changes or goes away', async () => {
	const clock = virtualTime();
	const { url, state } = await peer();
	const redis = await connected(url, { commandTimeout: undefined, socketTimeout: 100 });
	redis.options.socketTimeout = undefined;
	await redis.ping();
	state.silent = true;
	outcome(redis.ping());
	clock.advance(1000);
	await turn();
	expect(redis.stream.destroyed).toBe(false);
	redis.options.socketTimeout = 20;
	outcome(redis.ping());
	clock.advance(1019);
	expect(redis.stream.destroyed).toBe(false);
	clock.advance(1020);
	expect(redis.stream.destroyed).toBe(true);
});

it('gives the next connection its own silence', async () => {
	const clock = virtualTime();
	const { url, state } = await peer();
	const redis = await connected(url, { commandTimeout: undefined, socketTimeout: 100, retryStrategy: () => 1, enableOfflineQueue: true });
	state.silent = true;
	outcome(redis.ping());
	state.silent = false;
	const { stream } = redis;
	stream.destroy();
	await vi.waitFor(() => { expect(redis.status).toBe('ready'); expect(redis.stream).not.toBe(stream); });
	clock.advance(50);
	state.silent = true;
	outcome(redis.ping());
	clock.advance(100);
	clock.advance(149);
	await turn();
	expect(redis.stream.destroyed).toBe(false);
	clock.advance(150);
	expect(redis.stream.destroyed).toBe(true);
});

it('keeps the properties of a connection fast to read', async () => {
	const { url } = await peer();
	setFlagsFromString('--allow-natives-syntax');
	const isFast = new Function('value', 'return %HasFastProperties(value)');
	setFlagsFromString('--no-allow-natives-syntax');
	const client = createRedisClient({ url, autoShutdown: false });
	const copy = client.duplicate();
	cleanup.push(() => { client.redis.disconnect(); copy.disconnect(); });
	await Promise.all([client.redis.ping(), copy.ping()]);
	expect([isFast(client.redis), isFast(copy)]).toEqual([true, true]);
});
