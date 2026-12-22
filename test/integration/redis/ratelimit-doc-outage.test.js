// The rate limiter examples printed in the docs, on a real server while Redis is away.
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { describe, expect, it, onTestFinished } from 'vitest';
import { WebSocket } from 'ws';
import { createRedisClient } from '../../../src/redis/index.js';
import * as ratelimit from '../../../src/redis/ratelimit.js';
import { loadDocExample } from '../../helpers/doc-example.js';
import { isClusterBackend } from '../helpers/backend.js';
import { nativeTestServer } from '../helpers/capabilities.js';
import { outageProxy } from '../helpers/outage-proxy.js';

const page = 'docs/extensions/ratelimit.md';
const { hostname, port } = new URL(process.env.INTEGRATION_REDIS_URL ?? 'redis://localhost:6379');

/** A client whose connection to Redis the test can cut. */
async function backend() {
	const proxy = await outageProxy({ host: hostname, port: Number(port) || 6379 });
	const redis = createRedisClient({
		url: 'redis://127.0.0.1:' + proxy.port, keyPrefix: 'inttest-ratelimit-docs:' + randomUUID() + ':', autoShutdown: false
	});
	redis.redis.on('error', () => {});
	onTestFinished(async () => { redis.redis.disconnect(); await proxy.down(); });
	await redis.redis.ping();
	return { redis, async cut() { proxy.cut(); await expect.poll(() => redis.redis.status).not.toBe('ready'); } };
}

/** Serve the printed `message` hook with `limiter` and answer every message it let finish. */
async function connect(limiter) {
	const hooks = await loadDocExample(page, '// ... handle message', { modules: { '#lib/server/ratelimit.js': { limiter } } });
	const client = { handled: 0, closed: undefined, address: undefined };
	const server = await createTestServer({ handler: {
		async message(ws, context) {
			client.address = ws.getUserData().remoteAddress;
			await hooks.message(ws, context);
			ws.send('handled');
		}
	} });
	onTestFinished(() => server.close());
	const socket = new WebSocket(server.wsUrl);
	client.socket = socket;
	socket.on('message', raw => { if (raw.toString() === 'handled') client.handled++; });
	socket.on('close', code => { client.closed = code; });
	onTestFinished(() => socket.terminate());
	await once(socket, 'open');
	return client;
}

describe.skipIf(isClusterBackend())('documented rate limiters while Redis is away', () => {
	it.runIf(nativeTestServer)('keep the sender connected', async () => {
		const { redis, cut } = await backend();
		const { limiter } = await loadDocExample(page, 'export const limiter = createRateLimit', { modules: {
			'./redis.js': { redis }, 'svelte-adapter-uws-extensions/redis/ratelimit': ratelimit
		} });
		const client = await connect(limiter);
		client.socket.send('{}');
		await expect.poll(() => client.handled).toBe(1);

		await cut();
		for (let i = 0; i < 12; i++) client.socket.send('{}');
		await expect.poll(() => client.handled).toBe(13);
		expect(client.closed).toBeUndefined();
		// The process counts on its own: its ten points are spent.
		expect((await limiter.consumeKey(client.address)).allowed).toBe(false);
	});

	it.runIf(nativeTestServer)('close the sender with 1011 when nothing catches the rejection', async () => {
		const { redis, cut } = await backend();
		const client = await connect(ratelimit.createRateLimit(redis, { points: 10, interval: 1000 }));
		await cut();
		client.socket.send('{}');
		await expect.poll(() => client.closed).toBe(1011);
		expect(client.handled).toBe(0);
	});

	it('answer from the composite example', async () => {
		const { redis, cut } = await backend();
		await cut();
		const ws = { getUserData: () => ({ userId: 'ann', remoteAddress: '203.0.113.7' }) };
		await loadDocExample(page, 'createCompositeRateLimit(redis', { globals: { redis, ws }, modules: {
			'svelte-adapter-uws-extensions/redis/ratelimit': ratelimit
		} });
	});
});
