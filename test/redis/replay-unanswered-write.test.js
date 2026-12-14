// What a replay buffer concludes from a failed write has to follow from what
// the driver did with the command, not from the error it ends with: ioredis
// resends, redirects and retries on its own, and gives commands it never sent
// the error of commands it did. The driver here is the real one, against a
// server that answers scripts as each case needs.

import { createServer } from 'node:net';
import Redis from 'ioredis';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { createRedisClient } from '../../src/redis/index.js';
import { createReplay } from '../../src/redis/replay.js';

const STORED = '*2\r\n:1\r\n$1\r\n7\r\n';
const closers = [];
afterEach(async () => {
	for (const close of closers.splice(0).reverse()) await close();
	vi.restoreAllMocks();
});

/** Complete requests of `text`, and the incomplete rest. */
function requests(text) {
	const found = [];
	for (;;) {
		const start = text;
		const count = /^\*(\d+)\r\n/.exec(text);
		if (!count) return [found, start];
		text = text.slice(count[0].length);
		const args = [];
		while (args.length < Number(count[1])) {
			const size = /^\$(\d+)\r\n/.exec(text);
			const from = size ? size[0].length : 0;
			if (!size || text.length < from + Number(size[1]) + 2) return [found, start];
			args.push(text.slice(from, from + Number(size[1])));
			text = text.slice(from + Number(size[1]) + 2);
		}
		found.push(args);
	}
}

/**
 * `answers` are used up one per script call, the last one repeats: a reply, or
 * 'lose' to run the script and drop the connection instead of answering, or
 * 'vanish' to take the whole server away with it.
 */
async function scriptServer(...answers) {
	const sockets = new Set();
	const state = { ran: 0, calls: 0, refuseConnections: false };
	let port = 0;
	const server = createServer(socket => {
		socket.on('error', () => {});
		if (state.refuseConnections) { socket.destroy(); return; }
		sockets.add(socket);
		socket.on('close', () => sockets.delete(socket));
		let buffered = '';
		socket.on('data', chunk => {
			const [found, rest] = requests(buffered + chunk.toString('latin1'));
			buffered = rest;
			for (const [name, ...args] of found) {
				const command = name.toLowerCase();
				if (command === 'eval' || command === 'evalsha') {
					state.calls++;
					const answer = answers.length > 1 ? answers.shift() : answers[0];
					if (!answer.startsWith('-')) state.ran++;
					if (answer === 'lose') { socket.destroy(); return; }
					if (answer === 'vanish') { stop(); return; }
					socket.write(answer);
				} else if (command === 'cluster' && args[0].toLowerCase() === 'slots') {
					socket.write(`*1\r\n*3\r\n:0\r\n:16383\r\n*3\r\n$9\r\n127.0.0.1\r\n:${port}\r\n$2\r\nid\r\n`);
				} else if (command === 'cluster' || command === 'info') {
					socket.write('$16\r\ncluster_state:ok\r\n');
				} else if (command === 'wait') {
					socket.write(':1\r\n');
				} else socket.write(command === 'ping' ? '+PONG\r\n' : '+OK\r\n');
			}
		});
	});
	const listen = target => new Promise(resolve => server.listen(target, '127.0.0.1', resolve));
	await listen(0);
	port = server.address().port;
	const stop = async () => {
		if (!server.listening) return;
		const closed = new Promise(resolve => server.close(resolve));
		for (const socket of sockets) socket.destroy();
		await closed;
	};
	closers.push(stop);
	return Object.assign(state, { port, stop, start: () => listen(port) });
}

function application(redis) {
	redis.on('error', () => {});
	const opened = [redis];
	closers.push(() => { for (const connection of opened) connection.disconnect(); });
	return {
		redis,
		keyPrefix: '',
		key: key => key,
		duplicate(options) {
			const copy = redis.duplicate(options);
			copy.on('error', () => {});
			opened.push(copy);
			return copy;
		}
	};
}

const standalone = (port, options) => application(new Redis({ host: '127.0.0.1', port, connectTimeout: 200, retryStrategy: () => 20, ...options }));
const cluster = (port, options) => application(new Redis.Cluster([{ host: '127.0.0.1', port }], {
	retryDelayOnFailover: 10,
	retryDelayOnClusterDown: 10,
	maxRedirections: 4,
	slotsRefreshTimeout: 300,
	clusterRetryStrategy: attempts => attempts > 3 ? null : 10,
	...options,
	redisOptions: { connectTimeout: 200, ...options?.redisOptions }
}));
const wrapped = (port, options) => {
	const client = createRedisClient({ url: 'redis://127.0.0.1:' + port, autoShutdown: false, options: { connectTimeout: 200, ...options } });
	closers.push(() => client.quit().catch(() => {}));
	return client;
};

function buffer(client, options) {
	vi.spyOn(console, 'warn').mockImplementation(() => {});
	vi.spyOn(console, 'error').mockImplementation(() => {});
	const store = createReplay(client, { localFanoutOnStorageFailure: true, ...options });
	closers.push(() => store.destroy());
	const live = [];
	const platform = { publish: (...args) => { live.push(args); return true; } };
	return { live, publish: data => store.publish(platform, 'room', 'msg', data) };
}

const untilReady = redis => redis.status === 'ready' ? null : new Promise(resolve => redis.once('ready', resolve));
const DEGRADED = { outcome: 'degraded', persisted: false, broadcasted: true };
const UNKNOWN = { outcome: 'indeterminate', phase: 'storage', persisted: null, broadcasted: false };

describe.each(['sortedset', 'stream'])('%s', storage => {
	describe.each([
		['an application connection', standalone, { maxRetriesPerRequest: 1 }],
		['an application connection that refuses while offline', standalone, { enableOfflineQueue: false, maxRetriesPerRequest: 1 }],
		['an application connection with automatic pipelines', standalone, { maxRetriesPerRequest: 1, enableAutoPipelining: true }],
		['a client that resends unanswered commands', wrapped, { autoResendUnfulfilledCommands: true, retryStrategy: () => 20 }],
		['an application Cluster', cluster, {}],
		['an application Cluster that refuses while offline', cluster, { enableOfflineQueue: false }]
	])('%s', (name, connect, options) => {
		it('delivers every event published while the server is unreachable', async () => {
			const server = await scriptServer(STORED);
			const client = connect(server.port, options);
			await untilReady(client.redis);
			const { live, publish } = buffer(client, { storage });
			await expect(publish('stored')).resolves.toMatchObject({ outcome: 'committed' });
			await server.stop();
			await vi.waitFor(() => expect(client.redis.status).not.toBe('ready'), { timeout: 3000 });
			live.length = 0;
			for (let i = 0; i < 3; i++) await expect(publish(i)).resolves.toMatchObject(DEGRADED);
			expect(live).toEqual([0, 1, 2].map(i => ['room', 'msg', i, { seq: false }]));
			expect(server.ran).toBe(1);
		}, 15_000);

		it('does not deliver an event whose reply was lost', async () => {
			const server = await scriptServer(STORED, 'vanish');
			const client = connect(server.port, options);
			await untilReady(client.redis);
			const { live, publish } = buffer(client, { storage });
			await publish('stored');
			live.length = 0;
			await expect(publish('lost')).resolves.toMatchObject(UNKNOWN);
			expect(server.ran).toBe(2);
			expect(live).toEqual([]);
		}, 15_000);
	});

	it.each([
		['standalone', wrapped, {}],
		['Cluster', cluster, {}]
	])('judges a write of the replicated %s connection the same way', async (name, connect, options) => {
		const server = await scriptServer(STORED, 'lose');
		const client = connect(server.port, options);
		await untilReady(client.redis);
		const { live, publish } = buffer(client, { storage, durability: 'replicated', replicationTimeoutMs: 50 });
		await expect(publish('stored')).resolves.toMatchObject({ outcome: 'committed' });
		live.length = 0;
		await expect(publish('lost')).resolves.toMatchObject(UNKNOWN);
		expect(live).toEqual([]);
		await server.stop();
		await vi.waitFor(() => expect(client.redis.status).not.toBe('ready'), { timeout: 3000 });
		// The first write may still find the dead connection half open.
		await publish('closing');
		live.length = 0;
		await expect(publish('offline')).resolves.toMatchObject(DEGRADED);
		expect(live).toHaveLength(1);
	}, 15_000);

	it('delivers after a Cluster refused every attempt and the redirections ran out', async () => {
		const server = await scriptServer('-CLUSTERDOWN Hash slot not served\r\n');
		const { live, publish } = buffer(cluster(server.port), { storage });
		await expect(publish('refused')).resolves.toMatchObject({ ...DEGRADED, error: { message: expect.stringContaining('CLUSTERDOWN') } });
		expect(server.calls).toBeGreaterThan(1);
		expect(live).toHaveLength(1);
	});

	it('delivers after NOSCRIPT triggers a reload that the server refuses', async () => {
		const server = await scriptServer(STORED, '-NOSCRIPT No matching script\r\n', '-READONLY replica\r\n');
		const client = standalone(server.port, { maxRetriesPerRequest: 1 });
		await untilReady(client.redis);
		const { live, publish } = buffer(client, { storage });
		await publish('stored');
		live.length = 0;
		await expect(publish('refused')).resolves.toMatchObject({ ...DEGRADED, error: { message: expect.stringContaining('READONLY') } });
		expect(server.calls).toBe(3);
		expect(live).toHaveLength(1);
	});

	it.each([
		['Cluster', cluster, {}, '-CLUSTERDOWN Hash slot not served\r\n'],
		['resending client', wrapped, { autoResendUnfulfilledCommands: true, retryStrategy: () => 20 }, '-READONLY replica\r\n']
	])('does not take the refusal of a repeated attempt for an answer to the one before it (%s)', async (name, connect, options, refusal) => {
		const server = await scriptServer('lose', refusal);
		const client = connect(server.port, options);
		await untilReady(client.redis);
		const { live, publish } = buffer(client, { storage });
		await expect(publish('once')).resolves.toMatchObject(UNKNOWN);
		expect(server.ran).toBe(1);
		expect(server.calls).toBeGreaterThan(1);
		expect(live).toEqual([]);
	}, 15_000);

	it('counts a refusal that ioredis answers with a reconnect and another attempt', async () => {
		const server = await scriptServer(STORED, '-READONLY replica\r\n');
		const client = standalone(server.port, { maxRetriesPerRequest: 1, reconnectOnError: () => { server.refuseConnections = true; return 2; } });
		const { live, publish } = buffer(client, { storage });
		await publish('stored');
		live.length = 0;
		await expect(publish('refused')).resolves.toMatchObject(DEGRADED);
		expect(server.calls).toBe(2);
		expect(live).toHaveLength(1);
	}, 15_000);

	it('does not store an event later that it already delivered as not stored', async () => {
		const server = await scriptServer(STORED);
		const client = standalone(server.port, { commandTimeout: 100, maxRetriesPerRequest: null });
		const { live, publish } = buffer(client, { storage });
		await publish('stored');
		await server.stop();
		await vi.waitFor(() => expect(client.redis.status).not.toBe('ready'));
		live.length = 0;
		await expect(publish('timed out offline')).resolves.toMatchObject(DEGRADED);
		expect(client.redis.offlineQueue.length).toBe(1);
		await server.start();
		await untilReady(client.redis);
		await expect(publish('after')).resolves.toMatchObject({ outcome: 'committed' });
		expect(client.redis.offlineQueue.length).toBe(0);
		expect(server.ran).toBe(2);
		expect(live.map(args => args[2])).toEqual(['timed out offline', 'after']);
	}, 15_000);
});
