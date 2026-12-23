// How a connection that missed a deadline ends, seen from the server: with a
// TCP reset (ECONNRESET), which drops what was not delivered yet, or in the
// orderly way ('end'), which still delivers it. The real ioredis runs against
// a server that answers like Redis and never answers `SET silent`.
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { connect, createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createServer as createTlsServer } from 'node:tls';
import Redis from 'ioredis';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { createRedisClient, createRedisClusterClient } from '../../src/redis/index.js';
import { keySlot } from '../../src/shared/cluster.js';
import { createReplicatedWriter } from '../../src/shared/replicated-writer.js';

const CRLF = '\r\n';
const bulk = (text) => '$' + text.length + CRLF + text + CRLF;
const array = (items) => '*' + items.length + CRLF + items.join('');

// A shared key instead of a certificate.
const PSK = Buffer.from('0123456789abcdef');
const PSK_TLS = { ciphers: 'PSK-AES128-GCM-SHA256', maxVersion: 'TLSv1.2' };
const CLIENT_TLS = { ...PSK_TLS, pskCallback: () => ({ psk: PSK, identity: 'test' }), checkServerIdentity: () => undefined };
const SERVER_TLS = { ...PSK_TLS, pskCallback: () => PSK };

const cleanup = [];
afterEach(async () => {
	vi.restoreAllMocks();
	while (cleanup.length) await cleanup.pop()();
});

function parseCommand(text) {
	let at = text.indexOf(CRLF);
	if (at < 0) return null;
	const count = Number(text.slice(1, at));
	let pos = at + 2;
	const args = [];
	for (let i = 0; i < count; i++) {
		at = text.indexOf(CRLF, pos);
		if (at < 0) return null;
		const length = Number(text.slice(pos + 1, at));
		if (text.length < at + 2 + length + 2) return null;
		args.push(text.slice(at + 2, at + 2 + length));
		pos = at + 2 + length + 2;
	}
	return { args, length: pos };
}

/**
 * `commands` holds what arrived, `ends` how each closed connection ended and
 * `givenUp` how those did that were owed a reply.
 * `open()` counts the connections, which over TLS have two sockets each.
 * `answer` returns a reply, null for none, or undefined for the default one.
 */
async function fakeRedis({ secure = false, listen = { port: 0, host: '127.0.0.1' }, answer = () => undefined } = {}) {
	const sockets = new Set();
	const commands = [];
	const ends = [];
	const givenUp = [];
	function serve(socket) {
		sockets.add(socket);
		let end;
		let owed = false;
		socket.on('error', (error) => { end ??= error.code; });
		socket.on('end', () => { end ??= 'end'; });
		socket.on('close', () => { sockets.delete(socket); ends.push(end); if (owed) givenUp.push(end); });
		let buffered = '';
		socket.on('data', (chunk) => {
			buffered += chunk.toString('latin1');
			for (let parsed; (parsed = parseCommand(buffered));) {
				buffered = buffered.slice(parsed.length);
				const [name, ...args] = parsed.args;
				const command = [name.toLowerCase(), ...args].join(' ');
				commands.push(command);
				let reply = answer(command, socket);
				if (reply === undefined) {
					if (command === 'info') reply = bulk('redis_version:7.4.0' + CRLF + 'role:master' + CRLF);
					else reply = command.startsWith('set silent') ? null : '+OK' + CRLF;
				}
				if (reply === null) owed = true;
				else socket.write(reply);
				if (command === 'quit' && reply !== null) socket.end();
			}
		});
	}
	const server = secure ? createTlsServer(SERVER_TLS, serve) : createServer(serve);
	if (secure) server.on('connection', (socket) => { sockets.add(socket); socket.on('close', () => sockets.delete(socket)); });
	await new Promise((resolve) => server.listen(listen, resolve));
	cleanup.push(async () => {
		const closed = new Promise((resolve) => server.close(resolve));
		for (const socket of sockets) socket.destroy();
		await closed;
	});
	return { port: server.address().port, commands, ends, givenUp, open: () => sockets.size / (secure ? 2 : 1) };
}

/** A port that accepts connections and never says anything. */
async function mute(onConnection = () => {}) {
	const sockets = new Set();
	const server = createServer((socket) => { sockets.add(socket); socket.on('error', () => {}); onConnection(); });
	await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
	cleanup.push(async () => {
		const closed = new Promise((resolve) => server.close(resolve));
		for (const socket of sockets) socket.destroy();
		await closed;
	});
	return server.address().port;
}

function open(url, options) {
	const client = createRedisClient({ url, autoShutdown: false, options: { retryStrategy: () => 1, ...options } });
	const errors = [];
	client.redis.on('error', (error) => errors.push(error));
	cleanup.push(() => client.quit());
	return { client, redis: client.redis, errors };
}

const transports = [
	{ name: 'TCP', secure: false },
	{ name: 'TLS', secure: true }
];
const connectTo = (port, secure, options) => open((secure ? 'rediss' : 'redis') + '://127.0.0.1:' + port, secure ? { tls: CLIENT_TLS, ...options } : options);

describe.each(transports)('a connection over $name that was given up', ({ secure }) => {
	it('is reset when a command misses its deadline, and the client reconnects', async () => {
		const server = await fakeRedis({ secure });
		const { redis, errors } = connectTo(server.port, secure, { commandTimeout: 100 });
		await redis.set('a', '1');
		await expect(redis.set('silent', '1')).rejects.toMatchObject({ name: 'TimeoutError', code: 'OPERATION_TIMEOUT', ms: 100 });
		await vi.waitFor(() => expect(server.ends).toEqual(['ECONNRESET']));
		await vi.waitFor(() => expect(redis.status).toBe('ready'));
		expect(await redis.set('a', '2')).toBe('OK');
		expect(errors).toEqual([]);
	});

	it('is reset when only the socket deadline fires, with its error for the caller and the listener', async () => {
		const server = await fakeRedis({ secure });
		const { redis, errors } = connectTo(server.port, secure, { commandTimeout: 5000, socketTimeout: 100 });
		await redis.set('a', '1');
		await expect(redis.set('silent', '1')).rejects.toMatchObject({ name: 'TimeoutError', code: 'OPERATION_TIMEOUT', message: expect.stringContaining('socket timed out'), ms: 100 });
		await vi.waitFor(() => expect(server.ends).toEqual(['ECONNRESET']));
		await vi.waitFor(() => expect(redis.status).toBe('ready'));
		expect(await redis.set('a', '2')).toBe('OK');
		expect(errors.map((error) => error.message)).toEqual([expect.stringContaining('Socket timeout.')]);
	});

	it('is reset on a duplicate as well', async () => {
		const server = await fakeRedis({ secure });
		const { client } = connectTo(server.port, secure, { commandTimeout: 100 });
		await client.redis.ping();
		await expect(client.duplicate().set('silent', '1')).rejects.toMatchObject({ code: 'OPERATION_TIMEOUT' });
		await vi.waitFor(() => expect(server.ends).toEqual(['ECONNRESET']));
	});

	it('closes in the orderly way on quit() and disconnect(), behind everything written', async () => {
		const server = await fakeRedis({ secure });
		for (const how of ['quit', 'disconnect', 'client quit']) {
			const { client, redis } = connectTo(server.port, secure);
			await redis.ping();
			const written = redis.set('last', how).catch(() => {});
			if (how === 'client quit') await client.quit();
			else await redis[how]();
			await written;
			await vi.waitFor(() => expect(server.commands).toContain('set last ' + how));
		}
		await vi.waitFor(() => expect(server.ends).toEqual(['end', 'end', 'end']));
	});

	it('is reset when QUIT itself gets no answer in time', async () => {
		const server = await fakeRedis({ secure, answer: (command) => (command === 'quit' ? null : undefined) });
		const { client, redis } = connectTo(server.port, secure, { commandTimeout: 100 });
		await redis.ping();
		const given = redis.set('silent', '1').catch((error) => error);
		await client.quit();
		expect(await given).toMatchObject({ code: 'OPERATION_TIMEOUT' });
		await vi.waitFor(() => expect(redis.status).toBe('end'));
		await vi.waitFor(() => expect(server.ends).toEqual(['ECONNRESET']));
	});

	it('keeps the orderly close once end() was called, and reconnects', async () => {
		const server = await fakeRedis({ secure });
		const { redis } = connectTo(server.port, secure, { commandTimeout: 100 });
		await redis.ping();
		const given = redis.set('silent', '1').catch((error) => error);
		await vi.waitFor(() => expect(server.commands).toContain('set silent 1'));
		redis.stream.end();
		expect((await given).name).toMatch(/^(Timeout|Connection)Error$/);
		await vi.waitFor(() => expect(server.ends).toEqual(['end']));
		await vi.waitFor(() => expect(redis.status).toBe('ready'));
		expect(await redis.set('a', '2')).toBe('OK');
	});
});

it.each(['command', 'socket'])('keeps the ordinary close of a Unix socket after a %s deadline, and reconnects', async (deadline) => {
	const path = process.platform === 'win32' ? '\\\\.\\pipe\\' + randomUUID() : join(tmpdir(), randomUUID().slice(0, 8) + '.sock');
	const server = await fakeRedis({ listen: { path } });
	const { redis } = open('redis://localhost', { path, [deadline + 'Timeout']: 100 });
	await redis.set('a', '1');
	await expect(redis.set('silent', '1')).rejects.toMatchObject({ name: 'TimeoutError', message: expect.stringContaining(deadline + ' timed out') });
	await vi.waitFor(() => expect(server.ends).toHaveLength(1));
	await vi.waitFor(() => expect(redis.status).toBe('ready'));
	expect(await redis.set('a', '2')).toBe('OK');
});

describe('opening TLS', () => {
	it('connects when the first address of the name refuses', async () => {
		const server = await fakeRedis({ secure: true });
		const lookup = (_host, _options, done) => done(null, [{ address: '::1', family: 6 }, { address: '127.0.0.1', family: 4 }]);
		const { redis } = open('rediss://redis.test:' + server.port, { family: 0, tls: { ...CLIENT_TLS, lookup } });
		expect(await redis.set('a', '1')).toBe('OK');
	});

	it('bounds the TCP connect and the TLS handshake with connectTimeout', async () => {
		const port = await mute();
		for (const tls of [{ ...CLIENT_TLS, lookup() {} }, CLIENT_TLS]) {
			const { redis, errors } = open('rediss://localhost:' + port, { tls, lazyConnect: true, connectTimeout: 100, retryStrategy: () => null });
			await expect(redis.connect()).rejects.toMatchObject({ code: 'CONNECTION_FAILED' });
			expect(errors).toMatchObject([{ code: 'ETIMEDOUT', message: 'connect ETIMEDOUT' }]);
			expect(redis.status).toBe('end');
		}
	});

	it('tries again after a refused connection and after a failed handshake', async () => {
		let handshakes = 0;
		const broken = createServer((socket) => { handshakes++; socket.destroy(); });
		await new Promise((resolve) => broken.listen(0, '127.0.0.1', resolve));
		const { port } = broken.address();
		const { redis, errors } = open('rediss://127.0.0.1:' + port, { tls: CLIENT_TLS, maxRetriesPerRequest: null });
		const reply = redis.set('a', '1');
		await vi.waitFor(() => expect(handshakes).toBeGreaterThan(1));
		await new Promise((resolve) => broken.close(resolve));
		await vi.waitFor(() => expect(errors.map((error) => error.code)).toEqual(expect.arrayContaining(['ECONNRESET', 'ECONNREFUSED'])));
		await fakeRedis({ secure: true, listen: { port, host: '127.0.0.1' } });
		expect(await reply).toBe('OK');
	});

	it('ends at once when it is closed during the handshake', async () => {
		const connected = Promise.withResolvers();
		const port = await mute(connected.resolve);
		const { redis } = open('rediss://127.0.0.1:' + port, { tls: CLIENT_TLS, disconnectTimeout: 60000 });
		const waiting = redis.set('a', '1').catch((error) => error);
		await connected.promise;
		const ended = new Promise((resolve) => redis.once('end', resolve));
		redis.disconnect();
		await ended;
		expect((await waiting).code).toBe('CONNECTION_FAILED');
	});

	it.each(['disconnect', 'quit', 'duplicate', 'disconnect on reconnect', 'quit on reconnect'])('opens nothing when it is closed in the same turn: %s', async (how) => {
		const server = await fakeRedis({ secure: true });
		const { client, redis } = open('rediss://127.0.0.1:' + server.port, { tls: CLIENT_TLS });
		let conn = redis;
		if (how === 'disconnect') redis.disconnect();
		else if (how === 'quit') await client.quit();
		else {
			await redis.ping();
			if (how === 'duplicate') {
				conn = client.duplicate();
				conn.disconnect();
			} else {
				const closed = new Promise((resolve) => redis.once('connecting', () => resolve(how.startsWith('quit') ? client.quit() : redis.disconnect())));
				redis.stream.destroy();
				await closed;
			}
		}
		await vi.waitFor(() => expect(conn.status).toBe('end'));
		// A connection that opened all the same would be ready by now.
		const probe = open('rediss://127.0.0.1:' + server.port, { tls: CLIENT_TLS });
		await probe.redis.ping();
		expect(conn.status).toBe('end');
		await vi.waitFor(() => expect(server.open()).toBe(how === 'duplicate' ? 2 : 1));
	});

	it('refuses unusable TLS material at once, as before', async () => {
		const { redis } = open('rediss://127.0.0.1:1', { lazyConnect: true, tls: { ca: 'x', cert: 'not a certificate' } });
		await expect(redis.connect()).rejects.toThrow(/PEM|no start line/i);
		expect(redis.status).toBe('end');
	});

	it('leaves the Connector of the application alone', async () => {
		class Own extends Redis.AbstractConnector {
			async connect() { throw new Error('own connector'); }
		}
		const { client, redis } = open('rediss://127.0.0.1:1', { lazyConnect: true, Connector: Own });
		await expect(redis.connect()).rejects.toThrow('own connector');
		expect(client.duplicate({ lazyConnect: true }).options.Connector).toBe(Own);
	});

	it('opens a duplicate the way its own options say', async () => {
		const plain = await fakeRedis();
		const secured = await fakeRedis({ secure: true });
		const { client } = open('rediss://127.0.0.1:' + secured.port, { tls: CLIENT_TLS });
		// Straight from ioredis, which hands every option on.
		const raw = client.redis.duplicate({ port: plain.port, tls: undefined });
		cleanup.push(() => raw.disconnect());
		expect(await raw.set('a', '1')).toBe('OK');
		const other = open('redis://127.0.0.1:' + plain.port).client.duplicate({ port: secured.port, tls: CLIENT_TLS, commandTimeout: 100 });
		await expect(other.set('silent', '1')).rejects.toMatchObject({ code: 'OPERATION_TIMEOUT' });
		await vi.waitFor(() => expect(secured.ends).toEqual(['ECONNRESET']));
	});

	it.each(['client', 'ioredis'])('sends a duplicate through the socket the application passes: %s', async (from) => {
		const direct = await fakeRedis({ secure: true });
		const tunnelled = await fakeRedis({ secure: true });
		const { client } = open('rediss://127.0.0.1:' + direct.port, { tls: CLIENT_TLS });
		await client.redis.ping();
		const socket = connect(tunnelled.port, '127.0.0.1');
		const dup = (from === 'client' ? client : client.redis).duplicate({ tls: { ...CLIENT_TLS, socket }, retryStrategy: null });
		cleanup.push(() => dup.disconnect());
		await once(dup, 'ready');
		expect(await dup.set('a', '1')).toBe('OK');
		expect(tunnelled.commands).toContain('set a 1');
		expect(direct.commands).not.toContain('set a 1');
		await dup.quit();
		await vi.waitFor(() => expect(tunnelled.ends).toEqual(['end']));
	});
});

describe.each(transports)('Sentinel with the master over $name', ({ secure }) => {
	async function setup(failover) {
		const master = await fakeRedis({ secure });
		const sentinel = await fakeRedis({ answer: (command, socket) => {
			if (command.startsWith('sentinel get-master')) return array([bulk('master.test'), bulk(String(master.port))]);
			if (command.startsWith('subscribe')) {
				// Announced once: the client subscribes again on its next connection.
				failover?.then(() => socket.write(array([bulk('message'), bulk('+switch-master'), bulk('main 127.0.0.1 1 127.0.0.1 2')])));
				failover = undefined;
				return array([bulk('subscribe'), bulk('+switch-master'), ':1' + CRLF]);
			}
		} });
		const { redis, errors } = open(undefined, {
			sentinels: [{ host: '127.0.0.1', port: sentinel.port }],
			name: 'main',
			natMap: (address) => (address.startsWith('master.test:') ? { host: '127.0.0.1', port: master.port } : null),
			failoverDetector: true,
			commandTimeout: 500,
			...(secure && { tls: CLIENT_TLS, enableTLSForSentinelMode: true })
		});
		expect(await redis.set('a', '1')).toBe('OK');
		await vi.waitFor(() => expect(sentinel.commands).toContain('subscribe +switch-master'));
		return { master, sentinel, redis, errors };
	}

	it('finds the master, resets after a deadline and asks again', async () => {
		const { master, sentinel, redis, errors } = await setup();
		await expect(redis.set('silent', '1')).rejects.toMatchObject({ code: 'OPERATION_TIMEOUT' });
		await vi.waitFor(() => expect(master.ends).toEqual(['ECONNRESET']));
		await vi.waitFor(() => expect(redis.status).toBe('ready'));
		expect(await redis.set('a', '2')).toBe('OK');
		expect(sentinel.commands.filter((command) => command.startsWith('sentinel get-master')).length).toBeGreaterThan(1);
		expect(errors).toEqual([]);
	});

	it('moves on when the Sentinel announces a failover', async () => {
		const failover = Promise.withResolvers();
		const { master, redis } = await setup(failover.promise);
		const again = new Promise((resolve) => redis.once('ready', resolve));
		failover.resolve();
		await again;
		await vi.waitFor(() => expect(master.ends).toEqual(['end']));
	});
});

describe.each(transports)('the connection of the replicated writer over $name', ({ secure }) => {
	const run = (writer) => writer.run(undefined, 'return 1', ['silent'], ['1'], () => true).then((outcome) => outcome.waitError, (error) => error);
	const silent = (command) => (/^(eval|evalsha|wait)/.test(command) ? null : undefined);
	const tls = secure ? { tls: CLIENT_TLS } : {};

	it('is reset on a standalone server', async () => {
		const server = await fakeRedis({ secure, answer: silent });
		const { client } = connectTo(server.port, secure);
		// The deadline of the writer is the WAIT timeout and five seconds.
		const writer = createReplicatedWriter(client, { minReplicas: 1, timeoutMs: -4900 });
		cleanup.push(() => writer.destroy());
		expect(await run(writer)).toMatchObject({ code: 'OPERATION_TIMEOUT' });
		await vi.waitFor(() => expect(server.ends).toEqual(['ECONNRESET']));
	});

	describe('with two masters', () => {
		const HALF = 8192;
		const keyIn = (low) => { for (let i = 0; ; i++) if ((keySlot('k' + i) < HALF) === low) return 'k' + i; };
		const write = (writer, key) => writer.run(undefined, 'return 1', [key], ['1'], () => true).then((outcome) => outcome.waitError ?? 'OK', (error) => error);

		async function setup(answerA, answerB, enableReadyCheck = false) {
			const servers = [];
			const slots = (command) => (/^cluster slots$/i.test(command) ? array(servers.map((server, i) =>
				array([':' + i * HALF + CRLF, ':' + (i * HALF + HALF - 1) + CRLF, array([bulk('127.0.0.1'), ':' + server.port + CRLF, bulk('id' + i)])]))) : undefined);
			for (const answer of [answerA, answerB]) servers.push(await fakeRedis({ secure, answer(command, socket) {
				const reply = answer(command, socket);
				return reply === undefined ? slots(command) : reply;
			} }));
			const client = createRedisClusterClient(new Redis.Cluster(servers.map(({ port }) => ({ host: '127.0.0.1', port })), {
				enableReadyCheck, redisOptions: tls
			}), { autoShutdown: false });
			cleanup.push(() => client.quit());
			const writer = createReplicatedWriter(client, { minReplicas: 1, timeoutMs: -4500 });
			cleanup.push(() => writer.destroy());
			return { a: servers[0], b: servers[1], client, writer };
		}

		it('leaves the healthy one alone', async () => {
			let answer;
			const { a, b, writer } = await setup(silent, (command, socket) => {
				if (command.startsWith('eval')) return '+OK' + CRLF;
				if (command.startsWith('wait')) { answer = () => socket.write(':1' + CRLF); return null; }
			});
			const hung = write(writer, keyIn(true));
			await vi.waitFor(() => expect(a.commands.some((command) => command.startsWith('eval'))).toBe(true));
			await new Promise((resolve) => setTimeout(resolve, 250));
			const healthy = write(writer, keyIn(false));
			expect(await hung).toBeInstanceOf(Error);
			await vi.waitFor(() => expect(a.givenUp).toEqual(['ECONNRESET']));
			answer();
			expect(await healthy).toBe('OK');
			const opened = b.commands.filter((command) => command === 'info').length;
			answer = null;
			const next = write(writer, keyIn(false));
			await vi.waitFor(() => expect(answer).toBeTypeOf('function'));
			answer();
			expect(await next).toBe('OK');
			// The reader of the slot map does not send INFO.
			expect(b.commands.filter((command) => command === 'info')).toHaveLength(opened);
			expect(b.givenUp).toEqual([]);
		});

		it('writes on to the healthy one at once when the other stops answering', async () => {
			let hangs = false;
			const { a, writer } = await setup((command) => (hangs ? null : command.startsWith('wait') ? ':1' + CRLF : undefined),
				(command) => (command.startsWith('wait') ? ':1' + CRLF : undefined), true);
			expect(await write(writer, keyIn(true))).toBe('OK');
			hangs = true;
			// Whatever ioredis picks at random is the server that hangs.
			vi.spyOn(Math, 'random').mockReturnValue(0);
			expect(await write(writer, keyIn(true))).toBeInstanceOf(Error);
			const late = new Promise((resolve) => setTimeout(resolve, 400, 'late'));
			expect(await Promise.race([write(writer, keyIn(false)), late])).toBe('OK');
			hangs = false;
			await vi.waitFor(async () => expect(await write(writer, keyIn(true))).toBe('OK'), { timeout: 5000 });
			expect(a.givenUp).toContain('ECONNRESET');
		});

		it('opens its connection for the healthy one while the other already hangs', async () => {
			let hangs = false;
			const wait = (command) => (command.startsWith('wait') ? ':1' + CRLF : undefined);
			const { client, writer } = await setup((command) => (hangs ? null : wait(command)), wait, true);
			await client.redis.set(keyIn(false), '1');
			hangs = true;
			vi.spyOn(Math, 'random').mockReturnValue(0);
			// ioredis gives a node one second to tell the slot map.
			const late = new Promise((resolve) => setTimeout(resolve, 1500, 'late'));
			expect(await Promise.race([write(writer, keyIn(false)), late])).toBe('OK');
		});

		it('starts over from the startup nodes when no other one answers', async () => {
			let hangs = false;
			const wait = (command) => (hangs ? null : command.startsWith('wait') ? ':1' + CRLF : undefined);
			const { a, b, client, writer } = await setup(wait, wait);
			expect(await write(writer, keyIn(true))).toBe('OK');
			expect(await write(writer, keyIn(false))).toBe('OK');
			const duplicate = vi.spyOn(client.redis, 'duplicate');
			hangs = true;
			expect(await write(writer, keyIn(true))).toBeInstanceOf(Error);
			await new Promise((resolve) => setTimeout(resolve, 2500));
			hangs = false;
			expect(await write(writer, keyIn(true))).toBe('OK');
			expect(await write(writer, keyIn(false))).toBe('OK');
			expect(duplicate).toHaveBeenCalledTimes(1);
			expect([...a.givenUp, ...b.givenUp]).toContain('ECONNRESET');
		});

		it('resets each one whose own write misses its deadline', async () => {
			const { a, b, writer } = await setup(silent, silent);
			const first = write(writer, keyIn(true));
			await vi.waitFor(() => expect(a.commands.some((command) => command.startsWith('eval'))).toBe(true));
			await new Promise((resolve) => setTimeout(resolve, 200));
			const second = write(writer, keyIn(false));
			expect(await first).toBeInstanceOf(Error);
			await vi.waitFor(() => expect(a.givenUp).toEqual(['ECONNRESET']));
			expect(b.givenUp).toEqual([]);
			expect(await second).toBeInstanceOf(Error);
			await vi.waitFor(() => expect(b.givenUp).toEqual(['ECONNRESET']));
		});

		it('never sends a write that was given up before its connection was ready', async () => {
			const waiting = new Set();
			const quick = new WeakSet();
			const handshake = (command, socket) => {
				// The connection that reads the slot map is a different one.
				if (command.startsWith('client') && command.includes('refresher')) quick.add(socket);
				if (command === 'info' && !quick.has(socket)) { waiting.add(socket); return null; }
			};
			const { a, writer } = await setup(handshake, () => undefined);
			expect(await write(writer, keyIn(true))).toBeInstanceOf(Error);
			for (const socket of waiting) if (!socket.destroyed) socket.write(bulk('redis_version:7.4.0' + CRLF + 'role:master' + CRLF));
			await vi.waitFor(() => expect(a.givenUp.length).toBe(waiting.size));
			expect(a.commands.filter((command) => command.startsWith('eval'))).toEqual([]);
		});
	});

	it.each(['command deadline', 'socket deadline', 'ASK target'])('is reset on a Cluster: %s', async (which) => {
		const target = await fakeRedis({ secure, answer: silent });
		const server = await fakeRedis({ secure, answer(command) {
			if (command === 'cluster SLOTS' || command === 'cluster slots') {
				return array([array([':0' + CRLF, ':16383' + CRLF, array([bulk('127.0.0.1'), ':' + server.port + CRLF, bulk('a')])])]);
			}
			if (which === 'ASK target' && command.startsWith('eval')) return '-ASK 1 127.0.0.1:' + target.port + CRLF;
			if (command.startsWith('wait') && which === 'ASK target') return ':0' + CRLF;
			return silent(command);
		} });
		const client = createRedisClusterClient(new Redis.Cluster([{ host: '127.0.0.1', port: server.port }], {
			redisOptions: { ...tls, ...(which === 'socket deadline' && { socketTimeout: 200 }) }
		}), { autoShutdown: false });
		cleanup.push(() => client.quit());
		await client.redis.set('a', '1');
		const writer = createReplicatedWriter(client, { minReplicas: 1, timeoutMs: which === 'socket deadline' ? -4800 : -4900 });
		cleanup.push(() => writer.destroy());
		expect(await run(writer)).toBeInstanceOf(Error);
		const given = which === 'ASK target' ? target : server;
		await vi.waitFor(() => expect(given.givenUp).toEqual(['ECONNRESET']));
	});
});
