// ioredis attaches the command a failed reply answers to its error, with the
// arguments: keys, payloads, session tokens, and for a refused AUTH the
// password, which it then hands to every command queued behind that AUTH. A
// connection made by createRedisClient removes the arguments as the error is
// produced. These tests drive the real ioredis against a socket that answers
// like a Redis server, and read what the caller of a command, an 'error'
// listener and the console get.
import { createServer } from 'node:net';
import { inspect, types } from 'node:util';
import Redis from 'ioredis';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { createRedisClient } from '../../src/redis/index.js';
import { createRateLimit, createCompositeRateLimit } from '../../src/redis/ratelimit.js';
import { createDistributedLock } from '../../src/redis/lock.js';
import { createForgetStore } from '../../src/shared/forget-store.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { createAggregateGenerationStore } from '../../src/redis/aggregate-generations.js';
import { createPresence } from '../../src/redis/presence.js';
import { mockPlatform } from '../helpers/mock-platform.js';

const { ReplyError } = Redis;
const CRLF = '\r\n';
const PASSWORD = 'canary-pw-0451';
const TOKEN = 'canary-token-5f3a9c0d7e1b';
const RECORD = '{"role":"admin","note":"canary-record"}';

const bulk = (text) => '$' + Buffer.byteLength(text) + CRLF + text + CRLF;
const refuse = (text) => '-' + text + CRLF;
const integer = (n) => ':' + n + CRLF;
const array = (items) => '*' + items.length + CRLF + items.join('');
const OK = '+OK' + CRLF;

/** One RESP command off the front of `buffer`, or null while it is incomplete. */
function parseCommand(buffer) {
	if (buffer[0] !== 0x2a) return null;
	let at = buffer.indexOf(CRLF);
	if (at < 0) return null;
	const count = Number(buffer.subarray(1, at));
	let offset = at + 2;
	const args = [];
	for (let i = 0; i < count; i++) {
		at = buffer.indexOf(CRLF, offset);
		if (at < 0) return null;
		const length = Number(buffer.subarray(offset + 1, at));
		if (buffer.length < at + 2 + length + 2) return null;
		args.push(buffer.subarray(at + 2, at + 2 + length).toString());
		offset = at + 2 + length + 2;
	}
	return { args, length: offset };
}

const open = [];
afterEach(async () => {
	vi.restoreAllMocks();
	for (const close of open.splice(0).reverse()) await close();
});

/**
 * A socket that answers each command with what `answer(name, args, socket)`
 * returns: a RESP reply, or undefined for the default (the ready check's INFO
 * and +OK for everything else).
 */
async function fakeRedis(answer) {
	const sockets = new Set();
	const server = createServer((socket) => {
		sockets.add(socket);
		socket.on('close', () => sockets.delete(socket));
		socket.on('error', () => {});
		let buffer = Buffer.alloc(0);
		socket.on('data', (chunk) => {
			buffer = Buffer.concat([buffer, chunk]);
			for (let parsed; (parsed = parseCommand(buffer));) {
				buffer = buffer.subarray(parsed.length);
				const [name, ...args] = parsed.args;
				const reply = answer(name.toLowerCase(), args, socket);
				if (reply === null || socket.destroyed) continue;
				socket.write(reply ?? (name.toLowerCase() === 'info' ? bulk('redis_version:7.4.11' + CRLF + 'loading:0' + CRLF) : OK));
			}
		});
	});
	await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
	open.push(async () => {
		for (const socket of sockets) socket.destroy();
		await new Promise((resolve) => server.close(resolve));
	});
	return server.address().port;
}

function connect(port, { credentials = '', options } = {}) {
	const client = createRedisClient({
		url: 'redis://' + credentials + '127.0.0.1:' + port,
		keyPrefix: 'app:',
		autoShutdown: false,
		options: { retryStrategy: () => null, ...options }
	});
	open.push(async () => { client.redis.disconnect(); await client.quit(); });
	return client;
}

function ready(connection) {
	return connection.status === 'ready' ? Promise.resolve() : new Promise((resolve) => connection.once('ready', resolve));
}

/** Everything the console was given while the test ran, as one text. */
function captureConsole() {
	const printed = [];
	for (const method of ['error', 'warn', 'log', 'info']) {
		vi.spyOn(console, method).mockImplementation((...args) => { printed.push(...args.map((arg) => (typeof arg === 'string' ? arg : inspect(arg, { depth: 6 })))); });
	}
	return () => printed.join('\n');
}

function authRefusal(error) {
	return error.code === 'CONNECTION_FAILED' ? error.cause : error;
}

function expectClean(error) {
	expect(error).toBeInstanceOf(Error);
	expect(types.isNativeError(error)).toBe(true);
	expect(typeof error.stack).toBe('string');
	const text = inspect(error, { depth: 4 });
	for (const secret of [PASSWORD, TOKEN, 'canary-record']) expect(text).not.toContain(secret);
}

describe('command errors of a connection made by createRedisClient', () => {
	it('a refused command rejects with the reply, the command name and none of its arguments', async () => {
		const port = await fakeRedis((name) => (name === 'get' ? refuse('WRONGTYPE Operation against a key holding the wrong kind of value') : name === 'set' ? refuse('NOPERM this user has no permissions to run the \'set\' command') : undefined));
		const client = connect(port);
		const read = await client.redis.get('app:sess:' + TOKEN).catch((e) => e);
		expect(read).toBeInstanceOf(ReplyError);
		expect(read.name).toBe('ReplyError');
		expect(read.message).toBe('WRONGTYPE Operation against a key holding the wrong kind of value');
		expect(read.command).toEqual({ name: 'get' });
		expectClean(read);
		const written = await client.redis.set('app:sess:' + TOKEN, RECORD, 'PX', 86400000).catch((e) => e);
		expect(written.command).toEqual({ name: 'set' });
		expectClean(written);
	});

	it('a refused AUTH never puts the password on the commands it fails, the error event or the console', async () => {
		const printed = captureConsole();
		const port = await fakeRedis((name) => (name === 'auth' ? refuse('WRONGPASS invalid username-password pair or user is disabled.') : undefined));
		const client = connect(port, { credentials: 'app:' + PASSWORD + '@' });
		const events = [];
		client.redis.on('error', (error) => events.push(error));
		const failed = await Promise.all([
			client.redis.set('app:sess:' + TOKEN, RECORD).catch((e) => e),
			client.redis.get('app:lock:job').catch((e) => e),
			client.redis.publish('app:chat', 'hello').catch((e) => e)
		]);
		for (const error of failed) {
			const refusal = authRefusal(error);
			expect(refusal.message).toBe('WRONGPASS invalid username-password pair or user is disabled.');
			expect(refusal.command).toEqual({ name: 'auth' });
			expectClean(error);
		}
		await vi.waitFor(() => expect(events.length).toBeGreaterThan(0));
		for (const error of events) expectClean(error);
		expect(printed()).toContain('WRONGPASS');
		expect(printed()).not.toContain(PASSWORD);
	});

	it('a server that does not know AUTH cannot echo the password through the message or the stack', async () => {
		const port = await fakeRedis((name, args) => (name === 'auth' ? refuse(`ERR unknown command 'AUTH', with args beginning with: '${args.join("' '")}' `) : undefined));
		const client = connect(port, { credentials: 'app:' + PASSWORD + '@' });
		client.redis.on('error', () => {});
		const error = await client.redis.get('app:lock:job').catch((e) => e);
		const refusal = authRefusal(error);
		expect(refusal.message).toBe("ERR unknown command 'AUTH', with args beginning with: <redacted>");
		expect(refusal.stack).not.toContain(PASSWORD);
		expect(refusal.command).toEqual({ name: 'auth' });
		expectClean(error);
	});

	it('the reconnectOnError option is given the cleaned error', async () => {
		const seen = [];
		const port = await fakeRedis((name) => (name === 'get' ? refuse('READONLY You can\'t write against a read only replica.') : undefined));
		const client = connect(port, { options: { reconnectOnError: (error) => { seen.push(error); return false; } } });
		await client.redis.get('app:sess:' + TOKEN).catch(() => {});
		expect(seen).toHaveLength(1);
		expect(seen[0].command).toEqual({ name: 'get' });
		expectClean(seen[0]);
	});

	it('a pipelined command aborted by a dropped connection carries its name only', async () => {
		let sets = 0;
		// Answers the first SET of the pipeline and drops the connection, so
		// the driver aborts the two commands it had already written.
		const port = await fakeRedis((name, _args, socket) => {
			if (name !== 'set') return undefined;
			if (++sets === 1) { socket.end(OK); return null; }
			return null;
		});
		const client = connect(port);
		await ready(client.redis);
		const result = await client.redis.pipeline()
			.set('app:sess:first', 'kept')
			.set('app:sess:' + TOKEN, RECORD)
			.set('app:sess:third', PASSWORD)
			.exec();
		expect(result[0]).toEqual([null, 'OK']);
		for (const [error] of result.slice(1)) {
			expect(error.name).toBe('AbortError');
			expect(error.message).toBe('Command aborted due to connection close');
			expect(error.command).toEqual({ name: 'set' });
			expectClean(error);
		}
	});

	it('a discarded transaction reports its queued failures without their arguments', async () => {
		const port = await fakeRedis((name) => (name === 'set' ? refuse('ERR syntax error') : name === 'exec' ? refuse('EXECABORT Transaction discarded because of previous errors.') : undefined));
		const client = connect(port);
		await ready(client.redis);
		const error = await client.redis.multi().set('app:sess:' + TOKEN, RECORD, 'BOGUS').exec().catch((e) => e);
		expect(error.message).toBe('EXECABORT Transaction discarded because of previous errors.');
		expect(error.command).toEqual({ name: 'exec' });
		expect(error.previousErrors).toHaveLength(1);
		expect(error.previousErrors[0].command).toEqual({ name: 'set' });
		expectClean(error);
	});

	it('a duplicate connection cleans its errors the same way', async () => {
		const port = await fakeRedis((name) => (name === 'subscribe' ? refuse('NOPERM this user has no permissions to access one of the channels used as arguments') : undefined));
		const client = connect(port);
		const subscriber = client.duplicate({ retryStrategy: () => null });
		subscriber.on('error', () => {});
		const error = await subscriber.subscribe('app:chat:' + TOKEN).catch((e) => e);
		expect(error).toBeInstanceOf(ReplyError);
		expect(error.command).toEqual({ name: 'subscribe' });
		expectClean(error);
	});

	it('a command that succeeds, and a reply the driver keeps to itself, behave as before', async () => {
		const port = await fakeRedis((name, args) => (name === 'get' ? bulk('value of ' + args[0]) : name === 'evalsha' ? refuse('NOSCRIPT No matching script. Please use EVAL.') : name === 'eval' ? bulk('ran') : undefined));
		const client = connect(port);
		expect(await client.redis.get('app:k')).toBe('value of app:k');
		// ioredis reads NOSCRIPT off the error to send the script itself.
		client.redis.defineCommand('probe', { numberOfKeys: 0, lua: 'return 1' });
		expect(await client.redis.probe()).toBe('ran');
		expect(await client.redis.probe()).toBe('ran');
	});

	it('a reply stream that cannot be parsed fails the queue without the bytes it was reading', async () => {
		const secret = 'canary-reply-6620';
		// Bytes of the reply data, as the parser error would carry them.
		const bytes = Array.from(Buffer.from(secret)).join(',');
		const port = await fakeRedis((name) => (name === 'get' ? 'HTTP/1.1 400 ' + secret + CRLF : undefined));
		const client = connect(port, { options: { enableReadyCheck: false } });
		const events = [];
		client.redis.on('error', (error) => events.push(error));
		const error = await client.redis.get('app:k').catch((e) => e);
		if (error.name === 'ParserError') {
			expect(error.buffer).toBe('<redacted>');
		} else {
			// ioredis 6's decoder reports the invalid type byte alone.
			expect(error.message).toMatch(/^Unknown RESP type 72 "H"/);
			expect(error).not.toHaveProperty('buffer');
		}
		for (const seen of [error, ...events]) {
			const text = inspect(seen, { depth: 4 });
			expect(text).not.toContain(secret);
			expect(text).not.toContain(bytes);
		}
	});
});

describe('command errors of a client the application built itself', () => {
	const refusal = (name) => refuse(`NOPERM this user has no permissions to run the '${name}' command`);

	/** A standalone connection wrapped the way the stores take it, not made by createRedisClient. */
	function appClient(port) {
		const redis = new Redis({ host: '127.0.0.1', port, retryStrategy: () => null, maxRetriesPerRequest: 0 });
		redis.on('error', () => {});
		open.push(async () => { redis.disconnect(); });
		return { redis, keyPrefix: 'app:', key: (k) => 'app:' + k, duplicate: (overrides) => redis.duplicate(overrides) };
	}

	/**
	 * A one-node Redis Cluster on a fake socket: the slot map names the socket
	 * itself for every slot. `answer` decides everything else.
	 */
	async function fakeCluster(answer) {
		let port = 0;
		port = await fakeRedis((name, args, socket) => {
			const sub = String(args[0] ?? '').toLowerCase();
			if (name === 'cluster' && sub === 'slots') return array([array([integer(0), integer(16383), array([bulk('127.0.0.1'), integer(port), bulk('node-1')])])]);
			if (name === 'cluster' && sub === 'info') return bulk('cluster_state:ok' + CRLF);
			if (name === 'cluster' && sub === 'myid') return bulk('node-1');
			return answer(name, args, socket);
		});
		return port;
	}

	/** An ioredis Cluster on that socket, connecting on its first command, wrapped the way the stores take it. */
	function appCluster(port) {
		const redis = new Redis.Cluster([{ host: '127.0.0.1', port }], {
			lazyConnect: true,
			clusterRetryStrategy: () => null,
			redisOptions: { retryStrategy: () => null, maxRetriesPerRequest: 0 }
		});
		redis.on('error', () => {});
		open.push(async () => { redis.disconnect(); });
		return { redis, keyPrefix: '', key: (k) => k, duplicate: () => redis.duplicate() };
	}

	it('a standalone connection: limiter, composite limiter, lock fence and forget-store calls reject without the arguments', async () => {
		// The lock's SET succeeds, so its fence counter is what is refused.
		const port = await fakeRedis((name) => (['info', 'client', 'select', 'set'].includes(name) ? undefined : refusal(name)));
		const client = appClient(port);
		const limiter = createRateLimit(client, { points: 5, interval: 1000, keyBy: () => 'user-' + TOKEN });
		const composite = createCompositeRateLimit(client, { dimensions: {
			account: { points: 5, interval: 1000, keyBy: () => 'user-' + TOKEN },
			device: { points: 5, interval: 1000, keyBy: () => 'device-' + TOKEN }
		} });
		const lock = createDistributedLock(client, { fence: true });
		const forget = createForgetStore({ limiter }, { redis: client });
		const calls = [
			() => limiter.reset('user-' + TOKEN),
			() => limiter.ban('user-' + TOKEN, 1000),
			() => limiter.unban('user-' + TOKEN),
			() => limiter.clear('tenant-' + TOKEN),
			() => composite.reset('account', 'user-' + TOKEN),
			() => composite.ban('account', 'user-' + TOKEN, 1000),
			() => composite.unban('account', 'user-' + TOKEN),
			() => lock.withLock('job-' + TOKEN, async () => 'ran'),
			() => forget.purgeUser('tenant-a', 'user-' + TOKEN)
		];
		for (const call of calls) {
			const error = await call().then(() => null, (e) => e);
			expect(error).toBeInstanceOf(Error);
			expectClean(error);
			for (const failure of error.failures ?? []) expectClean(failure);
		}
	});

	it('a Cluster: its node connections, their duplicates, its own duplicates and its subscriber connection reject without the arguments', async () => {
		const port = await fakeCluster((name) => (['get', 'subscribe'].includes(name) ? refusal(name) : undefined));
		const client = appCluster(port);
		createRateLimit(client, { points: 5, interval: 1000 });
		const cluster = client.redis;
		const errors = [];
		// The node connection is opened after the store received the Cluster.
		errors.push(await cluster.get('k:' + TOKEN).catch((e) => e));
		const node = cluster.nodes('master')[0];
		const nodeCopy = node.duplicate({ enableReadyCheck: false });
		open.push(async () => { nodeCopy.disconnect(); });
		errors.push(await nodeCopy.get('d:' + TOKEN).catch((e) => e));
		const clusterCopy = cluster.duplicate();
		clusterCopy.on('error', () => {});
		open.push(async () => { clusterCopy.disconnect(); });
		errors.push(await clusterCopy.get('c:' + TOKEN).catch((e) => e));
		errors.push(await cluster.subscribe('ch:' + TOKEN).catch((e) => e));
		for (const error of errors) {
			expect(error).toBeInstanceOf(ReplyError);
			expect(Object.keys(error.command)).toEqual(['name']);
			expectClean(error);
		}
	});

	it('a Cluster: the sharded bus subscription on a per-master connection rejects follow() without the channel', async () => {
		const port = await fakeCluster((name, args) => {
			if (name === 'ssubscribe' || name === 'sunsubscribe') {
				if (args.some((channel) => channel.includes(TOKEN))) return refusal(name);
				return args.map((channel, i) => array([bulk(name), bulk(channel), integer(i + 1)])).join('');
			}
			return undefined;
		});
		const client = appCluster(port);
		const bus = createShardedBus(client, {});
		open.push(() => bus.deactivate());
		await bus.activate(mockPlatform());
		const error = await bus.follow('room-' + TOKEN).catch((e) => e);
		expect(error).toBeInstanceOf(Error);
		expectClean(error);
	});

	it('a Cluster: an aggregate generation store read rejects without its keys', async () => {
		const port = await fakeCluster((name) => (['evalsha', 'eval'].includes(name) ? refusal(name) : undefined));
		const store = createAggregateGenerationStore(appCluster(port), { namespace: 'agg' });
		const error = await store.readGeneration('topic-' + TOKEN).catch((e) => e);
		expect(error).toBeInstanceOf(Error);
		expectClean(error);
		if (error.cause !== undefined) expectClean(error.cause);
	});

	it('a Cluster handed to presence: the per-master connections it duplicates reject without the arguments', async () => {
		const port = await fakeCluster((name) => (name === 'get' ? refusal(name) : undefined));
		const client = appCluster(port);
		const presence = createPresence(client, {});
		open.push(async () => { await presence.destroy?.(); });
		await client.redis.cluster('INFO');
		const keyspaceConnection = client.redis.nodes('master')[0].duplicate({ enableReadyCheck: false });
		open.push(async () => { keyspaceConnection.disconnect(); });
		const error = await keyspaceConnection.get('presence:' + TOKEN).catch((e) => e);
		expect(error).toBeInstanceOf(ReplyError);
		expect(error.command).toEqual({ name: 'get' });
		expectClean(error);
	});
});
