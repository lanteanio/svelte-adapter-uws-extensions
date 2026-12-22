// ioredis attaches the command a failed reply answers to its error, arguments
// included. These tests pin what reaches application code instead: the same
// error when there is nothing to remove, otherwise a real Error of the same
// class with the command's name and none of its arguments.
import { describe, it, expect } from 'vitest';
import { EventEmitter } from 'node:events';
import { inspect, types } from 'node:util';
import Redis from 'ioredis';
import { createRedisClient } from '../../src/redis/index.js';
import { createDistributedSession } from '../../src/redis/session.js';
import {
	cutEchoedData,
	keepCommandDataOutOfErrors,
	rethrowWithoutCommandData,
	stripCommandData,
	withoutCommandData
} from '../../src/shared/command-errors.js';

const { ReplyError } = Redis;
const PASSWORD = 'canary-pw-0451';
const TOKEN = 'canary-token-5f3a9c0d7e1b';

/** An error as ioredis hands it over: the reply's text plus the command it answers. */
function replyError(message, name, args) {
	const error = new ReplyError(message);
	error.command = { name, args };
	return error;
}
const authRefusal = () => replyError('WRONGPASS invalid username-password pair or user is disabled.', 'auth', ['app', PASSWORD]);
const tokenRefusal = () => replyError('WRONGTYPE Operation against a key holding the wrong kind of value', 'get', ['app:sess:' + TOKEN]);

/** Every error reachable from `error`, itself included. */
function reachable(error, seen = new Set()) {
	if (!(error instanceof Error) || seen.has(error)) return seen;
	seen.add(error);
	for (const key of Reflect.ownKeys(error)) {
		const value = error[key];
		if (Array.isArray(value)) for (const item of value) reachable(item, seen);
		else reachable(value, seen);
	}
	return seen;
}

function expectClean(error) {
	const text = inspect(error, { depth: 4 });
	expect(text).not.toContain(PASSWORD);
	expect(text).not.toContain(TOKEN);
	for (const member of reachable(error)) {
		expect(member.command === undefined || !('args' in member.command)).toBe(true);
		expect(JSON.stringify(Object.entries(member))).not.toContain(PASSWORD);
	}
}

describe('withoutCommandData', () => {
	it('returns the error itself when there is nothing to remove', () => {
		const plain = new Error('redis down');
		const coded = Object.assign(new TypeError('bad input'), { code: 'E_INPUT', detail: { attempt: 2 } });
		const chained = new Error('outer', { cause: new Error('inner') });
		const aggregate = new AggregateError([new Error('a'), new Error('b')], 'all failed');
		const namedCommand = Object.assign(new Error('deploy failed'), { command: 'deploy --all' });
		const alreadyCut = Object.assign(new ReplyError('NOPERM'), { command: { name: 'get' } });
		for (const error of [plain, coded, chained, aggregate, namedCommand, alreadyCut]) {
			expect(withoutCommandData(error)).toBe(error);
		}
	});

	it('returns what is not an Error as it is', () => {
		const record = { command: { name: 'get', args: [TOKEN] } };
		for (const value of [undefined, null, 'redis down', 42, record]) expect(withoutCommandData(value)).toBe(value);
	});

	it('hands on a real Error of the same class with the name, code, message and stack to act on', () => {
		const original = Object.assign(authRefusal(), { code: 'WRONGPASS' });
		const error = withoutCommandData(original);
		expect(error).not.toBe(original);
		expect(error).toBeInstanceOf(ReplyError);
		expect(error).toBeInstanceOf(Error);
		expect(types.isNativeError(error)).toBe(true);
		expect(error.name).toBe('ReplyError');
		expect(error.code).toBe('WRONGPASS');
		expect(error.message).toBe('WRONGPASS invalid username-password pair or user is disabled.');
		expect(error.stack).toBe(original.stack);
		expect(error.command).toEqual({ name: 'auth' });
		expect(Object.keys(error)).toEqual(Object.keys(original));
		expect(Object.getOwnPropertyDescriptor(error, 'message').enumerable).toBe(false);
		expect(Object.getOwnPropertyDescriptor(error, 'stack').enumerable).toBe(false);
		expectClean(error);
	});

	it('never changes the error it was given', () => {
		const original = authRefusal();
		const args = original.command.args;
		const stack = original.stack;
		withoutCommandData(original);
		expect(original.command).toEqual({ name: 'auth', args: ['app', PASSWORD] });
		expect(original.command.args).toBe(args);
		expect(original.stack).toBe(stack);
	});

	it('drops a command record that has no name', () => {
		const error = withoutCommandData(Object.assign(new Error('refused'), { command: { args: [PASSWORD] } }));
		expect(error.command).toBeUndefined();
		expectClean(error);
	});

	it('covers a cause, set either way', () => {
		const assigned = new Error('replay storage failed');
		assigned.cause = tokenRefusal();
		const constructed = new Error('crdt: relay pending', { cause: authRefusal() });
		for (const outer of [assigned, constructed]) {
			const error = withoutCommandData(outer);
			expect(error).not.toBe(outer);
			expect(error.message).toBe(outer.message);
			expect(error.cause).toBeInstanceOf(ReplyError);
			expect(error.cause.command).toEqual({ name: outer.cause.command.name });
			expect(Object.getOwnPropertyDescriptor(error, 'cause').enumerable)
				.toBe(Object.getOwnPropertyDescriptor(outer, 'cause').enumerable);
			expectClean(error);
		}
	});

	it('covers the members of an AggregateError', () => {
		const outer = new AggregateError([new Error('ECONNREFUSED'), authRefusal(), tokenRefusal()], 'all attempts failed');
		const error = withoutCommandData(outer);
		expect(error).toBeInstanceOf(AggregateError);
		expect(error.errors).toHaveLength(3);
		expect(error.errors.map((member) => member.message)).toEqual(outer.errors.map((member) => member.message));
		expect(error.errors[1].command).toEqual({ name: 'auth' });
		expect(error.errors[2].command).toEqual({ name: 'get' });
		expect(Object.getOwnPropertyDescriptor(error, 'errors').enumerable).toBe(false);
		expectClean(error);
	});

	it('covers the previousErrors of a discarded transaction and the lastNodeError of a Cluster', () => {
		const exec = replyError('EXECABORT Transaction discarded because of previous errors.', 'exec', []);
		exec.previousErrors = [replyError('ERR syntax error', 'set', ['app:sess:' + TOKEN, '{"role":"admin"}']), authRefusal()];
		const cluster = Object.assign(new Error('Failed to refresh slots cache.'), { lastNodeError: authRefusal() });
		const transaction = withoutCommandData(exec);
		expect(transaction.command).toEqual({ name: 'exec' });
		expect(transaction.previousErrors.map((member) => member.command)).toEqual([{ name: 'set' }, { name: 'auth' }]);
		expectClean(transaction);
		const refresh = withoutCommandData(cluster);
		expect(refresh.lastNodeError.command).toEqual({ name: 'auth' });
		expectClean(refresh);
	});

	it('keeps a cycle a cycle and copies a shared member once', () => {
		const shared = authRefusal();
		const outer = new AggregateError([shared, shared], 'twice', { cause: shared });
		shared.cause = outer;
		const error = withoutCommandData(outer);
		expect(error.errors[0]).toBe(error.errors[1]);
		expect(error.cause).toBe(error.errors[0]);
		expect(error.cause.cause).toBe(error);
		expectClean(error);
	});

	it('follows a chain to a bound and keeps only the name of what lies past it', () => {
		let inner = authRefusal();
		for (let i = 0; i < 20; i++) inner = new Error('level ' + i, { cause: inner });
		const error = withoutCommandData(inner);
		let depth = 0;
		let last = error;
		while (last.cause) { last = last.cause; depth++; }
		expect(depth).toBeLessThan(20);
		expect(last.cause).toBeUndefined();
		expectClean(error);
	});

	it('cuts what the server or the driver repeated in the message and the stack', () => {
		const unknown = new ReplyError(`ERR unknown command 'AUTH', with args beginning with: 'app' '${PASSWORD}' `);
		const unmatched = new Error(`Command queue state error. If you can reproduce this, please report it. Last reply: message,chat:${TOKEN},{"secret":"${PASSWORD}"}`);
		const dsn = new Error(`connect failed for redis://app:${PASSWORD}@cache.internal:6379/0`);
		for (const original of [unknown, unmatched, dsn]) {
			const error = withoutCommandData(original);
			expect(error).not.toBe(original);
			expect(error.stack).not.toContain(PASSWORD);
			expect(error.stack.startsWith(`${error.name}: ${error.message}`)).toBe(true);
			expectClean(error);
		}
		expect(withoutCommandData(unknown).message).toBe("ERR unknown command 'AUTH', with args beginning with: <redacted>");
		expect(withoutCommandData(unmatched).message).toBe('Command queue state error. If you can reproduce this, please report it. Last reply: message <redacted>');
		expect(withoutCommandData(dsn).message).toBe('connect failed for redis://app:***@cache.internal:6379/0');
	});

	it('omits uninspected detail and leaves custom detail accessors untouched', () => {
		let reads = 0;
		const details = Object.create(null);
		Object.defineProperty(details, 'lookup', { enumerable: true, get() { reads++; return authRefusal(); } });
		details.attempts = Array.from({ length: 600 }, authRefusal);
		const original = new Error('storage failed', { cause: details });
		const error = withoutCommandData(original);
		expect(reads).toBe(0);
		expect(error.cause.attempts).toBe('<redacted>');
		expect(Object.hasOwn(error.cause, 'lookup')).toBe(false);
		expectClean(error);
	});

	it('survives an error whose properties throw when read', () => {
		const hostile = authRefusal();
		Object.defineProperty(hostile, 'detail', { enumerable: true, get() { throw new Error(PASSWORD); } });
		const error = withoutCommandData(hostile);
		expect(error.command).toEqual({ name: 'auth' });
		expect('detail' in error).toBe(false);
		expectClean(error);

		const revoked = Proxy.revocable(new Error('gone'), {});
		revoked.revoke();
		expect(() => withoutCommandData(revoked.proxy)).not.toThrow();
	});

	it('preserves readable name, message and code when copying a DOMException or private-field error', () => {
		const dom = new DOMException('aborted', 'AbortError');
		dom.stack = 'AbortError: aborted\n    at connect (C:\\repo\\node_modules\\.pnpm\\ioredis@5.11.1\\node_modules\\ioredis\\built\\Redis.js:12:3)';
		const copied = withoutCommandData(dom);
		expect(copied).toBeInstanceOf(DOMException);
		expect(copied.name).toBe('AbortError');
		expect(copied.message).toBe('aborted');
		expect(copied.code).toBe(DOMException.ABORT_ERR);
		expect(() => inspect(copied, { depth: 4 })).not.toThrow();

		const secretDom = new DOMException(`connect failed for redis://app:${PASSWORD}@cache.internal/0`, 'NetworkError');
		for (const result of [withoutCommandData(secretDom), stripCommandData(new DOMException(`connect failed for redis://app:${PASSWORD}@cache.internal/0`, 'NetworkError'))]) {
			expect(result).toBeInstanceOf(DOMException);
			expect(result.name).toBe('NetworkError');
			expect(result.message).toBe('connect failed for redis://app:***@cache.internal/0');
			expect(result.stack).not.toContain(PASSWORD);
			expectClean(result);
		}

		class BrandedError extends Error {
			#text;
			constructor(text) { super(); this.#text = text; }
			get name() { return this.#text ? 'BrandedError' : 'BrandedError'; }
			get message() { return this.#text; }
		}
		const branded = Object.assign(new BrandedError('failed'), { command: { name: 'auth', args: ['app', PASSWORD] } });
		const safeBranded = withoutCommandData(branded);
		expect(safeBranded).toBeInstanceOf(Error);
		expect(() => safeBranded.name).not.toThrow();
		expect(() => safeBranded.message).not.toThrow();
		expect(() => inspect(safeBranded, { depth: 4 })).not.toThrow();
		expect(safeBranded.command).toEqual({ name: 'auth' });
		expectClean(safeBranded);
	});
});

describe('rethrowWithoutCommandData', () => {
	it('rejects with the cut error', async () => {
		const failed = Promise.reject(tokenRefusal()).catch(rethrowWithoutCommandData);
		const error = await failed.catch((e) => e);
		expect(error.command).toEqual({ name: 'get' });
		expectClean(error);
		const plain = new Error('down');
		await expect(Promise.reject(plain).catch(rethrowWithoutCommandData)).rejects.toBe(plain);
	});
});

describe('stripCommandData', () => {
	it('removes the arguments from the error itself', () => {
		const error = authRefusal();
		const stack = error.stack;
		expect(stripCommandData(error)).toBe(error);
		expect(error.command).toEqual({ name: 'auth' });
		expect(error.stack).toBe(stack);
		expectClean(error);
	});

	it('cuts an echoed argument out of the message and the stack in place', () => {
		const error = new ReplyError(`ERR unknown command 'SPUBLISH', with args beginning with: 'chat:${TOKEN}' '${PASSWORD}' `);
		stripCommandData(error);
		expect(error.message).toBe("ERR unknown command 'SPUBLISH', with args beginning with: <redacted>");
		expect(error.stack.startsWith("ReplyError: ERR unknown command 'SPUBLISH', with args beginning with: <redacted>\n")).toBe(true);
		expectClean(error);
	});

	it('cleans a stale materialized queue-error stack before delivering a driver error', () => {
		const error = new Error('Command queue state error. If you can reproduce this, please report it. Last reply: message,' + TOKEN);
		expect(error.stack).toContain(TOKEN);
		error.message = 'connection reset';
		expect(stripCommandData(error)).toBe(error);
		expect(error.stack).toBe('Error: connection reset');
	});

	it('leaves alone what it cannot or need not change', () => {
		const frozen = Object.freeze(authRefusal());
		expect(() => stripCommandData(frozen)).not.toThrow();
		const plain = new Error('down');
		const stack = plain.stack;
		stripCommandData(plain);
		expect(plain.message).toBe('down');
		expect(plain.stack).toBe(stack);
		for (const value of [undefined, null, 'text', 7]) expect(stripCommandData(value)).toBe(value);
	});
});

describe('keepCommandDataOutOfErrors', () => {
	it('cleans a reply error before the connection hands it to anything', () => {
		const seen = [];
		const connection = { handleReconnection(error, item) { seen.push([this, error, item]); return 'handled'; } };
		keepCommandDataOutOfErrors(connection);
		const error = authRefusal();
		const item = { command: { name: 'auth' } };
		expect(connection.handleReconnection(error, item)).toBe('handled');
		expect(seen).toEqual([[connection, error, item]]);
		expect(error.command).toEqual({ name: 'auth' });
		expectClean(error);
	});

	it('makes the commands queued at a close clean what they are rejected with, once each', () => {
		const delivered = [];
		const sent = { reject(error) { delivered.push([this, error]); } };
		const waiting = { reject(error) { delivered.push([this, error]); } };
		const queue = (items) => ({ length: items.length, peekAt: (i) => items[i] });
		const statuses = [];
		const connection = {
			commandQueue: queue([{ command: sent }]),
			offlineQueue: queue([{ command: waiting }, { command: null }]),
			setStatus(status, arg) { statuses.push([this, status, arg]); return 'set'; }
		};
		keepCommandDataOutOfErrors(connection);
		const original = sent.reject;
		expect(connection.setStatus('connect', 1)).toBe('set');
		expect(sent.reject).toBe(original);

		connection.setStatus('close');
		const cleaning = sent.reject;
		expect(cleaning).not.toBe(original);
		expect(waiting.reject).not.toBe(original);
		connection.setStatus('close');
		expect(sent.reject).toBe(cleaning);
		expect(statuses.map(([self, status, arg]) => [self === connection, status, arg])).toEqual([
			[true, 'connect', 1], [true, 'close', undefined], [true, 'close', undefined]
		]);

		const abort = Object.assign(new Error('Command aborted due to connection close'), { command: { name: 'set', args: ['app:sess:' + TOKEN, PASSWORD] } });
		sent.reject(abort);
		expect(delivered).toHaveLength(1);
		expect(delivered[0][0]).toBe(sent);
		expect(delivered[0][1]).toBe(abort);
		expect(abort.command).toEqual({ name: 'set' });
		expectClean(abort);
	});

	it('does nothing to a connection without those methods', () => {
		const connection = { status: 'ready' };
		expect(() => keepCommandDataOutOfErrors(connection)).not.toThrow();
		expect(Object.keys(connection)).toEqual(['status']);
		expect(() => keepCommandDataOutOfErrors(undefined)).not.toThrow();
		// A connection whose queues are gone still changes status.
		const bare = { setStatus(status) { return status; } };
		keepCommandDataOutOfErrors(bare);
		expect(bare.setStatus('close')).toBe('close');
	});

	it('gives application listeners clean queue errors without changing the emitted values', async () => {
		const managed = createRedisClient({ options: { lazyConnect: true }, autoShutdown: false });
		const dup = managed.duplicate();
		const appRedis = new Redis({ lazyConnect: true });
		createDistributedSession({ redis: appRedis, keyPrefix: 'app:', key: (k) => 'app:' + k, duplicate: () => appRedis.duplicate() });
		try {
			for (const connection of [managed.redis, dup, appRedis]) {
				const seen = [];
				connection.on('error', (err) => { seen.push(err); });
				const lateReply = new Error(`Command queue state error. If you can reproduce this, please report it. Last reply: message,chat:${TOKEN},{"secret":"${PASSWORD}"}`);
				const lateErr = new Error(`Command queue state error. If you can reproduce this, please report it. Last error: ERR unknown command 'AUTH', with args beginning with: 'app' '${PASSWORD}'`);
				connection.emit('error', lateReply);
				connection.emit('error', lateErr);
				expect(seen).toHaveLength(2);
				expect(seen[0]).not.toBe(lateReply);
				expect(seen[1]).not.toBe(lateErr);
				expect(lateReply.message).toContain(TOKEN);
				expect(lateErr.message).toContain(PASSWORD);
				expect(seen[0].message).toBe('Command queue state error. If you can reproduce this, please report it. Last reply: message <redacted>');
				expect(seen[1].message).toBe('Command queue state error. If you can reproduce this, please report it. Last error: ERR <redacted>');
				for (const err of seen) {
					expect(err.stack).not.toContain(PASSWORD);
					expect(err.stack).not.toContain(TOKEN);
					expectClean(err);
				}
			}
		} finally {
			appRedis.disconnect();
			await managed.quit();
		}
	});

	it('settles the ASKING a Cluster sends itself, on present and later nodes, and still rejects for a caller that holds it', async () => {
		const lost = new Error('Connection is closed.');
		const nodes = [0, 1].map(() => Object.assign(new EventEmitter(), { asking: () => Promise.reject(lost) }));
		const cluster = Object.assign(new EventEmitter(), { nodes: () => [nodes[0]] });
		const unhandled = [];
		const record = (error) => { unhandled.push(error); };
		process.on('unhandledRejection', record);
		try {
			keepCommandDataOutOfErrors(cluster);
			cluster.emit('+node', nodes[1]);
			for (const node of nodes) void node.asking();
			await new Promise((resolve) => setImmediate(resolve));
			expect(unhandled).toEqual([]);
			await expect(nodes[1].asking()).rejects.toBe(lost);
		} finally { process.off('unhandledRejection', record); }
	});

	it('hooks Cluster shardedSubscribers on registration, subscriber reselection, and Cluster error events', () => {
		const cluster = new EventEmitter();
		cluster.nodes = () => [];
		let selectedInstance = null;
		cluster.subscriber = {
			getInstance: () => selectedInstance,
			selectSubscriber() {
				const sub = new EventEmitter();
				sub.handleReconnection = (err) => err;
				selectedInstance = sub;
			}
		};
		const shardMap = new Map();
		cluster.shardedSubscribers = {
			shardedSubscribers: shardMap,
			getResponsibleSubscriber: () => shardMap.get('127.0.0.1:7001')
		};
		keepCommandDataOutOfErrors(cluster);

		// Sharded subscriber created during ClusterSubscriberGroup.reset before getResponsibleSubscriber runs.
		const shardInstance = new EventEmitter();
		shardInstance.handleReconnection = (err) => err;
		shardInstance.on('error', (err) => cluster.emit('nodeError', err, '127.0.0.1:7001'));
		shardMap.set('127.0.0.1:7001', { getInstance: () => shardInstance });

		const nodeErrors = [];
		const spacedNodeErrors = [];
		const clusterErrors = [];
		cluster.on('nodeError', (err, key) => nodeErrors.push([err, key]));
		cluster.on('node error', (err, key) => spacedNodeErrors.push([err, key]));
		cluster.on('error', (err) => clusterErrors.push(err));

		const shardAuth = authRefusal();
		shardInstance.handleReconnection(shardAuth);
		expect(shardAuth.command).toEqual({ name: 'auth' });
		expectClean(shardAuth);

		const shardQueueErr = new Error(`Command queue state error. If you can reproduce this, please report it. Last reply: smessage,room:${TOKEN},${PASSWORD}`);
		shardInstance.emit('error', shardQueueErr);
		expect(nodeErrors).toHaveLength(1);
		expect(nodeErrors[0][1]).toBe('127.0.0.1:7001');
		expect(nodeErrors[0][0].message).toBe('Command queue state error. If you can reproduce this, please report it. Last reply: smessage <redacted>');
		expectClean(nodeErrors[0][0]);

		// Direct Cluster error / nodeError / 'node error' events also scrub errors.
		cluster.emit('nodeError', authRefusal(), '127.0.0.1:7002');
		cluster.emit('node error', authRefusal(), '127.0.0.1:7003');
		cluster.emit('error', Object.assign(new Error('Failed to refresh slots cache.'), { lastNodeError: authRefusal() }));
		expect(nodeErrors[1][0].command).toEqual({ name: 'auth' });
		expectClean(nodeErrors[1][0]);
		expect(spacedNodeErrors[0][0].command).toEqual({ name: 'auth' });
		expectClean(spacedNodeErrors[0][0]);
		expect(clusterErrors[0].lastNodeError.command).toEqual({ name: 'auth' });
		expectClean(clusterErrors[0]);

		// Reselected non-sharded subscriber connection is cleaned immediately.
		cluster.subscriber.selectSubscriber();
		const reselectedErr = authRefusal();
		selectedInstance.handleReconnection(reselectedErr);
		expect(reselectedErr.command).toEqual({ name: 'auth' });
		expectClean(reselectedErr);
	});
});

describe('cutEchoedData', () => {
	it('leaves an ordinary reply as it is', () => {
		for (const message of ['MOVED 1234 10.0.0.1:6379', 'NOSCRIPT No matching script. Please use EVAL.', 'ERR syntax error']) {
			expect(cutEchoedData(message)).toBe(message);
		}
	});
});
