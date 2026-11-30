// Every place a module hands a Redis error to application code: an onError
// callback, a rejection of a store call, a `cause`. The client here is not one
// createRedisClient made, so nothing upstream removed what ioredis attaches to
// a failed command; each module has to hand on the command's name without its
// arguments. Two errors stand in for the driver's: a refused AUTH, which
// ioredis gives to every command queued behind it and whose arguments are the
// password, and a refused command whose arguments are a session token and
// record.
import { afterEach, describe, expect, it, vi } from 'vitest';
import { inspect, types } from 'node:util';
import Redis from 'ioredis';
import { createForgetJobStore } from '../../src/redis/forget-jobs.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createLeader } from '../../src/redis/leader.js';
import { createClusterClock } from '../../src/redis/clock.js';
import { createClockSkewSampler } from '../../src/redis/clock-skew.js';
import { createCrdtCluster } from '../../src/redis/crdt.js';
import { createTopicBroadcast } from '../../src/redis/topic-broadcast.js';
import { createSmoothCluster } from '../../src/redis/smooth-cluster.js';
import { createDistributedSession } from '../../src/redis/session.js';
import { createDistributedLock } from '../../src/redis/lock.js';
import { createRateLimit, createCompositeRateLimit } from '../../src/redis/ratelimit.js';
import { createConnectionRegistry } from '../../src/redis/registry.js';
import { createReplay } from '../../src/redis/replay.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';
import { WS_SESSION_ID } from 'svelte-adapter-uws/testing';

const { ReplyError } = Redis;
const PASSWORD = 'canary-pw-0451';
const TOKEN = 'canary-token-5f3a9c0d7e1b';
const RECORD = 'canary-record';

function replyError(message, name, args) {
	const error = new ReplyError(message);
	error.command = { name, args };
	return error;
}
const authRefusal = () => replyError('WRONGPASS invalid username-password pair or user is disabled.', 'auth', ['app', PASSWORD]);
const commandRefusal = (name = 'set') => replyError(
	"NOPERM this user has no permissions to run the '" + name + "' command", name, ['app:sess:' + TOKEN, '{"note":"' + RECORD + '"}']
);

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

/** What application code may rely on, and what it must never be handed. */
function expectHandedOn(error, original) {
	expect(error).toBeInstanceOf(Error);
	expect(types.isNativeError(error)).toBe(true);
	expect(typeof error.stack).toBe('string');
	expect(typeof error.message).toBe('string');
	const text = inspect(error, { depth: 4 });
	for (const secret of [PASSWORD, TOKEN, RECORD]) expect(text).not.toContain(secret);
	for (const member of reachable(error)) {
		expect(member.command === undefined || !('args' in member.command)).toBe(true);
	}
	// The driver's own error object is still as the driver made it.
	if (original) expect(original.command.args.length).toBeGreaterThan(0);
}

/** The driver's error as a module hands it on: same class, name and message, the command's name only. */
function expectDriverError(error, original) {
	expect(error).not.toBe(original);
	expect(error).toBeInstanceOf(ReplyError);
	expect(error.name).toBe('ReplyError');
	expect(error.message).toBe(original.message);
	expect(error.command).toEqual({ name: original.command.name });
	expectHandedOn(error, original);
}

/** A subscriber connection whose SUBSCRIBE is refused with `error`. */
function refusingSubscriber(error) {
	const subscriber = {
		on() { return subscriber; },
		once() { return subscriber; },
		removeListener() { return subscriber; },
		removeAllListeners() { return subscriber; },
		subscribe: () => Promise.reject(error),
		unsubscribe: async () => 0,
		quit: async () => 'OK',
		disconnect() {}
	};
	return subscriber;
}

/** A connection the adapter gave a session id, as the registry's open hook expects. */
function connection(userData, sessionId) {
	const ws = mockWs(userData);
	ws.getUserData()[WS_SESSION_ID] = sessionId;
	return ws;
}

const cleanups = [];
afterEach(async () => {
	vi.restoreAllMocks();
	for (const cleanup of cleanups.splice(0).reverse()) {
		try { await cleanup(); } catch { /* best effort */ }
	}
});
const track = (value, stop = 'destroy') => { cleanups.push(() => value[stop]()); return value; };

/** Silence the registered diagnostics these failures also emit, and return what they printed. */
function quietConsole() {
	const printed = [];
	for (const method of ['error', 'warn']) {
		vi.spyOn(console, method).mockImplementation((...args) => { printed.push(...args.map(String)); });
	}
	return () => printed.join('\n');
}

describe('onError callbacks', () => {
	it('createLeader: a failed tick and a failed currentLeader()', async () => {
		const printed = quietConsole();
		const client = mockRedisClient('sink-leader:');
		const refused = authRefusal();
		const failing = async () => { throw refused; };
		client.redis.set = failing;
		client.redis.eval = failing;
		const errors = [];
		const leader = track(createLeader(client, { leaseMs: 600, renewMs: 50, onError: (error) => errors.push(error) }), 'stop');
		await vi.waitFor(() => expect(errors.length).toBeGreaterThan(0));
		expectDriverError(errors[0], refused);

		const read = commandRefusal('get');
		client.redis.get = async () => { throw read; };
		const before = errors.length;
		expect(await leader.currentLeader()).toBe(null);
		expectDriverError(errors[before], read);
		expect(printed()).not.toContain(PASSWORD);
	});

	it('createLeader removes arguments inside cyclic failure details before calling onError', async () => {
		quietConsole();
		const client = mockRedisClient('sink-leader-details:');
		const refused = authRefusal();
		const details = { originalError: refused, byNode: new Map([['node', refused]]), retries: new Set([refused]) };
		details.retry = [details];
		const outer = Object.assign(new Error('Redis operation failed'), { failures: [{ details }] });
		const errors = [];
		client.redis.get = async () => { throw outer; };
		const leader = track(createLeader(client, { leaseMs: 600, renewMs: 50, onError: (error) => errors.push(error) }), 'stop');
		await leader.currentLeader();
		const delivered = errors.at(-1);
		const observed = delivered.failures[0].details;
		expect(observed.originalError.command).toEqual({ name: 'auth' });
		expect(observed.retry[0]).toBe(observed);
		expect(observed.byNode).toBe('<redacted>');
		expect(observed.retries).toBe('<redacted>');
		expect(inspect(delivered, { depth: null })).not.toContain(PASSWORD);
		expect(refused.command.args).toContain(PASSWORD);
	});

	it('createClusterClock: a failed Redis round and a failed leader offset write', async () => {
		quietConsole();
		const refused = authRefusal();
		const errors = [];
		const down = track(createClusterClock(
			{ redis: { time: async () => { throw refused; } }, key: (k) => k },
			{ samples: 1, immediate: false, onError: (error) => errors.push(error) }
		), 'stop');
		await down.sample();
		expect(errors).toHaveLength(1);
		expectDriverError(errors[0], refused);

		const write = commandRefusal('set');
		const offsets = [];
		const now = Date.now();
		const publishing = track(createClusterClock(
			{
				redis: {
					time: async () => [String(Math.floor(now / 1000)), String((now % 1000) * 1000)],
					set: async () => { throw write; },
					get: async () => null
				},
				key: (k) => k
			},
			{ samples: 1, immediate: false, leader: { isLeader: () => true }, onError: (error) => offsets.push(error) }
		), 'stop');
		await publishing.sample();
		expect(offsets).toHaveLength(1);
		expectDriverError(offsets[0], write);
	});

	it('createClockSkewSampler: a failed sample', async () => {
		quietConsole();
		const refused = authRefusal();
		const errors = [];
		const sampler = track(createClockSkewSampler(
			{ redis: { time: async () => { throw refused; } }, key: (k) => k },
			{ samples: 1, immediate: false, onError: (error) => errors.push(error) }
		), 'stop');
		expect(await sampler.sample()).toBe(null);
		expect(errors).toHaveLength(1);
		expectDriverError(errors[0], refused);
	});

	it('createCrdtCluster: a refused subscribe', async () => {
		quietConsole();
		const client = mockRedisClient('sink-crdt:');
		const refused = authRefusal();
		client.duplicate = () => refusingSubscriber(refused);
		const errors = [];
		const crdt = track(createCrdtCluster(client, { onError: (error) => errors.push(error) }));
		crdt.onMessage({});
		await vi.waitFor(() => expect(errors.length).toBeGreaterThan(0));
		expectDriverError(errors[0], refused);
	});

	it('createTopicBroadcast: a refused subscribe', async () => {
		quietConsole();
		const client = mockRedisClient('sink-broadcast:');
		const refused = authRefusal();
		client.duplicate = () => refusingSubscriber(refused);
		const errors = [];
		const broadcast = track(createTopicBroadcast(client, { onError: (error) => errors.push(error) }));
		broadcast.onRequest(async () => []);
		await vi.waitFor(() => expect(errors.length).toBeGreaterThan(0));
		expectDriverError(errors[0], refused);
	});

	it('createSmoothCluster: a refused subscribe', async () => {
		quietConsole();
		const client = mockRedisClient('sink-smooth:');
		const refused = authRefusal();
		client.duplicate = () => refusingSubscriber(refused);
		const errors = [];
		const smooth = track(createSmoothCluster(client, { onError: (error) => errors.push(error) }));
		smooth.onMessage({});
		await vi.waitFor(() => expect(errors.length).toBeGreaterThan(0));
		expectDriverError(errors[0], refused);
	});
});

it('removes Redis command arguments before the erasure job store rejects', async () => {
	const client = mockRedisClient('erasure-report:');
	const refusal = commandRefusal('evalsha');
	vi.spyOn(client.redis, 'evalsha').mockRejectedValue(refusal);
	vi.spyOn(client.redis, 'eval').mockRejectedValue(refusal);
	const store = track(createForgetJobStore(client));
	const error = await store.begin({ id: 'intent', runId: 'run', leaseMs: 1000, userId: TOKEN, userIdHash: 'digest',
		tenantId: null, cascade: true, shared: [] }).catch(cause => cause);
	expectDriverError(error, refusal);
});

describe('causes', () => {
	it('CRDT_RELAY_PENDING carries the relay failure without the envelope it could not send', async () => {
		quietConsole();
		const client = mockRedisClient('sink-relay:');
		const crdt = track(createCrdtCluster(client, { persistLeaseMs: 300, onError: () => {} }));
		crdt.onMessage({ onSyncRequest: (declKey, topic, sv, from) => crdt.sendSyncReply(declKey, topic, [1, 2, 3], from) });
		await new Promise((resolve) => setTimeout(resolve, 50));
		let refused;
		client.redis.publish = async (channel, message) => {
			refused = replyError("NOPERM this user has no permissions to run the 'publish' command", 'publish', [channel, message, TOKEN]);
			throw refused;
		};
		crdt.relayUpdate('decl', 'doc:' + TOKEN, [1, 2, 3]);
		await vi.waitFor(() => expect(refused).toBeDefined());
		await new Promise((resolve) => setTimeout(resolve, 20));
		const error = await crdt.acquirePersist('doc:' + TOKEN).catch((e) => e);
		expect(error.code).toBe('CRDT_RELAY_PENDING');
		expect(error.cause).toBeInstanceOf(ReplyError);
		expect(error.cause.command).toEqual({ name: 'publish' });
		expectHandedOn(error, refused);
	});

	it.each(['sortedset', 'stream'])('ReplayStorageError (%s) carries the storage failure without the payload or the script', async (storage) => {
		quietConsole();
		const client = mockRedisClient('sink-replay-' + storage + ':');
		const replay = track(createReplay(client, { storage }));
		const refused = replyError("NOPERM this user has no permissions to run the 'evalsha' command", 'evalsha', ['local seqKey = KEYS[1]', 'app:replay:' + TOKEN, '{"body":"' + RECORD + '"}']);
		const failing = async () => { throw refused; };
		client.redis.eval = failing;
		client.redis.xadd = failing;
		client.redis.multi = () => { throw refused; };
		const error = await replay.publish(mockPlatform(), 'room', 'created', { body: RECORD }).catch((e) => e);
		expect(error.name).toBe('ReplayStorageError');
		expect(error.code).toBe('REPLAY_STORAGE_FAILED');
		expect(error.cause).toBeInstanceOf(ReplyError);
		expect(error.cause.message).toBe(refused.message);
		expect(error.cause.command).toEqual({ name: 'evalsha' });
		expectHandedOn(error, refused);
	});

	it('ReplayStorageError removes a materialized stale command echo inside a structured cause', async () => {
		quietConsole();
		const client = mockRedisClient('sink-replay-stale:');
		const replay = track(createReplay(client, {}));
		const refused = new ReplyError(`ERR unknown command 'EVALSHA', with args beginning with: '${TOKEN}'`);
		const oldStack = refused.stack;
		refused.message = 'storage command failed';
		const outer = new Error('transaction failed', { cause: { attempts: [{ originalError: refused }] } });
		client.redis.eval = async () => { throw outer; };
		const error = await replay.publish(mockPlatform(), 'room', 'created', { body: 1 }).catch((e) => e);
		expect(error.name).toBe('ReplayStorageError');
		const reported = error.cause.cause.attempts[0].originalError;
		expect(reported).toBeInstanceOf(ReplyError);
		expect(reported.message).toBe(refused.message);
		expect(reported.stack).not.toContain(TOKEN);
		expect(inspect(error, { depth: null })).not.toContain(TOKEN);
		expect(oldStack).toContain(TOKEN);
	});

	it('ReplayStorageError does not repeat an argument echo in its own message', async () => {
		quietConsole();
		const client = mockRedisClient('sink-replay-echo:');
		const replay = track(createReplay(client, {}));
		client.redis.eval = async () => { throw new ReplyError(`ERR unknown command 'EVALSHA', with args beginning with: 'app:replay:${TOKEN}' '${RECORD}' `); };
		const error = await replay.publish(mockPlatform(), 'room', 'created', { body: 1 }).catch((e) => e);
		expect(error.message).toBe("replay storage failed during publish: ERR unknown command 'EVALSHA', with args beginning with: <redacted>");
		expectHandedOn(error);
	});

	it('the registry erasure failure carries its cause without the routing key', async () => {
		quietConsole();
		const client = mockRedisClient('sink-registry-purge:');
		const registry = track(createConnectionRegistry(client, { identifyIdentity: (ws) => ws.getUserData().identity, heartbeat: 60000 }));
		const refused = commandRefusal('del');
		client.redis.del = async () => { throw refused; };
		const error = await registry.purgeUser('tenant-a', 'user-1').catch((e) => e);
		expect(error.code).toBe('ERASURE_INCOMPLETE');
		expect(error.erasureIncomplete).toBe(true);
		expect(error.cause).toBeInstanceOf(ReplyError);
		expect(error.cause.command).toEqual({ name: 'del' });
		expectHandedOn(error, refused);
	});
});

describe('store rejections', () => {
	it('createDistributedSession: get, set, touch, delete, create and clear', async () => {
		const client = mockRedisClient('sink-session:');
		const sessions = createDistributedSession(client, {});
		await sessions.set(TOKEN, { warm: true });
		const refused = commandRefusal('get');
		const auth = authRefusal();
		const failWith = (error) => {
			const failing = async () => { throw error; };
			for (const name of ['get', 'set', 'pexpire', 'unlink', 'del', 'eval', 'scan', 'hset', 'hget']) client.redis[name] = failing;
		};
		failWith(refused);
		for (const call of [
			() => sessions.get(TOKEN),
			() => sessions.set(TOKEN, { note: RECORD }),
			() => sessions.touch(TOKEN),
			() => sessions.delete(TOKEN),
			() => sessions.create({ note: RECORD }),
			() => sessions.clear()
		]) {
			const error = await call().catch((e) => e);
			expectDriverError(error, refused);
		}
		failWith(auth);
		for (const call of [() => sessions.get(TOKEN), () => sessions.set(TOKEN, {}), () => sessions.touch(TOKEN), () => sessions.delete(TOKEN)]) {
			expectDriverError(await call().catch((e) => e), auth);
		}
	});

	it('createDistributedSession: an error with nothing to remove is the one thrown', async () => {
		const client = mockRedisClient('sink-session-plain:');
		const sessions = createDistributedSession(client, {});
		const down = new Error('Connection is closed.');
		client.redis.get = async () => { throw down; };
		await expect(sessions.get(TOKEN)).rejects.toBe(down);
		await expect(sessions.get('')).rejects.toThrow('session: token must be a non-empty string');
	});

	it('createDistributedSession: purgeUser reports the failed index read without its key', async () => {
		const client = mockRedisClient('sink-session-purge:');
		const sessions = createDistributedSession(client, { forgetUserId: (data) => data.userId });
		await sessions.set(TOKEN, { userId: 'user-1' });
		const refused = commandRefusal('hkeys');
		client.redis.hkeys = async () => { throw refused; };
		const error = await sessions.purgeUser(null, 'user-1').catch((e) => e);
		expect(error.code).toBe('ERASURE_INDEX_INCOMPLETE');
		expect(error.removed).toBe(0);
		expect(error.cause).toBeInstanceOf(ReplyError);
		expect(error.cause.command).toEqual({ name: 'hkeys' });
		expectHandedOn(error, refused);
	});

	it('createDistributedLock: a refused acquire', async () => {
		const client = mockRedisClient('sink-lock:');
		const lock = createDistributedLock(client, {});
		const refused = replyError("NOPERM this user has no permissions to run the 'set' command", 'set', ['app:lock:job', TOKEN, 'NX', 'PX', '30000']);
		client.redis.set = async () => { throw refused; };
		const error = await lock.withLock('job', async () => 'ran').catch((e) => e);
		expectDriverError(error, refused);
	});

	it('createRateLimit and createCompositeRateLimit: consume and peek without a local floor', async () => {
		const client = mockRedisClient('sink-limit:');
		const limiter = createRateLimit(client, { points: 5, interval: 1000, keyBy: () => TOKEN });
		const composite = createCompositeRateLimit(client, {
			dimensions: { account: { points: 5, interval: 1000, keyBy: () => TOKEN }, ip: { points: 5, interval: 1000, keyBy: 'ip' } }
		});
		const refused = replyError("NOPERM this user has no permissions to run the 'evalsha' command", 'evalsha', ['-- script', '1', 'app:v2:ratelimit:[null,"' + TOKEN + '"]']);
		client.redis.eval = async () => { throw refused; };
		const ws = mockWs({ remoteAddress: '203.0.113.9' });
		for (const call of [() => limiter.consume(ws), () => limiter.peek(ws), () => composite.consume(ws), () => composite.peek(ws)]) {
			expectDriverError(await call().catch((e) => e), refused);
		}
	});

	it('createConnectionRegistry: a request whose publish is refused', async () => {
		quietConsole();
		const client = mockRedisClient('sink-registry:');
		const local = track(createConnectionRegistry(client, { identify: (ws) => ws.getUserData().userId, requestTimeoutMs: 500 }));
		const remote = track(createConnectionRegistry(client, { identify: (ws) => ws.getUserData().userId, requestTimeoutMs: 500 }));
		await local.hooks.open(connection({ userId: 'user-2' }, 's-2'), { platform: mockPlatform() });
		await remote.hooks.open(connection({ userId: 'user-1' }, 's-1'), { platform: mockPlatform() });
		let refused;
		client.redis.publish = async (channel, message) => {
			refused = replyError("NOPERM this user has no permissions to run the 'publish' command", 'publish', [channel, message, TOKEN]);
			throw refused;
		};
		const error = await local.request('user-1', 'ping', { note: RECORD }).catch((e) => e);
		expect(refused).toBeDefined();
		expectDriverError(error, refused);
	});
});
