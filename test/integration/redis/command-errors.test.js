/**
 * What a real Redis refusal hands to application code.
 *
 * ioredis attaches the refused command to its error, arguments included, and
 * gives a refused AUTH's error - whose arguments are the password - to every
 * command queued behind it. These tests run the real client and the real
 * modules against the server with three faults: an ACL user that may not
 * write, a password the server refuses at startup, and a user that is
 * disabled while its client is connected. Whatever reaches an onError
 * callback, a rejection or a `cause` must hold neither a password nor a
 * session token, record or payload.
 *
 * The server's `requirepass` is set for one block and cleared after it.
 */
import { describe, it, expect, beforeAll, afterAll, vi } from 'vitest';
import { inspect, types } from 'node:util';
import { randomBytes } from 'node:crypto';
import Redis from 'ioredis';
import { createBackendClient, resetBackendKeys, isClusterBackend } from '../helpers/backend.js';
import { createRedisClient } from '../../../src/redis/index.js';
import { ConnectionError } from '../../../src/shared/errors.js';
import { createLeader } from '../../../src/redis/leader.js';
import { createClockSkewSampler } from '../../../src/redis/clock-skew.js';
import { createDistributedSession } from '../../../src/redis/session.js';
import { createReplay } from '../../../src/redis/replay.js';
import { createCrdtCluster } from '../../../src/redis/crdt.js';
import { createDistributedLock } from '../../../src/redis/lock.js';
import { createRateLimit, createCompositeRateLimit } from '../../../src/redis/ratelimit.js';

const PREFIX = 'inttest-cmderr:';
const ACL_USER = 'inttest-cmderr-acl';
const LIVE_USER = 'inttest-cmderr-live';
const PASSWORD = 'canary-live-pw-0451';
const WRONG = 'canary-wrong-pw-7733';
const RECORD = 'canary-record-9d2f';
const DOC = Array.from(Buffer.from('canary-doc-1c8e'));
const DOC_TEXT = DOC.join(',');

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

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

/** A real Error to act on, and nothing of what the failed command carried. */
function expectHandedOn(error, secrets) {
	expect(error).toBeInstanceOf(Error);
	expect(types.isNativeError(error)).toBe(true);
	expect(typeof error.name).toBe('string');
	expect(typeof error.message).toBe('string');
	expect(typeof error.stack).toBe('string');
	const text = inspect(error, { depth: 4 });
	for (const secret of [PASSWORD, WRONG, RECORD, DOC_TEXT, ...secrets]) expect(text).not.toContain(secret);
	for (const member of reachable(error)) {
		expect(member.command === undefined || !('args' in member.command)).toBe(true);
	}
}

// One Redis server is needed: the faults are per connection and per node.
describe.skipIf(isClusterBackend())('errors handed to application code (integration)', () => {
	let admin;
	let host;
	let port;
	const clients = [];
	const stoppers = [];

	function connect(credentials) {
		const client = createRedisClient({
			url: 'redis://' + credentials + '@' + host + ':' + port,
			keyPrefix: PREFIX,
			autoShutdown: false
		});
		clients.push(client);
		return client;
	}

	beforeAll(async () => {
		const url = new URL(process.env.INTEGRATION_REDIS_URL);
		host = url.hostname;
		port = Number(url.port);
		admin = createBackendClient({ keyPrefix: PREFIX });
		await resetBackendKeys(admin);
		await admin.redis.acl('DELUSER', ACL_USER, LIVE_USER);
	});

	afterAll(async () => {
		vi.restoreAllMocks();
		for (const stop of stoppers.splice(0)) { try { await stop(); } catch { /* best effort */ } }
		for (const client of clients.splice(0)) { client.redis.disconnect(); await client.quit().catch(() => {}); }
		await admin.redis.acl('DELUSER', ACL_USER, LIVE_USER).catch(() => {});
		await resetBackendKeys(admin);
		await admin.quit();
	});

	it('a refused write: session, lock, limiter, replay and CRDT relay name the command and nothing it carried', async () => {
		vi.spyOn(console, 'error').mockImplementation(() => {});
		vi.spyOn(console, 'warn').mockImplementation(() => {});
		// Everything except writing, publishing and running scripts.
		await admin.redis.acl('SETUSER', ACL_USER, 'on', '>' + PASSWORD, '~*', '&*', '+@all', '-publish', '-eval', '-evalsha');
		const client = connect(ACL_USER + ':' + PASSWORD);
		const sessions = createDistributedSession(client, {});

		// A record of the wrong type refuses the read itself.
		const token = randomBytes(32).toString('hex');
		await admin.redis.hset(PREFIX + 'sess:' + token, 'f', 'v');
		const read = await sessions.get(token).catch((e) => e);
		expect(read.message).toMatch(/^WRONGTYPE/);
		expect(read.command).toEqual({ name: 'get' });
		expectHandedOn(read, [token]);

		// One write succeeds, then SET is withdrawn.
		await sessions.set(randomBytes(32).toString('hex'), { warm: true });
		await admin.redis.acl('SETUSER', ACL_USER, '-set', '-pexpire', '-unlink');
		const second = randomBytes(32).toString('hex');
		for (const call of [
			() => sessions.set(second, { userId: 42, note: RECORD }),
			() => sessions.touch(token),
			() => sessions.delete(token)
		]) {
			const error = await call().catch((e) => e);
			expect(error.message).toMatch(/^NOPERM/);
			expect(typeof error.command.name).toBe('string');
			expectHandedOn(error, [token, second]);
		}

		const lock = createDistributedLock(client, {});
		const locked = await lock.withLock('job:' + token, async () => 'ran').catch((e) => e);
		expect(locked.message).toMatch(/^NOPERM/);
		expectHandedOn(locked, [token]);

		const limiter = createRateLimit(client, { points: 5, interval: 1000, keyBy: () => token });
		const limited = await limiter.consume({ getUserData: () => ({}) }).catch((e) => e);
		expect(limited.message).toMatch(/^NOPERM/);
		expectHandedOn(limited, [token]);

		const replay = createReplay(client, {});
		stoppers.push(() => replay.destroy?.());
		const stored = await replay.publish({ publish() { return 0; } }, '@t/tenant-77/' + token, 'created', { body: RECORD }).catch((e) => e);
		expect(stored.code).toBe('REPLAY_STORAGE_FAILED');
		expect(stored.cause).toBeInstanceOf(Error);
		expect(stored.cause.message).toMatch(/^NOPERM/);
		expect(typeof stored.cause.command.name).toBe('string');
		expectHandedOn(stored, [token, 'local seqKey']);

		const crdt = createCrdtCluster(client, { persistLeaseMs: 300, onError: () => {} });
		stoppers.push(() => crdt.destroy());
		crdt.onMessage({ onUpdate() {}, onSyncRequest(declKey, topic, sv, from) { crdt.sendSyncReply(declKey, topic, DOC, from); }, onSyncReply() {} });
		await sleep(200);
		crdt.relayUpdate('decl', 'doc-' + token, DOC);
		await sleep(300);
		const pending = await crdt.acquirePersist('doc-' + token).catch((e) => e);
		expect(pending.code).toBe('CRDT_RELAY_PENDING');
		expect(pending.cause.message).toMatch(/^NOPERM/);
		expect(pending.cause.command).toEqual({ name: 'publish' });
		expectHandedOn(pending, [token]);
	});

	it('a connection the application built: limiter, composite limiter and lock fence refusals name the command and nothing it carried', async () => {
		vi.spyOn(console, 'error').mockImplementation(() => {});
		vi.spyOn(console, 'warn').mockImplementation(() => {});
		// SET stays allowed so the lock is acquired and its fence counter is what is refused.
		await admin.redis.acl('SETUSER', ACL_USER, 'reset', 'on', '>' + PASSWORD, '~*', '&*', '+@all', '-del', '-unlink', '-incr', '-eval', '-evalsha', '-hset', '-scan');
		const redis = new Redis({ host, port, username: ACL_USER, password: PASSWORD, maxRetriesPerRequest: 1 });
		redis.on('error', () => {});
		stoppers.push(() => redis.disconnect());
		const client = { redis, keyPrefix: PREFIX, key: (k) => PREFIX + k, duplicate: (overrides) => redis.duplicate(overrides) };
		const token = randomBytes(32).toString('hex');
		const limiter = createRateLimit(client, { points: 5, interval: 1000, keyBy: () => token });
		const composite = createCompositeRateLimit(client, { dimensions: {
			account: { points: 5, interval: 1000, keyBy: () => token },
			device: { points: 5, interval: 1000, keyBy: () => 'device-' + token }
		} });
		const lock = createDistributedLock(client, { fence: true });
		const refusals = [];
		for (const call of [
			() => limiter.reset(token),
			() => limiter.ban(token, 1000),
			() => limiter.unban(token),
			() => limiter.consume({ getUserData: () => ({}) }),
			() => composite.reset('account', token),
			() => composite.ban('account', token, 1000),
			() => lock.withLock('job:' + token, async () => 'ran')
		]) {
			const error = await call().then(() => null, (e) => e);
			expect(error).toBeInstanceOf(Error);
			refusals.push(error);
			expectHandedOn(error, [token]);
		}
		expect(refusals.some((error) => /^NOPERM/.test(error.message))).toBe(true);
	});

	describe('a password the server refuses', () => {
		let keeper;

		beforeAll(async () => {
			await admin.redis.config('SET', 'requirepass', PASSWORD);
			// Authenticated with the new password, so it can clear it whatever
			// happens to the connection that set it.
			keeper = new Redis({ host, port, password: PASSWORD, lazyConnect: true, maxRetriesPerRequest: 1 });
			await keeper.connect();
		});

		afterAll(async () => {
			let cleared = false;
			for (const connection of [keeper, admin.redis]) {
				try { await connection.config('SET', 'requirepass', ''); cleared = true; break; } catch { /* try the other */ }
			}
			keeper.disconnect();
			expect(cleared).toBe(true);
		});

		it.runIf(Redis.defaultOptions?.protocol === 3)('authenticates password-only RESP3 in either reply mapping', async () => {
			for (const replyMapping of ['legacy', 'resp3']) {
				const client = createRedisClient({
					url: 'redis://' + host + ':' + port,
					autoShutdown: false,
					options: { protocol: 3, replyMapping, password: PASSWORD, lazyConnect: true }
				});
				try {
					await client.redis.connect();
					expect(await client.redis.ping()).toBe('PONG');
				} finally { await client.quit(); }
			}
		});

		it('onError callbacks, rejections and causes never hold the password', async () => {
			const printed = [];
			for (const method of ['error', 'warn']) vi.spyOn(console, method).mockImplementation((...args) => { printed.push(...args.map(String)); });
			const client = connect(':' + WRONG);
			const events = [];
			client.redis.on('error', (error) => events.push(error));

			const leaderErrors = [];
			const leader = createLeader(client, { leaseMs: 3000, onError: (error) => leaderErrors.push(error) });
			stoppers.push(() => leader.stop());
			const clockErrors = [];
			const sampler = createClockSkewSampler(client, { intervalMs: 500, samples: 1, onError: (error) => clockErrors.push(error) });
			stoppers.push(() => sampler.stop());
			const crdtErrors = [];
			const crdt = createCrdtCluster(client, { persistLeaseMs: 300, onError: (error) => crdtErrors.push(error) });
			stoppers.push(() => crdt.destroy());
			crdt.onMessage({ onUpdate() {}, onSyncRequest(declKey, topic, sv, from) { crdt.sendSyncReply(declKey, topic, DOC, from); }, onSyncReply() {} });

			await vi.waitFor(() => {
				expect(leaderErrors.length).toBeGreaterThan(0);
				expect(clockErrors.length).toBeGreaterThan(0);
				expect(crdtErrors.length).toBeGreaterThan(0);
			}, { timeout: 5000 });
			// A queued command may report the sanitized AUTH refusal as its cause.
			expect([...leaderErrors, ...clockErrors, ...crdtErrors].some(error =>
				[...reachable(error)].some(cause => /^WRONGPASS/.test(cause.message) && cause.command?.name === 'auth')
			)).toBe(true);
			for (const error of [...leaderErrors, ...clockErrors, ...crdtErrors, ...events]) expectHandedOn(error, []);

			const token = randomBytes(32).toString('hex');
			const sessions = createDistributedSession(client, {});
			expectHandedOn(await sessions.get(token).catch((e) => e), [token]);
			const replay = createReplay(client, {});
			stoppers.push(() => replay.destroy?.());
			const stored = await replay.publish({ publish() { return 0; } }, 'room', 'created', { body: RECORD }).catch((e) => e);
			expect(stored.code).toBe('REPLAY_STORAGE_FAILED');
			expectHandedOn(stored, [token]);
			crdt.relayUpdate('decl', 'doc-' + token, DOC);
			await sleep(400);
			const pending = await crdt.acquirePersist('doc-' + token).catch((e) => e);
			expect(pending.code).toBe('CRDT_RELAY_PENDING');
			expectHandedOn(pending, [token]);

			const output = printed.join('\n');
			expect(output).toContain('WRONGPASS');
			expect(output).not.toContain(WRONG);
		});

		it('a user disabled while connected: no rejection of the reconnect handshake holds the live password', async () => {
			for (const method of ['error', 'warn']) vi.spyOn(console, method).mockImplementation(() => {});
			await admin.redis.acl('SETUSER', LIVE_USER, 'on', '>' + PASSWORD, '~*', '&*', '+@all');
			const client = connect(LIVE_USER + ':' + PASSWORD);
			await vi.waitFor(() => expect(client.redis.status).toBe('ready'), { timeout: 5000 });
			const events = [];
			client.redis.on('error', (error) => events.push(error));
			const leaderErrors = [];
			const leader = createLeader(client, { leaseMs: 1500, renewMs: 300, onError: (error) => leaderErrors.push(error) });
			stoppers.push(() => leader.stop());
			const clockErrors = [];
			const sampler = createClockSkewSampler(client, { intervalMs: 300, samples: 1, onError: (error) => clockErrors.push(error) });
			stoppers.push(() => sampler.stop());

			// A command issued from the 'connect' listener arrives during the
			// reconnect handshake while AUTH is pending. The client holds it
			// until AUTH succeeds and rejects it locally on refusal rather than
			// writing it to the socket; the server's WRONGPASS reaches the error
			// listener without the password or command arguments.
			const probeRejections = [];
			const rejections = [];
			const probe = () => { client.redis.publish(PREFIX + 'chan', 'probe').catch((error) => probeRejections.push(error)); };
			client.redis.on('connect', probe);

			await admin.redis.acl('SETUSER', LIVE_USER, 'off');
			await admin.redis.client('KILL', 'USER', LIVE_USER);
			const until = Date.now() + 2500;
			while (Date.now() < until) {
				client.redis.publish(PREFIX + 'chan', 'x').catch((error) => rejections.push(error));
				client.redis.set(PREFIX + 'k', RECORD).catch((error) => rejections.push(error));
				await sleep(5);
			}
			client.redis.removeListener('connect', probe);

			// The reconnect handshake window was hit: every probe issued during
			// 'connect' was held and rejected locally rather than written to Redis.
			expect(probeRejections.length).toBeGreaterThan(0);
			for (const error of probeRejections) {
				expect(error).toBeInstanceOf(ConnectionError);
				expect(error).not.toBeInstanceOf(Redis.ReplyError);
			}
			expect(rejections.some((error) => error instanceof Redis.ReplyError && error.command?.name === 'publish')).toBe(false);
			expect(events.some((error) => error instanceof Redis.ReplyError && /^WRONGPASS/.test(error.message) && error.command?.name === 'auth')).toBe(true);
			for (const error of [...probeRejections, ...rejections, ...events, ...leaderErrors, ...clockErrors]) expectHandedOn(error, []);
		});
	});
});
