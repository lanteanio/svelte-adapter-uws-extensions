import { afterEach, beforeEach, expect, it } from 'vitest';
import { createIdempotencyStore as createPgStore } from '../../src/postgres/idempotency.js';
import { createIdempotencyStore } from '../../src/redis/idempotency.js';
import { createDistributedLock } from '../../src/redis/lock.js';
import { MAX_PENDING_RELEASES } from '../../src/shared/caps.js';
import { retryRelease } from '../../src/shared/retry-release.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';

const client = { redis: { status: 'reconnecting' } };
let now, timers;

beforeEach(() => {
	now = 0;
	timers = [];
	setRuntimeEnv({
		clock: { monotonicNow: () => now },
		timers: {
			set(fn, ms) {
				const timer = { fn, ms, at: now + ms, ref: true, unref() { this.ref = false; } };
				timers.push(timer);
				return timer;
			}
		}
	});
});
afterEach(resetRuntimeEnv);

// Run the next due timers and let their releases settle.
async function next() {
	now = Math.min(...timers.map(timer => timer.at));
	const due = timers.filter(timer => timer.at <= now);
	timers = timers.filter(timer => timer.at > now);
	for (const timer of due) timer.fn();
	await new Promise(resolve => setImmediate(resolve));
}

it('asks again at growing intervals until the server answers', async () => {
	const calls = [];
	retryRelease(client, async (key, token) => {
		calls.push([now, key, token]);
		if (calls.length < 8) throw new Error('offline');
		return 0;
	}, 'key', 'token', 60_000);
	while (timers.length) {
		expect(timers[0].ref).toBe(false);
		await next();
	}
	expect(calls.map(([at]) => at)).toEqual([250, 750, 1750, 3750, 7750, 12750, 17750, 22750]);
	expect(calls[0].slice(1)).toEqual(['key', 'token']);
});

it('stops when the key has expired', async () => {
	let calls = 0;
	retryRelease(client, async () => { calls++; throw new Error('offline'); }, 'key', 'token', 1000);
	while (timers.length) await next();
	expect(calls).toBe(2);
	expect(now).toBe(750);
	retryRelease(client, async () => { calls++; }, 'key', 'token', 250);
	expect(timers).toHaveLength(0);
});

it.each(['redis', 'pool'])('stops once the %s client was closed', async kind => {
	const closing = { redis: { status: 'reconnecting' }, pool: { ended: false } };
	let calls = 0;
	retryRelease(closing, async () => {
		if (++calls === 2) Object.assign(closing[kind], { status: 'end', ended: true });
		throw new Error('offline');
	}, 'key', 'token', 60_000);
	while (timers.length) await next();
	expect(calls).toBe(2);
});

it('limits the waiting releases, also while their replies are due', async () => {
	const replies = [];
	const release = () => new Promise((resolve, reject) => replies.push({ resolve, reject }));
	for (let i = 0; i < 5000; i++) retryRelease(client, release, 'key-' + i, 'token', 10_000);
	expect(timers).toHaveLength(MAX_PENDING_RELEASES);
	await next();
	expect(replies).toHaveLength(MAX_PENDING_RELEASES);
	retryRelease(client, release, 'one more', 'token', 10_000);
	expect(timers).toHaveLength(0);
	replies.shift().resolve(1);
	replies.shift().reject(new Error('offline'));
	await new Promise(resolve => setImmediate(resolve));
	expect(timers.map(timer => timer.ms)).toEqual([500]);
	retryRelease(client, release, 'one more', 'token', 10_000);
	retryRelease(client, release, 'too many', 'token', 10_000);
	expect(timers.map(timer => timer.ms)).toEqual([500, 250]);
	for (const reply of replies.splice(0)) reply.resolve(0);
	await next();
	await next();
	for (const reply of replies.splice(0)) reply.resolve(0);
});

// A long outage refuses every call. Those must not crowd out the releases that are due.
it.each([['reconnecting', 0], ['ready', 2]])('leaves work for later when a command fails on a %s Redis client: %i releases', async (status, waiting) => {
	const fail = async () => { throw new Error('closed'); };
	const redis = { status, set: fail, defineCommand(name) { this[name] = fail; } };
	const online = { redis, key: key => key };
	await expect(createDistributedLock(online).withLock('key', () => {})).rejects.toThrow('closed');
	await expect(createIdempotencyStore(online).acquire('key')).rejects.toThrow('closed');
	expect(timers).toHaveLength(waiting);
	now = Infinity;
	for (const timer of timers) timer.fn();
	await new Promise(resolve => setImmediate(resolve));
});

it.each([
	['no connection was free', 0, false, new Error('timeout exceeded when trying to connect')],
	['PostgreSQL refused it', 0, true, Object.assign(new Error('permission denied'), { severity: 'ERROR', code: '42501' })],
	['its reply was lost', 1, true, new Error('Connection terminated unexpectedly')]
])('leaves work for later when an insert fails because %s: %i releases', async (_, waiting, sent, error) => {
	const pg = { async query(statement) {
		if (sent) void statement.values;
		throw error;
	} };
	const store = createPgStore(pg, { autoMigrate: false, cleanupInterval: 0 });
	await expect(store.acquire('key')).rejects.toBe(error);
	expect(timers).toHaveLength(waiting);
	now = Infinity;
	for (const timer of timers) timer.fn();
	await new Promise(resolve => setImmediate(resolve));
	store.destroy();
});
