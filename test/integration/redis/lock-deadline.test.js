import { setTimeout as wait } from 'node:timers/promises';
import { afterAll, beforeAll, beforeEach, expect, it, vi } from 'vitest';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { waitRedisMs } from '../helpers/backend-clock.js';
import { createDistributedLock, LockLostError } from '../../../src/redis/lock.js';
let client, observer;
beforeAll(() => { client = createBackendClient({ keyPrefix: 'inttest-lock-deadline:' }); observer = createBackendClient({ keyPrefix: 'inttest-lock-deadline:' }); });
beforeEach(async () => { await resetBackendKeys(client); });
afterAll(async () => { await Promise.all([client.quit(), observer.quit()]); });

// Hold back actual Redis replies while commands continue to reach the server.
function pauseReplies(redis) {
	const sockets = typeof redis.nodes === 'function' ? redis.nodes('master').map(node => node.stream) : [redis.stream];
	for (const socket of sockets) socket.pause();
	return {
		pending: () => sockets.some(socket => socket.readableLength > 0),
		resume: () => { for (const socket of sockets) socket.resume(); }
	};
}

it('observes a pending takeover verdict even when it arrives in the drift margin', async () => {
	const key = client.key('lock:pending');
	const ttlMs = 2000;
	const lock = createDistributedLock(client, { defaultTtlMs: ttlMs, heartbeatMs: 200 });
	let replies, signal, resume, resumedAt;
	await observer.redis.get(key);
	const start = performance.now();
	try {
		const held = lock.withLock('pending', async current => {
			signal = current;
			expect(await observer.redis.set(key, 'successor', 'XX')).toBe('OK');
			replies = pauseReplies(client.redis);
			// Redis has replied to the compare-and-renew before the callback
			// finishes. Deliver that reply after the active holder deadline.
			await vi.waitFor(() => expect(replies.pending()).toBe(true));
			resume = setTimeout(() => {
				resumedAt = performance.now() - start;
				replies.resume();
			}, ttlMs * 0.97 - (performance.now() - start));
			return 'done';
		});
		await expect(held).rejects.toBeInstanceOf(LockLostError);
		expect(resumedAt).toBeGreaterThan(ttlMs * 0.94);
		expect(resumedAt).toBeLessThan(ttlMs);
		expect(signal.reason).toBeInstanceOf(LockLostError);
		expect(await observer.redis.get(key)).toBe('successor');
	} finally {
		clearTimeout(resume);
		replies?.resume();
	}
});

it('refreshes the Redis TTL in time after a slow acquisition reply', async () => {
	const key = client.key('lock:slow');
	const lock = createDistributedLock(client, { defaultTtlMs: 1000 });
	await client.redis.get(key);
	await observer.redis.get(key);
	const replies = pauseReplies(client.redis);
	const start = performance.now();
	const resume = setTimeout(replies.resume, 580);
	try {
		await expect(lock.withLock('slow', async signal => {
			expect(performance.now() - start).toBeGreaterThan(550);
			const owner = await observer.redis.get(key);
			expect(owner).not.toBeNull();
			// PEXPIRE invalidates WATCH. A jump on the server clock alone
			// can change PTTL, but cannot renew the same owner's key.
			await observer.redis.watch(key);
			await wait(250);
			expect(await observer.redis.multi().get(key).exec()).toBeNull();
			await wait(300);
			expect(await observer.redis.get(key)).toBe(owner);
			expect(signal.aborted).toBe(false);
			return 'done';
		})).resolves.toBe('done');
	} finally {
		clearTimeout(resume);
		replies.resume();
	}
});

it('rejects partitioned work after Redis expires its lease and admits a successor', async () => {
	const send = client.redis.sendCommand; let partitioned = false, signal;
	client.redis.sendCommand = function(command, ...args) {
		if (partitioned && /^(eval|evalsha)$/i.test(command.name)) return Promise.reject(new Error('isolated command partition'));
		return send.call(this, command, ...args);
	};
	const lock = createDistributedLock(client, { defaultTtlMs: 600, heartbeatMs: 80 });
	try {
		await expect(lock.withLock('partition', async current => {
			signal = current; partitioned = true;
			await waitRedisMs(observer, 1000);
			expect(await observer.redis.set(observer.key('lock:partition'), 'successor', 'NX', 'PX', 5000)).toBe('OK');
			return 'done';
		})).rejects.toBeInstanceOf(LockLostError);
		expect(signal.aborted).toBe(true);
		expect(await observer.redis.get(observer.key('lock:partition'))).toBe('successor');
	} finally { client.redis.sendCommand = send; }
});

it('rejects a stale acquisition reply without running work or deleting a successor', async () => {
	const set = client.redis.set; let ran = false;
	client.redis.set = async function(...args) {
		const result = await set.apply(this, args); await waitRedisMs(observer, 800);
		expect(await observer.redis.set(observer.key('lock:stale'), 'successor', 'NX', 'PX', 5000)).toBe('OK');
		return result;
	};
	try {
		const lock = createDistributedLock(client, { defaultTtlMs: 400 });
		await expect(lock.withLock('stale', () => { ran = true; })).rejects.toBeInstanceOf(LockLostError);
		expect(ran).toBe(false); expect(await observer.redis.get(observer.key('lock:stale'))).toBe('successor');
	} finally { client.redis.set = set; }
});
