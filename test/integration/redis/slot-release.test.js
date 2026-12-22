import { randomUUID } from 'node:crypto';
import { setTimeout as wait } from 'node:timers/promises';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createRedisClient } from '../../../src/redis/index.js';
import { createDistributedLock } from '../../../src/redis/lock.js';
import { createIdempotencyStore } from '../../../src/redis/idempotency.js';
import { keySlot } from '../../../src/shared/cluster.js';
import { setOperationalEventSink } from '../../../src/shared/diagnostic.js';
import { createBackendClient, isClusterBackend, resetBackendKeys } from '../helpers/backend.js';
import { outageProxy } from '../helpers/outage-proxy.js';
import { freed, slotRelease } from '../helpers/slot-release.js';

let admin, client, proxy, store, reader, lock, other, stop, natMap, node;

// The hash tag keeps every key of a test on one server, the one behind the proxy.
async function serverOf(admin) {
	if (!isClusterBackend()) return admin.redis.options;
	await admin.redis.ping();
	natMap = JSON.parse(process.env.INTEGRATION_REDIS_CLUSTER_NAT_MAP);
	node = admin.redis.slots[keySlot(admin.keyPrefix)][0];
	return Object.values(natMap).find(target => target.host + ':' + target.port === node) ?? natMap[node];
}

beforeEach(async () => {
	stop = setOperationalEventSink(() => {});
	const keyPrefix = 'release:{' + randomUUID() + '}:';
	admin = createBackendClient({ keyPrefix });
	const { host, port } = await serverOf(admin);
	proxy = await outageProxy({ host, port });
	client = createRedisClient({ url: 'redis://127.0.0.1:' + proxy.port, keyPrefix, autoShutdown: false });
	await client.redis.ping();
	store = createIdempotencyStore(client);
	reader = createIdempotencyStore(admin);
	lock = createDistributedLock(client);
	other = createDistributedLock(admin, { maxWaitMs: 2000, retryDelayMs: 20 });
});

afterEach(async () => {
	await client.quit();
	await proxy.down();
	await resetBackendKeys(admin);
	await admin.quit();
	stop();
});

slotRelease(() => ({ store, reader, proxy }));

it('frees a slot whose owner could not be recorded, and keeps the erasure registration', async () => {
	proxy.loseRepliesTo('\r\narm\r\n');
	await expect(store.acquire('indexed', 60, { user: 'one' })).rejects.toThrow();
	expect(proxy.lost).toBe(1);
	proxy.restore();
	const token = await admin.redis.get(admin.key('idem:indexed'));
	expect(token).toMatch(/^__idem_pending__:/);
	await freed(reader, 'indexed');
	expect(await admin.redis.hget(admin.key('idem:byuser:v2\0\0one'), token)).toBe('a' + admin.key('idem:indexed'));
});

describe('withLock()', () => {
	it.each(['SET', 'INCR'])('frees the key after a lost %s reply', async command => {
		const run = vi.fn();
		proxy.loseRepliesTo(command === 'SET' ? 'lock:lost' : 'lock-fences:');
		await expect(lock.withLock('lost', run, { fence: command === 'INCR' })).rejects.toMatchObject({ code: 'CONNECTION_FAILED' });
		expect(proxy.lost).toBe(1);
		expect(run).not.toHaveBeenCalled();
		expect(await admin.redis.pttl(admin.key('lock:lost'))).toBeGreaterThan(2000);
		proxy.restore();
		expect(await other.withLock('lost', () => 'next')).toBe('next');
	});

	it('returns while offline and frees the key once the connection is back', async () => {
		const start = await lock.withLock('cut', async () => {
			const closed = new Promise(resolve => client.redis.once('close', resolve));
			proxy.cut();
			await closed;
			return performance.now();
		});
		expect(performance.now() - start).toBeLessThan(500);
		await wait(1000);
		expect(await admin.redis.pttl(admin.key('lock:cut'))).toBeGreaterThan(2000);
		proxy.restore();
		expect(await other.withLock('cut', () => performance.now() - start - 1000)).toBeLessThan(2000);
	});

	it('keeps the error of the callback and never frees a key of the next holder', async () => {
		const failure = new Error('work failed');
		await expect(lock.withLock('replaced', () => { proxy.cut(); throw failure; })).rejects.toBe(failure);
		await admin.redis.del(admin.key('lock:replaced'));
		await other.withLock('replaced', async signal => {
			proxy.restore();
			await vi.waitFor(() => expect(client.redis.status).toBe('ready'), { timeout: 3000 });
			await wait(1500);
			expect(signal.aborted).toBe(false);
			expect(await admin.redis.exists(admin.key('lock:replaced'))).toBe(1);
		});
	});

	it('frees the key when the lease ran out after an unanswered renewal', async () => {
		const holder = createDistributedLock(client, { heartbeatMs: 900, defaultTtlMs: 2400 });
		await expect(holder.withLock('renewed', signal => {
			proxy.loseRepliesTo('lock:renewed');
			return new Promise(resolve => signal.addEventListener('abort', resolve));
		})).rejects.toMatchObject({ code: 'LOCK_LOST' });
		const left = await admin.redis.pttl(admin.key('lock:renewed'));
		expect(left).toBeGreaterThan(900);
		proxy.restore();
		const start = performance.now();
		await other.withLock('renewed', () => expect(performance.now() - start).toBeLessThan(left - 100));
	});
});

// A Cluster sends an unanswered command again after a reconnect.
describe.runIf(isClusterBackend())('a repeated command', () => {
	let writer;
	beforeEach(async () => {
		const through = Object.fromEntries(Object.entries(natMap).map(([address, target]) =>
			[address, target.host + ':' + target.port === node ? { host: '127.0.0.1', port: proxy.port } : target]));
		writer = createBackendClient({ keyPrefix: admin.keyPrefix, options: { natMap: through } });
		await writer.redis.get(writer.key('warm-up'));
	});
	afterEach(() => writer.redis.disconnect());

	it.each([0, 5000])('still takes the lock it already holds, waiting up to %i ms', async maxWaitMs => {
		proxy.loseOneReplyTo('lock:again');
		const locks = createDistributedLock(writer, { maxWaitMs });
		expect(await locks.withLock('again', () => 'ran')).toBe('ran');
		expect(proxy.lost).toBe(1);
		await other.withLock('again', () => expect(locks.withLock('again', () => {}, { maxWaitMs: 0 })).rejects.toMatchObject({ code: 'LOCK_ACQUIRE_TIMEOUT' }));
	});

	it.each([undefined, { user: 'one' }])('still takes the slot it already holds, owner %j', async meta => {
		proxy.loseOneReplyTo('\r\n__idem_pending__\r\n');
		const slot = await createIdempotencyStore(writer).acquire('again', 60, meta);
		expect(proxy.lost).toBe(1);
		expect(slot.acquired).toBe(true);
		expect((await reader.acquire('again')).pending).toBe(true);
		await slot.commit('done');
		expect((await reader.acquire('again')).result).toBe('done');
	});
});
