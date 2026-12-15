import { it, expect, vi } from 'vitest';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { waitRedisMs } from '../helpers/backend-clock.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { createLeader } from '../../../src/redis/leader.js';
import { createDistributedLock } from '../../../src/redis/lock.js';
import { createDistributedSession } from '../../../src/redis/session.js';

it('keeps leases exclusive and persists disconnects while a different store has tripped the breaker', async () => {
	const keyPrefix = 'inttest-breaker-owned:';
	const client = createBackendClient({ keyPrefix });
	const peer = createBackendClient({ keyPrefix });
	const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60_000 });
	let leader;
	try {
		await resetBackendKeys(client);
		const store = createDistributedSession(client, { breaker, identify: ctx => ctx.token });
		const hooks = store.withHooks();
		const token = await store.create({ count: 0 });
		const data = await hooks.upgrade({ token });
		const ws = { getUserData: () => data };
		store.of(ws).count++;

		const leaseMs = 2_000;
		leader = createLeader(client, { breaker, leaseMs, renewMs: 250 });
		await vi.waitFor(() => expect(leader.isLeader()).toBe(true), { timeout: 5000 });
		const lock = createDistributedLock(client, { breaker, defaultTtlMs: leaseMs, heartbeatMs: 250 });
		const rival = createDistributedLock(peer, { maxWaitMs: 0 });
		await lock.withLock('item', async signal => {
			// A real command failure while both connections still answer.
			const other = createDistributedSession(client, { breaker, keyPrefix: 'other:' });
			await client.redis.hset(client.key('other:invalid'), 'key', 'value');
			await expect(other.get('invalid')).rejects.toThrow();
			expect(breaker.state).toBe('broken');
			const verdicts = ['guard', 'success', 'failure'].map(op => vi.spyOn(breaker, op));

			await hooks.close(ws, {});
			expect(JSON.parse(await peer.redis.get(peer.key('sess:' + token))).d.count).toBe(1);
			await waitRedisMs(peer, leaseMs * 2);
			expect(leader.isLeader()).toBe(true);
			expect(await peer.redis.get(leader.key)).toBe(leader.instanceId);
			expect(signal.aborted).toBe(false);
			await expect(rival.withLock('item', vi.fn())).rejects.toMatchObject({ name: 'LockAcquireTimeoutError' });
			for (const verdict of verdicts) expect(verdict).not.toHaveBeenCalled();
		});
		expect(await peer.redis.get(peer.key('lock:item'))).toBeNull();
		expect(breaker.state).toBe('broken');
		const reconnected = await hooks.upgrade({ token });
		expect(store.of({ getUserData: () => reconnected })).toMatchObject({ count: 1 });
		expect(await store.delete(token)).toBe(true);
		expect(await peer.redis.exists(peer.key('sess:' + token))).toBe(0);
		expect(breaker.state).toBe('broken');
	} finally {
		await leader?.stop();
		breaker.destroy();
		vi.restoreAllMocks();
		await Promise.all([client.quit(), peer.quit()]);
	}
}, 60_000);
