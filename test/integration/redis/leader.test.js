/**
 * Integration tests for redis/leader against a real Redis 7 server.
 *
 * The mock-based suite at test/redis/leader.test.js exhaustively covers
 * the surface; this file pins the wire-level invariants only a real
 * server can prove: actual Lua acquire with PX TTL and PTTL reporting, real
 * PEXPIRE sliding under renewal ticks, value-matched renew and clean-release
 * guards under genuine GET-then-mutate atomicity, early key-loss holdoff, and
 * cross-instance handoff via clean stop() or real TTL expiry.
 */
import { describe, it, expect, beforeAll, beforeEach, afterAll } from 'vitest';
import { createBackendClient, resetBackendKeys, isClusterBackend } from '../helpers/backend.js';
import { createLeader } from '../../../src/redis/leader.js';
import { createRedisClient } from '../../../src/redis/index.js';
import { outageProxy } from '../helpers/outage-proxy.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../../src/shared/runtime.js';

function wait(ms) {
	return new Promise((r) => setTimeout(r, ms));
}

async function waitFor(pred, { intervalMs = 10, timeoutMs = 3000 } = {}) {
	const deadline = Date.now() + timeoutMs;
	while (Date.now() < deadline) {
		if (await pred()) return;
		await wait(intervalMs);
	}
	throw new Error('waitFor: timed out');
}

describe('redis leader (integration)', () => {
	let client;

	beforeAll(() => {
		client = createBackendClient({
			keyPrefix: 'inttest-leader:'
		});
	});

	beforeEach(async () => {
		await resetBackendKeys(client);
	});

	afterAll(async () => {
		await client.quit();
	});

	describe('acquire (SET ... NX PX)', () => {
		it('writes the prefixed key with a real PX TTL', async () => {
			const l = createLeader(client, { leaseMs: 5000, renewMs: 1500 });
			await waitFor(async () => l.isLeader());

			const value = await client.redis.get(client.key('leader'));
			const pttl = await client.redis.pttl(client.key('leader'));

			expect(value).toBe(l.instanceId);
			expect(pttl).toBeGreaterThan(0);
			expect(pttl).toBeLessThanOrEqual(5000);

			await l.stop();
			expect(await client.redis.get(client.key('leader'))).toBe('');
			expect(await l.currentLeader()).toBe(null);
		});

		it('respects a custom key on the wire', async () => {
			const l = createLeader(client, { key: 'cron:nightly', leaseMs: 5000, renewMs: 1500 });
			await waitFor(async () => l.isLeader());

			expect(await client.redis.exists(client.key('cron:nightly'))).toBe(1);
			expect(await client.redis.exists(client.key('leader'))).toBe(0);

			await l.stop();
		});
	});

	describe('renewal slides PEXPIRE under real TTL', () => {
		// Runs on both backends. The lease is single-key (cluster-safe) and renewed
		// continuously, so PTTL never approaches expiry. The PTTL floor is widened on
		// the cluster (400ms vs 800ms): a renewal tick can be latency-delayed enough
		// for one sample to dip under the tight solo band even though the renewal is
		// working - the floor still proves the lease is sliding well clear of zero.
		it('PTTL stays close to leaseMs while the renewal tick runs', async () => {
			const l = createLeader(client, { leaseMs: 1500, renewMs: 200 });
			await waitFor(async () => l.isLeader());

			// Sample PTTL at three points spread across multiple renewals.
			// Without renewal, PTTL would monotonically decrease toward 0;
			// with renewal, every sample stays well clear of expiry.
			const samples = [];
			for (let i = 0; i < 5; i++) {
				await wait(250);
				samples.push(await client.redis.pttl(client.key('leader')));
			}

			const floor = isClusterBackend() ? 400 : 800;
			for (const pttl of samples) {
				expect(pttl).toBeGreaterThan(floor);
				expect(pttl).toBeLessThanOrEqual(1500);
			}

			await l.stop();
		});
	});

	describe('cross-instance handoff', () => {
		const options = { instanceId: 'host:1:abcdef0123456789', leaseMs: 600, renewMs: 80 };
		it('hands off on the very next renewal with equal labels and repeated simulation bytes', async () => {
			const ticks = new Set();
			const workers = [];
			let now = 0;
			setRuntimeEnv({
				clock: { monotonic: () => now },
				rng: { bytes: n => new Uint8Array(n) },
				timers: {
					setInterval(fn, ms) { expect(ms).toBe(options.renewMs); ticks.add(fn); return fn; },
					clearInterval(fn) { ticks.delete(fn); }
				}
			});
			try {
				workers.push(createLeader(client, options));
				await waitFor(() => workers[0].isLeader());
				workers.push(createLeader(client, options));
				expect(await workers[1].currentLeader()).toBe(options.instanceId);
				await wait(0);
				expect(workers[1].isLeader()).toBe(false);
				await workers[0].stop();
				expect(await workers[1].currentLeader()).toBeNull();
				now += options.renewMs;
				for (const tick of ticks) tick();
				await waitFor(() => workers[1].isLeader());
				expect(await workers[1].currentLeader()).toBe(options.instanceId);
			} finally {
				resetRuntimeEnv();
				await Promise.all(workers.map(w => w.stop()));
			}
		});

		it('reports a key of the wrong type during acquisition', async () => {
			await client.redis.hset(client.key('leader'), 'busy', '1');
			const errors = [];
			const worker = createLeader(client, { ...options, onError: e => errors.push(e) });
			try {
				await waitFor(() => errors.length > 0);
				expect(errors[0].message).toContain('WRONGTYPE');
				expect(worker.isLeader()).toBe(false);
			} finally { await worker.stop(); }
		});

		it.skipIf(isClusterBackend())('recognizes its lease when ioredis resends an unanswered acquire', async () => {
			const warm = createLeader(client, options);
			await warm.stop();
			const proxy = await outageProxy(client.redis.options);
			const other = createRedisClient({
				url: `redis://${proxy.host}:${proxy.port}`, keyPrefix: 'inttest-leader:', autoShutdown: false,
				options: { autoResendUnfulfilledCommands: true, retryStrategy: () => 50 }
			});
			let worker;
			try {
				await waitFor(() => other.redis.status === 'ready');
				proxy.loseRepliesTo(client.key('leader'));
				worker = createLeader(other, { ...options, leaseMs: 30000, renewMs: 10000 });
				await waitFor(async () => proxy.lost && await client.redis.exists(client.key('leader')));
				proxy.loseRepliesTo(null);
				await waitFor(() => worker.isLeader());
				expect(proxy.lost).toBe(1);
				await worker.stop();
				expect(await client.redis.get(client.key('leader'))).toBe('');
			} finally {
				await worker?.stop();
				await other.quit();
				await proxy.down();
			}
		});

		async function expectOneLeader(workers) {
			const until = Date.now() + 3 * options.leaseMs;
			do {
				expect(workers.filter(w => w.isLeader())).toEqual([workers[0]]);
				await wait(15);
			} while (Date.now() < until);
		}

		it.each([2, 5])('elects one of %i workers that share a diagnostic id', async count => {
			const workers = [createLeader(client, options)];
			try {
				await waitFor(() => workers[0].isLeader());
				const value = await client.redis.get(client.key('leader'));
				while (workers.length < count) workers.push(createLeader(client, options));
				await expectOneLeader(workers);
				for (const worker of workers) {
					expect(worker.instanceId).toBe(options.instanceId);
					expect(await worker.currentLeader()).toBe(options.instanceId);
				}
				if (count > 2) {
					await workers.pop().stop();
					expect(await client.redis.get(client.key('leader'))).toBe(value);
				}
				await workers[0].stop();
				await waitFor(() => workers.some(w => w.isLeader()));
				expect(workers.filter(w => w.isLeader())).toHaveLength(1);
				expect(await client.redis.get(client.key('leader'))).not.toBe(value);
			} finally { await Promise.all(workers.map(w => w.stop())); }
		});

		it.skipIf(isClusterBackend()).each(['unsent', 'unanswered'])('does not inherit a sibling lease after an %s acquire', async mode => {
			const proxy = await outageProxy(client.redis.options);
			const other = createRedisClient({
				url: `redis://${proxy.host}:${proxy.port}`, keyPrefix: 'inttest-leader:', autoShutdown: false,
				options: { retryStrategy: () => null, enableOfflineQueue: false }
			});
			const workers = [createLeader(client, options)];
			try {
				await waitFor(() => workers[0].isLeader() && other.redis.status === 'ready');
				if (mode === 'unsent') {
					other.redis.disconnect();
					await waitFor(() => other.redis.status === 'end');
				} else proxy.loseRepliesTo(client.key('leader'));
				const errors = [];
				workers.push(createLeader(other, { ...options, onError: error => errors.push(error) }));
				await waitFor(() => errors.length > 0);
				expect(proxy.lost).toBe(mode === 'unsent' ? 0 : 1);
				proxy.loseRepliesTo(null);
				await other.redis.connect();
				await expectOneLeader(workers);
				await workers[1].stop();
				expect(await workers[0].currentLeader()).toBe(options.instanceId);
			} finally {
				await Promise.all(workers.map(w => w.stop()));
				await other.quit();
				await proxy.down();
			}
		});

		it('a sibling on a separate ioredis connection takes over after the leader stops', async () => {
			const clientA = createBackendClient({ keyPrefix: 'inttest-leader:' });
			const clientB = createBackendClient({ keyPrefix: 'inttest-leader:' });
			try {
				const a = createLeader(clientA, { instanceId: 'a', leaseMs: 1500, renewMs: 200 });
				const b = createLeader(clientB, { instanceId: 'b', leaseMs: 1500, renewMs: 200 });

				await waitFor(async () => a.isLeader() || b.isLeader());

				const winner = a.isLeader() ? a : b;
				const loser = winner === a ? b : a;
				expect(loser.isLeader()).toBe(false);

				await winner.stop();

				// Loser's next acquire tick (within renewMs) should win,
				// because stop() released the key.
				await waitFor(async () => loser.isLeader(), { timeoutMs: 1500 });
				expect(loser.isLeader()).toBe(true);

				await loser.stop();
			} finally {
				await Promise.all([clientA.quit(), clientB.quit()]);
			}
		});

		it('never has two leaders after Redis loses the lease key', async () => {
			const clientB = createBackendClient({ keyPrefix: 'inttest-leader:' });
			const leaseMs = 1500;
			const a = createLeader(client, { instanceId: 'host', leaseMs, renewMs: 500 });
			let b;
			try {
				await waitFor(() => a.isLeader());
				// The follower looks far more often, so it finds the missing key first.
				b = createLeader(clientB, { instanceId: 'host', leaseMs, renewMs: 50 });
				await wait(200);
				expect(b.isLeader()).toBe(false);
				// Right after a renewal, so that the leader stays unaware for longest.
				await waitFor(async () => await client.redis.pttl(client.key('leader')) > leaseMs - 60, { intervalMs: 5 });
				const old = await client.redis.get(client.key('leader'));
				await client.redis.del(client.key('leader'));
				const lostAt = performance.now();
				await waitFor(async () => ![null, old].includes(await client.redis.get(client.key('leader'))), { intervalMs: 5 });
				expect(a.isLeader()).toBe(true);
				await waitFor(() => {
					expect(a.isLeader() && b.isLeader()).toBe(false);
					return b.isLeader();
				}, { intervalMs: 2, timeoutMs: 3 * leaseMs });
				expect(performance.now() - lostAt).toBeGreaterThanOrEqual(leaseMs - 5);
			} finally {
				await Promise.all([a.stop(), b?.stop()]);
				await clientB.quit();
			}
		});

		it('a sibling takes over via real TTL expiry when the leader cannot release', async () => {
			const clientA = createBackendClient({ keyPrefix: 'inttest-leader:' });
			const clientB = createBackendClient({ keyPrefix: 'inttest-leader:' });
			try {
				// Short lease so the test doesn't wait long for expiry.
				const a = createLeader(clientA, { instanceId: 'a', leaseMs: 600, renewMs: 200 });
				const b = createLeader(clientB, { instanceId: 'b', leaseMs: 600, renewMs: 200 });

				await waitFor(async () => a.isLeader() || b.isLeader());
				const winner = a.isLeader() ? a : b;
				const loser = winner === a ? b : a;

				// Quit the winner's redis connection without calling stop().
				// The renewal eval will fail; the lease will expire on its
				// own after leaseMs.
				await (winner === a ? clientA.quit() : clientB.quit());

				// Wait for the lease to expire server-side, then verify
				// the loser acquires.
				await waitFor(async () => loser.isLeader(), { timeoutMs: 2500 });
				expect(loser.isLeader()).toBe(true);

				await loser.stop();
			} finally {
				try { await clientA.quit(); } catch { /* already quit */ }
				try { await clientB.quit(); } catch { /* already quit */ }
			}
		});
	});

	describe('release script', () => {
		it('stop() does not touch the key if a sibling has taken over', async () => {
			const clientA = createBackendClient({ keyPrefix: 'inttest-leader:' });
			const clientB = createBackendClient({ keyPrefix: 'inttest-leader:' });
			try {
				const a = createLeader(clientA, { instanceId: 'a', leaseMs: 5000, renewMs: 1000 });
				await waitFor(async () => a.isLeader());

				// Manually overwrite the key with b's identity to simulate
				// a takeover that a hasn't observed yet.
				await client.redis.set(client.key('leader'), 'b', 'PX', 5000);

				// a still thinks it's leader; stop() should not delete b's
				// lease because the compare guard fails.
				await a.stop();

				expect(await client.redis.get(client.key('leader'))).toBe('b');
			} finally {
				await Promise.all([clientA.quit(), clientB.quit()]);
			}
		});
	});

	describe('currentLeader()', () => {
		it('returns the live owner identity', async () => {
			const l = createLeader(client, { instanceId: 'observer', leaseMs: 5000, renewMs: 1500 });
			await waitFor(async () => l.isLeader());

			expect(await l.currentLeader()).toBe('observer');

			await l.stop();
			expect(await l.currentLeader()).toBe(null);
		});
	});
});
