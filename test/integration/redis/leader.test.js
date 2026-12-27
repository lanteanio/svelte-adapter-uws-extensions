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
import { describe, it, expect, beforeAll, beforeEach, afterAll, afterEach, vi } from 'vitest';
import { createBackendClient, resetBackendKeys, isClusterBackend } from '../helpers/backend.js';
import { createLeader } from '../../../src/redis/leader.js';
import { mkdtemp, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { rollup } from 'rollup';
import { createRedisClient, createRedisClusterClient } from '../../../src/redis/index.js';
import { clusterClient } from '../helpers/cluster-client.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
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

	describe('release when the client quits', () => {
		const slow = { leaseMs: 30_000, renewMs: 10_000 };
		const opened = [];
		const open = ({ autoShutdown = false, url = process.env.INTEGRATION_REDIS_URL, options } = {}) => {
			const { keyPrefix } = client;
			const own = isClusterBackend()
				? createRedisClusterClient(clusterClient(options), { keyPrefix, autoShutdown })
				: createRedisClient({ url, keyPrefix, autoShutdown, options });
			opened.push(own);
			return own;
		};
		const sent = (own) => vi.spyOn(own.redis, 'sendCommand').mock;
		const scripts = (mock) => mock.calls.filter(([{ name }]) => name === 'eval' || name === 'evalsha').length;
		const lease = (leader) => client.redis.get(leader.key);

		afterEach(async () => {
			for (const own of opened.splice(0)) await own.quit();
		});

		it('hands over on sveltekit:shutdown when the app kept only isLeader', async () => {
			const own = open({ autoShutdown: true });
			const isLeader = createLeader(own, slow).isLeader;
			await waitFor(isLeader);
			const next = createLeader(client, { ...slow, renewMs: 200 });
			try {
				await next.currentLeader();
				process.emit('sveltekit:shutdown');
				await own.quit();
				expect(isLeader()).toBe(false);
				expect(await lease(next)).not.toBeNull();
				await waitFor(next.isLeader, { timeoutMs: 2000 });
			} finally { await next.stop(); }
		});

		it('releases every leader, one that is still acquiring and one created during quit()', async () => {
			const own = open();
			const first = createLeader(own, { ...slow, key: 'first' });
			const second = createLeader(own, { ...slow, key: 'second' });
			await waitFor(() => first.isLeader() && second.isLeader());
			const acquiring = createLeader(own, { ...slow, key: 'acquiring' });
			const quitting = own.quit();
			const late = createLeader(own, { ...slow, key: 'late' });
			await quitting;
			await expect.poll(() => own.redis.status).toBe('end');
			for (const leader of [first, second, acquiring]) expect(await lease(leader)).toBe('');
			expect(await lease(late) || '').toBe('');
			for (const leader of [first, second, acquiring, late]) expect(leader.isLeader()).toBe(false);
		});

		it('leaves no lease of a leader created right after quit() of a client without one', async () => {
			const own = open();
			await own.redis.ping();
			const quitting = own.quit();
			const late = createLeader(own, slow);
			await quitting;
			expect(await lease(late) || '').toBe('');
			await late.stop();
		});

		it('leaves the lease of a successor alone', async () => {
			const own = open();
			const leader = createLeader(own, slow);
			await waitFor(leader.isLeader);
			await client.redis.set(leader.key, 'successor', 'PX', 30_000);
			await own.quit();
			expect(await lease(leader)).toBe('successor');
		});

		it('releases once when the app stops the leader before or after quit()', async () => {
			const before = open();
			const stopped = createLeader(before, { ...slow, key: 'before' });
			await waitFor(stopped.isLeader);
			const beforeQuit = sent(before);
			const stopping = stopped.stop();
			await before.quit();
			await stopping;
			expect(scripts(beforeQuit)).toBe(1);
			expect(await lease(stopped)).toBe('');

			const after = open();
			const leader = createLeader(after, { ...slow, key: 'after' });
			await waitFor(leader.isLeader);
			const duringQuit = sent(after);
			await after.quit();
			await leader.stop();
			expect(scripts(duringQuit)).toBe(1);
			expect(await lease(leader)).toBe('');
		});

		it('releases through a wrapper of the client and while the circuit is open', async () => {
			const own = open();
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60_000 });
			const leader = createLeader({ ...own, key: (k) => own.key('tenant:' + k) }, { ...slow, breaker });
			await waitFor(leader.isLeader);
			breaker.failure(new Error('down'));
			expect(breaker.state).toBe('broken');
			await own.quit();
			breaker.destroy();
			expect(await lease(leader)).toBe('');
		});

		it('releases next to commands of an automatic pipeline that is already open', async () => {
			const own = open({ options: { enableAutoPipelining: true } });
			const leader = createLeader(own, slow);
			await waitFor(leader.isLeader);
			const reads = [own.redis.get(leader.key), own.redis.get(own.key('missing'))];
			await own.quit();
			expect(await Promise.all(reads)).toEqual([expect.stringContaining(leader.instanceId), null]);
			expect(await lease(leader)).toBe('');
		});

		it('releases a leader on a duplicate of the client', async () => {
			const own = open();
			const leader = createLeader({ ...own, redis: own.duplicate() }, slow);
			await waitFor(leader.isLeader);
			await own.quit();
			expect(await lease(leader)).toBe('');
		});

		it('gives a running command of the application time, but no more than five seconds', async () => {
			const own = open();
			const leader = createLeader(own, slow);
			await waitFor(leader.isLeader);
			const deadlines = { commandTimeout: undefined, socketTimeout: undefined };
			const queue = own.duplicate(isClusterBackend() ? { redisOptions: deadlines } : deadlines);
			const stuck = own.duplicate(isClusterBackend() ? { redisOptions: deadlines } : deadlines);
			// On a Cluster each key has its node, and quit() drops what still waits for a connection.
			await Promise.all([queue.exists(own.key('jobs')), stuck.exists(own.key('nothing'))]);
			const job = queue.blpop(own.key('jobs'), 0);
			const never = stuck.blpop(own.key('nothing'), 0).catch((error) => error);
			const started = Date.now();
			const quitting = own.quit();
			await waitFor(async () => (await lease(leader)) === '', { timeoutMs: 1000 });
			await wait(2000);
			await client.redis.rpush(client.key('jobs'), 'one');
			expect(await job).toEqual([client.key('jobs'), 'one']);
			await quitting;
			expect(Date.now() - started).toBeGreaterThan(4900);
			expect(Date.now() - started).toBeLessThan(6000);
			expect(await never).toBeInstanceOf(Error);
		}, 10_000);

		it.skipIf(isClusterBackend())('does not wait for a Redis that is gone, or was never there', async () => {
			const proxy = await outageProxy(client.redis.options);
			const url = `redis://${proxy.host}:${proxy.port}`;
			const own = open({ url });
			const leader = createLeader(own, slow);
			await waitFor(leader.isLeader);
			await proxy.down();
			let started = Date.now();
			await own.quit();
			expect(Date.now() - started).toBeLessThan(1000);
			expect(await client.redis.pttl(leader.key)).toBeGreaterThan(1000);

			const never = open({ url });
			createLeader(never, slow);
			started = Date.now();
			await never.quit();
			expect(Date.now() - started).toBeLessThan(1000);
		});

		it('ends after five seconds when Redis stops answering and the app switched the deadlines off', async () => {
			const deadlines = { commandTimeout: undefined, socketTimeout: undefined };
			const own = open({ options: isClusterBackend() ? { redisOptions: deadlines } : deadlines });
			const leader = createLeader(own, slow);
			const subscriber = own.duplicate();
			await subscriber.ping();
			await waitFor(leader.isLeader);
			for (const redis of [own.redis, subscriber]) {
				for (const node of isClusterBackend() ? redis.nodes() : [redis]) node.stream?.pause();
			}
			const started = Date.now();
			await own.quit();
			expect(Date.now() - started).toBeLessThan(6000);
			await expect.poll(() => [own.redis.status, subscriber.status]).toEqual(['end', 'end']);
		}, 10_000);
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

				// Drop the winner's connection as a crash would. quit() releases
				// the lease; without it the lease expires after leaseMs.
				(winner === a ? clientA : clientB).redis.disconnect();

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

	describe('cron jobs across a change of leader', () => {
		const MINUTE = Date.UTC(2026, 0, 1, 9);
		const opened = [];
		const server = async (options = {}, elect = createLeader) => {
			const own = createBackendClient({ keyPrefix: 'inttest-leader:' });
			const leader = elect(own, { leaseMs: 900, renewMs: 300, ...options });
			const cron = leader.isLeader[Symbol.for('svelte-realtime.cron-slots.v1')];
			const led = vi.fn();
			cron.onLead = led;
			opened.push({ own, leader });
			return { own, leader, cron, led };
		};
		const leading = async (options) => {
			const it = await server(options);
			await waitFor(it.leader.isLeader);
			return it;
		};

		afterEach(async () => {
			for (const { own } of opened.splice(0)) await own.quit().catch(() => {});
		});

		it('refuses a job that the old leader started, and only that', async () => {
			const old = await leading();
			expect(await old.cron.claim('jobs/mail', MINUTE, false)).toBe(true);
			const ttl = await client.redis.pttl(client.key('leader:cron:jobs/mail'));
			expect(ttl).toBeGreaterThan(110_000);
			expect(ttl).toBeLessThanOrEqual(120_000);
			await old.own.quit();

			const next = await leading();
			expect(next.led).toHaveBeenCalledTimes(1);
			for (const late of [false, true]) {
				expect(await next.cron.claim('jobs/mail', MINUTE, late)).toBe(false);
				// The clock of the old server may have been ahead.
				expect(await next.cron.claim('jobs/mail', MINUTE - 60_000, late)).toBe(false);
			}
			expect(await next.cron.claim('jobs/other', MINUTE, false)).toBe(true);
			expect(await next.cron.claim('jobs/mail', MINUTE + 60_000, false)).toBe(true);
			// The same claim sent again, as ioredis does after a lost connection.
			expect(await next.cron.claim('jobs/mail', MINUTE + 60_000, false)).toBe(true);
		});

		it('hands the minute across a clean stop of a bundled server', async () => {
			// The adapter bundles the server with Rollup. The scheduler that sets
			// onLead lives outside this module, so its assignment is invisible here.
			const dir = await mkdtemp(join(process.cwd(), 'leader-bundle-'));
			try {
				const file = join(dir, 'leader.mjs');
				const bundle = await rollup({
					input: 'src/redis/leader.js',
					external: [/^node:/, 'ioredis']
				});
				try {
					await bundle.write({ file, format: 'esm' });
				} finally {
					await bundle.close();
				}
				const { createLeader: bundled } = await import(pathToFileURL(file).href);
				const old = await server({}, bundled);
				await waitFor(old.leader.isLeader);
				const next = await server({}, bundled);
				await waitFor(async () => await next.leader.currentLeader() === old.leader.instanceId);
				expect(await old.cron.claim('jobs/mail', MINUTE, false)).toBe(true);
				expect(await old.cron.claim('jobs/seconds', MINUTE + 59_000, false)).toBe(true);
				await old.own.quit();
				await waitFor(next.leader.isLeader);
				expect(next.led).toHaveBeenCalledTimes(1);
				expect(await next.cron.claim('jobs/mail', MINUTE, true)).toBe(false);
				expect(await next.cron.claim('jobs/mail', MINUTE + 60_000, true)).toBe(true);
				await next.own.quit();
				const third = await leading();
				expect(await third.cron.claim('jobs/mail', MINUTE + 60_000, true)).toBe(false);
			} finally {
				await rm(dir, { recursive: true, force: true });
			}
		});

		it('makes up for a missed job after a clean stop, not after a crash', async () => {
			const old = await leading();
			const second = await server();
			await old.leader.stop();
			await waitFor(second.leader.isLeader);
			expect(second.led).toHaveBeenCalledTimes(1);
			expect(await second.cron.claim('jobs/mail', MINUTE, true)).toBe(true);

			const third = await server();
			second.own.redis.disconnect();
			await waitFor(third.leader.isLeader, { timeoutMs: 5000 });
			expect(await third.cron.claim('jobs/mail', MINUTE, false)).toBe(false);
			expect(await third.cron.claim('jobs/mail', MINUTE + 60_000, true)).toBe(false);
			expect(await third.cron.claim('jobs/mail', MINUTE + 60_000, false)).toBe(true);
		}, 15_000);

		it('uses only the most recent release and leaves a separate lease alone', async () => {
			const other = await leading({ key: 'leader:handover' });
			const first = await leading();
			await first.own.quit();
			expect(await other.leader.currentLeader()).toBe(other.leader.instanceId);
			const second = await leading();
			expect(await second.cron.claim('one', MINUTE, true)).toBe(true);
			second.cron.onLead = null;
			await second.own.quit();
			expect(await other.leader.currentLeader()).toBe(other.leader.instanceId);
			const third = await leading();
			expect(await third.cron.claim('two', MINUTE, true)).toBe(false);
		});

		it('says nothing to the next leader when nobody claimed jobs here', async () => {
			const old = await leading();
			old.cron.onLead = null;
			await old.own.quit();
			const next = await leading();
			expect(await next.cron.claim('jobs/mail', MINUTE, true)).toBe(false);
		});

		it.skipIf(isClusterBackend())('runs the job without an answer of Redis, and then leaves missed ones out', async () => {
			const old = await leading({ leaseMs: 9000, renewMs: 3000 });
			const { stream } = old.own.redis;
			stream.pause();
			const started = Date.now();
			const answers = await Promise.all([old.cron.claim('jobs/mail', MINUTE, false), old.cron.claim('jobs/late', MINUTE, true)]);
			expect(answers).toEqual([true, false]);
			expect(Date.now() - started).toBeLessThan(900);
			stream.resume();
			await old.own.quit();
			const next = await leading();
			expect(await next.cron.claim('jobs/other', MINUTE, true)).toBe(false);
		});

		it('reads an answer that waited behind busy JavaScript', async () => {
			const old = await leading({ leaseMs: 9000, renewMs: 3000 });
			await old.cron.claim('jobs/mail', MINUTE, false);
			await old.own.quit();
			const next = await leading({ leaseMs: 9000, renewMs: 3000 });
			const answer = next.cron.claim('jobs/mail', MINUTE, false);
			await new Promise((resolve) => setImmediate(resolve));
			const until = Date.now() + 700;
			while (Date.now() < until) { /* the application computes */ }
			expect(await answer).toBe(false);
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
