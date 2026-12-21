import { afterEach, beforeEach, expect, it } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createDistributedLock, LockLostError } from '../../src/redis/lock.js';
import { createMetrics } from '../../src/prometheus/index.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';

let now, tick, client;
const flush = async () => { for (let i = 0; i < 8; i++) await Promise.resolve(); };
function deferred() { let resolve; const promise = new Promise(done => { resolve = done; }); return { promise, resolve }; }
beforeEach(() => {
	now = 0; client = mockRedisClient('lease-deadline:');
	// The client deadline advances independently of Redis's lease clock.
	setRuntimeEnv({ clock: { monotonic: () => now, wallEpoch: () => 1000 }, timers: {
		setInterval(fn) { tick = fn; return { unref() {} }; }, clearInterval() {},
		set(fn) { tick = fn; return { unref() {} }; }, clear() {}
	} });
});
afterEach(resetRuntimeEnv);

it('aborts and rejects after renewal errors outlast the confirmed lease', async () => {
	const metrics = createMetrics(), started = deferred(), finish = deferred(); let signal;
	const lock = createDistributedLock(client, { defaultTtlMs: 100, heartbeatMs: 20, metrics });
	client.redis.eval = async () => { throw new Error('partition'); };
	const pending = lock.withLock('key', async s => { signal = s; started.resolve(); await finish.promise; return 'done'; });
	const result = pending.then(value => ({ value }), error => ({ error }));
	await started.promise;
	for (now = 20; now <= 120; now += 20) { tick(); await flush(); }
	const aborted = signal.aborted; finish.resolve(); const outcome = await result;
	expect(aborted).toBe(true); expect(outcome.error).toBeInstanceOf(LockLostError);
	expect(signal.reason).toBe(outcome.error);
	expect(metrics.serialize()).toContain('lock_lost_total{key_class="all"} 1');
});

it('rejects an expired callback when no heartbeat tick ran and release cannot confirm ownership', async () => {
	const lock = createDistributedLock(client, { defaultTtlMs: 100 }); let signal;
	client.redis.eval = async () => { throw new Error('partition'); };
	await expect(lock.withLock('key', s => { signal = s; now = 120; return 'done'; })).rejects.toBeInstanceOf(LockLostError);
	expect(signal.aborted).toBe(true);
});

it('preserves callback errors after an expired uncertain release', async () => {
	const lock = createDistributedLock(client, { defaultTtlMs: 100 }); let signal;
	client.redis.eval = async () => { throw new Error('partition'); };
	const original = new Error('callback failure');
	await expect(lock.withLock('key', s => { signal = s; now = 120; throw original; })).rejects.toBe(original);
	expect(signal.reason).toBeInstanceOf(LockLostError);
});

it('allows best-effort release errors before the confirmed deadline', async () => {
	const lock = createDistributedLock(client, { defaultTtlMs: 100 });
	client.redis.eval = async () => { throw new Error('short failure'); };
	await expect(lock.withLock('key', () => { now = 50; return 'done'; })).resolves.toBe('done');
});

it('preserves completion inside the lease when release fails after its deadline', async () => {
	const lock = createDistributedLock(client, { defaultTtlMs: 100 }); let signal;
	client.redis.eval = async () => { now = 150; throw new Error('late failure'); };
	await expect(lock.withLock('key', s => { signal = s; now = 90; return 'done'; })).resolves.toBe('done');
	expect(signal.aborted).toBe(false);
});

it('allows an authoritative release to confirm ownership after the local conservative deadline', async () => {
	const lock = createDistributedLock(client, { defaultTtlMs: 100 });
	await expect(lock.withLock('key', () => { now = 120; return 'done'; })).resolves.toBe('done');
});

it.each([['still ours', 1, 'done'], ['taken over', 0, LockLostError], ['unreachable', 'error', LockLostError]])(
	'asks Redis when the callback blocked past the deadline with a heartbeat pending (%s)', async (_, reply, expected) => {
	const metrics = createMetrics(), started = deferred(), entered = deferred();
	const lock = createDistributedLock(client, { defaultTtlMs: 1000, heartbeatMs: 300, metrics });
	client.redis.eval = async script => {
		if (!script.includes("'DEL'")) { entered.resolve(); return new Promise(() => {}); }
		if (reply === 'error') throw new Error('partition');
		return reply;
	};
	const result = lock.withLock('key', async () => { started.resolve(); await entered.promise; now = 950; return 'done'; })
		.then(value => value, error => error.constructor);
	await started.promise; now = 300; tick();
	expect(await result).toBe(expected);
	expect(metrics.serialize().includes('lock_lost_total{key_class="all"} 1')).toBe(expected !== 'done');
});

it('aborts while a heartbeat reply is stuck and never revives on its late success', async () => {
	const started = deferred(), finish = deferred(), entered = deferred(), reply = deferred(); let signal, calls = 0;
	const realEval = client.redis.eval.bind(client.redis);
	client.redis.eval = async (script, ...args) => { if (script.includes("'PEXPIRE'")) { calls++; entered.resolve(); await reply.promise; return 1; } return realEval(script, ...args); };
	const lock = createDistributedLock(client, { defaultTtlMs: 100, heartbeatMs: 20 });
	const result = lock.withLock('key', async s => { signal = s; started.resolve(); await finish.promise; return 'done'; }).then(value => ({ value }), error => ({ error }));
	await started.promise; now = 20; tick(); await entered.promise;
	now = 120; tick(); await flush(); const aborted = signal.aborted;
	finish.resolve(); reply.resolve(); const outcome = await result;
	expect(aborted).toBe(true); expect(outcome.error).toBeInstanceOf(LockLostError); expect(calls).toBe(1);
});

it('anchors a successful renewal to its send time rather than reply time', async () => {
	const started = deferred(), finish = deferred(); let signal;
	client.redis.eval = async script => { if (script.includes("'PEXPIRE'")) { now = 70; return 1; } throw new Error('partition'); };
	const lock = createDistributedLock(client, { defaultTtlMs: 100, heartbeatMs: 20 });
	const result = lock.withLock('key', async s => { signal = s; started.resolve(); await finish.promise; return 'done'; }).then(value => ({ value }), error => ({ error }));
	await started.promise; now = 20; tick(); await flush(); now = 130; finish.resolve(); const outcome = await result;
	expect(outcome.error).toBeInstanceOf(LockLostError); expect(signal.aborted).toBe(true);
});

it('preserves completed work at expiry when its heartbeat never replied', async () => {
	const advance = preciseTimers();
	const started = deferred(), finish = deferred(), entered = deferred(), reply = deferred();
	let signal, settled = false, releases = 0;
	client.redis.eval = async script => {
		if (script.includes("'DEL'")) releases++;
		else entered.resolve();
		await reply.promise;
		return 0;
	};
	const lock = createDistributedLock(client, { defaultTtlMs: 100, heartbeatMs: 20 });
	const result = lock.withLock('key', async s => { signal = s; started.resolve(); await finish.promise; return 'done'; }).then(value => ({ value }), error => ({ error }));
	void result.then(() => { settled = true; });
	await started.promise; await advance(20); await entered.promise; finish.resolve(); await flush();
	await advance(99);
	expect(settled).toBe(false);
	await advance(100);
	expect(settled).toBe(true);
	expect(releases).toBe(1);
	const outcome = await result; reply.resolve(); await flush();
	expect(outcome.value).toBe('done');
	expect(signal.aborted).toBe(false);
});

it('waits through the drift margin for a pending renewal to report a takeover', async () => {
	const advance = preciseTimers();
	const redisEval = client.redis.eval.bind(client.redis);
	const delayed = deferred(), finish = deferred(), started = deferred();
	let signal, verdict, releases = 0;
	client.redis.eval = async (script, ...args) => {
		const result = await redisEval(script, ...args);
		if (script.includes("'PEXPIRE'")) {
			verdict = result;
			await delayed.promise;
		} else releases++;
		return result;
	};
	const lock = createDistributedLock(client, { defaultTtlMs: 1000, heartbeatMs: 300 });
	const held = lock.withLock('key', async s => { signal = s; started.resolve(); await finish.promise; }).catch(error => error);
	await started.promise;
	await client.redis.set(client.key('lock:key'), 'successor', 'XX');
	await advance(300);
	expect(verdict).toBe(0);
	finish.resolve(); await flush();
	await advance(965);
	delayed.resolve();
	expect(await held).toBeInstanceOf(LockLostError);
	expect(signal.aborted).toBe(true);
	expect(releases).toBe(0);
	expect(await client.redis.get(client.key('lock:key'))).toBe('successor');
});

it('never starts a callback after a stale acquisition acknowledgement', async () => {
	const set = client.redis.set.bind(client.redis); let ran = false;
	client.redis.set = async (...args) => { const result = await set(...args); now = 120; return result; };
	const lock = createDistributedLock(client, { defaultTtlMs: 100 });
	await expect(lock.withLock('key', () => { ran = true; })).rejects.toBeInstanceOf(LockLostError);
	expect(ran).toBe(false); expect(await client.redis.get(client.key('lock:key'))).toBeNull();
});

it('rejects acquisition inside the drift margin before exposing the callback', async () => {
	const set = client.redis.set.bind(client.redis);
	client.redis.set = async (...args) => { const result = await set(...args); now = 950; return result; };
	const lock = createDistributedLock(client, { defaultTtlMs: 1000 });
	let ran = false;
	await expect(lock.withLock('key', () => { ran = true; })).rejects.toBeInstanceOf(LockLostError);
	expect(ran).toBe(false);
	expect(await client.redis.get(client.key('lock:key'))).toBeNull();
});

it('keeps the drift allowance after renewal without shortening the Redis TTL', async () => {
	const advance = preciseTimers();
	const lock = createDistributedLock(client, { defaultTtlMs: 1000, heartbeatMs: 300 });
	const key = client.key('lock:key');
	await expect(lock.withLock('key', async signal => {
		await advance(299);
		expect(await client.redis.pttl(key)).toBe(701);
		await advance(300);
		expect(await client.redis.pttl(key)).toBe(1000);
		client.redis.eval = async () => { throw new Error('partition'); };
		await advance(1001);
		expect(signal.aborted).toBe(false);
		expect(await client.redis.pttl(key)).toBe(299);
		await advance(1207);
		expect(signal.aborted).toBe(false);
		await advance(1208);
		expect(signal.aborted).toBe(true);
		expect(await client.redis.pttl(key)).toBe(92);
	})).rejects.toBeInstanceOf(LockLostError);
});

it.each([[300, 250], [500, 438], [1000, 908]])('leaves timer slack with a %i ms TTL and a stuck heartbeat at 5% skew', async (ttlMs, deadline) => {
	const advance = preciseTimers(1.05);
	const reply = deferred();
	let calls = 0;
	client.redis.eval = async () => { calls++; await reply.promise; return 1; };
	const lock = createDistributedLock(client);
	await expect(lock.withLock('key', async signal => {
		await advance(deadline - 1);
		expect(signal.aborted).toBe(false);
		await advance(deadline);
		const aborted = signal.aborted;
		await advance(deadline + 32);
		reply.resolve();
		expect(aborted).toBe(true);
		expect(await client.redis.pttl(client.key('lock:key'))).toBeGreaterThan(0);
	}, { ttlMs })).rejects.toBeInstanceOf(LockLostError);
	expect(calls).toBe(1);
});

it('coalesces synchronous renewal failures without wedging future retries', async () => {
	const started = deferred(), finish = deferred(); const define = client.redis.defineCommand.bind(client.redis); let definitions = 0;
	client.redis.defineCommand = (...args) => { if (++definitions === 1) throw new Error('registration failure'); return define(...args); };
	const lock = createDistributedLock(client, { defaultTtlMs: 100, heartbeatMs: 20 });
	const pending = lock.withLock('key', async () => { started.resolve(); await finish.promise; return 'done'; });
	await started.promise; now = 20; tick(); await flush(); now = 40; tick(); await flush(); finish.resolve();
	await expect(pending).resolves.toBe('done'); expect(definitions).toBe(3);
});


it('observes the exact lease deadline between non-divisible heartbeat intervals', async () => {
	let due = Infinity, delay, repeat = false;
	const handle = { unref() {} };
	setRuntimeEnv({ clock: { monotonic: () => now, wallEpoch: () => 1000 + now }, timers: {
		setInterval(fn, ms) { tick = fn; delay = ms; due = now + ms; repeat = true; return handle; },
		clearInterval() { due = Infinity; },
		set(fn, ms) { tick = fn; due = now + ms; repeat = false; return handle; },
		clear() { due = Infinity; }
	} });
	const advance = async target => { while (due <= target) { now = due; due = repeat ? due + delay : Infinity; tick(); await flush(); } now = target; };
	const started = deferred(), finish = deferred(), reply = deferred(); let signal;
	client.redis.eval = async () => { await reply.promise; return 1; };
	const lock = createDistributedLock(client, { defaultTtlMs: 1000, heartbeatMs: 300 });
	const result = lock.withLock('key', async s => { signal = s; started.resolve(); await finish.promise; }).then(value => ({ value }), error => ({ error }));
	await started.promise; await advance(1001); const aborted = signal.aborted;
	finish.resolve(); reply.resolve(); const outcome = await result;
	expect(aborted).toBe(true); expect(outcome.error).toBeInstanceOf(LockLostError);
});

it('rejects a renewal reply after the prior deadline even before its timer runs', async () => {
	const started = deferred(), finish = deferred(), entered = deferred(), reply = deferred(); let signal;
	client.redis.eval = async () => { entered.resolve(); await reply.promise; return 1; };
	const lock = createDistributedLock(client, { defaultTtlMs: 1000, heartbeatMs: 300 });
	const result = lock.withLock('key', async s => { signal = s; started.resolve(); await finish.promise; }).then(value => ({ value }), error => ({ error }));
	await started.promise; now = 300; tick(); await entered.promise;
	now = 1100; reply.resolve(); await flush(); const aborted = signal.aborted;
	finish.resolve(); const outcome = await result;
	expect(aborted).toBe(true); expect(outcome.error).toBeInstanceOf(LockLostError);
});

it('preserves completion inside the lease when a release reply of 0 arrives after natural expiry', async () => {
	const lock = createDistributedLock(client, { defaultTtlMs: 100 }); let signal;
	const realEval = client.redis.eval.bind(client.redis);
	client.redis.eval = async (script, ...args) => { if (script.includes("'DEL'")) { now = 150; return 0; } return realEval(script, ...args); };
	await expect(lock.withLock('key', s => { signal = s; now = 90; return 'done'; })).resolves.toBe('done');
	expect(signal.aborted).toBe(false);
});

it('rejects when a release reply of 0 arrives inside the lease', async () => {
	const lock = createDistributedLock(client, { defaultTtlMs: 100 }); let signal;
	client.redis.eval = async (script) => { if (script.includes("'DEL'")) { now = 95; return 0; } return 1; };
	await expect(lock.withLock('key', s => { signal = s; now = 90; return 'done'; })).rejects.toBeInstanceOf(LockLostError);
	expect(signal.aborted).toBe(true);
});

it('rejects when a release reply of 0 follows a callback that settled past the deadline', async () => {
	const lock = createDistributedLock(client, { defaultTtlMs: 100 });
	client.redis.eval = async (script) => { if (script.includes("'DEL'")) { now = 150; return 0; } throw new Error('partition'); };
	await expect(lock.withLock('key', () => { now = 110; return 'done'; })).rejects.toBeInstanceOf(LockLostError);
});

function preciseTimers(redisRate = 1) {
	let due = Infinity;
	const handle = { unref() {} };
	// Each override starts from the native defaults. Advance the Redis TTL
	// with the simulated timer so a stalled test worker cannot expire it.
	setRuntimeEnv({ clock: { monotonic: () => now, wallEpoch: () => 1000 + Math.floor(now * redisRate) }, timers: {
		setInterval() { throw new Error('unexpected interval'); }, clearInterval() {},
		set(fn, ms) { tick = fn; due = now + ms; return handle; },
		clear() { due = Infinity; }
	} });
	return async (target = due) => {
		if (!Number.isFinite(target)) throw new Error('no timer scheduled');
		while (due <= target) {
			now = due;
			due = Infinity;
			tick();
			await flush();
		}
		now = target;
	};
}

it('keeps the normal heartbeat interval after a fast reply and shortens it after a slow reply', async () => {
	const advance = preciseTimers();
	const redisEval = client.redis.eval.bind(client.redis), renewals = [];
	const reply = deferred();
	client.redis.eval = async (script, ...args) => {
		const result = await redisEval(script, ...args);
		if (script.includes("'PEXPIRE'")) {
			renewals.push(now);
			if (renewals.length === 2) await reply.promise;
		}
		return result;
	};
	const lock = createDistributedLock(client, { defaultTtlMs: 1000 });
	await lock.withLock('key', async () => {
		await advance(1100);
		reply.resolve(); await flush();
		expect(renewals).toEqual([333, 666]);
		// The second send confirms ownership until 1574. Half of the
		// 474 ms left on receipt gives the next renewal a 237 ms delay.
		await advance(1337);
		expect(renewals).toEqual([333, 666, 1337]);
	});
});

it.each([574, 604, 605])('leaves time for a healthy renewal after a %i ms acquisition', async latency => {
	const advance = preciseTimers();
	const set = client.redis.set.bind(client.redis), redisEval = client.redis.eval.bind(client.redis);
	const reply = deferred();
	let firstRenewal;
	client.redis.set = async (...args) => { const result = await set(...args); now = latency; return result; };
	client.redis.eval = async (script, ...args) => {
		const result = await redisEval(script, ...args);
		if (script.includes("'PEXPIRE'") && firstRenewal === undefined) {
			firstRenewal = now;
			await reply.promise;
		}
		return result;
	};
	const lock = createDistributedLock(client, { defaultTtlMs: 1000 });
	await lock.withLock('key', async signal => {
		await advance();
		expect(firstRenewal).toBeGreaterThan(latency);
		expect(await client.redis.pttl(client.key('lock:key'))).toBe(1000);
		await advance(firstRenewal + 2);
		reply.resolve(); await flush();
		await advance(1100);
		expect(signal.aborted).toBe(false);
	});
	expect(firstRenewal - latency).toBeLessThanOrEqual((908 - latency) / 2);
});

it('renews before the deadline when acquisition used most of the lease', async () => {
	const advance = preciseTimers();
	const set = client.redis.set.bind(client.redis), renewals = [];
	client.redis.set = async (...args) => { const result = await set(...args); now = 90; return result; };
	const realEval = client.redis.eval.bind(client.redis);
	client.redis.eval = async (script, ...args) => { if (script.includes("'PEXPIRE'")) renewals.push(now); return realEval(script, ...args); };
	const started = deferred(), finish = deferred(); let signal;
	const lock = createDistributedLock(client, { defaultTtlMs: 100, heartbeatMs: 33 });
	const result = lock.withLock('key', async s => { signal = s; started.resolve(); await finish.promise; return 'done'; }).then(value => ({ value }), error => ({ error }));
	await started.promise; await advance(250);
	const aborted = signal.aborted; finish.resolve(); const outcome = await result;
	expect(renewals[0]).toBeLessThan(100);
	expect(aborted).toBe(false); expect(outcome.value).toBe('done');
});

it('keeps renewing a per-call ttlMs shorter than heartbeatMs', async () => {
	const advance = preciseTimers(), renewals = [];
	const realEval = client.redis.eval.bind(client.redis);
	client.redis.eval = async (script, ...args) => { if (script.includes("'PEXPIRE'")) renewals.push(now); return realEval(script, ...args); };
	const started = deferred(), finish = deferred(); let signal;
	const lock = createDistributedLock(client, { defaultTtlMs: 3000, heartbeatMs: 1000 });
	const result = lock.withLock('key', async s => { signal = s; started.resolve(); await finish.promise; return 'done'; }, { ttlMs: 100 }).then(value => ({ value }), error => ({ error }));
	await started.promise; await advance(500);
	const aborted = signal.aborted; finish.resolve(); const outcome = await result;
	expect(renewals.length).toBeGreaterThan(3);
	expect(aborted).toBe(false); expect(outcome.value).toBe('done');
});
