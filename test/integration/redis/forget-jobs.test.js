import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { redisNowMs, waitRedisMs } from '../helpers/backend-clock.js';
import { createForgetJobStore } from '../../../src/redis/forget-jobs.js';
import { evalCached, evalCachedName } from '../../../src/shared/eval-cached.js';
import { READ_REDIS_NOW } from '../../../src/shared/scripts.js';
import { FORGET_JOBS_SCRIPT } from '../../../src/redis/forget-jobs/lua.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../../src/shared/runtime.js';
import { keySlot } from '../../../src/shared/cluster.js';

const intent = (id, extra = {}) => ({ id, runId: 'run:' + id, leaseMs: 60000, userId: 'user', userIdHash: 'audit', tenantId: 'tenant', cascade: { crdt: ['notes'] }, shared: ['store', 'deadLetter'], ...extra });
const failure = (id, extra = {}) => ({ id, runId: 'run:' + id, code: 'STORE_FAILED', failedSurfaces: ['store'], sharedDone: [], rowsAffected: 0, retryAfterMs: 0, exhausted: false, ...extra });
const suffixes = ['records', 'created', 'due', 'exhausted-due', 'cancelled', 'terminal-expiry', 'finished', 'exhausted', 'sequence',
	'created:pending', 'created:failed', 'created:exhausted', 'created:completed', 'created:abandoned'];

describe('durable Redis erasure jobs', () => {
	let client;
	const stores = [];
	const make = options => { const store = createForgetJobStore(client, options); stores.push(store); return store; };
	beforeAll(() => { client = createBackendClient({ keyPrefix: 'inttest-forget-jobs:' }); });
	beforeEach(async () => { for (const store of stores.splice(0)) store.destroy(); await resetBackendKeys(client); });
	afterAll(async () => { for (const store of stores.splice(0)) store.destroy(); await resetBackendKeys(client); await client.quit(); });

	it('uses declared same-slot indexes and server-clock durable creation', async () => {
		const store = make(), before = await redisNowMs(client);
		await store.begin(intent('job')); const after = await redisNowMs(client), row = await make().get({ id: 'job' });
		expect(row).toMatchObject({ id: 'job', userIdHash: 'audit', tenantId: 'tenant', status: 'pending', attempts: 1, rowsAffected: 0, retryAt: null, error: null });
		expect(row.createdAt).toBeGreaterThanOrEqual(Math.floor(before)); expect(row.createdAt).toBeLessThanOrEqual(Math.ceil(after));
		expect(Object.keys(row).sort()).toEqual(['id', 'userIdHash', 'tenantId', 'status', 'attempts', 'createdAt', 'updatedAt', 'completedAt', 'retryAt', 'rowsAffected', 'error'].sort());
		expect(new Set(suffixes.map(name => keySlot(client.key('forget:{jobs}:' + name)))).size).toBe(1);
		await expect(store.begin(intent('job'))).rejects.toThrow('the job already exists');
	});

	it('checks the maintenance breaker before issuing an idle Redis command', async () => {
		let tick;
		setRuntimeEnv({ timers: { setInterval(fn) { tick = fn; return { unref() {} }; }, clearInterval() {} } });
		const breaker = { guard: vi.fn(() => { throw new Error('cooldown'); }), success: vi.fn(), failure: vi.fn() };
		const store = make({ breaker });
		const commands = vi.spyOn(client.redis, evalCachedName(client.redis, FORGET_JOBS_SCRIPT));
		try {
			await tick();
			expect(breaker.guard).toHaveBeenCalledOnce();
			expect(commands).not.toHaveBeenCalled();
			breaker.guard.mockImplementation(() => {});
			await tick();
			expect(commands).toHaveBeenCalledOnce();
			expect(breaker.success).toHaveBeenCalledOnce();
		} finally { commands.mockRestore(); store.destroy(); resetRuntimeEnv(); }
	});

	it('validates creation and replacement inputs before changing a durable job', async () => {
		const store = make({ max: 1 });
		await expect(store.get({ id: 1 })).rejects.toThrow(TypeError);
		await store.begin(intent('old'));
		await store.complete({ id: 'old', runId: 'run:old', rowsAffected: 1 });
		for (const invalid of [{ leaseMs: Infinity }, { runId: null }, { userIdHash: undefined }, { cascade: undefined }]) {
			await expect(store.begin(intent('new', invalid))).rejects.toThrow(TypeError);
		}
		expect((await store.get({ id: 'old' })).status).toBe('completed');
		await store.begin(intent('new'));
		await store.fail(failure('new'));
		await expect(store.claim({ id: 'new', runId: 'takeover', leaseMs: NaN })).rejects.toThrow(TypeError);
		expect((await store.get({ id: 'new' })).attempts).toBe(1);
	});

	it('atomically admits only one concurrent replacement run', async () => {
		const listeners = client.redis.listenerCount('end');
		const store = make(); await store.begin(intent('job'));
		await store.fail(failure('job'));
		const answers = await Promise.all(Array.from({ length: 16 }, (_, n) => make().claim({ id: 'job', runId: 'replacement:' + n, leaseMs: 60000 })));
		expect(client.redis.listenerCount('end')).toBe(listeners + 1);
		store.destroy();
		expect(client.redis.listenerCount('end')).toBe(listeners + 1);
		for (const item of stores.splice(0)) item.destroy();
		expect(client.redis.listenerCount('end')).toBe(listeners);
		expect(answers.filter(Boolean)).toHaveLength(1);
		expect(answers.find(Boolean)).toEqual({ userId: 'user', userIdHash: 'audit', tenantId: 'tenant', cascade: { crdt: ['notes'] }, attempts: 2, shared: ['store', 'deadLetter'] });
	});

	it('keeps an expired lease owned until another run replaces it', async () => {
		const store = make(); await store.begin(intent('job', { leaseMs: 1 })); await waitRedisMs(client, 10);
		expect(await store.renew({ id: 'job', runId: 'run:job', leaseMs: 1000 })).toBe(true);
		expect(await store.claim({ id: 'job', runId: 'other', leaseMs: 1000 })).toBeNull();
		await store.fail(failure('job'));
		expect(await store.claim({ id: 'job', runId: 'other', leaseMs: 1000 })).not.toBeNull();
		expect(await store.renew({ id: 'job', runId: 'run:job', leaseMs: 1000 })).toBe(false);
		expect(await store.complete({ id: 'job', runId: 'run:job', rowsAffected: 9 })).toBe(false);
	});

	it('lets another run take over an expired pending lease without a prior fail', async () => {
		const store = make();
		await store.begin(intent('job', { leaseMs: 1 }));
		await waitRedisMs(client, 10);
		expect((await store.due({ limit: 10 })).map(row => row.id)).toEqual(['job']);
		expect(await make().claim({ id: 'job', runId: 'replacement', leaseMs: 60000 })).toMatchObject({
			userId: 'user',
			userIdHash: 'audit',
			tenantId: 'tenant',
			attempts: 2,
			shared: ['store', 'deadLetter']
		});
		expect(await store.renew({ id: 'job', runId: 'run:job', leaseMs: 60000 })).toBe(false);
		expect(await store.complete({ id: 'job', runId: 'run:job', rowsAffected: 3 })).toBe(false);
		expect(await store.fail(failure('job'))).toBe(false);
		expect(await store.complete({ id: 'job', runId: 'replacement', rowsAffected: 4 })).toBe(true);
		expect(await store.get({ id: 'job' })).toMatchObject({ status: 'completed', attempts: 2, rowsAffected: 4 });
	});

	it('returns no due jobs when due() receives a missing, non-positive or non-integer limit', async () => {
		const store = make();
		await store.begin(intent('job', { leaseMs: 1 }));
		await waitRedisMs(client, 10);
		expect(await store.due()).toEqual([]);
		for (const limit of [undefined, null, 0, -5, 1.5, Number.NaN, Infinity, '5']) {
			expect(await store.due({ limit })).toEqual([]);
		}
		expect((await store.due({ limit: 1 })).map(row => row.id)).toEqual(['job']);
	});

	it('persists remaining steps, accumulated rows and exact failure metadata', async () => {
		const store = make(); await store.begin(intent('job'));
		await store.fail(failure('job', { sharedDone: ['store'], rowsAffected: 3, retryAfterMs: 60000 }));
		expect(await store.due({ limit: 100 })).toEqual([]);
		expect(await store.claim({ id: 'job', runId: 'retry', leaseMs: 1000 })).toMatchObject({ attempts: 2, shared: ['deadLetter'] });
		await store.fail(failure('job', { runId: 'retry', rowsAffected: 2, exhausted: true }));
		expect(await store.due({ limit: 100 })).toEqual([]);
		expect((await store.due({ limit: 100, exhausted: true })).map(row => row.id)).toEqual(['job']);
		expect(await store.claim({ id: 'job', runId: 'retry2', leaseMs: 1000 })).toBeNull();
		expect(await store.claim({ id: 'job', runId: 'retry2', leaseMs: 1000, exhausted: true })).toMatchObject({ attempts: 3, shared: ['deadLetter'] });
		expect(await store.complete({ id: 'job', runId: 'retry2', rowsAffected: 4 })).toBe(true);
		expect(await store.get({ id: 'job' })).toMatchObject({ status: 'completed', rowsAffected: 9, error: null, userIdHash: null });
	});

	it.each(['fail', 'abandon', 'claim', 'due'])('scrubs cancellation immediately and retains its run fence through %s', async terminal => {
		const store = make(); await store.begin(intent('job', { leaseMs: terminal === 'claim' || terminal === 'due' ? 1 : 60000 }));
		expect(await store.abandon({ id: 'job' })).toBe('cancelled');
		const pending = JSON.parse(await client.redis.hget(client.key('forget:{jobs}:records'), JSON.stringify('job')));
		expect(pending.userId).toBeNull(); expect(pending.userIdHash).toBeNull(); expect(pending.cascade).toBeNull(); expect(pending.status).toBe('pending');
		expect(await store.renew({ id: 'job', runId: 'run:job', leaseMs: 1000 })).toBe('cancelled');
		if (terminal === 'fail') expect(await store.fail(failure('job'))).toBe('cancelled');
		else if (terminal === 'abandon') expect(await store.abandon({ id: 'job', runId: 'run:job' })).toBe(true);
		else {
			await waitRedisMs(client, 10);
			if (terminal === 'claim') expect(await store.claim({ id: 'job', runId: 'other', leaseMs: 1000 })).toBeNull();
			else expect(await store.due({ limit: 0, exhausted: true })).toEqual([]);
		}
		expect(await store.get({ id: 'job' })).toMatchObject({ status: 'abandoned', userIdHash: null });
		expect(await store.renew({ id: 'job', runId: 'run:job', leaseMs: 1000 })).toBe('cancelled');
		expect(await store.complete({ id: 'job', runId: 'run:job', rowsAffected: 1 })).toBe('cancelled');
		expect(await store.fail(failure('job'))).toBe('cancelled');
		expect(await store.renew({ id: 'job', runId: 'other', leaseMs: 1000 })).toBe(false);
	});

	it('allows the current run to complete after a cancellation request', async () => {
		const store = make(); await store.begin(intent('job')); await store.abandon({ id: 'job' });
		expect(await store.complete({ id: 'job', runId: 'run:job', rowsAffected: 4 })).toBe(true);
		expect(await store.get({ id: 'job' })).toMatchObject({ status: 'completed', rowsAffected: 4, userIdHash: null });
	});

	it.each(['claim', 'due'])('sweeps every expired cancellation independently of %s selection', async operation => {
		const store = make();
		for (let n = 0; n < 5; n++) { await store.begin(intent(String(n), { leaseMs: 1 })); await store.abandon({ id: String(n) }); }
		// A backward clock step between leases can leave the earliest job
		// with the latest deadline. Read that deadline on the owning primary.
		const key = client.key('forget:{jobs}:cancelled');
		const [, latest] = await client.redis.zrevrange(key, 0, 0, 'WITHSCORES');
		expect(Number(latest)).toBeGreaterThan(0);
		await vi.waitFor(async () => {
			expect(Number(await evalCached(client.redis, READ_REDIS_NOW, 1, key))).toBeGreaterThanOrEqual(Number(latest));
		}, { timeout: 10000 });
		if (operation === 'due') expect(await store.due({ limit: 0, exhausted: true })).toEqual([]);
		else expect(await store.claim({ id: 'unknown', runId: 'replacement', leaseMs: 1000 })).toBeNull();
		expect((await store.list()).map(row => row.status)).toEqual(Array(5).fill('abandoned'));
	});

	it('never evicts runnable jobs, and retires finished records before exhausted work', async () => {
		const store = make({ max: 2 }); await store.begin(intent('a')); await store.begin(intent('b'));
		await expect(store.begin(intent('c'))).rejects.toThrow('full of open jobs');
		await store.complete({ id: 'a', runId: 'run:a', rowsAffected: 0 }); await store.fail(failure('b', { exhausted: true }));
		await store.begin(intent('c')); expect(await store.get({ id: 'a' })).toBeNull(); expect(await store.get({ id: 'b' })).not.toBeNull();
		await store.begin(intent('d')); expect(await store.get({ id: 'b' })).toBeNull();
		expect((await store.list()).map(row => row.id)).toEqual(['c', 'd']);
	});

	it('removes exhausted eviction eligibility as soon as a run claims it', async () => {
		const store = make({ max: 1 }); await store.begin(intent('job')); await store.fail(failure('job', { exhausted: true }));
		expect(await store.claim({ id: 'job', runId: 'replacement', leaseMs: 60000, exhausted: true })).not.toBeNull();
		await expect(store.begin(intent('new'))).rejects.toThrow('full of open jobs');
		expect(await store.get({ id: 'job' })).toMatchObject({ status: 'pending', attempts: 2 });
		await store.complete({ id: 'job', runId: 'replacement', rowsAffected: 0 }); await store.begin(intent('new'));
		expect(await store.get({ id: 'job' })).toBeNull();
	});

	it('orders limited listings and pending due work by store time and creation order', async () => {
		const store = make();
		for (const id of ['first', 'second', 'third']) await store.begin(intent(id, { leaseMs: 1 }));
		expect((await store.list({ limit: 2 })).map(row => row.id)).toEqual(['first', 'second']);
		await waitRedisMs(client, 10);
		expect((await store.due({ limit: 2 })).map(row => row.id)).toEqual(['first', 'second']);
		await store.fail(failure('second', { retryAfterMs: 60000 }));
		expect((await store.list({ status: 'failed' })).map(row => row.id)).toEqual(['second']);
		expect((await store.due({ limit: 3 })).map(row => row.id)).toEqual(['first', 'third']);
	});

	it('preserves opaque JavaScript strings and cloned cascade through storage', async () => {
		const store = make(); const ids = ['one/two', 'one\u0000two', '\ud800', '\ufffd', '"\\:[]'];
		for (const id of ids) {
			const data = intent(id, { userId: id, userIdHash: id, tenantId: id, cascade: { crdt: [id] }, shared: [id] });
			await store.begin(data); data.cascade.crdt[0] = 'changed';
			await store.fail(failure(id));
			expect(await store.claim({ id, runId: 'next:' + id, leaseMs: 1000 })).toEqual({ userId: id, userIdHash: id, tenantId: id, cascade: { crdt: [id] }, attempts: 2, shared: [id] });
		}
		expect((await store.list()).map(row => row.id)).toEqual(ids);
	});

	it('uses a creation index for a selective status and retires cancellations across multiple batches', async () => {
		const store = make();
		const ids = Array.from({ length: 205 }, (_, i) => String(i));
		await Promise.all(ids.map(id => store.begin(intent(id, { leaseMs: 1 }))));
		await Promise.all(ids.map(id => store.abandon({ id })));
		await waitRedisMs(client, 10);
		const calls = vi.spyOn(client.redis, evalCachedName(client.redis, FORGET_JOBS_SCRIPT));
		try {
			expect(await store.due({ limit: 0 })).toEqual([]);
			expect(calls).toHaveBeenCalledTimes(3);
		} finally { calls.mockRestore(); }
		expect(await client.redis.zcard(client.key('forget:{jobs}:created:pending'))).toBe(0);
		expect(await client.redis.zcard(client.key('forget:{jobs}:created:abandoned'))).toBe(ids.length);
		await store.begin(intent('selective'));
		await store.fail(failure('selective'));
		expect((await store.list({ status: 'failed', limit: 1 })).map(j => j.id)).toEqual(['selective']);
		expect(await client.redis.zcard(client.key('forget:{jobs}:created:failed'))).toBe(1);
	});

	it('keeps only identity-free terminal metadata for thirty days and cleans it on access', async () => {
		const store = make(); await store.begin(intent('job')); await store.complete({ id: 'job', runId: 'run:job', rowsAffected: 0 });
		const key = client.key('forget:{jobs}:records'), id = JSON.stringify('job');
		const stored = JSON.parse(await client.redis.hget(key, id));
		expect(stored.terminalUntil - stored.completedAt).toBe(30 * 24 * 60 * 60 * 1000);
		expect([stored.userId, stored.userIdHash, stored.cascade]).toEqual([null, null, null]);
		expect(Object.values(stored.shared)).toEqual([]);
		stored.terminalUntil = (await redisNowMs(client)) - 1;
		await client.redis.hset(key, id, JSON.stringify(stored)); await client.redis.zadd(client.key('forget:{jobs}:terminal-expiry'), stored.terminalUntil, id);
		expect(await store.get({ id: 'job' })).toBeNull(); expect(await client.redis.hget(key, id)).toBeNull();
		store.destroy(); await expect(store.list()).rejects.toThrow('destroyed');
	});
});
