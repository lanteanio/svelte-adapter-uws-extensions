import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { fork } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { afterEach, beforeEach, expect, it } from 'vitest';
import { createIdempotencyStore } from 'svelte-adapter-uws-extensions/redis/idempotency';
import { coalesceRegeneration } from '../../../docs/examples/redis-regeneration.mjs';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';

const workerPath = fileURLToPath(new URL('../../fixtures/regeneration-worker.mjs', import.meta.url));
const storePrefix = 'render-sharing:v1:';
let prefix, client;

beforeEach(async () => {
	prefix = 'inttest-regeneration:' + randomUUID() + ':';
	client = createBackendClient({ keyPrefix: prefix });
	await client.redis.ping();
});

afterEach(async () => {
	try { await resetBackendKeys(client); }
	finally { await client.quit(); }
});

function store(options = {}) {
	return createIdempotencyStore(client, { keyPrefix: storePrefix, acquireTtl: 10, ttlSeconds: 3, ...options });
}

function messageFrom(worker) {
	return Promise.race([
		once(worker, 'message').then(([message]) => {
			if (message.kind === 'error') throw new Error(message.message);
			return message;
		}),
		once(worker, 'exit').then(([code, signal]) => {
			throw new Error('Worker exited before its next message: ' + (signal ?? code));
		})
	]);
}

it('shares one regeneration among concurrent callers in six separate processes', async () => {
	const workers = Array.from({ length: 6 }, () => fork(workerPath, [prefix], {
		stdio: ['ignore', 'inherit', 'inherit', 'ipc']
	}));
	try {
		const ready = await Promise.all(workers.map(messageFrom));
		expect(ready.every(message => message.kind === 'ready')).toBe(true);

		const arrivals = Promise.all(workers.map(messageFrom));
		for (const worker of workers) worker.send('start');
		const outcomes = await arrivals;
		expect(outcomes.map(message => message.kind).sort()).toEqual(['owner', 'pending', 'pending', 'pending', 'pending', 'pending']);
		const owner = workers[outcomes.findIndex(message => message.kind === 'owner')];

		const results = Promise.all(workers.map(messageFrom));
		for (const worker of workers) worker.send('finish');
		for (const result of await results) {
			expect(result.kind).toBe('result');
			expect(result.values).toEqual(Array.from({ length: 12 }, () => ({
				html: '<main>Shared result</main>',
				producer: owner.pid
			})));
		}
		expect(await client.redis.get(client.key('regenerations'))).toBe('1');
		expect(await store().acquire('shared-page')).toEqual({
			acquired: false,
			result: [{ html: '<main>Shared result</main>', producer: owner.pid }]
		});
	} finally {
		const exits = workers.map(async worker => {
			if (worker.exitCode !== null || worker.signalCode !== null) return;
			const exited = once(worker, 'exit');
			worker.kill();
			await exited;
		});
		await Promise.all(exits);
	}
});

it.each(['commit', 'abort'])('fences a late %s after the pending lease expires', async outcome => {
	const old = coalesceRegeneration(store({ acquireTtl: 1 }));
	const current = coalesceRegeneration(store());
	const entered = Promise.withResolvers();
	const settle = Promise.withResolvers();
	const failure = new Error('old computation failed');
	const slow = old('page', async () => {
		entered.resolve();
		await settle.promise;
		if (outcome === 'abort') throw failure;
		return 'old';
	});
	try {
		await entered.promise;
		const redisKey = client.key(storePrefix + 'page');
		expect(await client.redis.pttl(redisKey)).toBeGreaterThan(0);
		await expect.poll(() => client.redis.exists(redisKey), { timeout: 5000 }).toBe(0);

		const successorEntered = Promise.withResolvers();
		const successorFinish = Promise.withResolvers();
		const winner = current('page', async () => {
			successorEntered.resolve();
			await successorFinish.promise;
			return 'new';
		});
		try {
			await successorEntered.promise;
			const marker = await client.redis.get(redisKey);
			expect(marker).not.toBeNull();
			settle.resolve();
			if (outcome === 'abort') await expect(slow).rejects.toBe(failure);
			else await expect(slow).resolves.toBe('old');
			expect(await client.redis.get(redisKey)).toBe(marker);
		} finally {
			successorFinish.resolve();
			await expect(winner).resolves.toBe('new');
		}
		const regenerate = () => { throw new Error('new result should be shared'); };
		await expect(old('page', regenerate)).resolves.toBe('new');
	} finally {
		settle.resolve();
		await slow.catch(() => {});
	}
});

it('releases failed work and shares its replacement until the result expires', async () => {
	const owner = coalesceRegeneration(store({ ttlSeconds: 1 }));
	const other = coalesceRegeneration(store({ ttlSeconds: 1 }));
	const error = new Error('could not render');
	const redisKey = client.key(storePrefix + 'page');
	await expect(owner('page', () => { throw error; })).rejects.toBe(error);
	expect(await client.redis.exists(redisKey)).toBe(0);
	await expect(other('page', () => 'first good result')).resolves.toBe('first good result');
	await expect(owner('page', () => 'unexpected')).resolves.toBe('first good result');
	await expect.poll(() => client.redis.exists(redisKey), { timeout: 5000 }).toBe(0);
	await expect(owner('page', () => 'refreshed')).resolves.toBe('refreshed');
	await expect(other('page', () => 'unexpected')).resolves.toBe('refreshed');
});

it('falls back without waiting for a stalled acquisition and releases a late lease', async () => {
	const available = store();
	const allowAcquire = Promise.withResolvers();
	const released = Promise.withResolvers();
	const run = coalesceRegeneration({
		async acquire(key) {
			await allowAcquire.promise;
			const slot = await available.acquire(key);
			if (!slot.acquired) return slot;
			return {
				...slot,
				async abort() {
					await slot.abort();
					released.resolve();
				}
			};
		}
	}, { waitMs: 30 });
	try {
		await expect(run('page', () => 'local')).resolves.toBe('local');
		expect(await client.redis.exists(client.key(storePrefix + 'page'))).toBe(0);
	} finally {
		allowAcquire.resolve();
		await released.promise;
	}
	expect(await client.redis.exists(client.key(storePrefix + 'page'))).toBe(0);
	await expect(coalesceRegeneration(available)('page', () => 'shared')).resolves.toBe('shared');
});

it('shares undefined and returns an unserializable value without leaving a pending slot', async () => {
	const owner = coalesceRegeneration(store());
	const peer = coalesceRegeneration(store());
	await expect(owner('undefined', () => undefined)).resolves.toBeUndefined();
	await expect(peer('undefined', () => null)).resolves.toBeUndefined();

	const circular = {};
	circular.self = circular;
	await expect(owner('circular', () => circular)).resolves.toBe(circular);
	expect(await client.redis.exists(client.key(storePrefix + 'circular'))).toBe(0);
	await expect(peer('circular', () => 'cacheable')).resolves.toBe('cacheable');
});
