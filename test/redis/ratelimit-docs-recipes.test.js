import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import * as ratelimit from '../../src/redis/ratelimit.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { loadDocExample } from '../helpers/doc-example.js';
import { mockRedisClient } from '../helpers/mock-redis.js';

const page = 'docs/extensions/ratelimit.md';
const user = (userId, remoteAddress) => ({ getUserData: () => ({ userId, remoteAddress }) });

describe('documented rate limit recipes', () => {
	let now, redis;

	beforeEach(() => {
		now = 1_000_000;
		setRuntimeEnv({ clock: { now: () => now, monotonic: () => now, wallEpoch: () => now } });
		redis = mockRedisClient('docs:');
	});
	afterEach(() => resetRuntimeEnv());

	async function failureGate(succeeds) {
		const { limiter } = await loadDocExample(page, 'export const limiter', { modules: {
			'./redis.js': { redis }, 'svelte-adapter-uws-extensions/redis/ratelimit': ratelimit
		} });
		let attempts = 0;
		const { message } = await loadDocExample(page, 'charge a point only on failure', {
			globals: { limiter, handle: async () => { attempts++; return succeeds; } }
		});
		return { attempts: () => attempts, send: () => message(user('mallory', '198.51.100.1'), { data: 'guess' }) };
	}

	it('bans steady failures for blockDuration once the budget is spent', async () => {
		const gate = await failureGate(false);
		// 20 failures a second against a budget of 10.
		for (; now < 1_030_500; now += 50) await gate.send();
		expect(gate.attempts()).toBe(10);
		await gate.send();
		expect(gate.attempts()).toBe(11);
	});

	it('never charges successful requests', async () => {
		const gate = await failureGate(true);
		for (let i = 0; i < 50; i++) await gate.send();
		expect(gate.attempts()).toBe(50);
	});

	it('gives every user their own composite action budget', async () => {
		const alice = user('alice', '203.0.113.1'), bob = user('bob', '203.0.113.2');
		let limits;
		await loadDocExample(page, 'createCompositeRateLimit(redis', {
			modules: { 'svelte-adapter-uws-extensions/redis/ratelimit': { createCompositeRateLimit: (...args) => limits = ratelimit.createCompositeRateLimit(...args) } },
			globals: { redis, ws: alice }
		});
		for (let i = 1; i < 10; i++) expect((await limits.consume(alice)).allowed).toBe(true);
		expect(await limits.consume(alice)).toMatchObject({ allowed: false, tripped: 'action' });
		expect((await limits.consume(bob)).allowed).toBe(true);
	});

	it('shares one budget between visitors without a user id unless the key falls back to the address', async () => {
		const first = user(undefined, '203.0.113.1'), second = user(undefined, '203.0.113.2');
		const action = { points: 10, interval: 1000 };
		const shared = ratelimit.createCompositeRateLimit(redis, { dimensions: {
			action: { ...action, keyBy: ws => ws.getUserData().userId }, ip: { points: 300, interval: 60000, keyBy: 'ip' }
		} });
		const separate = ratelimit.createCompositeRateLimit(redis, { dimensions: {
			action: { ...action, keyBy: ws => { const { userId, remoteAddress } = ws.getUserData(); return userId ?? `ip:${remoteAddress}`; } },
			ip: { points: 300, interval: 60000, keyBy: 'ip' }
		} });
		for (const limits of [shared, separate]) for (let i = 0; i < 10; i++) expect((await limits.consume(first)).allowed).toBe(true);
		expect(await shared.consume(second)).toMatchObject({ allowed: false, tripped: 'action' });
		expect((await separate.consume(second)).allowed).toBe(true);
		expect((await separate.consume(first)).allowed).toBe(false);
	});
});
