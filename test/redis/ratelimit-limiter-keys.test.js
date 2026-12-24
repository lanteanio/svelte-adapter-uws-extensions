// Limiters with different limits on one client never share a bucket, while the
// same limiter on two servers does.

import { describe, it, expect, beforeEach, vi } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createRateLimit, createCompositeRateLimit } from '../../src/redis/ratelimit.js';

const from = (ip) => ({ getUserData: () => ({ ip }) });
const CHAT = { points: 30, interval: 10000 };
const LOGIN = { points: 5, interval: 900000 };
const left = async (limiter, ws, times) => {
	const out = [];
	for (let i = 0; i < times; i++) {
		const r = await limiter.consume(ws);
		out.push(r.allowed ? r.remaining : 'refused');
	}
	return out;
};

describe('limiters on one client', () => {
	let client;
	beforeEach(() => {
		vi.restoreAllMocks();
		client = mockRedisClient('test:');
	});

	for (const refill of ['window', 'sliding', 'gcra']) {
		it(`different limits count separately (${refill})`, async () => {
			const chat = createRateLimit(client, { ...CHAT, refill });
			const login = createRateLimit(client, { ...LOGIN, refill });
			const visitor = from('203.0.113.7');
			expect(await left(chat, visitor, 2)).toEqual([29, 28]);
			expect(await left(login, visitor, 2)).toEqual([4, 3]);
			expect(await left(chat, visitor, 6)).toEqual([27, 26, 25, 24, 23, 22]);
			// A used-up login limit refuses the login and nothing else.
			expect(await left(login, visitor, 4)).toEqual([2, 1, 0, 'refused']);
			expect((await chat.consume(visitor)).allowed).toBe(true);
		});
	}

	it('a ban, a reset and a clear stay with their limiter', async () => {
		const chat = createRateLimit(client, CHAT);
		const login = createRateLimit(client, { ...LOGIN, blockDuration: 60000 });
		const visitor = from('203.0.113.8');
		await left(login, visitor, 6);
		expect((await login.consume(visitor)).allowed).toBe(false);
		expect((await chat.consume(visitor)).allowed).toBe(true);
		await chat.ban('203.0.113.8', 60000);
		await chat.reset('203.0.113.8');
		await chat.clear();
		expect((await login.consume(visitor)).allowed).toBe(false);
		await login.unban('203.0.113.8');
		await login.clear();
		expect((await login.consume(visitor)).remaining).toBe(4);
	});

	it('the same limits share their buckets, across instances and between consume and consumeKey', async () => {
		const here = createRateLimit(client, { points: 25, interval: 60000 });
		const there = createRateLimit(client, { points: 25, interval: 60000 });
		const visitor = from('203.0.113.9');
		let ok = 0;
		for (let i = 0; i < 40; i++) {
			const limiter = i % 2 ? here : there;
			const verdict = i % 4 < 2 ? await limiter.consume(visitor) : await limiter.consumeKey('203.0.113.9');
			if (verdict.allowed) ok++;
		}
		expect(ok).toBe(25);
	});

	it('a tenant budget is kept apart by its limits too', async () => {
		const tenant = (ws) => ws.getUserData().org;
		const wide = createRateLimit(client, { points: 30, interval: 10000, budget: 'tenant', tenant });
		const narrow = createRateLimit(client, { points: 5, interval: 900000, budget: 'tenant', tenant });
		const ws = { getUserData: () => ({ ip: '203.0.113.10', org: 'acme' }) };
		expect((await narrow.consume(ws)).remaining).toBe(4);
		expect((await wide.consume(ws)).remaining).toBe(29);
		expect([...client._hashes.keys()].sort()).toEqual([
			'test:v1:ratelimit-tenant:30/10000/0:acme',
			'test:v1:ratelimit-tenant:5/900000/0:acme'
		]);
	});

	it('composite limiters that name a dimension alike but limit it differently count separately', async () => {
		const dims = (points) => ({
			address: { points, interval: 60000, keyBy: 'ip' },
			all: { points: 1000, interval: 60000, keyBy: () => 'everyone' }
		});
		const wide = createCompositeRateLimit(client, { dimensions: dims(30) });
		const narrow = createCompositeRateLimit(client, { dimensions: dims(5) });
		const visitor = from('203.0.113.11');
		expect((await narrow.consume(visitor)).remaining.address).toBe(4);
		expect((await wide.consume(visitor)).remaining.address).toBe(29);
		// The dimension with equal limits is one bucket for both.
		expect((await wide.consume(visitor)).remaining.all).toBe(997);
		// clear() empties the dimensions of its own limiter only.
		await wide.clear();
		expect((await narrow.peek(visitor)).remaining.address).toBe(3);
		expect((await wide.peek(visitor)).remaining.address).toBe(29);
	});

	it('clear() leaves limits alone that only start with the digits of its own', async () => {
		const pair = (create) => [create(3), create(30000)];
		const visitor = from('203.0.113.12');
		const single = pair((blockDuration) => createRateLimit(client, { points: 5, interval: 60000, blockDuration }));
		const composite = pair((blockDuration) => createCompositeRateLimit(client, { dimensions: {
			address: { points: 5, interval: 60000, blockDuration, keyBy: 'ip' },
			nobody: { points: 5, interval: 60000, blockDuration, keyBy: () => null }
		} }));
		for (const [short, long] of [single, composite]) {
			await short.consume(visitor);
			await long.consume(visitor);
			const before = client._hashes.size;
			await short.clear();
			expect(client._hashes.size).toBe(before / 2);
			await long.clear();
			expect(client._hashes.size).toBe(0);
		}
	});
});
