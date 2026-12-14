import { describe, it, expect, afterEach, vi } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockWs } from '../helpers/mock-ws.js';
import { createRevocation, RevocationError } from '../../src/redis/revocation.js';

function stubRevocationRedis(client, { onRetire } = {}) {
	client.redis.eval = async (_script, numKeys, ...args) => {
		const op = args[numKeys];
		if (op === 'observe') return ['ok', '', ''];
		if (op === 'register') return ['ok', 0];
		if (op === 'read') return ['ok', 0, 0, Date.now(), []];
		if (op === 'ack') return ['ok'];
		if (op === 'retire') {
			if (onRetire) return onRetire();
			return ['ok'];
		}
		return ['ok'];
	};
}

describe('redis revocation destroy() timer cleanup', () => {
	afterEach(() => {
		vi.useRealTimers();
		vi.restoreAllMocks();
	});

	it('clears all row hold timers when destroy() fails on Redis retire', async () => {
		vi.useFakeTimers();
		const client = mockRedisClient('rev-destroy:');
		stubRevocationRedis(client, {
			onRetire: () => { throw new Error('redis unavailable'); }
		});
		const released = [];
		const rev = createRevocation(client, {
			key: (data) => data.userId,
			secret: new Uint8Array(32).fill(7),
			workerId: 'worker-1',
			pollIntervalMs: 500,
			holdWindowMs: 60_000,
			releaseHeld: (id) => { released.push(id); }
		});

		await rev.ready();
		const ws1 = mockWs({ userId: 'alice' });
		const ws2 = mockWs({ userId: 'bob' });
		expect(rev.hooks.open(ws1)).toBe(true);
		expect(rev.hooks.open(ws2)).toBe(true);

		// Recoverable drops schedule per-row holdWindowMs timers.
		rev.hooks.close(ws1, { code: 1006 });
		rev.hooks.close(ws2, { code: 1006 });
		expect(vi.getTimerCount()).toBeGreaterThanOrEqual(2);

		const err = await rev.destroy().catch((e) => e);
		expect(err).toBeInstanceOf(RevocationError);
		expect(err.code).toBe('transport_unavailable');
		expect(released).toEqual(['alice', 'bob']);
		// Poll timer and every row hold timer must be cleared despite the throw.
		expect(vi.getTimerCount()).toBe(0);
	});

	it('clears row hold timers when destroy() fails during releaseHeld', async () => {
		vi.useFakeTimers();
		const client = mockRedisClient('rev-destroy-release:');
		stubRevocationRedis(client);
		let failRelease = false;
		const rev = createRevocation(client, {
			key: (data) => data.userId,
			secret: new Uint8Array(32).fill(9),
			workerId: 'worker-2',
			pollIntervalMs: 500,
			holdWindowMs: 60_000,
			releaseHeld: () => {
				if (failRelease) throw new Error('release failed');
			}
		});

		await rev.ready();
		const ws = mockWs({ userId: 'carol' });
		expect(rev.hooks.open(ws)).toBe(true);
		rev.hooks.close(ws, { code: 1006 });
		expect(vi.getTimerCount()).toBeGreaterThanOrEqual(1);

		failRelease = true;
		const err = await rev.destroy().catch((e) => e);
		expect(err).toBeInstanceOf(RevocationError);
		expect(err.code).toBe('close_failed');
		expect(vi.getTimerCount()).toBe(0);
	});
});
