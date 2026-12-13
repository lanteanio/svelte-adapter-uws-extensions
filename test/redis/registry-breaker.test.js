import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createConnectionRegistry } from '../../src/redis/registry.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';

describe('registry routing while another operation holds a probe', () => {
	let breaker, client, origin, owner, platform;

	beforeEach(() => {
		vi.useFakeTimers();
		client = mockRedisClient('gated:');
		breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 100 });
		platform = mockPlatform();
	});

	afterEach(async () => {
		await origin?.destroy();
		await owner?.destroy();
		breaker.destroy();
		vi.restoreAllMocks();
		vi.useRealTimers();
	});

	async function route({ gateOwner = false, attributes } = {}) {
		const options = { identify: ws => ws.getUserData().id, attributes };
		origin = createConnectionRegistry(client, { ...options, breaker: gateOwner ? undefined : breaker });
		owner = createConnectionRegistry(client, {
			...options, sessionIdentify: () => 'app-session', breaker: gateOwner ? breaker : undefined
		});
		await origin.hooks.open(mockWs({}), { platform: mockPlatform() });
		await owner.hooks.open(mockWs({ id: 'alice', sessionId: 'ws-session' }), { platform });
		await vi.advanceTimersByTimeAsync(0);
	}

	function holdProbe() {
		breaker.failure();
		vi.advanceTimersByTime(100);
		breaker.guard();
	}

	it.each([
		['send', r => r.send('alice', 'room', 'ping')],
		['sendCoalesced', r => r.sendCoalesced('alice', { key: 'k', topic: 'room', event: 'ping' })],
		['request', r => r.request('alice', 'ping')],
		['requestSession', r => r.requestSession('app-session', 'ping')]
	])('takes fresh admission for %s publication after lookup', async (method, send) => {
		await route();
		vi.spyOn(breaker, 'success').mockImplementationOnce(holdProbe);
		const publish = vi.spyOn(client.redis, 'publish');
		if (method.startsWith('request')) await expect(send(origin)).rejects.toMatchObject({ code: 'CIRCUIT_BROKEN' });
		else await send(origin);
		expect(publish).not.toHaveBeenCalled();
		expect(breaker.state).toBe('probing');
	});

	it('does not publish to cached attribute matches while probing', async () => {
		await route({ attributes: () => ({ room: 'main' }) });
		expect(await origin.sendTo({ room: 'main' }, 'room', 'ping')).toBe(1);
		holdProbe();
		const publish = vi.spyOn(client.redis, 'publish');
		expect(await origin.sendTo({ room: 'main' }, 'room', 'ping')).toBe(0);
		expect(publish).not.toHaveBeenCalled();
		expect(breaker.state).toBe('probing');
	});

	it('answers an accepted request without opening or settling a probe', async () => {
		await route({ gateOwner: true });
		platform.request = async () => {
			holdProbe();
			return { ok: true };
		};
		expect(await origin.request('alice', 'ping')).toEqual({ ok: true });
		expect(breaker.state).toBe('probing');
		expect(() => breaker.guard()).toThrow();
	});
});
