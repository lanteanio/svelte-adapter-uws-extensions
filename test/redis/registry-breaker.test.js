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
	])('delivers %s after its lookup without settling a probe that started meanwhile', async (method, send) => {
		await route();
		vi.spyOn(breaker, 'success').mockImplementationOnce(holdProbe);
		await send(origin);
		const reached = { send: platform.sent, sendCoalesced: platform.sentCoalesced }[method] ?? platform.requested;
		expect(reached).toHaveLength(1);
		expect(breaker.state).toBe('probing');
		expect(() => breaker.guard()).toThrow();
	});

	it.each(['broken', 'probing'])('delivers to cached attribute matches while %s', async state => {
		await route({ attributes: () => ({ room: 'main' }) });
		expect(await origin.sendTo({ room: 'main' }, 'room', 'ping')).toBe(1);
		if (state === 'probing') holdProbe();
		else breaker.failure();
		expect(await origin.sendTo({ room: 'main' }, 'room', 'urgent')).toBe(1);
		expect(platform.sent.filter(frame => frame.event === 'urgent')).toHaveLength(1);
		expect(breaker.state).toBe(state);
		expect(() => breaker.guard()).toThrow();
	});

	it('opens the circuit when an admitted sendTo fails', async () => {
		await route({ attributes: () => ({ room: 'main' }) });
		vi.spyOn(client.redis, 'publish').mockRejectedValueOnce(new Error('offline'));
		expect(await origin.sendTo({ room: 'main' }, 'room', 'ping')).toBe(0);
		expect(breaker.state).toBe('broken');
	});

	it('makes the owning peer drop its row when a tenant erasure is refused', async () => {
		const identity = { tenantId: 't', userId: 'alice' };
		const options = { identifyIdentity: ws => ws.getUserData().id ? identity : null };
		origin = createConnectionRegistry(client, { ...options, breaker });
		owner = createConnectionRegistry(client, options);
		await origin.hooks.open(mockWs({}), { platform: mockPlatform() });
		await owner.hooks.open(mockWs({ id: 'alice', sessionId: 'ws-session' }), { platform });
		expect(await owner.lookup(identity)).not.toBeNull();
		holdProbe();
		await expect(origin.purgeUser('t', 'alice')).rejects.toMatchObject({ code: 'ERASURE_INCOMPLETE', removed: 0 });
		await vi.advanceTimersByTimeAsync(0);
		expect(owner.size()).toBe(0);
		expect(await owner.lookup(identity)).toBeNull();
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

	it('still publishes forget after deleting the routing row when the breaker becomes probing or broken', async () => {
		await route();
		vi.spyOn(breaker, 'success').mockImplementationOnce(holdProbe);
		expect(await origin.purgeUser(null, 'alice')).toBe(1);
		await vi.advanceTimersByTimeAsync(0);
		expect(owner.size()).toBe(0);
		expect(breaker.state).toBe('probing');
		expect(() => breaker.guard()).toThrow();
	});
});
