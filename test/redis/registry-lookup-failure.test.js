import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { WS_SESSION_ID } from 'svelte-adapter-uws/testing';
import { createConnectionRegistry } from '../../src/redis/registry.js';
import { createCircuitBreaker, CircuitBrokenError } from '../../src/shared/breaker.js';
import { createMetrics } from '../../src/prometheus/index.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';

let client, breaker, metrics, registry, platform;
beforeEach(() => { client = mockRedisClient('lookup:'); });
afterEach(async () => { await registry?.destroy(); breaker?.destroy(); breaker = undefined; vi.restoreAllMocks(); });

const refused = () => Object.assign(new Error('ERR refused'), { command: { name: 'hgetall', args: ['lookup:conns:secret-user'] } });

const failures = {
	'a failing read': {
		start: () => { vi.spyOn(client.redis, 'hgetall').mockImplementation(async () => { throw refused(); }); },
		cause: { message: 'ERR refused', command: { name: 'hgetall' } }
	},
	'an open breaker': {
		start: () => { breaker.failure(new Error('down')); },
		cause: { code: 'CIRCUIT_BROKEN' }
	}
};
const identities = {
	'a user id': { options: { identify: ws => ws.getUserData().userId }, target: 'user' },
	'a tenant identity': {
		options: { identifyIdentity: ws => ws.getUserData().userId ? { tenantId: 't', userId: ws.getUserData().userId } : null },
		target: { tenantId: 't', userId: 'user' }
	}
};

async function open({ options }, connected) {
	metrics = createMetrics();
	breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
	platform = mockPlatform();
	registry = createConnectionRegistry(client, { ...options, sessionIdentify: ws => ws.getUserData().app, heartbeat: 60000, breaker, metrics });
	const ws = mockWs(connected ? { userId: 'user', app: 'app', [WS_SESSION_ID]: 'socket' } : {});
	await registry.hooks.open(ws, { platform });
	return ws;
}
const count = async (name, result) => Number(new RegExp(`^${name}\\{result="${result}"\\} (\\d+)`, 'm').exec(await metrics.serialize())?.[1] ?? 0);

describe.each(Object.entries(failures))('registry with %s', (_failure, { start, cause }) => {
	describe.each(Object.entries(identities))('for %s', (_identity, identity) => {
		const requests = [
			['request', () => registry.request(identity.target, 'ping', 1)],
			['requestSession', () => registry.requestSession('app', 'ping', 1)]
		];
		const sends = [
			['send', 'push_sends_total', 'sent', () => registry.send(identity.target, 'room', 'ping', 1)],
			['sendCoalesced', 'push_coalesced_total', 'sentCoalesced', () => registry.sendCoalesced(identity.target, { key: 'k', topic: 'room', event: 'ping', data: 1 })]
		];

		it.each(requests)('%s rejects with its own code when no socket is here', async (_method, call) => {
			await open(identity, false);
			start();
			const error = await call().catch(err => err);
			expect(error).toMatchObject({ name: 'Error', code: 'REGISTRY_LOOKUP_FAILED', cause });
			// svelte-realtime releases without the code go by the text of the error.
			expect(error.message).toMatch(/offline/);
			expect(error.message).not.toMatch(/timed out/i);
			expect(error.message + error.cause.message + JSON.stringify(error)).not.toContain('secret-user');
			expect(await count('push_requests_total', 'error')).toBe(1);
			expect(await count('push_requests_total', 'offline')).toBe(0);
		});

		it.each(requests)('%s reaches a socket on this instance', async (_method, call) => {
			const ws = await open(identity, true);
			start();
			await call();
			expect(platform.requested).toMatchObject([{ ws, event: 'ping', data: 1 }]);
			expect(await count('push_requests_total', 'ok')).toBe(1);
		});

		it.each(sends)('%s resolves and counts an error when no socket is here', async (_method, metric, _frames, call) => {
			await open(identity, false);
			start();
			await expect(call()).resolves.toBeUndefined();
			expect(await count(metric, 'error')).toBe(1);
			expect(await count(metric, 'offline')).toBe(0);
		});

		it.each(sends)('%s reaches a socket on this instance', async (_method, metric, frames, call) => {
			const ws = await open(identity, true);
			start();
			await call();
			expect(platform[frames]).toMatchObject([{ ws, topic: 'room', event: 'ping', data: 1 }]);
			expect(await count(metric, 'self')).toBe(1);
		});

		it('does not deliver to a socket that has closed', async () => {
			const ws = await open(identity, true);
			await registry.hooks.close(ws, { platform });
			start();
			for (const [, call] of requests) await expect(call()).rejects.toMatchObject({ code: 'REGISTRY_LOOKUP_FAILED' });
			for (const [, metric, , call] of sends) { await call(); expect(await count(metric, 'error')).toBe(1); }
			expect(platform.requested).toEqual([]);
		});

		it('keeps answering null from lookup and lookupSession', async () => {
			await open(identity, true);
			start();
			expect(await registry.lookup(identity.target)).toBeNull();
			expect(await registry.lookupSession('app')).toBeNull();
		});
	});
});

it.each([
	['request', 'push_requests_total', () => registry.request('user', 'ping')],
	['requestSession', 'push_requests_total', () => registry.requestSession('app', 'ping')],
	['send', 'push_sends_total', () => registry.send('user', 'room', 'ping')],
	['sendCoalesced', 'push_coalesced_total', () => registry.sendCoalesced('user', { key: 'k', topic: 'room', event: 'ping' })]
])('%s still reports a user without a row as offline', async (method, metric, call) => {
	await open(identities['a user id'], false);
	if (method.startsWith('request')) await expect(call()).rejects.toMatchObject({ code: 'REGISTRY_TARGET_OFFLINE' });
	else await call();
	expect(await count(metric, 'offline')).toBe(1);
	expect(await count(metric, 'error')).toBe(0);
});

it.each(['request', 'requestSession', 'send', 'sendCoalesced'])('%s reports the shutdown when the registry was destroyed during a failing lookup', async (method) => {
	await open(identities['a user id'], true);
	const read = Promise.withResolvers();
	vi.spyOn(client.redis, 'hgetall').mockImplementation(() => read.promise);
	const call = {
		request: () => registry.request('user', 'ping'),
		requestSession: () => registry.requestSession('app', 'ping'),
		send: () => registry.send('user', 'room', 'ping'),
		sendCoalesced: () => registry.sendCoalesced('user', { key: 'k', topic: 'room', event: 'ping' })
	}[method]();
	const outcome = expect(call).rejects.toMatchObject({ code: 'REGISTRY_DESTROYED' });
	await registry.destroy();
	read.reject(new CircuitBrokenError());
	await outcome;
	expect(platform.requested.length + platform.sent.length + platform.sentCoalesced.length).toBe(0);
});
