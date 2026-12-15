// Redis answers throughout. Another store has opened the breaker of ONE
// instance, or holds its only recovery probe. This work must still reach Redis:
// registrations, targeted sends, logouts, a leader's own lease.
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { WS_SESSION_ID } from 'svelte-adapter-uws/testing';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { mockWs } from '../../helpers/mock-ws.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { createConnectionRegistry } from '../../../src/redis/registry.js';
import { createDistributedSession } from '../../../src/redis/session.js';
import { createLeader } from '../../../src/redis/leader.js';

const wait = ms => new Promise(resolve => setTimeout(resolve, ms));

let clients, close, breaker;
beforeEach(async () => {
	clients = [];
	close = [];
	await resetBackendKeys(connect());
});
afterEach(async () => {
	await Promise.allSettled(close.map(stop => stop()));
	breaker?.destroy();
	vi.restoreAllMocks();
	await Promise.allSettled(clients.map(client => client.quit()));
});

function connect() {
	const client = createBackendClient({ keyPrefix: 'inttest-breaker-delivery:' });
	clients.push(client);
	return client;
}

async function open(state) {
	breaker.failure(new Error('another store failed'));
	if (state === 'probing') {
		// Reserve the probe in the transition itself. A registry heartbeat
		// can otherwise take the only slot before the next poll.
		let held;
		const unsubscribe = breaker.subscribe((_, next) => {
			if (next === 'probing') held = breaker.guard();
		});
		try { await expect.poll(() => held, { interval: 5 }).toBeTypeOf('function'); }
		finally { unsubscribe(); }
	}
	expect(breaker.state).toBe(state);
}

describe.each(['broken', 'probing'])('while the breaker of one instance is %s', state => {
	beforeEach(() => {
		breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: state === 'probing' ? 30 : 60_000 });
	});

	function registry(options) {
		const instance = createConnectionRegistry(connect(), {
			identify: ws => ws.getUserData().user,
			sessionIdentify: ws => ws.getUserData().app,
			heartbeat: 200, ttlSeconds: 30, requestTimeoutMs: 2000, ...options
		});
		close.push(() => instance.destroy());
		return instance;
	}

	const socket = id => mockWs({ user: 'alice', app: 'app', [WS_SESSION_ID]: id });

	// Both routes end at the newest socket now, and still do once the breaker
	// recovered and several heartbeats ran.
	async function reaches(peer, platform, ws) {
		for (const recovered of [false, true]) {
			if (recovered) { breaker.reset(); await wait(700); }
			platform.requested.length = 0;
			await peer.request('alice', 'ping');
			await peer.requestSession('app', 'ping');
			expect(platform.requested.map(request => request.ws)).toEqual([ws, ws]);
		}
	}

	async function pair() {
		const owner = registry({ breaker }), peer = registry();
		await owner.hooks.open(mockWs({}), { platform: mockPlatform() });
		await peer.hooks.open(mockWs({}), { platform: mockPlatform() });
		return { owner, peer };
	}

	it('routes to a new connection', async () => {
		const { owner, peer } = await pair();
		await open(state);
		const platform = mockPlatform(), ws = socket('first');
		await owner.hooks.open(ws, { platform });
		expect(breaker.state).toBe(state);
		await reaches(peer, platform, ws);
	});

	it('routes to a reconnect on the same instance that overlaps the old socket', async () => {
		const { owner, peer } = await pair();
		const platform = mockPlatform(), old = socket('old'), ws = socket('new');
		await owner.hooks.open(old, { platform });
		await open(state);
		await owner.hooks.open(ws, { platform });
		await owner.hooks.close(old, {});
		expect(breaker.state).toBe(state);
		await reaches(peer, platform, ws);
	});

	it('routes to a reconnect after the previous instance crashed', async () => {
		const { owner, peer } = await pair();
		const crashed = registry();
		await crashed.hooks.open(socket('old'), { platform: mockPlatform() });
		await crashed.destroy(); // No close hook ran, so both rows keep their TTL.
		await open(state);
		const platform = mockPlatform(), ws = socket('new');
		await owner.hooks.open(ws, { platform });
		expect(breaker.state).toBe(state);
		await reaches(peer, platform, ws);
	});

	it('routes to a second tab instead of the older one on another instance', async () => {
		const { owner, peer } = await pair();
		const other = registry();
		await other.hooks.open(socket('old'), { platform: mockPlatform() });
		await open(state);
		const platform = mockPlatform(), ws = socket('new');
		await owner.hooks.open(ws, { platform });
		expect(breaker.state).toBe(state);
		await reaches(peer, platform, ws);
	});

	it('delivers sendTo to another instance', async () => {
		const attributes = ws => ws.getUserData().user ? { room: 'main' } : {};
		const origin = registry({ breaker, attributes }), owner = registry({ attributes });
		const platform = mockPlatform();
		await origin.hooks.open(mockWs({}), { platform: mockPlatform() });
		await owner.hooks.open(socket('only'), { platform });
		await expect.poll(() => origin.sendTo({ room: 'main' }, 'topic', 'indexed')).toBe(1);
		await open(state);
		expect(await origin.sendTo({ room: 'main' }, 'topic', 'urgent')).toBe(1);
		await expect.poll(() => platform.sent.filter(frame => frame.event === 'urgent').length).toBe(1);
		expect(breaker.state).toBe(state);
	});

	it.each([
		['plain', {}],
		['indexed', { forgetUserId: data => data.user }],
		['tenant', { forgetIdentity: data => ({ tenantId: 't', userId: data.user }) }]
	])('revokes %s sessions', async (_, options) => {
		const store = createDistributedSession(connect(), { breaker, ...options });
		const reader = createDistributedSession(connect(), { ...options, refreshOnGet: false });
		for (const token of ['one', 'two', 'three']) await store.set(token, { user: token === 'three' ? 'bob' : 'alice' });
		await open(state);
		expect(await store.delete('one')).toBe(true);
		expect(await reader.get('one')).toBeNull();
		if (options.forgetUserId || options.forgetIdentity) {
			expect(await store.purgeUser('t', 'alice')).toBe(1);
			expect(await reader.get('two')).toBeNull();
		}
		expect(await reader.get('three')).not.toBeNull();
		await store.clear();
		expect(await reader.get('three')).toBeNull();
		expect(breaker.state).toBe(state);
	});

	it('gives a leader its own lease back on the tick after one lost renewal', async () => {
		const leaseMs = 1800, renewMs = 600;
		const client = connect();
		const leader = createLeader(client, { breaker, leaseMs, renewMs, onError() {} });
		await expect.poll(() => leader.isLeader()).toBe(true);
		const rival = createLeader(connect(), { leaseMs, renewMs, onError() {} });
		close.push(() => leader.stop(), () => rival.stop());
		await open(state);

		let lost = 0;
		const send = client.redis.sendCommand;
		client.redis.sendCommand = function (command, ...rest) {
			if (lost > 0 || !command.name.startsWith('eval')) return send.call(this, command, ...rest);
			lost++;
			command.reject(new Error('connection lost'));
			return command.promise;
		};
		let both = 0, gap = 0, last = performance.now();
		const end = last + 3 * leaseMs;
		while (last < end) {
			await wait(10);
			const now = performance.now();
			if (leader.isLeader() && rival.isLeader()) both++;
			if (!leader.isLeader() && !rival.isLeader()) gap += now - last;
			last = now;
		}
		expect(lost).toBe(1);
		expect(both).toBe(0);
		expect(gap).toBeGreaterThan(0);
		// Waiting for the lease to lapse would take at least leaseMs - renewMs.
		expect(gap).toBeLessThan(leaseMs - renewMs);
		expect(leader.isLeader()).toBe(true);
		expect(breaker.state).toBe(state);
	});
});
