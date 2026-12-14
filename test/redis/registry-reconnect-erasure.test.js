import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { WS_SESSION_ID } from 'svelte-adapter-uws/testing';
import { createConnectionRegistry } from '../../src/redis/registry.js';
import { SUBSCRIBER_RESTORED } from '../../src/shared/redis-subscriber.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';

const flush = async (turns = 4) => {
	for (let i = 0; i < turns; i++) await new Promise(resolve => setImmediate(resolve));
};

function wsWithSession(userData, sessionId) {
	const ws = mockWs(userData);
	ws.getUserData()[WS_SESSION_ID] = sessionId;
	return ws;
}

describe('registry erasure tombstone and subscriber reconnect reconciliation', () => {
	let wallMs;
	let monoMs;
	let intervals;
	let client;
	let registries;

	beforeEach(() => {
		wallMs = 1_700_000_000_000;
		monoMs = 10_000;
		intervals = [];
		registries = [];
		setRuntimeEnv({
			clock: {
				now: () => wallMs,
				wallEpoch: () => wallMs,
				monotonic: () => monoMs
			},
			timers: {
				setInterval(cb) {
					const handle = { cb, unref() {} };
					intervals.push(handle);
					return handle;
				},
				clearInterval(handle) {
					handle.cb = () => {};
				}
			}
		});
		client = mockRedisClient('reg-erasure:');
	});

	afterEach(async () => {
		for (const r of registries.splice(0)) await r.destroy();
		vi.restoreAllMocks();
		resetRuntimeEnv();
	});

	function createRegistry(source = client, options = {}) {
		const r = createConnectionRegistry(source, {
			identify: ws => ws.getUserData()?.userId,
			attributes: ws => ws.getUserData()?.attrs,
			ttlSeconds: 90,
			heartbeat: 30_000,
			...options
		});
		registries.push(r);
		return r;
	}

	async function tickAll() {
		for (const h of intervals) h.cb();
		await flush();
	}

	it('does not resurrect an erased user on heartbeat after a missed forget and retires local state', async () => {
		const ownerSubs = [];
		const ownerClient = {
			...client,
			duplicate(overrides) {
				const dup = client.duplicate(overrides);
				ownerSubs.push(dup);
				return dup;
			}
		};
		const owner = createRegistry(ownerClient);
		const eraser = createRegistry();
		const platformOwner = mockPlatform();

		const ws = wsWithSession({ userId: 'alice', attrs: { email: 'alice@example.test', role: 'member' } }, 's-alice');
		await owner.hooks.open(ws, { platform: platformOwner });
		await eraser.hooks.open(wsWithSession({ userId: 'admin', attrs: { role: 'admin' } }, 's-admin'), { platform: mockPlatform() });
		await flush();

		expect(owner.size()).toBe(1);
		expect(await eraser.lookup('alice')).toMatchObject({
			instanceId: owner.instanceId,
			sessionId: 's-alice',
			attrs: { email: 'alice@example.test', role: 'member' }
		});

		// Simulate owner's subscriber being disconnected while erasure happens so it misses `forget`.
		const ownerSub = ownerSubs[ownerSubs.length - 1];
		const savedChannels = new Set(ownerSub._subscribedChannels);
		ownerSub._subscribedChannels.clear();

		const publishedEvents = [];
		const probe = client.duplicate();
		probe.on('message', (_ch, raw) => publishedEvents.push(JSON.parse(raw)));
		await probe.subscribe(client.key('__registry-events'));

		expect(await eraser.purgeUser(null, 'alice')).toBe(1);
		await flush();

		// Owner missed the forget event and still holds alice locally.
		expect(owner.size()).toBe(1);
		// Redis hash keeps only a bounded-TTL non-PII tombstone field.
		const rawAfterPurge = await client.redis.hgetall(client.key('conns:alice'));
		expect(rawAfterPurge.instanceId).toBeUndefined();
		expect(rawAfterPurge.sessionId).toBeUndefined();
		expect(rawAfterPurge.attrs).toBeUndefined();
		expect(rawAfterPurge.ts).toBeUndefined();
		expect(Number(rawAfterPurge.__erased__)).toBeGreaterThan(0);
		const pttl = await client.redis.pttl(client.key('conns:alice'));
		expect(pttl).toBeGreaterThan(0);
		expect(pttl).toBeLessThanOrEqual(90_000);

		publishedEvents.length = 0;

		// Next heartbeat on owner must NOT recreate the row or broadcast `open`; it retires alice locally.
		await tickAll();
		expect(owner.size()).toBe(0);
		expect(await eraser.lookup('alice')).toBeNull();
		expect(await owner.lookup('alice')).toBeNull();
		expect(publishedEvents.filter(e => e.type === 'open' && e.userId === 'alice')).toEqual([]);
		expect(await owner.sendTo({ email: 'alice@example.test' }, 'updates', 'ping', {})).toBe(0);
		expect(await eraser.sendTo({ email: 'alice@example.test' }, 'updates', 'ping', {})).toBe(0);

		for (const ch of savedChannels) ownerSub._subscribedChannels.add(ch);
		await probe.quit();
	});

	it('prevents resurrection even when the owner wall clock ran ahead of the eraser', async () => {
		const ownerSubs = [];
		const ownerClient = {
			...client,
			duplicate(overrides) {
				const dup = client.duplicate(overrides);
				ownerSubs.push(dup);
				return dup;
			}
		};
		const owner = createRegistry(ownerClient);
		const eraser = createRegistry();

		// Owner opens with a wall clock 60s ahead.
		wallMs += 60_000;
		await owner.hooks.open(wsWithSession({ userId: 'skewed', attrs: { email: 'skew@example.test' } }, 's-skew'), { platform: mockPlatform() });
		ownerSubs[ownerSubs.length - 1]._subscribedChannels.clear();

		// Eraser runs with wall clock 60s behind.
		wallMs -= 60_000;
		expect(await eraser.purgeUser(null, 'skewed')).toBe(1);

		await tickAll();
		expect(owner.size()).toBe(0);
		expect(await eraser.lookup('skewed')).toBeNull();
	});

	it('allows legitimate re-login immediately after erasure and survives subsequent heartbeats', async () => {
		const owner = createRegistry();
		const eraser = createRegistry();
		const platform = mockPlatform();

		const ws1 = wsWithSession({ userId: 'bob', attrs: { role: 'old' } }, 's-1');
		await owner.hooks.open(ws1, { platform });
		expect(await eraser.purgeUser(null, 'bob')).toBe(1);
		expect(await owner.lookup('bob')).toBeNull();

		// Re-login in the exact same millisecond after erasure (within tombstone TTL).
		const ws2 = wsWithSession({ userId: 'bob', attrs: { role: 'new' } }, 's-2');
		await owner.hooks.open(ws2, { platform });

		expect(owner.size()).toBe(1);
		expect(await owner.lookup('bob')).toMatchObject({
			instanceId: owner.instanceId,
			sessionId: 's-2',
			attrs: { role: 'new' }
		});
		const rawAfterRelogin = await client.redis.hgetall(client.key('conns:bob'));
		expect(rawAfterRelogin.__erased__).toBeUndefined();

		// Survives multiple heartbeats.
		wallMs += 30_000;
		monoMs += 30_000;
		await tickAll();
		expect(owner.size()).toBe(1);
		expect(await eraser.lookup('bob')).toMatchObject({
			instanceId: owner.instanceId,
			sessionId: 's-2',
			attrs: { role: 'new' }
		});

		// Routing works cleanly for the fresh login.
		await eraser.send('bob', 'updates', 'welcome', { ok: true });
		await flush();
		expect(platform.sent.filter(f => f.ws === ws2 && f.event === 'welcome')).toHaveLength(1);
	});

	it('reconciles remoteIndex on SUBSCRIBER_RESTORED without an empty window and respects live events during SCAN', async () => {
		const peerSubs = [];
		const peerClient = {
			...client,
			duplicate(overrides) {
				const dup = client.duplicate(overrides);
				peerSubs.push(dup);
				return dup;
			}
		};
		const ownerA = createRegistry();
		const peer = createRegistry(peerClient);
		const platformA = mockPlatform();

		const wsKeep = wsWithSession({ userId: 'keep', attrs: { cohort: 'c1' } }, 's-keep');
		const wsGone = wsWithSession({ userId: 'gone', attrs: { cohort: 'c1' } }, 's-gone');
		await ownerA.hooks.open(wsKeep, { platform: platformA });
		await ownerA.hooks.open(wsGone, { platform: platformA });
		await peer.hooks.open(wsWithSession({ userId: 'viewer', attrs: { cohort: 'other' } }, 's-view'), { platform: mockPlatform() });
		await flush();

		expect(await peer.sendTo({ cohort: 'c1' }, 'room', 'before', 1)).toBe(2);

		// Disconnect peer's subscriber so it misses gone's erasure and added's open.
		const peerSub = peerSubs[peerSubs.length - 1];
		const savedChannels = new Set(peerSub._subscribedChannels);
		peerSub._subscribedChannels.clear();

		expect(await ownerA.purgeUser(null, 'gone')).toBe(1);
		const wsAdded = wsWithSession({ userId: 'added', attrs: { cohort: 'c1' } }, 's-added');
		await ownerA.hooks.open(wsAdded, { platform: platformA });
		await flush();

		// Re-attach subscriber and pause the reconciliation SCAN's HGETALL pipeline mid-flight.
		for (const ch of savedChannels) peerSub._subscribedChannels.add(ch);
		const origPipeline = client.redis.pipeline.bind(client.redis);
		let releasePipe;
		const pipeStarted = new Promise(resolve => {
			vi.spyOn(client.redis, 'pipeline').mockImplementation(() => {
				const pipe = origPipeline();
				const origExec = pipe.exec.bind(pipe);
				return new Proxy(pipe, {
					get(target, key) {
						if (key === 'exec') {
							return async () => {
								const rows = await origExec();
								resolve();
								return new Promise(done => { releasePipe = () => done(rows); });
							};
						}
						return target[key];
					}
				});
			});
		});

		peerSub._listeners.get(SUBSCRIBER_RESTORED)();
		await pipeStarted;

		// While SCAN is in flight, remoteIndex must NOT be empty (no blackhole window).
		platformA.reset();
		expect(await peer.sendTo({ cohort: 'c1' }, 'room', 'mid-scan', 2)).toBe(2);

		// A live `open` and a live `forget` arrive while SCAN is paused.
		const wsLive = wsWithSession({ userId: 'live-during-scan', attrs: { cohort: 'c1' } }, 's-live');
		await ownerA.hooks.open(wsLive, { platform: platformA });
		expect(await ownerA.purgeUser(null, 'keep')).toBe(1);
		await flush();

		// Complete the paused SCAN.
		vi.restoreAllMocks();
		releasePipe();
		await flush();

		// After atomic reconcile swap: `gone` and live-erased `keep` are absent; `added` and `live-during-scan` are indexed.
		platformA.reset();
		expect(await peer.sendTo({ cohort: 'c1' }, 'room', 'after', 3)).toBe(2);
		await flush();
		const deliveredSockets = platformA.sent.filter(f => f.event === 'after').map(f => f.ws);
		expect(deliveredSockets).toContain(wsAdded);
		expect(deliveredSockets).toContain(wsLive);
		expect(deliveredSockets).not.toContain(wsKeep);
		expect(deliveredSockets).not.toContain(wsGone);
	});

	it('retires erased local registrations immediately on SUBSCRIBER_RESTORED', async () => {
		const ownerSubs = [];
		const ownerClient = {
			...client,
			duplicate(overrides) {
				const dup = client.duplicate(overrides);
				ownerSubs.push(dup);
				return dup;
			}
		};
		const owner = createRegistry(ownerClient, { attributes: undefined });
		const eraser = createRegistry(client, { attributes: undefined });

		await owner.hooks.open(wsWithSession({ userId: 'local-erased' }, 's-le'), { platform: mockPlatform() });
		ownerSubs[ownerSubs.length - 1]._subscribedChannels.clear();
		expect(await eraser.purgeUser(null, 'local-erased')).toBe(1);
		expect(owner.size()).toBe(1);

		// Reconnect triggers immediate retirement without waiting for the 30s heartbeat timer.
		ownerSubs[ownerSubs.length - 1]._listeners.get(SUBSCRIBER_RESTORED)();
		await flush();
		expect(owner.size()).toBe(0);
		expect(await eraser.lookup('local-erased')).toBeNull();
	});

	it('keeps tombstone fields invisible to lookup, routing, bootstrap, and qualified legacy checks', async () => {
		const legacy = createRegistry();
		const qualified = createConnectionRegistry(client, {
			identifyIdentity: ws => ws.getUserData()?.identity,
			heartbeat: 30_000,
			ttlSeconds: 90
		});
		registries.push(qualified);

		await legacy.hooks.open(wsWithSession({ userId: 'u-tom', attrs: { team: 'alpha' } }, 's-1'), { platform: mockPlatform() });
		await qualified.hooks.open(wsWithSession({ identity: { tenantId: 't1', userId: 'u-tom' } }, 's-2'), { platform: mockPlatform() });

		expect(await legacy.purgeUser(null, 'u-tom')).toBe(1);
		// Second purge returns 0 (tombstone does not count as a live row).
		expect(await legacy.purgeUser(null, 'u-tom')).toBe(0);
		expect(await legacy.lookup('u-tom')).toBeNull();
		await expect(legacy.request('u-tom', 'ping')).rejects.toThrow(/offline/);

		// Qualified purge succeeds without false legacyResidue on the tombstone-only legacy key.
		expect(await qualified.purgeUser('t1', 'u-tom')).toBe(1);

		// A freshly booted registry bootstrapping from Redis ignores tombstone-only hashes.
		const fresh = createRegistry();
		await fresh.hooks.open(wsWithSession({ userId: 'other', attrs: { team: 'beta' } }, 's-3'), { platform: mockPlatform() });
		await flush();
		expect(await fresh.sendTo({ team: 'alpha' }, 'room', 'ping', {})).toBe(0);
	});
});
