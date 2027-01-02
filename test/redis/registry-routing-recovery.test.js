import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { WS_SESSION_ID } from 'svelte-adapter-uws/testing';
import { createConnectionRegistry } from '../../src/redis/registry.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { execMultiSlot } from '../../src/shared/cluster.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';
import { aroundOpens } from '../helpers/registry-open.js';

const flush = () => new Promise(resolve => setImmediate(resolve));
let client, intervals, registries;
beforeEach(() => {
	intervals = [];
	registries = [];
	client = mockRedisClient('route-recovery:');
	setRuntimeEnv({ timers: {
		setInterval(cb) { const h = { cb, unref() {} }; intervals.push(h); return h; },
		clearInterval(h) { h.cb = () => {}; }
	} });
});
afterEach(async () => { for (const r of registries) await r.destroy(); resetRuntimeEnv(); });
function registry(options = {}) {
	const r = createConnectionRegistry(client, { identify: ws => ws.getUserData().userId, heartbeat: 100, ...options });
	registries.push(r);
	return r;
}
function socket(sessionId, attrs = {}) { return mockWs({ userId: 'user', [WS_SESSION_ID]: sessionId, attrs }); }
async function tick(index = 0) { intervals[index].cb(); await flush(); }
async function reach(r, platform, ws) {
	await r.send('user', 'updates', 'changed', { n: 1 });
	await r.request('user', 'read', { n: 2 });
	expect(platform.sent.at(-1)).toMatchObject({ ws, event: 'changed', data: { n: 1 } });
	expect(platform.requested.at(-1)).toMatchObject({ ws, event: 'read', data: { n: 2 } });
}

it('restores the surviving no-attributes owner and routes peer sends and requests after latest owner closes', async () => {
	const a = registry(), b = registry(), peer = registry();
	const wa = socket('a'), wb = socket('b'), pa = mockPlatform();
	await a.hooks.open(wa, { platform: pa });
	await b.hooks.open(wb, { platform: mockPlatform() });
	await peer.hooks.open(mockWs({}), { platform: mockPlatform() });
	await b.hooks.close(wb);
	expect(await peer.lookup('user')).toBeNull();
	await tick();
	expect(await peer.lookup('user')).toMatchObject({ instanceId: a.instanceId, sessionId: 'a' });
	await reach(peer, pa, wa);
});

it('announces a heartbeat-restored row so peers route sendTo to the surviving owner again', async () => {
	const attributes = () => ({ tenantId: 't' });
	const a = registry({ attributes }), b = registry({ attributes }), peer = registry({ attributes });
	const wa = socket('a'), wb = socket('b'), pa = mockPlatform();
	await a.hooks.open(wa, { platform: pa });
	await b.hooks.open(wb, { platform: mockPlatform() });
	await peer.hooks.open(mockWs({}), { platform: mockPlatform() });
	// The immediate restore on the peer close fails; the heartbeat must finish it.
	const evalScript = client.redis.eval.bind(client.redis);
	let failed = 0;
	const spy = vi.spyOn(client.redis, 'eval').mockImplementation(async (script, ...args) => {
		if (failed === 0 && String(script).includes('REGISTRY_REFRESH')) { failed++; throw new Error('offline'); }
		return evalScript(script, ...args);
	});
	await b.hooks.close(wb);
	await expect.poll(() => failed).toBe(1);
	// The failed restore withdraws A's interim claim until a restore lands.
	await expect.poll(() => a.sendTo({ tenantId: 't' }, 'room', 'interim', 0)).toBe(0);
	spy.mockRestore();
	await peer.sendTo({ tenantId: 't' }, 'room', 'before', 1);
	expect(pa.sent.some(f => f.event === 'before')).toBe(false);
	await tick();
	await expect.poll(async () => {
		await peer.sendTo({ tenantId: 't' }, 'room', 'after', 2);
		return pa.sent.some(f => f.ws === wa && f.event === 'after');
	}).toBe(true);
});

it('repairs a failed initial registration without requiring another open', async () => {
	const a = registry(), wa = socket('a'), pa = mockPlatform();
	const back = aroundOpens(client.redis, async () => { throw new Error('offline'); });
	await a.hooks.open(wa, { platform: pa });
	expect(await a.lookup('user')).toBeNull();
	back();
	await tick();
	await reach(a, pa, wa);
});

it.each([true, false])('restores a lost app-session registration after breaker recovery, anonymous=%s', async anonymous => {
	const breaker = createCircuitBreaker({ failureThreshold: 1 });
	const owner = registry({ breaker, sessionIdentify: () => 'app' }), peer = registry();
	const ws = anonymous ? mockWs({}) : socket('first'), platform = mockPlatform();
	try {
		breaker.failure();
		const back = aroundOpens(client.redis, async () => { throw new Error('offline'); });
		await owner.hooks.open(ws, { platform });
		back();
		await tick();
		expect(await peer.lookupSession('app')).toBeNull();
		breaker.reset();
		await tick();
		expect(await peer.lookupSession('app')).toMatchObject({ instanceId: owner.instanceId });
		await peer.requestSession('app', 'read');
		expect(platform.requested.at(-1)?.ws).toBe(ws);
		await owner.hooks.close(ws);
		await tick();
		expect(await peer.lookupSession('app')).toBeNull();
	} finally { breaker.destroy(); }
});

it('does not overwrite or extend the TTL of a newer remote owner during heartbeat', async () => {
	const a = registry(), b = registry(), wa = socket('a'), wb = socket('b');
	await a.hooks.open(wa, { platform: mockPlatform() });
	const pb = mockPlatform();
	await b.hooks.open(wb, { platform: pb });
	const expire = vi.spyOn(client.redis, 'expire');
	await tick();
	expect(expire).not.toHaveBeenCalled();
	expect(await a.lookup('user')).toMatchObject({ instanceId: b.instanceId, sessionId: 'b' });
	await reach(a, pb, wb);
});

it('restores the captured attributes and current local transport after reconnect', async () => {
	const a = registry({ attributes: ws => ws.getUserData().attrs });
	const first = socket('first', { role: 'old' }), latest = socket('latest', { role: 'new' }), pa = mockPlatform();
	await a.hooks.open(first, { platform: pa });
	await a.hooks.open(latest, { platform: pa });
	latest.getUserData().attrs.role = 'mutated';
	await client.redis.del(client.key('conns:user'));
	await a.hooks.close(first);
	await tick();
	expect(await client.redis.hgetall(client.key('conns:user'))).toMatchObject({ sessionId: 'latest', attrs: '{"role":"new"}' });
	await reach(a, pa, latest);
});

it('retries a failed restoration on the next heartbeat', async () => {
	const a = registry(), wa = socket('a'), pa = mockPlatform();
	await a.hooks.open(wa, { platform: pa });
	await client.redis.del(client.key('conns:user'));
	const pipeline = client.redis.pipeline.bind(client.redis);
	client.redis.pipeline = () => { throw new Error('offline'); };
	await tick();
	client.redis.pipeline = pipeline;
	await tick();
	await reach(a, pa, wa);
});

for (const action of ['close', 'purge', 'replace', 'destroy']) {
	it(`a heartbeat waiting for the shared Redis budget cannot restore a stale socket after ${action}`, async () => {
		const a = registry({ sessionIdentify: () => 'app' }), wa = socket('a'), pa = mockPlatform();
		await a.hooks.open(wa, { platform: pa });
		const pipeline = client.redis.pipeline.bind(client.redis);
		const releases = [];
		client.redis.pipeline = () => {
			const pipe = pipeline();
			const exec = pipe.exec.bind(pipe);
			return new Proxy(pipe, { get(target, key) {
				if (key === 'exec') return () => new Promise(resolve => releases.push(async () => resolve(await exec())));
				return target[key];
			} });
		};
		const busy = Array.from({ length: 8 }, (_, i) => execMultiSlot(client.redis, [['get', 'hold:' + i]]));
		await tick();
		expect(releases).toHaveLength(8);
		if (action === 'close') await a.hooks.close(wa);
		else if (action === 'purge') await a.purgeUser(null, 'user');
		else if (action === 'destroy') { await a.destroy(); await client.redis.del(client.key('conns:user')); }
		else { await a.hooks.open(socket('latest'), { platform: pa }); await client.redis.del(client.key('conns:user')); }
		if (action !== 'purge') await client.redis.del(client.key('regsess:app'));
		client.redis.pipeline = pipeline;
		await Promise.all(releases.map(release => release()));
		await Promise.all(busy);
		await flush();
		expect(await a.lookup('user')).toBeNull();
		if (action !== 'purge') expect(await a.lookupSession('app')).toBeNull();
		if (action === 'replace') {
			await tick();
			expect(await a.lookup('user')).toMatchObject({ sessionId: 'latest' });
			expect(await a.lookupSession('app')).toMatchObject({ instanceId: a.instanceId });
		}
	});
}


it('keeps the active transport until close when replacement attributes throw', async () => {
	const a = registry({ attributes: ws => { if (ws.getUserData().attrs.reject) throw new Error('invalid attributes'); return { role: 'reader' }; } });
	const first = socket('first'), replacement = socket('replacement', { reject: true }), platform = mockPlatform();
	await a.hooks.open(first, { platform });
	await expect(a.hooks.open(replacement, { platform })).rejects.toThrow('invalid attributes');
	expect(a.size()).toBe(1);
	await reach(a, platform, first);
	await a.hooks.close(replacement);
	await client.redis.del(client.key('conns:user'));
	await tick();
	expect(await a.lookup('user')).toMatchObject({ sessionId: 'first' });
	await reach(a, platform, first);
	await a.hooks.close(first);
	await tick();
	expect(await a.lookup('user')).toBeNull();
});
