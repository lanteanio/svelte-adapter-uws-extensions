import { randomUUID } from 'node:crypto';
import { afterAll, afterEach, beforeAll, beforeEach, expect, it, vi } from 'vitest';
import { WS_SESSION_ID } from 'svelte-adapter-uws/testing';
import { createConnectionRegistry } from '../../../src/redis/registry.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../../src/shared/runtime.js';
import { createBackendClient, resetBackendKeys, isClusterBackend } from '../helpers/backend.js';
import { waitRedisMs } from '../helpers/backend-clock.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { mockWs } from '../../helpers/mock-ws.js';

let client, registries, intervals;
beforeAll(() => { client = createBackendClient({ keyPrefix: 'inttest-registry-routing:' }); });
beforeEach(async () => {
	await resetBackendKeys(client);
	registries = [];
	intervals = [];
	setRuntimeEnv({ timers: {
		setInterval(cb, delay) { const handle = { cb, unref() {} }; if (delay === 100) intervals.push(handle); return handle; },
		clearInterval(handle) { handle.cb = () => {}; }
	} });
});
afterEach(async () => { for (const r of registries) await r.destroy(); resetRuntimeEnv(); });
afterAll(async () => { await client.quit(); });
function registry(options = {}, backend = client) {
	const r = createConnectionRegistry(backend, { identify: ws => ws.getUserData().userId, heartbeat: 100, ...options });
	registries.push(r);
	return r;
}
function socket(sessionId) { return mockWs({ userId: 'user', [WS_SESSION_ID]: sessionId }); }
async function restored(r, sessionId) {
	await expect.poll(async () => (await r.lookup('user'))?.sessionId).toBe(sessionId);
}
async function reached(peer, platform, ws) {
	await peer.send('user', 'updates', 'changed', { n: 1 });
	await expect.poll(() => platform.sent.length).toBe(1);
	expect(platform.sent[0]).toMatchObject({ ws, event: 'changed', data: { n: 1 } });
	await peer.request('user', 'read', { n: 2 });
	expect(platform.requested[0]).toMatchObject({ ws, event: 'read', data: { n: 2 } });
}
it('restores no-attributes routing to the surviving owner after the latest owner closes', async () => {
	const a = registry(), b = registry(), peer = registry(), wa = socket('a'), wb = socket('b'), pa = mockPlatform();
	await a.hooks.open(wa, { platform: pa });
	await b.hooks.open(wb, { platform: mockPlatform() });
	await peer.hooks.open(mockWs({}), { platform: mockPlatform() });
	await b.hooks.close(wb);
	expect(await peer.lookup('user')).toBeNull();
	intervals[0].cb();
	await restored(peer, 'a');
	expect(await client.redis.ttl(client.key('conns:user'))).toBeGreaterThan(0);
	await reached(peer, pa, wa);
});
it('lets a newer remote owner expire instead of renewing it, then recovers the surviving socket', async () => {
	const a = registry(), b = registry(), peer = registry(), wa = socket('a'), wb = socket('b'), pa = mockPlatform();
	await a.hooks.open(wa, { platform: pa });
	await b.hooks.open(wb, { platform: mockPlatform() });
	await peer.hooks.open(mockWs({}), { platform: mockPlatform() });
	await client.redis.pexpire(client.key('conns:user'), 100);
	intervals[0].cb();
	await waitRedisMs(client, 200);
	expect(await peer.lookup('user')).toBeNull();
	intervals[0].cb();
	await restored(peer, 'a');
	await reached(peer, pa, wa);
});
it('leaves a newer app-session owner untouched and recovers anonymous routing after it expires', async () => {
	const opts = { sessionIdentify: () => 'app' };
	const a = registry(opts), b = registry(opts), peer = registry(), first = mockWs({}), platform = mockPlatform();
	await a.hooks.open(first, { platform });
	await b.hooks.open(mockWs({}), { platform: mockPlatform() });
	await peer.hooks.open(mockWs({}), { platform: mockPlatform() });
	const key = client.key('regsess:app');
	expect(await peer.lookupSession('app')).toMatchObject({ instanceId: b.instanceId });
	await client.redis.pexpire(key, 500);
	intervals[0].cb();
	await waitRedisMs(client, 750);
	expect(await peer.lookupSession('app')).toBeNull();
	intervals[0].cb();
	await expect.poll(async () => (await peer.lookupSession('app'))?.instanceId).toBe(a.instanceId);
	expect(await client.redis.ttl(key)).toBeGreaterThan(0);
	await peer.requestSession('app', 'read');
	expect(platform.requested.at(-1)?.ws).toBe(first);
	await a.hooks.close(first);
	intervals[0].cb();
	expect(await peer.lookupSession('app')).toBeNull();
});

it('preserves a foreign owner that arrives immediately before the repair reaches Redis', async () => {
	const a = registry(), b = registry(), wa = socket('a'), wb = socket('b'), pb = mockPlatform();
	await a.hooks.open(wa, { platform: mockPlatform() });
	await b.hooks.open(wb, { platform: pb });
	await client.redis.del(client.key('conns:user'));
	const pipeline = client.redis.pipeline.bind(client.redis);
	let complete;
	const completed = new Promise(resolve => { complete = resolve; });
	client.redis.pipeline = () => {
		const pipe = pipeline();
		return new Proxy(pipe, { get(target, key) {
			if (key === 'exec') return async () => {
				await client.redis.hset(client.key('conns:user'), 'instanceId', b.instanceId, 'sessionId', 'b', 'ts', 1);
				await client.redis.expire(client.key('conns:user'), 90);
				try { return await target.exec(); } finally { complete(); }
			};
			return target[key];
		} });
	};
	try { intervals[0].cb(); await completed; await restored(a, 'b'); }
	finally { client.redis.pipeline = pipeline; }
	await reached(a, pb, wb);
});
it('restores captured attributes from an absent row and takes over a row this instance left behind', async () => {
	const a = registry({ attributes: () => ({ role: 'reader' }) }), wa = socket('a');
	await a.hooks.open(wa, { platform: mockPlatform() });
	await client.redis.del(client.key('conns:user'));
	intervals[0].cb();
	await restored(a, 'a');
	expect(await client.redis.hget(client.key('conns:user'), 'attrs')).toBe('{"role":"reader"}');
	await client.redis.hset(client.key('conns:user'), 'sessionId', 'left behind', 'attrs', '{"role":"old"}');
	await client.redis.pexpire(client.key('conns:user'), 1000);
	intervals[0].cb();
	await restored(a, 'a');
	expect(await client.redis.hget(client.key('conns:user'), 'attrs')).toBe('{"role":"reader"}');
	expect(await client.redis.ttl(client.key('conns:user'))).toBeGreaterThan(1);
});

it('reports a refused repair command and retries after the backend row becomes usable', async () => {
	const errors = [];
	const breaker = { state: 'healthy', isHealthy: true, guard() {}, success() {}, failure(error) { errors.push(error); }, subscribe() { return () => {}; } };
	const a = registry({ breaker }), peer = registry(), wa = socket('a'), pa = mockPlatform();
	await a.hooks.open(wa, { platform: pa });
	await peer.hooks.open(mockWs({}), { platform: mockPlatform() });
	await client.redis.del(client.key('conns:user'));
	await client.redis.set(client.key('conns:user'), 'wrong type');
	intervals[0].cb();
	await expect.poll(() => errors.length).toBe(1);
	expect(errors[0].message).toContain('WRONGTYPE');
	await client.redis.del(client.key('conns:user'));
	intervals[0].cb();
	await restored(peer, 'a');
	await reached(peer, pa, wa);
});

it('announces a row restored after a peer close from the script, so peers route sendTo to the surviving socket', async ({ onTestFinished }) => {
	const keyPrefix = 'restored-owner:' + randomUUID() + ':';
	const options = { attributes: () => ({ role: 'reader' }), keyPrefix };
	const a = registry(options), b = registry(options);
	const wa = socket('a'), wb = socket('b'), pa = mockPlatform(), pb = mockPlatform();
	// Observe the routing peer's own subscriber. A write reply on the row's
	// owner can arrive before another Cluster node forwards that event.
	const messages = [];
	const observed = Object.create(client);
	observed.duplicate = (...args) => {
		const sub = client.duplicate(...args);
		sub.on('message', (channel, raw) => {
			if (channel === client.key(keyPrefix + '__registry-events')) messages.push(raw);
		});
		return sub;
	};
	const peer = registry(options, observed);
	const commands = vi.spyOn(client.redis, 'sendCommand');
	onTestFinished(() => commands.mockRestore());
	const open = owner => JSON.stringify({ type: 'open', userId: 'user', instanceId: owner.instanceId, attrs: { role: 'reader' } });
	const close = owner => JSON.stringify({ type: 'close', userId: 'user', instanceId: owner.instanceId });
	const expected = [];
	async function observe(...events) {
		expected.push(...events);
		await expect.poll(() => messages).toEqual(expected);
	}
	async function sendOnce(event, platform, ws) {
		expect(await peer.sendTo({ role: 'reader' }, 'room', event, 1)).toBe(1);
		await expect.poll(() => platform.sent.some(frame => frame.ws === ws && frame.event === event)).toBe(true);
	}
	await peer.hooks.open(mockWs({}), { platform: mockPlatform() });
	await a.hooks.open(wa, { platform: pa });
	await observe(open(a));
	await sendOnce('initial', pa, wa);
	await b.hooks.open(wb, { platform: pb });
	await observe(open(b));
	await sendOnce('replacement', pb, wb);
	await b.hooks.close(wb);
	await restored(peer, 'a');
	await observe(close(b), open(a));
	await sendOnce('restored', pa, wa);
	await a.hooks.close(wa);
	await observe(close(a));
	expect(await peer.lookup('user')).toBeNull();
	expect(await peer.sendTo({ role: 'reader' }, 'room', 'closed', 1)).toBe(0);
	const delivery = (ws, event) => ({ ws, topic: 'room', event, data: 1 });
	expect(pa.sent).toMatchObject([delivery(wa, 'initial'), delivery(wa, 'restored')]);
	expect(pb.sent).toMatchObject([delivery(wb, 'replacement')]);
	const push = client.key(keyPrefix + '__push:');
	expect(commands.mock.calls.filter(([{ name }]) => name === 'publish').map(([{ args }]) => args[0]).filter(channel => channel.startsWith(push)))
		.toEqual([push + a.instanceId, push + b.instanceId, push + a.instanceId]);
});

it.skipIf(!isClusterBackend())('announces every event for a user through the node that owns the user row', async () => {
	const attributes = () => ({ role: 'reader' });
	const peer = registry({ attributes });
	await peer.hooks.open(mockWs({}), { platform: mockPlatform() });
	// Users sharing one hash slot, so one node owns every row.
	const users = [1, 2, 3, 4, 5].map(n => ({ r: registry({ attributes }), ws: mockWs({ userId: '{route}' + n, [WS_SESSION_ID]: 's' + n }) }));
	await users[0].r.hooks.open(users[0].ws, { platform: mockPlatform() });
	await users[0].r.hooks.close(users[0].ws);
	const rowKey = client.key('conns:{route}1');
	let owner = null;
	for (const node of client.redis.nodes('master')) {
		try { await node.exists(rowKey); owner = node; } catch { /* MOVED: not the owner */ }
	}
	expect(owner).not.toBeNull();
	// Every other node refuses writes, PUBLISH included, for a while.
	const others = client.redis.nodes('all').filter(node => node !== owner);
	await Promise.all(others.map(node => node.call('client', 'pause', 4000, 'WRITE')));
	try {
		const run = (async () => {
			for (const { r, ws } of users) {
				await r.hooks.open(ws, { platform: mockPlatform() });
				await r.hooks.close(ws);
			}
		})();
		let timer;
		const bound = new Promise(resolve => { timer = setTimeout(() => resolve(false), 2000); });
		expect(await Promise.race([run.then(() => true), bound])).toBe(true);
		clearTimeout(timer);
	} finally {
		await Promise.all(others.map(node => node.call('client', 'unpause')));
	}
	await expect.poll(() => peer.sendTo({ role: 'reader' }, 'room', 'ping', 1)).toBe(0);
});

it('announces the open in the row transaction, ahead of a close sent while its reply is in flight', async () => {
	const attributes = (ws) => ({ uid: ws.getUserData().userId });
	const peer = registry({ attributes }), b = registry({ attributes });
	await peer.hooks.open(mockWs({}), { platform: mockPlatform() });
	// B is subscribed before the socket under test opens.
	await b.hooks.open(mockWs({ userId: 'other', [WS_SESSION_ID]: 'o' }), { platform: mockPlatform() });
	const userId = '{fastclose}u';
	const rowKey = client.key('conns:' + userId);
	const ws = mockWs({ userId, [WS_SESSION_ID]: 'b' });
	const sub = client.duplicate();
	const messages = [];
	/** @type {any[]} */
	let others = [];
	const multi = client.redis.multi.bind(client.redis);
	try {
		await sub.subscribe(client.key('__registry-events'));
		sub.on('message', (_channel, message) => {
			const event = JSON.parse(message);
			if (event.userId === userId) messages.push(event.type);
		});
		if (isClusterBackend()) {
			// Every node but the row's owner refuses writes, PUBLISH included.
			let owner = null;
			for (const node of client.redis.nodes('master')) {
				try { await node.exists(rowKey); owner = node; } catch { /* MOVED: not the owner */ }
			}
			expect(owner).not.toBeNull();
			others = client.redis.nodes('all').filter(node => node !== owner);
			await Promise.all(others.map(node => node.call('client', 'pause', 4000, 'WRITE')));
		}
		/** @type {Array<() => void>} */
		const held = [];
		client.redis.multi = (...args) => {
			const tx = multi(...args);
			return new Proxy(tx, { get(target, key) {
				if (key !== 'exec') return target[key];
				return () => {
					const reply = target.exec();
					return new Promise(resolve => { held.push(() => resolve(reply)); });
				};
			} });
		};
		const opening = b.hooks.open(ws, { platform: mockPlatform() });
		await expect.poll(() => held.length).toBe(1);
		await expect.poll(() => client.redis.exists(rowKey)).toBe(1);
		await b.hooks.close(ws);
		held.shift()();
		await opening;
		await expect.poll(() => messages.length).toBe(2);
		expect(messages).toEqual(['open', 'close']);
	} finally {
		client.redis.multi = multi;
		if (others.length > 0) await Promise.all(others.map(node => node.call('client', 'unpause')));
		await sub.quit();
	}
	expect(await client.redis.exists(rowKey)).toBe(0);
	expect(await peer.sendTo({ uid: userId }, 'room', 'ping', 1)).toBe(0);
});

for (const [label, warm] of [['while it waits for the subscriber', false], ['while it waits for the app-session write', true]]) {
	it(`registers nothing for a socket that closes ${label}`, async () => {
		const options = { attributes: () => ({ role: 'reader' }), sessionIdentify: ws => ws.getUserData().appSession };
		const a = registry(options), peer = registry(options);
		await peer.hooks.open(mockWs({}), { platform: mockPlatform() });
		if (warm) await a.hooks.open(mockWs({}), { platform: mockPlatform() });
		// A closed uWS socket still answers getUserData(), so identify succeeds.
		const ws = mockWs({ userId: 'user', appSession: 'app-1', [WS_SESSION_ID]: 's1' });
		const pa = mockPlatform();
		const opening = a.hooks.open(ws, { platform: pa });
		ws.close();
		await a.hooks.close(ws, { platform: pa });
		await opening;
		// Several heartbeats renew and restore nothing for it.
		for (let i = 0; i < 3; i++) {
			for (const handle of intervals) handle.cb();
			await waitRedisMs(client, 20);
		}
		expect(a.size()).toBe(0);
		expect(await client.redis.exists(client.key('conns:user'))).toBe(0);
		expect(await client.redis.exists(client.key('regsess:app-1'))).toBe(0);
		expect(await peer.lookup('user')).toBeNull();
		expect(await peer.lookupSession('app-1')).toBeNull();
		expect(await peer.sendTo({ role: 'reader' }, 'room', 'ping', 1)).toBe(0);
		expect(pa.sent).toEqual([]);
	});
}
