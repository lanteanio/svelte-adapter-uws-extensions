import { afterEach, beforeEach, expect, it } from 'vitest';
import { createConnectionRegistry } from '../../src/redis/registry.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';

const owner = '0123456789abcdef';
const email = 'private@example.test';
const flush = () => new Promise(resolve => setImmediate(resolve));
let now, intervals, client, registry, platform, publishes;
beforeEach(async () => {
	now = 0;
	intervals = new Set();
	setRuntimeEnv({ clock: { monotonic: () => now }, timers: {
		setInterval(cb) { const handle = { cb, unref() {} }; intervals.add(handle); return handle; },
		clearInterval(handle) { intervals.delete(handle); }
	} });
	client = mockRedisClient('expiry:');
	platform = mockPlatform();
	registry = createConnectionRegistry(client, {
		identify: ws => ws.getUserData().userId,
		attributes: ws => ws.getUserData().attrs,
		ttlSeconds: 1, heartbeat: 100
	});
	await registry.hooks.open(mockWs({}), { platform });
	await flush();
	publishes = [];
	const publish = client.redis.publish.bind(client.redis);
	client.redis.publish = async (channel, raw) => {
		if (channel.includes('__push:')) publishes.push({ channel, envelope: JSON.parse(raw) });
		return publish(channel, raw);
	};
});
afterEach(async () => { await registry.destroy(); resetRuntimeEnv(); });
async function openRemote(userId = 'remote', attrs = { email }, instanceId = owner) {
	await client.redis.hset(client.key('conns:' + userId), 'instanceId', instanceId, 'attrs', JSON.stringify(attrs));
	await client.redis.publish(client.key('__registry-events'), JSON.stringify({ type: 'open', userId, instanceId, attrs }));
}
async function tick() { for (const h of intervals) h.cb(); await flush(); }
async function send(criteria = { email }) { await registry.sendTo(criteria, 'updates', 'changed', {}); }

it('a confirmed absent lookup removes the sibling attributes and routing index immediately', async () => {
	await openRemote();
	await send();
	expect(publishes).toHaveLength(1);
	await client.redis.del(client.key('conns:remote'));
	expect(await registry.lookup('remote')).toBeNull();
	await send();
	expect(publishes).toHaveLength(1);
});
it('expires dead owners in a sibling with no local users and without a lookup', async () => {
	await openRemote();
	await client.redis.del(client.key('conns:remote'));
	now = 1001;
	await tick();
	await send();
	expect(publishes).toEqual([]);
});
it('sends without a Redis read between expiry and the next heartbeat', async () => {
	await openRemote();
	await client.redis.del(client.key('conns:remote'));
	now = 1001;
	await send();
	expect(publishes).toHaveLength(1);
	await tick();
	publishes.length = 0;
	await send();
	expect(publishes).toEqual([]);
});
it('retains a living peer and reconciles migrated attributes from authoritative rows', async () => {
	await openRemote();
	now = 1001;
	await tick();
	await send();
	expect(publishes).toHaveLength(1);
	await client.redis.hset(client.key('conns:remote'), 'instanceId', 'fedcba9876543210', 'attrs', JSON.stringify({ role: 'editor' }));
	now = 2002;
	await tick();
	await send();
	expect(publishes).toHaveLength(1);
	await send({ role: 'editor' });
	expect(publishes[1].channel).toContain('fedcba9876543210');
});
it.each(['close', 'forget', 'open', 'destroy'])('a pending reconciliation cannot overwrite a later %s', async action => {
	await openRemote();
	const pipeline = client.redis.pipeline.bind(client.redis);
	let finish;
	client.redis.pipeline = () => {
		const pipe = pipeline();
		const exec = pipe.exec.bind(pipe);
		return new Proxy(pipe, { get(target, key) {
			if (key === 'exec') return async () => { const result = await exec(); return new Promise(resolve => { finish = () => resolve(result); }); };
			return target[key];
		} });
	};
	now = 1001;
	await tick();
	// While reconciliation is in flight, the living peer remains reachable (no 90s blackhole).
	await send();
	expect(publishes).toHaveLength(1);
	publishes.length = 0;
	await flush();
	if (action === 'destroy') await registry.destroy();
	else if (action === 'open') await openRemote('remote', { role: 'new' }, 'fedcba9876543210');
	else await client.redis.publish(client.key('__registry-events'), JSON.stringify({ type: action, userId: 'remote', instanceId: owner }));
	client.redis.pipeline = pipeline;
	finish();
	await flush();
	if (action !== 'destroy') {
		await send();
		expect(publishes).toEqual([]);
	}
	if (action === 'open') { await send({ role: 'new' }); expect(publishes).toHaveLength(1); }
});
it('keeps remote attributes live on read failure and removes absent peers once Redis recovers', async () => {
	await openRemote();
	const pipeline = client.redis.pipeline.bind(client.redis);
	client.redis.pipeline = () => { const pipe = pipeline(); return new Proxy(pipe, { get(target, key) {
		if (key === 'exec') return async () => { throw new Error('offline'); }; return target[key];
	} }); };
	now = 1001;
	await tick();
	// Transient read failure must not blackhole live remote users.
	await send();
	expect(publishes).toHaveLength(1);
	publishes.length = 0;
	// Once Redis recovers and confirms the row is absent, the rescheduled check removes it.
	client.redis.pipeline = pipeline;
	await client.redis.del(client.key('conns:remote'));
	now = 1101;
	await tick();
	await send();
	expect(publishes).toEqual([]);
});
it('never expires locally connected users when Redis is absent', async () => {
	const ws = mockWs({ userId: 'local', sessionId: 'session', attrs: { email } });
	await registry.hooks.open(ws, { platform });
	await client.redis.del(client.key('conns:local'));
	now = 1001;
	await tick();
	await send();
	expect(platform.sent).toHaveLength(1);
});

it('expires a foreign owner after its overlapping local connection closes', async () => {
	const ws = mockWs({ userId: 'migrated', sessionId: 'session', attrs: { email } });
	await registry.hooks.open(ws, { platform });
	await openRemote('migrated');
	now = 1001;
	await tick();
	await send();
	expect(platform.sent).toHaveLength(1);
	await registry.hooks.close(ws, { platform });
	await client.redis.del(client.key('conns:migrated'));
	now = 1101;
	await tick();
	await send();
	expect(publishes).toEqual([]);
});

it('keeps steady cohort sends free of revalidation reads as remote leases become due', async () => {
	for (let i = 0; i < 100; i++) { now = i * 10; await openRemote('remote-' + i); }
	const read = client.redis.hgetall.bind(client.redis);
	let reads = 0;
	client.redis.hgetall = (...args) => { reads++; return read(...args); };
	for (now = 1000; now < 2000; now += 10) await send();
	expect(reads).toBe(0);
	await tick();
	expect(reads).toBe(100);
});

it('bounds refresh batches and shares one refresh across concurrent sends', async () => {
	for (let i = 0; i < 205; i++) await openRemote('remote-' + i);
	const pipeline = client.redis.pipeline.bind(client.redis);
	const sizes = [];
	client.redis.pipeline = () => {
		const pipe = pipeline();
		let size = 0;
		return new Proxy(pipe, { get(target, key) {
			if (key === 'hgetall') return (...args) => { size++; return target.hgetall(...args); };
			if (key === 'exec') return async () => { sizes.push(size); return target.exec(); };
			return target[key];
		} });
	};
	now = 1001;
	await tick();
	await Promise.all([send(), send()]);
	expect(sizes).toEqual([100, 100, 5]);
	expect(publishes).toHaveLength(2);
});
it('a late bootstrap cannot resurrect an erased remote attribute', async () => {
	await registry.destroy();
	await client.redis.hset(client.key('conns:remote'), 'instanceId', owner, 'attrs', JSON.stringify({ email }));
	const pipeline = client.redis.pipeline.bind(client.redis);
	let finish;
	client.redis.pipeline = () => {
		const pipe = pipeline();
		return new Proxy(pipe, { get(target, key) {
			if (key === 'exec') return async () => { const rows = await target.exec(); return new Promise(resolve => { finish = () => resolve(rows); }); };
			return target[key];
		} });
	};
	registry = createConnectionRegistry(client, { identify: () => null, attributes: () => ({}), ttlSeconds: 1 });
	await registry.hooks.open(mockWs({}), { platform });
	await flush();
	await client.redis.publish(client.key('__registry-events'), JSON.stringify({ type: 'forget', userId: 'remote', instanceId: owner }));
	client.redis.pipeline = pipeline;
	finish();
	await flush();
	await send();
	expect(publishes).toEqual([]);
});

it('expires a cached row naming this instance when no local socket owns it', async () => {
	await openRemote('orphan', { email }, registry.instanceId);
	now = 1001;
	const hgetall = client.redis.hgetall.bind(client.redis);
	const reads = [];
	client.redis.hgetall = async key => { reads.push(key); return hgetall(key); };
	await client.redis.del(client.key('conns:orphan'));
	await tick();
	expect(reads).toContain(client.key('conns:orphan'));
	reads.length = 0;
	now = 2002;
	await tick();
	expect(reads).toEqual([]);
});

it.each(['cmd-err', 'null'])('repairs registrations after a failed EXEC (%s) without a breaker verdict', async mode => {
	const { createCircuitBreaker } = await import('../../src/shared/breaker.js');
	const breaker = createCircuitBreaker({ failureThreshold: 5 });
	const reg = createConnectionRegistry(client, {
		identify: ws => ws.getUserData().userId,
		sessionIdentify: ws => ws.getUserData().appSid,
		breaker
	});
	const origMulti = client.redis.multi.bind(client.redis);
	client.redis.multi = () => {
		const tx = origMulti();
		return new Proxy(tx, { get(target, key) {
			if (key === 'exec') {
				return async () => mode === 'null' ? null : [[new Error('WRONGTYPE Operation against a key'), null]];
			}
			return target[key];
		} });
	};
	try {
		await reg.hooks.open(mockWs({ userId: 'u-err', sessionId: 's1', appSid: 'app-1' }), { platform });
		expect(breaker.failures).toBe(0);
		expect(await reg.lookup('u-err')).toBeNull();
		expect(await reg.lookupSession('app-1')).toBeNull();
		await tick();
		expect(await reg.lookup('u-err')).toMatchObject({ instanceId: reg.instanceId });
		expect(await reg.lookupSession('app-1')).toMatchObject({ instanceId: reg.instanceId });
	} finally {
		client.redis.multi = origMulti;
		await reg.destroy();
		breaker.destroy();
	}
});

it('retries Cluster bootstrap once masters appear after an initial empty nodes("master")', async () => {
	await client.redis.hset(client.key('conns:peer-user'), 'instanceId', owner, 'attrs', JSON.stringify({ role: 'vip' }));
	let mastersReady = false;
	const clusterClient = Object.create(client);
	clusterClient.redis = Object.create(client.redis);
	clusterClient.redis.nodes = (role) => role === 'master' && mastersReady ? [client.redis] : [];
	clusterClient.redis.sendCommand = ({ args }) => client.redis.publish(...args);
	const reg = createConnectionRegistry(clusterClient, {
		identify: ws => ws.getUserData().userId,
		attributes: ws => ws.getUserData().attrs,
		ttlSeconds: 10,
		heartbeat: 100
	});
	try {
		await reg.hooks.open(mockWs({}), { platform });
		await flush();
		// Initially empty masters -> bootstrap did not populate, and bootstrapped reset to false.
		expect(await reg.sendTo({ role: 'vip' }, 'updates', 'changed', {})).toBe(0);
		// Once masters come online, next heartbeat retries bootstrap and populates the index.
		mastersReady = true;
		await tick();
		await flush();
		expect(await reg.sendTo({ role: 'vip' }, 'updates', 'changed', {})).toBe(1);
	} finally {
		await reg.destroy();
	}
});

it('leaves local maps clean when attributes(ws) throws in hooks.open and guards identify(ws) in hooks.close', async () => {
	let failClose = false;
	const reg = createConnectionRegistry(client, {
		identify: ws => {
			if (failClose) throw new Error('identify closed boom');
			return ws.getUserData().userId;
		},
		sessionIdentify: ws => ws.getUserData().appSid,
		attributes: ws => {
			if (ws.getUserData().badAttrs) throw new Error('bad attrs');
			return ws.getUserData().attrs;
		}
	});
	try {
		const badWs = mockWs({ userId: 'bad-user', sessionId: 'bad-s', badAttrs: true });
		await expect(reg.hooks.open(badWs, { platform })).rejects.toThrow('bad attrs');
		expect(reg.size()).toBe(0);
		// Socket must NOT have been inserted into localUsers/sessionToWs before attributes() threw.
		expect(await reg.lookup('bad-user')).toBeNull();
		await expect(reg.request('bad-user', 'ping', {})).rejects.toThrow();

		// Now open a valid socket with an app session, then throw inside identify(ws) on close.
		const okWs = mockWs({ userId: 'ok-user', sessionId: 'ok-s', appSid: 'app-close-1', attrs: { role: 'ok' } });
		await reg.hooks.open(okWs, { platform });
		expect(await client.redis.hgetall(client.key('regsess:app-close-1'))).toMatchObject({ instanceId: reg.instanceId });
		failClose = true;
		await expect(reg.hooks.close(okWs, { platform })).resolves.toBeUndefined();
		// Both the app session AND the registered user must be released cleanly despite identify(ws) throwing.
		expect(await client.redis.hgetall(client.key('regsess:app-close-1'))).toEqual({});
		expect(await client.redis.hgetall(client.key('conns:ok-user'))).toEqual({});
		expect(await reg.lookup('ok-user')).toBeNull();
	} finally {
		await reg.destroy();
	}
});
