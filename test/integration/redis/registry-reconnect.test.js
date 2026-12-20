import { afterEach, beforeEach, expect, it } from 'vitest';
import { WS_SESSION_ID } from 'svelte-adapter-uws/testing';
import { setRuntimeEnv, resetRuntimeEnv } from '../../../src/shared/runtime.js';
import { createConnectionRegistry } from '../../../src/redis/registry.js';
import { createBackendClient, isClusterBackend, resetBackendKeys } from '../helpers/backend.js';
import { subscriberGap } from '../helpers/subscriber-gap.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { parkFrame } from '../../helpers/park-frame.js';
import { mockWs } from '../../helpers/mock-ws.js';

const clients = [], registries = [];
const keyPrefix = 'inttest-registry-reconnect:';
function worker(heartbeat = 60000, options = {}) {
	const client = createBackendClient({ keyPrefix });
	clients.push(client);
	const gap = subscriberGap(client);
	const platform = mockPlatform();
	const registry = createConnectionRegistry(client, {
		heartbeat,
		identify: ws => ws.getUserData().userId,
		attributes: ws => ({ group: ws.getUserData().group }),
		...options
	});
	registries.push(registry);
	return {
		...gap, registry, client, platform,
		async open(userId, group) {
			const ws = mockWs({ userId, group, [WS_SESSION_ID]: userId + '-' + group });
			await registry.hooks.open(ws, { platform });
			return ws;
		},
		send: group => registry.sendTo({ group }, 'notice', 'changed', { group })
	};
}

let peer;
beforeEach(async () => { peer = worker(); await resetBackendKeys(peer.client); });
afterEach(async () => {
	resetRuntimeEnv();
	for (const registry of registries.splice(0)) await registry.destroy();
	await resetBackendKeys(peer.client);
	await Promise.all(clients.splice(0).map(client => client.quit()));
});

it('retires missed erasures on reconnect and renews a fresh login for the same key', async () => {
	const owner = worker();
	await peer.open('other', 'other');
	await owner.open('member', 'old');
	const key = owner.client.key('conns:member');
	const redis = owner.client.redis;
	await owner.reconnect(async () => {
		expect(await peer.registry.purgeUser(null, 'member')).toBe(1);
		expect(owner.registry.size()).toBe(1);
	});
	await expect.poll(() => owner.registry.size()).toBe(0);
	expect(await redis.hgetall(key)).toEqual({ __erased__: expect.stringMatching(/^\d+$/) });
	expect(await redis.ttl(key)).toBeGreaterThan(0);
	expect(await owner.registry.lookup('member')).toBeNull();
	expect(await owner.send('old')).toBe(0);

	const fresh = worker(100);
	const ws = await fresh.open('member', 'new');
	expect(await redis.hexists(key, '__erased__')).toBe(0);
	await redis.pexpire(key, 5000);
	await expect.poll(() => redis.ttl(key)).toBeGreaterThan(5);
	expect(await owner.registry.lookup('member')).toMatchObject({ sessionId: 'member-new', attrs: { group: 'new' } });
	await expect.poll(() => peer.send('new')).toBe(1);
	await expect.poll(() => fresh.platform.sent.length).toBe(1);
	expect(fresh.platform.sent[0].ws).toBe(ws);
	expect(await peer.send('old')).toBe(0);
});

it('retires the old login on a heartbeat even before the subscription recovers', async () => {
	const owner = worker(100);
	await owner.open('member', 'old');
	const key = owner.client.key('conns:member');
	await owner.reconnect(async () => {
		expect(await peer.registry.purgeUser(null, 'member')).toBe(1);
		await expect.poll(() => owner.registry.size()).toBe(0);
		expect(await owner.client.redis.hgetall(key)).toEqual({ __erased__: expect.stringMatching(/^\d+$/) });
	});
	await owner.open('member', 'new');
	await owner.client.redis.pexpire(key, 5000);
	await expect.poll(() => owner.client.redis.ttl(key)).toBeGreaterThan(5);
	expect(await peer.registry.lookup('member')).toMatchObject({ sessionId: 'member-new', attrs: { group: 'new' } });
});

it('keeps cohort routing live while replacing the remote index after a missed close and open', async () => {
	const viewer = worker();
	await viewer.open('viewer', 'local');
	const kept = await peer.open('kept', 'kept');
	const gone = await peer.open('gone', 'gone');
	await expect.poll(() => viewer.send('gone')).toBe(1);
	await expect.poll(() => peer.platform.sent.length).toBe(1);
	const waiting = Promise.withResolvers(), resume = Promise.withResolvers();
	const { redis } = viewer.client;
	for (const node of isClusterBackend() ? redis.nodes('master') : [redis]) {
		const scan = node.scan.bind(node);
		node.scan = async (...args) => {
			const result = await scan(...args);
			waiting.resolve();
			await resume.promise;
			return result;
		};
	}
	try {
		await viewer.reconnect(async () => {
			await peer.registry.hooks.close(gone);
			await peer.open('added', 'added');
		});
		await waiting.promise;
		expect(await viewer.send('added')).toBe(0);
		expect(await viewer.send('kept')).toBe(1);
		await expect.poll(() => peer.platform.sent.at(-1)?.ws === kept).toBe(true);
	} finally { resume.resolve(); }
	await expect.poll(() => viewer.send('added')).toBe(1);
	expect(await viewer.send('gone')).toBe(0);
	expect(await viewer.send('kept')).toBe(1);
});

it('does not restore the erased owner after a fresh login closes during its outage', async () => {
	const old = worker();
	await old.open('member', 'old');
	await old.reconnect(async () => {
		expect(await peer.registry.purgeUser(null, 'member')).toBe(1);
		const login = await peer.open('member', 'fresh');
		expect(await peer.registry.lookup('member')).toMatchObject({ sessionId: 'member-fresh' });
		await peer.registry.hooks.close(login);
		expect(await peer.registry.lookup('member')).toBeNull();
	});
	await expect.poll(async () => ({
		local: old.registry.size(), route: await peer.registry.lookup('member')
	})).toEqual({ local: 0, route: null });
	expect(await peer.client.redis.hgetall(keyPrefix + 'conns:member')).toEqual({ __erased__: expect.stringMatching(/^\d+$/) });
});

it('retires only the erased registration when two fresh logins take turns owning the route', async () => {
	const old = worker(), next = worker(100);
	await old.open('member', 'old');
	let latest;
	await old.reconnect(async () => {
		await peer.registry.purgeUser(null, 'member');
		await next.open('member', 'first');
		latest = await peer.open('member', 'latest');
	});
	await expect.poll(() => old.registry.size()).toBe(0);
	expect(await old.registry.lookup('member')).toMatchObject({ sessionId: 'member-latest' });
	await expect.poll(() => old.send('latest')).toBe(1);
	await peer.registry.hooks.close(latest);
	await expect.poll(async () => (await peer.registry.lookup('member'))?.sessionId).toBe('member-first');
	expect(await old.send('old')).toBe(0);
});

it('distinguishes successive erasures and logins in the same millisecond', async () => {
	setRuntimeEnv({ clock: { wallEpoch: () => 1700000000000 } });
	const old = worker();
	await peer.open('member', 'initial');
	await peer.registry.purgeUser(null, 'member');
	await old.open('member', 'second');
	await old.reconnect(async () => {
		expect(await peer.registry.purgeUser(null, 'member')).toBe(1);
		const last = await peer.open('member', 'third');
		await peer.registry.hooks.close(last);
	});
	await expect.poll(() => old.registry.size()).toBe(0);
	expect(await peer.registry.lookup('member')).toBeNull();
});

function holdOpen({ client }) {
	const { redis } = client;
	const committed = Promise.withResolvers(), resume = Promise.withResolvers();
	const multi = redis.multi.bind(redis);
	redis.multi = (...args) => {
		const tx = multi(...args);
		redis.multi = multi;
		const exec = tx.exec.bind(tx);
		tx.exec = async () => {
			const results = await exec();
			committed.resolve();
			await resume.promise;
			return results;
		};
		return tx;
	};
	return { committed: committed.promise, release: resume.resolve };
}

it.each([false, true])('checks an open whose EXEC reply spans reconnect (erased: %s)', async erased => {
	const owner = worker();
	await peer.registry.purgeUser(null, 'member');
	const gate = holdOpen(owner);
	const opening = owner.open('member', 'first');
	try {
		await gate.committed;
		await owner.reconnect(async () => {
			if (erased) expect(await peer.registry.purgeUser(null, 'member')).toBe(1);
		});
		if (erased) {
			await expect.poll(() => owner.registry.size()).toBe(0);
			expect(await owner.send('first')).toBe(0);
		}
	} finally {
		gate.release();
		await opening;
	}
	await owner.client.redis.ping();
	expect(await owner.send('first')).toBe(erased ? 0 : 1);
	expect(owner.platform.sent).toHaveLength(erased ? 0 : 1);
	if (erased) {
		expect(await owner.client.redis.hgetall(keyPrefix + 'conns:member')).toEqual({ __erased__: expect.any(String) });
	} else {
		expect(await peer.registry.lookup('member')).toMatchObject({ sessionId: 'member-first' });
	}
});

it('withdraws the remote attribute match when both owners missed the purge', async () => {
	const owner = worker(), latest = worker();
	await owner.open('member', 'local');
	const advertised = owner.message(f => f.type === 'open' && f.attrs.group === 'remote');
	await latest.open('member', 'remote');
	await advertised;
	await owner.reconnect(() => latest.reconnect(async () => {
		expect(await peer.registry.purgeUser(null, 'member')).toBe(1);
	}));
	await expect.poll(() => [owner.registry.size(), latest.registry.size()]).toEqual([0, 0]);
	expect(await owner.send('remote')).toBe(0);
	expect(await owner.send('local')).toBe(0);
});

it.each([false, true])('keeps a login committed before delivery of an earlier forget (pending reply: %s)', async pending => {
	const owner = worker(), viewer = worker();
	const deliver = parkFrame(owner.client, frame => frame.type === 'forget');
	const deliverRemote = parkFrame(viewer.client, frame => frame.type === 'forget');
	await viewer.open('other', 'other');
	const old = await owner.open('member', 'old');
	await peer.registry.purgeUser(null, 'member');
	const release = await deliver, releaseRemote = await deliverRemote;
	const advertised = viewer.message(f => f.type === 'open' && f.attrs.group === 'fresh');
	const gate = pending ? holdOpen(owner) : null;
	const opening = owner.open('member', 'fresh');
	try {
		await (gate?.committed ?? opening);
		await advertised;
		release();
		releaseRemote();
		await owner.registry.hooks.close(old);
		expect(await peer.registry.lookup('member')).toMatchObject({ sessionId: 'member-fresh' });
	} finally { gate?.release(); }
	const fresh = await opening;
	await owner.client.redis.ping();
	expect(await owner.send('old')).toBe(0);
	expect(await owner.send('fresh')).toBe(1);
	expect(await viewer.send('fresh')).toBe(1);
	await expect.poll(() => owner.platform.sent.length).toBe(2);
	expect(owner.platform.sent.every(f => f.ws === fresh)).toBe(true);
	expect(await peer.registry.lookup('member')).toMatchObject({ sessionId: 'member-fresh' });
});

it('does not rebind an erased open over a new socket on the same worker', async () => {
	const owner = worker(60000, { attributes: undefined });
	const gate = holdOpen(owner);
	const opening = owner.open('member', 'old');
	let fresh;
	try {
		await gate.committed;
		await owner.reconnect(() => peer.registry.purgeUser(null, 'member'));
		await expect.poll(() => owner.registry.size()).toBe(0);
		fresh = await owner.open('member', 'fresh');
	} finally { gate.release(); }
	await owner.registry.hooks.close(await opening);
	expect(await peer.registry.lookup('member')).toMatchObject({ sessionId: 'member-fresh' });
	await peer.registry.send('member', 'room', 'ping', {});
	await expect.poll(() => owner.platform.sent.length).toBe(1);
	expect(owner.platform.sent[0].ws).toBe(fresh);
});

it('preserves a tenant login when two older erasures arrive in reverse order', async () => {
	const options = {
		identify: undefined,
		identifyIdentity: ws => ({ tenantId: 'tenant', userId: ws.getUserData().userId })
	};
	const owner = worker(60000, options), eraser = worker(60000, options);
	const first = parkFrame(owner.client, frame => frame.type === 'forget');
	const second = parkFrame(owner.client, frame => frame.type === 'forget');
	await owner.open('member', 'old');
	expect(await eraser.registry.purgeUser('tenant', 'member')).toBe(1);
	await owner.open('member', 'next');
	expect(await eraser.registry.purgeUser('tenant', 'member')).toBe(1);
	const fresh = await owner.open('member', 'fresh');
	(await second)();
	(await first)();
	await owner.client.redis.ping();
	expect(await owner.send('fresh')).toBe(1);
	expect(owner.platform.sent[0].ws).toBe(fresh);
	expect(await eraser.registry.lookup({ tenantId: 'tenant', userId: 'member' })).toMatchObject({ sessionId: 'member-fresh' });
});

it('restores a surviving open when another owner closes before its EXEC reply', async () => {
	const owner = worker();
	const gate = holdOpen(owner);
	const opening = owner.open('member', 'first');
	try {
		await gate.committed;
		const advertised = owner.message(f => f.type === 'open' && f.attrs.group === 'second');
		const latest = await peer.open('member', 'second');
		await advertised;
		const closed = owner.message(f => f.type === 'close' && f.userId === 'member');
		await peer.registry.hooks.close(latest);
		await closed;
	} finally { gate.release(); }
	const first = await opening;
	await expect.poll(async () => (await peer.registry.lookup('member'))?.sessionId).toBe('member-first');
	expect(await owner.send('first')).toBe(1);
	expect(owner.platform.sent[0].ws).toBe(first);
});
