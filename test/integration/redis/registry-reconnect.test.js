import { afterEach, beforeEach, expect, it } from 'vitest';
import { WS_SESSION_ID } from 'svelte-adapter-uws/testing';
import { setRuntimeEnv, resetRuntimeEnv } from '../../../src/shared/runtime.js';
import { createConnectionRegistry } from '../../../src/redis/registry.js';
import { createBackendClient, isClusterBackend, resetBackendKeys } from '../helpers/backend.js';
import { subscriberGap } from '../helpers/subscriber-gap.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { mockWs } from '../../helpers/mock-ws.js';

const clients = [], registries = [];
const keyPrefix = 'inttest-registry-reconnect:';
function worker(heartbeat = 60000) {
	const client = createBackendClient({ keyPrefix });
	clients.push(client);
	const gap = subscriberGap(client);
	const platform = mockPlatform();
	const registry = createConnectionRegistry(client, {
		heartbeat,
		identify: ws => ws.getUserData().userId,
		attributes: ws => ({ group: ws.getUserData().group })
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
