import { expect, it as test, vi } from 'vitest';
import { createConnectionRegistry } from '../../../src/redis/registry.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { serveRegistry } from '../helpers/registry-native.js';
import { nativeTestServer } from '../helpers/capabilities.js';
import { parkFrame } from '../../helpers/park-frame.js';

const it = test.runIf(nativeTestServer);

// Reach the registration limit with two native sockets.
vi.mock('../../../src/shared/caps.js', async original => ({
	...(await original()), MAX_REGISTRY_SESSIONS_PER_INSTANCE: 2
}));

async function setup({ onTestFinished }, sessionIdentify = ws => ws.getUserData().sid) {
	const client = createBackendClient({ keyPrefix: 'registry-tabs-cap:' });
	const registry = createConnectionRegistry(client, {
		identify: ws => ws.getUserData().user, sessionIdentify
	});
	const server = await serveRegistry(registry);
	onTestFinished(async () => {
		await server.close();
		await registry.destroy();
		await resetBackendKeys(client);
		await client.quit();
	});
	await resetBackendKeys(client);
	return { ...server, client };
}

it('reclaims displaced capacity on a fresh login before the forget arrives', async ctx => {
	const { connect, registry, client } = await setup(ctx);
	const eraser = createConnectionRegistry(client, { identify: () => null });
	ctx.onTestFinished(() => eraser.destroy());
	const forgotten = parkFrame(client, event => event.type === 'forget');
	await connect('a');
	await connect('b');
	expect(await eraser.purgeUser(null, 'user')).toBe(1);
	const deliver = await forgotten;
	const fresh = await connect('fresh');
	await connect('other', 'other');
	expect(await registry.request('other', 'which')).toBe('other');
	deliver();
	expect(await registry.request('user', 'which')).toBe('fresh');
	await fresh.close();
	expect(registry.size()).toBe(1);
	expect(await registry.lookup('user')).toBeNull();
});

it('frees capacity when a displaced socket loses its app session before disconnecting', async ctx => {
	let signedOut = false;
	const { connect, registry } = await setup(ctx, ws => {
		const { tab, sid } = ws.getUserData();
		if (tab === 'a' && signedOut) throw new Error('signed out');
		return sid;
	});
	const first = await connect('a', 'user', 'app');
	const second = await connect('b', 'user', 'app');
	const refused = await connect('full', 'other', 'other');
	expect(await registry.lookupSession('other')).toBeNull();
	expect(await registry.lookup('other')).toBeNull();
	await refused.close();
	signedOut = true;
	await first.close();
	const admitted = await connect('new', 'other', 'other');
	expect(await registry.requestSession('other', 'which')).toBe('new');
	expect(await registry.request('other', 'which')).toBe('new');
	expect(await registry.requestSession('app', 'which')).toBe('b');
	await second.close();
	await admitted.close();
	expect(await registry.lookupSession('app')).toBeNull();
	expect(await registry.lookupSession('other')).toBeNull();
});

it('replaces at capacity without retaining the displaced user or session', async ctx => {
	const { connect, registry } = await setup(ctx);
	const first = await connect('a', 'user', 'app');
	const second = await connect('b', 'user', 'app');
	const third = await connect('c', 'user', 'app');
	expect(await registry.request('user', 'which')).toBe('c');
	expect(await registry.requestSession('app', 'which')).toBe('c');
	await third.close();
	expect(await registry.request('user', 'which')).toBe('a');
	expect(await registry.requestSession('app', 'which')).toBe('a');
	await first.close();
	expect(await registry.lookup('user')).toBeNull();
	expect(await registry.lookupSession('app')).toBeNull();
	await second.close();
	expect(registry.size()).toBe(0);
});
