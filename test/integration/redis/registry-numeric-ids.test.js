// Ids that an app returns as numbers, on a real Redis: 42, 42n and '42' name one
// user for the heartbeat, the events and the erasure, as they do in the key.
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { WS_SESSION_ID } from 'svelte-adapter-uws/testing';
import { createConnectionRegistry } from '../../../src/redis/registry.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { waitRedisMs } from '../helpers/backend-clock.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { mockWs } from '../../helpers/mock-ws.js';

const TTL_SECONDS = 3;
let client;
const registries = [];

beforeAll(() => { client = createBackendClient({ keyPrefix: 'inttest-registry-numeric:' }); });
beforeEach(() => resetBackendKeys(client));
afterEach(async () => { await Promise.all(registries.splice(0).map(registry => registry.destroy())); });
afterAll(() => client.quit());

/** A registry with its platform; opening an anonymous socket brings its subscriber up. */
async function instance(options = {}) {
	const platform = mockPlatform();
	platform.request = async (ws, event) => ({ event, user: String(ws.getUserData().userId), sid: String(ws.getUserData().sid) });
	const registry = createConnectionRegistry(client, {
		identify: ws => ws.getUserData().userId, ttlSeconds: TTL_SECONDS, heartbeat: 250, ...options
	});
	registries.push(registry);
	await registry.hooks.open(mockWs({}), { platform });
	const connect = async (userData) => {
		const ws = mockWs(userData);
		ws.getUserData()[WS_SESSION_ID] = `transport-${String(userData.userId)}`;
		await registry.hooks.open(ws, { platform });
		return ws;
	};
	return { registry, platform, connect };
}

describe('numeric ids in the connection registry', () => {
	it('keeps numeric users and sessions reachable for as long as the socket is open', async () => {
		const owner = await instance({ sessionIdentify: ws => ws.getUserData().sid });
		const other = await instance({ sessionIdentify: ws => ws.getUserData().sid });
		const users = [[42, 7], [43n, 8n], ['44', '9'], [0, 0]];
		const sockets = [];
		for (const [userId, sid] of users) sockets.push(await owner.connect({ userId, sid }));

		const reachable = async (stage) => {
			owner.platform.reset();
			for (const [userId, sid] of users) {
				const user = String(userId), session = String(sid), label = `${typeof userId} ${user} ${stage}`;
				expect(await other.registry.lookup(user), label).toMatchObject({ instanceId: owner.registry.instanceId });
				await expect(other.registry.request(user, 'ask'), label).resolves.toMatchObject({ event: 'ask', user });
				for (const { registry } of [owner, other]) {
					await expect(registry.requestSession(session, 'ask'), label).resolves.toMatchObject({ event: 'ask', sid: session });
				}
				await other.registry.send(user, 'inbox', 'sent', user);
				await other.registry.sendCoalesced(user, { key: 'k', topic: 'inbox', event: 'coalesced', data: user });
			}
			const everyone = users.map(([userId]) => String(userId));
			await vi.waitFor(() => {
				expect(owner.platform.sent.map(frame => frame.data), stage).toEqual(everyone);
				expect(owner.platform.sentCoalesced.map(frame => frame.data), stage).toEqual(everyone);
			}, { timeout: 5000 });
		};
		await reachable('right after the open');
		await waitRedisMs(client, 2 * TTL_SECONDS * 1000 + 500);
		await reachable('after more than two TTLs');

		await owner.registry.hooks.close(sockets[0], { platform: owner.platform });
		expect(await other.registry.lookup('42')).toBeNull();
		await expect(other.registry.requestSession('7', 'ask')).rejects.toThrow(/offline/);
		expect(owner.registry.size()).toBe(users.length - 1);
	});

	it.each([[42], [42n], ['42']])('routes sendTo to %s on another instance and erases it while the socket is open', async (userId) => {
		const attributes = ws => ({ tenant: ws.getUserData().tenant });
		const owner = await instance({ attributes });
		const other = await instance({ attributes });
		await owner.connect({ userId, tenant: 'acme' });
		// The open event is on its way; the peer indexes the user when it arrives.
		await vi.waitFor(async () => expect(await other.registry.sendTo({ tenant: 'acme' }, 'news', 'before', {})).toBe(1), { timeout: 2000 });
		await vi.waitFor(() => expect(owner.platform.sent.length).toBeGreaterThan(0), { timeout: 5000 });

		expect(await other.registry.purgeUser(null, '42')).toBe(1);
		await vi.waitFor(() => expect(owner.registry.size()).toBe(0), { timeout: 5000 });
		owner.platform.reset();
		for (const { registry } of [owner, other]) {
			expect(await registry.sendTo({ tenant: 'acme' }, 'news', 'after', {})).toBe(0);
		}
		// Heartbeats after the erasure must not bring the row back.
		await waitRedisMs(client, 1000);
		expect(await other.registry.lookup('42')).toBeNull();
		expect(await owner.registry.sendTo({ tenant: 'acme' }, 'news', 'after', {})).toBe(0);
		expect(owner.platform.sent).toEqual([]);
	});

	it('erases a numeric user on the instance that holds the socket', async () => {
		const owner = await instance({ attributes: () => ({ tenant: 'acme' }) });
		await owner.connect({ userId: 42 });
		expect(owner.registry.size()).toBe(1);
		expect(await owner.registry.purgeUser(null, '42')).toBe(1);
		expect(owner.registry.size()).toBe(0);
		expect(await owner.registry.sendTo({ tenant: 'acme' }, 'news', 'after', {})).toBe(0);
	});
});
