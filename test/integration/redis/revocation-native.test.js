import { nativeTestServer } from '../helpers/capabilities.js';
import { afterEach, expect, it } from 'vitest';
import { once } from 'node:events';
import { randomBytes, randomUUID } from 'node:crypto';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';
import * as connection from 'svelte-adapter-uws/connection';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { createRevocation } from '../../../src/redis/revocation.js';

const cleanups = [];
afterEach(async () => {
	const errors = [];
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup().catch(error => errors.push(error));
	if (errors.length) throw new AggregateError(errors, 'Revocation cleanup failed');
});

// Two servers with one session store. The upgrade hook reads the store first and can then be held.
async function setup() {
	const prefix = 'revocation-native:' + randomUUID() + ':', secret = randomBytes(32), sessions = new Map();
	const held = [];
	async function start(workerId) {
		const client = createBackendClient({ keyPrefix: prefix });
		cleanups.push(async () => { await resetBackendKeys(client); await client.quit(); });
		const registry = createRevocation(client, { key: data => data.user, secret, workerId, pollIntervalMs: 20 });
		cleanups.push(() => registry.destroy());
		await registry.ready();
		const server = await createTestServer({ handler: {
			async upgrade({ headers }) {
				const user = sessions.get(headers['x-session']);
				if (!user) return false;
				if (headers['x-hold']) await new Promise(resolve => held.push(resolve));
				return { user };
			},
			open(ws) { if (registry.hooks.open(ws)) ws.send('ready'); },
			close(ws, ctx) { registry.hooks.close(ws, ctx); }
		} });
		cleanups.push(() => server.close());
		return { registry, client, url: server.wsUrl };
	}
	const servers = await Promise.all([start('a'), start('b')]);
	return { sessions, held, servers };
}

function connect(url, session, hold) {
	const ws = new WebSocket(url, { headers: { 'x-session': session, ...hold && { 'x-hold': '1' } } });
	cleanups.push(async () => ws.terminate());
	const outcome = new Promise(resolve => {
		ws.on('message', data => { if (data.toString() === 'ready') resolve('ready'); });
		ws.on('close', (code, reason) => resolve([code, reason.toString()]));
		ws.on('unexpected-response', (_request, response) => resolve(response.statusCode));
		ws.on('error', () => {});
	});
	return { ws, outcome };
}

it.runIf(nativeTestServer && connection.upgradeStartedAt)('lets a user sign in again on every server after a revocation and refuses the upgrades in flight', async () => {
	const { sessions, held, servers } = await setup();
	sessions.set('old', 'person');
	sessions.set('kept', 'person');
	const live = servers.map(({ url }) => connect(url, 'old'));
	expect(await Promise.all(live.map(peer => peer.outcome))).toEqual(['ready', 'ready']);
	const waiting = servers.map(({ url }) => connect(url, 'old', true));
	await expect.poll(() => held.length).toBe(2);

	const departures = live.map(({ ws }) => once(ws, 'close').then(([code]) => code));
	sessions.delete('old');
	await servers[0].registry.revoke('person');
	expect(await Promise.all(departures)).toEqual([4403, 4403]);
	for (const release of held) release();
	expect(await Promise.all(waiting.map(peer => peer.outcome))).toEqual([[4403, 'session_revoked'], [4403, 'session_revoked']]);

	sessions.set('new', 'person');
	const back = servers.flatMap(({ url }) => ['new', 'kept'].map(session => connect(url, session)));
	expect(await Promise.all(back.map(peer => peer.outcome))).toEqual(['ready', 'ready', 'ready', 'ready']);
	expect(await Promise.all(servers.map(({ url }) => connect(url, 'old').outcome))).toEqual([401, 401]);
	await Promise.all(servers.map(({ registry }) => registry.ready()));
	expect(back.map(({ ws }) => ws.readyState)).toEqual(Array(4).fill(WebSocket.OPEN));
});

it.runIf(nativeTestServer && connection.upgradeStartedAt)('lets everybody back in after Redis lost its history and after a planned stop', async () => {
	const { sessions, held, servers } = await setup();
	for (const name of ['person', 'other']) sessions.set(name, name);
	const closes = peers => Promise.all(peers.map(({ ws }) => once(ws, 'close').then(([code]) => code)));
	const live = servers.flatMap(({ url }) => ['person', 'other'].map(session => connect(url, session)));
	expect(await Promise.all(live.map(peer => peer.outcome))).toEqual(Array(4).fill('ready'));
	const waiting = servers.map(({ url }) => connect(url, 'person', true));
	await expect.poll(() => held.length).toBe(2);

	const departures = closes(live), { client } = servers[0];
	const keys = await Promise.all(['events', 'readers', 'owners', 'configuration'].map(async name =>
		client.redis.del(client.key('revocation:{' + Buffer.from('"default"').toString('base64url') + '}') + ':' + name)));
	expect(keys).toEqual([0, 1, 1, 1]);
	expect(await departures).toEqual(Array(4).fill(1013));
	await Promise.all(servers.map(({ registry }) => registry.ready()));
	for (const release of held) release();
	expect(await Promise.all(waiting.map(peer => peer.outcome))).toEqual(Array(2).fill([1013, 'Revocation state unavailable']));

	const back = servers.map(({ url }) => connect(url, 'other'));
	expect(await Promise.all(back.map(peer => peer.outcome))).toEqual(['ready', 'ready']);
	const stopped = closes(back.slice(0, 1));
	await servers[0].registry.destroy();
	expect(await stopped).toEqual([1012]);
	expect(back[1].ws.readyState).toBe(WebSocket.OPEN);
});
