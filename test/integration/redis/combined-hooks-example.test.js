// The combined hooks file printed in the docs, on two servers with the presence client store.
import * as crypto from 'node:crypto';
import { expect, it, onTestFinished, vi } from 'vitest';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { TEST_PLATFORM_CONTRACT } from 'svelte-adapter-uws/platform-contract';
import { createPubSubBus } from '../../../src/redis/pubsub.js';
import { createPresence } from '../../../src/redis/presence.js';
import { createConnectionRegistry } from '../../../src/redis/registry.js';
import { loadDocExample } from '../../helpers/doc-example.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl, nativeTestServer } from '../helpers/capabilities.js';

it.runIf(nativeTestServer)('greets the room for an application message only, not for frames of the presence client', async () => {
	const name = 'inttest-combined:' + crypto.randomUUID();
	const redis = createBackendClient({ keyPrefix: name + ':' });
	const rosterKey = redis.key('presence:topic:{chat}');
	const cleanups = [];
	onTestFinished(async () => {
		try { for (const cleanup of cleanups.reverse()) await cleanup(); } finally {
			await resetBackendKeys(redis);
			await redis.quit();
		}
	});
	const tracked = (value, method) => { cleanups.push(() => value[method]()); return value; };
	async function serve() {
		const hooks = await loadDocExample('docs/extensions/combined-hooks.md', 'createConnectionRegistry(redis', { modules: {
			'node:crypto': crypto,
			'svelte-adapter-uws-extensions/redis/pubsub': { createPubSubBus: client =>
				tracked(createPubSubBus(client, { channel: name, platformContract: TEST_PLATFORM_CONTRACT }), 'deactivate') },
			'svelte-adapter-uws-extensions/redis/presence': { createPresence: (...args) => tracked(createPresence(...args), 'destroy') },
			'svelte-adapter-uws-extensions/redis/registry': { createConnectionRegistry: (...args) => tracked(createConnectionRegistry(...args), 'destroy') },
			'#lib/server/redis.js': { redis }
		} });
		return tracked(await createTestServer({ handler: hooks }), 'close');
	}
	const first = await serve(), second = await serve();

	const frames = [];
	const peer = second.track(new WebSocket(second.wsUrl));
	peer.on('message', (raw, binary) => { if (!binary) frames.push(JSON.parse(raw.toString())); });
	await new Promise((resolve, reject) => { peer.once('open', resolve); peer.once('error', reject); });
	const greetings = () => frames.filter(frame => frame.topic === 'chat' && frame.event === 'greeting');
	peer.send(JSON.stringify({ type: 'subscribe', topic: 'chat', ref: 1 }));
	if (!hashFieldTtl) {
		await vi.waitFor(() => expect(frames).toContainEqual({ type: 'subscribe-denied', topic: 'chat', ref: 1, reason: 'INTERNAL_ERROR' }));
		expect(frames.some(frame => frame.type === 'subscribed')).toBe(false);
		expect(await redis.redis.exists(rosterKey)).toBe(0);
		return;
	}
	await vi.waitFor(() => expect(frames.some(frame => frame.type === 'subscribed')).toBe(true));

	vi.stubGlobal('window', globalThis);
	cleanups.push(() => vi.unstubAllGlobals());
	const { connect, on } = await import('svelte-adapter-uws/client');
	const { presence, presenceUpdate } = await import('svelte-adapter-uws/plugins/presence/client');
	const connection = tracked(connect({ url: first.wsUrl, reconnectInterval: 20 }), 'close');
	let roster = [];
	cleanups.push(on('chat').subscribe(() => {}));
	cleanups.push(presence('chat').subscribe(users => { roster = users; }));
	await vi.waitFor(() => expect(roster).toHaveLength(2), 5000);
	const before = roster.map(user => user.id);
	expect((await redis.redis.hkeys(rosterKey)).sort()).toEqual([...before].sort());
	connection.simulateOffline();
	connection.resumeOnline();
	await vi.waitFor(() => {
		expect(roster).toHaveLength(2);
		expect(roster.map(user => user.id).sort()).not.toEqual(before.sort());
	}, 5000);
	presenceUpdate('chat', { typing: true });

	// The bus keeps order, so a greeting for an earlier frame would arrive first.
	connection.send({ type: 'chat', text: 'hello' });
	await vi.waitFor(() => expect(greetings()).not.toEqual([]), 5000);
	peer.send(JSON.stringify({ type: 'chat', text: 'hello back' }));
	await vi.waitFor(() => expect(greetings()).toHaveLength(2), 5000);
	expect(greetings().every(({ data }) => roster.some(user => user.id === data.id))).toBe(true);
	expect(new Set(greetings().map(({ data }) => data.id)).size).toBe(2);
});
