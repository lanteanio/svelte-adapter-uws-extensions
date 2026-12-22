import { afterAll, afterEach, beforeAll, beforeEach, expect, it } from 'vitest';
import { WS_SESSION_ID } from 'svelte-adapter-uws/testing';
import { createConnectionRegistry } from '../../../src/redis/registry.js';
import { createTopicBroadcast } from '../../../src/redis/topic-broadcast.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { mockWs } from '../../helpers/mock-ws.js';

const ROUNDS = 10, MESSAGES = 200;
const inOrder = Array.from({ length: MESSAGES }, (_, i) => i);

let near, far, cleanup;
beforeAll(async () => {
	near = createBackendClient({ keyPrefix: 'inttest-push-order:' });
	far = createBackendClient({ keyPrefix: 'inttest-push-order:' });
	await Promise.all([near.redis.ping(), far.redis.ping()]);
});
beforeEach(async () => { cleanup = []; await resetBackendKeys(near); });
afterEach(async () => { for (const stop of cleanup) await stop(); await resetBackendKeys(near); });
afterAll(async () => { await Promise.all([near.quit(), far.quit()]); });

/** An instance without the user and the instance that holds the user's socket. */
async function instances() {
	const [origin, owner] = [near, far].map((client) => createConnectionRegistry(client, {
		identify: ws => ws.getUserData().userId, sessionIdentify: ws => ws.getUserData().app,
		attributes: ws => ws.getUserData().userId ? { role: 'viewer' } : null, heartbeat: 60000
	}));
	cleanup.push(() => origin.destroy(), () => owner.destroy());
	const platform = mockPlatform();
	await origin.hooks.open(mockWs({}), { platform: mockPlatform() });
	await owner.hooks.open(mockWs({ userId: 'user', app: 'app', [WS_SESSION_ID]: 'socket' }), { platform });
	await expect.poll(() => origin.sendTo({ role: 'viewer' }, 'room', 'warm')).toBe(1);
	return { origin, platform };
}

/** Run the rounds and return what arrived in each, in the order of arrival. */
async function rounds(received, send, awaited = true) {
	const arrived = [];
	for (let round = 0; round < ROUNDS; round++) {
		const pending = [];
		for (let i = 0; i < MESSAGES; i++) {
			const sent = send({ round, i });
			if (awaited) await sent;
			else pending.push(sent);
		}
		await Promise.all(pending);
		const seen = () => received().filter(data => data?.round === round).map(data => data.i);
		await expect.poll(() => seen().length, { timeout: 10000 }).toBe(MESSAGES);
		arrived.push(seen());
	}
	return arrived;
}

const data = frames => frames.map(frame => frame.data);
// A request settles with its reply, so awaiting each one would hide the order.
it.each([
	['sendCoalesced', p => data(p.sentCoalesced), (r, d) => r.sendCoalesced('user', { key: 'progress', topic: 'job', event: 'progress', data: d }), true],
	['send', p => data(p.sent), (r, d) => r.send('user', 'job', 'progress', d), true],
	['sendTo', p => data(p.sent), (r, d) => r.sendTo({ role: 'viewer' }, 'job', 'progress', d), true],
	['request', p => data(p.requested), (r, d) => r.request('user', 'progress', d, { timeoutMs: 20000 }), false],
	['requestSession', p => data(p.requested), (r, d) => r.requestSession('app', 'progress', d, { timeoutMs: 20000 }), false]
])('delivers %s calls to a user on another instance in the order they were made', async (_, received, send, awaited) => {
	const { origin, platform } = await instances();
	const arrived = await rounds(() => received(platform), d => send(origin, d), awaited);
	expect(arrived).toEqual(Array(ROUNDS).fill(inOrder));
}, 60000);

it('delivers topic requests to another instance in the order they were made', async () => {
	const origin = createTopicBroadcast(near, { heartbeat: 60000 }), peer = createTopicBroadcast(far, { heartbeat: 60000 });
	cleanup.push(() => origin.destroy(), () => peer.destroy());
	const received = [];
	origin.onRequest(async () => []);
	peer.onRequest(async (_topic, _event, d) => { received.push(d); return ['ok']; });
	await expect.poll(() => near.redis.zcard(near.key('{topic-broadcast}:instances'))).toBe(2);
	const arrived = await rounds(() => received, d => origin.broadcast('job', 'progress', d, { timeoutMs: 20000 }), false);
	expect(arrived).toEqual(Array(ROUNDS).fill(inOrder));
}, 60000);
