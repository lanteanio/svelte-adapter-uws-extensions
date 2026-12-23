// One value given, the other worked out: whoever stays connected is found by
// another server all the time.
import { afterEach, beforeEach, expect, it } from 'vitest';
import { WS_SESSION_ID } from 'svelte-adapter-uws/testing';
import { createPresence } from '../../../src/redis/presence.js';
import { createConnectionRegistry } from '../../../src/redis/registry.js';
import { createTopicBroadcast } from '../../../src/redis/topic-broadcast.js';
import { createPublishRateAggregator } from '../../../src/redis/publish-rate.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl } from '../helpers/capabilities.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { mockWs } from '../../helpers/mock-ws.js';

const LIFETIME_SECONDS = 3;
const WATCH_MS = 7000;
const EVERY_MS = 200;
const PEOPLE = ['ada', 'bob', 'cem', 'dan', 'eve'];

let here, there;
const stops = [];

beforeEach(async () => {
	here = createBackendClient({ keyPrefix: 'inttest-lifetime:' });
	there = createBackendClient({ keyPrefix: 'inttest-lifetime:' });
	await resetBackendKeys(here);
});

afterEach(async () => {
	for (const stop of stops.splice(0)) await stop();
	await Promise.all([here.quit(), there.quit()]);
});

/** Ask again and again. Returns each different answer once. */
async function answersOverTime(ask) {
	const answers = new Set();
	const end = performance.now() + WATCH_MS;
	while (performance.now() < end) {
		answers.add(JSON.stringify(await ask()));
		await new Promise((resolve) => setTimeout(resolve, EVERY_MS));
	}
	return [...answers].map((answer) => JSON.parse(answer));
}

it.runIf(hashFieldTtl)('presence with only ttlSeconds counts everybody all the time', async () => {
	const options = { key: 'id', ttlSeconds: LIFETIME_SECONDS };
	const [owner, observer] = [createPresence(here, options), createPresence(there, options)];
	stops.push(() => owner.destroy(), () => observer.destroy());
	for (const id of PEOPLE) await owner.join(mockWs({ id }), 'room', mockPlatform());
	expect(await answersOverTime(() => observer.count('room'))).toEqual([PEOPLE.length]);
}, WATCH_MS + 10_000);

it('the registry with only ttlSeconds finds everybody all the time', async () => {
	const options = { identify: (ws) => ws.getUserData().id, ttlSeconds: LIFETIME_SECONDS };
	const [owner, observer] = [createConnectionRegistry(here, options), createConnectionRegistry(there, options)];
	stops.push(() => owner.destroy(), () => observer.destroy());
	for (const id of PEOPLE) {
		await owner.hooks.open(mockWs({ id, [WS_SESSION_ID]: 'tab-' + id }), { platform: mockPlatform() });
	}
	const found = async () => (await Promise.all(PEOPLE.map((id) => observer.lookup(id)))).filter(Boolean).length;
	expect(await answersOverTime(found)).toEqual([PEOPLE.length]);
}, WATCH_MS + 10_000);

it('a topic broadcast with only presenceTtlMs waits for the other server all the time', async () => {
	const options = { presenceTtlMs: LIFETIME_SECONDS * 1000 };
	const [peer, origin] = [createTopicBroadcast(here, options), createTopicBroadcast(there, options)];
	stops.push(() => peer.destroy(), () => origin.destroy());
	// Slower than the 50 ms a broadcast waits when it knows of no other server.
	peer.onRequest(async () => {
		await new Promise((resolve) => setTimeout(resolve, 120));
		return ['peer'];
	});
	origin.onRequest(async () => []);
	await Promise.all([peer.ready(), origin.ready()]);
	expect(await answersOverTime(() => origin.broadcast('room', 'ping'))).toEqual([['peer']]);
}, WATCH_MS + 10_000);

it('a worker with a short lifetime does not take the others off the list', async () => {
	const long = { heartbeat: 3000, presenceTtlMs: 9000 };
	const [origin, peer, short] = [
		createTopicBroadcast(here, long), createTopicBroadcast(there, long), createTopicBroadcast(there, { presenceTtlMs: 600 })
	];
	stops.push(() => origin.destroy(), () => peer.destroy(), () => short.destroy());
	origin.onRequest(async () => []);
	short.onRequest(async () => ['short']);
	// Without the peer on the list, the broadcast ends with the quick answer.
	peer.onRequest(async () => {
		await new Promise((resolve) => setTimeout(resolve, 120));
		return ['peer'];
	});
	await Promise.all([origin.ready(), peer.ready(), short.ready()]);
	const answers = await answersOverTime(async () => (await origin.broadcast('room', 'ping')).includes('peer'));
	expect(answers).toEqual([true]);
}, WATCH_MS + 10_000);

it('publish rates with only staleAfter keep the numbers of the other server', async () => {
	const options = { channel: 'inttest-lifetime:rates', staleAfter: LIFETIME_SECONDS * 1000 };
	const [peer, observer] = [createPublishRateAggregator(here, options), createPublishRateAggregator(there, options)];
	stops.push(() => peer.deactivate(), () => observer.deactivate());
	const busy = mockPlatform();
	busy._setPressure({
		active: false, subscriberRatio: 0, publishRate: 0, memoryMB: 0, reason: 'NONE',
		topPublishers: [{ topic: 'chat', messagesPerSec: 40, bytesPerSec: 400 }]
	});
	await peer.activate(busy);
	await observer.activate(mockPlatform());
	await expect.poll(() => observer.rateOf('chat'), { timeout: 5000 }).toBe(40);
	expect(await answersOverTime(() => observer.rateOf('chat'))).toEqual([40]);
}, WATCH_MS + 15_000);
