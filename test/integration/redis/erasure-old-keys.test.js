// 0.5 named its keys without a hash tag. The rows here are what 0.5.11 writes.
import { randomUUID } from 'node:crypto';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { createCursor } from '../../../src/redis/cursor.js';
import { createPresence } from '../../../src/redis/presence.js';
import { createRateLimit } from '../../../src/redis/ratelimit.js';
import { createReplay } from '../../../src/redis/replay.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl } from '../helpers/capabilities.js';

const platform = { publish: () => true };
let client, redis, key;

beforeEach(() => {
	client = createBackendClient({ keyPrefix: 'old-keys:' + randomUUID() + ':' });
	({ redis, key } = client);
});
afterEach(async () => {
	await resetBackendKeys(client);
	await client.quit();
});

async function storeOld(storage, topic, events) {
	for (const [event, data] of events) {
		const seq = await redis.incr(key('replay:seq:' + topic));
		if (storage === 'stream') await redis.xadd(key('replay:streambuf:' + topic), 'MAXLEN', '~', 1000, seq + '-0', 'topic', topic, 'event', event, 'data', JSON.stringify(data));
		else await redis.zadd(key('replay:buf:' + topic), seq, JSON.stringify({ seq, topic, event, data }));
	}
}

describe.each([['sortedset', 'replay:buf:'], ['stream', 'replay:streambuf:']])('replay events of 0.5 (%s)', (storage, prefix) => {
	const left = async topic => storage === 'stream'
		? (await redis.xrange(key(prefix + topic), '-', '+')).map(([, fields]) => JSON.parse(fields[5]).text)
		: (await redis.zrange(key(prefix + topic), 0, -1)).map(raw => JSON.parse(raw).data.text);

	it('go with the erasure of their author and nobody else', async () => {
		const events = [['said', { author: 'ann', text: 'a1' }], ['said', { author: 'bob', text: 'b1' }], ['said', { author: 'ann', text: 'a2' }]];
		for (const topic of ['room', 'a{b}', '@t/acme/room', '@s/all']) await storeOld(storage, topic, events);
		const replay = createReplay(client, { storage, forgetUserId: ({ data }) => data.author });
		await replay.publish(platform, 'room', 'said', { author: 'ann', text: 'a3' });

		expect(await replay.purgeUser(null, 'ann')).toBe(7);
		expect(await left('room')).toEqual(['b1']);
		expect(await left('a{b}')).toEqual(['b1']);
		expect(await left('@s/all')).toEqual(['b1']);
		expect(await left('@t/acme/room')).toEqual(['a1', 'b1', 'a2']);
		expect(await replay.since('room', 0)).toEqual([]);

		// A shared event does not say which tenant its bob belongs to.
		await expect(replay.purgeUser('acme', 'bob')).rejects.toMatchObject({ code: 'ERASURE_INCOMPLETE', removed: 1 });
		expect(await left('@t/acme/room')).toEqual(['a1', 'a2']);
	});

	it('are read past the first page', async () => {
		await storeOld(storage, 'room', Array.from({ length: 700 }, (_, i) => ['said', { author: i % 2 ? 'ann' : 'bob', text: i }]));
		const replay = createReplay(client, { storage, forgetUserId: ({ data }) => data.author });
		expect(await replay.purgeUser(null, 'ann')).toBe(350);
		expect((await left('room')).filter(i => i % 2)).toEqual([]);
	});

	it('names the user in a room owner entry without an extractor', async () => {
		await storeOld(storage, 'room:owner', [['set', { key: 'ann', reason: 'joined' }], ['set', { key: 'bob', reason: 'left' }]]);
		expect(await createReplay(client, { storage, ttlSeconds: 60 }).purgeUser(null, 'ann')).toBe(1);
	});

	it('go with clearTopic(), and no other topic does', async () => {
		await storeOld(storage, 'room', [['said', { text: 'old' }]]);
		await storeOld(storage, 'hall', [['said', { text: 'old' }]]);
		const replay = createReplay(client, { storage, ttlSeconds: 60 });
		await replay.publish(platform, 'room', 'said', { text: 'new' });
		// The name 0.5 gave this topic is the name of "room" now.
		await replay.clearTopic('{room}');
		expect(await replay.since('room', 0)).toHaveLength(1);
		await replay.clearTopic('room');
		expect(await redis.exists(key(prefix + 'room'))).toBe(0);
		expect(await redis.exists(key('replay:seq:room'))).toBe(0);
		expect(await left('hall')).toEqual(['old']);
	});
});

it.runIf(hashFieldTtl)('presence of 0.5 goes with the erasure', async () => {
	for (const topic of ['room', '@t/acme/room']) for (const user of ['ann', 'bob']) {
		await redis.hset(key('presence:user:' + topic + ':' + user), 'instance', 1);
		await redis.hset(key('presence:topic:' + topic), user, JSON.stringify({ data: { id: user }, ts: 1 }));
	}
	const presence = createPresence(client, { key: 'id' });
	expect(await presence.purgeUser(null, 'ann')).toBe(1);
	expect(await redis.hkeys(key('presence:topic:room'))).toEqual(['bob']);
	expect(await redis.exists(key('presence:user:room:ann'))).toBe(0);
	expect(await redis.exists(key('presence:user:room:bob'))).toBe(1);
	expect((await redis.hkeys(key('presence:topic:@t/acme/room'))).sort()).toEqual(['ann', 'bob']);
	await presence.destroy();
});

it('cursors of 0.5 go with the erasure', async () => {
	for (const topic of ['room', '@t/acme/room']) {
		await redis.hset(key('cursor:' + topic), 'c1', JSON.stringify({ user: { id: 'ann' }, data: { x: 1 }, ts: 1 }), 'c2', JSON.stringify({ user: { id: 'bob' }, data: { x: 1 }, ts: 1 }));
	}
	const cursors = createCursor(client);
	expect(await cursors.purgeUser(null, 'ann')).toBe(1);
	expect(await redis.hkeys(key('cursor:room'))).toEqual(['c2']);
	expect(await redis.hlen(key('cursor:@t/acme/room'))).toBe(2);
	await cursors.destroy();
});

it.runIf(hashFieldTtl)('a key of the application that looks like one of 0.5 stays and does not fail the erasure', async () => {
	const names = ['cursor:last', 'replay:buf:last', 'replay:streambuf:last', 'presence:topic:last'];
	for (const name of names) await redis.set(key(name), 'ann');
	const presence = createPresence(client, { key: 'id' }), cursors = createCursor(client), forgetUserId = ({ data }) => data.author;
	for (const store of [presence, cursors, createReplay(client, { forgetUserId }), createReplay(client, { storage: 'stream', forgetUserId })]) {
		expect(await store.purgeUser(null, 'ann')).toBe(0);
	}
	for (const name of names) expect(await redis.get(key(name))).toBe('ann');
	await presence.destroy();
	await cursors.destroy();
});

it('a rate limit bucket of 0.5 goes with the erasure', async () => {
	await redis.hset(key('v1:ratelimit:ann'), 'points', 0);
	await redis.hset(key('v1:ratelimit:bob'), 'points', 0);
	const limiter = createRateLimit(client, { points: 5, interval: 60000, keyBy: ws => ws.id });
	expect(await limiter.purgeUser(null, 'ann')).toBe(1);
	expect(await redis.exists(key('v1:ratelimit:ann'))).toBe(0);
	expect(await redis.exists(key('v1:ratelimit:bob'))).toBe(1);
});
