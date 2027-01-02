// Reading the stored cursors of a room: how many round trips it takes, and that
// an erasure at any moment of the read stays out of the answer.

import { afterEach, describe, expect, it, vi } from 'vitest';
import { createCursor } from '../../src/redis/cursor.js';
import { ACTIVE_FIELD, generationKey, readRoom, readSnapshot } from '../../src/redis/cursor/erase.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockWs } from '../helpers/mock-ws.js';

const trackers = [];
afterEach(() => {
	while (trackers.length) trackers.pop().destroy();
	vi.restoreAllMocks();
});

function tracker(client) {
	const cursor = createCursor(client, { binary: false, throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 });
	trackers.push(cursor);
	return cursor;
}

/** A room with two movers on one server, and a second server that only reads. */
async function busyRoom() {
	const client = mockRedisClient('read:'), origin = tracker(client), reader = tracker(client), platform = mockPlatform();
	for (const id of ['alice', 'bob']) {
		const ws = mockWs({ id });
		await origin.attach(ws, 'room', platform);
		origin.update(ws, 'room', { x: 1 }, platform);
	}
	const hash = client.key('cursor:{room}');
	await vi.waitFor(async () => expect(users(await origin.list('room'))).toEqual(['alice', 'bob']));
	await vi.waitFor(async () => expect(Object.keys(await client.redis.hgetall(generationKey(hash, await client.redis.hget(hash, ACTIVE_FIELD))))).toHaveLength(2));
	return { client, origin, reader, hash, platform };
}
const users = (rows) => rows.map(({ user }) => user.id ?? user).sort();

/** What `work` asks Redis, and how often it waits for an answer before it goes on. */
async function traffic(redis, work) {
	const names = Object.keys(redis).filter((name) => name === 'hgetall' || name.startsWith('ecmd_'));
	const seen = { commands: 0, trips: 0 };
	let open = 0;
	const natives = names.map((name) => [name, redis[name]]);
	for (const [name, run] of natives) redis[name] = async function (...args) {
		seen.commands++;
		if (open++ === 0) seen.trips++;
		try { return await run.apply(redis, args); } finally {
			// An answer arrives in a later turn, never in the one of the question.
			await new Promise(setImmediate);
			open--;
		}
	};
	try { await work(); } finally { for (const [name, run] of natives) redis[name] = run; }
	return seen;
}

describe('a room with an active generation', () => {
	it('is read in one round trip once the server has seen it', async () => {
		const { client, origin, reader } = await busyRoom();
		// The server of the movers knows the generation it writes to.
		expect(await traffic(client.redis, () => origin.list('room'))).toEqual({ commands: 2, trips: 1 });
		expect(await traffic(client.redis, () => reader.list('room'))).toEqual({ commands: 4, trips: 2 });
		expect(await traffic(client.redis, () => reader.list('room'))).toEqual({ commands: 2, trips: 1 });
		expect(users(await reader.list('room'))).toEqual(['alice', 'bob']);
	});

	it.each(['before the rows', 'between the rows and the check'])('leaves out a member that is erased %s', async (moment) => {
		const { client, origin, reader, hash } = await busyRoom();
		await reader.list('room');
		const { redis } = client, hgetall = redis.hgetall, key = generationKey(hash, await redis.hget(hash, ACTIVE_FIELD));
		let erased;
		vi.spyOn(redis, 'hgetall').mockImplementation(async (name) => {
			if (name !== key || erased) return hgetall.call(redis, name);
			if (moment === 'before the rows') await (erased = origin.purgeUser(null, 'alice'));
			return hgetall.call(redis, name);
		});
		const check = Object.keys(redis).filter((name) => name.startsWith('ecmd_')).map((name) => [name, redis[name]]);
		for (const [name, run] of check) redis[name] = async (...args) => {
			// Redis answers in the order of the questions.
			if (args[0] === 1 && args[1] === hash) await (erased ??= origin.purgeUser(null, 'alice'));
			return run.apply(redis, args);
		};
		try { expect(users(await reader.list('room'))).toEqual(['bob']); } finally { for (const [name, run] of check) redis[name] = run; }
		expect(await erased).toBe(1);
	});

	it('finds the members again after an erasure moved them, and nobody after a clear', async () => {
		const { origin, reader } = await busyRoom();
		await reader.list('room');
		expect(await origin.purgeUser(null, 'bob')).toBe(1);
		expect(users(await reader.list('room'))).toEqual(['alice']);
		expect(users(await reader.list('room'))).toEqual(['alice']);
		await origin.clear();
		expect(await reader.list('room')).toEqual([]);
	});

	it('follows a room to its next generation', async () => {
		const { client, origin, reader, hash, platform } = await busyRoom();
		await reader.list('room');
		const first = await client.redis.hget(hash, ACTIVE_FIELD);
		await origin.clear();
		const ws = mockWs({ id: 'carol' });
		await origin.attach(ws, 'room', platform);
		origin.update(ws, 'room', { x: 1 }, platform);
		await vi.waitFor(async () => expect(await client.redis.hget(hash, ACTIVE_FIELD)).toBeTruthy());
		expect(await client.redis.hget(hash, ACTIVE_FIELD)).not.toBe(first);
		await vi.waitFor(async () => expect(users(await reader.list('room'))).toEqual(['carol']));
	});
});

const TOKENS = ['a', 'b', 'c', 'd', 'e', 'f'].map((letter) => letter.repeat(22));

it('gives up when the generation changes during every attempt', async () => {
	let n = 0;
	const redis = { defineCommand(name) { this[name] = async () => [1000, TOKENS[++n], 1]; }, hgetall: async (key) => key === 'room' ? { [ACTIVE_FIELD]: TOKENS[++n] } : { member: '{}' } };
	await expect(readRoom(redis, 'room', TOKENS[0])).rejects.toThrow('Cursor generation changed during read');
	n = 0;
	await expect(readSnapshot(redis, 'room', { [ACTIVE_FIELD]: TOKENS[0] })).rejects.toThrow('Cursor generation changed during read');
});

it('passes on what is not a retired generation', async () => {
	const redis = { defineCommand(name) { this[name] = async () => [1000, TOKENS[0], 1]; }, hgetall: async () => { throw new Error('LOADING Redis is loading the dataset in memory'); } };
	await expect(readRoom(redis, 'room', TOKENS[0])).rejects.toThrow('LOADING');
});

it.each(['master', 'slave', 'all'])('checks the generation after its rows when reads go to %s', async (scaleReads) => {
	const order = [], rows = Promise.withResolvers();
	const redis = {
		isCluster: true, options: { scaleReads }, nodes: () => [], on() {},
		defineCommand(name) { this[name] = async () => { order.push('time'); return 1000; }; },
		async hgetall(key) {
			order.push(key === 'room' ? 'room' : 'rows');
			return key === 'room' ? { [ACTIVE_FIELD]: TOKENS[0] } : rows.promise;
		}
	};
	const answer = readRoom(redis, 'room');
	await new Promise(setImmediate);
	// Replicas can be behind each other, so the check waits for the rows there.
	if (scaleReads === 'master') expect(order.slice(0, 3)).toEqual(['room', 'time', 'rows']);
	else expect(order).toEqual(['room', 'time', 'rows']);
	rows.resolve({ member: '{}' });
	if (scaleReads === 'master') await answer.catch(() => {});
	else {
		expect(await answer).toEqual({ all: { member: '{}' }, now: 1000 });
		expect(order).toEqual(['room', 'time', 'rows', 'room']);
	}
});
