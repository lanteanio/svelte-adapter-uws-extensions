// A join reads the roster while its reservation is on the way. Whoever comes,
// goes or is erased in that time has to be right in the list it sends.

import { afterEach, expect, it, vi } from 'vitest';
import { createPresence } from '../../src/redis/presence.js';
import { parseEntries, parseEntry } from '../../src/redis/presence/data.js';
import { JOIN_SCRIPT } from '../../src/redis/presence/lua.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockWs } from '../helpers/mock-ws.js';

const cleanup = [];
afterEach(() => { for (const run of cleanup.splice(0)) run(); });

function setup() {
	const client = mockRedisClient(), { redis } = client;
	const run = redis.eval.bind(redis), read = redis.hgetall.bind(redis);
	const seen = { commands: 0, trips: 0 };
	let open = 0, held = null;
	/** An answer arrives in a later turn, never in the one of the question. */
	async function ask(work) {
		seen.commands++;
		if (open++ === 0) seen.trips++;
		try { return await work(); } finally { await new Promise(setImmediate); open--; }
	}
	redis.hgetall = (key) => ask(() => read(key));
	redis.eval = (script, ...args) => ask(async () => {
		const reply = await run(script, ...args);
		if (script === JOIN_SCRIPT && held) {
			const { arrived, resume } = held;
			held = null;
			arrived.resolve();
			await resume.promise;
		}
		return reply;
	});
	/** Keeps back the answer to the next reservation. */
	function hold() {
		held = { arrived: Promise.withResolvers(), resume: Promise.withResolvers() };
		return { arrived: held.arrived.promise, resume: held.resume.resolve, fail: held.resume.reject };
	}
	function server() {
		const tracker = createPresence(client, { binary: false, select: ({ id, name }) => ({ id, name }) });
		const platform = mockPlatform();
		cleanup.push(() => tracker.destroy());
		return {
			tracker, platform,
			join: (ws) => tracker.join(ws, 'room', platform),
			leave: (ws) => tracker.leave(ws, platform, 'room'),
			list: (ws) => platform.sent.findLast((frame) => frame.ws === ws && frame.event === 'state')?.data
		};
	}
	return { client, seen, hold, server };
}
const person = (id) => mockWs({ id, name: id });

it('joins a room this server is in with three commands in two round trips', async () => {
	const { seen, server } = setup(), a = server();
	await a.join(person('alice'));
	Object.assign(seen, { commands: 0, trips: 0 });
	const bob = person('bob');
	await a.join(bob);
	expect(seen).toEqual({ commands: 3, trips: 2 });
	expect(a.list(bob)).toEqual({ alice: { id: 'alice', name: 'alice' }, bob: { id: 'bob', name: 'bob' } });
});

it('reads the roster once for people who join at the same moment', async () => {
	const { client, server } = setup(), a = server();
	await a.join(person('alice'));
	const reads = vi.spyOn(client.redis, 'hgetall'), people = ['bob', 'carol', 'dave'].map(person);
	await Promise.all(people.map(a.join));
	expect(reads).toHaveBeenCalledTimes(1);
	// Each has the members before it, and hears of the later ones.
	for (const ws of people) expect(Object.keys(a.list(ws))).toEqual(expect.arrayContaining(['alice', ws.getUserData().id]));
});

it('lists a member of another server that joined while the reservation was on its way', async () => {
	const { hold, server } = setup(), a = server(), b = server();
	await a.join(person('alice'));
	const reservation = hold(), bob = person('bob'), joining = a.join(bob);
	await reservation.arrived;
	await new Promise(setImmediate);
	await b.join(person('carol'));
	reservation.resume();
	await joining;
	expect(Object.keys(a.list(bob)).sort()).toEqual(['alice', 'bob', 'carol']);
});

it.each(['leaves', 'is erased'])('does not list a member that %s while the reservation is on its way', async (how) => {
	const { hold, server } = setup(), a = server(), b = server(), carol = person('carol');
	await b.join(carol);
	await a.join(person('alice'));
	const reservation = hold(), bob = person('bob'), joining = a.join(bob);
	await reservation.arrived;
	await new Promise(setImmediate);
	if (how === 'leaves') await b.leave(carol);
	else expect(await b.tracker.purgeUser(null, 'carol')).toBeGreaterThan(0);
	reservation.resume();
	await joining;
	expect(Object.keys(a.list(bob)).sort()).toEqual(['alice', 'bob']);
});

it('takes the reservation back when the roster cannot be read, and reports a refused one', async () => {
	const { client, hold, server } = setup(), a = server(), alice = person('alice'), key = client.key('presence:user:{room}:alice');
	vi.spyOn(client.redis, 'hgetall').mockRejectedValueOnce(new Error('LOADING'));
	await expect(a.join(alice)).rejects.toThrow('LOADING');
	expect(await client.redis.hlen(key)).toBe(0);
	const reservation = hold(), refused = a.join(alice);
	await reservation.arrived;
	reservation.fail(new Error('OOM'));
	await expect(refused).rejects.toThrow('OOM');
	expect(await client.redis.hlen(key)).toBe(0);
	await a.join(alice);
	expect(Object.keys(a.list(alice))).toEqual(['alice']);
});

it('reads one row the way it reads a roster', () => {
	const accepts = (name) => name !== 'role';
	const rows = [
		'{"data":{"id":"1"},"ts":5}', '{"data":{"id":"1","__proto__":{"x":1},"constructor":2},"ts":5,"fields":{"status":"on","role":"admin"}}',
		'{"data":{"id":"1"},"fields":["a"]}', '{"data":[]}', '{"data":null}', '{"ts":5}', '[]', 'null', '7', '{"data":', ''
	];
	for (const raw of rows) expect(parseEntry(raw, accepts)).toEqual(parseEntries({ 7: raw }, accepts).get('7'));
	expect(rows.map((raw) => parseEntry(raw, accepts) !== undefined)).toEqual([true, true, true, false, false, false, false, false, false, false, false]);
	expect(Object.keys(parseEntry(rows[1], accepts).data)).toEqual(['id']);
	expect({ ...parseEntry(rows[1], accepts).fields }).toEqual({ status: 'on' });
});
