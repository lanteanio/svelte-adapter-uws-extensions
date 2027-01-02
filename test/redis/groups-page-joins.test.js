// Who a membership belongs to: the page, which asks for it by subscribing to the
// group's own topic, or server code. Needs an adapter that tells the two apart.
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { createGroup } from '../../src/redis/groups.js';
import { knowsPageJoins, pagePlatform, WS_SUBSCRIPTIONS } from '../../src/shared/ws-subscriptions.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { receivedLists } from '../helpers/group-lists.js';
import { mockWs } from '../helpers/mock-ws.js';

const TOPIC = '__group:room';
const wait = ms => new Promise(resolve => setTimeout(resolve, ms));
let client, platform, group, calls;
const open = options => { group = createGroup(client, 'room', options); return group; };
beforeEach(() => { client = mockRedisClient('page:'); platform = receivedLists(mockPlatform()); calls = []; });
afterEach(() => group.destroy());

// What the adapter passes to the hook that decides the group's topic.
const subscribe = (ws, given = pagePlatform(ws, platform, TOPIC)) => group.hooks.subscribe(ws, TOPIC, { platform: given });
// The adapter does not run the unsubscribe hook for a group that server code joined.
const joinedByServer = ws => ws.getUserData()[WS_SUBSCRIPTIONS][Symbol.for('adapter-uws.server-joined-plugin-topics')]?.has(TOPIC) ?? false;
const unsubscribe = async ws => { if (!joinedByServer(ws)) await group.hooks.unsubscribe(ws, TOPIC, { platform }); };
const lists = ws => platform.sent.filter(frame => frame.ws === ws && frame.event === 'members').map(frame => frame.data.map(({ role }) => role).toSorted());
const events = () => platform.published.filter(({ topic }) => topic === TOPIC).map(({ event, data }) => [event, data]);
const roster = async () => Object.values(await client.redis.hgetall(client.key('group:{room}:members'))).map(raw => JSON.parse(raw).role).toSorted();

/**
 * Hold the next command of this name. A join with `onJoin` counts the members
 * (hlen) before it takes a seat and subscribes, and reads the roster (hgetall) after.
 */
function hold(name) {
	const command = client.redis[name], held = Promise.withResolvers(), reached = Promise.withResolvers();
	client.redis[name] = async (...args) => { client.redis[name] = command; reached.resolve(); await held.promise; return command(...args); };
	return { reached: reached.promise, release: held.resolve };
}

describe.runIf(knowsPageJoins)('a membership of the page and one of server code', () => {
	it('ends with the subscription of the page that asked for it', async () => {
		open();
		const ws = mockWs();
		expect(await subscribe(ws)).toBeUndefined();
		expect(group.has(ws)).toBe(true);
		await unsubscribe(ws);
		expect([group.has(ws), ws.isSubscribed(TOPIC), await roster()]).toEqual([false, false, []]);
	});

	it('is the page\'s when its hook gets a platform without the mark, such as a wrapped one', async () => {
		open();
		const ws = mockWs();
		expect(await subscribe(ws, platform)).toBeUndefined();
		await unsubscribe(ws);
		expect(group.has(ws)).toBe(false);
	});

	it.each(['before', 'after'])('stays after the page unsubscribes when server code joined %s it', async order => {
		open();
		const ws = mockWs();
		if (order === 'before') await group.join(ws, platform, 'admin');
		expect(await subscribe(ws)).toBeUndefined();
		if (order === 'after') expect(await group.join(ws, platform)).toBe(true);
		const seen = events();
		await unsubscribe(ws);
		expect([group.has(ws), ws.isSubscribed(TOPIC), await group.count()]).toEqual([true, true, 1]);
		expect(events()).toEqual(seen);
		await group.leave(ws, platform);
		expect([group.has(ws), joinedByServer(ws), await roster()]).toEqual([false, false, []]);
	});

	it.each([
		['before it subscribed the socket', 'hlen', unsubscribe, 'RATE_LIMITED'],
		['after it subscribed the socket', 'hgetall', unsubscribe, undefined],
		['and the hook of the application runs late', 'hgetall', ws => group.hooks.unsubscribe(ws, TOPIC, { platform }), 'RATE_LIMITED']
	])('stays when the page comes and goes during the join of server code, %s', async (_label, command, leavePage, answer) => {
		open({ onJoin: () => {}, maxMembers: 5 });
		const ws = mockWs(), held = hold(command);
		const joining = group.join(ws, platform, 'admin');
		await held.reached;
		// The roster is read before the socket is subscribed.
		if (command === 'hgetall') await expect.poll(() => ws.isSubscribed(TOPIC)).toBe(true);
		const page = subscribe(ws), gone = leavePage(ws);
		held.release();
		expect([await joining, await page]).toEqual([true, answer]);
		await gone;
		expect([group.has(ws), ws.isSubscribed(TOPIC), await roster()]).toEqual([true, true, ['admin']]);
	});

	it('is server code\'s when the page leaves during its own join and server code waits behind it', async () => {
		open();
		const ws = mockWs(), read = hold('hgetall');
		const page = subscribe(ws);
		await read.reached;
		const joining = group.join(ws, platform, 'admin'), gone = unsubscribe(ws);
		expect(ws.isSubscribed(TOPIC)).toBe(false);
		read.release();
		expect([await page, await joining]).toEqual(['RATE_LIMITED', true]);
		await gone;
		expect([group.has(ws), ws.isSubscribed(TOPIC), await roster()]).toEqual([true, true, ['admin']]);
	});

	it('is the page\'s again when the component goes away and comes back during the join', async () => {
		open();
		const ws = mockWs(), read = hold('hgetall');
		const first = subscribe(ws);
		await read.reached;
		const gone = unsubscribe(ws), second = subscribe(ws);
		read.release();
		expect([await first, await second]).toEqual(['RATE_LIMITED', undefined]);
		await gone;
		expect([group.has(ws), await roster()]).toEqual([true, ['member']]);
		await unsubscribe(ws);
		expect(await roster()).toEqual([]);
	});
});

describe.runIf(knowsPageJoins)('the list for a component that mounts again', () => {
	it.each(['page', 'server'])('is sent to a member the %s joined', async owner => {
		open();
		const ws = mockWs();
		if (owner === 'page') await subscribe(ws);
		else await group.join(ws, platform, 'admin');
		// Joins in the same millisecond would send the list again by themselves.
		await wait(5);
		await group.join(mockWs(), platform, 'viewer');
		await wait(150);
		expect(lists(ws)).toHaveLength(1);
		const seen = events();
		expect(await subscribe(ws)).toBeUndefined();
		await expect.poll(() => lists(ws).slice(1)).toEqual([[owner === 'page' ? 'member' : 'admin', 'viewer']]);
		expect(events()).toEqual(seen);
	});

	it('takes one read for all who ask while it runs, and is not sent to someone who left', async () => {
		open();
		const members = Array.from({ length: 4 }, () => mockWs());
		for (const ws of members) await subscribe(ws);
		const read = hold('hgetall'), { hgetall } = client.redis;
		let reads = 0;
		client.redis.hgetall = (...args) => { reads++; return hgetall(...args); };
		for (const ws of [...members, ...members]) await subscribe(ws);
		await unsubscribe(members[3]);
		read.release();
		await expect.poll(() => members.map(ws => lists(ws).length)).toEqual([2, 2, 2, 1]);
		expect(reads).toBe(1);
		expect(lists(members[0])[1]).toEqual(['member', 'member', 'member']);
	});

	it('follows after a heartbeat when Redis cannot be read', async () => {
		open({ memberTtl: 1 });
		const ws = mockWs(), { hgetall } = client.redis;
		await subscribe(ws);
		client.redis.hgetall = async () => { client.redis.hgetall = hgetall; throw new Error('down'); };
		expect(await subscribe(ws)).toBeUndefined();
		expect(lists(ws)).toHaveLength(1);
		await expect.poll(() => lists(ws), { timeout: 3000 }).toEqual([['member'], ['member']]);
	});
});

describe.runIf(knowsPageJoins)('joining a member again', () => {
	const onJoin = (ws, role) => { calls.push(['onJoin', role]); };
	const others = { onLeave: () => calls.push(['onLeave']), onFull: () => calls.push(['onFull']) };

	it('changes nothing without a role or with the same one', async () => {
		open({ onJoin });
		const ws = mockWs();
		await group.join(ws, platform, 'admin');
		const seen = events(), before = await client.redis.hgetall(client.key('group:{room}:members'));
		expect([await group.join(ws, platform), await group.join(ws, platform, 'admin')]).toEqual([true, true]);
		expect(events()).toEqual(seen);
		expect(await client.redis.hgetall(client.key('group:{room}:members'))).toEqual(before);
		expect(calls).toEqual([['onJoin', 'admin']]);
	});

	it('changes the role in place, also in a full group', async () => {
		open({ onJoin, ...others, maxMembers: 1 });
		const ws = mockWs();
		await subscribe(ws);
		const seen = events().length;
		expect(await group.join(ws, platform, 'admin')).toBe(true);
		expect(events().slice(seen)).toEqual([['leave', { role: 'member', count: 1 }], ['join', { role: 'admin', count: 1 }]]);
		expect(calls).toEqual([['onJoin', 'member'], ['onJoin', 'admin']]);
		expect([group.localMembers(), await roster(), await group.count()]).toEqual([[{ ws, role: 'admin' }], ['admin'], 1]);
		platform.reset();
		await group.publish(platform, 'secret', 1, 'admin');
		expect(platform.sent.map(({ event }) => event)).toEqual(['secret']);
		await group.leave(ws, platform);
		expect([await roster(), calls.at(-1)]).toEqual([[], ['onLeave']]);
	});

	it('keeps the old role when onJoin refuses', async () => {
		open({ onJoin: (_ws, role) => role !== 'admin' });
		const ws = mockWs();
		await group.join(ws, platform);
		expect(await group.join(ws, platform, 'admin')).toBe(false);
		expect([group.localMembers(), await roster()]).toEqual([[{ ws, role: 'member' }], ['member']]);
	});

	it('refuses a role that does not exist and keeps the old one', async () => {
		open();
		const ws = mockWs();
		await group.join(ws, platform);
		await expect(group.join(ws, platform, 'owner')).rejects.toThrow('invalid role');
		expect(await roster()).toEqual(['member']);
	});

	it('does not let the hook of the page change a role server code gave', async () => {
		open();
		const ws = mockWs();
		await group.join(ws, platform, 'admin');
		expect(await group.join(ws, pagePlatform(ws, platform, TOPIC), 'viewer')).toBe(true);
		expect(await roster()).toEqual(['admin']);
	});

	it('ends at once with a leave() during the change, and a page that subscribes then is a member again', async () => {
		const define = client.redis.defineCommand.bind(client.redis), answer = Promise.withResolvers();
		let stalled = false;
		client.redis.defineCommand = (name, options) => {
			define(name, options);
			if (!options.lua.includes('JOIN: maxMembers')) return;
			const run = client.redis[name];
			client.redis[name] = async (...args) => {
				if (stalled) { stalled = false; await answer.promise; }
				return run.apply(client.redis, args);
			};
		};
		open(others);
		const ws = mockWs();
		await group.join(ws, platform);
		stalled = true;
		const changing = group.join(ws, platform, 'admin');
		await expect.poll(() => stalled).toBe(false);
		const leaving = group.leave(ws, platform);
		expect([group.has(ws), ws.isSubscribed(TOPIC), group.localMembers()]).toEqual([false, false, []]);
		const page = subscribe(ws);
		answer.resolve();
		expect([await changing, await page]).toEqual([false, undefined]);
		await leaving;
		expect([group.localMembers(), ws.isSubscribed(TOPIC), await roster()]).toEqual([[{ ws, role: 'member' }], true, ['member']]);
		expect(calls).toEqual([['onLeave']]);
		await unsubscribe(ws);
		expect([group.has(ws), await roster()]).toEqual([false, []]);
	});

	it('announces the change before the leave that comes during it', async () => {
		open(others);
		const ws = mockWs();
		await group.join(ws, platform);
		const changing = group.join(ws, platform, 'admin'), leaving = group.leave(ws, platform);
		expect(await changing).toBe(false);
		await leaving;
		const counts = { join: 0, leave: 0 };
		for (const [event] of events()) counts[event]++;
		expect(counts.join).toBe(counts.leave);
		expect([group.has(ws), await roster(), calls]).toEqual([false, [], [['onLeave']]]);
	});

	it('frees the old entry that a late heartbeat writes back after the change', async () => {
		const options = { memberTtl: 3 };
		open(options);
		const far = createGroup(client, 'room', options), fresh = createGroup(client, 'room', options), ws = mockWs(), known = mockWs(), late = mockWs();
		await group.join(ws, platform);
		await far.join(mockWs(), platform, 'viewer');
		// The heartbeat runs every second. Redis holds the next one until the role has changed.
		const { pipeline } = client.redis, changed = Promise.withResolvers(), sent = Promise.withResolvers(), written = Promise.withResolvers();
		client.redis.pipeline = () => {
			client.redis.pipeline = pipeline;
			const pipe = pipeline();
			return new Proxy(pipe, { get: (_, name) => name !== 'exec' ? pipe[name] : async () => {
				sent.resolve();
				await changed.promise;
				const results = await pipe.exec();
				written.resolve();
				return results;
			} });
		};
		await sent.promise;
		expect(await group.join(ws, platform, 'admin')).toBe(true);
		changed.resolve();
		await written.promise;
		expect(await roster()).toEqual(['admin', 'member', 'viewer']);
		await far.join(known, platform, 'viewer');
		expect(lists(known)[0]).toEqual(['admin', 'viewer', 'viewer']);
		// This server heard neither the leave nor the join.
		await fresh.join(late, platform, 'viewer');
		expect(lists(late)[0]).toContain('member');
		const present = ['admin', 'viewer', 'viewer', 'viewer'];
		await expect.poll(roster, { timeout: 1500 }).toEqual(present);
		await expect.poll(() => lists(late).at(-1)).toEqual(present);
		far.destroy();
		fresh.destroy();
	}, 10000);

	it('keeps the old role when Redis loses the answer, and corrects every list with the next heartbeat', async () => {
		const define = client.redis.defineCommand.bind(client.redis);
		let lost = false;
		client.redis.defineCommand = (name, options) => {
			define(name, options);
			if (!options.lua.includes('JOIN: maxMembers')) return;
			const run = client.redis[name];
			client.redis[name] = async (...args) => {
				const reply = await run.apply(client.redis, args);
				if (lost) { lost = false; throw new Error('timed out'); }
				return reply;
			};
		};
		open({ memberTtl: 1 });
		const far = createGroup(client, 'room', { memberTtl: 1 }), ws = mockWs(), here = mockWs(), there = mockWs();
		await group.join(ws, platform);
		lost = true;
		await expect(group.join(ws, platform, 'admin')).rejects.toThrow('timed out');
		expect(group.localMembers()).toEqual([{ ws, role: 'member' }]);
		await group.join(here, platform, 'viewer');
		await far.join(there, platform, 'viewer');
		expect(lists(there)[0]).toContain('admin');
		await expect.poll(roster, { timeout: 3000 }).toEqual(['member', 'viewer', 'viewer']);
		for (const reader of [here, there]) await expect.poll(() => lists(reader).at(-1), { timeout: 3000 }).toEqual(['member', 'viewer', 'viewer']);
		await wait(500);
		expect(await roster()).toEqual(['member', 'viewer', 'viewer']);
		far.destroy();
	});
});

describe.skipIf(knowsPageJoins)('with an adapter that does not tell who joined', () => {
	it('a repeated join changes nothing and the page\'s unsubscribe ends the membership', async () => {
		open();
		const ws = mockWs();
		await group.join(ws, platform);
		expect([await subscribe(ws), await group.join(ws, platform, 'admin')]).toEqual([undefined, true]);
		expect([await roster(), lists(ws).length]).toEqual([['member'], 1]);
		await unsubscribe(ws);
		expect([group.has(ws), await roster()]).toEqual([false, []]);
	});
});
