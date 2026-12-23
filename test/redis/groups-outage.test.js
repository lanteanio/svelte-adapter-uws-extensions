// Join and leave events that Redis did not take. Every list has to be right after the next heartbeat.
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { createGroup } from '../../src/redis/groups.js';
import { SUBSCRIBER_RESTORED } from '../../src/shared/redis-subscriber.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { receivedLists } from '../helpers/group-lists.js';
import { mockWs } from '../helpers/mock-ws.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { getRuntimeEnv, resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';

// The heartbeat of this memberTtl runs every second. Lists in doubt are checked 2 s after it.
const options = { memberTtl: 3 };
let client, near, far, nearPlatform, farPlatform, stopped;
// Time only passes in wait() and poll(). `busy` is what synchronous work took of it.
let busy = 0;
const clock = { now: () => Date.now(), wallEpoch: () => Date.now(), monotonic: () => Date.now() + busy };
const groups = [];
/** Like createGroup, with the subscriber connection within reach. */
const open = (extra) => {
	const own = Object.create(client);
	let sub;
	own.duplicate = (...args) => sub = client.duplicate(...args);
	const group = Object.assign(createGroup(own, 'room', { ...options, ...extra }), {
		subscriber: {
			pause() { sub.channels = [...sub._subscribedChannels]; sub._subscribedChannels.clear(); },
			resume() {
				if (sub._subscribedChannels.size > 0) return;
				for (const channel of sub.channels) sub._subscribedChannels.add(channel);
				sub._listeners.get(SUBSCRIBER_RESTORED)();
			}
		}
	});
	groups.push(group);
	return group;
};

beforeEach(async () => {
	vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'Date'] });
	setRuntimeEnv({ clock });
	client = mockRedisClient('outage:');
	stopped = null;
	const define = client.redis.defineCommand.bind(client.redis);
	client.redis.defineCommand = (name, script) => {
		define(name, script);
		const kind = script.lua.includes('GROUP_LEAVE') ? 'leave' : script.lua.includes('JOIN: maxMembers') ? 'join' : null;
		if (kind === null) return;
		const run = client.redis[name];
		client.redis[name] = async (...args) => {
			if (kind === 'leave' && stopped?.leaves) throw new Error('down');
			const result = await run.apply(client.redis, args);
			if (stopped?.replies === kind) throw new Error('no answer');
			return result;
		};
	};
	const publish = client.redis.publish.bind(client.redis);
	client.redis.publish = async (channel, raw) => {
		const { event } = JSON.parse(raw);
		if (!stopped?.events.includes(event)) return publish(channel, raw);
		if (stopped.delivered) await publish(channel, raw);
		throw new Error('down');
	};
	near = open(); far = open();
	nearPlatform = mockPlatform(); farPlatform = mockPlatform();
});
afterEach(() => {
	for (const group of groups.splice(0)) group.destroy();
	resetRuntimeEnv();
	vi.useRealTimers();
});

const wait = ms => vi.advanceTimersByTimeAsync(ms);
/** Like expect.poll, on the clock of this file. */
const poll = (read, { timeout = 1000 } = {}) => new Proxy({}, { get: (_, matcher) => async (...args) => {
	for (const end = Date.now() + timeout; ; await wait(20)) {
		try { return expect(read())[matcher](...args); } catch (error) { if (Date.now() >= end) throw error; }
	}
} });
/** Let time pass until this has settled. */
async function settled(promise) {
	let open = true;
	const end = () => { open = false; };
	promise.then(end, end);
	while (open) await wait(20);
	return promise;
}
const events = (platform, event) => platform.published.filter(frame => frame.event === event).length;
/** The list this socket's client shows, by the rules of the adapter's group client. */
function list(platform, ws) {
	return platform.view.get(ws).toSorted();
}
/** Keep the list of every socket that joined through this platform. */
function follow(platform) {
	platform.view = new Map();
	const { send, publish } = receivedLists(platform);
	platform.send = (ws, topic, event, data) => {
		if (event === 'members') platform.view.set(ws, data.map(({ role }) => role));
		return send.call(platform, ws, topic, event, data);
	};
	platform.publish = (topic, event, data, frameOptions) => {
		for (const [ws, roles] of platform.view) {
			if (!ws.isSubscribed(topic)) continue;
			if (event === 'members') platform.view.set(ws, data.map(({ role }) => role));
			else if (event === 'join') roles.push(data.role);
			else if (event === 'leave' && roles.includes(data.role)) roles.splice(roles.indexOf(data.role), 1);
		}
		return publish.call(platform, topic, event, data, frameOptions);
	};
	return platform;
}
async function room() {
	follow(nearPlatform); follow(farPlatform);
	const leaving = mockWs(), here = mockWs(), there = mockWs();
	await near.join(leaving, nearPlatform, 'admin');
	await near.join(here, nearPlatform, 'viewer');
	await far.join(there, farPlatform, 'member');
	await wait(250);
	return { leaving, here, there };
}
const both = async ({ here, there }, roles) => {
	await poll(() => [list(nearPlatform, here), list(farPlatform, there)], { timeout: 5000 }).toEqual([roles, roles]);
	// Nothing changes it afterwards.
	await wait(300);
	expect([list(nearPlatform, here), list(farPlatform, there)]).toEqual([roles, roles]);
};

it.each([
	['nothing', { leaves: true, events: ['leave'] }],
	// Its reply was lost, so the same event comes again.
	['the event', { leaves: true, events: ['leave'], delivered: true }]
])('tells the other servers once of a leave when Redis took %s', async (_label, outage) => {
	const members = await room();
	stopped = outage;
	await near.leave(members.leaving, nearPlatform);
	stopped = null;
	await both(members, ['member', 'viewer']);
	expect([events(nearPlatform, 'leave'), events(farPlatform, 'leave')]).toEqual([1, 1]);
});

it.each([
	['lost', undefined],
	['delivered, but its reply was lost', true]
])('corrects the lists when Redis took the removal and the event was %s', async (_label, delivered) => {
	const members = await room();
	stopped = { events: ['leave'], delivered };
	await near.leave(members.leaving, nearPlatform);
	stopped = null;
	await both(members, ['member', 'viewer']);
	expect(events(farPlatform, 'leave')).toBe(delivered ? 1 : 0);
});

it('corrects the lists after a join event that was lost, also when the first correction is lost', async () => {
	const members = await room();
	stopped = { events: ['join', '__role_filtered'] };
	await near.join(mockWs(), nearPlatform, 'viewer');
	await wait(1300);
	expect(list(farPlatform, members.there)).toEqual(['admin', 'member', 'viewer']);
	stopped = null;
	await both(members, ['admin', 'member', 'viewer', 'viewer']);
});

it.each([
	['before', false],
	['after', true]
])('frees a member that a late heartbeat writes back %s the next one, and corrects a server that started meanwhile', async (_label, overtaken) => {
	const members = await room();
	const { pipeline } = client.redis, left = Promise.withResolvers(), sent = Promise.withResolvers(), written = Promise.withResolvers();
	client.redis.pipeline = () => {
		if (overtaken) client.redis.pipeline = pipeline;
		const pipe = pipeline();
		return new Proxy(pipe, { get: (_, name) => name !== 'exec' ? pipe[name] : async () => {
			// Only the heartbeat of this server names the member.
			if (near.has(members.leaving)) sent.resolve();
			await left.promise;
			const results = await pipe.exec();
			written.resolve();
			return results;
		} });
	};
	await settled(sent.promise);
	await settled(near.leave(members.leaving, nearPlatform));
	client.redis.pipeline = pipeline;
	if (overtaken) await wait(1100);
	left.resolve();
	await settled(written.promise);
	const fresh = open(), freshPlatform = follow(mockPlatform()), late = mockWs();
	await fresh.join(late, freshPlatform, 'viewer');
	expect(list(freshPlatform, late)).toContain('admin');
	await poll(() => list(freshPlatform, late), { timeout: 5000 }).toEqual(['member', 'viewer', 'viewer']);
	await both(members, ['member', 'viewer', 'viewer']);
	expect(events(farPlatform, 'leave')).toBe(1);
});

/** Cut both servers off: no command and no event reaches them. The returned function ends it. */
async function cutOff() {
	const { pipeline } = client.redis, kept = groups.map(group => group.subscriber);
	const lists = () => [nearPlatform, farPlatform].map(({ sent }) => sent.filter(frame => frame.event === 'members').length);
	const before = lists();
	client.redis.pipeline = () => new Proxy(pipeline(), { get: (pipe, name) => name === 'exec' ? async () => { throw new Error('down'); } : pipe[name] });
	for (const sub of kept) sub.pause();
	return {
		restore() { client.redis.pipeline = pipeline; for (const sub of kept) sub.resume(); },
		listsSent: () => lists().map((count, i) => count - before[i])
	};
}

it.each([
	['a short gap', 300, async () => {}],
	['a restart that lost the data', 300, () => client.redis.del(client.key('group:{room}:members'), client.key('group:{room}:exp'))],
	['an outage longer than memberTtl', 3300, async () => {}]
])('sends nobody a list after %s if nothing has changed', async (_label, ms, happens) => {
	const members = await room();
	const outage = await cutOff();
	await wait(ms);
	await happens();
	outage.restore();
	await wait(5500);
	await both(members, ['admin', 'member', 'viewer']);
	expect(outage.listsSent()).toEqual([0, 0]);
	expect(await far.count()).toBe(3);
});

it('puts members back into the lists sent while their server was away longer than memberTtl', async () => {
	const members = await room();
	const hold = near.subscriber;
	const { pipeline } = client.redis;
	const roster = Object.values(await client.redis.hgetall(client.key('group:{room}:members'))).map(raw => JSON.parse(raw));
	const { instanceId } = roster.find(({ role }) => role === 'admin');
	// Only the heartbeats of this server fail.
	client.redis.pipeline = () => {
		const pipe = pipeline();
		let own = false;
		return new Proxy(pipe, { get: (_, name) => name === 'exec' ? async () => { if (own) throw new Error('down'); return pipe.exec(); }
			: (...args) => { if (args.some(arg => typeof arg === 'string' && arg.includes(instanceId))) own = true; return pipe[name](...args); } });
	};
	hold.pause();
	await wait(4500);
	const late = mockWs();
	await far.join(late, farPlatform, 'viewer');
	expect(list(farPlatform, late)).toEqual(['member', 'viewer']);
	client.redis.pipeline = pipeline;
	hold.resume();
	const all = ['admin', 'member', 'viewer', 'viewer'];
	await poll(() => list(farPlatform, late), { timeout: 6000 }).toEqual(all);
	await both(members, all);
});

it('does not repeat a leave the others may have forgotten', async () => {
	const members = await room(), second = mockWs();
	await near.join(second, nearPlatform, 'admin');
	const outage = await cutOff();
	far.subscriber.resume();
	stopped = { leaves: true, events: ['leave'], delivered: true };
	await near.leave(second, nearPlatform);
	await wait(3300);
	await near.leave(members.here, nearPlatform);
	stopped = null;
	outage.restore();
	await wait(4500);
	expect(list(farPlatform, members.there)).toEqual(['admin', 'member']);
	expect(events(farPlatform, 'leave')).toBe(2);
});

it('corrects the lists while a heartbeat stays without an answer', async () => {
	const members = await room(), { pipeline } = client.redis;
	let held = false;
	client.redis.pipeline = () => {
		const pipe = pipeline();
		return new Proxy(pipe, { get: (_, name) => name === 'exec' && !held ? () => { held = true; return new Promise(() => {}); } : pipe[name] });
	};
	await poll(() => held, { timeout: 3000 }).toBe(true);
	stopped = { events: ['leave'] };
	await settled(near.leave(members.leaving, nearPlatform));
	stopped = null;
	await both(members, ['member', 'viewer']);
});

it('takes the members of a server that is gone out of the other lists', async () => {
	const members = await room();
	near.destroy();
	await poll(() => list(farPlatform, members.there), { timeout: 8000 }).toEqual(['member']);
});

it('hears that the group was closed while it was cut off', async () => {
	const { here } = await room();
	near.subscriber.pause();
	await far.close(farPlatform);
	expect(near.has(here)).toBe(true);
	near.subscriber.resume();
	await poll(() => near.has(here)).toBe(false);
	expect(events(nearPlatform, 'close')).toBe(1);
});

/** Have every pipeline go through `make(pipe)`. The returned function ends it. */
function pipelines(make) {
	const { pipeline } = client.redis;
	client.redis.pipeline = () => make(pipeline());
	return () => { client.redis.pipeline = pipeline; };
}
/** Heartbeats go on, but remove nobody whose entry has expired. */
const keepExpired = () => pipelines(pipe => new Proxy(pipe, { get: (_, name) => (...args) =>
	args.length === 4 && args[0] === 2 && args[3] === options.memberTtl * 1000 ? pipe.hdel(args[1], 'nobody') : pipe[name](...args) }));
/** Resolves once the entry with this role has expired. */
async function expired(role) {
	const entries = Object.values(await client.redis.hgetall(client.key('group:{room}:members'))).map(raw => JSON.parse(raw));
	await wait(entries.find(entry => entry.role === role).ts + options.memberTtl * 1000 + 50 - Date.now());
}

it('takes the members of a server that is gone out of the lists although the answer to their removal was lost', async () => {
	const members = await room();
	near.destroy();
	let lost = 0;
	pipelines(pipe => new Proxy(pipe, { get: (_, name) => name !== 'exec' ? pipe[name] : async () => {
		const results = await pipe.exec();
		if (results.at(-4)?.[1] > 0) { lost++; throw new Error('no answer'); }
		return results;
	} }));
	await poll(() => list(farPlatform, members.there), { timeout: 9000 }).toEqual(['member']);
	expect(lost).toBe(1);
});

it.each([
	['a leave', 'leave', undefined],
	['a leave whose answer was lost', 'leave', { replies: 'leave', events: [] }],
	['a join', 'join', undefined],
	['a join whose answer was lost', 'join', { replies: 'join', events: [] }],
	['a cancelled join', 'cancel', undefined],
	['a cancelled join whose answer was lost', 'cancel', { replies: 'leave', events: [] }]
])('takes the members of a server that is gone out of the lists after %s removed them', async (_label, kind, outage) => {
	const members = await room(), other = mockWs();
	if (kind === 'leave') await far.join(other, farPlatform, 'viewer');
	// The failure alone has lists of the last seconds checked.
	if (outage) await wait(4000);
	near.destroy();
	const restore = keepExpired(), over = expired('admin');
	const reading = Promise.withResolvers(), { hgetall } = client.redis;
	let joining;
	if (kind === 'cancel') {
		client.redis.hgetall = async (...args) => { client.redis.hgetall = hgetall; await reading.promise; return hgetall.apply(client.redis, args); };
		joining = far.join(other, farPlatform, 'viewer');
	}
	await over;
	stopped = outage;
	if (kind === 'leave') await far.leave(other, farPlatform);
	else if (kind === 'cancel') {
		const left = far.leave(other, farPlatform);
		reading.resolve();
		expect(await joining).toBe(false);
		await left;
	} else await far.join(other, farPlatform, 'viewer').catch(() => {});
	stopped = null;
	restore();
	const present = kind === 'join' && !outage ? ['member', 'viewer'] : ['member'];
	await poll(() => list(farPlatform, members.there), { timeout: 6000 }).toEqual(present);
});

it('puts members back into a list read while the roster was empty', async () => {
	const members = await room(), late = mockWs();
	await client.redis.del(client.key('group:{room}:members'), client.key('group:{room}:exp'));
	await far.join(late, farPlatform, 'viewer');
	expect(list(farPlatform, late)).toEqual(['viewer']);
	const all = ['admin', 'member', 'viewer', 'viewer'];
	await poll(() => list(farPlatform, late), { timeout: 6000 }).toEqual(all);
	await both(members, all);
});

it('puts members back into a list read after a server had sent no heartbeat for memberTtl', async () => {
	near.destroy();
	const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
	near = open({ breaker });
	const members = await room();
	breaker.failure(new Error('down'));
	const restore = keepExpired();
	await expired('viewer');
	// Too old for the list this server sent, so it reads the roster again.
	const event = { instanceId: 'other', event: 'join', data: { role: 'viewer' }, id: 'other:1', at: Date.now() - 60000 };
	await client.redis.publish(client.key('group:{room}:events'), JSON.stringify(event));
	await poll(() => list(farPlatform, members.there)).toEqual(['member']);
	breaker.reset();
	await wait(1200);
	restore();
	await poll(() => list(farPlatform, members.there), { timeout: 5000 }).toEqual(['admin', 'member', 'viewer']);
	breaker.destroy();
});

it.each([1, 2])('corrects a client that ignored %i leaves because it did not show the members', async count => {
	const members = await room(), unseen = Array.from({ length: count }, () => mockWs()), last = mockWs();
	await near.leave(members.leaving, nearPlatform);
	far.subscriber.pause();
	for (const ws of unseen) await near.join(ws, nearPlatform, 'admin');
	far.subscriber.resume();
	for (const ws of unseen) await near.leave(ws, nearPlatform);
	await near.join(last, nearPlatform, 'admin');
	await wait(200);
	far.subscriber.pause();
	await near.leave(last, nearPlatform);
	far.subscriber.resume();
	expect(list(farPlatform, members.there)).toEqual(['admin', 'member', 'viewer']);
	await both(members, ['member', 'viewer']);
});

it('keeps no timer after destroy() while a check waits', async () => {
	const pending = new Set(), { timers } = getRuntimeEnv();
	setRuntimeEnv({ clock, timers: {
		set(callback, ms) { const timer = timers.set(() => { pending.delete(timer); callback(); }, ms); pending.add(timer); return timer; },
		clear(timer) { pending.delete(timer); timers.clear(timer); }
	} });
	try {
		await room();
		await poll(() => pending.size, { timeout: 3000 }).toBe(0);
		near.subscriber.pause();
		near.subscriber.resume();
		expect(pending.size).toBe(1);
		near.destroy();
		expect(pending.size).toBe(0);
	} finally { setRuntimeEnv({ clock }); }
});

/** Lists that single sockets and all of them got through far, since the call. */
function listFrames() {
	const { sent, published } = farPlatform;
	const from = [sent.length, published.length], members = ({ event }) => event === 'members';
	return () => {
		const forAll = published.slice(from[1]).filter(members).length, received = sent.slice(from[0]).filter(members);
		return { forAll, received };
	};
}
async function crowd(count, role = 'member') {
	const sockets = Array.from({ length: count }, () => mockWs());
	for (const ws of sockets) {
		await far.join(ws, farPlatform, role);
		await wait(1);
	}
	return sockets;
}
/** Everybody on far misses that this member joins. */
async function missed() {
	far.subscriber.pause();
	await near.join(mockWs(), nearPlatform, 'admin');
	far.subscriber.resume();
}
const everyone = async (group) => {
	const entries = Object.values(await client.redis.hgetall(client.key('group:{room}:members')));
	expect(entries).toHaveLength(await group.count());
	return entries.map(raw => JSON.parse(raw).role).toSorted();
};

it('sends one list for all when most clients of a server need it', async () => {
	await room();
	const sockets = await crowd(60);
	await missed();
	const frames = listFrames(), { hgetall } = client.redis;
	// One more is joining when the list goes out, and one has left.
	let late;
	const gone = sockets.pop();
	client.redis.hgetall = async (...args) => {
		client.redis.hgetall = hgetall;
		const entries = await hgetall.apply(client.redis, args);
		await far.leave(gone, farPlatform);
		late = mockWs();
		void far.join(late, farPlatform, 'viewer');
		return entries;
	};
	await poll(() => frames().forAll, { timeout: 5000 }).toBe(1);
	await poll(() => far.has(late)).toBe(true);
	await wait(400);
	const all = await everyone(far);
	for (const ws of [...sockets, late]) expect(list(farPlatform, ws)).toEqual(all);
	expect(frames().received.filter(({ ws }) => ws === gone)).toEqual([]);
});

it('knows that a list for all also reached those who had not needed one yet', async () => {
	await room();
	// The list of the first member is too old for the event below to concern it.
	await wait(5100);
	await crowd(20);
	await missed();
	const frames = listFrames();
	const event = { instanceId: 'other', event: 'join', data: { role: 'viewer' }, id: 'other:1', at: Date.now() - 60000 };
	await client.redis.publish(client.key('group:{room}:events'), JSON.stringify(event));
	await poll(() => frames().forAll).toBe(1);
	const { length } = farPlatform.sent;
	// Then the check of all lists finds nothing to send.
	await wait(3500);
	expect(farPlatform.sent.slice(length)).toEqual([]);
});

it('lets other work run between the lists for a smaller part of the clients', async () => {
	const members = await room(), wrong = await crowd(160);
	// From here on only the check of all lists can find them.
	await wait(5100);
	await missed();
	const right = await crowd(200, 'viewer');
	const frames = listFrames(), { send } = farPlatform;
	let turns = 0, atOnce = 0, during;
	const gone = wrong.pop();
	farPlatform.send = (ws, topic, event, data) => {
		if (event === 'members') {
			// Each one takes a whole turn, so the comparison below comes in between.
			busy += 10;
			if (turns === 0) atOnce++;
			if (!during) {
				setTimeout(() => { turns++; }, 0);
				// Someone leaves, someone joins, and all lists are to be compared once more.
				const event = { instanceId: 'other', event: '__role_filtered', data: { event: 'leave', role: '' }, gone: { id: 'other:1', from: 1, age: 0 } };
				during = Promise.all([
					far.leave(gone, farPlatform),
					near.join(mockWs(), nearPlatform, 'admin'),
					client.redis.publish(client.key('group:{room}:events'), JSON.stringify(event))
				]);
			}
		}
		return send(ws, topic, event, data);
	};
	await poll(() => during, { timeout: 5000 }).toBeDefined();
	await during;
	await wait(1500);
	expect(atOnce).toBe(1);
	const { forAll, received } = frames(), all = await everyone(far);
	expect(forAll).toBe(0);
	// One for each who needed it.
	expect(new Set(received.map(({ ws }) => ws))).toEqual(new Set([members.there, ...wrong]));
	expect(received).toHaveLength(160);
	for (const ws of [members.there, ...wrong, ...right]) expect(list(farPlatform, ws)).toEqual(all);
});
