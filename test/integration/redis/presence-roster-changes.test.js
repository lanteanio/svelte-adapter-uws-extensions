import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { isDeepStrictEqual } from 'node:util';
import { afterEach, describe, expect, it } from 'vitest';
import { FINALIZE_JOIN_SCRIPT, JOIN_SCRIPT } from '../../../src/redis/presence/lua.js';
import { evalCachedName } from '../../../src/shared/eval-cached.js';
import { createPresence } from '../../../src/redis/presence.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl } from '../helpers/capabilities.js';
import { subscriberGap } from '../helpers/subscriber-gap.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { parkFrame } from '../../helpers/park-frame.js';
import { mockWs } from '../../helpers/mock-ws.js';

const ROOM = '__presence:room';
const poll = read => expect.poll(read, { timeout: 5000, interval: 10 });
const cleanups = [];

// Let Redis run the next call of `method`. Only its reply waits.
function holdReply(target, method) {
	const original = target[method];
	const arrived = Promise.withResolvers(), resume = Promise.withResolvers();
	target[method] = async function (...args) {
		target[method] = original;
		const reply = await original.apply(this, args);
		arrived.resolve();
		await resume.promise;
		return reply;
	};
	return { arrived: arrived.promise, release: resume.resolve };
}

/** Apply a frame the way the browser store does. */
function applyFrame(roster, event, data) {
	if (event === 'state') return { ...data };
	if (event === 'heartbeat') return { ...roster, ...data };
	if (event !== 'diff') return roster;
	const next = { ...roster };
	for (const key of Object.keys(data.leaves)) delete next[key];
	Object.assign(next, data.joins);
	for (const [key, fields] of Object.entries(data.updates ?? {})) if (next[key]) next[key] = { ...next[key], ...fields };
	return next;
}

describe.skipIf(!hashFieldTtl)('presence changes during a roster read', () => {
	afterEach(async () => { for (const cleanup of cleanups.splice(0).reverse()) await cleanup(); });

	/** Two servers on one Redis. */
	function start(options = {}, park) {
		const keyPrefix = 'roster-changes:' + randomUUID() + ':';
		return [0, 1].map(() => {
			const client = createBackendClient({ keyPrefix });
			const gap = subscriberGap(client), parked = park?.(client);
			const platform = mockPlatform();
			const views = new Map();
			const { publish, send } = platform;
			platform.publish = function (topic, event, data, ...rest) {
				for (const [ws, view] of views) if (ws.isSubscribed(topic)) view.take(event, structuredClone(data));
				return publish.call(this, topic, event, data, ...rest);
			};
			platform.send = function (ws, topic, event, data, ...rest) {
				views.get(ws)?.take(event, structuredClone(data));
				return send.call(this, ws, topic, event, data, ...rest);
			};
			const tracker = createPresence(client, {
				binary: false, heartbeat: 600000, topicThrottle: 0, transient: ['typing'],
				select: ({ id, name }) => ({ id, name }), ...options
			});
			cleanups.push(async () => {
				tracker.destroy();
				await resetBackendKeys(client);
				await client.quit();
			});
			function open(id, name = id) {
				const ws = mockWs({ id, name });
				const view = {
					ws, id, frames: [], roster: null,
					take(event, data) { view.frames.push({ event, data }); view.roster = applyFrame(view.roster, event, data); }
				};
				views.set(ws, view);
				return view;
			}
			return {
				client, gap, parked, tracker, platform, open,
				async join(id, name) {
					const view = open(id, name);
					await tracker.join(view.ws, 'room', platform);
					return view;
				},
				async watch() {
					const view = open('viewer');
					await tracker.sync(view.ws, 'room', platform);
					return view;
				},
				leave: view => tracker.leave(view.ws, platform, 'room'),
				update: (view, fields) => tracker.update(view.ws, 'room', fields, platform)
			};
		});
	}

	/** The room as Redis has it. */
	const members = async ({ tracker }) => Object.fromEntries((await tracker.list('room')).map(data => [data.id, data]));

	// `server` makes every kind of change while the roster read of `host` waits.
	async function changeEverything(server, watcher, present, joining = {}) {
		// A join shares a waiting read of its own server until somebody leaves.
		await server.leave(present.leaver);
		await server.join('new');
		await server.update(present.editor, { color: 'red', typing: true });
		await server.update(present.editor, { size: 2 });
		await server.join('editor', 'Renamed');
		await server.leave(await server.join('passer'));
		await server.leave(present.returner);
		await server.join('returner', 'Again');
		const now = {
			watched: { id: 'watched', name: 'watched' }, new: { id: 'new', name: 'new' },
			editor: { id: 'editor', name: 'Renamed', color: 'red', size: 2 }, returner: { id: 'returner', name: 'Again' }
		};
		expect(await members(server)).toEqual({ ...now, ...joining });
		// This server has heard everything, and sent it to those already watching.
		await poll(() => watcher.roster).toEqual(now);
		return now;
	}

	async function populate(server) {
		await server.join('watched');
		return { leaver: await server.join('leaver'), editor: await server.join('editor'), returner: await server.join('returner') };
	}

	describe.each(['another server', 'the same server'])('made by %s', origin => {
		it('are in the first roster of a viewer', async () => {
			const [host, peer] = start(), server = origin === 'the same server' ? host : peer;
			const present = await populate(server);
			const watcher = await host.watch();
			const read = holdReply(host.client.redis, 'hgetall');
			const first = host.open('viewer'), second = host.open('viewer');
			const syncing = [first, second].map(view => host.tracker.sync(view.ws, 'room', host.platform));
			await read.arrived;
			const now = await changeEverything(server, watcher, present);
			read.release();
			await Promise.all(syncing);
			for (const { frames } of [first, second]) expect(frames).toEqual([{ event: 'state', data: now }]);
			host.tracker.flushDiffs();
			for (const { roster } of [first, second]) expect(roster).toEqual(now);
		});

		it.each(['roster read', 'confirmation'])('are in the first roster of a member whose %s waits', async step => {
			const [host, peer] = start(), server = origin === 'the same server' ? host : peer;
			const present = await populate(server);
			const watcher = await host.watch();
			const { redis } = host.client;
			const reply = holdReply(redis, step === 'roster read' ? 'hgetall' : evalCachedName(redis, FINALIZE_JOIN_SCRIPT));
			const joining = host.join('joiner');
			await reply.arrived;
			const own = { joiner: { id: 'joiner', name: 'joiner' } };
			// A confirmed row is in Redis before its reply is here.
			const now = await changeEverything(server, watcher, present, step === 'confirmation' ? own : {});
			reply.release();
			const joiner = await joining;
			expect(joiner.frames.filter(f => f.event === 'state')).toEqual([{ event: 'state', data: { ...now, ...own } }]);
			host.tracker.flushDiffs();
			expect(joiner.roster).toEqual({ ...now, ...own });
		});
	});

	it('leave out an erased member and show the one who joined afterwards', async () => {
		const [host, peer] = start();
		const erased = await peer.join('alice', 'Old');
		await peer.update(erased, { color: 'before' });
		await peer.join('bob', 'Old');
		const watcher = await host.watch();
		const read = holdReply(host.client.redis, 'hgetall');
		const viewing = host.watch();
		await read.arrived;
		expect(await peer.tracker.purgeUser(null, 'alice')).toBe(1);
		expect(await peer.tracker.purgeUser(null, 'bob')).toBe(1);
		await peer.join('alice', 'New');
		await poll(() => watcher.roster).toEqual({ alice: { id: 'alice', name: 'New' } });
		read.release();
		const viewer = await viewing;
		expect(viewer.frames[0]).toEqual({ event: 'state', data: { alice: { id: 'alice', name: 'New' } } });
	});

	describe.each([undefined, 300])('from before the channel of the room was closed, with a throttle of %s ms', topicThrottle => {
		const flushed = () => delay((topicThrottle ?? 16) + 50);

		it('do not take off a member who came back on another server', async () => {
			const [host, peer] = start({ topicThrottle });
			const alice = await host.join('alice');
			await flushed();
			await host.leave(alice);
			await peer.join('alice');
			const viewer = await host.watch();
			await flushed();
			expect(viewer.roster).toEqual({ alice: { id: 'alice', name: 'alice' } });
		});

		it('do not bring back a member who has left on another server', async () => {
			const [host, peer] = start({ topicThrottle });
			const earlier = await host.watch();
			const heard = host.gap.message(frame => frame.event === 'join');
			const alice = await peer.join('alice');
			await heard;
			await host.leave(earlier);
			await peer.leave(alice);
			const viewer = await host.watch();
			await flushed();
			expect(viewer.roster).toEqual({});
			await peer.join('bob');
			await poll(() => viewer.roster).toEqual({ bob: { id: 'bob', name: 'bob' } });
		});
	});

	it('that were missed while the channel of the room was closed are read again', async () => {
		const [host, peer] = start();
		const alice = await peer.join('alice');
		await peer.join('bob');
		const read = holdReply(host.client.redis, 'hgetall');
		const given = host.open('carol');
		// The join gives up as soon as its reservation is answered, before the read.
		const refused = expect(host.tracker.join(given.ws, 'room', host.platform)).rejects.toMatchObject({ code: 'WS_CLOSED' });
		await read.arrived;
		await host.leave(given);
		await peer.leave(alice);
		const viewing = host.watch();
		await delay(50);
		read.release();
		await refused;
		expect((await viewing).roster).toEqual({ bob: { id: 'bob', name: 'bob' } });
	});

	it('that the subscriber missed come with the recovered roster', async () => {
		const [host, peer] = start();
		const gone = await peer.join('gone');
		await peer.join('stays');
		await host.watch();
		const read = holdReply(host.client.redis, 'hgetall');
		const viewing = host.watch();
		await read.arrived;
		await host.gap.reconnect(async () => {
			await peer.leave(gone);
			await peer.join('new');
		});
		const after = { stays: { id: 'stays', name: 'stays' }, new: { id: 'new', name: 'new' } };
		await poll(() => host.platform.published.findLast(f => f.topic === ROOM && f.event === 'state')?.data).toEqual(after);
		read.release();
		expect((await viewing).roster).toEqual(after);
	});

	it.each(['an update', 'a rename'])('by %s do not show a member whose erasure the subscriber missed', async change => {
		const [host, peer] = start();
		const alice = await host.join('alice', 'Old');
		await peer.join('bob');
		const { redis } = host.client;
		const bob = { bob: { id: 'bob', name: 'bob' } };
		await host.gap.reconnect(async () => {
			// The answer to this join is on its way while the user is erased.
			const reply = change === 'a rename' && holdReply(redis, evalCachedName(redis, FINALIZE_JOIN_SCRIPT));
			const renaming = reply && host.join('alice', 'Renamed');
			if (reply) await reply.arrived;
			expect(await peer.tracker.purgeUser(null, 'alice')).toBe(1);
			const read = holdReply(redis, 'hgetall');
			const viewing = host.watch();
			await read.arrived;
			if (reply) reply.release(); else await host.update(alice, { color: 'red' });
			await renaming;
			read.release();
			expect((await viewing).frames[0]).toEqual({ event: 'state', data: bob });
		});
		await poll(() => host.platform.published.findLast(f => f.topic === ROOM && f.event === 'state')?.data).toEqual(bob);
	});

	it('do not show an erased member again when the announcement of its join arrives after the gap', async () => {
		const [host, peer] = start({}, client => parkFrame(client, frame => frame.event === 'join' && frame.payload.key === 'alice'));
		await host.join('bob');
		await peer.join('alice');
		const deliver = await host.parked;
		await host.join('alice');
		await host.gap.reconnect(async () => { expect(await peer.tracker.purgeUser(null, 'alice')).toBe(1); });
		const viewer = await host.watch();
		deliver();
		await peer.join('carol');
		await poll(() => viewer.roster).toEqual({ bob: { id: 'bob', name: 'bob' }, carol: { id: 'carol', name: 'carol' } });
		expect(JSON.stringify(viewer.frames)).not.toContain('alice');
	});

	it.each(['before', 'after'])('show a member whose first join is given up %s another server joined', async order => {
		const [host, peer] = start();
		const watchers = [await host.watch(), await peer.watch()];
		const { redis } = host.client;
		const reply = holdReply(redis, evalCachedName(redis, FINALIZE_JOIN_SCRIPT));
		const abandoned = host.open('alice');
		const joining = host.tracker.join(abandoned.ws, 'room', host.platform);
		await reply.arrived;
		if (order === 'after') await peer.join('alice');
		await host.leave(abandoned);
		if (order === 'before') await peer.join('alice');
		reply.release();
		await expect(joining).rejects.toMatchObject({ code: 'WS_CLOSED' });
		const alice = { alice: { id: 'alice', name: 'alice' } };
		expect(await members(host)).toEqual(alice);
		for (const watcher of watchers) await poll(() => watcher.roster).toEqual(alice);
	});

	it.each([['join', 'stays'], ['rename', 'stays'], ['join', 'has left'], ['rename', 'has left']])('show the %s of another server that arrives after a local join of the same user who %s', async (change, tab) => {
		const [host, peer] = start({}, client => parkFrame(client, frame => frame.event === (change === 'join' ? 'join' : 'updated')));
		const watcher = await host.watch();
		const first = change === 'rename' && await peer.join('alice', 'Old');
		if (first) await poll(() => watcher.roster).toEqual({ alice: { id: 'alice', name: 'Old' } });
		await peer.join('alice', 'New');
		const deliver = await host.parked;
		// The row is in place, so this join has nothing to announce.
		const local = await host.join('alice', 'New');
		if (tab === 'has left') await host.leave(local);
		deliver();
		await poll(() => watcher.roster).toEqual({ alice: { id: 'alice', name: 'New' } });
	});

	it.each(['leave', 'close'])('take off a member whose last connection goes by %s before its join is answered', async how => {
		const [host, peer] = start();
		const watchers = [await host.watch(), await peer.watch()];
		// Servers already know an earlier membership of this user.
		await peer.leave(await peer.join('alice'));
		const first = await peer.join('alice');
		for (const watcher of watchers) await poll(() => Object.keys(watcher.roster)).toEqual(['alice']);
		const { redis } = host.client;
		const reply = holdReply(redis, evalCachedName(redis, JOIN_SCRIPT));
		const second = host.open('alice');
		const joining = host.tracker.join(second.ws, 'room', host.platform);
		await reply.arrived;
		await peer.leave(first);
		const leaving = how === 'leave' ? host.leave(second) : host.tracker.hooks.close(second.ws, { platform: host.platform, code: 1000 });
		reply.release();
		await expect(joining).rejects.toMatchObject({ code: 'WS_CLOSED' });
		await leaving;
		expect(await members(peer)).toEqual({});
		for (const watcher of watchers) await poll(() => watcher.roster).toEqual({});
	});

	// A heartbeat also repairs a missed join, so the first run has none. Field
	// changes of two servers can cross on the way to a third connection, and the
	// next heartbeat settles them.
	it.each([['members and names', 600000, ({ id, name }) => ({ id, name })], ['fields', 100, data => ({ ...data })]])('leave no viewer or member with wrong %s in a random run', async (_what, heartbeat, seen) => {
		let seed = 20;
		const random = n => {
			seed = seed + 0x6D2B79F5 | 0;
			let t = Math.imul(seed ^ seed >>> 15, 1 | seed);
			t = t + Math.imul(t ^ t >>> 7, 61 | t) ^ t;
			return ((t ^ t >>> 14) >>> 0) % n;
		};
		const servers = start({ heartbeat });
		const seats = servers.flatMap(server => Array.from({ length: 5 }, (_, i) => ({ server, id: 'user' + i, view: null })));
		const viewers = [], pending = [];
		const pick = roster => Object.fromEntries(Object.entries(roster).map(([id, data]) => [id, seen(data)]));
		for (let round = 0; round < 60; round++) {
			for (let i = 0; i < 8; i++) {
				const seat = seats[random(seats.length)], { server } = seat, op = random(4);
				if (op === 0) {
					const view = server.open('viewer');
					viewers.push({ server, view });
					pending.push(server.tracker.sync(view.ws, 'room', server.platform));
				} else if (op === 1 && seat.view) pending.push(server.update(seat.view, { step: round * 8 + i }));
				else if (seat.view) {
					pending.push(server.leave(seat.view));
					seat.view = null;
				} else {
					seat.view = server.open(seat.id, 'Name ' + random(3));
					pending.push(server.tracker.join(seat.view.ws, 'room', server.platform).catch(error => {
						if (error.code !== 'WS_CLOSED') throw error;
					}));
				}
				if (random(3) === 0) await delay(random(3));
			}
			await Promise.all(pending.splice(0));
			const watching = [...viewers.map(({ view }) => view), ...seats.filter(seat => seat.view).map(seat => seat.view)];
			await expect.poll(async () => {
				const stored = await members(servers[0]);
				return watching.filter(({ roster }) => !isDeepStrictEqual(pick(roster), pick(stored))).length;
			}, { timeout: 5000, interval: 10 }).toBe(0);
			for (const { server, view } of viewers.splice(8)) await server.leave(view);
		}
	});
});
