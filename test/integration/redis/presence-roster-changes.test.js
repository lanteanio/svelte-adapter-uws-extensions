import { randomUUID } from 'node:crypto';
import { afterEach, describe, expect, it } from 'vitest';
import { FINALIZE_JOIN_SCRIPT } from '../../../src/redis/presence/lua.js';
import { evalCachedName } from '../../../src/shared/eval-cached.js';
import { createPresence } from '../../../src/redis/presence.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl } from '../helpers/capabilities.js';
import { subscriberGap } from '../helpers/subscriber-gap.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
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
	function start(options = {}) {
		const keyPrefix = 'roster-changes:' + randomUUID() + ':';
		return [0, 1].map(() => {
			const client = createBackendClient({ keyPrefix });
			const gap = subscriberGap(client);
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
				client, gap, tracker, platform, open,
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
});
