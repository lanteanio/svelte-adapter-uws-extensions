import { once } from 'node:events';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';
import { afterEach, beforeEach, describe, expect, it, onTestFinished, vi } from 'vitest';
import { UPDATE_SCRIPT } from '../../../src/redis/presence/lua.js';
import { evalCachedName } from '../../../src/shared/eval-cached.js';
import { createPresence } from '../../../src/redis/presence.js';
import { createBackendClient, resetBackendKeys, setBackendConfig } from '../helpers/backend.js';
import { hashFieldTtl, nativeTestServer } from '../helpers/capabilities.js';
import { subscriberGap } from '../helpers/subscriber-gap.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { parkFrame } from '../../helpers/park-frame.js';
import { mockWs } from '../../helpers/mock-ws.js';

const keyPrefix = 'inttest-presence-recovery:';
const roomKey = keyPrefix + 'presence:topic:{room}';
const clients = [], trackers = [];
let admin;
function connection(options) {
	const client = createBackendClient({ keyPrefix, options });
	clients.push(client);
	return client;
}

function worker(options = {}, client = connection()) {
	const gap = subscriberGap(client);
	const platform = mockPlatform();
	const tracker = createPresence(client, {
		heartbeat: 60000, topicThrottle: 60000, transient: ['typing'],
		select: ({ id, name }) => ({ id, name }), ...options
	});
	trackers.push(tracker);
	return {
		...gap, tracker, platform, redis: client.redis,
		async join(id, topic = 'room', name = id) {
			const ws = mockWs({ id, name });
			await tracker.join(ws, topic, platform);
			return ws;
		},
		watch: (topic = 'room') => tracker.sync(mockWs({}), topic, platform),
		leave: ws => tracker.leave(ws, platform),
		update: (ws, fields) => tracker.update(ws, 'room', fields, platform),
		frames: (event, topic = 'room') => platform.published.filter(f => f.event === event && f.topic === '__presence:' + topic)
	};
}

// Redis has already read the hash. Only delivery to the tracker waits.
function holdRoster({ redis }, count = 1, target = roomKey) {
	const read = redis.hgetall.bind(redis);
	const gates = Array.from({ length: count }, () => ({
		captured: Promise.withResolvers(), resume: Promise.withResolvers()
	}));
	let reads = 0;
	redis.hgetall = async key => {
		const gate = key === target && gates[reads++];
		const result = await read(key);
		if (gate) {
			gate.captured.resolve();
			await gate.resume.promise;
		}
		return result;
	};
	return {
		wait: (i = 0) => gates[i].captured.promise,
		release: (i = 0) => gates[i].resume.resolve(),
		reads: () => reads
	};
}

describe.skipIf(!hashFieldTtl)('presence subscriber recovery', () => {
	beforeEach(async () => { admin = connection(); await resetBackendKeys(admin); });
	afterEach(async () => {
		for (const tracker of trackers.splice(0)) tracker.destroy();
		await resetBackendKeys(admin);
		await resetBackendKeys(admin, 'driver:' + keyPrefix + '*');
		await Promise.all(clients.splice(0).map(client => client.quit()));
	});

	it.each(['once the connection for commands is back', 'after the next heartbeat'])('reads the roster again %s when the first read failed', async when => {
		const beats = when === 'after the next heartbeat';
		const viewer = worker(beats ? { heartbeat: 150 } : {}), peer = worker();
		const old = await peer.join('old');
		await peer.join('keep');
		await viewer.watch();
		const { redis } = viewer, read = redis.hgetall;
		let reads = 0;
		redis.hgetall = async function (...args) {
			if (args[0] !== roomKey) return read.apply(this, args);
			// The second read that a heartbeat asks for fails as well.
			if (++reads > (beats ? 2 : 1)) return read.apply(this, args);
			if (!beats) {
				redis.disconnect(true);
				await expect.poll(() => redis.status, { interval: 1 }).not.toBe('ready');
			}
			throw new Error('redis: connection closed');
		};
		await viewer.reconnect(() => peer.leave(old));
		await expect.poll(() => viewer.frames('state'), { timeout: 5000 }).toHaveLength(1);
		expect(viewer.frames('state')[0].data).toEqual({ keep: { id: 'keep', name: 'keep' } });
		await new Promise(resolve => setTimeout(resolve, 400));
		expect(reads).toBe(beats ? 3 : 2);
	});

	it.runIf(nativeTestServer)('delivers the recovered state and only the pending live change to a WebSocket', async () => {
		const viewer = worker({ binary: false }), peer = worker();
		const server = await createTestServer({
			handler: {
				upgrade: () => ({ id: 'local', name: 'Local' }),
				subscribe: (ws, topic, ctx) => viewer.tracker.hooks.subscribe(ws, topic, ctx),
				close: viewer.tracker.hooks.close
			}
		});
		const ws = server.track(new WebSocket(server.wsUrl));
		const frames = [];
		const receive = f => {
			if (f.type === 'batch') f.events.forEach(receive);
			else if (f.topic === '__presence:room') frames.push(f);
		};
		ws.on('message', (raw, binary) => { if (!binary) receive(JSON.parse(raw.toString())); });
		try {
			await once(ws, 'open');
			ws.send(JSON.stringify({ type: 'subscribe', topic: 'room', ref: 'join' }));
			await expect.poll(() => frames[0]?.event).toBe('state');
			const sent = viewer.message(f => f.payload?.key === 'old');
			const old = await peer.join('old');
			await sent;
			const read = holdRoster(viewer);
			await viewer.reconnect(() => peer.leave(old));
			await read.wait();
			const fresh = await peer.join('fresh');
			const delivered = viewer.message(f => f.payload?.durable?.color === 'red');
			await peer.update(fresh, { color: 'red', typing: true });
			await delivered;
			read.release();
			await expect.poll(() => frames[1]?.event).toBe('state');
			viewer.tracker.flushDiffs();
			await expect.poll(() => frames[2]?.event).toBe('diff');
			expect(frames[1].data).toEqual({
				local: { id: 'local', name: 'Local' },
				fresh: { id: 'fresh', name: 'fresh', color: 'red' }
			});
			expect(frames[2].data).toEqual({ joins: {}, leaves: {}, updates: { fresh: { typing: true } } });
		} finally {
			ws.terminate();
			await server.close();
		}
	});

	it('preserves local and remote changes across a slow state read', async () => {
		const viewer = worker(), peer = worker();
		const local = await viewer.join('local'), out = await viewer.join('out');
		const gone = await peer.join('gone'), keep = await peer.join('keep');
		await peer.join('erased');
		await peer.join('back', 'room', 'Old');
		const read = holdRoster(viewer);
		await viewer.reconnect();
		await read.wait();
		await viewer.leave(out);
		await viewer.update(local, { color: 'green', typing: true });
		await viewer.join('here');
		await peer.leave(gone);
		expect(await peer.tracker.purgeUser(null, 'erased')).toBe(1);
		expect(await peer.tracker.purgeUser(null, 'back')).toBe(1);
		await peer.join('back', 'room', 'New');
		const fresh = await peer.join('fresh');
		await peer.update(fresh, { color: 'red', typing: true });
		const delivered = viewer.message(f => f.payload?.durable?.value === 19);
		for (let i = 0; i < 20; i++) await peer.update(keep, { value: i, typing: true });
		await delivered;
		viewer.tracker.flushDiffs();
		expect(viewer.frames('diff').at(-1).data.leaves).toHaveProperty('gone');
		read.release();
		await expect.poll(() => viewer.frames('state').length).toBe(1);
		const [state] = viewer.frames('state');
		expect(state.options).toEqual({ relay: false, compress: true, seq: false });
		expect(state.data).toEqual({
			local: { id: 'local', name: 'local', color: 'green' },
			here: { id: 'here', name: 'here' },
			back: { id: 'back', name: 'New' },
			fresh: { id: 'fresh', name: 'fresh', color: 'red' },
			keep: { id: 'keep', name: 'keep', value: 19 }
		});
		expect(read.reads()).toBe(2); // recovery and the local join
	});

	it('replaces pre-gap throttled diffs only for the restored topic and keeps live transient fields', async () => {
		const viewer = worker({ clientUpdateFields: ['color', 'typing'] }), peer = worker();
		await viewer.watch();
		const gone = await peer.join('gone'), back = await peer.join('back');
		await peer.leave(back);
		const arrived = viewer.message(f => f.payload?.key === 'keep');
		const keep = await peer.join('keep');
		await arrived;
		const read = holdRoster(viewer);
		await viewer.reconnect(async () => {
			await peer.leave(gone);
			await peer.join('back', 'room', 'New');
			await peer.update(keep, { color: 'blue', hidden: 'ignored' });
		});
		await read.wait();
		await viewer.join('here', 'other');
		const delivered = viewer.message(f => f.payload?.transient?.typing === true);
		await peer.update(keep, { typing: true });
		await delivered;
		read.release();
		await expect.poll(() => viewer.frames('state').length).toBe(1);
		expect(viewer.frames('state')[0].data).toEqual({
			back: { id: 'back', name: 'New' },
			keep: { id: 'keep', name: 'keep', color: 'blue' }
		});
		viewer.tracker.flushDiffs();
		expect(viewer.frames('diff', 'other')[0].data.joins.here.id).toBe('here');
		expect(viewer.frames('diff').map(f => f.data)).toEqual([
			{ joins: {}, leaves: {}, updates: { keep: { typing: true } } }
		]);
		expect(read.reads()).toBe(1);
	});

	it.each([true, false])('discards the first read across a second outage (still disconnected: %s)', async offline => {
		const viewer = worker(), peer = worker();
		await viewer.watch();
		const gone = await peer.join('gone');
		const read = holdRoster(viewer);
		await viewer.reconnect();
		await read.wait();
		await viewer.reconnect(async () => {
			await peer.leave(gone);
			if (offline) {
				read.release();
				await viewer.redis.ping();
			}
		});
		if (!offline) read.release();
		await expect.poll(() => viewer.frames('state').at(-1)?.data).toEqual({});
		expect(viewer.frames('state').map(f => f.data)).toEqual([{}]);
		expect(read.reads()).toBe(2);
	});

	it('keeps fields learned during the gap when another tab updates during the read', async () => {
		const viewer = worker(), peer = worker();
		const local = await viewer.join('both'), remote = await peer.join('both');
		const read = holdRoster(viewer);
		await viewer.reconnect(() => peer.update(remote, { shape: 'circle' }));
		await read.wait();
		await viewer.update(local, { color: 'blue', typing: true });
		read.release();
		await expect.poll(() => viewer.frames('state').length).toBe(1);
		expect(viewer.frames('state')[0].data.both).toEqual({ id: 'both', name: 'both', shape: 'circle', color: 'blue' });
	});

	it('does not reinsert a missed erasure from a stale local field update', async () => {
		const viewer = worker(), peer = worker();
		const gone = await viewer.join('gone');
		await viewer.watch();
		const read = holdRoster(viewer);
		await viewer.reconnect(async () => {
			expect(await peer.tracker.purgeUser(null, 'gone')).toBe(1);
		});
		await read.wait();
		await viewer.update(gone, { typing: true });
		read.release();
		await expect.poll(() => viewer.frames('state').length).toBe(1);
		expect(viewer.frames('state')[0].data).toEqual({});
		viewer.tracker.flushDiffs();
		expect(viewer.frames('diff')).toHaveLength(0);
	});

	async function expectRecovered(viewer, read, roster) {
		read.release();
		await expect.poll(() => viewer.frames('state').length).toBe(1);
		await viewer.watch();
		expect(viewer.platform.sent.at(-1).data).toEqual(roster);
		expect(viewer.frames('state')[0].data).toEqual(roster);
		viewer.tracker.flushDiffs();
		expect(viewer.platform.published.at(-1).event).toBe('state');
	}

	it('checks a delayed join against the roster after missing its erasure', async () => {
		const client = connection(), peer = worker();
		const parked = parkFrame(client, frame => frame.event === 'join');
		const viewer = worker({}, client);
		await viewer.watch();
		await peer.join('gone');
		const deliver = await parked;
		const read = holdRoster(viewer);
		await viewer.reconnect(async () => {
			expect(await peer.tracker.purgeUser(null, 'gone')).toBe(1);
		});
		await read.wait();
		deliver();
		await expectRecovered(viewer, read, {});
	});

	it('checks a delayed departure against the replacement that joined during the gap', async () => {
		const client = connection(), peer = worker();
		const parked = parkFrame(client, frame => frame.event === 'leave');
		const viewer = worker({}, client);
		const member = await peer.join('member');
		await viewer.watch();
		await peer.leave(member);
		const deliver = await parked;
		const read = holdRoster(viewer);
		await viewer.reconnect(() => peer.join('member', 'room', 'Fresh'));
		await read.wait();
		deliver();
		await expectRecovered(viewer, read, { member: { id: 'member', name: 'Fresh' } });
	});

	it('preserves the newer durable value when an older peer update arrives during recovery', async () => {
		const client = connection(), peer = worker();
		const parked = parkFrame(client, frame => frame.payload?.durable?.color === 'red');
		const viewer = worker({}, client);
		const member = await peer.join('member');
		await viewer.watch();
		await peer.update(member, { color: 'red' });
		const deliver = await parked;
		const read = holdRoster(viewer);
		await viewer.reconnect(() => peer.update(member, { color: 'blue' }));
		await read.wait();
		deliver();
		await expectRecovered(viewer, read, { member: { id: 'member', name: 'member', color: 'blue' } });
	});

	it.each(['update', 'heartbeat'])('keeps the replacement when a stale local %s discovers the erasure', async cause => {
		// The heartbeat runs only when the test asks for it, however long the outage takes.
		vi.useFakeTimers({ toFake: ['setInterval', 'clearInterval'] });
		onTestFinished(() => { vi.useRealTimers(); });
		const viewer = worker({ heartbeat: 500 }), peer = worker();
		const tab = await viewer.join('member');
		await viewer.watch();
		const read = holdRoster(viewer);
		await viewer.reconnect(async () => {
			expect(await peer.tracker.purgeUser(null, 'member')).toBe(1);
			const fresh = await peer.join('member', 'room', 'Fresh');
			await peer.update(fresh, { color: 'blue' });
		});
		await read.wait();
		expect(tab.isSubscribed('__presence:room')).toBe(true);
		if (cause === 'update') await viewer.update(tab, { color: 'red', typing: true });
		if (cause === 'heartbeat') {
			vi.advanceTimersByTime(500);
			await expect.poll(() => tab.isSubscribed('__presence:room')).toBe(false);
		}
		await expectRecovered(viewer, read, { member: { id: 'member', name: 'Fresh', color: 'blue' } });
		expect(tab.isSubscribed('__presence:room')).toBe(false);
	});

	it('filters fields on a peer identity change exactly as sync does', async () => {
		const viewer = worker({ clientUpdateFields: ['color'] }), peer = worker();
		const member = await peer.join('member');
		await peer.update(member, { color: 'blue', extra: 'private' });
		await viewer.watch();
		const read = holdRoster(viewer);
		await viewer.reconnect();
		await read.wait();
		const delivered = viewer.message(f => f.event === 'updated' && f.payload.data.name === 'Fresh');
		await peer.join('member', 'room', 'Fresh');
		await delivered;
		await expectRecovered(viewer, read, { member: { id: 'member', name: 'Fresh', color: 'blue' } });
	});

	it('checks a departure that overtakes a changed member read', async () => {
		const viewer = worker(), peer = worker();
		const gone = await peer.join('gone');
		await peer.join('steady');
		await viewer.watch();
		const read = holdRoster(viewer);
		const resume = Promise.withResolvers();
		const hmget = viewer.redis.hmget.bind(viewer.redis);
		const checks = [];
		viewer.redis.hmget = async (...args) => {
			const rows = await hmget(...args);
			checks.push(args);
			await resume.promise;
			return rows;
		};
		await viewer.reconnect();
		await read.wait();
		const updated = viewer.message(f => f.payload?.durable?.color === 'red');
		await peer.update(gone, { color: 'red' });
		await updated;
		read.release();
		try {
			await expect.poll(() => checks.length).toBe(1);
			const left = viewer.message(f => f.event === 'leave');
			await peer.leave(gone);
			await left;
		} finally { resume.resolve(); }
		await expect.poll(() => viewer.frames('state').length).toBe(1);
		expect(viewer.frames('state')[0].data).toEqual({ steady: { id: 'steady', name: 'steady' } });
		expect(checks).toEqual([[roomKey, 'gone'], [roomKey, 'gone']]);
	});

	it('bounds repeated changes during member checks and leaves pending diffs intact', async () => {
		const viewer = worker();
		const member = await viewer.join('member');
		viewer.tracker.flushDiffs();
		const read = holdRoster(viewer, 2);
		const hmget = viewer.redis.hmget.bind(viewer.redis);
		let checks = 0;
		viewer.redis.hmget = async (...args) => {
			const rows = await hmget(...args);
			if (checks < 6) await viewer.update(member, { n: checks + 1 });
			checks++;
			return rows;
		};
		await viewer.reconnect();
		for (let pass = 0; pass < 2; pass++) {
			await expect.poll(read.reads).toBe(pass + 1);
			await read.wait(pass);
			await viewer.update(member, { n: -1 });
			read.release(pass);
		}
		await expect.poll(() => checks).toBe(6);
		await viewer.redis.ping();
		expect(read.reads()).toBe(2);
		expect(viewer.frames('state')).toHaveLength(0);
		viewer.tracker.flushDiffs();
		expect(viewer.frames('diff').at(-1).data.updates.member).toEqual({ n: 6 });
	});

	it('keeps a late local write reply from undoing a newer committed field', async () => {
		const viewer = worker(), peer = worker();
		const local = await viewer.join('member'), remote = await peer.join('member');
		const read = holdRoster(viewer);
		await viewer.reconnect();
		await read.wait();
		const name = evalCachedName(viewer.redis, UPDATE_SCRIPT);
		const write = viewer.redis[name].bind(viewer.redis);
		const committed = Promise.withResolvers(), resume = Promise.withResolvers();
		viewer.redis[name] = async (...args) => {
			const reply = await write(...args);
			committed.resolve();
			await resume.promise;
			return reply;
		};
		const first = viewer.update(local, { color: 'red' });
		try {
			await committed.promise;
			const delivered = viewer.message(f => f.payload?.durable?.color === 'blue');
			await peer.update(remote, { color: 'blue' });
			await delivered;
			read.release();
			await expect.poll(() => viewer.frames('state').length).toBe(1);
		} finally { resume.resolve(); }
		await first;
		expect(viewer.frames('state')[0].data.member.color).toBe('blue');
		viewer.tracker.flushDiffs();
		expect(viewer.frames('diff')).toHaveLength(0);
	});

	it('keeps a local durable diff when its recovery write fails', async () => {
		const viewer = worker();
		const local = await viewer.join('member');
		viewer.tracker.flushDiffs();
		const priorDiffs = viewer.frames('diff').length;
		const read = holdRoster(viewer);
		await viewer.reconnect();
		await read.wait();
		const name = evalCachedName(viewer.redis, UPDATE_SCRIPT);
		viewer.redis[name] = async () => { throw new Error('write unavailable'); };
		await viewer.update(local, { color: 'red' });
		const stored = await viewer.redis.hget(roomKey, 'member');
		expect(JSON.parse(stored).fields?.color).toBeUndefined();
		read.release();
		await expect.poll(() => viewer.frames('state').length).toBe(1);
		expect(viewer.frames('state')[0].data).toEqual({ member: { id: 'member', name: 'member' } });
		viewer.tracker.flushDiffs();
		expect(viewer.frames('diff').slice(priorDiffs).map(frame => frame.data)).toEqual([
			{ joins: {}, leaves: {}, updates: { member: { color: 'red' } } }
		]);
	});

	it('does not replay a failed value superseded by a committed update', async () => {
		const viewer = worker();
		const local = await viewer.join('member');
		viewer.tracker.flushDiffs();
		const priorDiffs = viewer.frames('diff').length;
		const read = holdRoster(viewer);
		await viewer.reconnect();
		await read.wait();
		const name = evalCachedName(viewer.redis, UPDATE_SCRIPT);
		const write = viewer.redis[name].bind(viewer.redis);
		let calls = 0;
		viewer.redis[name] = async (...args) => {
			if (calls++ === 0) throw new Error('write unavailable');
			return write(...args);
		};
		await viewer.update(local, { color: 'red' });
		await viewer.update(local, { color: 'blue' });
		read.release();
		await expect.poll(() => viewer.frames('state').length).toBe(1);
		expect(viewer.frames('state')[0].data.member.color).toBe('blue');
		viewer.tracker.flushDiffs();
		expect(viewer.frames('diff').slice(priorDiffs)).toEqual([]);
	});

	it('honors both key prefixes, rechecks recreated keys and supersedes a slow read on deletion', async () => {
		const prefix = 'driver:';
		const topic = 'part{a}b';
		const key = keyPrefix + 'presence:topic:{' + topic + '}';
		await setBackendConfig(admin, 'notify-keyspace-events', 'Eg');
		const viewer = worker({ keyspaceNotifications: true }, connection({ keyPrefix: prefix }));
		const { redis } = viewer;
		await viewer.watch(topic);
		const member = await viewer.join('here', topic);
		expect(member.isSubscribed('__presence:' + topic)).toBe(true);
		const row = await admin.redis.hget(prefix + key, 'here');
		expect(JSON.parse(row).data.id).toBe('here');
		const checks = [];
		const exists = redis.exists.bind(redis);
		redis.exists = async k => {
			const n = await exists(k);
			checks.push([k, n]);
			return n;
		};
		await admin.redis.multi().del(prefix + key).hset(prefix + key, 'here', row).exec();
		await expect.poll(() => checks).toEqual([[key, 1]]);
		expect(viewer.frames('state', topic)).toHaveLength(0);

		const read = holdRoster(viewer, 1, key);
		await viewer.reconnect();
		await read.wait();
		await admin.redis.del(prefix + key);
		await expect.poll(() => viewer.frames('state', topic).length).toBe(1);
		expect(checks).toEqual([[key, 1], [key, 0]]);
		read.release();
		await redis.ping();
		viewer.tracker.flushDiffs();
		expect(viewer.frames('state', topic).map(f => f.data)).toEqual([{}]);
		expect(viewer.frames('diff', topic)).toHaveLength(0);
	});

	it('shows an empty room when the first check of its deletion fails', async () => {
		await setBackendConfig(admin, 'notify-keyspace-events', 'Eg');
		const viewer = worker({ keyspaceNotifications: true, heartbeat: 40 }), peer = worker();
		await viewer.watch();
		await peer.join('gone');
		await expect.poll(() => { viewer.tracker.flushDiffs(); return viewer.frames('diff').at(-1)?.data.joins.gone?.id; }).toBe('gone');
		const { redis } = viewer, { exists } = redis;
		let checks = 0;
		redis.exists = async function (...args) {
			if (args[0] === roomKey && ++checks === 1) throw new Error('redis: connection closed');
			return exists.apply(this, args);
		};
		await admin.redis.del(roomKey);
		await expect.poll(() => viewer.frames('state').map(f => f.data), { timeout: 5000 }).toEqual([{}]);
		expect(checks).toBe(1);
	});

	it('keeps a fresh join when the confirmation of an empty key arrives late', async () => {
		await setBackendConfig(admin, 'notify-keyspace-events', 'Eg');
		const viewer = worker({ keyspaceNotifications: true }), peer = worker();
		await viewer.watch();
		const gone = await peer.join('gone');
		const checked = Promise.withResolvers(), resume = Promise.withResolvers();
		const exists = viewer.redis.exists.bind(viewer.redis);
		viewer.redis.exists = async key => {
			const n = await exists(key);
			if (key === roomKey) {
				checked.resolve(n);
				await resume.promise;
			}
			return n;
		};
		await peer.leave(gone);
		expect(await checked.promise).toBe(0);
		const delivered = viewer.message(f => f.payload?.key === 'fresh');
		await peer.join('fresh');
		await delivered;
		viewer.tracker.flushDiffs();
		resume.resolve();
		await viewer.redis.ping();
		expect(viewer.frames('diff').at(-1).data.joins.fresh.id).toBe('fresh');
		expect(viewer.frames('state')).toHaveLength(0);
	});

	it('bounds restore reads, skips held rooms and leaves other observers independent of a stalled room', async () => {
		const viewer = worker({ grace: 60000 });
		const dropped = await viewer.join('held', 'idle');
		await viewer.tracker.hooks.close(dropped, { code: 1006, platform: viewer.platform });
		const rooms = Array.from({ length: 16 }, (_, i) => 'room' + i);
		for (const topic of rooms) await viewer.watch(topic);
		const read = viewer.redis.hgetall.bind(viewer.redis);
		const gate = Promise.withResolvers(), busy = Promise.withResolvers();
		const keys = [];
		viewer.redis.hgetall = async key => {
			const result = await read(key);
			keys.push(key);
			await gate.promise;
			if (key.endsWith('{room0}')) await busy.promise;
			return result;
		};
		await viewer.reconnect();
		await expect.poll(() => keys.length).toBe(8);
		gate.resolve();
		await expect.poll(() => viewer.platform.published.filter(f => f.event === 'state').length).toBe(15);
		expect(viewer.frames('state', 'room0')).toHaveLength(0);
		expect(keys.sort()).toEqual(rooms.map(topic => keyPrefix + 'presence:topic:{' + topic + '}').sort());
		busy.resolve();
		await expect.poll(() => viewer.frames('state', 'room0').length).toBe(1);
	});

	it('shares a fresh read between observers without borrowing the stalled recovery reply', async () => {
		const viewer = worker(), peer = worker();
		await viewer.watch();
		const gone = await peer.join('gone');
		const read = holdRoster(viewer, 2);
		await viewer.reconnect();
		await read.wait();
		const departed = viewer.message(f => f.event === 'leave' && f.payload.key === 'gone');
		await peer.leave(gone);
		await departed;
		const observers = Promise.all([viewer.watch(), viewer.watch()]);
		await read.wait(1);
		read.release(1);
		await observers;
		expect(read.reads()).toBe(2);
		expect(viewer.platform.sent.slice(-2).map(f => f.data)).toEqual([{}, {}]);
		read.release();
		await expect.poll(() => viewer.frames('state').map(f => f.data)).toEqual([{}]);
	});

	it('does not replay a transient field that was already flushed during recovery', async () => {
		const viewer = worker();
		const local = await viewer.join('local');
		viewer.tracker.flushDiffs();
		const read = holdRoster(viewer);
		await viewer.reconnect();
		await read.wait();
		await viewer.update(local, { typing: true });
		viewer.tracker.flushDiffs();
		expect(viewer.frames('diff').at(-1).data.updates.local.typing).toBe(true);
		await viewer.update(local, { color: 'blue' });
		read.release();
		await expect.poll(() => viewer.frames('state').length).toBe(1);
		expect(viewer.frames('state')[0].data.local).toEqual({ id: 'local', name: 'local', color: 'blue' });
		viewer.tracker.flushDiffs();
		expect(viewer.platform.published.at(-1).event).toBe('state');
	});

	it.each(['members', 'fields', 'retry', 'late transient'])('bounds churn and retries only once (%s)', async kind => {
		const viewer = worker(), peer = worker();
		await viewer.watch();
		const gone = await peer.join('gone');
		const local = await viewer.join('local');
		const read = holdRoster(viewer, 2);
		await viewer.reconnect();
		for (let pass = 0; pass < 2; pass++) {
			await read.wait(pass);
			if (!pass) {
				await peer.leave(gone);
				if (kind !== 'late transient') await viewer.update(local, { typing: true });
			} else if (kind === 'retry' || kind === 'late transient') {
				await viewer.update(local, { color: 'green' });
				read.release(pass);
				await expect.poll(() => viewer.frames('state').length).toBe(1);
				expect(viewer.frames('state')[0].data).toEqual({ local: { id: 'local', name: 'local', color: 'green' } });
				viewer.tracker.flushDiffs();
				expect(viewer.frames('diff').map(f => f.data)).toEqual([
					{ joins: {}, leaves: {}, updates: { local: { typing: true } } }
				]);
				expect(read.reads()).toBe(2);
				return;
			}
			const pipe = peer.redis.pipeline();
			const last = viewer.message(f => f.payload?.key === 'end' + pass);
			for (let i = 0; i < 4100; i++) {
				const change = kind === 'members'
					? { event: 'leave', payload: { key: 'gone' + pass + '-' + i, data: {} } }
					: { event: 'fields', payload: { key: 'one', durable: { ['v' + i]: i }, transient: {} } };
				pipe.publish(keyPrefix + 'presence:events:room', JSON.stringify({ instanceId: 'publisher', topic: 'room', ...change }));
			}
			pipe.publish(keyPrefix + 'presence:events:room', JSON.stringify({
				instanceId: 'publisher', topic: 'room', event: 'leave', payload: { key: 'end' + pass, data: {} }
			}));
			const replies = await pipe.exec();
			expect(replies.every(([err]) => !err)).toBe(true);
			await last;
			if (kind === 'late transient') await viewer.update(local, { typing: true });
			read.release(pass);
			// On the connection of the room's own node, behind any recheck of its rows.
			await new Promise(resolve => setImmediate(resolve));
			await viewer.redis.hlen(roomKey);
			expect(viewer.frames('state')).toHaveLength(0);
			expect(read.reads()).toBe(2);
		}
		await viewer.reconnect();
		await expect.poll(() => viewer.frames('state').map(f => f.data)).toEqual([{ local: { id: 'local', name: 'local' } }]);
		expect(read.reads()).toBe(3);
	});

	it.each(['throw', 'refuse'])('keeps diffs through read and send failures (%s) and still restores another topic', async mode => {
		const viewer = worker({ binary: false });
		await viewer.join('local');
		await viewer.watch('other');
		await viewer.redis.set(roomKey, 'wrong type');
		await viewer.reconnect();
		await expect.poll(() => viewer.frames('state', 'other').length).toBe(1);
		expect(viewer.frames('state')).toHaveLength(0);
		viewer.tracker.flushDiffs();
		expect(viewer.frames('diff')[0].data.joins.local.id).toBe('local');
		await viewer.redis.del(roomKey);
		await viewer.join('another');
		const publish = viewer.platform.publish;
		let failed = false;
		viewer.platform.publish = (topic, event, ...args) => {
			if (topic === '__presence:room' && event === 'state') {
				failed = true;
				if (mode === 'refuse') return false;
				throw new Error('unavailable');
			}
			return publish(topic, event, ...args);
		};
		await viewer.reconnect();
		await expect.poll(() => failed).toBe(true);
		await expect.poll(() => viewer.frames('state', 'other').length).toBe(2);
		viewer.tracker.flushDiffs();
		expect(viewer.frames('diff').at(-1).data.joins.another.id).toBe('another');
	});
});
