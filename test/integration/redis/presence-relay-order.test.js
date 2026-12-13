import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createHash } from 'node:crypto';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl } from '../helpers/capabilities.js';
import { createPresence } from '../../../src/redis/presence.js';
import { JOIN_SCRIPT, UPDATE_SCRIPT } from '../../../src/redis/presence/lua.js';
import { mockWs } from '../../helpers/mock-ws.js';
import { mockPlatform } from '../../helpers/mock-platform.js';

// Park one actual broker delivery at the selected receiver. Other workers and
// later frames continue over real connections while the earlier frame waits.
function parkFrame(client, matches) {
	const seen = Promise.withResolvers();
	let held = false;
	const duplicate = client.duplicate.bind(client);
	client.duplicate = (...args) => {
		const sub = duplicate(...args), listen = sub.on;
		sub.on = function(event, listener) {
			if (event !== 'message') return listen.call(this, event, listener);
			return listen.call(this, event, (channel, raw) => {
				if (!held && matches(JSON.parse(raw))) {
					held = true;
					seen.resolve(() => listener(channel, raw));
				} else listener(channel, raw);
			});
		};
		return sub;
	};
	return seen.promise;
}

describe.skipIf(!hashFieldTtl)('presence relay commit order across workers', () => {
	const clients = [], trackers = [];
	let admin;
	function connection() {
		const client = createBackendClient({ keyPrefix: 'inttest-presence-order:' });
		clients.push(client);
		return client;
	}
	function worker(client = connection()) {
		const tracker = createPresence(client, {
			key: 'id', binary: false, heartbeat: 50, transient: ['typing'], select: ud => ({ id: ud.id, name: ud.name })
		});
		trackers.push(tracker);
		return { tracker, platform: mockPlatform() };
	}
	function join({ tracker, platform }, id, name) {
		const ws = mockWs({ id, name });
		return tracker.join(ws, 'room', platform).then(() => ws);
	}
	const heartbeat = (worker) => worker.platform.published.findLast(frame => frame.event === 'heartbeat')?.data.alice;
	const row = async () => JSON.parse(await admin.redis.hget(admin.key('presence:topic:{room}'), 'alice'));
	beforeEach(async () => { admin = connection(); await resetBackendKeys(admin); });
	afterEach(async () => {
		for (const tracker of trackers.splice(0)) tracker.destroy();
		await resetBackendKeys(admin);
		await Promise.all(clients.splice(0).map(client => client.quit()));
	});

	it('keeps the newer committed identity after an earlier relay reaches its owner late', async () => {
		const reader = connection(), held = parkFrame(reader, frame => frame.payload?.data?.name === 'Recent');
		const a = worker(), b = worker(reader);
		await join(b, 'observer', 'Observer');
		await join(a, 'alice', 'Recent');
		const release = await held;
		await join(b, 'alice', 'Newest');
		await expect.poll(() => heartbeat(b)?.name).toBe('Newest');
		b.platform.reset();
		release();
		await expect.poll(() => b.platform.published.filter(frame => frame.event === 'heartbeat').length).toBeGreaterThan(1);
		expect((await row()).data.name).toBe('Newest');
		expect(heartbeat(b).name).toBe('Newest');
	});

	it('retains independent fields while discarding an older value for the same field', async () => {
		const reader = connection(), held = parkFrame(reader, frame => frame.payload?.durable?.color === 'red');
		const a = worker(), b = worker(), c = worker(reader);
		const first = await join(a, 'alice', 'Alice'), second = await join(b, 'alice', 'Alice');
		await join(c, 'alice', 'Alice');
		await a.tracker.update(first, 'room', { color: 'red', shape: 'circle' }, a.platform);
		const release = await held;
		await b.tracker.update(second, 'room', { color: 'blue' }, b.platform);
		await expect.poll(() => heartbeat(c)?.color).toBe('blue');
		release();
		const expected = { id: 'alice', name: 'Alice', color: 'blue', shape: 'circle' };
		await expect.poll(() => heartbeat(c)).toEqual(expected);
		expect((await row()).fields).toEqual({ color: 'blue', shape: 'circle' });
	});

	it('discards a prior incarnation field relay across a complete leave and rejoin', async () => {
		const reader = connection(), held = parkFrame(reader, frame => frame.payload?.durable?.color === 'red');
		const a = worker(), b = worker(reader);
		await join(b, 'observer', 'Observer');
		const first = await join(a, 'alice', 'Old');
		await a.tracker.update(first, 'room', { color: 'red', typing: true }, a.platform);
		const release = await held;
		await a.tracker.leave(first, a.platform);
		const next = await join(b, 'alice', 'New');
		b.platform.reset();
		release();
		await expect.poll(() => heartbeat(b)?.name).toBe('New');
		expect(heartbeat(b)).not.toHaveProperty('color');
		await b.tracker.update(next, 'room', { color: 'red' }, b.platform);
		expect((await row()).fields).toEqual({ color: 'red' });
	});

	it('retires a connected peer that misses the erasure announcement', async () => {
		const reader = connection(), missed = parkFrame(reader, frame => frame.event === 'leave' && frame.payload?.data === null);
		const owner = worker(reader), peer = worker();
		await join(peer, 'observer', 'Observer');
		await join(owner, 'alice', 'Alice');
		await join(owner, 'bob', 'Bob');
		await expect.poll(() => peer.platform.published.some(frame => frame.event === 'heartbeat' && frame.data.alice?.name === 'Alice')).toBe(true);
		expect(await peer.tracker.purgeUser(null, 'alice')).toBe(1);
		await missed;
		await expect.poll(() => owner.tracker.metrics().totalOnline).toBe(1);
		expect(owner.tracker._consistencyAuditor.runOnce()).toEqual([]);
		for (const { tracker, platform } of [owner, peer]) {
			tracker.flushDiffs();
			expect(platform.published.some(frame => frame.data.leaves?.alice === null)).toBe(true);
			platform.reset();
		}
		await expect.poll(() => peer.platform.published.filter(frame => frame.event === 'heartbeat' && frame.data.bob).length)
			.toBeGreaterThanOrEqual(3);
		for (const { platform } of [owner, peer]) expect(JSON.stringify(platform.published)).not.toContain('alice');
		expect(await peer.tracker.purgeUser(null, 'alice')).toBe(0);
	});

	it.each(['heartbeat', 'fields', 'join'])('drops delayed %s data after erasure but accepts a new join', async kind => {
		const reader = connection(), held = parkFrame(reader, frame => {
			if (kind === 'heartbeat') return frame.event === 'heartbeat' && frame.payload?.alice?.name === 'Old';
			if (kind === 'join') return frame.event === 'join' && frame.payload?.key === 'alice';
			return frame.payload?.durable?.color === 'red';
		});
		const a = worker(), b = worker(reader);
		await join(b, 'observer', 'Observer');
		const first = await join(a, 'alice', 'Old');
		await join(a, 'bob', 'Bob');
		await a.tracker.update(first, 'room', { color: 'red' }, a.platform);
		const release = await held;
		expect(await b.tracker.purgeUser(null, 'alice')).toBe(1);
		await expect.poll(() => b.platform.published.some(frame => frame.data.leaves?.alice === null)).toBe(true);
		await expect.poll(() => a.platform.published.some(frame => frame.data.leaves?.alice === null)).toBe(true);
		b.platform.reset();
		release();
		b.tracker.flushDiffs();
		await expect.poll(() => b.platform.published.some(frame => frame.event === 'heartbeat' && frame.data.bob)).toBe(true);
		expect(JSON.stringify(b.platform.published)).not.toContain('alice');
		await join(a, 'alice', 'New');
		await expect.poll(() => b.platform.published.some(frame => frame.data.joins?.alice?.name === 'New')).toBe(true);
		await expect.poll(() => b.platform.published.some(frame => frame.event === 'heartbeat' && frame.data.alice?.name === 'New')).toBe(true);
	});

	it('recovers observer-only public diffs through an authorized snapshot without presenting an absent user', async () => {
		const reader = connection(), held = parkFrame(reader, frame => frame.payload?.durable?.color === 'red');
		const observer = worker(reader), owner = worker();
		const outbound = vi.spyOn(reader.redis, 'publish');
		const viewer = mockWs({ id: 'viewer' });
		const sync = async () => {
			await observer.tracker.sync(viewer, 'room', observer.platform);
			return observer.platform.sent.findLast(frame => frame.event === 'state').data;
		};
		expect(await sync()).toEqual({});
		const ws = await join(owner, 'alice', 'Alice');
		await expect.poll(() => observer.platform.published.some(frame => frame.data.joins?.alice)).toBe(true);
		await owner.tracker.update(ws, 'room', { color: 'red', typing: true }, owner.platform);
		const release = await held;
		await owner.tracker.update(ws, 'room', { color: 'blue' }, owner.platform);
		await expect.poll(() => observer.platform.published.some(frame => frame.data.updates?.alice?.color === 'blue')).toBe(true);
		release();
		await Promise.resolve();
		const current = { id: 'alice', name: 'Alice', color: 'blue' };
		expect(await sync()).toEqual({ alice: current });
		// The observer forwards the owner's live heartbeat without taking over its lease.
		await expect.poll(() => heartbeat(observer)).toEqual(current);
		expect(observer.tracker.metrics().totalOnline).toBe(0);
		await owner.tracker.leave(ws, owner.platform);
		const frames = observer.platform.published;
		await expect.poll(() => frames.some(frame => frame.data.leaves?.alice)).toBe(true);
		const left = frames.findIndex(frame => frame.data.leaves?.alice);
		expect(await sync()).toEqual({});
		// Observe real owner ticks after the leave, on a room the viewer never joined.
		await owner.tracker.join(mockWs({ id: 'control' }), 'other', owner.platform);
		await expect.poll(() => owner.platform.published.filter(frame =>
			frame.event === 'heartbeat' && frame.topic === '__presence:other' && frame.data.control).length).toBeGreaterThanOrEqual(3);
		expect(frames.slice(left + 1).filter(frame => frame.event === 'heartbeat')).toHaveLength(0);
		expect(outbound.mock.calls.filter(([, wire]) => JSON.parse(wire).event === 'heartbeat')).toHaveLength(0);
		expect(await observer.tracker.list('room')).toEqual([]);
	});

	it('fences a durable Redis write that executes after its membership ended', async () => {
		const client = connection(), a = worker(client), b = worker();
		const first = await join(a, 'alice', 'Old');
		const send = client.redis.sendCommand, blocked = Promise.withResolvers(), proceed = Promise.withResolvers();
		const sha = createHash('sha1').update(UPDATE_SCRIPT).digest('hex');
		client.redis.sendCommand = function(cmd, ...args) {
			if ([UPDATE_SCRIPT, sha].includes(String(cmd.args[0]))) {
				blocked.resolve();
				return proceed.promise.then(() => send.call(this, cmd, ...args));
			}
			return send.call(this, cmd, ...args);
		};
		const pending = a.tracker.update(first, 'room', { color: 'red' }, a.platform);
		try {
			await blocked.promise;
			await a.tracker.leave(first, a.platform);
			await join(b, 'alice', 'New');
			proceed.resolve();
			await pending;
			expect((await row()).fields).toBeUndefined();
			await expect.poll(() => heartbeat(b)).toEqual({ id: 'alice', name: 'New' });
		} finally { proceed.resolve(); client.redis.sendCommand = send; await pending; }
	});

	it('preserves field revisions across a legacy identity join and accepts unversioned envelopes', async () => {
		const a = worker();
		const ws = await join(a, 'alice', 'Alice');
		const b = worker();
		await join(b, 'alice', 'Alice');
		await a.tracker.update(ws, 'room', { color: 'blue' }, a.platform);
		await expect.poll(() => heartbeat(b)?.color).toBe('blue');
		const topic = admin.key('presence:topic:{room}');
		const user = admin.key('presence:user:{room}:alice');
		const pending = admin.key('presence:pending:{room}');
		const metadata = async () => JSON.parse(await admin.redis.hget(pending, 'alice'));
		const before = await metadata();
		const data = { id: 'alice', name: 'Legacy' }, ts = (await row()).ts + 1;
		// Pre-fence workers write the roster immediately with the two-key ABI.
		const [, , wrote] = await admin.redis.eval(JOIN_SCRIPT, 2, user, topic, 'legacy', 'alice', JSON.stringify({ data, ts }), ts, 60000);
		expect(wrote).toBe(1);
		expect((await row()).data).toEqual(data);
		expect((await metadata()).revision).toBe(before.revision);
		await a.tracker.update(ws, 'room', { color: 'red' }, a.platform);
		expect((await row()).fields).toEqual({ color: 'red' });
		await expect.poll(() => heartbeat(b)?.color).toBe('red');
		expect((await metadata()).revision).toBeGreaterThan(before.revision);
		// A later modern identity join must keep still-active writers in this
		// incarnation, even though the legacy join changed the public identity.
		await join(worker(), 'alice', 'After legacy');
		expect((await metadata()).epoch).toBe(before.epoch);
		await a.tracker.update(ws, 'room', { color: 'purple' }, a.platform);
		await expect.poll(() => heartbeat(b)?.color).toBe('purple');
		expect((await row()).fields).toEqual({ color: 'purple' });
		await admin.redis.publish(admin.key('presence:events:room'), JSON.stringify({
			instanceId: 'legacy', topic: 'room', event: 'fields', payload: { key: 'alice', durable: { color: 'green' }, transient: {} }
		}));
		await expect.poll(() => heartbeat(a)?.color).toBe('green');
	});
});
