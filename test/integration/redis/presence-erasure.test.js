import { once } from 'node:events';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { createBackendClient, loseBackendKeys, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl } from '../helpers/capabilities.js';
import { createPresence } from '../../../src/redis/presence.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../../src/shared/runtime.js';
import { scanKeys } from '../../../src/shared/redis-scan.js';
import { mockWs } from '../../helpers/mock-ws.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { announcesErasure, clientRoster, holdFrames, parkFrame } from '../../helpers/park-frame.js';

const ROOM = '__presence:room';
const wait = ms => new Promise(resolve => setTimeout(resolve, ms));

describe.skipIf(!hashFieldTtl)('presence erasure and row loss across workers', () => {
	const clients = [], trackers = [];
	let admin;
	function connection() {
		const client = createBackendClient({ keyPrefix: 'inttest-presence-erasure:' });
		clients.push(client);
		return client;
	}
	function worker({ client = connection(), ...options } = {}) {
		const tracker = createPresence(client, {
			heartbeat: 50, topicThrottle: 0, select: user => ({ id: user.id, name: user.name }), ...options
		});
		trackers.push(tracker);
		return {
			tracker, client, platform: mockPlatform(),
			async join(id, name = id) {
				const ws = mockWs({ id, name });
				await tracker.join(ws, 'room', this.platform);
				return ws;
			},
			roster() { return clientRoster(this.platform.published); },
			beats(id) { return this.platform.published.filter(frame => frame.event === 'heartbeat' && frame.data[id]).length; }
		};
	}
	const ids = async tracker => (await tracker.list('room')).map(user => user.id).sort();
	async function traces() {
		const found = [];
		for (const family of ['topic', 'pending']) found.push(...Object.entries(await admin.redis.hgetall(admin.key(`presence:${family}:{room}`))));
		found.push(...Object.keys(await admin.redis.hgetall(admin.key('presence:user:{room}:alice'))));
		found.push(...Object.keys(await admin.redis.hgetall(admin.key('presence:grace:{room}:alice'))));
		const scanned = await scanKeys(admin.redis, admin.key('presence:*alice*'));
		found.push(...scanned);
		return JSON.stringify(found);
	}
	beforeEach(async () => { admin = connection(); await resetBackendKeys(admin); });
	afterEach(async () => {
		for (const tracker of trackers.splice(0)) tracker.destroy();
		await resetBackendKeys(admin);
		await Promise.all(clients.splice(0).map(client => client.quit()));
	});

	it.each([
		{ from: 'a participant', missed: false, grace: 0 },
		{ from: 'the host', missed: false, grace: 0 },
		{ from: 'the observer', missed: false, grace: 500 },
		{ from: 'a participant', missed: true, grace: 0 },
		{ from: 'a participant', missed: true, grace: 500 }
	])('forgets a member on three workers when $from erases it (missed leave $missed, grace $grace)', async ({ from, missed, grace }) => {
		const hostClient = connection();
		const parked = missed ? parkFrame(hostClient, announcesErasure) : null;
		// Only the passes below run the auditor.
		const audited = { consistencyAuditIntervalMs: 60_000, grace };
		const a = worker(audited), b = worker({ client: hostClient, binary: false, ...audited }), c = worker(audited);
		await a.join('bob');
		const tabs = [await b.join('alice', 'Alice Example'), await b.join('alice', 'Alice Example')];
		await b.tracker.update(tabs[0], 'room', { color: 'red' }, b.platform);
		await b.join('dan');
		// The third worker only watches the room.
		const viewer = mockWs({ id: 'viewer' });
		await c.tracker.sync(viewer, 'room', c.platform);
		const workers = [a, b, c];
		await expect.poll(() => workers.every(w => w.beats('alice') && w.beats('bob') && w.beats('dan'))).toBe(true);
		const eraser = { 'a participant': a, 'the host': b, 'the observer': c }[from];
		expect(await eraser.tracker.purgeUser(null, 'alice')).toBe(1);
		if (parked) await parked;
		await expect.poll(() => workers.filter(w => 'alice' in w.roster()).length).toBe(0);
		for (const w of workers) {
			expect(w.platform.published.some(frame => frame.data?.leaves?.alice === null)).toBe(true);
			w.platform.reset();
		}
		await b.tracker.update(tabs[1], 'room', { color: 'blue' }, b.platform);
		await expect.poll(() => workers.every(w => w.beats('dan') >= 4 && w.beats('bob') >= 4)).toBe(true);
		for (const w of workers) {
			expect(JSON.stringify(w.platform.published)).not.toMatch(/alice/i);
			expect(Object.keys(w.roster()).sort()).toEqual(['bob', 'dan']);
			expect(await ids(w.tracker)).toEqual(['bob', 'dan']);
			expect(await w.tracker.count('room')).toBe(2);
			// One pass only logs a mismatch. The second one would end the process.
			expect(w.tracker._consistencyAuditor.runOnce()).toEqual([]);
			expect(w.tracker._consistencyAuditor.runOnce()).toEqual([]);
		}
		expect(await traces()).not.toMatch(/alice/i);
		for (const tab of tabs) expect(tab.isSubscribed(ROOM)).toBe(false);
		// Every worker can run the same erasure again.
		for (const w of workers) expect(await w.tracker.purgeUser(null, 'alice')).toBe(0);
		const again = await b.join('alice', 'New');
		await b.tracker.hooks.close(tabs[0], { platform: b.platform, code: 1006 });
		await expect.poll(() => workers.every(w => w.roster().alice?.name === 'New')).toBe(true);
		await wait(200);
		expect(again.isSubscribed(ROOM)).toBe(true);
		expect(await ids(c.tracker)).toEqual(['alice', 'bob', 'dan']);
		await b.tracker.leave(again, b.platform);
		await expect.poll(() => workers.filter(w => 'alice' in w.roster()).length).toBe(0);
	});

	it('never rejects or unsubscribes a join that follows an erasure', async () => {
		const a = worker(), b = worker();
		await a.join('bob');
		await b.join('dan');
		for (let i = 0; i < 150; i++) {
			const id = 'user' + i, first = await b.join(id);
			await a.tracker.purgeUser(null, id);
			if (i % 3 === 1) await b.tracker.leave(first, b.platform);
			if (i % 3 === 2) await wait(1);
			const again = await b.join(id);
			await wait(3);
			expect(again.isSubscribed(ROOM)).toBe(true);
			expect(await admin.redis.hexists(admin.key('presence:topic:{room}'), id)).toBe(1);
			await b.tracker.leave(again, b.platform);
			await b.tracker.leave(first, b.platform);
		}
		await expect.poll(() => Object.keys(a.roster()).sort()).toEqual(['bob', 'dan']);
		expect(await ids(a.tracker)).toEqual(['bob', 'dan']);
	});

	it('does not let a rejected incarnation suppress the local departure', async () => {
		const viewer = worker({ heartbeat: 60_000 }), host = worker({ heartbeat: 60_000 });
		await viewer.join('bob');
		const remote = await host.join('alice', 'Remote');
		const local = await viewer.join('alice', 'Local');
		await expect.poll(() => viewer.roster().alice?.name).toBe('Local');
		const metadata = JSON.parse(await admin.redis.hget(admin.key('presence:pending:{room}'), 'alice'));
		await admin.redis.publish(admin.key('presence:events:room'), JSON.stringify({
			instanceId: 'forged', topic: 'room', event: 'updated',
			payload: {
				key: 'alice', data: { id: 'alice', name: 'Ghost' }, identity: true,
				joined: metadata.joined + 100, incarnation: metadata.epoch + '-stale', revision: 999
			}
		}));
		await wait(100);
		expect(viewer.roster().alice).toEqual({ id: 'alice', name: 'Local' });
		await host.tracker.leave(remote, host.platform);
		await viewer.tracker.leave(local, viewer.platform);
		await expect.poll(() => viewer.roster().alice).toBeUndefined();
	});

	it('ignores a rejoin delivered after its departure without losing the next membership', async () => {
		const reader = connection();
		let hold = false;
		const delayed = holdFrames(reader, frame => hold && frame.payload?.key === 'alice' && !announcesErasure(frame));
		const viewer = worker({ client: reader, heartbeat: 60_000 }), host = worker({ heartbeat: 60_000 });
		await viewer.join('bob');
		await host.join('alice', 'First');
		await expect.poll(() => viewer.roster().alice?.name).toBe('First');
		expect(await viewer.tracker.purgeUser(null, 'alice')).toBe(1);
		viewer.tracker.flushDiffs();
		expect(viewer.roster()).not.toHaveProperty('alice');

		hold = true;
		const again = await host.join('alice', 'Second');
		await host.tracker.update(again, 'room', { color: 'red' }, host.platform);
		await host.tracker.leave(again, host.platform);
		await expect.poll(() => delayed.frames.map(({ frame }) => frame.event)).toEqual(['join', 'fields', 'leave']);
		hold = false;
		const [join, fields, leave] = delayed.frames;
		leave.deliver();
		viewer.tracker.flushDiffs();
		join.deliver();
		viewer.tracker.flushDiffs();
		expect(viewer.roster()).not.toHaveProperty('alice');
		expect(await ids(viewer.tracker)).toEqual(['bob']);

		const fresh = await host.join('alice', 'Third');
		await expect.poll(() => viewer.roster().alice?.name).toBe('Third');
		fields.deliver();
		viewer.tracker.flushDiffs();
		expect(viewer.roster().alice).toEqual({ id: 'alice', name: 'Third' });
		expect(fresh.isSubscribed(ROOM)).toBe(true);
		expect(await ids(viewer.tracker)).toEqual(['alice', 'bob']);
		await host.tracker.leave(fresh, host.platform);
		await expect.poll(() => viewer.roster()).not.toHaveProperty('alice');
		expect(await ids(viewer.tracker)).toEqual(['bob']);
	});

	it('keeps a replacement from a slower worker across a two-tab departure after erasure', async () => {
		const reader = connection(), idle = { heartbeat: 60_000 };
		const parked = parkFrame(reader, f => f.event === 'leave' && f.payload.key === 'alice' && !announcesErasure(f));
		const viewer = worker({ client: reader, ...idle }), host = worker(idle), next = worker(idle);
		await viewer.join('bob');
		const now = Date.now();
		try {
			setRuntimeEnv({ clock: { wallEpoch: () => now } });
			await host.join('alice', 'Old');
			expect(await viewer.tracker.purgeUser(null, 'alice')).toBe(1);
			const a = await host.join('alice', 'First'), b = await host.join('alice', 'Second');
			await expect.poll(() => viewer.roster().alice?.name).toBe('Second');
			await host.tracker.leave(a, host.platform);
			await host.tracker.leave(b, host.platform);
			const deliver = await parked;
			setRuntimeEnv({ clock: { wallEpoch: () => now - 25 } });
			const fresh = await next.join('alice', 'Fresh');
			await expect.poll(() => viewer.roster().alice?.name).toBe('Fresh');
			deliver();
			viewer.tracker.flushDiffs();
			expect(viewer.roster().alice?.name).toBe('Fresh');
			expect(await ids(viewer.tracker)).toEqual(['alice', 'bob']);
			await next.tracker.leave(fresh, next.platform);
			await expect.poll(() => viewer.roster()).not.toHaveProperty('alice');
			expect(await ids(viewer.tracker)).toEqual(['bob']);
		} finally { resetRuntimeEnv(); }
	});

	it.each(['updated', 'fields'])('drops a stale %s frame before the delayed leave arrives on a watching worker', async event => {
		const reader = connection();
		let hold = false;
		const delayed = holdFrames(reader, f => hold && f.payload?.key === 'alice' && (f.event === event || f.event === 'leave'));
		const viewer = worker({ client: reader, heartbeat: 60_000 });
		const host = worker({ heartbeat: 60_000 }), next = worker({ heartbeat: 60_000 });
		await viewer.tracker.sync(mockWs({ id: 'guest' }), 'room', viewer.platform);
		const first = await host.join('alice', 'First');
		await expect.poll(() => viewer.roster().alice?.name).toBe('First');
		hold = true;
		if (event === 'updated') {
			const second = await host.join('alice', 'Second');
			await host.tracker.leave(first, host.platform);
			await host.tracker.leave(second, host.platform);
		} else {
			await host.tracker.update(first, 'room', { color: 'red' }, host.platform);
			await host.tracker.leave(first, host.platform);
		}
		await expect.poll(() => delayed.frames.map(item => item.frame.event)).toEqual([event, 'leave']);
		hold = false;
		const fresh = await next.join('alice', 'Fresh');
		await expect.poll(() => viewer.roster().alice?.name).toBe('Fresh');
		for (const { deliver } of delayed.frames) {
			deliver();
			viewer.tracker.flushDiffs();
			expect(viewer.roster().alice).toEqual({ id: 'alice', name: 'Fresh' });
		}
		await next.tracker.leave(fresh, next.platform);
		await expect.poll(() => viewer.roster()).not.toHaveProperty('alice');
		expect(await ids(viewer.tracker)).toEqual([]);
	});

	it('drops a delayed heartbeat from a rejoin that has already left', async () => {
		const reader = connection();
		const parked = parkFrame(reader, f => f.event === 'heartbeat' && f.payload.alice?.name === 'Second');
		const viewer = worker({ client: reader, heartbeat: 60_000 }), host = worker();
		await viewer.join('bob');
		await host.join('alice', 'First');
		await expect.poll(() => viewer.roster().alice?.name).toBe('First');
		expect(await viewer.tracker.purgeUser(null, 'alice')).toBe(1);
		const again = await host.join('alice', 'Second');
		const deliver = await parked;
		await expect.poll(() => viewer.roster().alice?.name).toBe('Second');
		await host.tracker.leave(again, host.platform);
		await expect.poll(() => viewer.roster()).not.toHaveProperty('alice');
		deliver();
		expect(viewer.roster()).not.toHaveProperty('alice');
		expect(await ids(viewer.tracker)).toEqual(['bob']);
		const fresh = await host.join('alice', 'Fresh');
		await expect.poll(() => viewer.platform.published.some(f => f.event === 'heartbeat' && f.data.alice?.name === 'Fresh')).toBe(true);
		expect(viewer.roster().alice?.name).toBe('Fresh');
		await host.tracker.leave(fresh, host.platform);
		await expect.poll(() => viewer.roster()).not.toHaveProperty('alice');
	});

	it.each(['lost data', 'a clear() elsewhere', 'an outage past the TTL'])('keeps connected members through %s', async cause => {
		const a = worker({ ttlSeconds: 1 }), b = worker({ ttlSeconds: 1 });
		const bob = await a.join('bob'), alice = await b.join('alice'), eve = await b.join('eve');
		await b.tracker.update(alice, 'room', { color: 'red' }, b.platform);
		await expect.poll(() => a.beats('alice') > 0 && b.beats('bob') > 0).toBe(true);
		if (cause === 'lost data') await loseBackendKeys(admin);
		else if (cause === 'a clear() elsewhere') await worker().tracker.clear();
		else {
			// Only the command connection drops, as in a partition that outlives the rows.
			const ended = once(b.client.redis, 'end');
			b.client.redis.disconnect();
			await ended;
			await expect.poll(() => ids(a.tracker), { timeout: 5000 }).toEqual(['bob']);
			await b.client.redis.connect();
		}
		await expect.poll(() => ids(a.tracker), { timeout: 5000 }).toEqual(['alice', 'bob', 'eve']);
		expect(await a.tracker.list('room')).toContainEqual({ id: 'alice', name: 'alice', color: 'red' });
		for (const w of [a, b]) expect(w.platform.published.filter(frame => Object.keys(frame.data?.leaves ?? {}).length > 0)).toEqual([]);
		for (const ws of [bob, alice, eve]) expect(ws.isSubscribed(ROOM)).toBe(true);
		expect(b.tracker.metrics().totalOnline).toBe(2);
		await b.tracker.leave(alice, b.platform);
		await expect.poll(() => ids(a.tracker)).toEqual(['bob', 'eve']);
	});

	it('keeps the identity another worker wrote while the rows were lost', async () => {
		const a = worker({ heartbeat: 400 }), b = worker({ heartbeat: 400 });
		await a.join('alice', 'Old');
		await loseBackendKeys(admin);
		const recent = await b.join('alice', 'New');
		await expect.poll(() => admin.redis.hlen(admin.key('presence:user:{room}:alice'))).toBe(2);
		await b.tracker.update(recent, 'room', { color: 'red' }, b.platform);
		await expect.poll(() => a.platform.published.findLast(frame => frame.event === 'heartbeat')?.data.alice)
			.toEqual({ id: 'alice', name: 'New', color: 'red' });
		await b.tracker.leave(recent, b.platform);
		expect(await ids(b.tracker)).toEqual(['alice']);
	});

	it('announces the leave of a hold that was never written', async () => {
		const a = worker({ grace: 300 }), b = worker();
		const alice = await a.join('alice');
		await b.join('bob');
		await expect.poll(() => 'alice' in b.roster()).toBe(true);
		const pipeline = a.client.redis.pipeline;
		a.client.redis.pipeline = () => {
			a.client.redis.pipeline = pipeline;
			return new Proxy({}, { get: (_, name) => name === 'exec' ? async () => { throw new Error('connection lost'); } : () => {} });
		};
		await a.tracker.hooks.close(alice, { platform: a.platform, code: 1006 });
		await wait(150);
		expect(await ids(b.tracker)).toEqual(['alice', 'bob']);
		await expect.poll(() => 'alice' in b.roster()).toBe(false);
		expect(await ids(b.tracker)).toEqual(['bob']);
	});

	it('announces the leave of an unwritten grace hold when the shared breaker was open', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60_000 });
		const a = worker({ breaker, grace: 300 }), b = worker();
		const alice = await a.join('alice');
		await b.join('bob');
		await expect.poll(() => 'alice' in b.roster()).toBe(true);
		breaker.failure(new Error('redis down'));
		await a.tracker.hooks.close(alice, { platform: a.platform, code: 1006 });
		breaker.reset();
		await expect.poll(() => 'alice' in b.roster(), { timeout: 5000 }).toBe(false);
		expect(await ids(b.tracker)).toEqual(['bob']);
	});

	it('drops a delayed pre-erasure heartbeat and retires local state on host purge after missed leave', async () => {
		const viewerClient = connection();
		const parkedBeat = parkFrame(viewerClient, frame => frame.event === 'heartbeat' && Boolean(frame.payload?.alice));
		const hostClient = connection();
		const parkedErase = parkFrame(hostClient, announcesErasure);
		const host = worker({ client: hostClient, heartbeat: 60_000 });
		const viewer = worker({ client: viewerClient, heartbeat: 50 });
		const alice = await host.join('alice', 'Alice');
		await viewer.join('bob');
		// Trigger one outbound heartbeat from host and park it at viewer.
		const releaseBeat = await (async () => {
			const fast = worker({ heartbeat: 50 });
			await fast.join('alice', 'Alice');
			const release = await parkedBeat;
			await fast.tracker.leave((await fast.join('eve')), fast.platform);
			fast.tracker.destroy();
			return release;
		})();
		expect(await viewer.tracker.purgeUser(null, 'alice')).toBe(1);
		await parkedErase;
		// Deliver the stale pre-erasure heartbeat after erasure: viewer must drop it.
		releaseBeat();
		await wait(50);
		expect(viewer.roster()).not.toHaveProperty('alice');
		// Host missed the leave and its next heartbeat is 60s away; local purgeUser retires alice immediately.
		expect(await host.tracker.purgeUser(null, 'alice')).toBe(0);
		expect(alice.isSubscribed(ROOM)).toBe(false);
		expect(host.tracker.metrics().totalOnline).toBe(0);
	});
});
