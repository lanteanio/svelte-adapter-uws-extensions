import { parseSnapshot } from '../../../src/redis/cursor/erase.js';
import { snapshotRows, storageKey } from '../../helpers/cursor-erasure.js';
/**
 * Integration tests for redis/cursor against a real Redis 7 server.
 *
 * Most of cursor.js is HSET/HGET/HDEL/HGETALL plus pub/sub relay --
 * the in-memory mock matches Redis closely there. The mock-based suite
 * at test/redis/cursor.test.js carries the bulk of the behavior
 * coverage. This file pins only the things that need a real wire:
 *
 * - EXPIRE on the hash key with real time semantics (TTL is set, TTL
 *   stays positive).
 * - SCAN over many keys in clear() (the mock fakes SCAN cursors but
 *   real SCAN with COUNT hint behaves differently).
 * - Cross-connection visibility: an entry written by one ioredis
 *   connection is readable by another's HGETALL via list().
 * - Cross-instance pub/sub relay over the wire (one cursor instance's
 *   broadcast reaches another's subscriber).
 */
import { setRuntimeEnv, resetRuntimeEnv } from '../../../src/shared/runtime.js';
import { describe, it, expect, beforeAll, beforeEach, afterEach, afterAll } from 'vitest';
import { createHash } from 'node:crypto';
import { createBackendClient, resetBackendKeys, isClusterBackend, countBackendKeys } from '../helpers/backend.js';
import { createMetrics } from '../../../src/prometheus/index.js';
import { createCursor } from '../../../src/redis/cursor.js';
import { READ_REDIS_NOW } from '../../../src/shared/scripts.js';
import { REMOVE_SNAPSHOT_SCRIPT } from '../../../src/redis/cursor/erase.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { walkPlatform } from '../../helpers/walk-platform.js';
import { mockWs } from '../../helpers/mock-ws.js';

function wait(ms) {
	return new Promise((r) => setTimeout(r, ms));
}

async function waitFor(fn, timeoutMs = 2000) {
	const start = Date.now();
	while (Date.now() - start < timeoutMs) {
		const result = await fn();
		if (result) return result;
		await wait(10);
	}
	throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

// Runs on both backends: cursor keys are hash-tagged on the topic (cursor:{topic}),
// so each topic's hash lands on one slot, and the cross-topic coalescing pipelines
// (flushSnapshot, subscriber-reconcile, multi-topic remove) route through
// execMultiSlot, which fans the commands per owning-node on a cluster.
const describeIntegration = describe;
describeIntegration('redis cursor (integration)', () => {
	let client;
	let platform;
	const trackers = [];

	beforeAll(() => {
		client = createBackendClient({
			keyPrefix: 'inttest-cursor:'
		});
	});

	beforeEach(async () => {
		// Wipe everything under our prefix so each test starts clean.
		await resetBackendKeys(client);

		platform = mockPlatform();
	});

	afterEach(() => {
		while (trackers.length > 0) {
			const t = trackers.pop();
			try { t.destroy(); } catch { /* ignore */ }
		}
	});

	afterAll(async () => {
		await client.quit();
	});

	function track(t) {
		trackers.push(t);
		return t;
	}

	it('renews stationary movers across workers and omits the closed member from subsequent renewals', async () => {
		// Advance this tracker's 30 s timer while leaving Redis, sockets and their timeouts on real time.
		setRuntimeEnv({ timers: { set: (fn, delay, ...args) => setTimeout(fn, delay === 30_000 ? 25 : delay, ...args) } });
		const options = { throttle: 0, topicThrottle: 0, ttlSeconds: 45 };
		const observer = track(createCursor(client, options)), mover = track(createCursor(client, options));
		const observerPlatform = mockPlatform();
		const a = mockWs({ id: 'alice' }), b = mockWs({ id: 'bob' });
		try {
			await observer.attach(mockWs({ id: 'watcher' }), 'board', observerPlatform);
			mover.update(a, 'board', { x: 1 }, platform);
			mover.update(b, 'board', { x: 2 }, platform);
			const joins = platform.published.filter(f => f.event === 'join').map(f => f.data);
			expect(joins.every(member => member.renew === true)).toBe(true);
			const users = joins.map(({ key, user }) => ({ key, user }));
			const frames = () => observerPlatform.published.filter(f => f.event === 'roster').map(f => f.data);
			await waitFor(() => frames().some(batch => batch.length === 2));
			expect(frames().find(batch => batch.length === 2)).toEqual(users);
			await mover.hooks.close(a, { platform });
			await waitFor(() => observerPlatform.published.some(f => f.event === 'remove' && f.data.key === users[0].key));
			observerPlatform.reset();
			await waitFor(() => frames().length >= 2);
			for (const batch of frames()) expect(batch).toEqual([users[1]]);
		} finally {
			mover.destroy();
			observer.destroy();
			resetRuntimeEnv();
		}
	});

	const departures = (target, key) => target.published.filter(f => f.event === 'remove' && f.data.key === key).length;
	const immediate = { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0 };

	// Redis rejects the real removal script with WRONGTYPE. The row and its
	// TTL come back untouched, so a later reader finds the stale snapshot.
	async function refusedRemoval(mover, socket, topic, meanwhile) {
		const hash = client.key('cursor:{' + topic + '}');
		await waitFor(async () => Object.keys(await snapshotRows(client.redis, hash)).length);
		const target = await storageKey(client.redis, hash);
		await client.redis.rename(target, target + ':saved');
		try {
			await client.redis.set(target, 'unavailable');
			mover.detach(socket, topic, platform);
			const pending = [mover.remove(socket, platform, topic), mover.remove(socket, platform, topic)];
			await meanwhile?.();
			await Promise.all(pending);
		} finally {
			await client.redis.rename(target + ':saved', target);
		}
		return hash;
	}

	it('takes a cursor off the board although Redis refuses its removal', async () => {
		setRuntimeEnv({ timers: { set: (fn, delay, ...args) => setTimeout(fn, delay === 30_000 ? 25 : delay, ...args) } });
		const metrics = createMetrics(), options = { ...immediate, ttlSeconds: 1 };
		const observer = track(createCursor(client, options)), mover = track(createCursor(client, { ...options, metrics }));
		const peer = mockPlatform(), socket = mockWs({ id: 'mover' }), watcher = mockWs({ id: 'watcher' });
		const rosters = room => peer.published.filter(f => f.event === 'roster' && f.topic === '__cursor:' + room);
		try {
			for (const room of ['board', 'other']) {
				await observer.attach(watcher, room, peer);
				await mover.attach(socket, room, platform);
				mover.update(socket, room, { x: 1 }, platform);
			}
			const { key } = platform.sent.find(f => f.event === 'you').data;
			await waitFor(() => rosters('board').length && rosters('other').length);
			const hash = await refusedRemoval(mover, socket, 'board');
			expect(metrics.serialize()).toContain('cursor_input_dropped_total{reason="redis_failure",stage="remove"} 1');
			await waitFor(() => departures(platform, key) && departures(peer, key));
			expect([departures(platform, key), departures(peer, key)]).toEqual([1, 1]);
			expect((await snapshotRows(client.redis, hash))[key]).toBeDefined();
			// Neither the worker the mover left nor its peer hands out the stale row.
			for (const [tracker, target] of [[mover, platform], [observer, peer]]) {
				target.reset();
				await tracker.attach(mockWs({ id: 'next' }), 'board', target);
				expect(target.sent.filter(f => f.event === 'catalog').flatMap(f => f.data)).toEqual([]);
			}
			await waitFor(() => rosters('other').length >= 2);
			expect(rosters('board')).toHaveLength(0);
			await waitFor(async () => !await client.redis.exists(hash), 5000);
			expect(await observer.list('board')).toEqual([]);
			await mover.hooks.close(socket, { platform });
			expect(mover.stats().activeTopicsTotal).toBe(0);
		} finally {
			mover.destroy();
			observer.destroy();
			resetRuntimeEnv();
		}
	});

	it.each(['remove', 'close', 'evict', 'purge', 'rejoin'])('deletes the row of a refused removal on the next %s', async action => {
		const mover = track(createCursor(client, { ...immediate, maxConnections: 1 }));
		const socket = mockWs({ id: 'mover' });
		await mover.attach(socket, 'room', platform);
		mover.update(socket, 'room', { x: 1 }, platform);
		const { key } = platform.sent.find(f => f.event === 'you').data;
		const hash = await refusedRemoval(mover, socket, 'room');
		const rows = async () => Object.entries(await snapshotRows(client.redis, hash)).map(([field, raw]) => [field, parseSnapshot(raw)?.data?.x]);
		expect(await rows()).toEqual([[key, 1]]);
		if (action === 'rejoin') {
			await mover.attach(socket, 'room', platform);
			mover.update(socket, 'room', { x: 2 }, platform);
			await waitFor(async () => (await rows())[0][1] === 2);
			expect(await rows()).toEqual([[key, 2]]);
			expect(mover.stats().activeTopicsTotal).toBe(1);
			return;
		}
		if (action === 'remove') await mover.remove(socket, platform, 'room');
		if (action === 'close') await mover.hooks.close(socket, { platform });
		if (action === 'evict') await mover.attach(mockWs({ id: 'next' }), 'other', platform);
		if (action === 'purge') expect(await mover.purgeUser(null, 'mover')).toBe(1);
		await waitFor(async () => !(await snapshotRows(client.redis, hash))[key]);
		expect(mover.stats().activeTopicsTotal).toBe(0);
	});

	it.each([['close', false], ['close', true], ['evict', false]])('announces one departure when a %s overlaps a pending removal (refused: %s)', async (action, refused) => {
		const mover = track(createCursor(client, { ...immediate, maxConnections: 1 })), observer = track(createCursor(client, immediate));
		const peer = mockPlatform(), socket = mockWs({ id: 'mover' }), marker = mockWs({ id: 'marker' });
		await observer.attach(mockWs({ id: 'watcher' }), 'room', peer);
		await mover.attach(socket, 'room', platform);
		mover.update(socket, 'room', { x: 1 }, platform);
		const { key } = platform.sent.find(f => f.event === 'you').data;
		const overlap = () => action === 'close' ? mover.hooks.close(socket, { platform }) : mover.attach(marker, 'room', platform);
		if (refused) await refusedRemoval(mover, socket, 'room', overlap);
		else await Promise.all([mover.remove(socket, platform, 'room'), overlap()]);
		// The marker's own departure follows everything sent for the mover.
		mover.update(marker, 'room', { x: 2 }, platform);
		const last = platform.sent.filter(f => f.event === 'you').at(-1).data.key;
		await mover.remove(marker, platform, 'room');
		await waitFor(() => departures(platform, last) && departures(peer, last));
		expect([departures(platform, key), departures(peer, key)]).toEqual([1, 1]);
	});

	it.each(['leave', 'close', 'watch'])('shows a returning visitor who is there, moving or not, after the last local user left (%s)', async action => {
		// Rows expire long before a member who sits still renews.
		const options = { ...immediate, ttlSeconds: 1 };
		const here = track(createCursor(client, options)), there = track(createCursor(client, options));
		const peer = mockPlatform(), local = mockWs({ id: 'local' });
		const gone = mockWs({ id: 'gone' }), stays = mockWs({ id: 'stays' }), late = mockWs({ id: 'late' });
		const enter = async (socket) => {
			await there.attach(socket, 'room', peer);
			there.update(socket, 'room', { x: 2 }, peer);
		};
		await here.attach(local, 'room', platform);
		if (action !== 'watch') here.update(local, 'room', { x: 1 }, platform);
		for (const socket of [gone, stays]) await enter(socket);
		await waitFor(() => platform.published.filter(f => f.event === 'join' && f.data.user.id !== 'local').length === 2);
		if (action === 'leave') {
			here.detach(local, 'room', platform);
			await here.remove(local, platform, 'room');
		} else await here.hooks.close(local, { platform });
		await there.remove(gone, peer, 'room');
		await enter(late);
		// The join in the other room follows both changes on the same channel.
		await here.attach(mockWs({ id: 'watcher' }), 'other', platform);
		there.update(stays, 'other', { x: 3 }, peer);
		await waitFor(() => platform.published.some(f => f.topic === '__cursor:other' && f.event === 'join'));
		await waitFor(async () => (await there.list('room')).length === 0, 5000);
		platform.reset();
		await here.attach(mockWs({ id: 'back' }), 'room', platform);
		await waitFor(() => platform.sent.some(f => f.event === 'bulk'));
		expect(platform.sent.filter(f => f.event === 'catalog').flatMap(f => f.data).map(member => member.user.id).sort()).toEqual(['late', 'stays']);
	});

	it('keeps a fresh cursor after a delayed single-topic removal on the same connection', async () => {
		const options = { throttle: 0, topicThrottle: 40, snapshotIntervalMs: 20, binary: false };
		const mover = track(createCursor(client, options)), observer = track(createCursor(client, options));
		const peer = mockPlatform(), socket = mockWs({ id: 'mover' }), watcher = mockWs({ id: 'watcher' });
		const hash = client.key('cursor:{board}');
		await observer.attach(watcher, 'board', peer);
		await mover.attach(socket, 'board', platform);
		mover.update(socket, 'board', { x: 1 }, platform);
		const key = platform.sent.find(frame => frame.event === 'you').data.key;
		const position = async () => parseSnapshot(await client.redis.hget(await storageKey(client.redis, hash), key))?.data.x;
		const peerMoves = () => peer.published.flatMap(frame => frame.event === 'bulk' ? frame.data : frame.event === 'update' ? [frame.data] : []);
		await waitFor(async () => await position() === 1 && peerMoves().some(row => row.key === key && row.data.x === 1));
		const sendCommand = client.redis.sendCommand;
		const digest = createHash('sha1').update(REMOVE_SNAPSHOT_SCRIPT).digest('hex');
		const proceed = Promise.withResolvers();
		let held = false;
		client.redis.sendCommand = function (command, ...args) {
			const sent = String(command.args[0]);
			if (held || (sent !== digest && sent !== REMOVE_SNAPSHOT_SCRIPT)) return sendCommand.call(this, command, ...args);
			held = true;
			return proceed.promise.then(() => sendCommand.call(this, command, ...args));
		};
		platform.reset(); peer.reset();
		mover.update(socket, 'board', { x: 2 }, platform);
		const removal = mover.remove(socket, platform, 'board');
		try {
			await waitFor(() => held);
			await wait(100);
			expect(await position()).toBe(1);
			expect(peerMoves().some(row => row.key === key && row.data.x === 2)).toBe(false);
			mover.update(socket, 'board', { x: 3 }, platform);
			await waitFor(async () => await position() === 3 && peerMoves().some(row => row.key === key && row.data.x === 3));
			expect(platform.sent.find(frame => frame.event === 'you').data.key).toBe(key);
			proceed.resolve();
			await removal;
			await wait(100);
			expect(await position()).toBe(3);
			expect(peer.published.some(frame => frame.event === 'remove' && frame.data.key === key)).toBe(false);
		} finally {
			proceed.resolve();
			await removal;
			client.redis.sendCommand = sendCommand;
		}
	});

	it('displaces only owned cursor fields and permits an immediate same-key return to an evicted room', async () => {
		const options = { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, binary: false };
		const local = track(createCursor(client, { ...options, maxTopics: 1, maxConnections: 2 }));
		const peer = track(createCursor(client, options));
		const a = mockWs({ id: 'local' }), other = mockWs({ id: 'other' }), peerSocket = mockWs({ id: 'peer' });
		const peerPlatform = mockPlatform();
		local.update(a, 'shared', { x: 1 }, platform);
		peer.update(peerSocket, 'shared', { x: 2 }, peerPlatform);
		const rows = async room => Object.entries(await snapshotRows(client.redis, client.key('cursor:{' + room + '}')))
			.map(([key, json]) => ({ key, ...parseSnapshot(json) }));
		await waitFor(async () => (await rows('shared')).length === 2);
		const originalKey = (await rows('shared')).find(row => row.user.id === 'local').key;
		local.update(other, 'elsewhere', { x: 3 }, platform);
		await waitFor(async () => (await rows('shared')).length === 1);
		expect((await rows('shared'))[0].user.id).toBe('peer');

		local.update(a, 'shared', { x: 4 }, platform);
		local.update(other, 'elsewhere', { x: 5 }, platform);
		local.update(a, 'shared', { x: 6 }, platform);
		await waitFor(async () => (await rows('shared')).some(row => row.key === originalKey && row.data.x === 6));
		expect((await rows('shared')).map(r => r.user.id).sort()).toEqual(['local', 'peer']);
		expect(await rows('elsewhere')).toEqual([]);

		local.update(mockWs({ id: 'third' }), 'shared', { x: 7 }, platform);
		await waitFor(async () => (await rows('shared')).every(row => row.key !== originalKey));
		expect((await rows('shared')).map(r => r.user.id).sort()).toEqual(['peer', 'third']);
	});

	describe('Redis hash storage', () => {
		it('writes a cursor entry to the topic hash readable from a separate connection', async () => {
			const c = track(createCursor(client, { throttle: 0, topicThrottle: 0 }));
			const ws = mockWs({ id: '1', name: 'Alice' });
			c.update(ws, 'canvas', { x: 42, y: 99 }, platform);

			// Wait for the async pipeline to land in Redis.
			await waitFor(async () => {
				const all = await snapshotRows(client.redis, client.key('cursor:{canvas}'));
				return Object.keys(all).length > 0;
			});

			// Read back from a fresh, independent connection.
			const reader = createBackendClient({});
			try {
				const all = await snapshotRows(reader.redis, client.key('cursor:{canvas}'));
				const keys = Object.keys(all);
				expect(keys).toHaveLength(1);
				const stored = JSON.parse(all[keys[0]]);
				expect(stored.data).toEqual({ x: 42, y: 99 });
				// The default select stores the identity and nothing else.
				expect(stored.user).toEqual({ id: '1' });
				expect(typeof stored.ts).toBe('number');
			} finally {
				await reader.quit();
			}
		});

		it('list() reflects writes after the pipeline lands', async () => {
			const c = track(createCursor(client, { throttle: 0, topicThrottle: 0 }));
			const ws1 = mockWs({ id: '1', name: 'Alice' });
			const ws2 = mockWs({ id: '2', name: 'Bob' });
			c.update(ws1, 'canvas', { x: 10 }, platform);
			c.update(ws2, 'canvas', { x: 20 }, platform);

			await waitFor(async () => (await c.list('canvas')).length === 2);

			const list = await c.list('canvas');
			const xs = list.map((e) => e.data.x).sort((a, b) => a - b);
			expect(xs).toEqual([10, 20]);
		});

		it('hdel via remove() drops the entry from the real hash', async () => {
			const c = track(createCursor(client, { throttle: 0, topicThrottle: 0 }));
			const ws = mockWs({ id: '1' });
			c.update(ws, 'canvas', { x: 1 }, platform);
			await waitFor(async () => (await c.list('canvas')).length === 1);

			await c.remove(ws, platform);

			const all = await snapshotRows(client.redis, client.key('cursor:{canvas}'));
			expect(Object.keys(all)).toHaveLength(0);
		});
	});

	describe('multi-topic cluster pipelines', () => {
		it('remove() drops a connection from every topic it held (multi-slot hdel pipeline)', async () => {
			const c = track(createCursor(client, { throttle: 0, topicThrottle: 0 }));
			const ws = mockWs({ id: '1', name: 'Alice' });
			const topics = ['mt-a', 'mt-b', 'mt-c', 'mt-d'];
			for (const topic of topics) c.update(ws, topic, { x: 1 }, platform);
			for (const topic of topics) {
				await waitFor(async () => (await c.list(topic)).length === 1);
			}

			await c.remove(ws, platform);

			for (const topic of topics) {
				const all = await snapshotRows(client.redis, client.key('cursor:{' + topic + '}'));
				expect(Object.keys(all)).toHaveLength(0);
			}
		});

		it('coalesced snapshot flush writes every dirty topic (multi-slot hset+expire pipeline)', async () => {
			// topicThrottle > 0 coalesces per-topic writes into one flush that
			// pipelines hset+expire across all dirty topics at once.
			const c = track(createCursor(client, { throttle: 0, topicThrottle: 40, ttlSeconds: 30 }));
			const ws = mockWs({ id: '1', name: 'Alice' });
			const topics = ['fl-a', 'fl-b', 'fl-c', 'fl-d'];
			for (const topic of topics) c.update(ws, topic, { x: 7 }, platform);

			for (const topic of topics) {
				await waitFor(async () => {
					const all = await snapshotRows(client.redis, client.key('cursor:{' + topic + '}'));
					return Object.keys(all).length === 1;
				});
				const ttl = await client.redis.ttl(await storageKey(client.redis, client.key('cursor:{' + topic + '}')));
				expect(ttl).toBeGreaterThan(0);
			}
		});
	});

	describe('TTL applied via EXPIRE in the broadcast pipeline', () => {
		it('sets a positive TTL on the topic hash within the configured window', async () => {
			const c = track(createCursor(client, { throttle: 0, topicThrottle: 0, ttlSeconds: 30 }));
			const ws = mockWs({ id: '1' });
			c.update(ws, 'canvas', { x: 1 }, platform);

			await waitFor(async () => {
				const t = await client.redis.ttl(await storageKey(client.redis, client.key('cursor:{canvas}')));
				return t > 0;
			});
			const ttl = await client.redis.ttl(await storageKey(client.redis, client.key('cursor:{canvas}')));
			expect(ttl).toBeGreaterThan(0);
			expect(ttl).toBeLessThanOrEqual(30);
		});
	});

	describe('clear() with real SCAN over many keys', () => {
		it('SCAN+UNLINK clears every cursor:* key under the prefix', async () => {
			const c = track(createCursor(client, { throttle: 0, topicThrottle: 0 }));

			// Spread cursors across many topics so SCAN actually has to
			// page through a non-trivial keyspace.
			for (let i = 0; i < 30; i++) {
				const ws = mockWs({ id: String(i) });
				c.update(ws, 'topic-' + i, { x: i }, platform);
			}
			// Wait for all pipelines to settle.
			await waitFor(async () => {
				const all = await countBackendKeys(client, client.key('cursor:*'));
				return all >= 30;
			});

			await c.clear();

			const remaining = await countBackendKeys(client, client.key('cursor:*'));
			expect(remaining).toBe(0);
		});
	});

	describe('cross-instance pub/sub relay over the wire', () => {
		it('a remote update on cursor:events lands in the other instance with relay: false', async () => {
			const c = track(createCursor(client, { throttle: 0, topicThrottle: 0 }));
			const ws = mockWs({ id: '1' });

			// First update wires the subscriber duplicate up.
			c.update(ws, 'canvas', { x: 0 }, platform);
			// Give the SUBSCRIBE round trip time to land before we publish.
			await wait(100);
			platform.reset();

			// Simulate a peer instance publishing on the same channel.
			// Use a separate publisher client so we are exercising real
			// cross-connection delivery.
			const publisher = createBackendClient({});
			try {
				const remoteMsg = JSON.stringify({
					instanceId: 'remote-instance',
					topic: 'canvas',
					event: 'update',
					payload: { key: 'remote:1', user: { id: '2', name: 'Bob' }, data: { x: 77 } }
				});
				await publisher.redis.publish(client.key('cursor:events'), remoteMsg);

				await waitFor(() =>
					platform.published.find((p) => p.data && p.data.key === 'remote:1') !== undefined
				);

				const got = platform.published.find((p) => p.data && p.data.key === 'remote:1');
				expect(got.topic).toBe('__cursor:canvas');
				expect(got.event).toBe('update');
				expect(got.data.data).toEqual({ x: 77 });
				// Cursor JSON frames carry { compress: false } (the 60Hz hot path
				// opts out of permessage-deflate), { relay: false } (the cursor's own
				// Redis relay reaches every other worker and instance) and no seq.
				expect(got.options).toEqual({ relay: false, compress: false, seq: false });
			} finally {
				await publisher.quit();
			}
		});

		it('echo suppression: a tracker does not double-publish its own updates', async () => {
			const c = track(createCursor(client, { throttle: 0, topicThrottle: 0 }));
			const ws = mockWs({ id: '1' });
			c.update(ws, 'canvas', { x: 1 }, platform);

			// First update broadcasts locally (recorded immediately) and
			// relays via Redis. The relay loops back through the same
			// instance's subscriber but is filtered by instanceId. If
			// echo suppression were broken, we would see a second
			// "update" event with the same payload.
			await wait(200);
			const updates = platform.published.filter((p) => p.event === 'update' && p.data && p.data.data && p.data.data.x === 1);
			expect(updates).toHaveLength(1);
		});

		it('two real trackers: A.update is visible in B.list and arrives on B as an update event', async () => {
			const platformA = mockPlatform();
			const platformB = mockPlatform();
			const trackerA = track(createCursor(client, {
				throttle: 0,
				topicThrottle: 0,
				select: (ud) => ({ id: ud.id })
			}));
			const trackerB = track(createCursor(client, {
				throttle: 0,
				topicThrottle: 0,
				select: (ud) => ({ id: ud.id })
			}));

			const wsA = mockWs({ id: 'alice' });
			const wsB = mockWs({ id: 'bob' });

			// Bring B's subscriber up before A publishes.
			trackerB.update(wsB, 'canvas', { x: 0 }, platformB);
			await wait(100);
			platformA.reset();
			platformB.reset();

			trackerA.update(wsA, 'canvas', { x: 42, y: 7 }, platformA);

			// Wait for the cross-instance join to identify alice and the
			// position update to land on B.
			const joinOnB = await waitFor(() => platformB.published.find(
				(p) => p.event === 'join' && p.data && p.data.user && p.data.user.id === 'alice'
			));
			expect(joinOnB.topic).toBe('__cursor:canvas');
			expect(joinOnB.options).toEqual({ relay: false, compress: false, seq: false });

			const updateOnB = await waitFor(() => platformB.published.find(
				(p) => p.event === 'update' && p.data && p.data.key === joinOnB.data.key
			));
			expect(updateOnB.topic).toBe('__cursor:canvas');
			expect(updateOnB.data.data).toEqual({ x: 42, y: 7 });
			expect(updateOnB.options).toEqual({ relay: false, compress: false, seq: false });

			// B's list() also reflects the cross-instance write via the
			// shared Redis hash, after A's snapshot timer flushes the HSET.
			await waitFor(async () => {
				const l = await trackerB.list('canvas');
				return l.some((e) => e.user && e.user.id === 'alice');
			});
			const list = await trackerB.list('canvas');
			const aliceEntry = list.find((e) => e.user && e.user.id === 'alice');
			expect(aliceEntry).toBeDefined();
			expect(aliceEntry.data).toEqual({ x: 42, y: 7 });
		});

		it('two real trackers: A.remove fires a remove event on B and clears B.list of the entry', async () => {
			const platformA = mockPlatform();
			const platformB = mockPlatform();
			const trackerA = track(createCursor(client, {
				throttle: 0,
				topicThrottle: 0,
				select: (ud) => ({ id: ud.id })
			}));
			const trackerB = track(createCursor(client, {
				throttle: 0,
				topicThrottle: 0,
				select: (ud) => ({ id: ud.id })
			}));

			const wsA = mockWs({ id: 'alice' });
			const wsB = mockWs({ id: 'bob' });

			trackerB.update(wsB, 'canvas', { x: 0 }, platformB);
			trackerA.update(wsA, 'canvas', { x: 5 }, platformA);

			// Allow the cross-instance update to propagate so B has alice in
			// its view.
			await waitFor(async () => {
				const list = await trackerB.list('canvas');
				return list.some((e) => e.user && e.user.id === 'alice');
			});
			platformB.reset();

			await trackerA.remove(wsA, platformA, 'canvas');

			// Remove event lands on B via the events channel. Cursor's
			// remove publish is fire-and-forget through the subscriberReady
			// promise chain, so under suite load the wire-arrival of the
			// envelope on B can lag a beat - widen the poll window.
			await waitFor(() => platformB.published.some(
				(p) => p.event === 'remove'
			), 5000);

			const removeOnB = platformB.published.find((p) => p.event === 'remove');
			expect(removeOnB.topic).toBe('__cursor:canvas');
			// REMOVE coalesces through platform.publishBatched (one frame per
			// subscriber per tick), so it lands via the batched path rather than
			// a per-event publish.
			expect(removeOnB.batched).toBe(true);
			expect(removeOnB.options).toEqual({ relay: false, compress: false, seq: false });

			// B's list no longer contains alice.
			const list = await trackerB.list('canvas');
			expect(list.find((e) => e.user && e.user.id === 'alice')).toBeUndefined();
		});

		it('attach puts the ws in __cursor:{topic} membership; a remote update is publishable to that subscriber set', async () => {
			// Regression: prior to the attach fix, no path put a ws into
			// __cursor:{topic}'s subscriber set server-side (the adapter's
			// wire-level __-prefix gate denies the client-sent subscribe),
			// so even a perfectly-relayed remote update fanned out to an
			// empty set locally. attach owns that membership via the
			// platform-trust path.
			const platformA = mockPlatform();
			const platformB = mockPlatform();
			const trackerA = track(createCursor(client, {
				throttle: 0, topicThrottle: 0, select: (ud) => ({ id: ud.id })
			}));
			const trackerB = track(createCursor(client, {
				throttle: 0, topicThrottle: 0, select: (ud) => ({ id: ud.id })
			}));

			const wsA = mockWs({ id: 'alice' });
			const wsB = mockWs({ id: 'bob' });

			await trackerB.attach(wsB, 'canvas', platformB);
			// attach uses raw uWS `ws.subscribe` (not `platform.subscribe`) to
			// preserve the closed-ws throw contract, so membership lands in the
			// ws's own topic set rather than platform.subscribed.
			expect(wsB.isSubscribed('__cursor:canvas')).toBe(true);

			platformB.reset();

			trackerA.update(wsA, 'canvas', { x: 42 }, platformA);

			const joinOnB = await waitFor(() => platformB.published.find(
				(p) => p.event === 'join' && p.data?.user?.id === 'alice'
			));
			expect(joinOnB.topic).toBe('__cursor:canvas');

			const updateOnB = await waitFor(() => platformB.published.find(
				(p) => p.event === 'update' && p.data?.key === joinOnB.data.key
			));
			expect(updateOnB.data.data).toEqual({ x: 42 });
		});

		it('attach sends catalog + bulk reflecting cross-instance state', async () => {
			const platformA = mockPlatform();
			const platformB = mockPlatform();
			const trackerA = track(createCursor(client, {
				throttle: 0, topicThrottle: 0, select: (ud) => ({ id: ud.id })
			}));
			const trackerB = track(createCursor(client, {
				throttle: 0, topicThrottle: 0, select: (ud) => ({ id: ud.id })
			}));

			// A populates a cursor on the shared hash.
			const wsA = mockWs({ id: 'alice' });
			trackerA.update(wsA, 'canvas', { x: 42 }, platformA);
			await waitFor(async () => (await trackerB.list('canvas')).length >= 1);

			// B's new connection attaches and receives the snapshot.
			const wsB = mockWs({ id: 'bob' });
			await trackerB.attach(wsB, 'canvas', platformB);

			const sentToB = platformB.sent.filter((s) => s.ws === wsB && s.topic === '__cursor:canvas');
			const catalog = sentToB.find((s) => s.event === 'catalog');
			const bulk = sentToB.find((s) => s.event === 'bulk');
			expect(catalog).toBeDefined();
			expect(catalog.data.some((e) => e.user?.id === 'alice')).toBe(true);
			expect(bulk).toBeDefined();
			expect(bulk.data.some((e) => e.data?.x === 42)).toBe(true);
		});

		it('subscriber backfill: catalog + bulk surface existing remote entries on first update', async () => {
			// Pre-seed a remote entry directly into the hash from a
			// separate connection.
			const remoteKey = 'remote-instance:1';
			await client.redis.hset(await storageKey(client.redis, client.key('cursor:{canvas}')), remoteKey, JSON.stringify({
				user: { id: '2' }, data: { x: 77 }, ts: Date.now()
			}));

			const c = track(createCursor(client, { throttle: 0, topicThrottle: 0, select: (ud) => ({ id: ud.id }) }));
			const ws = mockWs({ id: '1' });
			c.update(ws, 'canvas', { x: 10 }, platform);

			await waitFor(() => platform.published.some(
				(p) => p.event === 'catalog' && p.options && p.options.relay === false
			));

			const catalog = platform.published.find(
				(p) => p.event === 'catalog' && p.options && p.options.relay === false
			);
			const bulk = platform.published.find(
				(p) => p.event === 'bulk' && p.options && p.options.relay === false
			);
			const catalogEntry = catalog.data.find((e) => e.key === remoteKey);
			expect(catalogEntry).toBeDefined();
			expect(catalogEntry.user).toEqual({ id: '2' });
			const bulkEntry = bulk.data.find((e) => e.key === remoteKey);
			expect(bulkEntry).toBeDefined();
			expect(bulkEntry.data).toEqual({ x: 77 });
		});
	});

	describe('list() filters stale entries by ts vs ttl', () => {
		it.each([[0, -600000], [0, 600000], [25, -600000], [25, 600000]])(
			'uses primary time for warm writes with interval %i and worker skew %i', async (snapshotIntervalMs, skew) => {
				const clock = offset => ({
					now: () => Date.now() + offset,
					wallEpoch: () => Date.now() + offset,
					monotonic: () => performance.timeOrigin + performance.now() + offset
				});
				try {
					setRuntimeEnv({ clock: clock(skew) });
					const writer = track(createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs, ttlSeconds: 5 }));
					const socket = mockWs({ id: 'mover' });
					const hash = client.key('cursor:{canvas}');
					const row = async () => {
						const [value] = Object.values(await snapshotRows(client.redis, hash));
						return value && parseSnapshot(value);
					};
					writer.update(socket, 'canvas', { x: 1 }, platform);
					await waitFor(async () => (await row())?.data.x === 1);
					const before = await client.redis.eval(READ_REDIS_NOW, 1, hash);
					writer.update(socket, 'canvas', { x: 2 }, platform);
					await waitFor(async () => (await row())?.data.x === 2);
					const after = await client.redis.eval(READ_REDIS_NOW, 1, hash);
					const { ts } = await row();
					// The estimate starts when the first reply arrives, so it can
					// lag the primary by the network delay of that response.
					expect(ts).toBeGreaterThanOrEqual(before - 1000);
					expect(ts).toBeLessThanOrEqual(after + 1);
					setRuntimeEnv({ clock: clock(-skew) });
					const reader = track(createCursor(client, { ttlSeconds: 5 }));
					expect((await reader.list('canvas')).map(entry => entry.data)).toEqual([{ x: 2 }]);
				} finally { resetRuntimeEnv(); }
			}
		);

		it('skips an entry whose ts is older than the configured ttl window', async () => {
			// snapshotIntervalMs: 0 forces inline HSET so the hash entry is
			// present synchronously and we can overwrite its `ts` before
			// the test reads it back.
			const c = track(createCursor(client, {
				throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, ttlSeconds: 5
			}));
			const ws = mockWs({ id: '1' });
			c.update(ws, 'canvas', { x: 1 }, platform);
			await waitFor(async () => {
				const all = await snapshotRows(client.redis, client.key('cursor:{canvas}'));
				return Object.keys(all).length === 1;
			});

			// Manually overwrite the ts to be older than the ttl window
			// without touching the hash key TTL itself.
			const all = await snapshotRows(client.redis, client.key('cursor:{canvas}'));
			const onlyKey = Object.keys(all)[0];
			const parsed = JSON.parse(all[onlyKey]);
			parsed.ts = Date.now() - (10 * 1000); // 10s old, ttl is 5s
			await client.redis.hset(await storageKey(client.redis, client.key('cursor:{canvas}')), onlyKey, JSON.stringify(parsed));

			const list = await c.list('canvas');
			expect(list).toEqual([]);
		});
	});

	describe('cross-replica viewport culling and backpressure', () => {
		// Positions delivered to one subscriber on a tracker, sorted "x,y", across
		// both wire shapes. Per-subscriber frames land on the walk platform's sent[].
		function deliveredPositions(p, ws) {
			const out = [];
			for (const e of p.sentTo(ws)) {
				if (e.event === 'update' && e.data && e.data.data) out.push(`${e.data.data.x},${e.data.data.y}`);
				else if (e.event === 'bulk') for (const it of e.data) out.push(`${it.data.x},${it.data.y}`);
			}
			return out.sort();
		}

		it('B culls a cursor that originated on A when B reporter rect excludes it; a whole-board B subscriber still receives it', async () => {
			const platformA = mockPlatform();
			const platformB = walkPlatform();
			const trackerA = track(createCursor(client, {
				throttle: 0, topicThrottle: 0, select: (ud) => ({ id: ud.id })
			}));
			// B coalesces so the combined local+inbound flush takes the walk path,
			// building the per-flush index over A's relayed cursor alongside B's own.
			const trackerB = track(createCursor(client, {
				throttle: 0, topicThrottle: 16, viewport: { enabled: true }, select: (ud) => ({ id: ud.id })
			}));

			const wsA = mockWs({ id: 'alice' });
			const reporter = mockWs({ id: 'bob-near' });
			const wholeBoard = mockWs({ id: 'bob-all' });
			platformB.addSubscriber(reporter, '__cursor:canvas');
			platformB.addSubscriber(wholeBoard, '__cursor:canvas');

			// Bring B's Redis subscriber up before A publishes.
			trackerB.update(mockWs({ id: 'bob-seed' }), 'canvas', { x: 0, y: 0 }, platformB);
			await wait(150);

			// Reporter's rect sits near the origin; A's cursor is far outside it.
			trackerB.viewport(reporter, 'canvas', { x: 0, y: 0, w: 100, h: 100, zoom: 1 });
			platformB.reset();

			// A moves a cursor at a far-away region.
			trackerA.update(wsA, 'canvas', { x: 90000, y: 90000 }, platformA);

			// Wait for A's relayed cursor to be delivered on B's whole-board subscriber.
			await waitFor(() => deliveredPositions(platformB, wholeBoard).includes('90000,90000'), 5000);

			// The whole-board (non-reporting) subscriber receives A's far cursor.
			expect(deliveredPositions(platformB, wholeBoard)).toContain('90000,90000');
			// The reporter, whose rect excludes that region, does not.
			expect(deliveredPositions(platformB, reporter)).not.toContain('90000,90000');
			expect(trackerB.stats().culledEntriesDropped).toBeGreaterThan(0);
		});

		it('B delivers a cursor that originated on A when it falls inside B reporter rect (no over-culling)', async () => {
			const platformA = mockPlatform();
			const platformB = walkPlatform();
			const trackerA = track(createCursor(client, {
				throttle: 0, topicThrottle: 0, select: (ud) => ({ id: ud.id })
			}));
			const trackerB = track(createCursor(client, {
				throttle: 0, topicThrottle: 16, viewport: { enabled: true }, select: (ud) => ({ id: ud.id })
			}));

			const wsA = mockWs({ id: 'alice' });
			const reporter = mockWs({ id: 'bob-near' });
			platformB.addSubscriber(reporter, '__cursor:canvas');

			trackerB.update(mockWs({ id: 'bob-seed' }), 'canvas', { x: 0, y: 0 }, platformB);
			await wait(150);

			// A wide rect that comfortably contains A's cursor region.
			trackerB.viewport(reporter, 'canvas', { x: 0, y: 0, w: 2000, h: 2000, zoom: 1 });
			platformB.reset();

			trackerA.update(wsA, 'canvas', { x: 500, y: 500 }, platformA);

			await waitFor(() => deliveredPositions(platformB, reporter).includes('500,500'), 5000);
			expect(deliveredPositions(platformB, reporter)).toContain('500,500');
		});

		it('a slow B subscriber is skipped for a peer-origin cursor from A and catches up next flush', async () => {
			const platformA = mockPlatform();
			const platformB = walkPlatform();
			const trackerA = track(createCursor(client, {
				throttle: 0, topicThrottle: 0, select: (ud) => ({ id: ud.id })
			}));
			const trackerB = track(createCursor(client, {
				throttle: 0, topicThrottle: 16, backpressure: { enabled: true, maxBufferedBytes: 1024 }, select: (ud) => ({ id: ud.id })
			}));

			const wsA = mockWs({ id: 'alice' });
			const slow = mockWs({ id: 'bob-slow' });
			const healthy = mockWs({ id: 'bob-ok' });
			platformB.addSubscriber(slow, '__cursor:canvas');
			platformB.addSubscriber(healthy, '__cursor:canvas');
			platformB.setBuffered(slow, 8192); // over the 1 KiB cap

			trackerB.update(mockWs({ id: 'bob-seed' }), 'canvas', { x: 0, y: 0 }, platformB);
			await wait(150);
			platformB.reset();

			trackerA.update(wsA, 'canvas', { x: 42, y: 42 }, platformA);

			// Healthy B subscriber receives A's peer-origin cursor; slow one is skipped.
			await waitFor(() => deliveredPositions(platformB, healthy).includes('42,42'), 5000);
			expect(deliveredPositions(platformB, healthy)).toContain('42,42');
			expect(platformB.sentTo(slow)).toHaveLength(0);
			expect(trackerB.stats().bpSkips).toBeGreaterThan(0);

			// The slow consumer drains and catches up to the latest peer position.
			platformB.setBuffered(slow, 0);
			platformB.reset();
			trackerA.update(wsA, 'canvas', { x: 99, y: 99 }, platformA);
			await waitFor(() => deliveredPositions(platformB, slow).includes('99,99'), 5000);
			expect(deliveredPositions(platformB, slow)).toContain('99,99');
		});
	});

	describe('tap-channel authz (real Redis)', () => {
		it('denies a cursor-snapshot for a topic the client cannot subscribe to', async () => {
			const c = track(createCursor(client, { throttle: 0, topicThrottle: 0 }));
			const writer = mockWs({ id: 'w', name: 'Writer' });
			c.update(writer, 'secret', { x: 1, y: 2 }, platform);
			await waitFor(async () => (await c.list('secret')).length === 1);

			// Denied: checkSubscribe forbids 'secret', so the snapshot reads + emits
			// nothing - no roster/position leak to an unauthorized client.
			const attacker = mockWs({ id: 'a' });
			const ap = { ...mockPlatform(), checkSubscribe: async (_ws, topic) => (topic === 'secret' ? 'FORBIDDEN' : null) };
			await c.snapshot(attacker, 'secret', ap);
			expect(ap.sent).toHaveLength(0);

			// An authorized topic still emits the catalog + positions.
			c.update(writer, 'public', { x: 3 }, platform);
			await waitFor(async () => (await c.list('public')).length === 1);
			await c.snapshot(attacker, 'public', ap);
			expect(ap.sent.some((s) => s.event === 'catalog')).toBe(true);
		});
	});
});
